"""
Real-time Kick Prediction Stream Listener (Centrifugo WebSocket).
Subscribes to `predictions-channel-{channel_id}` for every target streamer so
PredictionUpdated (RESOLVED / CANCELLED) and PredictionCreated events are captured
even when streamers open back-to-back predictions before older ones settle.
"""

import time
import json
import uuid
import asyncio
from typing import Dict, List, Optional, Callable, Awaitable, Any
import aiohttp
from curl_cffi import requests as cffi_requests
from loguru import logger


class KickPredictionStream:
    def __init__(
        self,
        streamers: List[str],
        hero_token: Optional[str],
        on_event: Callable[[str, str, Dict[str, Any]], Awaitable[None]],
    ):
        self.streamers = [s.lower() for s in streamers if s]
        self.hero_token = hero_token
        self.on_event = on_event
        self._channel_to_streamer: Dict[int, str] = {}
        self._stop = False
        self.connected = False
        self.events_received = 0

    def _bootstrap_connection(self) -> Optional[Dict[str, Any]]:
        """Resolves channel IDs and fetches Centrifugo WS URL + connection JWT via curl_cffi."""
        if not self.hero_token:
            return None
        sess = cffi_requests.Session(impersonate="chrome120")

        for slug in self.streamers:
            if any(v == slug for v in self._channel_to_streamer.values()):
                continue
            try:
                r = sess.get(f"https://kick.com/api/v2/channels/{slug}", timeout=6)
                if r.status_code == 200:
                    cid = r.json().get("id")
                    if cid:
                        self._channel_to_streamer[int(cid)] = slug
            except Exception:
                pass

        if not self._channel_to_streamer:
            return None

        client_id = f"kick_panel_{uuid.uuid4().hex[:10]}"
        hdr = {
            "Authorization": f"Bearer {self.hero_token}",
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Origin": "https://kick.com",
            "Referer": "https://kick.com/",
            "x-app-platform": "web",
        }

        conn_r = sess.post(
            "https://web.kick.com/api/v1/realtime/connection",
            headers=hdr,
            json={
                "client": {"id": client_id, "type": "web"},
                "capabilities": {"accepted_providers": [{"provider": "centrifugo"}]},
            },
            timeout=8,
        )
        if conn_r.status_code != 200:
            logger.debug(f"[PredictionWS] realtime/connection HTTP {conn_r.status_code}")
            return None

        conns = (conn_r.json().get("data") or {}).get("connections") or []
        ws_url = None
        for c in conns:
            if c.get("provider") == "centrifugo":
                ws_url = (c.get("credentials") or {}).get("url")
                if ws_url:
                    break
        if not ws_url:
            return None

        auth_r = sess.post(
            "https://web.kick.com/api/v1/realtime/auth/connection",
            headers=hdr,
            json={"client_id": client_id},
            timeout=8,
        )
        if auth_r.status_code != 200:
            logger.debug(f"[PredictionWS] realtime/auth/connection HTTP {auth_r.status_code}")
            return None

        conn_tok = (auth_r.json().get("data") or {}).get("token")
        if not conn_tok:
            return None

        return {
            "ws_url": ws_url,
            "conn_token": conn_tok,
            "channel_map": dict(self._channel_to_streamer),
        }

    async def _handle_line(self, line: str, ws: aiohttp.ClientWebSocketResponse):
        raw = line.strip()
        if not raw:
            return
        if raw == "{}":
            await ws.send_str("{}")
            return
        try:
            msg = json.loads(raw)
        except Exception:
            return

        push = msg.get("push")
        if not isinstance(push, dict):
            return
        chan = str(push.get("channel") or "")
        if not chan.startswith("predictions-channel-"):
            return
        try:
            cid = int(chan.rsplit("-", 1)[-1])
        except ValueError:
            return
        streamer = self._channel_to_streamer.get(cid)
        if not streamer:
            return

        pub_data = ((push.get("pub") or {}).get("data"))
        if not isinstance(pub_data, dict):
            return
        ev_name = str(pub_data.get("event") or "")
        ev_body = pub_data.get("data")
        if isinstance(ev_body, str):
            try:
                ev_body = json.loads(ev_body)
            except Exception:
                return
        if not isinstance(ev_body, dict):
            return
        pred = ev_body.get("prediction")
        if isinstance(pred, dict) and pred.get("id"):
            self.events_received += 1
            await self.on_event(streamer, ev_name, pred)

    async def run_loop(self):
        backoff = 5
        while not self._stop:
            try:
                boot = await asyncio.to_thread(self._bootstrap_connection)
                if not boot:
                    await asyncio.sleep(backoff)
                    backoff = min(60, backoff * 2)
                    continue

                ws_url = boot["ws_url"]
                conn_tok = boot["conn_token"]
                chan_map = boot["channel_map"]
                started_at = time.time()

                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        ws_url,
                        headers={"Origin": "https://kick.com"},
                        heartbeat=None,
                        timeout=15,
                    ) as ws:
                        await ws.send_str(json.dumps({"connect": {"token": conn_tok, "name": "js"}, "id": 1}))
                        ack = await ws.receive(timeout=10)
                        if ack.type != aiohttp.WSMsgType.TEXT:
                            raise RuntimeError("Invalid Centrifugo connect ack")

                        req_id = 2
                        for cid in chan_map:
                            await ws.send_str(json.dumps({"subscribe": {"channel": f"predictions-channel-{cid}"}, "id": req_id}))
                            req_id += 1

                        self.connected = True
                        backoff = 5
                        logger.success(
                            f"📡 [PredictionWS] Connected to Kick Centrifugo — listening live for {len(chan_map)} channels"
                        )

                        while not self._stop:
                            # Refresh before ~45m JWT TTL expires
                            if (time.time() - started_at) >= 2100:
                                logger.debug("[PredictionWS] Proactive token refresh reconnect")
                                break
                            try:
                                msg = await ws.receive(timeout=35)
                            except asyncio.TimeoutError:
                                continue

                            if msg.type == aiohttp.WSMsgType.TEXT:
                                for part in msg.data.splitlines():
                                    await self._handle_line(part, ws)
                            elif msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                break
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.debug(f"[PredictionWS] Reconnect notice: {e}")
            finally:
                self.connected = False

            if not self._stop:
                await asyncio.sleep(backoff)
                backoff = min(60, backoff * 2)
