"""
Live Chat Reminder for Kick Master Panel
Periodically posts a single-account reminder in a target streamer's Kick chat
only while that streamer is actively live.
"""

import time
import json
import asyncio
import urllib.request
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, Optional
from curl_cffi import requests as cffi_requests
from loguru import logger

IST_OFFSET = timedelta(hours=5, minutes=30)


class LiveChatReminder:
    def __init__(self, config: Dict[str, Any]):
        ac = config.get("AutoComment") or {}
        self.enabled: bool = bool(ac.get("enabled", False))
        self.streamer: str = (ac.get("streamer") or "nonstopgaming").strip().lower()
        self.account_alias: str = (ac.get("account_alias") or "3 nand 549").strip()
        self.message: str = (ac.get("message") or "").strip()
        self.interval_seconds: int = max(1, int(ac.get("interval_seconds", 300) or 300))

        heroes = (config.get("CrossBet") or {}).get("hero_accounts") or {}
        self._hero_accounts: Dict[str, Any] = heroes
        self.token: Optional[str] = ac.get("token") or (heroes.get(self.account_alias) or {}).get("token")

        tg = config.get("Telegram") or {}
        self.tg_enabled: bool = bool(tg.get("enabled", False))
        self.tg_token: str = tg.get("bot_token") or ""
        self.tg_chat_id: str = str(tg.get("chat_id") or "")

        self._session = cffi_requests.Session(impersonate="chrome120")
        self._stop = False
        self._last_sent_ts: float = 0.0
        self._notified_this_stream: bool = False
        self._error_notified: bool = False

        self.is_live: bool = False
        self.chatroom_id: Optional[int] = None
        self.sent_count: int = 0
        self.last_sent_utc: Optional[str] = None
        self.last_sent_ist: Optional[str] = None
        self.last_status: str = "IDLE"
        self.last_error: Optional[str] = None

    def status_dict(self) -> Dict[str, Any]:
        return {
            "enabled": self.enabled,
            "streamer": self.streamer,
            "account_alias": self.account_alias,
            "available_accounts": list(self._hero_accounts.keys()),
            "message": self.message,
            "interval_seconds": self.interval_seconds,
            "is_live": self.is_live,
            "chatroom_id": self.chatroom_id,
            "sent_count": self.sent_count,
            "last_sent_utc": self.last_sent_utc,
            "last_sent_ist": self.last_sent_ist,
            "last_status": self.last_status,
            "last_error": self.last_error,
        }

    def update_settings(
        self,
        enabled: Optional[bool] = None,
        streamer: Optional[str] = None,
        account_alias: Optional[str] = None,
        message: Optional[str] = None,
        interval_seconds: Optional[int] = None,
    ):
        if enabled is not None:
            self.enabled = bool(enabled)
        if streamer is not None and str(streamer).strip():
            new_s = str(streamer).strip().lower()
            if new_s != self.streamer:
                self.streamer = new_s
                self.chatroom_id = None
                self.is_live = False
                self._last_sent_ts = 0.0
                self._notified_this_stream = False
                self._error_notified = False
        if account_alias is not None and str(account_alias).strip():
            al = str(account_alias).strip()
            tok = (self._hero_accounts.get(al) or {}).get("token")
            if tok:
                self.account_alias = al
                self.token = tok
                self._error_notified = False
        if message is not None and str(message).strip():
            self.message = str(message).strip()
        if interval_seconds is not None:
            self.interval_seconds = max(1, int(interval_seconds))

    def _send_telegram(self, text: str):
        if not (self.tg_enabled and self.tg_token and self.tg_chat_id):
            return
        try:
            url = f"https://api.telegram.org/bot{self.tg_token}/sendMessage"
            payload = json.dumps({
                "chat_id": self.tg_chat_id,
                "text": text,
                "parse_mode": "HTML",
            }).encode("utf-8")
            req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"})
            urllib.request.urlopen(req, timeout=8)
        except Exception as e:
            logger.debug(f"[LiveChatReminder] Telegram notice: {e}")

    def _fetch_channel_state(self) -> Dict[str, Any]:
        r = self._session.get(f"https://kick.com/api/v2/channels/{self.streamer}", timeout=8)
        if r.status_code != 200:
            return {"ok": False, "status": r.status_code}
        data = r.json()
        ls = data.get("livestream")
        is_live = bool(ls and ls.get("is_live", True))
        cr_id = (data.get("chatroom") or {}).get("id")
        return {"ok": True, "is_live": is_live, "chatroom_id": cr_id}

    def _post_chat_message(self, chatroom_id: int) -> Dict[str, Any]:
        hdr = {
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
        payload = {
            "content": self.message,
            "type": "message",
            "message_ref": str(int(time.time() * 1000)),
        }
        r = self._session.post(
            f"https://kick.com/api/v2/messages/send/{chatroom_id}",
            headers=hdr,
            json=payload,
            timeout=8,
        )
        return {"status": r.status_code, "text": r.text[:250]}

    async def send_once_now(self) -> Dict[str, Any]:
        """Triggers one immediate send check (respects live check unless force=False)."""
        if not self.token or not self.message:
            return {"success": False, "error": "Missing token or message"}
        state = await asyncio.to_thread(self._fetch_channel_state)
        if not state.get("ok"):
            return {"success": False, "error": f"Channel fetch HTTP {state.get('status')}"}
        cr_id = state.get("chatroom_id")
        if not cr_id:
            return {"success": False, "error": "Missing chatroom_id"}
        res = await asyncio.to_thread(self._post_chat_message, cr_id)
        ok = res.get("status") in (200, 201)
        if ok:
            self._last_sent_ts = time.time()
            self.sent_count += 1
            now_utc = datetime.now(timezone.utc)
            self.last_sent_utc = now_utc.strftime("%Y-%m-%d %H:%M:%S")
            self.last_sent_ist = (now_utc + IST_OFFSET).strftime("%Y-%m-%d %H:%M:%S")
            self.last_status = "SENT"
            self.last_error = None
        else:
            self.last_status = f"HTTP_{res.get('status')}"
            self.last_error = res.get("text")
        return {"success": ok, **res}

    async def run_loop(self):
        logger.info(
            f"💬 [LiveChatReminder] Ready: streamer={self.streamer} account={self.account_alias} "
            f"every={self.interval_seconds}s enabled={self.enabled}"
        )
        await asyncio.sleep(5)
        while not self._stop:
            try:
                if not self.enabled or not self.token or not self.message:
                    self.last_status = "DISABLED" if not self.enabled else "MISCONFIGURED"
                    await asyncio.sleep(15)
                    continue

                state = await asyncio.to_thread(self._fetch_channel_state)
                if not state.get("ok"):
                    self.last_status = f"CHANNEL_HTTP_{state.get('status')}"
                    await asyncio.sleep(30)
                    continue

                self.is_live = bool(state.get("is_live"))
                self.chatroom_id = state.get("chatroom_id")

                if not self.is_live:
                    self._notified_this_stream = False
                    self._error_notified = False
                    self._last_sent_ts = 0.0
                    self.last_status = "WAITING_LIVE"
                    await asyncio.sleep(45)
                    continue

                now = time.time()
                if self.chatroom_id and (now - self._last_sent_ts) >= self.interval_seconds:
                    res = await asyncio.to_thread(self._post_chat_message, self.chatroom_id)
                    code = res.get("status")
                    self._last_sent_ts = now
                    if code in (200, 201):
                        self.sent_count += 1
                        now_utc = datetime.now(timezone.utc)
                        self.last_sent_utc = now_utc.strftime("%Y-%m-%d %H:%M:%S")
                        self.last_sent_ist = (now_utc + IST_OFFSET).strftime("%Y-%m-%d %H:%M:%S")
                        self.last_status = "SENT"
                        self.last_error = None
                        self._error_notified = False
                        logger.success(
                            f"💬 [LiveChatReminder] Sent #{self.sent_count} on {self.streamer} via {self.account_alias}: {self.message}"
                        )
                        if not self._notified_this_stream:
                            self._notified_this_stream = True
                            self._send_telegram(
                                f"💬 <b>Auto-Comment Active</b>\n"
                                f"Streamer: <code>{self.streamer}</code> (LIVE)\n"
                                f"Account: <b>{self.account_alias}</b>\n"
                                f"Message: <code>{self.message}</code>\n"
                                f"Interval: every {self.interval_seconds}s"
                            )
                    else:
                        self.last_status = f"HTTP_{code}"
                        self.last_error = res.get("text")
                        logger.warning(f"⚠️ [LiveChatReminder] Failed HTTP {code} on {self.streamer}: {self.last_error}")
                        if code in (401, 403) and not self._error_notified:
                            self._error_notified = True
                            self._send_telegram(
                                f"⚠️ <b>Auto-Comment Blocked ({code})</b> on <code>{self.streamer}</code> "
                                f"({self.account_alias}): <code>{(self.last_error or '')[:140]}</code>"
                            )
                remaining_s = max(1, int(self.interval_seconds - (time.time() - self._last_sent_ts)))
                await asyncio.sleep(min(15, remaining_s))
            except asyncio.CancelledError:
                break
            except Exception as e:
                self.last_status = "ERROR"
                self.last_error = str(e)
                logger.debug(f"[LiveChatReminder] Loop notice: {e}")
                await asyncio.sleep(30)
