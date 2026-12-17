"""
Persistent Remote + Local State Store for Kick Master Panel.
Survives Render free-tier restarts/redeploys by syncing compressed learning stats
and bet history silently into a single pinned Telegram bot message (editMessageText)
plus local JSON fallback.
"""

import os
import json
import time
import zlib
import base64
import threading
import urllib.request
from typing import Dict, Any, List, Optional
from loguru import logger

STATE_PREFIX = "FLEET_STATE_V1:"


def compact_history_record(rec: Dict[str, Any]) -> Dict[str, Any]:
    """Strips hundreds of feeder rows down to summary + Main stakes so history fits cleanly."""
    mains = [
        {"account": b.get("account"), "role": "PRIMARY_HERO_COLLECTOR", "outcome": b.get("outcome"), "amount": b.get("amount")}
        for b in (rec.get("bets") or [])
        if b.get("role") == "PRIMARY_HERO_COLLECTOR"
    ]
    out = {k: v for k, v in rec.items() if k != "bets"}
    out["bets"] = mains[:8]
    return out


def compact_learning_data(data: Dict[str, Any]) -> Dict[str, Any]:
    """Keeps all learned counters/form/categories intact while trimming long ID caches."""
    trimmed: Dict[str, Any] = {}
    for k, entry in (data or {}).items():
        if not isinstance(entry, dict):
            continue
        e = dict(entry)
        for id_key in ("_recent_ids", "_resolved_ids", "_resolved_form_ids", "_cat_bot_ids", "_cat_watch_ids"):
            if isinstance(e.get(id_key), list):
                e[id_key] = e[id_key][-20:]
        if isinstance(e.get("recent_pred_ts"), list):
            e["recent_pred_ts"] = [int(t) for t in e["recent_pred_ts"][-25:]]
        trimmed[k] = e
    return trimmed


def _encode_state(payload: Dict[str, Any]) -> str:
    raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    comp = base64.b64encode(zlib.compress(raw, level=9)).decode("ascii")
    return f"{STATE_PREFIX}{comp}"


def _decode_state(text: str) -> Optional[Dict[str, Any]]:
    if not text or not text.startswith(STATE_PREFIX):
        return None
    b64 = text[len(STATE_PREFIX):].strip()
    raw = zlib.decompress(base64.b64decode(b64)).decode("utf-8")
    parsed = json.loads(raw)
    return parsed if isinstance(parsed, dict) else None


class FleetStateStore:
    def __init__(self, tg_token: str, tg_chat_id: str, local_path: Optional[str] = None):
        self.tg_token = (tg_token or "").strip()
        self.tg_chat_id = str(tg_chat_id or "").strip()
        self.local_path = local_path or os.path.join(
            os.path.dirname(os.path.abspath(__file__)),
            "fleet_state.json",
        )
        self.pinned_msg_id: Optional[int] = None
        self._lock = threading.Lock()
        self._last_remote_save: float = 0.0
        self._remote_dirty: bool = False

    def _tg_call(self, method: str, payload: Optional[Dict[str, Any]] = None, timeout: int = 8) -> Optional[Dict[str, Any]]:
        if not self.tg_token or not self.tg_chat_id:
            return None
        url = f"https://api.telegram.org/bot{self.tg_token}/{method}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(url, data=data, headers=headers)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def load(self) -> Dict[str, Any]:
        """Loads persisted learning + history from Telegram pinned state first, else local JSON."""
        if self.tg_token and self.tg_chat_id:
            try:
                res = self._tg_call(f"getChat?chat_id={self.tg_chat_id}", timeout=6)
                pm = ((res or {}).get("result") or {}).get("pinned_message") or {}
                txt = pm.get("text") or ""
                if txt.startswith(STATE_PREFIX):
                    self.pinned_msg_id = pm.get("message_id")
                    decoded = _decode_state(txt)
                    if decoded:
                        logger.success(
                            f"💾 [StateStore] Restored persisted fleet state from Telegram msg #{self.pinned_msg_id} "
                            f"({len(decoded.get('learning') or {})} streamers, {len(decoded.get('history') or [])} history bets)"
                        )
                        return decoded
            except Exception as e:
                logger.debug(f"[StateStore] Telegram load notice: {e}")

        if os.path.exists(self.local_path):
            try:
                with open(self.local_path, "r", encoding="utf-8") as f:
                    raw = json.load(f)
                if isinstance(raw, dict):
                    logger.info(f"💾 [StateStore] Loaded local state fallback from {self.local_path}")
                    return raw
            except Exception as e:
                logger.debug(f"[StateStore] Local load notice: {e}")
        return {}

    def _fit_telegram_text(self, state_dict: Dict[str, Any]) -> str:
        """Compresses state and trims oldest history/ID caches if needed to stay <= 3900 chars."""
        hist = list(state_dict.get("history") or [])[:25]
        learning = compact_learning_data(state_dict.get("learning") or {})
        pending = dict(state_dict.get("pending") or {})
        watcher_picks = dict(state_dict.get("watcher_picks") or {})

        for max_h in (25, 18, 12, 8, 4, 0):
            candidate = {
                "learning": learning,
                "history": hist[:max_h],
                "pending": pending,
                "watcher_picks": dict(list(watcher_picks.items())[-30:]),
            }
            encoded = _encode_state(candidate)
            if len(encoded) <= 3950:
                return encoded
        return _encode_state({"learning": learning, "history": []})

    def save_sync(
        self,
        learning_data: Dict[str, Any],
        bet_history: List[Dict[str, Any]],
        pending_resolutions: Optional[Dict[str, Any]] = None,
        watcher_picks: Optional[Dict[str, Any]] = None,
        force: bool = False,
    ):
        compact_hist = [compact_history_record(h) for h in (bet_history or [])[:30]]
        payload = {
            "learning": compact_learning_data(learning_data),
            "history": compact_hist,
            "pending": pending_resolutions or {},
            "watcher_picks": dict(list((watcher_picks or {}).items())[-40:]),
        }

        with self._lock:
            try:
                tmp = self.local_path + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(payload, f)
                os.replace(tmp, self.local_path)
            except Exception as e:
                logger.debug(f"[StateStore] Local write notice: {e}")

            now = time.time()
            if not force and (now - self._last_remote_save) < 45:
                self._remote_dirty = True
                return
            if not (self.tg_token and self.tg_chat_id):
                return

            try:
                text = self._fit_telegram_text(payload)
                if not self.pinned_msg_id:
                    res = self._tg_call(f"getChat?chat_id={self.tg_chat_id}", timeout=6)
                    pm = ((res or {}).get("result") or {}).get("pinned_message") or {}
                    if (pm.get("text") or "").startswith(STATE_PREFIX):
                        self.pinned_msg_id = pm.get("message_id")

                if self.pinned_msg_id:
                    edit_res = self._tg_call(
                        "editMessageText",
                        {"chat_id": self.tg_chat_id, "message_id": self.pinned_msg_id, "text": text},
                        timeout=8,
                    )
                    if (edit_res or {}).get("ok"):
                        self._last_remote_save = time.time()
                        self._remote_dirty = False
                        return
                    # Ignore harmless "message is not modified"
                    if "not modified" in str((edit_res or {}).get("description", "")).lower():
                        self._last_remote_save = time.time()
                        self._remote_dirty = False
                        return

                sent = self._tg_call(
                    "sendMessage",
                    {"chat_id": self.tg_chat_id, "text": text, "disable_notification": True},
                    timeout=8,
                )
                mid = ((sent or {}).get("result") or {}).get("message_id")
                if mid:
                    self._tg_call(
                        "pinChatMessage",
                        {"chat_id": self.tg_chat_id, "message_id": mid, "disable_notification": True},
                        timeout=6,
                    )
                    self.pinned_msg_id = mid
                    self._last_remote_save = time.time()
                    self._remote_dirty = False
            except Exception as e:
                logger.debug(f"[StateStore] Telegram save notice: {e}")

    def save_async(
        self,
        learning_data: Dict[str, Any],
        bet_history: List[Dict[str, Any]],
        pending_resolutions: Optional[Dict[str, Any]] = None,
        watcher_picks: Optional[Dict[str, Any]] = None,
        force: bool = False,
    ):
        t = threading.Thread(
            target=self.save_sync,
            args=(learning_data, bet_history, pending_resolutions, watcher_picks, force),
            daemon=True,
        )
        t.start()
