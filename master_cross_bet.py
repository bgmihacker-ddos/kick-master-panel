"""
Master Cross-Betting & Liquidity Funneling Engine for Kick Master Panel
Orchestrates predictions across all distributed worker miner nodes.
Coordinates point funneling into Hero accounts (dynamically prioritizing account closest to redeem)
and executing delta-neutral / liquidity hedging across the entire fleet.
"""

import os
import re
import time
import json
import random
import asyncio
import logging
import threading
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Optional, Any
from loguru import logger

from worker_client import WorkerNodeClient
from state_store import FleetStateStore
from realtime_predictions import KickPredictionStream

IST_OFFSET = timedelta(hours=5, minutes=30)

# Prior prediction-frequency & historical win-rate seeds from empirical fleet data
_SEEDED_STREAMER_PRIORS: Dict[str, Dict[str, Any]] = {
    "nonstopgaming": {"seeded_preds": 257, "win_rate": 0.642, "streamer_wins": 10, "streamer_losses": 12},
    "hydraflick": {"seeded_preds": 131, "win_rate": 0.595, "streamer_wins": 17, "streamer_losses": 15},
    "harshkhelraay": {"seeded_preds": 50, "win_rate": 0.556, "streamer_wins": 10, "streamer_losses": 8, "peak_balance": 61581},
    "klurge": {"seeded_preds": 33, "win_rate": 0.727, "streamer_wins": 3, "streamer_losses": 7},
    "binks69": {"seeded_preds": 32, "win_rate": 0.594, "streamer_wins": 3, "streamer_losses": 2},
    "soulzeref": {"seeded_preds": 12, "win_rate": 0.333, "streamer_wins": 4, "streamer_losses": 8},
    "pinkcess": {"seeded_preds": 9, "win_rate": 0.667, "streamer_wins": 0, "streamer_losses": 2},
    "soulaman": {"seeded_preds": 5, "win_rate": 0.600, "streamer_wins": 1, "streamer_losses": 0},
    "s8ul_sid": {"seeded_preds": 5, "win_rate": 0.400, "streamer_wins": 0, "streamer_losses": 1},
}

_POS_WORDS = {"us", "yes", "win", "won", "haan", "han", "live", "chicken", "wwcd", "booyah", "pass", "victory", "w"}
_NEG_WORDS = {"them", "no", "nahi", "nah", "nope", "lose", "loss", "lost", "dip", "har", "haar", "out", "dead", "nhi", "fail", "defeat", "l", "opps", "opp"}
_SIDE_WORDS = {"attack", "defense", "attacker", "defender", "attacking", "defending", "atk", "defn", "ct", "t", "att", "def"}

# High-frequency + huge-pool channels keep selective EV skips & light feeders to avoid burning feeder ammo.
_ALWAYS_SELECTIVE_HIGH_FREQ = {"nonstopgaming"}
# Channels where fleet feeders genuinely move the pool (plus all LOW/MEDIUM frequency channels).
_PRIORITY_ADJUST_STREAMERS = {"harshkhelraay", "hydraflick", "binks69", "vanshajsingh", "bossarmyff"}


def _allows_pool_adjust_no_skip(
    streamer: str,
    freq_profile: Optional[Dict[str, Any]],
    hero_pool_pts: int = 0,
    feeder_pool_pts: int = 0,
) -> bool:
    """Returns True for binks/harsh/hydra and LOW/MEDIUM-freq streams where feeders can adjust odds."""
    s = (streamer or "").strip().lower()
    if s in _ALWAYS_SELECTIVE_HIGH_FREQ:
        return False
    if s in _PRIORITY_ADJUST_STREAMERS:
        return True
    tier = (freq_profile or {}).get("freq_tier", "MEDIUM")
    if tier == "HIGH" and (int(hero_pool_pts or 0) + int(feeder_pool_pts or 0)) >= 120000:
        return False
    return True


def _map_outcomes_by_streamer_result(title: str, outcomes: List[Dict[str, Any]]):
    """Maps a binary prediction's outcomes to (streamer_win_outcome, streamer_lose_outcome), or (None, None) for non-skill flips."""
    if not outcomes or len(outcomes) < 2:
        return None, None
    pos_out, neg_out = None, None
    for o in outcomes[:2]:
        ot_raw = (o.get("title") or "").strip().lower()
        ot = re.sub(r"[^a-z0-9\s]", "", ot_raw).strip()
        words = set(ot.split())
        if words & _SIDE_WORDS:
            return None, None
        if ot in _POS_WORDS or (words & _POS_WORDS):
            pos_out = o
        elif ot in _NEG_WORDS or (words & _NEG_WORDS):
            neg_out = o
    if not (pos_out and neg_out) or pos_out.get("id") == neg_out.get("id"):
        return None, None
    t_low = (title or "").lower()
    if "opp" in t_low or "opponent" in t_low or "enemy" in t_low:
        return neg_out, pos_out
    return pos_out, neg_out


def _classify_streamer_win_outcome(title: str, outcomes: List[Dict[str, Any]], winning_outcome_id: str) -> Optional[bool]:
    win_out, lose_out = _map_outcomes_by_streamer_result(title, outcomes)
    if not (win_out and lose_out):
        return None
    if winning_outcome_id == win_out.get("id"):
        return True
    if winning_outcome_id == lose_out.get("id"):
        return False
    return None


def _classify_bet_category(title: str, outcomes: Optional[List[Dict[str, Any]]] = None) -> str:
    """Categorizes a prediction into side_flip / round_race / stunt_challenge / match_win / other."""
    t_low = (title or "").strip().lower()
    if outcomes:
        has_side = any(
            bool(set(re.sub(r"[^a-z0-9\s]", "", (o.get("title") or "").lower()).split()) & _SIDE_WORDS)
            for o in outcomes[:2]
        )
        if has_side:
            return "side_flip"
    if t_low in ("side", "which side", "attack or defense", "att or def"):
        return "side_flip"
    if any(k in t_low for k in ("6/6", "ace", "3k", "4k", "5k", "wwcd", "chicken", "booyah", "top 1", "headshot", "kills")) or (" cd" in f" {t_low}" or t_low.startswith("cd")):
        return "stunt_challenge"
    if any(k in t_low for k in ("first to", "rounds", "round")):
        return "round_race"
    if any(k in t_low for k in ("win", "match", "winner", "jeetenage", "victory")):
        return "match_win"
    return "other"

_REWARD_MILESTONES: Dict[str, List[int]] = {
    "harshkhelraay": [120000],            # Direct full-speed chase to 120k (2k VP), hard-lock >=120k
    "hydraflick": [80000],                # 1000 Valorant Points — hard-lock >=80k (updated cost)
    "s8ul_sid": [90000, 180000],          # Lock 92.25k floor -> farm surplus to 180k (1000 gpay), hard-lock >=180k
    "nonstopgaming": [180333, 300000],     # Chase 180,333 directly -> lock buffer there -> chase 300k
    "soulzeref": [110000],                # Valorant Points Redeem — hard-lock >=110k (updated cost)
    "pinkcess": [250000],
    "binks69": [500000],                  # VP — hard-lock >=500k
    "vanshajsingh": [100000],             # VALORANT POINTS (2K) — hard-lock >=100k
    "bossarmyff": [65000, 90000, 130000], # 250 / 350 / 550 UPI — hard-lock >=130k
}

# Notify-only checkpoints (alerts Telegram without locking/stopping the chase toward _REWARD_MILESTONES)
_NOTIFY_MILESTONES: Dict[str, List[int]] = {
    "harshkhelraay": [80000],
    "nonstopgaming": [155111],
}


def _next_reward_target(streamer: str, balance: int) -> Optional[int]:
    for m in sorted(_REWARD_MILESTONES.get(streamer.lower(), [])):
        if balance < m:
            return m
    return None


def _reward_lock_surplus(streamer: str, balance: int) -> Optional[int]:
    """Protect unlocked priority milestones:
    - At or above the top milestone: hard-lock (0 bet) until redeemed.
    - Above an intermediate milestone (e.g. 80k on Harsh toward 120k): protect milestone + 2.5% buffer (min 2,000, e.g. 82,000),
      allowing ONLY the live surplus above that floor to be bet so you never risk dropping back below the unlocked reward.
    """
    milestones = sorted(_REWARD_MILESTONES.get(streamer.lower(), []))
    if not milestones:
        return None
    if balance < milestones[0]:
        return None
    if balance >= milestones[-1]:
        return 0
    unlocked = [m for m in milestones if balance >= m]
    base_unlocked = unlocked[-1]
    safe_floor = base_unlocked + max(2000, int(base_unlocked * 0.025))
    return max(0, balance - safe_floor)


# Tiered Main weights by (strategy, rank_bucket): rank 0=#1 Lead, 1=#2-#3 Runners-up, 2=#4-#8 Support
# Values: (vp_pct, vp_cap, std_pct, std_cap)
_MAIN_TIER_PARAMS: Dict[str, Dict[int, tuple]] = {
    "controlled_funnel": {
        0: (0.45, 25000, 0.45, 25000),
        1: (0.35, 18000, 0.35, 18000),
        2: (0.20, 8000, 0.20, 8000),
    },
    "statistical_edge": {
        0: (0.35, 14000, 0.28, 10000),
        1: (0.24, 8000, 0.18, 5500),
        2: (0.12, 2500, 0.10, 1800),
    },
    "consensus_high": {
        0: (0.30, 12000, 0.24, 8500),
        1: (0.20, 6000, 0.15, 4500),
        2: (0.12, 2000, 0.09, 1500),
    },
    "consensus_med": {
        0: (0.24, 8000, 0.18, 5500),
        1: (0.15, 3500, 0.12, 2500),
        2: (0.09, 1200, 0.07, 900),
    },
    "balanced_arbitrage": {
        0: (0.18, 6000, 0.14, 4500),
        1: (0.12, 3000, 0.10, 2000),
        2: (0.07, 1000, 0.06, 700),
    },
}


class StreamerLearningTracker:
    """Learns per-streamer active IST schedule & prediction frequency to pace bets dynamically."""

    def __init__(self, stats_path: Optional[str] = None, initial_data: Optional[Dict[str, Any]] = None):
        self.stats_path = stats_path or os.path.join(
            os.path.dirname(os.path.abspath(__file__)),
            "streamer_schedule_stats.json"
        )
        self.data: Dict[str, Dict[str, Any]] = dict(initial_data) if isinstance(initial_data, dict) else {}
        self._last_live_mark: Dict[str, float] = {}
        self._last_save_ts: float = 0.0
        self._load()

    def _default_entry(self, streamer: str) -> Dict[str, Any]:
        seed = _SEEDED_STREAMER_PRIORS.get(streamer.lower(), {})
        today_ist = (datetime.now(timezone.utc) + IST_OFFSET).strftime("%Y-%m-%d")
        return {
            "seeded_preds": int(seed.get("seeded_preds", 0)),
            "win_rate": seed.get("win_rate"),
            "all_time_streamer_wins": int(seed.get("streamer_wins", 0)),
            "all_time_streamer_losses": int(seed.get("streamer_losses", 0)),
            "today_date_ist": today_ist,
            "today_streamer_wins": 0,
            "today_streamer_losses": 0,
            "today_streamer_streak": 0,
            "live_preds_seen": 0,
            "live_wins": 0,
            "live_losses": 0,
            "consecutive_losses": 0,
            "peak_balance": int(seed.get("peak_balance", 0)),
            "category_stats": {},
            "recent_pred_ts": [],
            "live_hours_ist": {},
            "live_ticks": 0,
            "last_pred_utc": None,
            "last_live_utc": None,
            "last_pred_ist": None,
            "last_live_ist": None,
        }

    def _load(self):
        if not self.data and os.path.exists(self.stats_path):
            try:
                with open(self.stats_path, "r", encoding="utf-8") as f:
                    raw = json.load(f)
                if isinstance(raw, dict):
                    self.data = raw
            except Exception as e:
                logger.debug(f"[LearningTracker] Could not load stats: {e}")
        for s_name in _SEEDED_STREAMER_PRIORS:
            entry = self.data.setdefault(s_name, self._default_entry(s_name))
            entry.setdefault("seeded_preds", _SEEDED_STREAMER_PRIORS[s_name]["seeded_preds"])
            entry.setdefault("all_time_streamer_wins", int(_SEEDED_STREAMER_PRIORS[s_name].get("streamer_wins", 0)))
            entry.setdefault("all_time_streamer_losses", int(_SEEDED_STREAMER_PRIORS[s_name].get("streamer_losses", 0)))
            entry.setdefault("peak_balance", int(_SEEDED_STREAMER_PRIORS[s_name].get("peak_balance", 0)))
            entry.setdefault("category_stats", {})
            if entry.get("win_rate") is None:
                entry["win_rate"] = _SEEDED_STREAMER_PRIORS[s_name]["win_rate"]

    def update_peak_balance(self, streamer: str, lead_balance: int, recent_loss_exposure: int = 0, lead_alias: Optional[str] = None) -> int:
        """Tracks high-water balance and auto-resets peak/streak when a manual VP/UPI redemption drop occurs."""
        key = streamer.lower()
        entry = self.data.setdefault(key, self._default_entry(key))
        prev_alias = entry.get("last_lead_alias")
        prev_bal = int(entry.get("last_lead_balance", 0) or 0)
        peak = int(entry.get("peak_balance", 0) or 0)
        entry["last_lead_balance"] = int(lead_balance)
        if lead_alias:
            entry["last_lead_alias"] = lead_alias
        # If Lead Main rotated to a different account (e.g. #1 locked on milestone), re-anchor peak cleanly without faking RedeemDetected
        if prev_alias and lead_alias and prev_alias != lead_alias:
            entry["peak_balance"] = int(lead_balance)
            self._save()
            return int(lead_balance)
        if prev_bal >= 45000 and (prev_bal - lead_balance) >= 40000 and (prev_bal - lead_balance) > (recent_loss_exposure + 25000):
            entry["peak_balance"] = int(lead_balance)
            entry["consecutive_losses"] = 0
            self._save(force=True)
            logger.info(
                f"🎁 [RedeemDetected] {streamer}: wallet dropped {prev_bal:,} -> {lead_balance:,} "
                f"(redeemed!) — resetting peak_balance & loss streak."
            )
            return int(lead_balance)
        if lead_balance > peak:
            entry["peak_balance"] = int(lead_balance)
            self._save()
            return int(lead_balance)
        self._save()
        return peak

    def _save(self, force: bool = False):
        now = time.time()
        if not force and (now - self._last_save_ts) < 60:
            return
        try:
            tmp_path = self.stats_path + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(self.data, f, indent=2)
            os.replace(tmp_path, self.stats_path)
            self._last_save_ts = now
        except Exception as e:
            logger.debug(f"[LearningTracker] Save notice: {e}")

    def record_live_observation(self, streamer: str):
        key = streamer.lower()
        now = time.time()
        if (now - self._last_live_mark.get(key, 0.0)) < 300:
            return
        self._last_live_mark[key] = now
        entry = self.data.setdefault(key, self._default_entry(key))
        ist_now = datetime.now(timezone.utc) + IST_OFFSET
        hr_key = str(ist_now.hour)
        hours = entry.setdefault("live_hours_ist", {})
        hours[hr_key] = int(hours.get(hr_key, 0)) + 1
        entry["live_ticks"] = int(entry.get("live_ticks", 0)) + 1
        entry["last_live_utc"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        entry["last_live_ist"] = ist_now.strftime("%Y-%m-%d %H:%M:%S IST")
        self._save(force=False)

    def record_prediction(self, streamer: str, pred_id: str):
        key = streamer.lower()
        now = time.time()
        entry = self.data.setdefault(key, self._default_entry(key))
        seen_ids = entry.setdefault("_recent_ids", [])
        if pred_id in seen_ids:
            return
        seen_ids.append(pred_id)
        if len(seen_ids) > 50:
            del seen_ids[:-50]

        recent_ts = [t for t in entry.get("recent_pred_ts", []) if (now - t) < 86400]
        recent_ts.append(now)
        entry["recent_pred_ts"] = recent_ts[-60:]
        entry["live_preds_seen"] = int(entry.get("live_preds_seen", 0)) + 1
        entry["last_pred_utc"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        ist_now = datetime.now(timezone.utc) + IST_OFFSET
        entry["last_pred_ist"] = ist_now.strftime("%Y-%m-%d %H:%M:%S IST")
        hr_key = str(ist_now.hour)
        hours = entry.setdefault("live_hours_ist", {})
        hours[hr_key] = max(1, int(hours.get(hr_key, 0)))
        self._save(force=True)

    def record_category_outcome(
        self,
        streamer: str,
        pred_id: str,
        category: str,
        bot_won: Optional[bool] = None,
        watcher_won: Optional[bool] = None,
    ):
        """Records bot and public-watcher accuracy per prediction category so strategies self-calibrate."""
        if not pred_id or (bot_won is None and watcher_won is None):
            return
        key = streamer.lower()
        entry = self.data.setdefault(key, self._default_entry(key))
        cstats = entry.setdefault("category_stats", {})
        bucket = cstats.setdefault(category or "other", {"bot_wins": 0, "bot_losses": 0, "watcher_wins": 0, "watcher_losses": 0})
        changed = False
        if bot_won is not None:
            bseen = entry.setdefault("_cat_bot_ids", [])
            if pred_id not in bseen:
                bseen.append(pred_id)
                if len(bseen) > 120:
                    del bseen[:-120]
                k = "bot_wins" if bot_won else "bot_losses"
                bucket[k] = int(bucket.get(k, 0)) + 1
                changed = True
        if watcher_won is not None:
            wseen = entry.setdefault("_cat_watch_ids", [])
            if pred_id not in wseen:
                wseen.append(pred_id)
                if len(wseen) > 120:
                    del wseen[:-120]
                k = "watcher_wins" if watcher_won else "watcher_losses"
                bucket[k] = int(bucket.get(k, 0)) + 1
                changed = True
        if changed:
            self._save(force=True)

    def get_category_learning(self, streamer: str, category: str) -> Dict[str, Any]:
        """Returns Bayesian-smoothed bot/watcher accuracy and self-calibration multiplier for a category."""
        key = streamer.lower()
        entry = self.data.get(key) or self._default_entry(key)
        bucket = (entry.get("category_stats") or {}).get(category or "other", {})
        bw = int(bucket.get("bot_wins", 0))
        bl = int(bucket.get("bot_losses", 0))
        ww = int(bucket.get("watcher_wins", 0))
        wl = int(bucket.get("watcher_losses", 0))
        b_n = bw + bl
        w_n = ww + wl
        bot_wr = (bw + 3.0 * 0.55) / (b_n + 3.0)
        watcher_wr = (ww + 3.0 * 0.52) / (w_n + 3.0)

        contrarian_learned = (w_n >= 4 and (ww / w_n) <= 0.35)
        if b_n >= 3 and (bw / b_n) < 0.38:
            cat_mult = 0.65
        elif b_n >= 4 and (bw / b_n) >= 0.68:
            cat_mult = 1.15
        else:
            cat_mult = 1.0

        return {
            "category": category or "other",
            "bot_wins": bw,
            "bot_losses": bl,
            "bot_n": b_n,
            "bot_wr": round(bot_wr, 3),
            "watcher_wins": ww,
            "watcher_losses": wl,
            "watcher_n": w_n,
            "watcher_wr": round(watcher_wr, 3),
            "cat_mult": cat_mult,
            "contrarian_learned": contrarian_learned,
            "tag": f"cat={category} bot={bw}W-{bl}L watch={ww}W-{wl}L",
        }

    def record_resolution(self, streamer: str, pred_id: str, won: bool, category: Optional[str] = None, stake_amount: int = 0):
        key = streamer.lower()
        entry = self.data.setdefault(key, self._default_entry(key))
        resolved_ids = entry.setdefault("_resolved_ids", [])
        if pred_id in resolved_ids:
            return
        resolved_ids.append(pred_id)
        if len(resolved_ids) > 100:
            del resolved_ids[:-100]

        if won:
            entry["live_wins"] = int(entry.get("live_wins", 0)) + 1
            entry["consecutive_losses"] = 0
        else:
            entry["live_losses"] = int(entry.get("live_losses", 0)) + 1
            # Ignore tiny dust probes (<500 pts) so they never falsely trigger LOSS_BRAKE
            if stake_amount >= 500 or stake_amount == 0:
                entry["consecutive_losses"] = int(entry.get("consecutive_losses", 0)) + 1

        lw = int(entry.get("live_wins", 0))
        ll = int(entry.get("live_losses", 0))
        if (lw + ll) >= 3:
            entry["win_rate"] = round(lw / (lw + ll), 3)
        if category:
            self.record_category_outcome(streamer, pred_id, category, bot_won=won)
        self._save(force=True)

    def _sync_today_bucket(self, entry: Dict[str, Any]) -> str:
        today_ist = (datetime.now(timezone.utc) + IST_OFFSET).strftime("%Y-%m-%d")
        if entry.get("today_date_ist") != today_ist:
            entry["today_date_ist"] = today_ist
            entry["today_streamer_wins"] = 0
            entry["today_streamer_losses"] = 0
            entry["today_streamer_streak"] = 0
        return today_ist

    def record_streamer_game_result(self, streamer: str, pred_id: str, streamer_won: Optional[bool]):
        """Records whether the streamer won or lost a game prediction into All-Time + Today IST form."""
        if streamer_won is None or not pred_id:
            return
        key = streamer.lower()
        entry = self.data.setdefault(key, self._default_entry(key))
        seen = entry.setdefault("_resolved_form_ids", [])
        if pred_id in seen:
            return
        seen.append(pred_id)
        if len(seen) > 120:
            del seen[:-120]

        self._sync_today_bucket(entry)
        if streamer_won:
            entry["all_time_streamer_wins"] = int(entry.get("all_time_streamer_wins", 0)) + 1
            entry["today_streamer_wins"] = int(entry.get("today_streamer_wins", 0)) + 1
            prev_s = int(entry.get("today_streamer_streak", 0))
            entry["today_streamer_streak"] = (prev_s + 1) if prev_s > 0 else 1
        else:
            entry["all_time_streamer_losses"] = int(entry.get("all_time_streamer_losses", 0)) + 1
            entry["today_streamer_losses"] = int(entry.get("today_streamer_losses", 0)) + 1
            prev_s = int(entry.get("today_streamer_streak", 0))
            entry["today_streamer_streak"] = (prev_s - 1) if prev_s < 0 else -1
        self._save(force=True)

    def get_streamer_form(self, streamer: str) -> Dict[str, Any]:
        """Combines All-Time win-rate + Bayesian-smoothed Today IST form so 1 noisy loss cannot whip-saw bets."""
        key = streamer.lower()
        entry = self.data.get(key) or self._default_entry(key)
        self._sync_today_bucket(entry)

        all_w = int(entry.get("all_time_streamer_wins", 0))
        all_l = int(entry.get("all_time_streamer_losses", 0))
        all_tot = all_w + all_l
        # Bayesian prior of 4 balanced games keeps tiny samples realistic
        all_wr = ((all_w + 2.0) / (all_tot + 4.0)) if all_tot > 0 else 0.50

        t_w = int(entry.get("today_streamer_wins", 0))
        t_l = int(entry.get("today_streamer_losses", 0))
        t_tot = t_w + t_l
        t_wr = (t_w / t_tot) if t_tot > 0 else None
        streak = int(entry.get("today_streamer_streak", 0))

        if t_tot >= 1 and t_wr is not None:
            # Gradual trust in Today's results: 1 game=25%, 2 games=40%, 3 games=50%, 6+=65%
            today_weight = min(0.65, t_tot / (t_tot + 3.0))
            base_score = today_weight * t_wr + (1.0 - today_weight) * all_wr
        elif all_tot >= 4:
            base_score = all_wr
        else:
            base_score = 0.50

        streak_nudge = 0.0
        if streak >= 2:
            streak_nudge = min(0.06, 0.02 * streak)
        elif streak <= -2:
            streak_nudge = max(-0.06, 0.02 * streak)
        form_score = max(0.0, min(1.0, round(base_score + streak_nudge, 3)))

        if form_score >= 0.56:
            favored_result = "STREAMER_WIN"
        elif form_score <= 0.44:
            favored_result = "STREAMER_LOSE"
        else:
            favored_result = "NEUTRAL"

        return {
            "all_time_wins": all_w,
            "all_time_losses": all_l,
            "all_games": all_tot,
            "all_time_wr": round(all_wr, 3),
            "today_wins": t_w,
            "today_losses": t_l,
            "today_games": t_tot,
            "today_wr": round(t_wr, 3) if t_wr is not None else None,
            "today_streak": streak,
            "form_score": form_score,
            "favored_result": favored_result,
            "tag": f"today={t_w}W-{t_l}L all={all_w}W-{all_l}L score={form_score:.2f}",
        }

    def get_profile(self, streamer: str) -> Dict[str, Any]:
        key = streamer.lower()
        entry = self.data.get(key) or self._default_entry(key)
        now = time.time()
        recent_2h = [t for t in entry.get("recent_pred_ts", []) if (now - t) <= 7200]

        if len(recent_2h) >= 2:
            span_hrs = max(0.25, (recent_2h[-1] - recent_2h[0]) / 3600.0)
            preds_per_hour = round((len(recent_2h) - 1) / span_hrs, 2)
        elif entry.get("live_ticks", 0) >= 6 and entry.get("live_preds_seen", 0) > 0:
            watched_hrs = max(0.5, (entry["live_ticks"] * 5.0) / 60.0)
            preds_per_hour = round(entry["live_preds_seen"] / watched_hrs, 2)
        else:
            seeded = int(entry.get("seeded_preds", 0))
            preds_per_hour = round(seeded / 12.0, 2) if seeded > 0 else 1.0

        seeded = int(entry.get("seeded_preds", 0))
        if preds_per_hour >= 4.0 or (len(recent_2h) < 2 and seeded >= 45):
            freq_tier = "HIGH"
            bet_multiplier = 0.85
        elif preds_per_hour >= 1.5 or (len(recent_2h) < 2 and 15 <= seeded < 45):
            freq_tier = "MEDIUM"
            bet_multiplier = 1.05
        else:
            freq_tier = "LOW"
            bet_multiplier = 1.35

        win_rate = entry.get("win_rate")
        if win_rate is not None and float(win_rate) < 0.45 and seeded >= 10:
            bet_multiplier = min(bet_multiplier, 0.75)

        consec_losses = int(entry.get("consecutive_losses", 0))
        loss_brake_active = consec_losses >= 2
        if consec_losses >= 3:
            bet_multiplier = round(min(bet_multiplier * 0.35, 0.45), 2)
        elif consec_losses == 2:
            bet_multiplier = round(min(bet_multiplier * 0.55, 0.60), 2)

        hours_map = entry.get("live_hours_ist", {})
        peak_hours_ist = [
            int(h) for h, _ in sorted(hours_map.items(), key=lambda kv: kv[1], reverse=True)[:5]
        ]

        return {
            "streamer": key,
            "freq_tier": freq_tier,
            "preds_per_hour": preds_per_hour,
            "bet_multiplier": bet_multiplier,
            "live_preds_seen": int(entry.get("live_preds_seen", 0)),
            "live_wins": int(entry.get("live_wins", 0)),
            "live_losses": int(entry.get("live_losses", 0)),
            "consecutive_losses": consec_losses,
            "loss_brake_active": loss_brake_active,
            "seeded_preds": seeded,
            "win_rate": win_rate,
            "streamer_form": self.get_streamer_form(key),
            "category_stats": entry.get("category_stats", {}),
            "peak_hours_ist": peak_hours_ist,
            "last_pred_utc": entry.get("last_pred_utc"),
            "last_live_utc": entry.get("last_live_utc"),
            "last_pred_ist": entry.get("last_pred_ist"),
            "last_live_ist": entry.get("last_live_ist"),
        }

    def summary(self, streamers: List[str]) -> Dict[str, Dict[str, Any]]:
        return {s: self.get_profile(s) for s in streamers}


class MasterCrossBetEngine:
    def __init__(
        self,
        workers: List[WorkerNodeClient],
        config: Optional[Dict[str, Any]] = None,
        tg_bot: Optional[Any] = None
    ):
        self.workers = workers
        self.tg_bot = tg_bot
        self.config = config or {}
        self.tg_bot_token = self.config.get("tg_bot_token", "9139027889:AAFqdc3lsAYDH-9MEByjZlIdR6-KGbaBRhw")
        self.tg_chat_id = self.config.get("tg_chat_id", "6181084198")
        self.state_store = FleetStateStore(self.tg_bot_token, self.tg_chat_id)
        restored_state = self.state_store.load()
        self.learning_tracker = StreamerLearningTracker(initial_data=restored_state.get("learning"))

        self.enabled = self.config.get("enabled", True)
        self.hero_alias = self.config.get("hero_alias", "4 valo 01")
        self.hero_aliases = self.config.get("hero_aliases", [
            "Main Account", "second account", "3 nand 549", "4 valo 01",
            "5 raju", "npfc0912", "n9654", "n09144"
        ])
        self.hero_accounts_map = self.config.get("hero_accounts", {})
        self.hero_token = self.config.get("hero_token")
        self.hero_proxy = None
        self.hero_bet_pct = float(self.config.get("hero_bet_pct", 0.35))
        self.feeder_bet_pct = float(self.config.get("feeder_bet_pct", 0.50))
        self.max_hero_bet = int(self.config.get("max_hero_bet", 15000))
        self.max_feeder_bet = int(self.config.get("max_feeder_bet", 5000))
        self.min_consensus_pct = float(self.config.get("min_consensus_pct", 55.0))
        self.target_streamers = self.config.get("streamers", [
            "harshkhelraay", "s8ul_sid", "hydraflick", "nonstopgaming",
            "soulzeref", "pinkcess", "binks69", "vanshajsingh", "bossarmyff"
        ])

        self.processed_predictions = set()
        self.first_seen_predictions: Dict[str, float] = {}
        self._pred_watcher_picks: Dict[str, Dict[str, str]] = dict(restored_state.get("watcher_picks") or {})
        self._recently_live_preds: Dict[str, float] = {}
        self._pending_resolutions: Dict[str, Dict[str, Any]] = dict(restored_state.get("pending") or {})
        self._inflight_streamers: set = set()
        self._dispatched_main_keys: set = set()
        self._main_dispatch_lock = asyncio.Lock()
        extra_hero_users = {str(u).lower() for u in self.config.get("hero_usernames", []) if u}
        for v in (self.hero_accounts_map or {}).values():
            if isinstance(v, dict) and v.get("username"):
                extra_hero_users.add(str(v["username"]).lower())
        self._self_main_usernames = {"xyroplayzz"} | extra_hero_users
        self._milestone_notified: Dict[str, float] = {}
        self._last_429_warn: float = 0.0
        self._thread_local = threading.local()
        self.active_prediction: Optional[Dict[str, Any]] = None
        self.bet_history: List[Dict[str, Any]] = list(restored_state.get("history") or [])[:50]
        for _h in self.bet_history:
            if _h.get("prediction_id"):
                self.processed_predictions.add(_h["prediction_id"])
        self._is_stopped = False

    def _persist_state(self, force: bool = False):
        try:
            self.state_store.save_async(
                self.learning_tracker.data,
                self.bet_history,
                self._pending_resolutions,
                self._pred_watcher_picks,
                force=force,
            )
        except Exception as e:
            logger.debug(f"[StateStore] Persist dispatch notice: {e}")

    def _get_http_session(self):
        sess = getattr(self._thread_local, "sess", None)
        if sess is None:
            from curl_cffi import requests
            sess = requests.Session(impersonate="chrome120")
            sess.headers.update({
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
                "Accept": "application/json, text/plain, */*",
                "Cache-Control": "no-cache",
                "Origin": "https://kick.com",
            })
            self._thread_local.sess = sess
        return sess

    def fetch_streamer_prediction(self, streamer: str) -> Optional[Dict[str, Any]]:
        """Fetch latest prediction payload directly from Kick API reusing TLS session."""
        url = f"https://kick.com/api/v2/channels/{streamer}/predictions/latest"
        try:
            sess = self._get_http_session()
            headers = {"Referer": f"https://kick.com/{streamer}/"}
            if self.hero_token:
                headers["Authorization"] = f"Bearer {self.hero_token}"
            resp = sess.get(url, headers=headers, timeout=5)
            if resp.status_code == 200:
                return resp.json()
            if resp.status_code in (403, 429):
                now = time.time()
                if now - self._last_429_warn >= 30:
                    self._last_429_warn = now
                    logger.warning(f"[MasterCrossBet] Kick predictions poll HTTP {resp.status_code} on {streamer}")
        except Exception as e:
            logger.debug(f"[MasterCrossBet] Poll error for {streamer}: {e}")
        return None

    def fetch_live_account_points(self, streamer: str, token: str) -> Optional[int]:
        """Fetch live point balance from Kick API for accurate RewardLockShield checks."""
        if not token:
            return None
        url = f"https://kick.com/api/v2/channels/{streamer}/points"
        try:
            sess = self._get_http_session()
            resp = sess.get(
                url,
                headers={"Authorization": f"Bearer {token}", "Referer": f"https://kick.com/{streamer}/"},
                timeout=5,
            )
            if resp.status_code == 200:
                pts = resp.json().get("data", {}).get("points")
                if pts is not None:
                    return int(pts)
        except Exception as e:
            logger.debug(f"[MasterCrossBet] Live points lookup failed for {streamer}: {e}")
        return None

    def _send_milestone_telegram(self, streamer: str, alias: str, milestone: int, balance: int):
        """Sends an instant notify-only Telegram alert when a checkpoint (e.g. 80k on harshkhelraay) is reached."""
        if not self.tg_bot_token or not self.tg_chat_id:
            return
        import urllib.request
        targets = _REWARD_MILESTONES.get(streamer.lower(), [])
        top_target = targets[-1] if targets else milestone
        text = (
            f"🔔 *MILESTONE REACHED (Still Chasing {top_target:,})!*\n\n"
            f"👑 *Account:* `{alias}`\n"
            f"📺 *Streamer:* `{streamer}`\n"
            f"💰 *Checkpoint Hit:* {milestone:,} Points (`1K VP Ready`)\n"
            f"💳 *Current Balance:* {balance:,} Points\n"
            f"🎯 *Auto-Chase Active:* Continuing toward `{top_target:,}` without locking."
        )
        try:
            url = f"https://api.telegram.org/bot{self.tg_bot_token}/sendMessage"
            payload = json.dumps({"chat_id": self.tg_chat_id, "text": text, "parse_mode": "Markdown"}).encode("utf-8")
            req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=5):
                logger.success(f"📱 [MilestoneNotify] Sent Telegram alert: {alias} hit {milestone:,} on {streamer} (bal={balance:,})")
        except Exception as e:
            logger.debug(f"[MilestoneNotify] Telegram send error: {e}")

    def check_notify_milestones(self, streamer: str, alias: str, balance: int) -> List[int]:
        """Checks notify-only checkpoints (e.g. 80k on Harsh while chasing 120k) and fires once per 12h."""
        triggered = []
        now = time.time()
        for cp in _NOTIFY_MILESTONES.get(streamer.lower(), []):
            if balance >= cp:
                nkey = f"{streamer.lower()}:{alias}:{cp}"
                last_ts = self._milestone_notified.get(nkey, 0)
                if (now - last_ts) >= 43200:
                    self._milestone_notified[nkey] = now
                    triggered.append(cp)
                    self._send_milestone_telegram(streamer, alias, cp, balance)
        return triggered

    def parse_prediction(self, raw_data: Any) -> Optional[Dict[str, Any]]:
        if not raw_data:
            return None
        if isinstance(raw_data, list):
            raw_data = raw_data[0] if raw_data else {}
        if not isinstance(raw_data, dict):
            return None

        pred = raw_data.get("prediction") or raw_data.get("data", {}).get("prediction") or raw_data
        if not isinstance(pred, dict):
            return None

        pred_id = pred.get("id")
        if not pred_id:
            return None

        state = (pred.get("state") or pred.get("status") or "").upper()
        if state != "ACTIVE":
            return None

        outcomes = pred.get("outcomes", [])
        if len(outcomes) < 2:
            return None

        duration = int(pred.get("duration", 60) or 60)
        remaining = duration
        elapsed_secs: Optional[int] = None

        created_at_str = pred.get("created_at")
        if created_at_str:
            try:
                dt = datetime.fromisoformat(created_at_str.replace("Z", "+00:00"))
                elapsed = max(0.0, (datetime.now(timezone.utc) - dt).total_seconds())
                elapsed_secs = int(elapsed)
                remaining = max(0, int(duration - elapsed))
            except Exception:
                pass

        return {
            "id": pred_id,
            "title": pred.get("title", "Prediction"),
            "state": state,
            "duration": duration,
            "elapsed_seconds": elapsed_secs,
            "remaining_seconds": remaining,
            "outcomes": outcomes,
            "raw": pred
        }

    def _resolve_standard_prediction(self, outcomes: List[Dict[str, Any]], total_voters: int, total_points: int = 0):
        """Ranks outcomes by watcher money (65% pts share) + voter count (35% vote share), capturing +EV split underdogs."""
        def _outcome_score(o: Dict[str, Any]):
            votes = o.get("vote_count", 0) or o.get("voters_count", 0) or 0
            pts = o.get("total_vote_amount", 0) or 0
            vote_share = (votes / total_voters) if total_voters > 0 else 0.5
            pts_share = (pts / total_points) if total_points > 0 else vote_share
            weighted = 0.65 * pts_share + 0.35 * vote_share
            return (weighted, pts, votes)

        sorted_outcomes = sorted(outcomes, key=_outcome_score, reverse=True)
        outcome_0, outcome_1 = sorted_outcomes[0], sorted_outcomes[1]
        voters_0 = outcome_0.get("vote_count", 0) or outcome_0.get("voters_count", 0) or 0
        voters_1 = outcome_1.get("vote_count", 0) or outcome_1.get("voters_count", 0) or 0
        pts_0 = outcome_0.get("total_vote_amount", 0) or 0
        pts_1 = outcome_1.get("total_vote_amount", 0) or 0
        vote_pct = (voters_0 / total_voters * 100.0) if total_voters > 0 else 50.0
        voter_majority_pct = (max(voters_0, voters_1) / total_voters * 100.0) if total_voters > 0 else 50.0
        watcher_pts_edge = (pts_0 / total_points * 100.0) if total_points > 0 else vote_pct
        blended_pct = 0.65 * watcher_pts_edge + 0.35 * vote_pct

        # True 50/50 voter split (<57% vote majority) where whale money pushed the opposite side to >= 2.10x: take the +EV value side!
        if total_voters >= 10 and voter_majority_pct < 57.0 and pts_0 > 0 and pts_1 > 0 and total_points >= 5000:
            odds_0 = total_points / pts_0
            odds_1 = total_points / pts_1
            if odds_1 >= 2.10 and odds_0 < 1.88:
                opp_vote_pct = (voters_1 / total_voters * 100.0) if total_voters > 0 else 50.0
                return outcome_1, outcome_0, "value_underdog", round(100.0 - watcher_pts_edge, 1), round(opp_vote_pct, 1)

        min_cons = min(self.min_consensus_pct, 54.0)
        if (
            (blended_pct >= min_cons and total_voters >= 6)
            or (watcher_pts_edge >= 58.0 and total_voters >= 4 and total_points >= 3000)
            or (total_points >= 10000 and watcher_pts_edge >= 60.0 and total_voters >= 4)
        ):
            return outcome_0, outcome_1, "consensus_funnel", round(max(blended_pct, watcher_pts_edge), 1), round(watcher_pts_edge, 1)
        return outcome_0, outcome_1, "balanced_arbitrage", round(blended_pct, 1), round(watcher_pts_edge, 1)

    def _resolve_streamer_confluence(
        self,
        streamer: str,
        title: str,
        outcomes: List[Dict[str, Any]],
        total_voters: int,
        total_points: int,
        form: Dict[str, Any],
        cat_learn: Optional[Dict[str, Any]] = None,
    ):
        """Combines All-Time + Bayesian Today IST form, weighted watcher money, and per-category calibration."""
        cat_learn = cat_learn or {}
        cat_mult = float(cat_learn.get("cat_mult", 1.0) or 1.0)
        watcher_top, watcher_other, w_strategy, consensus_pct, watcher_pts_edge = self._resolve_standard_prediction(
            outcomes, total_voters, total_points
        )

        # Map-side flips (e.g. Side: Attack vs Defense):
        # If chat already saw the loaded map (>=75% skew & >=10 voters), ride the heavy confirmed side;
        # otherwise (pre-load blind 50/50), bet lighter pool up to 10k/Main & pump opposite with feeders for 5x-10x.
        title_low = (title or "").strip().lower()
        has_side_words = any(
            bool(set(re.sub(r"[^a-z0-9\s]", "", (o.get("title") or "").lower()).split()) & _SIDE_WORDS)
            for o in outcomes[:2]
        )
        if has_side_words or title_low in ("side", "which side", "attack or defense", "att or def"):
            lower_pool, higher_pool = sorted(
                outcomes[:2],
                key=lambda o: (
                    o.get("total_vote_amount", 0) or 0,
                    o.get("vote_count", 0) or o.get("voters_count", 0) or 0,
                ),
            )
            h_pts = int(higher_pool.get("total_vote_amount", 0) or 0)
            tot_side_pts = max(1, total_points)
            heavy_share_pct = (h_pts / tot_side_pts * 100.0) if tot_side_pts > 0 else 50.0
            if total_voters >= 10 and heavy_share_pct >= 75.0:
                return higher_pool, lower_pool, "consensus_funnel", round(heavy_share_pct, 1), "SIDE_STREAM_CONFIRMED", 1.0, heavy_share_pct, None
            return lower_pool, higher_pool, "side_odds_pump", 50.0, "SIDE_ODDS_PUMP", 1.0, watcher_pts_edge, None

        if w_strategy == "value_underdog":
            return watcher_top, watcher_other, "balanced_arbitrage", max(50.0, 100.0 - consensus_pct), "SPLIT_VALUE_UNDERDOG", 1.15, watcher_pts_edge, None

        win_out, lose_out = _map_outcomes_by_streamer_result(title, outcomes)
        if not (win_out and lose_out):
            return watcher_top, watcher_other, w_strategy, consensus_pct, "WATCHER_MONEY_ONLY", round(cat_mult, 2), watcher_pts_edge, None

        form_favored = form.get("favored_result", "NEUTRAL")
        form_out = win_out if form_favored == "STREAMER_WIN" else (lose_out if form_favored == "STREAMER_LOSE" else None)
        today_games = int(form.get("today_wins", 0)) + int(form.get("today_losses", 0))
        all_games = int(form.get("all_time_wins", 0)) + int(form.get("all_time_losses", 0))
        form_score = float(form.get("form_score", 0.5))
        # Require at least 2 today games or 12+ historical games before letting form override money
        strong_form = (form_score <= 0.38 or form_score >= 0.64) and (today_games >= 2 or all_games >= 12)

        if form_out is not None and form_out.get("id") == watcher_top.get("id"):
            strat = "consensus_funnel" if (w_strategy == "consensus_funnel" or total_voters >= 4 or strong_form) else w_strategy
            base_conf = 1.35 if (today_games >= 3 and (form_score >= 0.62 or form_score <= 0.38)) else (1.25 if today_games >= 2 else 1.15)
            mult = round(min(1.40, max(0.55, base_conf * cat_mult)), 2)
            return watcher_top, watcher_other, strat, max(consensus_pct, 60.0), "CONFLUENCE_AGREE", mult, watcher_pts_edge, True

        if form_out is not None and form_out.get("id") != watcher_top.get("id"):
            if strong_form and watcher_pts_edge < 65.0:
                other = lose_out if form_out.get("id") == win_out.get("id") else win_out
                form_conf = round(max(form_score, 1.0 - form_score) * 100.0, 1)
                return form_out, other, "consensus_funnel", max(58.0, form_conf), "FORM_OVERRIDE", round(0.85 * cat_mult, 2), watcher_pts_edge, True
            if watcher_pts_edge >= 65.0 and total_voters >= 8:
                mult = round((0.75 if strong_form else 0.85) * cat_mult, 2)
                return watcher_top, watcher_other, w_strategy, consensus_pct, "WATCHER_MONEY_LEAD", mult, watcher_pts_edge, False
            return watcher_top, watcher_other, w_strategy, consensus_pct, "CONFLICT_CAUTIOUS", round(0.75 * cat_mult, 2), watcher_pts_edge, False

        return watcher_top, watcher_other, w_strategy, consensus_pct, "WATCHER_LEAD", round(cat_mult, 2), watcher_pts_edge, None

    def _estimate_hero_win_prob(
        self,
        strategy: str,
        form: Dict[str, Any],
        form_aligned: Optional[bool],
        cat_learn: Dict[str, Any],
        watcher_pts_edge: float,
    ) -> float:
        """Estimates calibrated Hero win probability p_est for Kelly sizing."""
        if strategy == "controlled_funnel":
            return 0.82
        if strategy in ("side_odds_pump", "random_gamble"):
            return 0.50
        if strategy == "statistical_edge":
            p_base = 0.65
        elif strategy == "consensus_funnel":
            p_base = 0.55 + min(0.05, max(0.0, (watcher_pts_edge - 55.0) * 0.0025))
        elif strategy == "contrarian_funnel":
            p_base = 0.57
        else:
            p_base = 0.51

        today_g = int(form.get("today_games", form.get("today_wins", 0) + form.get("today_losses", 0)))
        if form_aligned is True:
            p_base += 0.05 * min(1.0, (today_g + 1) / 3.0)
        elif form_aligned is False:
            p_base -= 0.05

        bot_wr = float(cat_learn.get("bot_wr", 0.55))
        p_base += (bot_wr - 0.55) * 0.35
        return round(max(0.40, min(0.72, p_base)), 3)

    def _extract_manual_self_bets(self, outcomes: List[Dict[str, Any]]) -> Dict[str, int]:
        """Returns {outcome_id: pts} for any configured Main username (e.g. XyroPlayzz) visible in Kick top_users."""
        found: Dict[str, int] = {}
        for o in (outcomes or []):
            oid = o.get("id")
            if not oid:
                continue
            for tu in (o.get("top_users") or []):
                uname = str(tu.get("username") or "").strip().lower()
                if uname and uname in self._self_main_usernames:
                    amt = int(tu.get("amount", 0) or 0)
                    if amt > 0:
                        found[oid] = found.get(oid, 0) + amt
        return found

    def analyze_prediction(self, pred: Dict[str, Any], streamer: str) -> Optional[Dict[str, Any]]:
        outcomes = pred.get("outcomes", [])
        if len(outcomes) < 2:
            return None

        title = (pred.get("title") or "").strip()
        title_lower = title.lower()
        streamer_lower = streamer.lower()

        pred_id = pred.get("id")
        manual_by_oid: Dict[str, int] = {}
        analysis_outcomes = outcomes
        if pred_id and pred_id not in self.processed_predictions:
            manual_by_oid = self._extract_manual_self_bets(outcomes)
            if manual_by_oid:
                analysis_outcomes = []
                for o in outcomes:
                    oid = o.get("id")
                    m_amt = manual_by_oid.get(oid, 0)
                    if m_amt > 0:
                        oc = dict(o)
                        oc["total_vote_amount"] = max(0, int(o.get("total_vote_amount", 0) or 0) - m_amt)
                        vc = int(o.get("vote_count", 0) or o.get("voters_count", 0) or 0)
                        oc["vote_count"] = max(0, vc - 1)
                        analysis_outcomes.append(oc)
                    else:
                        analysis_outcomes.append(o)

        total_voters = sum((o.get("vote_count", 0) or o.get("voters_count", 0) or 0) for o in analysis_outcomes)
        total_points = sum((o.get("total_vote_amount", 0) or 0) for o in analysis_outcomes)
        controlled_set = {s.lower() for s in self.config.get("controlled_streamers", [])}
        is_controlled = (streamer_lower in controlled_set)

        category = _classify_bet_category(title, outcomes)
        form = self.learning_tracker.get_streamer_form(streamer)
        cat_learn = self.learning_tracker.get_category_learning(streamer, category)
        confluence_mode = "STANDARD"
        confluence_mult = 1.0
        watcher_pts_edge = 50.0
        form_aligned: Optional[bool] = None

        # Snapshot pre-feeder public watcher choice (excluding own manual XyroPlayzz clicks)
        if pred_id and pred_id not in self.processed_predictions and total_voters >= 4:
            w_top, _, _, _, _ = self._resolve_standard_prediction(analysis_outcomes, total_voters, total_points)
            self._pred_watcher_picks[pred_id] = {"watcher_outcome_id": w_top.get("id"), "category": category}
            if len(self._pred_watcher_picks) > 250:
                self._pred_watcher_picks = dict(list(self._pred_watcher_picks.items())[-125:])

        br_val_streamers = ["soulaman", "s8ul_sid", "binks69", "nonstopgaming", "mortal", "hydraflick", "harshkhelraay", "klurge", "pinkcess", "vanshajsingh"]
        stunt_kws = ["chicken", "wwcd", "booyah", "6/6", "#1", "ace", "3k", "4k", "5k", "headshot", "top 1"]
        is_stunt_challenge = (
            any(kw in title_lower for kw in stunt_kws)
            or (" cd" in f" {title_lower}" or title_lower.startswith("cd"))
        )
        hot_today_win = (form["favored_result"] == "STREAMER_WIN" and form["today_wins"] >= 2 and form["form_score"] >= 0.64)

        if is_controlled:
            out_0, out_1 = outcomes[0], outcomes[1]
            t0 = (out_0.get("title") or "").lower()
            t1 = (out_1.get("title") or "").lower()
            if "us" in t0 or "win" in t0 or "yes" in t0:
                hero_outcome, feeder_outcome = out_0, out_1
            elif "us" in t1 or "win" in t1 or "yes" in t1:
                hero_outcome, feeder_outcome = out_1, out_0
            else:
                hero_outcome, feeder_outcome = out_0, out_1
            strategy = "controlled_funnel"
            consensus_pct = 100.0
            confluence_mode = "CONTROLLED_FUNNEL"

        elif any(br_s in streamer_lower for br_s in br_val_streamers) and is_stunt_challenge and not hot_today_win:
            # Extreme individual BR/Val stunt challenges ('6/6', 'ace', 'wwcd', 'top 1'): 'no' hits ~75-80%.
            out_no = None
            out_yes = None
            for o in outcomes:
                ot_raw = (o.get("title") or "").strip().lower()
                ot = re.sub(r"[^a-z0-9\s]", "", ot_raw).strip()
                words = ot.split()
                if any(neg == ot or neg in words for neg in ["no", "nahi", "nah", "nope", "lose", "loss", "lost", "dip", "har", "haar", "out", "dead", "nhi", "fail", "defeat", "l"]):
                    out_no = o
                elif any(pos == ot or pos in words for pos in ["yes", "haan", "han", "win", "won", "live", "chicken", "pass", "victory", "w"]):
                    out_yes = o

            if out_no and out_yes:
                hero_outcome = out_no
                feeder_outcome = out_yes
                strategy = "statistical_edge"
                consensus_pct = 80.0
                confluence_mode = "STUNT_FADE"
                confluence_mult = float(cat_learn.get("cat_mult", 1.0) or 1.0)
            else:
                hero_outcome, feeder_outcome, strategy, consensus_pct, confluence_mode, confluence_mult, watcher_pts_edge, form_aligned = self._resolve_streamer_confluence(
                    streamer, title, analysis_outcomes, total_voters, total_points, form, cat_learn
                )

        elif "8bit_goldy" in streamer_lower and any(kw in title_lower for kw in ["bank", "heist", "robbery", "sandy", "cop", "pd"]):
            out_cop = None
            out_crim = None
            for o in outcomes:
                ot = (o.get("title") or "").strip().lower()
                if any(k in ot for k in ["cop", "jail", "pd win", "police"]):
                    out_cop = o
                else:
                    out_crim = o
            if out_cop and out_crim and len(outcomes) == 2:
                hero_outcome = out_cop
                feeder_outcome = out_crim
                strategy = "statistical_edge"
                consensus_pct = 75.0
                confluence_mode = "STATISTICAL_EDGE"
            else:
                hero_outcome, feeder_outcome, strategy, consensus_pct, confluence_mode, confluence_mult, watcher_pts_edge, form_aligned = self._resolve_streamer_confluence(
                    streamer, title, analysis_outcomes, total_voters, total_points, form, cat_learn
                )

        elif streamer_lower == "sherlock" or bool(re.search(r"\b(?:coin|flip|heads|tails|bo3|dice|roll|odd|even|aa|bb|lower\s+side|higher\s+side)\b", title_lower)):
            # Always favor higher-odds (lighter pool) side on true 50/50 flips so EV stays maximum
            hero_outcome, feeder_outcome = sorted(
                analysis_outcomes[:2],
                key=lambda o: (o.get("total_vote_amount", 0) or 0, o.get("vote_count", 0) or o.get("voters_count", 0) or 0),
            )
            watcher_pts_edge = 50.0
            strategy = "random_gamble"
            consensus_pct = 50.0
            confluence_mode = "RANDOM_GAMBLE"
            confluence_mult = 0.75

        else:
            hero_outcome, feeder_outcome, strategy, consensus_pct, confluence_mode, confluence_mult, watcher_pts_edge, form_aligned = self._resolve_streamer_confluence(
                streamer, title, analysis_outcomes, total_voters, total_points, form, cat_learn
            )

        # Contrarian fade: auto-learned weak watcher categories OR soulzeref historical fade
        auto_contrarian = bool(cat_learn.get("contrarian_learned")) or streamer_lower == "soulzeref"
        if (
            auto_contrarian
            and strategy == "consensus_funnel"
            and consensus_pct <= 75.0
            and confluence_mode in ("WATCHER_LEAD", "WATCHER_MONEY_LEAD", "WATCHER_MONEY_ONLY")
        ):
            hero_outcome, feeder_outcome = feeder_outcome, hero_outcome
            strategy = "contrarian_funnel"
            confluence_mode = "LEARNED_CONTRARIAN" if cat_learn.get("contrarian_learned") else "CONTRARIAN_FADE"

        p_est = self._estimate_hero_win_prob(strategy, form, form_aligned, cat_learn, watcher_pts_edge)
        # Keep real Kick pools/odds for EV & pool math (even if analysis_outcomes discounted manual self bet)
        raw_hero = next((o for o in outcomes if o.get("id") == hero_outcome.get("id")), hero_outcome)
        raw_feeder = next((o for o in outcomes if o.get("id") == feeder_outcome.get("id")), feeder_outcome)
        odds_0 = float(raw_hero.get("return_rate", 0) or raw_hero.get("multiplier", 0) or 1.0)
        odds_1 = float(raw_feeder.get("return_rate", 0) or raw_feeder.get("multiplier", 0) or 1.0)
        hero_pool_pts = int(raw_hero.get("total_vote_amount", 0) or 0)
        feeder_pool_pts = int(raw_feeder.get("total_vote_amount", 0) or 0)

        return {
            "prediction_id": pred["id"],
            "title": pred.get("title", ""),
            "streamer": streamer,
            "category": category,
            "outcomes_count": len(outcomes),
            "duration": int(pred.get("duration", 60) or 60),
            "manual_self_by_outcome": manual_by_oid,
            "strategy": strategy,
            "confluence_mode": confluence_mode,
            "confluence_mult": confluence_mult,
            "p_est": p_est,
            "cat_learn_tag": cat_learn.get("tag", ""),
            "streamer_form_tag": form["tag"],
            "streamer_form": form,
            "hero_outcome_id": hero_outcome.get("id"),
            "hero_outcome_title": hero_outcome.get("title"),
            "hero_odds": odds_0,
            "hero_pool_pts": hero_pool_pts,
            "feeder_outcome_id": feeder_outcome.get("id"),
            "feeder_outcome_title": feeder_outcome.get("title"),
            "feeder_odds": odds_1,
            "feeder_pool_pts": feeder_pool_pts,
            "consensus_pct": consensus_pct,
            "is_controlled": is_controlled,
            "remaining_seconds": pred.get("remaining_seconds", 30),
            "total_points": sum((o.get("total_vote_amount", 0) or 0) for o in outcomes),
            "total_voters": sum((o.get("vote_count", 0) or o.get("voters_count", 0) or 0) for o in outcomes),
        }

    async def execute_fleet_cross_bet(self, analysis: Dict[str, Any]):
        """Dispatches cross-bets across all eligible accounts on all worker instances."""
        pred_id = analysis["prediction_id"]
        streamer = analysis["streamer"]
        strategy = analysis["strategy"]
        hero_id = analysis["hero_outcome_id"]
        hero_title = analysis["hero_outcome_title"]
        feeder_id = analysis["feeder_outcome_id"]
        feeder_title = analysis["feeder_outcome_title"]

        # Parallel fetch fresh accounts across all workers right before placing bets
        all_accounts = []
        worker_acc_lists = await asyncio.gather(*[w.fetch_accounts(force=True) for w in self.workers], return_exceptions=True)
        for idx, accs in enumerate(worker_acc_lists):
            if isinstance(accs, list):
                w = self.workers[idx]
                for a in accs:
                    alias = a.get("alias")
                    pts = a.get("points_by_streamer", {}).get(streamer, 0)
                    tot = a.get("total_points", 0)
                    all_accounts.append({
                        "alias": alias,
                        "worker": w,
                        "points": pts if pts >= 10 else (max(10, min(500, int(tot * 0.1))) if tot > 0 else 50),
                        "actual_pts": pts
                    })

        if not all_accounts:
            logger.debug(f"[MasterCrossBet] No accounts found across workers for {streamer}")
            return

        logger.info(
            f"⚡ Master Cross-Bet Triggered on {streamer} for '{analysis['title']}' [{strategy}] ({len(all_accounts)} accounts available)..."
        )
        self.processed_predictions.add(pred_id)

        hero_aliases_set = set(self.hero_aliases)
        hero_accs = [a for a in all_accounts if a["alias"] in hero_aliases_set]
        other_accs = [a for a in all_accounts if a["alias"] not in hero_aliases_set]
        executed_bets = []

        # Refresh live Kick prediction pools + ALL Hero balances simultaneously so compounding & RewardLockShield are exact
        milestones = sorted(_REWARD_MILESTONES.get(streamer.lower(), []))
        min_milestone = milestones[0] if milestones else 0
        live_pred_task = asyncio.to_thread(self.fetch_streamer_prediction, streamer)

        async def _refresh_main(h_obj: Dict[str, Any]):
            tok = self.hero_accounts_map.get(h_obj["alias"], {}).get("token")
            if not tok and h_obj["alias"] == self.hero_alias:
                tok = self.hero_token
            if not tok:
                return
            live_pts = await asyncio.to_thread(self.fetch_live_account_points, streamer, tok)
            if live_pts is not None:
                h_obj["actual_pts"] = live_pts
                h_obj["points"] = live_pts
                h_obj["_live_verified"] = True
            else:
                h_obj["_live_verified"] = False

        refresh_results = await asyncio.gather(
            live_pred_task,
            *[_refresh_main(h) for h in hero_accs],
            return_exceptions=True,
        )
        manual_by_oid = dict(analysis.get("manual_self_by_outcome") or {})
        fresh_raw_pred = refresh_results[0] if refresh_results and not isinstance(refresh_results[0], Exception) else None
        if isinstance(fresh_raw_pred, dict):
            fresh_pred_obj = self.parse_prediction(fresh_raw_pred)
            if fresh_pred_obj:
                fresh_outs = fresh_pred_obj.get("outcomes", [])
                live_manual = self._extract_manual_self_bets(fresh_outs)
                if live_manual:
                    manual_by_oid = live_manual
                for out_item in fresh_outs:
                    oid = out_item.get("id")
                    o_pts = int(out_item.get("total_vote_amount", 0) or 0)
                    if oid == hero_id:
                        analysis["hero_pool_pts"] = o_pts
                    elif oid == feeder_id:
                        analysis["feeder_pool_pts"] = o_pts
                tot_live_p = sum(int(o.get("total_vote_amount", 0) or 0) for o in fresh_outs)
                if tot_live_p > 0 and analysis.get("hero_pool_pts", 0) > 0:
                    analysis["hero_odds"] = round(tot_live_p / analysis["hero_pool_pts"], 4)

        # Sort Hero accounts by actual points descending: Tier #1 gets highest weight to hit redemptions fast!
        hero_accs = sorted(hero_accs, key=lambda a: a.get("actual_pts", 0), reverse=True)
        executed_bets: List[Dict[str, Any]] = []

        # Query learned streamer schedule & prediction-frequency profile
        freq_profile = self.learning_tracker.get_profile(streamer)
        freq_tier = freq_profile["freq_tier"]
        freq_mult = float(freq_profile["bet_multiplier"])
        vp_upi_priority = streamer.lower() in {
            "harshkhelraay", "s8ul_sid", "hydraflick", "nonstopgaming",
            "soulzeref", "klurge", "binks69", "soulaman", "mortal", "barisg", "levo", "vanshajsingh", "bossarmyff"
        }

        # Precompute Tiered Main amounts + Reward Lock Shield + +EV Odds Guard
        eligible_mains = []
        locked_mains = []
        for h in hero_accs:
            bal = h.get("actual_pts", 0)
            if bal >= 10:
                self.check_notify_milestones(streamer, h["alias"], bal)
            if bal < 10:
                continue
            surplus = _reward_lock_surplus(streamer, bal)
            if surplus is not None:
                if min_milestone > 0 and h.get("_live_verified") is False:
                    # Never bet surplus off a stale worker cache if live Kick check failed
                    locked_mains.append((h["alias"], bal))
                    continue
                if surplus < 10:
                    locked_mains.append((h["alias"], bal))
                    continue
            eligible_mains.append((h, surplus))

        if locked_mains:
            logger.info(
                f"🛡️ [RewardLockShield] Holding unlocked reward buffer safe on {streamer}: "
                + ", ".join(f"{al}({b:,})" for al, b in locked_mains)
            )

        solo_finish_target = None
        recent_loss_exposure = sum(
            int(b.get("amount", 0) or 0)
            for h_rec in self.bet_history[:4]
            if (h_rec.get("streamer") or "").lower() == streamer.lower()
            for b in (h_rec.get("bets") or [])
            if b.get("role") == "PRIMARY_HERO_COLLECTOR"
        )
        # Keep unlocked growth accounts (or surplus >= 8k) ahead of tiny-surplus locked accounts so Rank #1 never stalls
        eligible_mains.sort(key=lambda p: (0 if (p[1] is None or p[1] >= 8000) else 1, -p[0].get("actual_pts", 0)))

        if eligible_mains and strategy != "random_gamble":
            lead_acc_0, lead_surplus_0 = eligible_mains[0]
            lead_bal = lead_acc_0.get("actual_pts", 0)
            peak_bal = self.learning_tracker.update_peak_balance(streamer, lead_bal, recent_loss_exposure=recent_loss_exposure, lead_alias=lead_acc_0.get("alias"))
            target_cost = _next_reward_target(streamer, lead_bal)
            if lead_surplus_0 is None and target_cost and lead_bal >= int(target_cost * 0.50):
                solo_finish_target = target_cost
                eligible_mains = eligible_mains[:1]
        else:
            peak_bal = int((self.learning_tracker.data.get(streamer.lower()) or {}).get("peak_balance", 0) or 0)

        confluence_mode = analysis.get("confluence_mode", "WATCHER_LEAD")
        confluence_mult = float(analysis.get("confluence_mult", 1.0) or 1.0)
        form_tag = analysis.get("streamer_form_tag", "")

        if strategy == "consensus_funnel":
            high_conf = (
                confluence_mode == "CONFLUENCE_AGREE"
                or (analysis.get("consensus_pct", 55.0) >= 65.0 and analysis.get("total_voters", 0) >= 15)
            )
            tier_key = "consensus_high" if high_conf else "consensus_med"
        elif strategy == "contrarian_funnel":
            tier_key = "consensus_med"
        elif strategy in _MAIN_TIER_PARAMS:
            tier_key = strategy
        else:
            tier_key = "balanced_arbitrage"

        def _build_main_batches(eff_freq_mult: float):
            m_batches: Dict[Any, List[Dict[str, Any]]] = {}
            m_meta: Dict[str, Dict[str, Any]] = {}
            tot_stake = 0
            for rank_idx, (h, surplus_cap) in enumerate(eligible_mains):
                h_alias = h["alias"]
                balance = h.get("actual_pts", 0)
                if strategy == "random_gamble":
                    # 50/50 / uncertain market: meaningful 8% stake (2k-4.5k on funded Lead Main) while Feeders push +EV
                    amt = max(2000, min(4500, int(balance * 0.08))) if (rank_idx == 0 and balance >= 3000) else max(10, min(600, int(balance * 0.06)))
                elif strategy == "side_odds_pump":
                    # Side Flip 10x-20x Mode: bet up to 10,000 per Main (22% of bankroll while rebuilding so Side odds hit 10x-20x)
                    bankroll_side_cap = max(2500, int(balance * 0.22)) if balance >= 2500 else balance
                    base_side = min(balance, 10000, bankroll_side_cap)
                    if surplus_cap is not None:
                        base_side = min(base_side, surplus_cap)
                    amt = max(10, base_side)
                elif surplus_cap is not None and surplus_cap >= 10:
                    # Multi-Shot Upper-Money Mode: scale up when form & watcher money agree, trim on caution
                    base_surplus = int(surplus_cap * 0.45 * confluence_mult)
                    min_floor = 4500 if confluence_mult >= 1.25 else (2000 if confluence_mult < 0.9 else 4000)
                    cap_ceil = int(10000 * min(1.25, confluence_mult))
                    amt = max(10, min(surplus_cap, cap_ceil, max(min_floor, base_surplus)))
                elif balance < 3000 and strategy in ("controlled_funnel", "statistical_edge", "consensus_funnel", "contrarian_funnel"):
                    # Bootstrap Turbo: accelerate low-balance Mains (<3k) past seed zone
                    amt = max(10, min(balance, int(2100 * max(0.8, confluence_mult)), int(balance * min(0.80, 0.70 * confluence_mult))))
                else:
                    tier_bucket = 0 if rank_idx == 0 else (1 if rank_idx <= 2 else 2)
                    vp_pct, vp_cap, std_pct, std_cap = _MAIN_TIER_PARAMS[tier_key][tier_bucket]
                    base_pct = vp_pct if vp_upi_priority else std_pct
                    base_cap = vp_cap if vp_upi_priority else std_cap
                    scaled_pct = min(0.60, base_pct * eff_freq_mult * confluence_mult)
                    scaled_cap = int(base_cap * max(1.0, eff_freq_mult) * confluence_mult)
                    amt = max(10, min(balance, scaled_cap, int(balance * scaled_pct)))

                next_m = _next_reward_target(streamer, balance)
                if surplus_cap is None and next_m and (next_m - balance) <= 3000 and strategy != "random_gamble":
                    # Near-Milestone Finisher Guard: within 3k of base reward (e.g. 77k-79.9k vs 80k),
                    # cap bet at 1,000-1,500 so one upset doesn't drop balance back to ~65k.
                    gap = max(10, next_m - balance)
                    finisher_cap = max(1000, min(1500, gap + 400))
                    amt = min(amt, finisher_cap)

                if surplus_cap is not None:
                    amt = min(amt, surplus_cap)

                w = h["worker"]
                m_batches.setdefault(w, []).append({
                    "alias": h_alias,
                    "streamer": streamer,
                    "outcome_id": hero_id,
                    "amount": amt,
                })
                m_meta[h_alias] = {"worker": w, "amount": amt, "rank": rank_idx + 1, "surplus_cap": surplus_cap, "balance": balance}
                tot_stake += amt
            return m_batches, m_meta, tot_stake

        main_batches, main_meta, total_mains_stake = _build_main_batches(freq_mult)

        # Estimate Pool Capture & Target +EV Odds BEFORE committing stakes (exact per-side split math)
        hero_pool_pts = int(analysis.get("hero_pool_pts", 0) or 0)
        feeder_pool_pts = int(analysis.get("feeder_pool_pts", 0) or 0)
        live_hero_odds = float(analysis.get("hero_odds", 2.0) or 2.0)
        pool_adjust_mode = _allows_pool_adjust_no_skip(streamer, freq_profile, hero_pool_pts, feeder_pool_pts)
        min_ev_odds = 2.40 if strategy == "side_odds_pump" else (1.22 if strategy == "statistical_edge" else (1.30 if strategy in ("consensus_funnel", "contrarian_funnel", "balanced_arbitrage") else 1.0))
        p_est = float(analysis.get("p_est", 0.56) or 0.56)
        dilute = 0.92 if (strategy not in ("controlled_funnel", "side_odds_pump", "random_gamble") and hero_pool_pts >= 20000) else 1.0
        ev_target_raw = 2.08 if strategy == "random_gamble" else max(min_ev_odds, (1.04 / max(0.35, p_est))) / dilute
        ev_cushion_raw = 2.25 if strategy == "random_gamble" else min(2.65, max(ev_target_raw, (1.18 / max(0.35, p_est)) / dilute))

        capture_ratio = total_mains_stake / max(1, total_mains_stake + hero_pool_pts)
        if capture_ratio >= 0.35 or hero_pool_pts < 40000:
            capture_mode = "HIGH_CAPTURE"
            base_feed_pct, base_feed_cap = 0.75, 8000
        elif capture_ratio >= 0.15 or hero_pool_pts < 120000:
            capture_mode = "MEDIUM_CAPTURE"
            base_feed_pct, base_feed_cap = 0.45, 3500
        else:
            capture_mode = "WHALE_CROWDED_LIGHT"
            base_feed_pct, base_feed_cap = 0.15, 500

        late_mains_only = bool(analysis.get("late_mains_only"))
        consec_losses = int(freq_profile.get("consecutive_losses", 0) or 0)
        feeder_rebound_mult = 1.45 if consec_losses >= 2 else (1.25 if consec_losses == 1 else 1.0)
        max_feed_pct = 0.92 if consec_losses >= 2 else (0.88 if consec_losses == 1 else 0.80)
        # Never shrink feeders during a Main loss brake: Feeders just won on the opposite side, so push harder!
        base_feeder_mult = 1.0 if freq_profile.get("loss_brake_active") else max(0.85, freq_mult)
        feeder_freq_mult = round(base_feeder_mult * feeder_rebound_mult, 2)

        def _plan_feeder_orders(mains_stake_val: int, cap_ratio_val: float, force_odds_pump: bool = False):
            orders = []
            hero_pump = 0
            opp_pump = 0
            if late_mains_only and not pool_adjust_mode:
                return orders, hero_pump, opp_pump
            eff_light_pct = min(0.30, base_feed_pct * feeder_rebound_mult) if capture_mode == "WHALE_CROWDED_LIGHT" else base_feed_pct
            eff_light_cap = int(base_feed_cap * feeder_rebound_mult) if capture_mode == "WHALE_CROWDED_LIGHT" else base_feed_cap
            for idx, acc in enumerate(other_accs):
                balance = acc.get("actual_pts", 0)
                if balance < 10:
                    continue
                if strategy == "controlled_funnel":
                    out_id, out_title, role = feeder_id, feeder_title, "FEEDER_DONOR"
                    amt = max(10, min(self.max_feeder_bet, int(balance * self.feeder_bet_pct)))
                elif strategy == "side_odds_pump":
                    out_id, out_title, role = feeder_id, feeder_title, "SIDE_ODDS_PUMP"
                    amt = max(10, min(balance, 50000, int(balance * 0.98)))
                elif force_odds_pump:
                    # Unlock full opposite-side Feeder firepower (up to 92% / 15k) to lift low Kick odds toward +EV
                    out_id, out_title, role = feeder_id, feeder_title, "ODDS_ADJUST_PUMP"
                    amt = max(10, min(balance, 15000, int(balance * 0.92)))
                elif strategy == "statistical_edge":
                    pick_hero_side = (idx % 10 == 0)
                    out_id = hero_id if pick_hero_side else feeder_id
                    out_title = hero_title if pick_hero_side else feeder_title
                    role = "ARBITRAGE_HEDGE" if pick_hero_side else "ODDS_PUMP"
                    eff_pct = min(max_feed_pct, eff_light_pct * feeder_freq_mult)
                    eff_cap = int(base_feed_cap * feeder_freq_mult) if capture_mode != "WHALE_CROWDED_LIGHT" else eff_light_cap
                    amt = max(10, min(balance, eff_cap, int(balance * eff_pct)))
                elif strategy == "random_gamble":
                    pick_hero_side = (idx % 2 == 0)
                    out_id = hero_id if pick_hero_side else feeder_id
                    out_title = hero_title if pick_hero_side else feeder_title
                    role = "COINFLIP_HEDGE_HERO" if pick_hero_side else "COINFLIP_HEDGE_FEEDER"
                    amt = max(10, min(250, int(balance * 0.15)))
                elif strategy in ("consensus_funnel", "contrarian_funnel"):
                    out_id, out_title, role = feeder_id, feeder_title, "FEEDER_SURGE" if feeder_rebound_mult > 1.0 else "FEEDER_DONOR"
                    eff_pct = min(max_feed_pct, eff_light_pct * feeder_freq_mult)
                    eff_cap = int(max(self.max_feeder_bet, base_feed_cap) * feeder_freq_mult) if capture_mode != "WHALE_CROWDED_LIGHT" else eff_light_cap
                    amt = max(10, min(balance, eff_cap, int(balance * eff_pct)))
                else:
                    if mains_stake_val >= 3000 or feeder_rebound_mult > 1.0:
                        pick_hero_side = (idx % 20 == 0) if (cap_ratio_val >= 0.45 or feeder_rebound_mult > 1.0) else (idx % 10 == 0)
                        eff_pct = min(max_feed_pct, eff_light_pct * feeder_freq_mult)
                        eff_cap = int(base_feed_cap * feeder_freq_mult) if capture_mode != "WHALE_CROWDED_LIGHT" else eff_light_cap
                    else:
                        pick_hero_side = (idx % 4 == 0)
                        eff_pct = 0.30 * feeder_freq_mult
                        eff_cap = 1500
                    out_id = hero_id if pick_hero_side else feeder_id
                    out_title = hero_title if pick_hero_side else feeder_title
                    role = "ARBITRAGE_HEDGE" if pick_hero_side else ("FEEDER_SURGE" if feeder_rebound_mult > 1.0 else "LIQUIDITY_DONOR")
                    amt = max(10, min(balance, eff_cap, int(balance * eff_pct)))

                if out_id == hero_id:
                    hero_pump += amt
                else:
                    opp_pump += amt
                orders.append((acc, out_id, out_title, role, amt))

            def _scale_opp_orders(target_opp: int):
                if target_opp < 50:
                    kept_hero = [o for o in orders if o[1] == hero_id]
                    return kept_hero, hero_pump, 0
                scale = target_opp / max(1, opp_pump)
                scaled_orders = []
                new_opp_pump = 0
                for acc, oid, otitle, role, amt in orders:
                    if oid == hero_id:
                        scaled_orders.append((acc, oid, otitle, role, amt))
                        continue
                    s_amt = int(amt * scale)
                    if s_amt >= 10:
                        scaled_orders.append((acc, oid, otitle, role, s_amt))
                        new_opp_pump += s_amt
                return scaled_orders, hero_pump, new_opp_pump

            if strategy == "side_odds_pump" and opp_pump > 0:
                # Pump opposite feeders aggressively toward ~22.0x so settled Kick odds stay 10x-20x even after late chat bets
                hero_side_total = max(1, hero_pool_pts + mains_stake_val + hero_pump)
                needed_for_22x = max(0, int(21.0 * hero_side_total) - feeder_pool_pts)
                if opp_pump > needed_for_22x:
                    return _scale_opp_orders(needed_for_22x)
            elif mains_stake_val < 1500 and strategy not in ("side_odds_pump", "controlled_funnel"):
                # Low-Main Feeder Conservation Guard: avoid burning 50k+ feeders when Mains are broke/micro (<1.5k)
                if mains_stake_val <= 0:
                    return [], 0, 0
                opp_cap = max(1500, mains_stake_val * 4)
                if opp_pump > opp_cap:
                    return _scale_opp_orders(opp_cap)
            elif force_odds_pump and opp_pump > 0:
                # Trim proportionally only if full pump overshoots +EV cushion (keeps surplus feeders when pool is small)
                hero_side_total = max(1, hero_pool_pts + mains_stake_val + hero_pump)
                needed_for_ev = max(0, int((ev_cushion_raw - 1.0) * hero_side_total) - feeder_pool_pts)
                if opp_pump > needed_for_ev >= 50:
                    return _scale_opp_orders(needed_for_ev)
            return orders, hero_pump, opp_pump

        planned_feeders, est_hero_feed, est_opp_feed = _plan_feeder_orders(total_mains_stake, capture_ratio)
        hero_den_pre = max(1, hero_pool_pts + total_mains_stake + est_hero_feed)
        total_est_pre = hero_den_pre + feeder_pool_pts + est_opp_feed
        pre_projected_odds = (total_est_pre / hero_den_pre) if total_est_pre > 0 else live_hero_odds

        if (
            pool_adjust_mode
            and total_mains_stake >= 1500
            and strategy not in ("side_odds_pump", "controlled_funnel")
            and (hero_pool_pts + feeder_pool_pts) > 0
            and pre_projected_odds < ev_target_raw
        ):
            capture_mode = "ODDS_ADJUST_PUMP"
            planned_feeders, est_hero_feed, est_opp_feed = _plan_feeder_orders(total_mains_stake, capture_ratio, force_odds_pump=True)
            hero_den_pre = max(1, hero_pool_pts + total_mains_stake + est_hero_feed)
            total_est_pre = hero_den_pre + feeder_pool_pts + est_opp_feed
            pre_projected_odds = (total_est_pre / hero_den_pre) if total_est_pre > 0 else live_hero_odds
            logger.info(
                f"📈 [FeederOddsAdjust] {streamer}: target_raw={ev_target_raw:.2f}x (p={p_est:.2f}) — unlocked ODDS_ADJUST_PUMP "
                f"(+{est_opp_feed:,} feeders on opp -> est {pre_projected_odds:.2f}x)"
            )

        worker_batches: Dict[Any, List[Dict[str, Any]]] = {}
        feeder_meta: Dict[str, Dict[str, Any]] = {}
        if planned_feeders and (pool_adjust_mode or (not late_mains_only and pre_projected_odds >= 1.05)):
            for acc, out_id, out_title, role, amt in planned_feeders:
                alias = acc["alias"]
                w = acc["worker"]
                worker_batches.setdefault(w, []).append({
                    "alias": alias,
                    "streamer": streamer,
                    "outcome_id": out_id,
                    "amount": amt,
                })
                feeder_meta[alias] = {"worker": w.name, "role": role, "outcome": out_title, "amount": amt}

        async def dispatch_worker_feeders(w: WorkerNodeClient, items: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
            results = await w.send_bet_batch(items)
            ok_bets = []
            for r in results:
                if isinstance(r, dict) and r.get("success"):
                    al = r.get("alias")
                    meta = feeder_meta.get(al, {})
                    ok_bets.append({
                        "account": al,
                        "worker": meta.get("worker", w.name),
                        "role": meta.get("role", "FEEDER"),
                        "outcome": meta.get("outcome", feeder_title),
                        "amount": r.get("amount", meta.get("amount", 0)),
                        "status": "success",
                    })
            return ok_bets

        # Two-Phase Feeders-First applies to standard 45s+ predictions;
        # Side (5x-10x) & fast <45s bets fire Mains FIRST so snipers never steal odds and fast timers never lock out Mains.
        pred_duration = int(analysis.get("duration", 60) or 60)
        use_two_phase = (
            (strategy not in ("side_odds_pump", "controlled_funnel"))
            and (pred_duration >= 45)
            and (not late_mains_only)
        )
        main_workers = {h["worker"] for h, _ in eligible_mains}
        non_main_feeder_workers = [w for w in worker_batches if use_two_phase and w not in main_workers]
        late_reserve_workers = set(non_main_feeder_workers[-2:]) if len(non_main_feeder_workers) >= 5 else set()
        phase1_batches = {w: items for w, items in worker_batches.items() if w in non_main_feeder_workers and w not in late_reserve_workers}
        post_main_feeder_batches = {w: items for w, items in worker_batches.items() if w not in phase1_batches}

        low_odds_guard = False

        # Fix #3: Pre-Phase-1 Manual Opposite-Side Check (XyroPlayzz self-bet protection — never skip normal predictions)
        pre_manual_opp = int(manual_by_oid.get(feeder_id, 0) or 0)
        if pre_manual_opp >= 1000:
            phase1_batches = {}
            post_main_feeder_batches = {}
            low_odds_guard = True
            logger.warning(
                f"🛑 [SelfBetGuard-Pre] {streamer}: XyroPlayzz already bet {pre_manual_opp:,} on opposite side — aborting Mains & Feeders!"
            )

        t_start = time.time()
        phase1_hero_landed = 0
        phase1_opp_landed = 0
        if phase1_batches:
            logger.info(
                f"🚀 [Phase1-FeedersFirst] {streamer}: dispatching {sum(len(v) for v in phase1_batches.values())} feeders across "
                f"{len(phase1_batches)} workers (7.5s window) before sizing Mains..."
            )
            p1_tasks = [asyncio.wait_for(dispatch_worker_feeders(w, items), timeout=7.5) for w, items in phase1_batches.items()]
            p1_res = await asyncio.gather(*p1_tasks, return_exceptions=True)
            for res_list in p1_res:
                if isinstance(res_list, list):
                    for b in res_list:
                        executed_bets.append(b)
                        if b.get("outcome") == hero_title:
                            phase1_hero_landed += int(b.get("amount", 0) or 0)
                        else:
                            phase1_opp_landed += int(b.get("amount", 0) or 0)

            await asyncio.sleep(0.4)
            live_after_f = await asyncio.to_thread(self.fetch_streamer_prediction, streamer)
            live_pred_f = (live_after_f.get("prediction") or live_after_f.get("data", {}).get("prediction") or live_after_f) if isinstance(live_after_f, dict) else None
            if isinstance(live_pred_f, dict) and live_pred_f.get("id") == pred_id:
                p_outs = live_pred_f.get("outcomes") or []
                live_manual_f = self._extract_manual_self_bets(p_outs)
                if live_manual_f:
                    manual_by_oid = live_manual_f
                h_real_f = next((int(o.get("total_vote_amount", 0) or 0) for o in p_outs if o.get("id") == hero_id), None)
                f_real_f = next((int(o.get("total_vote_amount", 0) or 0) for o in p_outs if o.get("id") == feeder_id), None)
                if h_real_f is not None and f_real_f is not None:
                    hero_pool_pts = h_real_f
                    feeder_pool_pts = f_real_f
                    tot_f = sum(int(o.get("total_vote_amount", 0) or 0) for o in p_outs)
                    if h_real_f > 0 and tot_f > 0:
                        live_hero_odds = round(tot_f / h_real_f, 2)
                else:
                    hero_pool_pts += phase1_hero_landed
                    feeder_pool_pts += phase1_opp_landed
            else:
                hero_pool_pts += phase1_hero_landed
                feeder_pool_pts += phase1_opp_landed

        rem_hero_feed = sum(it["amount"] for items in post_main_feeder_batches.values() for it in items if it["outcome_id"] == hero_id)
        rem_opp_feed = sum(it["amount"] for items in post_main_feeder_batches.values() for it in items if it["outcome_id"] != hero_id)

        def _eval_post_odds(mains_val: int):
            h_den = max(1, hero_pool_pts + mains_val + rem_hero_feed)
            tot_p = h_den + feeder_pool_pts + rem_opp_feed
            raw_o = (tot_p / h_den) if tot_p > 0 else live_hero_odds
            # Late-public crowd buffer (0.92x): public chat keeps adding onto crowded US/YES in final ~15s
            if strategy not in ("controlled_funnel", "side_odds_pump", "random_gamble") and hero_pool_pts >= 20000:
                eff_o = round(raw_o * 0.92, 3)
            else:
                eff_o = round(raw_o, 3)
            return round(raw_o, 3), eff_o

        projected_odds, effective_odds = _eval_post_odds(total_mains_stake)

        # Conditional LOSS_BRAKE: on genuine strong >= 2.05x recovery spots, don't crush stake down to ~1k
        strong_recovery_spot = (confluence_mode in ("CONFLUENCE_AGREE", "LEARNED_CONTRARIAN", "FORM_OVERRIDE")) and (effective_odds >= 2.05)
        active_freq_mult = freq_mult
        if freq_profile.get("loss_brake_active") and strong_recovery_spot and not low_odds_guard:
            active_freq_mult = max(0.85, freq_mult)
            main_batches, main_meta, total_mains_stake = _build_main_batches(active_freq_mult)
            projected_odds, effective_odds = _eval_post_odds(total_mains_stake)

        def _apply_safe_floor_mains(floor_pct: float = 0.05, max_floor: int = 2000) -> int:
            """Caps funded Mains to a disciplined safe proper floor without ever skipping."""
            new_tot = 0
            for _, items in main_batches.items():
                for it in items:
                    meta = main_meta[it["alias"]]
                    bal = int(meta.get("balance", 0) or 0)
                    rank_n = int(meta.get("rank", 1) or 1)
                    s_cap = meta.get("surplus_cap")
                    nxt_m = _next_reward_target(streamer, bal)
                    if rank_n == 1 and bal >= 3000:
                        cap_amt = max(1000, min(max_floor, int(bal * floor_pct)))
                    else:
                        cap_amt = max(10, min(500, int(bal * floor_pct)))
                    if s_cap is None and nxt_m and (nxt_m - bal) <= 3000:
                        cap_amt = min(cap_amt, max(1000, min(1500, max(10, nxt_m - bal) + 400)))
                    if s_cap is not None:
                        cap_amt = min(cap_amt, s_cap)
                    it["amount"] = max(10, min(bal, min(it["amount"], cap_amt)))
                    if rank_n == 1 and bal >= 3000 and s_cap is None:
                        it["amount"] = max(1000, it["amount"])
                    meta["amount"] = it["amount"]
                    new_tot += it["amount"]
            return new_tot

        if low_odds_guard and total_mains_stake > 0:
            total_mains_stake = 0
            main_batches = {}
            eligible_mains = []
        elif hero_pool_pts > 0 and effective_odds < min_ev_odds and total_mains_stake > 0:
            dilute_live = 0.92 if (strategy not in ("controlled_funnel", "side_odds_pump", "random_gamble") and hero_pool_pts >= 20000) else 1.0
            req_raw = min_ev_odds / dilute_live
            feeder_total = feeder_pool_pts + rem_opp_feed
            max_ev_mains = int(feeder_total / max(0.05, req_raw - 1.0)) - (hero_pool_pts + rem_hero_feed)
            if max_ev_mains >= 1000 and total_mains_stake > max_ev_mains:
                scale = max_ev_mains / total_mains_stake
                total_mains_stake = 0
                for _, items in main_batches.items():
                    for it in items:
                        it["amount"] = max(10, int(it["amount"] * scale))
                        main_meta[it["alias"]]["amount"] = it["amount"]
                        total_mains_stake += it["amount"]
                projected_odds, effective_odds = _eval_post_odds(total_mains_stake)
                logger.info(
                    f"⚖️ [EVTrim] {streamer} trimmed Mains to {total_mains_stake:,} pts to hold eff_odds={effective_odds:.2f}x >= {min_ev_odds:.2f}x"
                )
            else:
                total_mains_stake = _apply_safe_floor_mains(floor_pct=0.05, max_floor=1500)
                projected_odds, effective_odds = _eval_post_odds(total_mains_stake)
                logger.info(
                    f"⚖️ [MinEVFloor] {streamer} '{analysis.get('title')}' eff_odds={effective_odds:.2f}x < {min_ev_odds:.2f}x "
                    f"— placing safe floor={total_mains_stake:,} (mode={capture_mode}, no skip)"
                )

        # Phase 2: Real-Time Odds Recovery + Profit Aim + Reserve + Faster 0.70x Kelly Sizing (never skip)
        if not low_odds_guard and strategy not in ("controlled_funnel", "side_odds_pump", "random_gamble") and total_mains_stake > 0:
            ev_edge = (p_est * effective_odds) - 1.0
            if ev_edge <= 0.025:
                # Near-fair (~1.85x+ / EV >= -3%) gets a meaningful 8% (1.5k-4k) growth floor; deep chalk stays tighter at 5% (1k-2.2k)
                near_fair = (ev_edge >= -0.03)
                fl_pct = 0.08 if near_fair else 0.05
                fl_max = 4000 if near_fair else 2200
                total_mains_stake = _apply_safe_floor_mains(floor_pct=fl_pct, max_floor=fl_max)
                projected_odds, effective_odds = _eval_post_odds(total_mains_stake)
                logger.info(
                    f"📐 [KellyFloor] {streamer} '{analysis.get('title')}' p_est={p_est:.2f} @ eff={effective_odds:.2f}x (raw={projected_odds:.2f}x, "
                    f"EV={ev_edge*100:+.1f}%) — placing {'growth' if near_fair else 'chalk'}-floor={total_mains_stake:,} (mode={capture_mode}, no skip)"
                )
            else:
                kelly_full = ev_edge / max(0.25, effective_odds - 1.0)
                kelly_pct = max(0.05, 0.70 * kelly_full)
                prev_stake = total_mains_stake
                new_stake = 0
                for _, items in main_batches.items():
                    for it in items:
                        bal = int(main_meta[it["alias"]].get("balance", 0) or 0)
                        rank_n = int(main_meta[it["alias"]].get("rank", 1) or 1)
                        if bal >= 3000:
                            if freq_profile.get("loss_brake_active"):
                                max_bank_pct = 0.18 if strong_recovery_spot else 0.14
                            else:
                                max_bank_pct = 0.22 if bal < 45000 else 0.26
                            kelly_cap = max(1500, int(bal * min(max_bank_pct, kelly_pct)))
                            recover_need = max(0, peak_bal - bal) if rank_n == 1 else 0
                            profit_aim = max(1500, int(bal * 0.15))
                            target_net_profit = int((recover_need * 0.55) + profit_aim)
                            recovery_stake = int(target_net_profit / max(0.20, effective_odds - 1.0))
                            # On strong +EV (>+4%), guarantee at least 12% of bankroll (within max_bank_pct) and size UP cleanly if safe
                            min_pct = 0.12 if ev_edge >= 0.04 else 0.08
                            floor_ev = min(int(bal * max_bank_pct), max(1500, int(bal * min_pct)))
                            rec_cap = max(floor_ev, min(kelly_cap, recovery_stake))
                            s_cap_i = main_meta[it["alias"]].get("surplus_cap")
                            nxt_i = _next_reward_target(streamer, bal)
                            near_fin_i = bool(s_cap_i is None and nxt_i and (nxt_i - bal) <= 3000)
                            if near_fin_i:
                                rec_cap = min(rec_cap, max(1000, min(1500, max(10, nxt_i - bal) + 400)))
                            if s_cap_i is not None:
                                rec_cap = min(rec_cap, s_cap_i)
                            if it["amount"] > rec_cap or (ev_edge >= 0.04 and rank_n == 1 and it["amount"] < rec_cap and s_cap_i is None and not near_fin_i):
                                target_amt = min(bal, 12000, rec_cap) if it["amount"] < rec_cap else rec_cap
                                it["amount"] = target_amt
                                main_meta[it["alias"]]["amount"] = target_amt
                        new_stake += it["amount"]
                if new_stake != prev_stake:
                    total_mains_stake = new_stake
                    projected_odds, effective_odds = _eval_post_odds(total_mains_stake)

        # Ensure funded Lead Main (>=3k) never fires a tiny <1k dust bet — unless capped by RewardLock or chalk trap (<1.35x)
        chalk_trap = bool(
            projected_odds < 1.35
            and strategy not in ("controlled_funnel", "statistical_edge")
            and (freq_tier == "HIGH" or int(analysis.get("outcomes_count", 2) or 2) >= 3)
        )
        if not low_odds_guard and eligible_mains and chalk_trap:
            new_tot_chalk = 0
            for _, items in main_batches.items():
                for it in items:
                    if it["amount"] > 500:
                        it["amount"] = 500
                        main_meta[it["alias"]]["amount"] = 500
                    new_tot_chalk += it["amount"]
            if new_tot_chalk != total_mains_stake:
                total_mains_stake = new_tot_chalk
                projected_odds, effective_odds = _eval_post_odds(total_mains_stake)
                logger.info(
                    f"🛑 [ChalkTrapCap] {streamer}: {projected_odds:.2f}x < 1.35x ({freq_tier}) — capped Mains <= 500 (total={total_mains_stake:,})"
                )
        elif not low_odds_guard and eligible_mains:
            lead_al_chk = eligible_mains[0][0]["alias"]
            lead_w_chk = eligible_mains[0][0]["worker"]
            lead_bal_chk = int(main_meta[lead_al_chk].get("balance", 0) or 0)
            lead_amt_chk = int(main_meta[lead_al_chk].get("amount", 0) or 0)
            surplus_cap_chk = main_meta[lead_al_chk].get("surplus_cap")
            if lead_bal_chk >= 3000 and 0 < lead_amt_chk < 1000 and surplus_cap_chk is None:
                bumped_amt = min(lead_bal_chk, 1000)
                total_mains_stake = max(0, total_mains_stake - lead_amt_chk + bumped_amt)
                main_meta[lead_al_chk]["amount"] = bumped_amt
                for it in main_batches.get(lead_w_chk, []):
                    if it["alias"] == lead_al_chk:
                        it["amount"] = bumped_amt
                projected_odds, effective_odds = _eval_post_odds(total_mains_stake)
                logger.info(f"📏 [ProperStakeFloor] {streamer}: bumped Lead Main {lead_amt_chk:,} -> {bumped_amt:,} (>= 1,000 proper stake)")

        # Fix #3: SelfBetGuard — subtract manual Kick bets (e.g. XyroPlayzz) before sending Lead Main
        manual_hero_pts = int(manual_by_oid.get(hero_id, 0) or 0)
        manual_opp_pts = int(manual_by_oid.get(feeder_id, 0) or 0)
        if (manual_hero_pts > 0 or manual_opp_pts > 0) and eligible_mains:
            lead_alias = eligible_mains[0][0]["alias"]
            lead_w = eligible_mains[0][0]["worker"]
            orig_amt = int(main_meta[lead_alias]["amount"])
            if manual_opp_pts >= 1000:
                new_amt = 0
                logger.warning(f"🛑 [SelfBetGuard] {streamer}: XyroPlayzz already bet {manual_opp_pts:,} on opposite side — skipping {lead_alias}!")
            elif manual_hero_pts > 0:
                new_amt = max(0, orig_amt - manual_hero_pts)
                logger.info(f"🛡️ [SelfBetGuard] {streamer}: XyroPlayzz already has {manual_hero_pts:,} on Kick — adjusted {lead_alias} {orig_amt:,} -> {new_amt:,}")
            else:
                new_amt = orig_amt
            if new_amt != orig_amt:
                total_mains_stake = max(0, total_mains_stake - orig_amt + (new_amt if new_amt >= 10 else 0))
                if new_amt < 10:
                    main_meta[lead_alias]["amount"] = 0
                    main_batches[lead_w] = [it for it in main_batches.get(lead_w, []) if it["alias"] != lead_alias]
                    eligible_mains = [pair for pair in eligible_mains if pair[0]["alias"] != lead_alias]
                else:
                    main_meta[lead_alias]["amount"] = new_amt
                    for it in main_batches.get(lead_w, []):
                        if it["alias"] == lead_alias:
                            it["amount"] = new_amt

        capture_ratio = total_mains_stake / max(1, total_mains_stake + hero_pool_pts)
        if eligible_mains:
            lead_al = eligible_mains[0][0]["alias"]
            lead_amt = main_meta[lead_al]["amount"]
            lead_bal = main_meta[lead_al]["balance"]
            rec_need_log = max(0, peak_bal - lead_bal)
            aim_profit = int(lead_amt * max(0.0, effective_odds - 1.0))
            left_after = max(0, lead_bal - lead_amt)
            logger.info(
                f"📐 [RecoveryPlan] {streamer}: real_odds={projected_odds:.2f}x eff_odds={effective_odds:.2f}x | "
                f"recover_need={rec_need_log:,} | stake={lead_amt:,} | aim_profit=+{aim_profit:,} | left_after={left_after:,}"
            )

        # 1. Dispatch Tiered Main Collectors (First 8 Accounts)
        async def dispatch_main_collectors() -> List[Dict[str, Any]]:
            if not eligible_mains:
                return []

            solo_tag = f" | SOLO_FINISH→{solo_finish_target:,}" if solo_finish_target else ""
            brake_tag = " | RECOVERY_2X_LIFT" if (freq_profile.get("loss_brake_active") and strong_recovery_spot) else (" | LOSS_BRAKE" if freq_profile.get("loss_brake_active") else "")
            conf_tag = f" | {confluence_mode} x{confluence_mult:.2f} p={p_est:.2f}" + (f" [{form_tag}]" if form_tag else "")
            logger.info(
                f"🏆 Main Collector Group ({len(eligible_mains)}/{len(hero_accs)} on {streamer} | "
                f"freq={freq_tier} {freq_profile['preds_per_hour']}/hr x{active_freq_mult}{solo_tag}{brake_tag}{conf_tag} | mains_stake={total_mains_stake:,}): "
                + ", ".join(f"#{main_meta[h['alias']]['rank']} {h['alias']}={main_meta[h['alias']]['amount']:,}" for h, _ in eligible_mains)
            )

            ok_mains: List[Dict[str, Any]] = []
            placed_aliases = set()
            timed_out_aliases = set()
            async with self._main_dispatch_lock:
                for w, items in main_batches.items():
                    dedup_items = []
                    for it in items:
                        dkey = (pred_id, it["alias"])
                        if dkey not in self._dispatched_main_keys:
                            self._dispatched_main_keys.add(dkey)
                            dedup_items.append(it)
                        else:
                            timed_out_aliases.add(it["alias"])
                    if len(self._dispatched_main_keys) > 500:
                        self._dispatched_main_keys = set(list(self._dispatched_main_keys)[-250:])
                    if not dedup_items:
                        continue

                    results = await w.send_bet_batch(dedup_items)
                    for r in results:
                        if not isinstance(r, dict):
                            continue
                        al = r.get("alias")
                        if r.get("success"):
                            placed_aliases.add(al)
                            amt_used = r.get("amount", main_meta[al]["amount"])
                            ok_mains.append({
                                "account": al,
                                "worker": w.name,
                                "role": "PRIMARY_HERO_COLLECTOR",
                                "outcome": hero_title,
                                "amount": amt_used,
                                "status": "success",
                            })
                        elif r.get("timed_out"):
                            timed_out_aliases.add(al)
                            logger.warning(f"⏳ [TimeoutGuard] Worker {w.name} timed out for [{al}] on {streamer} — skipping direct fallback to prevent double-bet!")

            missed = [
                h for h, _ in eligible_mains
                if h["alias"] not in placed_aliases and h["alias"] not in timed_out_aliases
            ]
            if missed:
                from kick_prediction import KickPrediction
                async def _fallback_one(h):
                    h_alias = h["alias"]
                    amt = main_meta[h_alias]["amount"]
                    h_token = self.hero_accounts_map.get(h_alias, {}).get("token") or (self.hero_token if h_alias == self.hero_alias else None)
                    if not h_token:
                        return None
                    try:
                        # Re-verify live Kick balance before direct fallback so RewardLockShield is never breached
                        live_check = await asyncio.to_thread(self.fetch_live_account_points, streamer, h_token)
                        if live_check is not None:
                            s_cap = _reward_lock_surplus(streamer, live_check)
                            had_surplus_lock = main_meta[h_alias].get("surplus_cap") is not None
                            if (had_surplus_lock and s_cap is None) or (s_cap is not None and s_cap < 10):
                                return None
                            if s_cap is not None:
                                amt = min(amt, s_cap)
                            if amt < 10 or live_check < amt:
                                return None
                        pred_client = KickPrediction(proxy=None)
                        ok, _ = await asyncio.to_thread(pred_client.vote_prediction, streamer, hero_id, amt, h_token)
                        if ok:
                            return {
                                "account": h_alias,
                                "worker": h["worker"].name + " (Direct Kick API)",
                                "role": "PRIMARY_HERO_COLLECTOR",
                                "outcome": hero_title,
                                "amount": amt,
                                "status": "success",
                            }
                    except Exception as e:
                        logger.debug(f"Direct fallback error [{h_alias}]: {e}")
                    return None

                fb_res = await asyncio.gather(*[_fallback_one(h) for h in missed], return_exceptions=True)
                for r in fb_res:
                    if isinstance(r, dict):
                        ok_mains.append(r)

            logger.success(
                f"👑 Main Collectors placed {len(ok_mains)}/{len(eligible_mains)} bets on '{hero_title}' "
                f"(total={sum(b['amount'] for b in ok_mains):,} pts)"
            )
            return ok_mains

        if low_odds_guard:
            analysis["auto_executed"] = False
            logger.info(
                f"🛑 [SelfBetAbort] {streamer} '{analysis.get('title')}' — aborted Mains & Feeders due to XyroPlayzz opposite-side bet."
            )
            return

        # Phase 3: Dispatch Main Collectors on clean Miner-2 queue, then any remaining Miner-2 feeders
        surge_tag = f", feeder_surge=x{feeder_rebound_mult:.2f}" if feeder_rebound_mult > 1.0 else ""
        logger.info(
            f"🎯 [PoolCapture] {streamer}: mode={capture_mode} (mains={total_mains_stake:,} vs public_hero={hero_pool_pts:,}, "
            f"share={capture_ratio*100:.1f}%, real_post={projected_odds:.2f}x, eff={effective_odds:.2f}x, freq={freq_tier} x{active_freq_mult}{surge_tag})"
        )

        main_res = await dispatch_main_collectors()
        if isinstance(main_res, list):
            executed_bets.extend(main_res)

        if post_main_feeder_batches and not low_odds_guard:
            # Anti-sniper late top-up: if non-Main feeder workers were held back and >= 11s remain, wait until T~8.5s
            if late_reserve_workers and not late_mains_only:
                rem_initial = int(analysis.get("remaining_seconds", 0) or 0)
                rem_now = rem_initial - (time.time() - t_start)
                if rem_now >= 11.5:
                    wait_s = min(6.0, max(0.0, rem_now - 8.5))
                    if wait_s > 0.3:
                        logger.info(f"⏳ [LateFeederWave] {streamer}: holding {len(late_reserve_workers)} feeder workers {wait_s:.1f}s to block snipers...")
                        await asyncio.sleep(wait_s)
            # Fix #5: If another channel is simultaneously inflight, skip Miner-2's ~15 feeders so Miner-2 stays clear for Mains
            multi_inflight = len(self._inflight_streamers) > 1
            multi_inflight = len(self._inflight_streamers) > 1
            active_post_batches = {
                w: items for w, items in post_main_feeder_batches.items()
                if not (multi_inflight and w in main_workers)
            }
            if active_post_batches:
                p3_tasks = [dispatch_worker_feeders(w, items) for w, items in active_post_batches.items()]
                p3_res = await asyncio.gather(*p3_tasks, return_exceptions=True)
                for res_list in p3_res:
                    if isinstance(res_list, list):
                        executed_bets.extend(res_list)
        elapsed_sec = round(time.time() - t_start, 2)

        # Fetch REAL-TIME post-bet Kick odds & pool totals right after dispatch
        actual_hero_pool = hero_pool_pts + total_mains_stake + rem_hero_feed
        actual_opp_pool = feeder_pool_pts + rem_opp_feed
        actual_hero_odds = round(projected_odds, 2)
        try:
            post_raw = await asyncio.to_thread(self.fetch_streamer_prediction, streamer)
            post_pred = (post_raw.get("prediction") or post_raw.get("data", {}).get("prediction") or post_raw) if isinstance(post_raw, dict) else None
            if isinstance(post_pred, dict) and post_pred.get("id") == pred_id:
                p_outs = post_pred.get("outcomes") or []
                h_real = next((int(o.get("total_vote_amount", 0) or 0) for o in p_outs if o.get("id") == hero_id), None)
                f_real = next((int(o.get("total_vote_amount", 0) or 0) for o in p_outs if o.get("id") == feeder_id), None)
                tot_real = sum(int(o.get("total_vote_amount", 0) or 0) for o in p_outs)
                if h_real is not None and f_real is not None and h_real > 0 and tot_real > 0:
                    actual_hero_pool = h_real
                    actual_opp_pool = f_real
                    actual_hero_odds = round(tot_real / h_real, 2)
                    analysis["hero_pool_pts"] = h_real
                    analysis["feeder_pool_pts"] = f_real
                    analysis["hero_odds"] = actual_hero_odds
                    analysis["total_points"] = tot_real
        except Exception:
            pass

        # Record in history
        lead_placed_stake = max(
            (int(b.get("amount", 0) or 0) for b in executed_bets if b.get("role") == "PRIMARY_HERO_COLLECTOR"),
            default=0,
        )
        lead_alias_used = eligible_mains[0][0]["alias"] if eligible_mains else None
        history_record = {
            "prediction_id": pred_id,
            "title": analysis["title"],
            "streamer": streamer,
            "category": analysis.get("category", "other"),
            "strategy": strategy,
            "confluence_mode": confluence_mode,
            "confluence_mult": confluence_mult,
            "streamer_form": form_tag,
            "freq_tier": freq_tier,
            "freq_multiplier": freq_mult,
            "capture_mode": capture_mode,
            "capture_share_pct": round(capture_ratio * 100.0, 1),
            "hero_outcome_id": hero_id,
            "hero_outcome_title": hero_title,
            "feeder_outcome_title": feeder_title,
            "lead_account": lead_alias_used,
            "lead_stake": lead_placed_stake,
            "payout_est": int(round(lead_placed_stake * actual_hero_odds)),
            "result": "PENDING",
            "winning_outcome": None,
            "net_profit_est": None,
            "actual_odds": actual_hero_odds,
            "actual_hero_pool": actual_hero_pool,
            "actual_feeder_pool": actual_opp_pool,
            "timestamp": (datetime.now(timezone.utc) + IST_OFFSET).strftime("%H:%M:%S"),
            "total_bets": len(executed_bets),
            "total_points": sum(b["amount"] for b in executed_bets),
            "bets": executed_bets
        }
        self.bet_history.insert(0, history_record)
        if len(self.bet_history) > 50:
            self.bet_history.pop()

        analysis["auto_executed"] = True
        analysis["executed"] = True
        analysis["result"] = "PENDING"
        analysis["executed_bets_count"] = len(executed_bets)
        if executed_bets and lead_placed_stake >= 500:
            self._pending_resolutions[streamer.lower()] = {
                "pred_id": pred_id,
                "hero_outcome_id": hero_id,
                "strategy": strategy,
                "category": analysis.get("category", "other"),
                "title": analysis.get("title", ""),
                "lead_stake": lead_placed_stake,
            }
        self._persist_state(force=True)

        logger.success(
            f"🎉 Fleet Cross-Bet Complete in {elapsed_sec}s! Dispatched {len(executed_bets)} bets on {streamer} | "
            f"Real Kick Odds: {actual_hero_odds:.2f}x (Hero={actual_hero_pool:,} vs Opp={actual_opp_pool:,})"
        )

    async def _post_win_notify_check(self, streamer: str):
        """Immediately checks Lead Main live balance after a win on notify-checkpoint channels (e.g. 80k Harsh)."""
        await asyncio.sleep(1.5)
        for alias in (self.hero_aliases[:2] if self.hero_aliases else [self.hero_alias]):
            tok = (self.hero_accounts_map or {}).get(alias, {}).get("token") or (self.hero_token if alias == self.hero_alias else None)
            if not tok:
                continue
            pts = await asyncio.to_thread(self.fetch_live_account_points, streamer, tok)
            if pts is not None:
                self.check_notify_milestones(streamer, alias, pts)
                break

    def _check_resolved_prediction(self, raw_p: Any, streamer: str):
        """Records every RESOLVED streamer result + watcher accuracy for self-learning and updates pending bet streaks."""
        if not isinstance(raw_p, dict):
            return
        pred = raw_p.get("prediction") or raw_p.get("data", {}).get("prediction") or raw_p
        if not isinstance(pred, dict):
            return

        state = (pred.get("state") or pred.get("status") or "").upper()
        pred_id = pred.get("id")
        resolved_changed = False
        if state == "RESOLVED" and pred.get("winning_outcome_id") and pred_id:
            win_oid = pred["winning_outcome_id"]
            streamer_won = _classify_streamer_win_outcome(
                pred.get("title", ""),
                pred.get("outcomes") or [],
                win_oid,
            )
            if streamer_won is not None:
                self.learning_tracker.record_streamer_game_result(streamer, pred_id, streamer_won)
                resolved_changed = True
            # Also learn whether pre-feeder public watcher money was right or wrong in this category
            snap = self._pred_watcher_picks.pop(pred_id, None)
            if snap and snap.get("watcher_outcome_id"):
                self.learning_tracker.record_category_outcome(
                    streamer,
                    pred_id,
                    snap.get("category", "other"),
                    watcher_won=(win_oid == snap["watcher_outcome_id"]),
                )
                resolved_changed = True

        # Always settle matching bet_history + active_prediction records (even across restarts)
        if pred_id and state in ("RESOLVED", "CANCELLED"):
            win_oid = pred.get("winning_outcome_id")
            win_title = next((o.get("title") for o in (pred.get("outcomes") or []) if o.get("id") == win_oid), None)
            for h_rec in self.bet_history:
                if h_rec.get("prediction_id") == pred_id and h_rec.get("result") in (None, "PENDING"):
                    if state == "CANCELLED":
                        h_rec["result"] = "CANCELLED"
                        h_rec["winning_outcome"] = "Refunded"
                        h_rec["net_profit_est"] = 0
                    elif win_oid:
                        won_h = (win_oid == h_rec.get("hero_outcome_id"))
                        stake_h = int(h_rec.get("lead_stake") or 0)
                        odds_h = float(h_rec.get("actual_odds") or 1.0)
                        h_rec["result"] = "WON" if won_h else "LOST"
                        h_rec["winning_outcome"] = win_title
                        h_rec["net_profit_est"] = int(round(stake_h * max(0.0, odds_h - 1.0))) if won_h else -stake_h
                        self.learning_tracker.record_resolution(
                            streamer,
                            pred_id,
                            won=won_h,
                            category=h_rec.get("category"),
                            stake_amount=stake_h,
                        )
                    resolved_changed = True

            if self.active_prediction and self.active_prediction.get("prediction_id") == pred_id:
                self.active_prediction["pred_state"] = state
                matched_h = next((h for h in self.bet_history if h.get("prediction_id") == pred_id), None)
                if matched_h:
                    self.active_prediction["result"] = matched_h.get("result")
                    self.active_prediction["winning_outcome"] = matched_h.get("winning_outcome")
                    self.active_prediction["net_profit_est"] = matched_h.get("net_profit_est")

        pending = self._pending_resolutions.get(streamer.lower())
        if pending and pred_id == pending["pred_id"]:
            if state in ("ACTIVE", "LOCKED") and self.active_prediction and self.active_prediction.get("prediction_id") == pending["pred_id"]:
                p_outs = pred.get("outcomes") or []
                h_real = next((int(o.get("total_vote_amount", 0) or 0) for o in p_outs if o.get("id") == pending["hero_outcome_id"]), None)
                tot_real = sum(int(o.get("total_vote_amount", 0) or 0) for o in p_outs)
                if h_real and tot_real:
                    self.active_prediction["hero_pool_pts"] = h_real
                    self.active_prediction["feeder_pool_pts"] = max(0, tot_real - h_real)
                    self.active_prediction["total_points"] = tot_real
                    self.active_prediction["hero_odds"] = round(tot_real / h_real, 2)
            if state == "RESOLVED" and pred.get("winning_outcome_id"):
                won = (pred.get("winning_outcome_id") == pending["hero_outcome_id"])
                self.learning_tracker.record_resolution(
                    streamer,
                    pred_id,
                    won=won,
                    category=pending.get("category"),
                    stake_amount=int(pending.get("lead_stake", 0) or 0),
                )
                self._pending_resolutions.pop(streamer.lower(), None)
                resolved_changed = True
                tag = "✅ WON" if won else "❌ LOST"
                logger.info(f"{tag} [Result] {streamer} '{pending['title']}' [{pending['strategy']}]")
                if won and streamer.lower() in _NOTIFY_MILESTONES:
                    try:
                        asyncio.get_running_loop().create_task(self._post_win_notify_check(streamer))
                    except RuntimeError:
                        pass
            elif state == "CANCELLED":
                self._pending_resolutions.pop(streamer.lower(), None)
                resolved_changed = True

        if resolved_changed:
            self._persist_state(force=True)

    async def check_single_streamer(self, streamer: str):
        """Polls a single streamer for active prediction and fires instant auto-bet safely within timer."""
        if streamer in self._inflight_streamers:
            return
        self._inflight_streamers.add(streamer)
        try:
            raw_p = await asyncio.to_thread(self.fetch_streamer_prediction, streamer)
            self._check_resolved_prediction(raw_p, streamer)
            pred_obj = self.parse_prediction(raw_p)
            if not pred_obj:
                return

            analysis = self.analyze_prediction(pred_obj, streamer)
            if not analysis:
                return

            self._recently_live_preds[streamer] = time.time()

            pred_id = pred_obj["id"]
            if pred_id in self.processed_predictions:
                if self.active_prediction and self.active_prediction.get("prediction_id") == pred_id:
                    # Keep the already-placed Hero/Feeder side intact instead of flipping UI after feeders pump pools
                    prev = self.active_prediction
                    outs = pred_obj.get("outcomes") or []
                    h_id = prev.get("hero_outcome_id")
                    f_id = prev.get("feeder_outcome_id")
                    h_out = next((o for o in outs if o.get("id") == h_id), None)
                    f_out = next((o for o in outs if o.get("id") == f_id), None)
                    tot_pts = sum(int(o.get("total_vote_amount", 0) or 0) for o in outs)
                    tot_votes = sum(int(o.get("vote_count", 0) or o.get("voters_count", 0) or 0) for o in outs)
                    if h_out and f_out:
                        h_pts = int(h_out.get("total_vote_amount", 0) or 0)
                        f_pts = int(f_out.get("total_vote_amount", 0) or 0)
                        prev["hero_pool_pts"] = h_pts
                        prev["feeder_pool_pts"] = f_pts
                        prev["total_points"] = tot_pts
                        prev["total_voters"] = tot_votes
                        if h_pts > 0 and tot_pts > 0:
                            prev["hero_odds"] = round(tot_pts / h_pts, 2)
                        if f_pts > 0 and tot_pts > 0:
                            prev["feeder_odds"] = round(tot_pts / f_pts, 2)
                    prev["remaining_seconds"] = pred_obj.get("remaining_seconds", prev.get("remaining_seconds", 0))
                    prev["auto_executed"] = True
                    prev["executed"] = True
                else:
                    analysis["auto_executed"] = True
                    analysis["executed"] = True
                    self.active_prediction = analysis
                return

            if pred_id not in self.first_seen_predictions:
                self.first_seen_predictions[pred_id] = time.time()
                self.learning_tracker.record_prediction(streamer, pred_id)
                logger.info(
                    f"👀 [PredictionDetected] {streamer}: '{analysis.get('title')}' (duration={pred_obj.get('duration')}s, remaining={pred_obj.get('remaining_seconds')}s, voters={analysis.get('total_voters')})"
                )
                if len(self.first_seen_predictions) > 200:
                    # Prune old keys safely
                    self.first_seen_predictions = {k: v for k, v in list(self.first_seen_predictions.items())[-100:]}

            remaining = pred_obj.get("remaining_seconds", 30)
            if remaining < 3:
                return

            duration = pred_obj.get("duration", 60)
            elapsed = pred_obj.get("elapsed_seconds")
            if elapsed is None:
                elapsed = int(time.time() - self.first_seen_predictions.get(pred_id, time.time()))

            voters = analysis.get("total_voters", 0)
            strategy = analysis.get("strategy")

            # Timer-first user-wait window: hold until ~20-26s left so late Phase-2/3 finishes inside T-10s away from snipers.
            if duration < 50:
                late_remaining_trigger = max(16, int(duration * 0.58))
            elif duration <= 75:
                late_remaining_trigger = max(20, duration - 38)
            else:
                late_remaining_trigger = max(21, min(26, duration - 38))

            # Never skip predictions (>= 3s remaining); <13s fires Mains first so Phase 1 never misses lock
            if remaining < 13:
                analysis["late_mains_only"] = True
                should_fire_now = True
            else:
                should_fire_now = (
                    (strategy == "controlled_funnel")
                    or (remaining <= late_remaining_trigger)
                )

            if not should_fire_now:
                analysis["waiting_for_consensus"] = True
                analysis["auto_executed"] = False
                self.active_prediction = analysis
                return

            analysis["waiting_for_consensus"] = False
            self.active_prediction = analysis

            # Mark processed immediately so no duplicate execution
            self.processed_predictions.add(pred_id)
            analysis["auto_executed"] = True

            logger.info(
                f"⚡ [SmartAutoBet] Triggering fleet cross-bet for {streamer} on '{analysis.get('title')}' [{strategy}] (voters={voters}, {remaining}s remaining)..."
            )
            await self.execute_fleet_cross_bet(analysis)
        except Exception as e:
            logger.debug(f"[StreamerCheck] {streamer} notice: {e}")
        finally:
            self._inflight_streamers.discard(streamer)

    async def _on_realtime_prediction(self, streamer: str, ev_name: str, pred: Dict[str, Any]):
        """Handles live Centrifugo PredictionUpdated / PredictionCreated pushes even for overlapping bets."""
        try:
            self._check_resolved_prediction({"prediction": pred}, streamer)
            state = (pred.get("state") or pred.get("status") or "").upper()
            if state == "ACTIVE" and pred.get("id") not in self.processed_predictions:
                asyncio.create_task(self.check_single_streamer(streamer))
        except Exception as e:
            logger.debug(f"[PredictionWS] Event dispatch notice ({streamer}/{ev_name}): {e}")

    async def run_loop(self):
        """Central loop monitoring live predictions concurrently + Centrifugo WS for exact settlements."""
        logger.info("🎲 Master Cross-Bet Engine active: monitoring live predictions concurrently")
        ws_tok = self.hero_token or next(
            (v.get("token") for v in (self.hero_accounts_map or {}).values() if isinstance(v, dict) and v.get("token")),
            None,
        )
        self._pred_ws = KickPredictionStream(self.target_streamers, ws_tok, self._on_realtime_prediction)
        ws_task = asyncio.create_task(self._pred_ws.run_loop()) if ws_tok else None
        await asyncio.sleep(2)
        cycle = 0

        while not self._is_stopped:
            cycle += 1
            try:
                now = time.time()
                live_set = {
                    s for s, ts in list(self._recently_live_preds.items())
                    if (now - ts) < 900
                }
                for w in self.workers:
                    for s_name, is_on in (w.last_status.get("streamers") or {}).items():
                        if is_on:
                            live_set.add(s_name)
                            self.learning_tracker.record_live_observation(s_name)

                # Full sweep every 6 cycles (~15s) or if live_set empty; otherwise poll live_set + 2 rotating channels every 2.5s
                if not live_set or cycle % 6 == 1:
                    to_check = self.target_streamers
                else:
                    offline = [s for s in self.target_streamers if s not in live_set]
                    to_check = [s for s in self.target_streamers if s in live_set]
                    if offline:
                        for offset in range(min(2, len(offline))):
                            to_check.append(offline[(cycle * 2 + offset) % len(offline)])

                tasks = [self.check_single_streamer(s) for s in to_check]
                await asyncio.gather(*tasks, return_exceptions=True)
                if cycle % 48 == 0:
                    self._persist_state(force=True)
            except asyncio.CancelledError:
                if ws_task:
                    ws_task.cancel()
                break
            except Exception as e:
                logger.debug(f"[MasterCrossBet] Loop error: {e}")

            await asyncio.sleep(2.5)
