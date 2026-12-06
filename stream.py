import asyncio
import json
import os
import requests
import websockets
import asyncpg
import aiohttp
from aiohttp import web
import hmac
import html as html_lib
from datetime import datetime, date, timedelta, time
from zoneinfo import ZoneInfo
from collections import deque, defaultdict
import time as time_module
import csv
from pathlib import Path

# ======================================================
# SETTINGS
# ======================================================
SYMBOL = "SPY"
ET = ZoneInfo("America/New_York")
WS_URL = "wss://socket.massive.com/stocks"
MASSIVE_API_KEY = os.environ["MASSIVE_API_KEY"]
POSTGRES_URL = os.environ["POSTGRES_URL"]
DISCORD_WEBHOOK_URL = os.environ["DISCORD_WEBHOOK_URL"]
DISCORD_ZERO_WEBHOOK_URL = os.environ["DISCORD_ZERO_WEBHOOK_URL"]  # Separate channel for zero-size trade alerts
DISCORD_ANCHOR_WEBHOOK_URL = os.environ.get("DISCORD_ANCHOR_WEBHOOK_URL", "")  # High-priority anchor formation alerts
DISCORD_VELOCITY_SPIKE_WEBHOOK_URL = os.environ.get("DISCORD_VELOCITY_SPIKE_WEBHOOK_URL", "")  # Dedicated velocity spike channel (9:25 AM – 4:15 PM ET only)
DISCORD_PHANTOM_WEBHOOK_URL = os.environ.get("DISCORD_PHANTOM_WEBHOOK_URL", "")  # Dedicated phantom print channel (duplicate of main)
DISCORD_PHANTOMSPOT_WEBHOOK_URL = os.environ.get("DISCORD_PHANTOMSPOT_WEBHOOK_URL", "")  # Public PhantomSpot Discord server
PHANTOMSPOT_ALERTS_ENABLED = os.environ.get("PHANTOMSPOT_ALERTS_ENABLED", "false").strip().lower() == "true"  # Toggle for public alerts
TRADIER_API_KEY = os.environ["TRADIER_API_KEY"]

# ======================================================
# OVERNIGHT SESSION (NYSE Arca / Nasdaq 23x5, live Sun Dec 6 2026)
#   Overnight 9 PM–4 AM (Sun–Thu nights) | Early 4–9:30 AM | Core 9:30 AM–4 PM
#   Late 4–8 PM | Closed 8–9 PM
#   A trade at/after 9 PM belongs to the NEXT trading day's trade date.
# ======================================================
# false = overnight phantoms go to private channels only (main + phantom).
# true  = overnight phantoms ALSO go to the public PhantomSpot channel like daytime ones
#         (still subject to PHANTOMSPOT_ALERTS_ENABLED).
OVERNIGHT_PHANTOMS_PUBLIC = os.environ.get("OVERNIGHT_PHANTOMS_PUBLIC", "false").strip().lower() == "true"

# 4:00–4:05 AM "overnight carryover" filter. Built for the old world where overnight ATS
# prints were dumped onto the tape at 4 AM. With a live overnight tape this may hide real
# phantoms — set to false once you've confirmed the 4 AM dump no longer happens.
OVERNIGHT_CARRYOVER_FILTER = os.environ.get("OVERNIGHT_CARRYOVER_FILTER", "true").strip().lower() == "true"

# Range override web page (no redeploy needed). Page lives at https://<railway-domain>/range?key=<token>
# Leave RANGE_OVERRIDE_TOKEN unset to disable the page. Use a long random string.
RANGE_OVERRIDE_TOKEN = os.environ.get("RANGE_OVERRIDE_TOKEN", "").strip()
HTTP_PORT = int(os.environ.get("PORT", "8080"))  # Railway injects PORT

# Nightly range handoff
RANGE_PROPOSE_TIME = time(20, 20)   # 8:20 PM — bot computes + posts the session's high/low
RANGE_LOCK_TIME = time(21, 0)       # 9:00 PM — range goes live for the overnight open
RANGE_DISAGREE_WARN = 0.10          # flag if Massive vs bot-tracked range differ by more than this

# Manual range override via env vars (still supported).
# MANUAL_PREV_LOW / MANUAL_PREV_HIGH = the session's swing low/high
# MANUAL_RANGE_DATE = the trade date of the session those numbers came from (YYYY-MM-DD).
# Values without MANUAL_RANGE_DATE are IGNORED so a stale value can't silently apply on later days.
# A value set on the /range web page wins over the env vars for the same date.
MANUAL_RANGE_DATE = None
if os.environ.get("MANUAL_RANGE_DATE", "").strip():
    try:
        MANUAL_RANGE_DATE = date.fromisoformat(os.environ["MANUAL_RANGE_DATE"].strip())
    except ValueError:
        print("⚠️ Invalid MANUAL_RANGE_DATE (use YYYY-MM-DD), ignoring", flush=True)

MANUAL_PREV_LOW = None
MANUAL_PREV_HIGH = None

if os.environ.get("MANUAL_PREV_LOW"):
    try:
        MANUAL_PREV_LOW = float(os.environ.get("MANUAL_PREV_LOW"))
    except (ValueError, TypeError):
        print("⚠️ Invalid MANUAL_PREV_LOW, ignoring", flush=True)
        MANUAL_PREV_LOW = None

if os.environ.get("MANUAL_PREV_HIGH"):
    try:
        MANUAL_PREV_HIGH = float(os.environ.get("MANUAL_PREV_HIGH"))
    except (ValueError, TypeError):
        print("⚠️ Invalid MANUAL_PREV_HIGH, ignoring", flush=True)
        MANUAL_PREV_HIGH = None

# Dark pool monitoring
DARK_POOL_SIZE_THRESHOLD = 100000  # Alert on dark pool trades above this size

# Velocity divergence settings
VELOCITY_ENABLED = os.environ.get("VELOCITY_ENABLED", "true").lower() in ("true", "1", "yes")

# PHASE 1: Option 1 (Relaxed) - Current settings
# These defaults provide quality signals without being too strict
# All values can be overridden via Railway environment variables
VELOCITY_WINDOW_SEC = int(os.environ.get("VELOCITY_WINDOW_SEC", "60"))  # 60 seconds (was 30)
VELOCITY_DROP_THRESHOLD = float(os.environ.get("VELOCITY_DROP_THRESHOLD", "0.30"))  # 30% drop (was 50%)
VELOCITY_CONFIRMATION_WINDOWS = int(os.environ.get("VELOCITY_CONFIRMATION_WINDOWS", "1"))  # 1 window (was 2)
VELOCITY_COOLDOWN = int(os.environ.get("VELOCITY_COOLDOWN", "300"))  # 5 minutes between alerts
VELOCITY_MIN_TRADES_PER_WINDOW = int(os.environ.get("VELOCITY_MIN_TRADES_PER_WINDOW", "20"))  # 20 trades minimum

# PHASE 2: Option 3 (Institutional Grade) - Coming soon!
# When ready to upgrade, these will enable:
# - OR logic (alert on EITHER trade OR volume drop, not requiring both)
# - Exhaustion detection (new high/low on declining volume)
# - Acceleration divergence (price speeding up while participation slows down)
# Will add 3 types of divergence signals instead of 1 for better coverage!

# Phantom thresholds
PHANTOM_OUTSIDE_PREV = 0.10
PHANTOM_GAP_FROM_CURRENT = 0.25  # Fixed 25 cent gap from current day's range

# Cooldowns
PHANTOM_COOLDOWN = 5
# Debug
LOG_ALL_TRADES = False
LOG_PHANTOM_DIAGNOSTIC = os.environ.get("LOG_PHANTOM_DIAGNOSTIC", "false").lower() in ("true", "1", "yes")

# Zero-size trade logging
ZERO_SIZE_LOGGING_ENABLED = os.environ.get("ZERO_SIZE_LOGGING", "true").lower() in ("true", "1", "yes")

# Anchor detection settings
ANCHOR_ENABLED = os.environ.get("ANCHOR_ENABLED", "true").lower() in ("true", "1", "yes")
ANCHOR_WINDOW_SEC = float(os.environ.get("ANCHOR_WINDOW_SEC", "2"))       # Rolling window in seconds
ANCHOR_THRESHOLD = int(os.environ.get("ANCHOR_THRESHOLD", "1000"))        # Prints in window to trigger
ANCHOR_PRICE_TOLERANCE = float(os.environ.get("ANCHOR_PRICE_TOLERANCE", "0.05"))  # +-$0.05 price bucket
ANCHOR_COOLDOWN = int(os.environ.get("ANCHOR_COOLDOWN", "300"))           # 5 min cooldown per price level

# Print velocity spike detection settings
# Watches ALL zero-size prints for density spikes vs a rolling baseline.
# Independent of AnchorDetector — no shared state, anchor is unaffected.
VELOCITY_SPIKE_ENABLED = os.environ.get("VELOCITY_SPIKE_ENABLED", "true").lower() in ("true", "1", "yes")
VELOCITY_SPIKE_WINDOW_SEC    = int(float(os.environ.get("VELOCITY_SPIKE_WINDOW_SEC",    "120")))   # 2-min detection window
VELOCITY_SPIKE_BASELINE_SEC  = int(float(os.environ.get("VELOCITY_SPIKE_BASELINE_SEC",  "1800")))  # 30-min rolling baseline
VELOCITY_SPIKE_MULTIPLIER    = float(os.environ.get("VELOCITY_SPIKE_MULTIPLIER",    "1.75"))       # fire if count > 1.75x baseline avg
VELOCITY_SPIKE_MIN_BASELINE  = int(float(os.environ.get("VELOCITY_SPIKE_MIN_BASELINE",  "5")))    # need at least 5 completed windows before comparing
VELOCITY_SPIKE_PRICE_GATE    = float(os.environ.get("VELOCITY_SPIKE_PRICE_GATE",    "0.15"))      # require $0.15 price move in window
VELOCITY_SPIKE_COOLDOWN      = int(float(os.environ.get("VELOCITY_SPIKE_COOLDOWN",      "300")))  # 5 min cooldown between alerts

# ======================================================
# SIP CONDITION FILTERING
# ======================================================
IGNORE_CONDITIONS = {
    0, 14, 4, 9, 19, 53, 1, 52
}
PHANTOM_RELEVANT_CONDITIONS = {
    2, 3, 7, 8, 10, 12, 13, 15, 16, 17, 20, 21, 22, 25, 26, 28, 29, 30, 33, 34, 35, 37, 41, 62
}

# ======================================================
# HELPERS
# ======================================================
def to_float(x):
    try:
        return float(x)
    except:
        return None

def ts_str():
    return datetime.now(ET).strftime("%Y-%m-%d %H:%M:%S %Z")

async def _weekend_sleep():
    """
    If it's Saturday, or Sunday before 8:55 PM ET, sleep until Sunday 8:55 PM ET —
    five minutes before the Sunday 9 PM overnight open that starts the trading week.
    Returns immediately otherwise. Call before any websocket reconnect attempt.
    """
    now = datetime.now(ET)
    wd = now.weekday()  # 5=Saturday, 6=Sunday
    wake_time = time(20, 55)
    if wd == 5:
        wake_date = now.date() + timedelta(days=1)
    elif wd == 6 and now.time() < wake_time:
        wake_date = now.date()
    else:
        return  # weekday, or Sunday evening — stay connected

    wake = datetime.combine(wake_date, wake_time, tzinfo=ET)
    sleep_sec = (wake - now).total_seconds()
    print(
        f"💤 Weekend detected ({now.strftime('%A %H:%M ET')}) — "
        f"sleeping {sleep_sec/3600:.1f}h until Sunday 8:55 PM ET (overnight opens 9 PM)",
        flush=True
    )
    await asyncio.sleep(sleep_sec)
    print("⏰ Sunday evening — resuming websocket connection for the overnight open", flush=True)

# ======================================================
# TRADE DATE / SESSION CLOCK (23x5)
# Everything date-related in the bot runs on TRADE DATE, which rolls at 9 PM ET:
#   Mon 9:15 PM trade -> Tuesday's trade date
#   Tue 1:00 AM trade -> Tuesday's trade date
#   Sun 9:00 PM trade -> Monday's trade date
#   Thu 9:00 PM trade -> Friday's trade date (or the next trading day if Friday is a holiday)
# ======================================================
OVERNIGHT_START = time(21, 0)
EARLY_START = time(4, 0)
CORE_START = time(9, 30)
LATE_START = time(16, 0)
LATE_END = time(20, 0)

# Fallback NYSE full-day closures — merged with Massive's /marketstatus/upcoming each day.
# Early-close days (e.g. Christmas Eve) are still trading days, so they're not listed.
_FALLBACK_HOLIDAYS = {
    date(2026, 12, 25), date(2027, 1, 1), date(2027, 1, 18), date(2027, 2, 15),
    date(2027, 3, 26), date(2027, 5, 31), date(2027, 6, 18), date(2027, 7, 5),
    date(2027, 9, 6), date(2027, 11, 25), date(2027, 12, 24),
}
_market_holidays: set = set(_FALLBACK_HOLIDAYS)

def is_trading_day(d: date) -> bool:
    return d.weekday() < 5 and d not in _market_holidays

def next_trading_day(d: date) -> date:
    d = d + timedelta(days=1)
    while not is_trading_day(d):
        d += timedelta(days=1)
    return d

def prev_trading_day(d: date) -> date:
    d = d - timedelta(days=1)
    while not is_trading_day(d):
        d -= timedelta(days=1)
    return d

def trade_date_for(dt: datetime) -> date:
    """Trade date a timestamp belongs to. At/after 9 PM ET -> next trading day."""
    dt = dt.astimezone(ET)
    if dt.time() >= OVERNIGHT_START:
        return next_trading_day(dt.date())
    return dt.date()

def session_for(t: time) -> str:
    """'overnight' | 'early' | 'core' | 'late' | 'closed' for an ET clock time."""
    if t >= OVERNIGHT_START or t < EARLY_START:
        return "overnight"
    if t < CORE_START:
        return "early"
    if t < LATE_START:
        return "core"
    if t < LATE_END:
        return "late"
    return "closed"

def session_window(session_date: date) -> tuple[datetime, datetime]:
    """Full trade-date window: 9 PM the evening before -> 8 PM on the date."""
    start = datetime.combine(session_date - timedelta(days=1), OVERNIGHT_START, tzinfo=ET)
    end = datetime.combine(session_date, LATE_END, tzinfo=ET)
    return start, end

def last_completed_session(now: datetime | None = None) -> date:
    """
    The session whose high/low you'd be setting right now:
      - during the 8–9 PM closure on a trading day: the session that just ended (today)
      - any other time: the session whose range is currently live as the 'previous range'
    """
    now = (now or datetime.now(ET)).astimezone(ET)
    if LATE_END <= now.time() < OVERNIGHT_START and is_trading_day(now.date()):
        return now.date()
    return prev_trading_day(trade_date_for(now))

def current_trade_date_str() -> str:
    return trade_date_for(datetime.now(ET)).strftime('%Y-%m-%d')

async def refresh_market_holidays():
    """Merge Massive's upcoming full-day closures into _market_holidays. Fallback list always kept."""
    try:
        url = "https://api.massive.com/v1/marketstatus/upcoming"
        headers = {"Authorization": f"Bearer {MASSIVE_API_KEY}"}
        loop = asyncio.get_event_loop()
        r = await loop.run_in_executor(None, lambda: requests.get(url, headers=headers, timeout=10))
        if r.status_code != 200:
            print(f"⚠️ Holiday refresh: API returned {r.status_code} — using fallback list", flush=True)
            return
        data = r.json()
        entries = data if isinstance(data, list) else data.get("results", data.get("data", []))
        found = set()
        for entry in entries or []:
            status = str(entry.get("status", "")).lower()
            exch = str(entry.get("exchange", "")).upper()
            if status != "closed" or (exch and exch not in ("NYSE", "NASDAQ")):
                continue
            try:
                found.add(date.fromisoformat(str(entry.get("date", ""))[:10]))
            except ValueError:
                continue
        _market_holidays.update(found)
        print(f"📅 Market holidays loaded: {sorted(d.isoformat() for d in _market_holidays if d >= datetime.now(ET).date())[:6]}", flush=True)
    except Exception as e:
        print(f"⚠️ Holiday refresh error: {e} — using fallback list", flush=True)

# ======================================================
# DISCORD ALERTS
# ======================================================
async def _send_with_retry(url: str, msg: str, label: str, retries: int = 3, delay: float = 2.0):
    """
    Core Discord delivery with retry. All send_discord* functions use this.
    Attempts up to `retries` times with `delay` seconds between attempts.
    Logs each failure and gives up cleanly after all retries are exhausted.
    """
    for attempt in range(1, retries + 1):
        try:
            async with aiohttp.ClientSession() as session:
                resp = await session.post(url, json={"content": msg})
                if resp.status in (200, 204):
                    return  # success
                print(f"⚠️ {label} HTTP {resp.status} (attempt {attempt}/{retries})", flush=True)
        except Exception as e:
            print(f"⚠️ {label} failed: {e} (attempt {attempt}/{retries})", flush=True)
        if attempt < retries:
            await asyncio.sleep(delay)
    print(f"❌ {label} gave up after {retries} attempts", flush=True)

async def send_discord(msg: str):
    await _send_with_retry(DISCORD_WEBHOOK_URL, msg, "Discord")

async def send_discord_zero(msg: str):
    """Send to the dedicated zero-size trade Discord channel (DISCORD_ZERO_WEBHOOK_URL)."""
    await _send_with_retry(DISCORD_ZERO_WEBHOOK_URL, msg, "Discord-zero")

async def send_discord_anchor(msg: str):
    """Send to the high-priority anchor formation channel (DISCORD_ANCHOR_WEBHOOK_URL).
    Falls back to the main Discord channel if anchor webhook not configured."""
    url = DISCORD_ANCHOR_WEBHOOK_URL if DISCORD_ANCHOR_WEBHOOK_URL else DISCORD_WEBHOOK_URL
    await _send_with_retry(url, msg, "Discord-anchor")

async def send_discord_velocity_spike(msg: str):
    """Send to dedicated velocity spike channel. Only active 9:25 AM – 4:15 PM ET."""
    if not DISCORD_VELOCITY_SPIKE_WEBHOOK_URL:
        return
    now_et = datetime.now(ET).time()
    if not (time(9, 25) <= now_et <= time(16, 15)):
        return
    await _send_with_retry(DISCORD_VELOCITY_SPIKE_WEBHOOK_URL, msg, "Discord-velocity-spike")

async def send_discord_phantom(msg: str):
    """Send to dedicated phantom print channel (duplicate of main channel phantom alerts)."""
    if not DISCORD_PHANTOM_WEBHOOK_URL:
        return
    await _send_with_retry(DISCORD_PHANTOM_WEBHOOK_URL, msg, "Discord-phantom")

def public_ok(session: str | None) -> bool:
    """Whether a phantom from this session may go to the public PhantomSpot channel."""
    return session != "overnight" or OVERNIGHT_PHANTOMS_PUBLIC

async def send_discord_phantomspot(msg: str):
    """Send to the public PhantomSpot Discord server. Controlled by PHANTOMSPOT_ALERTS_ENABLED toggle."""
    if not PHANTOMSPOT_ALERTS_ENABLED or not DISCORD_PHANTOMSPOT_WEBHOOK_URL:
        return
    await _send_with_retry(DISCORD_PHANTOMSPOT_WEBHOOK_URL, msg, "Discord-phantomspot")

# ======================================================
# ANCHOR DETECTOR
# Watches zero-size [10|37|41] prints for density spikes
# at a single price level — signals institutional cost basis
# Does NOT touch CSV/JSON — read-only observer of the trade stream
# ======================================================
class AnchorDetector:
    """
    Detects anchor formation: 1000+ zero-size prints at the same price
    (within ANCHOR_PRICE_TOLERANCE) in a rolling ANCHOR_WINDOW_SEC window.

    Fires a high-priority Discord alert the moment the threshold is crossed,
    then stays quiet on that price level for ANCHOR_COOLDOWN seconds.

    Completely separate from ZeroSizeTradeLogger — does not read or write
    any CSV/JSON files. Safe to add/remove without affecting logging.
    """

    def __init__(self):
        # price_bucket -> deque of unix timestamps (float)
        self._buckets: dict[float, deque] = defaultdict(deque)
        # price_bucket -> last alert time (unix float), for cooldown
        self._last_alert: dict[float, float] = {}

    def _get_bucket(self, price: float) -> float:
        """Round price to nearest ANCHOR_PRICE_TOLERANCE to create stable buckets."""
        tol = ANCHOR_PRICE_TOLERANCE
        return round(round(price / tol) * tol, 4)

    def feed(self, price: float, conditions: list, ts_unix: float) -> float | None:
        """
        Call this for every zero-size trade.
        Returns the bucket price if an anchor alert should fire, else None.
        Only tracks prints that include condition 10 (stopped stock / guaranteed fill).
        """
        if not ANCHOR_ENABLED:
            return None
        if 10 not in conditions:
            return None

        bucket = self._get_bucket(price)
        dq = self._buckets[bucket]

        # Append current timestamp
        dq.append(ts_unix)

        # Evict timestamps outside the rolling window
        cutoff = ts_unix - ANCHOR_WINDOW_SEC
        while dq and dq[0] < cutoff:
            dq.popleft()

        count = len(dq)

        # Check threshold
        if count >= ANCHOR_THRESHOLD:
            last = self._last_alert.get(bucket, 0)
            if ts_unix - last >= ANCHOR_COOLDOWN:
                self._last_alert[bucket] = ts_unix
                return bucket  # caller fires the alert

        return None

    def get_count(self, price: float, ts_unix: float) -> int:
        """Return current print count for a price bucket (for use in alert message)."""
        bucket = self._get_bucket(price)
        dq = self._buckets[bucket]
        cutoff = ts_unix - ANCHOR_WINDOW_SEC
        return sum(1 for t in dq if t >= cutoff)




# ======================================================
# PRINT VELOCITY SPIKE DETECTOR
# Watches ALL zero-size prints across any conditions.
# Fires on the main Discord channel when a 2-min print
# count exceeds 1.75x the rolling 30-min baseline AND
# price moved ≥ $0.15 in that same window.
# Completely independent of AnchorDetector — no shared
# state, anchor priority at the open is unaffected.
# ======================================================
class PrintVelocitySpikeDetector:
    """
    Detects institutional velocity spikes in zero-size print flow.

    Algorithm:
      - Maintains a rolling deque of (unix_ts, price) for all zero-size prints.
      - Every time a print arrives, counts how many prints fall in the most
        recent VELOCITY_SPIKE_WINDOW_SEC (2 min) — this is the "current window."
      - Computes the per-window average over the prior VELOCITY_SPIKE_BASELINE_SEC
        (30 min), split into non-overlapping windows — this is the baseline.
      - Fires if:
          current_count > VELOCITY_SPIKE_MULTIPLIER * baseline_avg
          AND price moved >= VELOCITY_SPIKE_PRICE_GATE in the current window.
      - Then respects a VELOCITY_SPIKE_COOLDOWN before firing again.

    Does NOT touch any CSV/JSON files.
    Does NOT share any state with AnchorDetector or ZeroSizeTradeLogger.
    """

    def __init__(self):
        # Rolling deque of (unix_ts: float, price: float) for all zero-size prints
        self._prints: deque = deque()
        # Unix timestamp of last alert fired (float)
        self._last_alert_ts: float = 0.0

    def feed(self, price: float, ts_unix: float) -> dict | None:
        """
        Call this for every zero-size trade (any conditions).
        Returns an alert dict if a spike is detected, else None.

        Alert dict keys:
            current_count  — prints in current 2-min window
            baseline_avg   — avg prints per 2-min window over prior 30 min
            multiplier     — current_count / baseline_avg
            price_move     — abs price swing inside the current window ($)
            price_open     — first price in the current window
            price_close    — latest price (this print)
            direction      — "UP" | "DOWN"
            window_sec     — VELOCITY_SPIKE_WINDOW_SEC
        """
        if not VELOCITY_SPIKE_ENABLED:
            return None

        self._prints.append((ts_unix, price))

        # Evict anything older than baseline + current window
        max_age = VELOCITY_SPIKE_BASELINE_SEC + VELOCITY_SPIKE_WINDOW_SEC
        cutoff_all = ts_unix - max_age
        while self._prints and self._prints[0][0] < cutoff_all:
            self._prints.popleft()

        # ── Current window ──────────────────────────────────────────────
        window_start = ts_unix - VELOCITY_SPIKE_WINDOW_SEC
        current_window_prints = [(t, p) for t, p in self._prints if t >= window_start]
        current_count = len(current_window_prints)

        if current_count == 0:
            return None

        # Price gate — swing within current window
        prices_in_window = [p for _, p in current_window_prints]
        price_open  = prices_in_window[0]
        price_close = prices_in_window[-1]
        price_move  = abs(price_close - price_open)

        # ── Baseline: non-overlapping windows over the prior 30 min ────
        baseline_end   = window_start          # baseline stops where current window starts
        baseline_start = baseline_end - VELOCITY_SPIKE_BASELINE_SEC
        baseline_prints = [(t, p) for t, p in self._prints if baseline_start <= t < baseline_end]

        # Split baseline prints into non-overlapping VELOCITY_SPIKE_WINDOW_SEC buckets
        num_baseline_windows = VELOCITY_SPIKE_BASELINE_SEC // VELOCITY_SPIKE_WINDOW_SEC
        if num_baseline_windows < VELOCITY_SPIKE_MIN_BASELINE:
            return None  # Not enough history yet

        bucket_counts = [0] * num_baseline_windows
        for t, _ in baseline_prints:
            offset = t - baseline_start
            idx = int(offset // VELOCITY_SPIKE_WINDOW_SEC)
            if 0 <= idx < num_baseline_windows:
                bucket_counts[idx] += 1

        baseline_avg = sum(bucket_counts) / num_baseline_windows
        if baseline_avg == 0:
            return None  # Avoid divide-by-zero in completely flat periods

        multiplier = current_count / baseline_avg

        # ── Threshold checks ────────────────────────────────────────────
        if multiplier < VELOCITY_SPIKE_MULTIPLIER:
            return None
        if price_move < VELOCITY_SPIKE_PRICE_GATE:
            return None

        # ── Cooldown ────────────────────────────────────────────────────
        if ts_unix - self._last_alert_ts < VELOCITY_SPIKE_COOLDOWN:
            return None

        self._last_alert_ts = ts_unix

        direction = "UP" if price_close > price_open else "DOWN"

        return {
            "current_count":  current_count,
            "baseline_avg":   round(baseline_avg, 1),
            "multiplier":     round(multiplier, 2),
            "price_move":     round(price_move, 2),
            "price_open":     price_open,
            "price_close":    price_close,
            "direction":      direction,
            "window_sec":     VELOCITY_SPIKE_WINDOW_SEC,
        }


# ======================================================
# ZERO-SIZE TRADE LOGGER
# ======================================================
class ZeroSizeTradeLogger:
    """
    Logs all zero-size trades for analysis
    Creates daily CSV and JSON files for pattern recognition
    Discord alerts are batched into 5-second windows to prevent rate limiting
    """
    def __init__(self, ticker="SPY"):
        self.ticker = ticker
        
        # Use /tmp for Railway ephemeral storage (files persist during deployment)
        # Railway resets /tmp on each deploy, which is fine for daily logs
        self.log_dir = Path("/tmp/zero_size_logs")
        self.log_dir.mkdir(exist_ok=True)
        
        # In-memory storage for session
        self.zero_trades = []

        # --- Structural alert buffer (conditions beyond just [37]) ---
        # Batched into 30s summaries — matches console cadence, reduces Discord noise
        self._batch_buffer = []
        self._last_discord_flush = time_module.time()
        self._discord_flush_interval = 30.0

        # --- [37]-only silent accumulator ---
        # Never pings Discord individually — flushed hourly as a single summary line
        self._trf_buffer = []                          # [37]-only trades since last hourly flush
        self._last_hourly_flush = time_module.time()   # when we last sent the hourly summary
        self._hourly_interval = 3600.0                 # 1 hour in seconds

        # Console log batching — flush every 30 seconds to reduce Railway log volume
        self._console_buffer = []
        self._last_console_flush = time_module.time()
        
        print(f"📊 Zero-size logger initialized. Logs: {self.log_dir}", flush=True)
    
    def get_today_str(self):
        """Current TRADE date string — 9 PM–midnight prints go in the next day's files"""
        return current_trade_date_str()  # trade date (rolls at 9 PM ET), not calendar date
    
    def get_csv_file(self):
        """Get CSV file path for current date"""
        return self.log_dir / f"zero_trades_{self.ticker}_{self.get_today_str()}.csv"
    
    def init_csv(self):
        """Create CSV file with headers if it doesn't exist"""
        csv_file = self.get_csv_file()
        if not csv_file.exists():
            with open(csv_file, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerow([
                    'Timestamp_MS',
                    'Time_EST',
                    'Price',
                    'Size',
                    'Exchange',
                    'Exchange_Name',
                    'Conditions',
                    'Sequence',
                    'SIP_Timestamp',
                    'TRF_Timestamp',
                    'TRF_ID'
                ])
    
    @staticmethod
    def _is_trf_only(conditions: list) -> bool:
        """Returns True if the only condition is [37] — pure TRF reporting artifact."""
        return set(conditions) == {37}

    def queue_discord_alert(self, trade_record):
        """
        Buffer structural (non-[37]) zero-size trades.
        Discord summary fires every 30s via flush_discord_summary().
        [37]-only trades go to the hourly TRF accumulator as before.
        """
        if self._is_trf_only(trade_record['conditions']):
            self._trf_buffer.append(trade_record)
            return
        self._batch_buffer.append(trade_record)

    async def flush_discord_summary(self):
        """
        Send one compact 30s summary of structural zero-size trades to Discord.
        Call from the main loop on every zero-size trade — internally rate-limited.
        Mirrors the console buffer cadence exactly.
        """
        now = time_module.time()
        if now - self._last_discord_flush < self._discord_flush_interval:
            return
        if not self._batch_buffer:
            self._last_discord_flush = now
            return
        batch = list(self._batch_buffer)
        self._batch_buffer.clear()
        self._last_discord_flush = now

        count = len(batch)
        prices = [t['price'] for t in batch]
        lo, hi = min(prices), max(prices)
        # Collect unique condition sets seen in this window
        cond_sets = sorted({
            '|'.join(str(c) for c in t['conditions']) for t in batch if t['conditions']
        })
        conds_str = ', '.join(cond_sets) if cond_sets else '-'
        now_str = datetime.now(ET).strftime("%H:%M:%S ET")
        msg = (
            f"\U0001f50d **Zero-Size 30s Summary** ({now_str})\n"
            f"`{count} trades  |  ${lo:.2f}–${hi:.2f}  |  conds: {conds_str}`"
        )
        await send_discord_zero(msg)

    async def flush_trf_hourly(self):
        """
        Send one compact hourly summary of [37]-only trades. No individual pings.
        Call from the main loop on every trade — internally rate-limited to 1/hour.
        """
        now = time_module.time()
        if now - self._last_hourly_flush < self._hourly_interval:
            return
        if not self._trf_buffer:
            self._last_hourly_flush = now
            return
        batch = list(self._trf_buffer)
        self._trf_buffer.clear()
        self._last_hourly_flush = now
        count = len(batch)
        prices = [t['price'] for t in batch]
        lo, hi, avg = min(prices), max(prices), sum(prices) / count
        now_str = datetime.now(ET).strftime("%H:%M:%S ET")
        msg = (
            f"\U0001f50d **[37]-Only Zero-Size Hourly Summary** ({now_str})\n"
            f"`{count:,} prints  |  ${lo:.2f} – ${hi:.2f}  |  avg ${avg:.2f}`"
        )
        await send_discord_zero(msg)

    def log_zero_trade(self, trade_data):
        """
        Log a zero-size trade to CSV, JSON, and in-memory list.
        Console output is batched — prints a summary line per trade,
        with a periodic flush to avoid flooding Railway logs.
        """
        timestamp_ms = trade_data.get('sip_timestamp', 0)
        timestamp_dt = datetime.fromtimestamp(timestamp_ms / 1000, tz=ET)
        
        trade_record = {
            'timestamp_ms': timestamp_ms,
            'timestamp': timestamp_dt.isoformat(),
            'time_est': timestamp_dt.strftime('%H:%M:%S.%f')[:-3],
            'price': trade_data.get('price'),
            'size': trade_data.get('size'),
            'exchange': trade_data.get('exchange'),
            'exchange_name': self.get_exchange_name(trade_data.get('exchange')),
            'conditions': trade_data.get('conditions', []),
            'sequence': trade_data.get('sequence'),
            'sip_timestamp': trade_data.get('sip_timestamp'),
            'trf_timestamp': trade_data.get('trf_timestamp'),
            'trf_id': trade_data.get('trf_id')
        }
        
        # Add to in-memory list
        self.zero_trades.append(trade_record)
        
        # Write to CSV
        self.write_to_csv(trade_record)
        
        # Buffer for console — flush every 30 seconds instead of printing every trade
        self._console_buffer.append(trade_record)
        
        return trade_record
    
    def write_to_csv(self, record):
        """Append record to CSV file"""
        # Initialize CSV if needed (handles day change)
        self.init_csv()
        csv_file = self.get_csv_file()
        with open(csv_file, 'a', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([
                record['timestamp_ms'],
                record['time_est'],
                record['price'],
                record['size'],
                record['exchange'],
                record['exchange_name'],
                '|'.join(str(c) for c in record['conditions']),  # Join conditions with pipe
                record['sequence'],
                record['sip_timestamp'],
                record['trf_timestamp'],
                record['trf_id']
            ])
    
    def flush_console_buffer(self):
        """
        Print a compact summary of buffered zero-size trades to Railway logs.
        Called every 30 seconds from the main loop — one line per trade instead
        of the old multi-line block, dramatically reducing log volume.
        """
        if not self._console_buffer:
            return
        now = time_module.time()
        if now - self._last_console_flush < 30:
            return  # Not time yet

        batch = list(self._console_buffer)
        self._console_buffer.clear()
        self._last_console_flush = now

        count = len(batch)
        now_str = datetime.now(ET).strftime("%H:%M:%S ET")
        prices = [t['price'] for t in batch]
        lo, hi = min(prices), max(prices)
        # Single summary line regardless of batch size — prevents Railway 500 logs/s limit
        print(f"🔍 Zero-size: {count} trades in last 30s | ${lo:.2f}–${hi:.2f} | {now_str}", flush=True)
    
    def get_exchange_name(self, code):
        """Convert exchange code to readable name"""
        # Massive.com uses numeric exchange codes
        exchanges = {
            1: 'NYSE American',
            2: 'NASDAQ OMX BX',
            3: 'NYSE National',
            4: 'FINRA ADF (Dark Pool)',
            5: 'Market Independent',
            6: 'MIAX',
            7: 'ISE',
            8: 'EDGA',
            9: 'EDGX',
            10: 'LTSE',
            11: 'Chicago',
            12: 'NYSE',
            13: 'NYSE Arca',
            14: 'NASDAQ',
            15: 'NASDAQ Small Cap',
            16: 'NASDAQ Int',
            17: 'MEMX',
            18: 'IEX',
            19: 'CBOE',
            20: 'NASDAQ PSX',
            21: 'BATS Y',
            22: 'BATS'
        }
        return exchanges.get(code, f'Unknown ({code})')
    
    def get_daily_summary(self):
        """Generate summary statistics for the day"""
        if not self.zero_trades:
            return "No zero-size trades recorded today"
        
        # Count by exchange
        exchange_counts = defaultdict(int)
        for trade in self.zero_trades:
            ex = trade['exchange_name']
            exchange_counts[ex] += 1
        
        # Count by price level
        price_counts = defaultdict(int)
        for trade in self.zero_trades:
            price = trade['price']
            price_counts[price] += 1
        
        # Find repeated levels
        repeated_levels = {p: c for p, c in price_counts.items() if c > 1}
        
        # Count by conditions
        condition_counts = defaultdict(int)
        for trade in self.zero_trades:
            for cond in trade['conditions']:
                condition_counts[cond] += 1
        
        summary = f"""
{'='*80}
ZERO-SIZE TRADE SUMMARY - {self.ticker} - {self.get_today_str()}
{'='*80}

Total Zero-Size Trades: {len(self.zero_trades)}

BY EXCHANGE:
{self._format_dict(exchange_counts)}

REPEATED PRICE LEVELS (appears more than once):
{self._format_dict(repeated_levels, prefix='$')}

TOP CONDITIONS:
{self._format_dict(dict(sorted(condition_counts.items(), key=lambda x: x[1], reverse=True)[:10]))}

Price Range: ${min(t['price'] for t in self.zero_trades):.2f} - ${max(t['price'] for t in self.zero_trades):.2f}

First: {self.zero_trades[0]['time_est']}
Last:  {self.zero_trades[-1]['time_est']}

Log files saved to:
CSV:  {self.get_csv_file()}

{'='*80}
"""
        return summary
    
    def _format_dict(self, d, prefix=''):
        """Helper to format dictionary for printing"""
        if not d:
            return "  None"
        return '\n'.join(f"  {prefix}{k}: {v}" for k, v in sorted(d.items(), key=lambda x: x[1], reverse=True))
    
    async def send_csv_to_discord(self):
        """Upload today's CSV file as a Discord attachment to the zero-size channel."""
        csv_file = self.get_csv_file()
        if not csv_file.exists():
            await send_discord_zero("📎 Zero-size CSV not found — no trades were written today.")
            return

        try:
            with open(csv_file, 'rb') as f:
                csv_bytes = f.read()

            filename = csv_file.name
            form = aiohttp.FormData()
            form.add_field(
                'payload_json',
                json.dumps({"content": f"📎 **Zero-Size Trade Log — {self.ticker} {self.get_today_str()}**"}),
                content_type='application/json'
            )
            form.add_field(
                'file',
                csv_bytes,
                filename=filename,
                content_type='text/csv'
            )

            async with aiohttp.ClientSession() as session:
                resp = await session.post(DISCORD_ZERO_WEBHOOK_URL, data=form)
                if resp.status in (200, 204):
                    print(f"📎 Zero-size CSV uploaded to Discord zero channel: {filename}", flush=True)
                else:
                    text = await resp.text()
                    print(f"⚠️ CSV Discord upload failed ({resp.status}): {text}", flush=True)
        except Exception as e:
            print(f"⚠️ CSV Discord upload error: {e}", flush=True)

    async def save_summary(self):
        """Save daily summary to file and upload CSV to Discord (no text summary — CSV is the record)."""
        summary = self.get_daily_summary()
        summary_file = self.log_dir / f"summary_{self.ticker}_{self.get_today_str()}.txt"
        with open(summary_file, 'w') as f:
            f.write(summary)
        # Print only a short confirmation — full summary saved to file above.
        # Printing the full summary floods Railway logs (500 logs/sec limit) and
        # causes messages to be dropped before the CSV upload can complete.
        print(
            f"📊 Zero-size EOD summary saved: {len(self.zero_trades):,} trades → {summary_file.name}",
            flush=True
        )

        # Upload CSV only — no text summary message (file is too large to enumerate in Discord)
        await self.send_csv_to_discord()

        return summary_file

# ======================================================
# DARK POOL TRACKER
# ======================================================
class DarkPoolTracker:
    """
    Tracks large dark pool prints throughout the day
    Generates end-of-day summary ranked by notional value
    """
    def __init__(self, ticker="SPY", size_threshold=100000):
        self.ticker = ticker
        self.size_threshold = size_threshold
        
        # Use /tmp for Railway ephemeral storage
        self.log_dir = Path("/tmp/dark_pool_logs")
        self.log_dir.mkdir(exist_ok=True)
        
        # In-memory storage for session
        self.dark_pool_prints = []
        
        # Batching system for Discord alerts
        self.pending_batch = []  # Prints waiting to be batched
        self.batch_task = None   # Background task for batch delay
        self.batch_delay = 3     # Wait 3 seconds to collect similar prints
        
        print(f"🟣 Dark pool tracker initialized. Threshold: {size_threshold:,} shares", flush=True)
    
    def get_today_str(self):
        """Current TRADE date string — 9 PM–midnight prints go in the next day's files"""
        return current_trade_date_str()  # trade date (rolls at 9 PM ET), not calendar date
    
    def get_csv_file(self):
        """Get CSV file path for current date"""
        return self.log_dir / f"dark_pool_{self.ticker}_{self.get_today_str()}.csv"
        
    def init_csv(self):
        """Create CSV file with headers if it doesn't exist"""
        csv_file = self.get_csv_file()
        if not csv_file.exists():
            with open(csv_file, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerow([
                    'Timestamp_MS',
                    'Time_EST',
                    'Price',
                    'Size',
                    'Notional_Value',
                    'Conditions',
                    'Sequence',
                    'SIP_Timestamp',
                    'TRF_Timestamp'
                ])
    
    def log_dark_pool_print(self, trade_data):
        """
        Log a large dark pool print
        
        Args:
            trade_data: Dictionary with Massive.com trade fields
        
        Returns:
            Complete trade_record with calculated notional value
        """
        timestamp_ms = trade_data.get('sip_timestamp', 0)
        timestamp_dt = datetime.fromtimestamp(timestamp_ms / 1000, tz=ET)
        
        price = trade_data.get('price')
        size = trade_data.get('size')
        notional = price * size
        
        trade_record = {
            'timestamp_ms': timestamp_ms,
            'timestamp': timestamp_dt.isoformat(),
            'time_est': timestamp_dt.strftime('%H:%M:%S.%f')[:-3],
            'price': price,
            'size': size,
            'notional': notional,
            'conditions': trade_data.get('conditions', []),
            'sequence': trade_data.get('sequence'),
            'sip_timestamp': trade_data.get('sip_timestamp'),
            'trf_timestamp': trade_data.get('trf_timestamp')
        }
        
        # Add to in-memory list
        self.dark_pool_prints.append(trade_record)
        
        # Write to CSV
        self.write_to_csv(trade_record)
        
        # Return the complete record for batching
        return trade_record
    
    def write_to_csv(self, record):
        """Append record to CSV file"""
        # Initialize CSV if needed (handles day change)
        self.init_csv()
        csv_file = self.get_csv_file()
        with open(csv_file, 'a', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([
                record['timestamp_ms'],
                record['time_est'],
                record['price'],
                record['size'],
                record['notional'],
                '|'.join(str(c) for c in record['conditions']),
                record['sequence'],
                record['sip_timestamp'],
                record['trf_timestamp']
            ])
    
    def get_daily_summary(self):
        """
        Generate end-of-day summary with prints ranked by notional value
        Returns formatted string for console/Discord
        """
        if not self.dark_pool_prints:
            return "No large dark pool prints recorded today"
        
        # Sort by notional value (highest first)
        sorted_prints = sorted(self.dark_pool_prints, key=lambda x: x['notional'], reverse=True)
        
        # Calculate statistics
        total_prints = len(sorted_prints)
        total_volume = sum(p['size'] for p in sorted_prints)
        total_notional = sum(p['notional'] for p in sorted_prints)
        avg_size = total_volume / total_prints
        avg_notional = total_notional / total_prints
        
        # Group by price level to find repeated levels
        price_groups = defaultdict(list)
        for p in sorted_prints:
            price_groups[p['price']].append(p)
        
        # Build summary text
        summary = f"""
{'='*100}
LARGE DARK POOL PRINTS SUMMARY - {self.ticker} - {self.get_today_str()}
{'='*100}

STATISTICS:
  Total Prints:        {total_prints}
  Total Volume:        {total_volume:,} shares
  Total Notional:      ${total_notional:,.2f}
  Average Size:        {avg_size:,.0f} shares
  Average Notional:    ${avg_notional:,.2f}
  Size Threshold:      {self.size_threshold:,} shares

{'='*100}
TOP PRINTS BY NOTIONAL VALUE
{'='*100}
{'Rank':<6} {'Time':<12} {'Price':<10} {'Size':<15} {'Notional':<18} {'Conditions':<20}
{'-'*100}
"""
        
        # Add top prints (up to 50)
        for i, p in enumerate(sorted_prints[:50], 1):
            conditions_str = ','.join(str(c) for c in p['conditions'][:5])  # First 5 conditions
            if len(p['conditions']) > 5:
                conditions_str += '...'
            
            summary += f"{i:<6} {p['time_est']:<12} ${p['price']:<9.2f} {p['size']:>14,} ${p['notional']:>17,.2f} {conditions_str:<20}\n"
        
        if len(sorted_prints) > 50:
            summary += f"\n... and {len(sorted_prints) - 50} more prints\n"
        
        # Add price level analysis
        repeated_levels = {price: trades for price, trades in price_groups.items() if len(trades) > 1}
        
        if repeated_levels:
            summary += f"\n{'='*100}\n"
            summary += "REPEATED PRICE LEVELS (Multiple large prints at same price)\n"
            summary += f"{'='*100}\n"
            summary += f"{'Price':<10} {'Count':<8} {'Total Size':<18} {'Total Notional':<20}\n"
            summary += f"{'-'*100}\n"
            
            # Sort by total notional at that level
            level_summary = []
            for price, trades in repeated_levels.items():
                total_size = sum(t['size'] for t in trades)
                total_not = sum(t['notional'] for t in trades)
                level_summary.append((price, len(trades), total_size, total_not))
            
            level_summary.sort(key=lambda x: x[3], reverse=True)  # Sort by total notional
            
            for price, count, total_size, total_not in level_summary[:20]:
                summary += f"${price:<9.2f} {count:<8} {total_size:>17,} ${total_not:>19,.2f}\n"
        
        summary += f"\n{'='*100}\n"
        summary += f"Log file saved to: {self.get_csv_file()}\n"
        summary += f"{'='*100}\n"
        
        return summary
    
    def get_discord_summary(self):
        """
        Generate Discord-friendly summary (shorter, formatted for Discord)
        """
        if not self.dark_pool_prints:
            return None
        
        sorted_prints = sorted(self.dark_pool_prints, key=lambda x: x['notional'], reverse=True)
        
        total_prints = len(sorted_prints)
        total_volume = sum(p['size'] for p in sorted_prints)
        total_notional = sum(p['notional'] for p in sorted_prints)
        
        # Build Discord message
        msg = f"🟣 **Large Dark Pool Prints (≥100k) Summary - {self.ticker}**\n"
        msg += f"**{self.get_today_str()}**\n\n"
        msg += f"**Statistics:**\n"
        msg += f"• Total Prints: **{total_prints}**\n"
        msg += f"• Total Volume: **{total_volume:,} shares**\n"
        msg += f"• Total Notional: **${total_notional:,.2f}**\n\n"
        
        msg += f"**Top 10 by Notional Value:**\n```\n"
        msg += f"{'#':<3} {'Time':<9} {'Price':<8} {'Size':<12} {'Notional':<15}\n"
        msg += f"{'-'*50}\n"
        
        for i, p in enumerate(sorted_prints[:10], 1):
            msg += f"{i:<3} {p['time_est'][:8]:<9} ${p['price']:<7.2f} {p['size']:>11,} ${p['notional']:>14,.0f}\n"
        
        msg += "```\n"
        
        # Add repeated levels if any
        price_groups = defaultdict(list)
        for p in sorted_prints:
            price_groups[p['price']].append(p)
        
        repeated_levels = {price: trades for price, trades in price_groups.items() if len(trades) > 1}
        
        if repeated_levels:
            msg += f"\n**Repeated Price Levels:**\n```\n"
            level_summary = []
            for price, trades in repeated_levels.items():
                total_size = sum(t['size'] for t in trades)
                total_not = sum(t['notional'] for t in trades)
                level_summary.append((price, len(trades), total_size, total_not))
            
            level_summary.sort(key=lambda x: x[3], reverse=True)
            
            msg += f"{'Price':<8} {'Count':<6} {'Total Notional':<15}\n"
            msg += f"{'-'*35}\n"
            
            for price, count, total_size, total_not in level_summary[:5]:
                msg += f"${price:<7.2f} {count:<6} ${total_not:>14,.0f}\n"
            
            msg += "```"
        
        return msg
    
    async def queue_for_alert(self, trade_record):
        """
        Add print to batch queue and schedule alert
        Individual prints are STILL logged to dark_pool_prints list immediately
        This only affects Discord alerts, not data tracking
        """
        self.pending_batch.append(trade_record)
        
        # Cancel existing batch timer if there is one
        if self.batch_task and not self.batch_task.done():
            self.batch_task.cancel()
        
        # Start new batch timer (3 seconds)
        self.batch_task = asyncio.create_task(self._send_batched_alert())
    
    async def _send_batched_alert(self):
        """
        Wait for batch_delay seconds, then send alert(s)
        If more prints come in during wait, timer resets
        """
        try:
            await asyncio.sleep(self.batch_delay)
            
            # After delay, check what we have
            if not self.pending_batch:
                return
            
            # Group by exact price
            batches = self._group_by_price(self.pending_batch)
            
            # Send alerts for each price group
            for price, prints in batches.items():
                if len(prints) == 1:
                    # Single print - send individual alert with all details
                    await self._send_individual_alert(prints[0])
                else:
                    # Multiple prints at same price - send batched alert
                    await self._send_batch_alert(prints)
            
            # Clear the batch
            self.pending_batch = []
            
        except asyncio.CancelledError:
            # Timer was cancelled because new print came in
            # This is normal - the new print will restart the timer
            pass
    
    def _group_by_price(self, prints):
        """
        Group prints by exact price only
        Returns dict: {price: [list of prints at that price]}
        """
        from collections import defaultdict
        groups = defaultdict(list)
        for p in prints:
            groups[p['price']].append(p)
        return groups
    
    async def _send_individual_alert(self, print_data):
        """
        Send single print alert - KEEPS CURRENT DETAILED FORMAT
        """
        msg = (
            f"🟣 **Large Dark Pool Print**\n"
            f"Price: **${print_data['price']}**\n"
            f"Size: **{print_data['size']:,} shares**\n"
            f"Notional: **${print_data['notional']:,.2f}**\n"
            f"Conditions: {print_data['conditions']}\n"
            f"SIP Time: {datetime.fromtimestamp(print_data['sip_timestamp']/1000, tz=ET)}\n"
            f"Sequence: {print_data['sequence']}"
        )
        await send_discord(msg)
    
    async def _send_batch_alert(self, prints):
        """
        Send batched alert for multiple prints at exact same price
        Shows totals and summary while keeping all individual data in tracker
        """
        # Sort by time
        prints_sorted = sorted(prints, key=lambda x: x['timestamp_ms'])
        
        # Calculate totals
        count = len(prints)
        total_size = sum(p['size'] for p in prints)
        total_notional = sum(p['notional'] for p in prints)
        avg_size = total_size / count
        price = prints[0]['price']  # All same price (exact match)
        
        # Time range
        first_time = prints_sorted[0]['time_est']
        last_time = prints_sorted[-1]['time_est']
        
        # Sequences (show first 3, then count remaining)
        sequences = [str(p['sequence']) for p in prints_sorted]
        if len(sequences) <= 3:
            seq_str = ', '.join(sequences)
        else:
            seq_str = f"{', '.join(sequences[:3])}... (+{len(sequences)-3} more)"
        
        # Check if all conditions are the same
        all_conditions = [str(p['conditions']) for p in prints]
        if len(set(all_conditions)) == 1:
            conditions_str = str(prints[0]['conditions'])
        else:
            conditions_str = "Multiple (see end-of-day summary)"
        
        msg = (
            f"🟣🟣 **Dark Pool Print Cluster**\n"
            f"Price: **${price}** (exact match)\n"
            f"Count: **{count} prints**\n"
            f"Total Size: **{total_size:,} shares**\n"
            f"Total Notional: **${total_notional:,.2f}**\n"
            f"Avg Size per Print: **{avg_size:,.0f} shares**\n"
            f"Time Range: {first_time} - {last_time}\n"
            f"Sequences: {seq_str}\n"
            f"Conditions: {conditions_str}"
        )
        await send_discord(msg)
    
    async def send_csv_to_discord(self):
        """Upload today's dark pool CSV file as a Discord attachment to the main channel."""
        csv_file = self.get_csv_file()
        if not csv_file.exists():
            await send_discord("📎 Dark pool CSV not found — no prints were written today.")
            return

        try:
            with open(csv_file, 'rb') as f:
                csv_bytes = f.read()

            filename = csv_file.name
            form = aiohttp.FormData()
            form.add_field(
                'payload_json',
                json.dumps({"content": f"📎 **Dark Pool Trade Log — {self.ticker} {self.get_today_str()}**"}),
                content_type='application/json'
            )
            form.add_field(
                'file',
                csv_bytes,
                filename=filename,
                content_type='text/csv'
            )

            async with aiohttp.ClientSession() as session:
                resp = await session.post(DISCORD_WEBHOOK_URL, data=form)
                if resp.status in (200, 204):
                    print(f"📎 Dark pool CSV uploaded to Discord: {filename}", flush=True)
                else:
                    text = await resp.text()
                    print(f"⚠️ Dark pool CSV Discord upload failed ({resp.status}): {text}", flush=True)
        except Exception as e:
            print(f"⚠️ Dark pool CSV Discord upload error: {e}", flush=True)

    async def save_summary(self):
        """Save daily summary to file, send Discord text summary, and upload CSV."""
        summary = self.get_daily_summary()
        summary_file = self.log_dir / f"summary_dark_pool_{self.ticker}_{self.get_today_str()}.txt"
        with open(summary_file, 'w') as f:
            f.write(summary)
        print(summary, flush=True)
        
        # Send text summary to Discord
        discord_msg = self.get_discord_summary()
        if discord_msg:
            await send_discord(discord_msg)

        # Also upload the full CSV as an attachment
        await self.send_csv_to_discord()
        
        return summary_file

# ======================================================
# PHANTOM PRINT TRACKER
# ======================================================
class PhantomPrintTracker:
    """
    Tracks phantom prints throughout the day
    Generates end-of-day summary with all prints listed chronologically
    """
    def __init__(self, ticker="SPY"):
        self.ticker = ticker
        
        # Use /tmp for Railway ephemeral storage
        self.log_dir = Path("/tmp/phantom_logs")
        self.log_dir.mkdir(exist_ok=True)
        
        # In-memory storage for session
        self.phantom_prints = []

        # Batching system for Discord alerts — same pattern as DarkPoolTracker
        # Collects phantoms for PHANTOM_BATCH_WINDOW seconds, then sends one grouped alert
        self._pending_batch: list = []
        self._batch_task = None
        self._batch_window = 10  # seconds to collect before firing grouped alert

        print(f"👻 Phantom print tracker initialized.", flush=True)
    
    def get_today_str(self):
        """Current TRADE date string — 9 PM–midnight prints go in the next day's files"""
        return current_trade_date_str()  # trade date (rolls at 9 PM ET), not calendar date
    
    def get_csv_file(self):
        """Get CSV file path for current date"""
        return self.log_dir / f"phantoms_{self.ticker}_{self.get_today_str()}.csv"
        
    def init_csv(self):
        """Create CSV file with headers if it doesn't exist"""
        csv_file = self.get_csv_file()
        if not csv_file.exists():
            with open(csv_file, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerow([
                    'Timestamp_MS',
                    'Time_EST',
                    'Price',
                    'Size',
                    'Exchange',
                    'Conditions',
                    'Sequence',
                    'SIP_Timestamp',
                    'TRF_Timestamp',
                    'TRF_ID',
                    'Distance_From_Range',
                    'Session'
                ])
    
    def log_phantom_print(self, trade_data, distance_from_range, session=None):
        """
        Log a phantom print
        
        Args:
            trade_data: Dictionary with Massive.com trade fields
            distance_from_range: Distance from current trading range
        """
        timestamp_ms = trade_data.get('sip_timestamp', 0)
        timestamp_dt = datetime.fromtimestamp(timestamp_ms / 1000, tz=ET)
        
        price = trade_data.get('price')
        size = trade_data.get('size')
        
        phantom_record = {
            'timestamp_ms': timestamp_ms,
            'timestamp': timestamp_dt.isoformat(),
            'time_est': timestamp_dt.strftime('%H:%M:%S.%f')[:-3],
            'price': price,
            'size': size,
            'exchange': trade_data.get('exchange'),
            'conditions': trade_data.get('conditions', []),
            'sequence': trade_data.get('sequence'),
            'sip_timestamp': trade_data.get('sip_timestamp'),
            'trf_timestamp': trade_data.get('trf_timestamp'),
            'trf_id': trade_data.get('trf_id'),
            'distance': distance_from_range,
            'session': session or session_for(timestamp_dt.time())
        }
        
        # Add to in-memory list
        self.phantom_prints.append(phantom_record)
        
        # Write to CSV
        self.write_to_csv(phantom_record)
        
        return phantom_record
    
    def write_to_csv(self, record):
        """Append record to CSV file"""
        # Initialize CSV if needed (handles day change)
        self.init_csv()
        csv_file = self.get_csv_file()
        with open(csv_file, 'a', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([
                record['timestamp_ms'],
                record['time_est'],
                record['price'],
                record['size'],
                record['exchange'],
                '|'.join(str(c) for c in record['conditions']),
                record['sequence'],
                record['sip_timestamp'],
                record['trf_timestamp'],
                record['trf_id'],
                record['distance'],
                record.get('session', '')
            ])
    
    def get_daily_summary(self):
        """
        Generate end-of-day summary with all prints in chronological order
        """
        if not self.phantom_prints:
            return "No phantom prints recorded today"
        
        summary = f"""
{'='*100}
PHANTOM PRINTS SUMMARY - {self.ticker} - {self.get_today_str()}
{'='*100}

STATISTICS:
  Total Phantom Prints: {len(self.phantom_prints)}
  Price Range: ${min(p['price'] for p in self.phantom_prints):.2f} - ${max(p['price'] for p in self.phantom_prints):.2f}
  First: {self.phantom_prints[0]['time_est']}
  Last:  {self.phantom_prints[-1]['time_est']}

{'='*100}
ALL PHANTOM PRINTS (Chronological Order)
{'='*100}
{'#':<5} {'Time':<12} {'Price':<10} {'Size':<12} {'Distance':<12} {'Exchange':<10} {'Conditions':<20}
{'-'*100}
"""
        
        # Add all prints in order
        for i, p in enumerate(self.phantom_prints, 1):
            conditions_str = ','.join(str(c) for c in p['conditions'][:5])
            if len(p['conditions']) > 5:
                conditions_str += '...'
            
            summary += f"{i:<5} {p['time_est']:<12} ${p['price']:<9.2f} {p['size']:>11,} ${p['distance']:>11.2f} {p['exchange']:<10} {conditions_str:<20}\n"
        
        summary += f"\n{'='*100}\n"
        summary += f"Log file saved to: {self.get_csv_file()}\n"
        summary += f"{'='*100}\n"
        
        return summary
    
    def get_discord_summary(self):
        """
        Generate Discord-friendly summary
        """
        if not self.phantom_prints:
            return None
        
        msg = f"👻 **PhantomSpot Summary - {self.ticker}**\n"
        msg += f"**{self.get_today_str()}**\n\n"
        msg += f"**Statistics:**\n"
        msg += f"• Total Prints: **{len(self.phantom_prints)}**\n"
        msg += f"• Price Range: **${min(p['price'] for p in self.phantom_prints):.2f} - ${max(p['price'] for p in self.phantom_prints):.2f}**\n\n"
        
        display_prints = self.phantom_prints[:40]
        overflow = len(self.phantom_prints) - len(display_prints)
        msg += f"**All Prints (Chronological, showing {len(display_prints)} of {len(self.phantom_prints)}):**\n```\n"
        msg += f"{'#':<4} {'Time':<9} {'Price':<8} {'Size':<10}\n"
        msg += f"{'-'*35}\n"
        
        for i, p in enumerate(display_prints, 1):
            msg += f"{i:<4} {p['time_est'][:8]:<9} ${p['price']:<7.2f} {p['size']:>9,}\n"
        
        if overflow > 0:
            msg += f"  … +{overflow} more (see EOD CSV)\n"
        msg += "```"
        
        return msg
    
    async def queue_for_alert(self, phantom_record):
        """
        Add phantom to batch queue and (re)start the grouping timer.
        After _batch_window seconds of silence, one grouped Discord alert fires.
        Individual phantoms are ALWAYS written to CSV/in-memory immediately —
        this only controls Discord delivery.
        """
        self._pending_batch.append(phantom_record)

        # Reset the timer each time a new phantom arrives
        if self._batch_task and not self._batch_task.done():
            self._batch_task.cancel()
        self._batch_task = asyncio.create_task(self._send_batched_alert())

    async def _send_batched_alert(self):
        """
        Wait _batch_window seconds, then send a single grouped Discord alert.
        If more phantoms arrive during the wait, the timer resets (via queue_for_alert).
        """
        try:
            await asyncio.sleep(self._batch_window)

            if not self._pending_batch:
                return

            batch = list(self._pending_batch)
            self._pending_batch.clear()

            count = len(batch)
            prices = [p['price'] for p in batch]
            lo, hi = min(prices), max(prices)
            sizes = [p['size'] for p in batch]
            distances = [p['distance'] for p in batch]
            max_dist = max(distances)

            # Collect unique condition combos
            cond_sets = sorted({
                '|'.join(str(c) for c in p['conditions']) for p in batch if p['conditions']
            })
            conds_str = ', '.join(cond_sets) if cond_sets else '-'

            # Unique exchanges
            exchanges = sorted({p['exchange'] for p in batch})
            exch_str = ', '.join(str(e) for e in exchanges)

            first_time = batch[0]['time_est']
            last_time  = batch[-1]['time_est']
            now_str    = datetime.now(ET).strftime("%H:%M:%S ET")
            overnight_tag = " 🌙 Overnight" if any(p.get('session') == 'overnight' for p in batch) else ""

            if count == 1:
                p = batch[0]
                msg = (
                    f"🚨 **{SYMBOL} Phantom Print Detected**{overnight_tag} ({now_str})\n"
                    f"Price: **${p['price']}**  |  Size: {p['size']}  |  Exch: {p['exchange']}\n"
                    f"Conditions: {conds_str}\n"
                    f"Distance from range: **${p['distance']:.2f}**\n"
                    f"Sequence: {p['sequence']}  |  TRF ID: {p['trf_id']}"
                )
            else:
                # Show up to 5 individual lines; summarise the rest
                lines = []
                for i, p in enumerate(batch[:5]):
                    lines.append(
                        f"  ${p['price']}  sz={p['size']}  dist=${p['distance']:.2f}  seq={p['sequence']}"
                    )
                if count > 5:
                    lines.append(f"  … +{count - 5} more (all logged to CSV)")
                detail = '\n'.join(lines)

                msg = (
                    f"🚨🚨 **{SYMBOL} Phantom Burst — {count} prints**{overnight_tag} ({now_str})\n"
                    f"Price range: **${lo:.2f} – ${hi:.2f}**  |  Max dist: **${max_dist:.2f}**\n"
                    f"Exchanges: {exch_str}  |  Conditions: {conds_str}\n"
                    f"Window: {first_time} – {last_time}\n"
                    f"```\n{detail}\n```"
                )

            asyncio.create_task(send_discord(msg))
            asyncio.create_task(send_discord_phantom(msg))  # duplicate to phantom channel
            # Public PhantomSpot Discord — simplified message.
            # Overnight phantoms only go public when OVERNIGHT_PHANTOMS_PUBLIC=true.
            public_batch = [p for p in batch if public_ok(p.get('session'))]
            if public_batch:
                pc = len(public_batch)
                if pc == 1:
                    ps_msg = (
                        f"A new $SPY PhantomSpot has recorded... @PSA\n"
                        f"Price: ${public_batch[0]['price']} | Size: {public_batch[0]['size']}"
                    )
                else:
                    plo = min(p['price'] for p in public_batch)
                    phi = max(p['price'] for p in public_batch)
                    ps_msg = (
                        f"A new $SPY PhantomSpot has recorded... @PSA\n"
                        f"Price: ${plo:.2f}–${phi:.2f} | Size: {sum(p['size'] for p in public_batch):,} ({pc} prints)"
                    )
                asyncio.create_task(send_discord_phantomspot(ps_msg))

        except asyncio.CancelledError:
            pass  # Normal — new phantom restarted the timer

    async def save_summary(self):
        """Save daily summary to file and send to Discord"""
        summary = self.get_daily_summary()
        summary_file = self.log_dir / f"summary_phantoms_{self.ticker}_{self.get_today_str()}.txt"
        with open(summary_file, 'w') as f:
            f.write(summary)
        print(summary, flush=True)
        
        # Send to Discord
        discord_msg = self.get_discord_summary()
        if discord_msg:
            await send_discord(discord_msg)
        
        return summary_file

# ======================================================
# VELOCITY DIVERGENCE TRACKING
# ======================================================
class VelocityWindow:
    """Represents a time window for velocity tracking"""
    def __init__(self, start_time):
        self.start_time = start_time
        self.end_time = start_time + VELOCITY_WINDOW_SEC
        self.trade_count = 0
        self.total_volume = 0
        self.highest_price = None
        self.lowest_price = None
        self.made_new_high = False
        self.made_new_low = False
        
    def add_trade(self, price, size, session_high, session_low):
        """Add a trade to this window"""
        self.trade_count += 1
        self.total_volume += size
        
        # Track window high/low
        if self.highest_price is None or price > self.highest_price:
            self.highest_price = price
        if self.lowest_price is None or price < self.lowest_price:
            self.lowest_price = price

    def mark_extremes(self, prev_window_high, prev_window_low):
        """
        Called once a window is complete, comparing against the PREVIOUS window's
        range — not the session absolute. This ensures exhaustion/divergence alerts
        fire relative to recent price action, not a morning spike/flush from hours ago.
        """
        if self.highest_price is not None and prev_window_high is not None:
            if self.highest_price > prev_window_high:
                self.made_new_high = True
        if self.lowest_price is not None and prev_window_low is not None:
            if self.lowest_price < prev_window_low:
                self.made_new_low = True
    
    def is_complete(self, current_time):
        """Check if this window is finished"""
        return current_time >= self.end_time
    
    def get_metrics(self):
        """Return velocity metrics"""
        duration = self.end_time - self.start_time
        return {
            'trade_velocity': self.trade_count / duration if duration > 0 else 0,
            'volume_velocity': self.total_volume / duration if duration > 0 else 0,
            'trade_count': self.trade_count,
            'total_volume': self.total_volume,
            'made_new_high': self.made_new_high,
            'made_new_low': self.made_new_low,
            'highest_price': self.highest_price,
            'lowest_price': self.lowest_price
        }

def detect_velocity_divergence(windows, session_high, session_low):
    """
    OPTION 3: Institutional Grade Velocity Divergence Detection
    
    Three types of divergence signals:
    1. Classic Divergence (OR logic - either metric can trigger)
    2. Exhaustion (new extreme on weak volume)
    3. Acceleration Divergence (price speeding up, participation slowing)
    
    Returns: (is_divergence, alert_data) tuple
    """
    if len(windows) < VELOCITY_CONFIRMATION_WINDOWS + 1:
        return False, None
    
    # Get current window and previous windows
    current = windows[-1]
    previous_windows = list(windows)[-VELOCITY_CONFIRMATION_WINDOWS-1:-1]
    
    current_metrics = current.get_metrics()
    
    # Need minimum trades to be meaningful
    if current_metrics['trade_count'] < VELOCITY_MIN_TRADES_PER_WINDOW:
        return False, None
    
    # Check if current window made new high or low
    if not (current_metrics['made_new_high'] or current_metrics['made_new_low']):
        return False, None
    
    # Calculate average velocity of previous windows
    prev_trade_velocities = [w.get_metrics()['trade_velocity'] for w in previous_windows]
    prev_volume_velocities = [w.get_metrics()['volume_velocity'] for w in previous_windows]
    
    if not prev_trade_velocities:
        return False, None
    
    avg_prev_trade_vel = sum(prev_trade_velocities) / len(prev_trade_velocities)
    avg_prev_volume_vel = sum(prev_volume_velocities) / len(prev_volume_velocities)
    
    # Avoid division by zero
    if avg_prev_trade_vel == 0 or avg_prev_volume_vel == 0:
        return False, None
    
    # Check for velocity drop
    trade_vel_drop_pct = 1 - (current_metrics['trade_velocity'] / avg_prev_trade_vel)
    volume_vel_drop_pct = 1 - (current_metrics['volume_velocity'] / avg_prev_volume_vel)
    
    # OPTION 3: OR Logic + Extreme Threshold
    # Trigger if EITHER velocity drops significantly, OR both drop moderately
    EXTREME_THRESHOLD = 0.50  # 50% drop in one metric = instant trigger
    
    is_divergence = (
        # Extreme drop in either metric alone
        trade_vel_drop_pct >= EXTREME_THRESHOLD or
        volume_vel_drop_pct >= EXTREME_THRESHOLD or
        # OR both drop moderately
        (trade_vel_drop_pct >= VELOCITY_DROP_THRESHOLD and 
         volume_vel_drop_pct >= VELOCITY_DROP_THRESHOLD)
    )
    
    if is_divergence:
        # Determine signal strength
        if trade_vel_drop_pct >= EXTREME_THRESHOLD or volume_vel_drop_pct >= EXTREME_THRESHOLD:
            signal_strength = "STRONG"
        else:
            signal_strength = "MODERATE"
        
        alert_data = {
            'type': 'CLASSIC_DIVERGENCE',
            'signal_strength': signal_strength,
            'direction': 'HIGH' if current_metrics['made_new_high'] else 'LOW',
            'price': current_metrics['highest_price'] if current_metrics['made_new_high'] else current_metrics['lowest_price'],
            'trade_vel_drop_pct': trade_vel_drop_pct * 100,
            'volume_vel_drop_pct': volume_vel_drop_pct * 100,
            'current_trade_count': current_metrics['trade_count'],
            'current_volume': current_metrics['total_volume'],
            'prev_avg_trades': avg_prev_trade_vel * VELOCITY_WINDOW_SEC,
            'session_high': session_high,
            'session_low': session_low
        }
        return True, alert_data
    
    return False, None

def detect_exhaustion(windows):
    """
    OPTION 3: Exhaustion Detection
    Price makes new extreme but on declining volume - classic exhaustion pattern
    
    Returns: (is_exhaustion, alert_data) tuple
    """
    if len(windows) < 4:  # Need at least 4 windows to establish average
        return False, None
    
    current = windows[-1]
    current_metrics = current.get_metrics()
    
    # Must make new high or low
    if not (current_metrics['made_new_high'] or current_metrics['made_new_low']):
        return False, None
    
    # Need minimum trades
    if current_metrics['trade_count'] < VELOCITY_MIN_TRADES_PER_WINDOW:
        return False, None
    
    # Calculate average volume of previous 3 windows
    prev_volumes = [w.get_metrics()['total_volume'] for w in list(windows)[-4:-1]]
    avg_prev_volume = sum(prev_volumes) / len(prev_volumes)
    
    if avg_prev_volume == 0:
        return False, None
    
    # Current volume as ratio of average
    volume_ratio = current_metrics['total_volume'] / avg_prev_volume
    
    # Exhaustion = new extreme on <70% of average volume
    if volume_ratio < 0.70:
        alert_data = {
            'type': 'EXHAUSTION',
            'direction': 'HIGH' if current_metrics['made_new_high'] else 'LOW',
            'price': current_metrics['highest_price'] if current_metrics['made_new_high'] else current_metrics['lowest_price'],
            'volume_ratio_pct': volume_ratio * 100,
            'current_volume': current_metrics['total_volume'],
            'avg_prev_volume': avg_prev_volume,
            'current_trade_count': current_metrics['trade_count']
        }
        return True, alert_data
    
    return False, None

def detect_acceleration_divergence(windows):
    """
    OPTION 3: Acceleration Divergence
    Price volatility increasing (range expanding) while velocity decreasing
    Classic blow-off top or capitulation bottom pattern
    
    Returns: (is_divergence, alert_data) tuple
    """
    if len(windows) < 3:
        return False, None
    
    # Get last 3 windows
    w1, w2, w3 = windows[-3], windows[-2], windows[-1]
    m1, m2, m3 = w1.get_metrics(), w2.get_metrics(), w3.get_metrics()
    
    # Need minimum trades in current window
    if m3['trade_count'] < VELOCITY_MIN_TRADES_PER_WINDOW:
        return False, None
    
    # Calculate price range (volatility) per window
    def get_range(metrics):
        if metrics['highest_price'] is None or metrics['lowest_price'] is None:
            return 0
        return abs(metrics['highest_price'] - metrics['lowest_price'])
    
    range1 = get_range(m1)
    range2 = get_range(m2)
    range3 = get_range(m3)
    
    if range1 == 0 or range2 == 0:
        return False, None
    
    # Price volatility is accelerating (range expanding)
    price_accelerating = range3 > range2 and range2 > range1
    
    # Calculate percentage increase in volatility
    if price_accelerating:
        volatility_increase_pct = ((range3 - range1) / range1) * 100
    else:
        return False, None
    
    # Velocity is decelerating
    vel1 = m1['trade_velocity']
    vel2 = m2['trade_velocity']
    vel3 = m3['trade_velocity']
    
    if vel1 == 0:
        return False, None
    
    velocity_declining = vel3 < vel2 < vel1
    velocity_decrease_pct = ((vel1 - vel3) / vel1) * 100
    
    # Both conditions must be true
    if price_accelerating and velocity_declining:
        # Determine direction based on price movement
        if m3['made_new_high']:
            direction = "HIGH"
            price = m3['highest_price']
        elif m3['made_new_low']:
            direction = "LOW"
            price = m3['lowest_price']
        else:
            # Acceleration happening mid-range
            direction = "MID-RANGE"
            price = (m3['highest_price'] + m3['lowest_price']) / 2 if m3['highest_price'] else None
        
        if price is None:
            return False, None
        
        alert_data = {
            'type': 'ACCELERATION_DIVERGENCE',
            'direction': direction,
            'price': price,
            'volatility_increase_pct': volatility_increase_pct,
            'velocity_decrease_pct': velocity_decrease_pct,
            'current_range': range3,
            'previous_range': range1,
            'current_velocity': vel3,
            'previous_velocity': vel1,
            'current_trade_count': m3['trade_count']
        }
        return True, alert_data
    
    return False, None

# ======================================================
# SESSION RANGE FALLBACKS (used only if the Massive minute-bar range fails)
# ======================================================
def fetch_session_range_tradier(symbol, tradier_api_key, session_date: date):
    """
    Tradier daily bar for one date. NOTE: Tradier daily bars are CORE HOURS ONLY,
    so this is a fallback — it will miss overnight/early/late extremes.
    """
    print(f"📅 Fallback: Tradier daily bar for {session_date} (core hours only)...", flush=True)
    try:
        r = requests.get(
            "https://api.tradier.com/v1/markets/history",
            params={"symbol": symbol, "start": session_date.isoformat(),
                    "end": session_date.isoformat(), "interval": "daily"},
            headers={"Authorization": f"Bearer {tradier_api_key}", "Accept": "application/json"},
            timeout=10,
        )
        if r.status_code != 200:
            print(f"⚠️ Tradier returned {r.status_code} for {session_date}", flush=True)
            return None, None
        day_data = (r.json().get("history") or {}).get("day")
        if isinstance(day_data, list):
            day_data = day_data[0] if day_data else None
        if not day_data:
            return None, None
        return float(day_data["low"]), float(day_data["high"])
    except Exception as e:
        print(f"⚠️ Tradier fetch error for {session_date}: {e}", flush=True)
        return None, None


def fetch_session_range_massive_daily(symbol, massive_api_key, session_date: date):
    """Massive daily bar for one date — second fallback."""
    print(f"📅 Fallback: Massive daily bar for {session_date}...", flush=True)
    try:
        d = session_date.isoformat()
        url = f"https://api.massive.com/v1/stocks/aggregates/{symbol}/range/1/day/{d}/{d}"
        r = requests.get(url, headers={"Authorization": f"Bearer {massive_api_key}"}, timeout=10)
        if r.status_code != 200:
            print(f"⚠️ Massive daily returned {r.status_code}", flush=True)
            return None, None
        results = r.json().get("results", [])
        if not results:
            return None, None
        return float(results[-1]["l"]), float(results[-1]["h"])
    except Exception as e:
        print(f"⚠️ Massive daily error: {e}", flush=True)
        return None, None


# ======================================================
# POSTGRES INIT
# ======================================================
# ======================================================
# MARKET HOLIDAY CHECKER
# ======================================================
async def is_market_holiday():
    """
    Check if today is a market holiday or weekend.
    Uses /v1/marketstatus/upcoming endpoint — checks if today appears as a closed day.
    Returns: True if market is closed (holiday/weekend), False if open.
    """
    today = datetime.now(ET).date()

    # Weekend check first — no API call needed
    if today.weekday() >= 5:  # 5 = Saturday, 6 = Sunday
        print(f"📅 {today} is a weekend - market closed", flush=True)
        return True

    # Check Massive upcoming market status for holidays
    try:
        url = "https://api.massive.com/v1/marketstatus/upcoming"
        headers = {"Authorization": f"Bearer {MASSIVE_API_KEY}"}

        loop = asyncio.get_event_loop()
        response = await loop.run_in_executor(
            None,
            lambda: requests.get(url, headers=headers, timeout=10)
        )

        if response.status_code != 200:
            print(f"⚠️ Market status API returned {response.status_code}, assuming market open", flush=True)
            return False

        data = response.json()
        print(f"📅 Market status response: {str(data)[:300]}", flush=True)

        # The endpoint returns a list of upcoming market status entries.
        # Each entry expected to have a date field and a status/open field.
        # Mark as holiday if today's date appears with a closed/holiday status.
        today_str = today.strftime("%Y-%m-%d")

        entries = data if isinstance(data, list) else data.get("results", data.get("data", []))
        for entry in entries:
            # Try common field name patterns
            entry_date = entry.get("date", entry.get("day", ""))
            if not entry_date.startswith(today_str):
                continue
            # Check if this entry indicates market is closed
            is_open = entry.get("open", entry.get("isOpen", entry.get("status", "open")))
            if is_open is False or str(is_open).lower() in ("false", "closed", "holiday", "0"):
                name = entry.get("name", entry.get("description", "Market Holiday"))
                print(f"📅 {today} is {name} - market closed", flush=True)
                return True
            else:
                print(f"📅 {today} is a trading day - market open", flush=True)
                return False

        # Today not found in upcoming — means it's a normal trading day
        print(f"📅 {today} not in closed dates — market open", flush=True)
        return False

    except Exception as e:
        print(f"⚠️ Error checking market status: {e}, assuming market open", flush=True)
        return False

# ======================================================
# POSTGRES CONNECTION WITH AUTO-RECONNECT
# ======================================================
async def ensure_db_connection(db):
    """
    Ensure database connection is alive, reconnect if needed
    Returns: Valid database connection
    """
    try:
        # Test if connection is alive with a simple query
        await db.execute("SELECT 1")
        return db
    except Exception as e:
        print(f"⚠️ Database connection lost: {e}", flush=True)
        print("🔄 Reconnecting to database...", flush=True)
        try:
            # Close old connection if possible
            try:
                await db.close()
            except:
                pass
            
            # Create new connection
            new_db = await asyncpg.connect(POSTGRES_URL)
            print("✅ Database reconnected successfully", flush=True)
            return new_db
        except Exception as reconnect_error:
            print(f"❌ Failed to reconnect to database: {reconnect_error}", flush=True)
            raise

async def init_postgres():
    conn = await asyncpg.connect(POSTGRES_URL)
    await conn.execute("""
    CREATE TABLE IF NOT EXISTS phantoms (
        id SERIAL PRIMARY KEY,
        ts TIMESTAMPTZ NOT NULL,
        sip_ts TIMESTAMPTZ,
        trf_ts TIMESTAMPTZ,
        price DOUBLE PRECISION NOT NULL,
        size INTEGER NOT NULL,
        conditions JSONB NOT NULL,
        exchange INTEGER NOT NULL,
        sequence BIGINT,
        trf_id INTEGER
    );
    """)
    print("🗄️ Postgres table ready.", flush=True)
    return conn

# ======================================================
# QCT TRACKER — Conditions [53, 52, 41] Volume Monitor
# Tracks volume % of institutional multi-leg (QCT) trades vs total daily volume
# Reports at 3:30 PM ET (intraday check) and 8:01 PM ET (end-of-day summary)
# ======================================================
class QCTTracker:
    """
    Tracks trades with conditions [53, 52, 41] (Qualified Contingent Trade + Contingent + Trade-Thru-Exempt).
    These are institutional multi-leg hedging/unwinding structures.
    Accumulates volume in-memory and reports % of total daily volume at scheduled times.
    """
    TARGET_CONDITIONS = frozenset([41, 52, 53])

    def __init__(self, ticker="SPY"):
        self.ticker = ticker
        self.total_volume = 0
        self.qct_volume = 0
        self.total_trades = 0
        self.qct_trades = 0
        self.session_date = trade_date_for(datetime.now(ET))
        print("✅ QCT tracker ENABLED — monitoring conditions [53, 52, 41]", flush=True)

    def record_trade(self, size: int, conds: list, trade_date: date | None = None):
        """Call this for every trade event. Resets when the TRADE date rolls (9 PM ET)."""
        td = trade_date or trade_date_for(datetime.now(ET))
        if td > self.session_date:
            self.reset()
            self.session_date = td

        self.total_volume += size
        self.total_trades += 1

        if frozenset(conds) == self.TARGET_CONDITIONS:
            self.qct_volume += size
            self.qct_trades += 1

    def reset(self):
        self.total_volume = 0
        self.qct_volume = 0
        self.total_trades = 0
        self.qct_trades = 0

    def get_pct(self, override_total=None) -> float:
        """Return QCT volume as % of total daily volume. Optional override for official API volume."""
        total = override_total if override_total is not None else self.total_volume
        if total == 0:
            return 0.0
        return round((self.qct_volume / total) * 100, 4)

    def build_report(self, label: str, official_volume: int = None, clv: float = None) -> str:
        pct = self.get_pct(override_total=official_volume)
        now_str = datetime.now(ET).strftime("%Y-%m-%d %H:%M:%S ET")

        # Volume display — show official if available, streamed as fallback with note
        if official_volume is not None:
            volume_line = f"Total Daily Volume: **{official_volume:,}** shares *(official API)*"
        else:
            volume_line = f"Total Daily Volume: **{self.total_volume:,}** shares *(streamed — may be incomplete)*"

        # Updated flag language — structural interpretation, direction depends on gamma regime
        if pct >= 5.0:
            flag = "🚨 **STRUCTURALLY DOMINANT** — dealer hedging heavily influencing price (direction depends on gamma regime)"
        elif pct >= 3.5:
            flag = "⚠️ **ELEVATED STRUCTURAL FLOW** — options-driven inventory adjustment above norm"
        elif pct >= 2.0:
            flag = "📊 **ACTIVE HEDGING** — within normal dealer management range"
        else:
            flag = "✅ **LOW STRUCTURAL FLOW** — price discovery likely dominant"

        # CLV block — only included in EOD report when official OHLC is available
        clv_block = ""
        if clv is not None:
            # Auction close classification
            if clv >= 0.7:
                auction_label = "STRONG"
            elif clv <= 0.3:
                auction_label = "WEAK"
            else:
                auction_label = "NEUTRAL"

            # Structural flow context combining QCT % and CLV
            if pct >= 5.0:
                if clv < 0.3:
                    context = "Weak auction close under structurally dominant hedging"
                elif clv > 0.7:
                    context = "Strong auction close under structurally dominant hedging"
                else:
                    context = "Neutral auction close under structurally dominant hedging"
            elif pct >= 3.5:
                if clv < 0.3:
                    context = "Weak auction close with elevated structural flow"
                elif clv > 0.7:
                    context = "Strong auction close with elevated structural flow"
                else:
                    context = "Balanced auction close with elevated structural flow"
            elif pct >= 2.0:
                if clv < 0.2:
                    context = "Weak auction close during active hedging"
                elif clv > 0.8:
                    context = "Strong auction close during active hedging"
                else:
                    context = "Auction close within typical hedging conditions"
            else:
                if clv < 0.2:
                    context = "Weak auction close with price discovery dominant"
                elif clv > 0.8:
                    context = "Strong auction close with price discovery dominant"
                else:
                    context = "Balanced auction close — price discovery dominant"

            clv_block = (
                f"\n─────────────────────────────\n"
                f"Close Location (CLV): **{clv:.4f}**\n"
                f"Auction Close: **{auction_label}**\n"
                f"_{context}_"
            )

        return (
            f"{'🔔' if 'Intraday' in label else '📋'} **QCT Report — {label}**\n"
            f"Symbol: **{self.ticker}** | Time: {now_str}\n"
            f"─────────────────────────────\n"
            f"QCT Volume `[53, 52, 41]`: **{self.qct_volume:,}** shares\n"
            f"{volume_line}\n"
            f"**QCT % of Total Volume: {pct:.4f}%**\n"
            f"QCT Trade Count: {self.qct_trades:,} | Total Trades: {self.total_trades:,}\n"
            f"─────────────────────────────\n"
            f"{flag}"
            f"{clv_block}"
        )


async def fetch_official_daily_volume(symbol: str, api_key: str) -> int | None:
    """
    Fetch today's official total volume from Massive REST API.
    Uses /v1/open-close/{symbol}/{date} endpoint.
    Uses requests (sync) via executor — same pattern as other working Massive REST calls.
    Returns volume as int, or None if the call fails.
    """
    try:
        today = datetime.now(ET).date()
        url = f"https://api.massive.com/v1/open-close/{symbol}/{today.isoformat()}"
        headers = {"Authorization": f"Bearer {api_key}"}

        loop = asyncio.get_event_loop()
        response = await loop.run_in_executor(
            None,
            lambda: requests.get(url, headers=headers, timeout=10)
        )

        if response.status_code != 200:
            print(f"⚠️ Massive open-close API returned {response.status_code}: {response.text[:100]}", flush=True)
            return None

        data = response.json()
        print(f"✅ Massive open-close response: {data}", flush=True)

        vol = int(data.get("volume", data.get("v", 0)))
        if vol == 0:
            print("⚠️ Volume field was 0 or missing in open-close response", flush=True)
            return None

        print(f"✅ Official daily volume from Massive: {vol:,}", flush=True)
        return vol

    except Exception as e:
        print(f"⚠️ fetch_official_daily_volume error: {e}", flush=True)
        return None


def compute_clv(close: float, low: float, high: float) -> float | None:
    """
    Close Location Value — where price closed within today's range.
    Returns a value between 0.0 (closed at low) and 1.0 (closed at high).
    Returns None if range is zero or inputs are invalid.
    """
    try:
        rng = high - low
        if rng <= 0:
            return None
        return round((close - low) / rng, 4)
    except Exception:
        return None


async def fetch_official_open_close(symbol: str, api_key: str) -> dict | None:
    """
    Fetch today's official OHLC + volume from Massive's open-close endpoint.
    Used by the 8:05 PM QCT report so CLV can be computed from official close/high/low.
    Returns a dict with keys: open, high, low, close, volume — or None on failure.
    """
    try:
        today = datetime.now(ET).date()
        url = f"https://api.massive.com/v1/open-close/{symbol}/{today.isoformat()}"
        headers = {"Authorization": f"Bearer {api_key}"}

        loop = asyncio.get_event_loop()
        response = await loop.run_in_executor(
            None,
            lambda: requests.get(url, headers=headers, timeout=10)
        )

        if response.status_code != 200:
            print(f"⚠️ fetch_official_open_close: API returned {response.status_code}: {response.text[:100]}", flush=True)
            return None

        data = response.json()
        print(f"✅ fetch_official_open_close response: {data}", flush=True)

        o = data.get("open",   data.get("o"))
        h = data.get("high",   data.get("h"))
        l = data.get("low",    data.get("l"))
        c = data.get("close",  data.get("c"))
        v = data.get("volume", data.get("v"))

        if None in (o, h, l, c, v) or int(v) == 0:
            print("⚠️ fetch_official_open_close: one or more OHLCV fields missing or zero", flush=True)
            return None

        result = {
            "open":   float(o),
            "high":   float(h),
            "low":    float(l),
            "close":  float(c),
            "volume": int(v),
        }
        print(f"✅ Official OHLCV — O:{result['open']} H:{result['high']} L:{result['low']} C:{result['close']} V:{result['volume']:,}", flush=True)
        return result

    except Exception as e:
        print(f"⚠️ fetch_official_open_close error: {e}", flush=True)
        return None


async def fetch_session_range(symbol: str, api_key: str, session_date: date,
                              until: datetime | None = None) -> tuple[float, float] | tuple[None, None]:
    """
    High/low for a full TRADE DATE (9 PM the evening before -> 8 PM), built from Massive
    1-minute bars so it doesn't depend on how Massive dates 9 PM–midnight trades in its
    daily bar. Used for: startup seed, the 5-minute range poll, and the 8:20 PM handoff.
    Returns (low, high), or (None, None) if no bars yet.
    """
    try:
        start, end = session_window(session_date)
        stop = min(until or end, end, datetime.now(ET))
        if stop <= start:
            return None, None
        start_ms = int(start.timestamp() * 1000)
        stop_ms = int(stop.timestamp() * 1000)
        url = f"https://api.massive.com/v1/stocks/aggregates/{symbol}/range/1/minute/{start_ms}/{stop_ms}"
        headers = {"Authorization": f"Bearer {api_key}"}
        params = {"adjusted": "true", "sort": "asc", "limit": 50000}

        loop = asyncio.get_event_loop()
        response = await loop.run_in_executor(
            None, lambda: requests.get(url, headers=headers, params=params, timeout=15)
        )
        if response.status_code != 200:
            if response.status_code != 404:
                print(f"⚠️ fetch_session_range: API returned {response.status_code}: {response.text[:120]}", flush=True)
            return None, None

        results = response.json().get("results", []) or []
        if not results:
            return None, None
        low = min(float(b["l"]) for b in results)
        high = max(float(b["h"]) for b in results)
        print(f"📊 Session range {session_date} from Massive minute bars ({len(results)} bars): low={low} high={high}", flush=True)
        return low, high
    except Exception as e:
        print(f"⚠️ fetch_session_range error: {e}", flush=True)
        return None, None


# ======================================================
# SESSION RANGE MANAGER
# Owns the "previous range" used by phantom detection. One row per session (trade date)
# in Postgres table session_ranges, so restarts reload the right range.
#   8:20 PM  propose(): compute the session's 9 PM–8 PM high/low, post to Discord
#   8:21–8:59 override on the /range web page (or env vars)
#   9:00 PM  lock(): confirm what goes live for the overnight open
# ======================================================
class SessionRangeManager:
    MANUAL_SOURCES = ("manual", "manual_env")

    def __init__(self):
        self.pool = None
        self._cache: dict[date, dict] = {}      # in-memory mirror (also the fallback if Postgres is down)
        self.values: dict[date, tuple] = {}     # session_date -> (low, high); main loop watches this
        self.active_session: date | None = None # session whose range is live as "previous range"

    async def init(self):
        try:
            self.pool = await asyncpg.create_pool(POSTGRES_URL, min_size=1, max_size=2)
            async with self.pool.acquire() as c:
                await c.execute("""
                CREATE TABLE IF NOT EXISTS session_ranges (
                    session_date DATE PRIMARY KEY,
                    low DOUBLE PRECISION,
                    high DOUBLE PRECISION,
                    source TEXT,
                    auto_low DOUBLE PRECISION,
                    auto_high DOUBLE PRECISION,
                    tracked_low DOUBLE PRECISION,
                    tracked_high DOUBLE PRECISION,
                    proposed_at TIMESTAMPTZ,
                    locked BOOLEAN DEFAULT FALSE,
                    updated_at TIMESTAMPTZ DEFAULT NOW()
                );
                """)
            print("🗄️ session_ranges table ready.", flush=True)
        except Exception as e:
            print(f"⚠️ SessionRangeManager: Postgres unavailable ({e}) — using memory only", flush=True)
            self.pool = None

    async def get(self, session_date: date) -> dict | None:
        if self.pool:
            try:
                async with self.pool.acquire() as c:
                    row = await c.fetchrow("SELECT * FROM session_ranges WHERE session_date=$1", session_date)
                if row:
                    self._cache[session_date] = dict(row)
                    return dict(row)
            except Exception as e:
                print(f"⚠️ session_ranges read failed: {e}", flush=True)
        return self._cache.get(session_date)

    async def upsert(self, session_date: date, **fields):
        row = dict(self._cache.get(session_date) or {})
        row.update(fields)
        row["session_date"] = session_date
        self._cache[session_date] = row
        if row.get("low") is not None and row.get("high") is not None:
            self.values[session_date] = (row["low"], row["high"])
        if not self.pool:
            return
        cols = list(fields.keys())
        try:
            async with self.pool.acquire() as c:
                await c.execute(
                    f"""INSERT INTO session_ranges (session_date, {', '.join(cols)}, updated_at)
                        VALUES ($1, {', '.join(f'${i+2}' for i in range(len(cols)))}, NOW())
                        ON CONFLICT (session_date) DO UPDATE SET
                        {', '.join(f'{k}=EXCLUDED.{k}' for k in cols)}, updated_at=NOW()""",
                    session_date, *[fields[k] for k in cols],
                )
        except Exception as e:
            print(f"⚠️ session_ranges write failed: {e}", flush=True)

    async def _compute_auto(self, session_date: date):
        """Massive minute bars first; Tradier (core-only) and Massive daily as fallbacks."""
        low, high = await fetch_session_range(SYMBOL, MASSIVE_API_KEY, session_date)
        if low is not None:
            return low, high, "auto"
        loop = asyncio.get_event_loop()
        low, high = await loop.run_in_executor(None, fetch_session_range_tradier, SYMBOL, TRADIER_API_KEY, session_date)
        if low is not None:
            return low, high, "tradier_core_only"
        low, high = await loop.run_in_executor(None, fetch_session_range_massive_daily, SYMBOL, MASSIVE_API_KEY, session_date)
        if low is not None:
            return low, high, "massive_daily"
        return None, None, None

    async def resolve(self, session_date: date):
        """(low, high, source) for a session — stored row if present, else computed and stored."""
        row = await self.get(session_date)
        if row and row.get("low") is not None and row.get("high") is not None:
            self.values[session_date] = (row["low"], row["high"])
            return row["low"], row["high"], row.get("source")
        low, high, src = await self._compute_auto(session_date)
        if low is None:
            return None, None, None
        await self.upsert(session_date, low=low, high=high, source=src, auto_low=low, auto_high=high)
        if src != "auto":
            await send_discord(
                f"⚠️ **Range fallback used for {session_date}** — source `{src}`"
                + (" (core hours only — misses overnight/early/late extremes)" if src == "tradier_core_only" else "")
                + f"\nL **{low:.2f}** / H **{high:.2f}** — check it on your /range page."
            )
        return low, high, src

    async def apply_env_manual(self):
        """Apply MANUAL_PREV_LOW/HIGH if dated with MANUAL_RANGE_DATE. Web-page overrides win."""
        if MANUAL_PREV_LOW is None or MANUAL_PREV_HIGH is None:
            return
        if MANUAL_RANGE_DATE is None:
            msg = ("⚠️ MANUAL_PREV_LOW/HIGH are set but MANUAL_RANGE_DATE is not — ignoring them. "
                   "Set MANUAL_RANGE_DATE=YYYY-MM-DD (the session the numbers came from), or use the /range page.")
            print(msg, flush=True)
            await send_discord(msg)
            return
        row = await self.get(MANUAL_RANGE_DATE)
        if row and row.get("source") == "manual":
            print(f"ℹ️ Env manual range for {MANUAL_RANGE_DATE} skipped — web override already set", flush=True)
            return
        await self.upsert(MANUAL_RANGE_DATE, low=MANUAL_PREV_LOW, high=MANUAL_PREV_HIGH, source="manual_env")
        print(f"📊 Env manual range applied for {MANUAL_RANGE_DATE}: low={MANUAL_PREV_LOW} high={MANUAL_PREV_HIGH}", flush=True)

    async def propose_and_announce(self, session_date: date, tracked: dict | None):
        row = await self.get(session_date) or {}
        if row.get("proposed_at"):
            return  # already proposed (e.g. bot restarted after 8:20)
        auto_low, auto_high, src = await self._compute_auto(session_date)
        t_low = t_high = None
        if tracked and tracked.get("date") == session_date:
            t_low, t_high = tracked.get("low"), tracked.get("high")

        fields = {"auto_low": auto_low, "auto_high": auto_high,
                  "tracked_low": t_low, "tracked_high": t_high,
                  "proposed_at": datetime.now(ET)}
        manual = row.get("source") in self.MANUAL_SOURCES
        if not manual and auto_low is not None:
            fields.update(low=auto_low, high=auto_high, source=src)
        elif not manual and auto_low is None and t_low is not None:
            fields.update(low=t_low, high=t_high, source="bot_tracked")
        await self.upsert(session_date, **fields)
        row = await self.get(session_date) or {}

        nxt = next_trading_day(session_date)
        lines = [f"📐 **Session range proposed — {session_date:%a %m/%d}** (9 PM–8 PM)"]
        if auto_low is not None:
            lines.append(f"Massive (`{src}`): L **{auto_low:.2f}** / H **{auto_high:.2f}**")
        else:
            lines.append("Massive: ❌ unavailable")
        if t_low is not None:
            lines.append(f"Bot-tracked: L **{t_low:.2f}** / H **{t_high:.2f}**")
            if auto_low is not None and (abs(auto_low - t_low) > RANGE_DISAGREE_WARN or abs(auto_high - t_high) > RANGE_DISAGREE_WARN):
                lines.append(f"⚠️ **Sources differ by more than ${RANGE_DISAGREE_WARN:.2f} — please check before 9 PM**")
        if manual:
            lines.append(f"✏️ Manual override already set (`{row.get('source')}`): L **{row['low']:.2f}** / H **{row['high']:.2f}** — keeping it")
        if row.get("low") is not None:
            lines.append(f"➡️ Goes live 9:00 PM for **{nxt:%a %m/%d}**: L **{row['low']:.2f}** / H **{row['high']:.2f}**")
        else:
            lines.append("❌ **No range available — set one on the /range page before 9 PM**")
        lines.append("Override on your /range page any time before 9 PM.")
        await send_discord("\n".join(lines))

    async def lock_and_announce(self, session_date: date):
        row = await self.get(session_date) or {}
        if row.get("locked"):
            return
        low, high, src = await self.resolve(session_date)
        await self.upsert(session_date, locked=True)
        nxt = next_trading_day(session_date)
        if low is None:
            await send_discord(f"❌ **Range lock failed for {session_date}** — no range. Phantom detection will use the last known range.")
            return
        await send_discord(
            f"🔒 **Range locked** — {session_date:%a %m/%d} session → previous range for **{nxt:%a %m/%d}**\n"
            f"L **{low:.2f}** / H **{high:.2f}**  (`{src}`)"
        )

    async def set_manual(self, session_date: date, low: float, high: float):
        old = await self.get(session_date) or {}
        await self.upsert(session_date, low=low, high=high, source="manual")
        was = f"L {old['low']:.2f} / H {old['high']:.2f} ({old.get('source')})" if old.get("low") is not None else "none"
        live = " — **applied live now**" if session_date == self.active_session else ""
        await send_discord(f"✏️ **Manual range set for {session_date:%a %m/%d}**: L **{low:.2f}** / H **{high:.2f}**{live}\nWas: {was}")

    async def clear_manual(self, session_date: date):
        row = await self.get(session_date) or {}
        low, high = row.get("auto_low"), row.get("auto_high")
        src = "auto"
        if low is None:
            low, high, src = await self._compute_auto(session_date)
        if low is None:
            return False
        await self.upsert(session_date, low=low, high=high, source=src)
        live = " — **applied live now**" if session_date == self.active_session else ""
        await send_discord(f"↩️ **Range for {session_date:%a %m/%d} reverted to auto**: L **{low:.2f}** / H **{high:.2f}**{live}")
        return True


async def run_range_scheduler(range_mgr: "SessionRangeManager", shared: dict):
    """8:20 PM propose, 9:00 PM lock, daily holiday refresh. Runs alongside the main loop."""
    holidays_refreshed = None
    print("🕐 Range scheduler started — propose 8:20 PM, lock 9:00 PM ET", flush=True)
    while True:
        try:
            now = datetime.now(ET)
            today, t = now.date(), now.time()
            if holidays_refreshed != today:
                await refresh_market_holidays()
                holidays_refreshed = today
            if is_trading_day(today):
                if t >= RANGE_PROPOSE_TIME:
                    await range_mgr.propose_and_announce(today, shared.get("tracked_range"))
                if t >= RANGE_LOCK_TIME:
                    await range_mgr.lock_and_announce(today)
        except Exception as e:
            print(f"⚠️ Range scheduler error: {e}", flush=True)
        await asyncio.sleep(15)


# ======================================================
# RANGE OVERRIDE WEB PAGE
# https://<railway-domain>/range?key=<RANGE_OVERRIDE_TOKEN>
# Keep that link private — anyone with it can change the range.
# ======================================================
def _range_page(range_mgr, key, session_date, row, msg=""):
    e = html_lib.escape
    def fmt(v):
        return f"{v:.2f}" if isinstance(v, (int, float)) else "—"
    row = row or {}
    live = range_mgr.values.get(range_mgr.active_session) if range_mgr.active_session else None
    live_line = (f"Live now: <b>{range_mgr.active_session:%a %m/%d}</b> session → "
                 f"L <b>{fmt(live[0])}</b> / H <b>{fmt(live[1])}</b>") if live else "Live now: —"
    return f"""<!DOCTYPE html><html><head><meta name="viewport" content="width=device-width,initial-scale=1">
<title>SPY range</title><style>
body{{font-family:-apple-system,system-ui,sans-serif;max-width:420px;margin:24px auto;padding:0 16px;color:#111}}
h1{{font-size:20px}} .card{{border:1px solid #ddd;border-radius:10px;padding:12px 14px;margin:12px 0}}
label{{display:block;margin-top:10px;font-size:14px}} input{{width:100%;font-size:18px;padding:8px;box-sizing:border-box}}
button{{font-size:17px;padding:10px;margin-top:14px;width:100%;border-radius:8px;border:0;background:#111;color:#fff}}
button.sec{{background:#eee;color:#111}} .msg{{background:#eef7ee;padding:8px;border-radius:8px}} small{{color:#666}}
</style></head><body>
<h1>SPY session range</h1>
{f'<p class="msg">{e(msg)}</p>' if msg else ''}
<div class="card">{live_line}</div>
<div class="card"><b>{session_date:%a %m/%d/%Y}</b> session (9 PM–8 PM)<br>
Current: L <b>{fmt(row.get('low'))}</b> / H <b>{fmt(row.get('high'))}</b> <small>({e(str(row.get('source') or '—'))}{', locked' if row.get('locked') else ''})</small><br>
<small>Massive: {fmt(row.get('auto_low'))} / {fmt(row.get('auto_high'))} · Bot-tracked: {fmt(row.get('tracked_low'))} / {fmt(row.get('tracked_high'))}</small></div>
<form method="post" action="/range">
<input type="hidden" name="key" value="{e(key)}">
<label>Session date<input name="session_date" type="date" value="{session_date.isoformat()}"></label>
<label>Swing low<input name="low" inputmode="decimal" value="{fmt(row.get('low')) if row.get('low') is not None else ''}"></label>
<label>Swing high<input name="high" inputmode="decimal" value="{fmt(row.get('high')) if row.get('high') is not None else ''}"></label>
<button name="action" value="set">Set manual range</button>
<button class="sec" name="action" value="clear">Revert to auto</button>
</form>
<p><small>Changes to the live session apply immediately. Each change is posted to Discord.</small></p>
</body></html>"""


async def start_range_server(range_mgr: "SessionRangeManager"):
    app = web.Application()

    async def health(_request):
        return web.Response(text="ok")

    def authed(key: str) -> bool:
        return bool(RANGE_OVERRIDE_TOKEN) and hmac.compare_digest(key or "", RANGE_OVERRIDE_TOKEN)

    async def get_range(request):
        key = request.query.get("key", "")
        if not authed(key):
            return web.Response(status=404, text="not found")
        try:
            sd = date.fromisoformat(request.query["date"]) if request.query.get("date") else last_completed_session()
        except ValueError:
            sd = last_completed_session()
        row = await range_mgr.get(sd)
        return web.Response(text=_range_page(range_mgr, key, sd, row, request.query.get("msg", "")),
                            content_type="text/html")

    async def post_range(request):
        form = await request.post()
        key = form.get("key", "")
        if not authed(key):
            return web.Response(status=404, text="not found")
        try:
            sd = date.fromisoformat(form.get("session_date", ""))
        except ValueError:
            sd = last_completed_session()
        msg = ""
        if not is_trading_day(sd) or sd > datetime.now(ET).date():
            msg = f"{sd} isn't a past/current trading day — nothing changed."
        elif form.get("action") == "clear":
            ok = await range_mgr.clear_manual(sd)
            msg = "Reverted to auto." if ok else "Couldn't fetch an auto range — nothing changed."
        else:
            low, high = to_float(form.get("low")), to_float(form.get("high"))
            if low is None or high is None or not (0 < low < high):
                msg = "Low and high must be numbers with low < high — nothing changed."
            elif (high - low) / low > 0.10:
                msg = "Range is wider than 10% — looks like a typo. Nothing changed."
            else:
                await range_mgr.set_manual(sd, low, high)
                msg = f"Saved: L {low:.2f} / H {high:.2f}"
        from urllib.parse import urlencode
        raise web.HTTPSeeOther("/range?" + urlencode({"key": key, "date": sd.isoformat(), "msg": msg}))

    app.router.add_get("/health", health)
    if RANGE_OVERRIDE_TOKEN:
        app.router.add_get("/range", get_range)
        app.router.add_post("/range", post_range)
    else:
        print("⚠️ RANGE_OVERRIDE_TOKEN not set — /range override page disabled (env vars still work)", flush=True)

    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", HTTP_PORT).start()
    print(f"🌐 Range override server listening on port {HTTP_PORT}", flush=True)


async def run_qct_scheduler(qct_tracker, shared=None):
    """
    Separate coroutine — runs alongside the main websocket loop via asyncio.gather.
    3:30 PM ET: intraday check using streamed volume.
    8:05 PM ET: EOD report using official Massive API volume (gives API time to finalize).
    Resets flags for the new day automatically.
    """
    reported_330 = False
    reported_eod = False
    last_report_date = None

    print("🕐 QCT scheduler started — will report at 3:30 PM and 8:05 PM ET", flush=True)

    while True:
        now_et = datetime.now(ET)
        today = now_et.date()

        # Skip weekends and full-day holidays — no reports
        if not is_trading_day(today):
            await asyncio.sleep(30)
            continue

        # Reset flags on new trading day
        if last_report_date is not None and today > last_report_date:
            reported_330 = False
            reported_eod = False

        t = now_et.time()

        # 3:30 PM intraday report — streamed volume is fine here, market still open
        if not reported_330 and t >= time(15, 30) and t < time(20, 5):
            report = qct_tracker.build_report("Intraday 3:30 PM Check")
            print(f"\n{report}\n", flush=True)
            await send_discord(report)
            reported_330 = True
            last_report_date = today

        # 8:05 PM EOD report — fetch official OHLC from Massive API, compute CLV
        if not reported_eod and t >= time(20, 5):
            print("📊 Fetching official OHLC for QCT EOD report...", flush=True)
            ohlcv = await fetch_official_open_close(SYMBOL, MASSIVE_API_KEY)
            official_vol = None
            clv = None
            if ohlcv is not None:
                official_vol = ohlcv["volume"]
                clv = compute_clv(ohlcv["close"], ohlcv["low"], ohlcv["high"])
                if clv is not None:
                    print(f"📐 CLV computed: {clv:.4f} (C={ohlcv['close']} L={ohlcv['low']} H={ohlcv['high']})", flush=True)
                else:
                    print("⚠️ CLV could not be computed (zero range?)", flush=True)
            else:
                # Fallback: try volume-only fetch so we still get the volume line
                print("⚠️ OHLC fetch failed — falling back to volume-only fetch", flush=True)
                official_vol = await fetch_official_daily_volume(SYMBOL, MASSIVE_API_KEY)
            report = qct_tracker.build_report("End-of-Day Summary", official_volume=official_vol, clv=clv)
            print(f"\n{report}\n", flush=True)
            await send_discord(report)
            reported_eod = True
            last_report_date = today

            # ── EOD summaries for zero-size, dark pool, phantom ──────────
            _zero_logger       = shared.get("zero_logger")       if shared else None
            _dark_pool_tracker = shared.get("dark_pool_tracker") if shared else None
            _phantom_tracker   = shared.get("phantom_tracker")   if shared else None

            if _zero_logger and _zero_logger.zero_trades:
                print("📎 Sending zero-size EOD summary + CSV...", flush=True)
                await _zero_logger.save_summary()

            if _dark_pool_tracker and _dark_pool_tracker.dark_pool_prints:
                print("🟣 Sending dark pool EOD summary...", flush=True)
                await _dark_pool_tracker.save_summary()

            if _phantom_tracker and _phantom_tracker.phantom_prints:
                print("👻 Sending phantom EOD summary...", flush=True)
                await _phantom_tracker.save_summary()

            # Clear in-memory lists after all EOD sends complete
            if _zero_logger:
                _zero_logger.zero_trades.clear()
            if _dark_pool_tracker:
                _dark_pool_tracker.dark_pool_prints.clear()
            if _phantom_tracker:
                _phantom_tracker.phantom_prints.clear()
            print("🧹 In-memory trade lists cleared for new day.", flush=True)

        # Sleep 30 seconds between checks — lightweight
        await asyncio.sleep(30)


# ======================================================
# MAIN
# ======================================================
async def run(shared=None):
    # ── Trade-date clock + previous range ───────────────────────────────────
    await refresh_market_holidays()
    range_mgr = SessionRangeManager()
    await range_mgr.init()
    await range_mgr.apply_env_manual()
    if shared is not None:
        shared["range_mgr"] = range_mgr
    asyncio.create_task(start_range_server(range_mgr))

    current_trade_date = trade_date_for(datetime.now(ET))
    prev_session = prev_trading_day(current_trade_date)
    prev_low, prev_high, prev_src = await range_mgr.resolve(prev_session)
    if prev_low is None or prev_high is None:
        print("❌ FATAL: Could not get previous session range from any source", flush=True)
        return
    range_mgr.active_session = prev_session
    print(f"📊 Trade date {current_trade_date} — previous range ({prev_session}, {prev_src}): "
          f"low={prev_low}, high={prev_high}", flush=True)
    
    # Connect to Postgres
    db = await init_postgres()
    
    # Initialize zero-size trade logger
    zero_logger = None
    if ZERO_SIZE_LOGGING_ENABLED:
        zero_logger = ZeroSizeTradeLogger(SYMBOL)
        print("✅ Zero-size trade logging ENABLED", flush=True)
    else:
        print("⏸️ Zero-size trade logging DISABLED", flush=True)

    # Initialize anchor detector (independent of zero_logger)
    anchor_detector = AnchorDetector()
    if ANCHOR_ENABLED:
        print(f"⚓ Anchor detector ENABLED — threshold={ANCHOR_THRESHOLD} prints / {ANCHOR_WINDOW_SEC}s window, tolerance=±${ANCHOR_PRICE_TOLERANCE}", flush=True)
    else:
        print("⏸️ Anchor detector DISABLED", flush=True)

    # Initialize print velocity spike detector (independent of all other trackers)
    velocity_spike_detector = PrintVelocitySpikeDetector()
    if VELOCITY_SPIKE_ENABLED:
        print(
            f"📈 Print velocity spike detector ENABLED — "
            f"{VELOCITY_SPIKE_WINDOW_SEC}s window, {VELOCITY_SPIKE_MULTIPLIER}x threshold, "
            f"${VELOCITY_SPIKE_PRICE_GATE} price gate, {VELOCITY_SPIKE_COOLDOWN}s cooldown",
            flush=True
        )
    else:
        print("⏸️ Print velocity spike detector DISABLED", flush=True)
    
    # Initialize dark pool tracker
    dark_pool_tracker = DarkPoolTracker(SYMBOL, DARK_POOL_SIZE_THRESHOLD)
    print("✅ Dark pool tracker ENABLED", flush=True)
    
    # Initialize phantom print tracker
    phantom_tracker = PhantomPrintTracker(SYMBOL)
    print("✅ Phantom print tracker ENABLED", flush=True)

    # Initialize QCT tracker
    qct_tracker = QCTTracker(SYMBOL)
    if shared is not None:
        shared["qct_tracker"] = qct_tracker
        shared["zero_logger"] = zero_logger
        shared["dark_pool_tracker"] = dark_pool_tracker
        shared["phantom_tracker"] = phantom_tracker

    # Session ranges
    today_low = None
    today_high = None
    premarket_low = None
    premarket_high = None
    afterhours_low = None
    afterhours_high = None

    # ── Startup range seed ──────────────────────────────────────────────────
    # Fetch today's validated range immediately on startup so that a mid-session
    # restart doesn't spend 100 trades rebuilding a range from scratch (which
    # would be missing all pre-market / earlier session activity).
    print("🔍 Fetching current session range before starting stream...", flush=True)
    seed_low, seed_high = await fetch_session_range(SYMBOL, MASSIVE_API_KEY, current_trade_date)
    if seed_low is not None and seed_high is not None:
        today_low = seed_low
        today_high = seed_high
        print(f"✅ Startup range seeded: low={today_low} high={today_high} — phantom detection active immediately", flush=True)
    else:
        print("⚠️ No session range available yet (pre-market or non-trading day) — will build from incoming trades", flush=True)
    # ────────────────────────────────────────────────────────────────────────

    # Bot-tracked session range (real, phantom-filtered trades only; never overwritten by the poll).
    # Compared against Massive in the 8:20 PM range post.
    tracked = {"date": current_trade_date, "low": None, "high": None}
    if shared is not None:
        shared["tracked_range"] = tracked

    # Today's range API poll — corrects today_low/today_high every 5 minutes
    # against Massive's server-validated data, preventing phantom contamination
    TODAY_RANGE_POLL_INTERVAL = 300  # seconds
    last_today_range_poll = 0.0
    
    # Cooldown tracking
    last_phantom_alert = 0
    last_velocity_alert = 0
    
    # Velocity divergence tracking
    velocity_windows = deque(maxlen=10)  # Keep last 10 windows (5 minutes of data)
    current_velocity_window = None
    velocity_confirmation_count = 0  # Track consecutive divergence windows
    
    # Tracking for initial range establishment
    # If startup seed succeeded, skip warmup — range is already known
    INITIAL_TRADES_THRESHOLD = 100  # Wait for 100 trades before enabling phantom detection
    initial_trades_count = 0 if today_low is None else INITIAL_TRADES_THRESHOLD
    
    # Track last summary generation time (generate once at end of day)
    last_summary_date = None
    summary_generated_today = False
    
    while True:
        try:
            async with websockets.connect(
                WS_URL,
                ping_interval=20,  # Send keepalive ping every 20 seconds
                ping_timeout=10    # Wait 10 seconds for pong response
            ) as ws:
                # Authenticate
                auth_msg = {"action": "auth", "params": MASSIVE_API_KEY}
                await ws.send(json.dumps(auth_msg))
                print("🔐 Authenticated.", flush=True)
                
                # Subscribe to trades
                sub_msg = {"action": "subscribe", "params": f"T.{SYMBOL}"}
                await ws.send(json.dumps(sub_msg))
                print(f"📡 Subscribed to {SYMBOL}", flush=True)
                
                # Main message loop
                async for raw in ws:
                    try:
                        msg = json.loads(raw)
                    except Exception as e:
                        print(f"⚠️ JSON parse error: {e}", flush=True)
                        continue
                        
                    events = msg if isinstance(msg, list) else [msg]
                    
                    for e in events:
                        if e.get("ev") != "T":
                            continue
                            
                        price = to_float(e.get("p"))
                        if price is None:
                            continue
                            
                        size = e.get("s", 0)
                        conds = e.get("c", [])
                        for c in conds:
                            if c not in PHANTOM_RELEVANT_CONDITIONS and c not in IGNORE_CONDITIONS:
                                print(f"⚠️ Unknown condition code {c} in trade: {e}", flush=True)
                        exch = e.get("x")
                        sip_ts_raw = e.get("t")
                        trf_ts_raw = e.get("trft")
                        sequence = e.get("q")
                        trf_id = e.get("trfi")

                        if LOG_ALL_TRADES:
                            print(f"TRADE {price} size={size} cond={conds} exch={exch}")

                        trade_dt = datetime.fromtimestamp(sip_ts_raw/1000, tz=ET)
                        tm = trade_dt.time()
                        trade_td = trade_date_for(trade_dt)
                        session = session_for(tm)

                        # ====================================================================
                        # TRADE-DATE ROLLOVER (9 PM ET)
                        # First trade of a new trade date: the session that just ended
                        # becomes the previous range, today's range resets, warmup restarts.
                        # Only rolls forward — a late-reported print from the old session
                        # can't roll the date back.
                        # ====================================================================
                        if trade_td > current_trade_date:
                            current_trade_date = trade_td
                            new_prev_session = prev_trading_day(current_trade_date)
                            n_low, n_high, n_src = await range_mgr.resolve(new_prev_session)
                            if n_low is not None:
                                prev_low, prev_high, prev_src = n_low, n_high, n_src
                                prev_session = new_prev_session
                                range_mgr.active_session = prev_session
                            else:
                                print(f"⚠️ No range for {new_prev_session} — keeping previous range {prev_low}/{prev_high}", flush=True)
                            today_low = today_high = None
                            premarket_low = premarket_high = None
                            afterhours_low = afterhours_high = None
                            tracked.update(date=current_trade_date, low=None, high=None)
                            initial_trades_count = 0
                            last_today_range_poll = time_module.time()  # nothing to poll yet; first poll in 5 min
                            roll_msg = (
                                f"🌙 **New trade date: {current_trade_date:%a %m/%d}** ({session} session open)\n"
                                f"Previous range ({prev_session:%a %m/%d}, `{prev_src}`): "
                                f"L **{prev_low:.2f}** / H **{prev_high:.2f}**\n"
                                f"Today's range reset — phantom detection warming up ({INITIAL_TRADES_THRESHOLD} trades)."
                            )
                            print(roll_msg.replace("**", ""), flush=True)
                            asyncio.create_task(send_discord(roll_msg))

                        # Live override from the /range page (applies immediately)
                        live = range_mgr.values.get(prev_session)
                        if live and live != (prev_low, prev_high):
                            prev_low, prev_high = live
                            print(f"✏️ Previous range updated live: low={prev_low} high={prev_high}", flush=True)

                        # QCT volume tracking — record every trade (all sessions, all sizes), by trade date
                        qct_tracker.record_trade(size, conds, trade_td)

                        # ====================================================================
                        # END-OF-DAY SUMMARY GENERATION
                        # Generate summary once after market close
                        # Skip weekends and market holidays
                        # ====================================================================
                        current_date = datetime.now(ET).date()
                        is_after_close = tm >= time(20, 0)  # After 8 PM ET
                        
                        if is_after_close and not summary_generated_today and (last_summary_date is None or last_summary_date < current_date):
                            # EOD summaries, CSV uploads, and memory clears are all handled by
                            # run_qct_scheduler at 8:05 PM. This block only sets the flag so the
                            # main loop doesn't keep re-entering here on every post-8PM trade.
                            # Do NOT clear in-memory lists here — the scheduler needs them intact.
                            summary_generated_today = True
                            last_summary_date = current_date
                        
                        # Reset flag for new day
                        if last_summary_date is not None and current_date > last_summary_date:
                            summary_generated_today = False

                        # ====================================================================
                        # TODAY'S RANGE POLL — correct today_low/today_high every 5 minutes
                        # from Massive's server-validated aggregate data.
                        # Phantom prints excluded server-side, so any contamination from
                        # missed phantoms gets corrected automatically each poll cycle.
                        # ====================================================================
                        now_poll = time_module.time()
                        if now_poll - last_today_range_poll >= TODAY_RANGE_POLL_INTERVAL:
                            last_today_range_poll = now_poll
                            api_low, api_high = await fetch_session_range(SYMBOL, MASSIVE_API_KEY, current_trade_date)
                            if api_low is not None and api_high is not None:
                                # Always trust the API as the authoritative range.
                                # This handles both directions:
                                #   - Expands range OUT if pre-market/session moved beyond the seed
                                #   - Pulls range IN if phantoms contaminated it (corrects inflated extremes)
                                # The range guard still blocks intra-poll phantom contamination from
                                # individual trades between poll cycles.
                                today_low = api_low
                                today_high = api_high

                        # ====================================================================
                        # ZERO-SIZE TRADE DETECTION
                        # Check for zero-size trades and log them for pattern analysis
                        # ====================================================================
                        if zero_logger and size == 0:
                            # Build trade data dict for logger
                            zero_trade_data = {
                                'price': price,
                                'size': size,
                                'exchange': exch,
                                'conditions': conds,
                                'sequence': sequence,
                                'sip_timestamp': sip_ts_raw,
                                'trf_timestamp': trf_ts_raw,
                                'trf_id': trf_id
                            }
                            trade_record = zero_logger.log_zero_trade(zero_trade_data)

                            # Buffer for 30s Discord summary (replaces immediate-first + 10s-batch)
                            zero_logger.queue_discord_alert(trade_record)

                            # Flush Discord summary every 30s
                            asyncio.create_task(zero_logger.flush_discord_summary())

                            # Flush console buffer every 30s to keep Railway logs manageable
                            zero_logger.flush_console_buffer()

                            # Flush [37]-only TRF summary to Discord once per hour
                            asyncio.create_task(zero_logger.flush_trf_hourly())

                        # ── ANCHOR DETECTOR ─────────────────────────────────────────────
                        # Runs on ALL zero-size trades regardless of zero_logger state.
                        # Does not touch CSV/JSON — pure in-memory density check.
                        if size == 0 and ANCHOR_ENABLED:
                            ts_unix = sip_ts_raw / 1000.0
                            triggered_bucket = anchor_detector.feed(price, conds, ts_unix)
                            if triggered_bucket is not None:
                                count = anchor_detector.get_count(triggered_bucket, ts_unix)
                                now_str = datetime.fromtimestamp(ts_unix, tz=ET).strftime("%H:%M:%S ET")
                                anchor_msg = (
                                    f"⚓ **ANCHOR FORMING** ({now_str})\n"
                                    f"`${triggered_bucket:.2f}  —  {count:,} prints in {ANCHOR_WINDOW_SEC}s window`\n"
                                    f"Conditions: {conds}  |  Cooldown: {ANCHOR_COOLDOWN}s per level"
                                )
                                print(f"⚓ ANCHOR DETECTED ${triggered_bucket:.2f} — {count:,} prints in {ANCHOR_WINDOW_SEC}s", flush=True)
                                await send_discord_anchor(anchor_msg)  # await directly — guaranteed delivery before processing continues

                        # ── PRINT VELOCITY SPIKE DETECTOR ───────────────────────────────
                        # Runs on ALL zero-size trades, any conditions.
                        # Fires to main Discord when print density > 1.75x baseline
                        # AND price moved >= $0.15 in the same 2-min window.
                        # No shared state with AnchorDetector.
                        if size == 0 and VELOCITY_SPIKE_ENABLED:
                            ts_unix_vs = sip_ts_raw / 1000.0
                            spike = velocity_spike_detector.feed(price, ts_unix_vs)
                            if spike is not None:
                                now_str_vs = datetime.fromtimestamp(ts_unix_vs, tz=ET).strftime("%H:%M:%S ET")
                                direction_arrow = "📈" if spike["direction"] == "UP" else "📉"
                                is_major_spike = spike["current_count"] >= 2000
                                if is_major_spike:
                                    # High-visibility formatting for 2k+ spikes
                                    header = f"🚨🚨 {direction_arrow} **‼️ MAJOR INSTITUTIONAL VELOCITY SPIKE ‼️** {direction_arrow} 🚨🚨"
                                    count_line = f"**`{spike['current_count']:,} prints in {spike['window_sec']}s  ({spike['multiplier']:.2f}x baseline of {spike['baseline_avg']:.0f})`**"
                                else:
                                    header = f"{direction_arrow} **INSTITUTIONAL VELOCITY SPIKE**"
                                    count_line = f"`{spike['current_count']:,} prints in {spike['window_sec']}s  ({spike['multiplier']:.2f}x baseline of {spike['baseline_avg']:.0f})`"
                                spike_msg = (
                                    f"{header} ({now_str_vs})\n"
                                    f"{count_line}\n"
                                    f"Price: **${spike['price_open']:.2f} → ${spike['price_close']:.2f}** "
                                    f"({spike['direction']}, Δ${spike['price_move']:.2f})"
                                )
                                print(
                                    f"{'🚨' if is_major_spike else '📈'} VELOCITY SPIKE {now_str_vs} — "
                                    f"{spike['current_count']:,} prints ({spike['multiplier']:.2f}x) "
                                    f"${spike['price_open']:.2f}→${spike['price_close']:.2f} Δ${spike['price_move']:.2f}",
                                    flush=True
                                )
                                asyncio.create_task(send_discord(spike_msg))
                                asyncio.create_task(send_discord_velocity_spike(spike_msg))  # duplicate to velocity spike channel (9:25 AM – 4:15 PM ET only)

                        # Update session-specific categories FIRST (needed for categorization)
                        in_overnight = session == "overnight"
                        in_premarket = session == "early"
                        in_rth = session == "core"
                        in_afterhours = session == "late"
                        
                        # Increment trade counter for initial range establishment
                        initial_trades_count += 1

                        # Filter out zero-size trades from all detection systems —
                        # they are reference/reporting artifacts, not real trades
                        is_real_trade = size > 0

                        # Filter out bad conditions (needed by multiple detection systems)
                        bad_conditions = any(c in IGNORE_CONDITIONS for c in conds)

                        # ====================================================================
                        # PHANTOM DETECTION - DO THIS *BEFORE* UPDATING RANGES
                        # Critical: Check against existing range before the current trade modifies it
                        # ====================================================================
                        phantom_cond_ok = (
                            any(c in PHANTOM_RELEVANT_CONDITIONS for c in conds)
                            and not bad_conditions
                        )
                        
                        outside_prev = (
                            price > prev_high + PHANTOM_OUTSIDE_PREV or
                            price < prev_low - PHANTOM_OUTSIDE_PREV
                        )
                        
                        if initial_trades_count < INITIAL_TRADES_THRESHOLD:
                            # During warmup, skip outside_current_far (range not established yet)
                            # but still block prices already outside yesterday's range from polluting today_low/today_high
                            compare_low = today_low
                            compare_high = today_high
                            is_phantom = outside_prev and phantom_cond_ok and exch == 4
                        else:
                            # Use CURRENT range (before this trade updates it)
                            compare_low = today_low
                            compare_high = today_high
                            
                            outside_current_far = False
                            if compare_high is not None and compare_low is not None:
                                outside_current_far = (
                                    price > compare_high + PHANTOM_GAP_FROM_CURRENT or
                                    price < compare_low - PHANTOM_GAP_FROM_CURRENT
                                )
                            
                            is_phantom = (
                                phantom_cond_ok and
                                outside_prev and
                                outside_current_far and
                                exch == 4
                            )

                            # Diagnostic: log which gate blocked phantom detection
                            # Only fires for trades that are outside prev range but didn't fully trigger
                            if not is_phantom and outside_prev and size > 0 and not bad_conditions:
                                gates = []
                                if not phantom_cond_ok:
                                    gates.append(f"cond_ok=❌(conds={conds})")
                                if not outside_prev:
                                    gates.append(f"outside_prev=❌(price={price} prev=[{prev_low},{prev_high}])")
                                if not outside_current_far:
                                    gates.append(f"outside_current=❌(price={price} current=[{compare_low},{compare_high}] gap={PHANTOM_GAP_FROM_CURRENT})")
                                if gates:
                                    if LOG_PHANTOM_DIAGNOSTIC:
                                        print(f"👻 PHANTOM BLOCKED ${price} conds={conds} | {' | '.join(gates)}", flush=True)
                        
                        now = time_module.time()

                        # ====================================================================
                        # UPDATE RANGES - Only for non-phantom trades
                        # Phantom prints shouldn't pollute the real trading range
                        # ====================================================================
                        # Range guard: once warmup is complete and today's range is established,
                        # block any price more than PHANTOM_GAP_FROM_CURRENT ($0.25) beyond the
                        # current range. The 5-minute API poll resets any contamination so this
                        # guard only needs to catch intra-poll phantoms.
                        # Before warmup (first 100 trades) let everything through — phantom
                        # detection handles out-of-range prices during that window.
                        if (initial_trades_count >= INITIAL_TRADES_THRESHOLD and
                                today_low is not None and today_high is not None and
                                not (in_premarket or in_overnight)):
                            # Range guard only applies during RTH and after-hours, not pre-market or overnight.
                            # Overnight is thin and gaps on news — same reasoning as pre-market.
                            # Pre-market can make large legitimate moves (e.g. gap-up/down on news)
                            # that would be wrongly blocked by the $0.25 intra-poll guard.
                            # The API poll already corrects the range every 5 min, so pre-market
                            # contamination is bounded to at most one poll interval.
                            range_safe = (
                                price >= today_low - PHANTOM_GAP_FROM_CURRENT and
                                price <= today_high + PHANTOM_GAP_FROM_CURRENT
                            )
                        else:
                            range_safe = True  # Warmup, range not established, or pre-market — let through

                        if range_safe and not is_phantom and is_real_trade:
                            # Update today's full session range
                            if today_low is None or price < today_low:
                                today_low = price
                            if today_high is None or price > today_high:
                                today_high = price
                            # Bot-tracked range (never overwritten by the API poll)
                            if tracked["low"] is None or price < tracked["low"]:
                                tracked["low"] = price
                            if tracked["high"] is None or price > tracked["high"]:
                                tracked["high"] = price

                            # Update session-specific ranges
                            if in_premarket:
                                if premarket_low is None or price < premarket_low:
                                    premarket_low = price
                                if premarket_high is None or price > premarket_high:
                                    premarket_high = price
                                    
                            elif in_afterhours:
                                if afterhours_low is None or price < afterhours_low:
                                    afterhours_low = price
                                if afterhours_high is None or price > afterhours_high:
                                    afterhours_high = price
                        elif not range_safe and is_real_trade:
                            if LOG_PHANTOM_DIAGNOSTIC:
                                print(f"🛡️ RANGE GUARD blocked ${price} conds={conds} — outside current=[{today_low},{today_high}] gap={PHANTOM_GAP_FROM_CURRENT}", flush=True)

                        # ====================================================================
                        # VELOCITY DIVERGENCE TRACKING
                        # Track trades in rolling windows, detect when velocity drops at extremes
                        # ====================================================================
                        if VELOCITY_ENABLED and is_real_trade and not bad_conditions:
                            current_time = time_module.time()
                            
                            # Initialize or rotate velocity window
                            if current_velocity_window is None:
                                current_velocity_window = VelocityWindow(current_time)
                            elif current_velocity_window.is_complete(current_time):
                                # Mark extremes relative to the previous window before archiving
                                if velocity_windows:
                                    prev = velocity_windows[-1]
                                    current_velocity_window.mark_extremes(
                                        prev.highest_price, prev.lowest_price
                                    )
                                # Archive completed window and start new one
                                velocity_windows.append(current_velocity_window)
                                current_velocity_window = VelocityWindow(current_time)
                            
                            # Add trade to current window (no session high/low needed anymore)
                            current_velocity_window.add_trade(price, size, None, None)
                            
                            # Check for divergence when window completes
                            if len(velocity_windows) >= VELOCITY_CONFIRMATION_WINDOWS + 1:
                                # Exclude first 5 min and last 5 min of RTH
                                market_open_time = datetime.combine(datetime.now(ET).date(), time(9, 30), tzinfo=ET)
                                market_close_time = datetime.combine(datetime.now(ET).date(), time(16, 0), tzinfo=ET)
                                current_dt = datetime.now(ET)
                                
                                time_since_open = (current_dt - market_open_time).total_seconds()
                                time_until_close = (market_close_time - current_dt).total_seconds()
                                
                                in_valid_window = (
                                    in_rth and 
                                    time_since_open > 300 and  # After first 5 min
                                    time_until_close > 300     # Before last 5 min
                                )
                                
                                if in_valid_window:
                                    # OPTION 3: Check all three divergence types
                                    
                                    # 1. Classic Divergence (with OR logic)
                                    is_divergence, alert_data = detect_velocity_divergence(
                                        velocity_windows,
                                        today_high if today_high else 0,
                                        today_low if today_low else 0
                                    )
                                    
                                    # 2. Exhaustion Detection
                                    is_exhaustion, exhaustion_data = detect_exhaustion(velocity_windows)
                                    
                                    # 3. Acceleration Divergence
                                    is_acceleration, acceleration_data = detect_acceleration_divergence(velocity_windows)
                                    
                                    # Handle Classic Divergence Alert
                                    if is_divergence:
                                        velocity_confirmation_count += 1
                                        
                                        # Alert after required confirmations and cooldown
                                        if (velocity_confirmation_count >= VELOCITY_CONFIRMATION_WINDOWS and 
                                            now - last_velocity_alert > VELOCITY_COOLDOWN):
                                            
                                            last_velocity_alert = now
                                            velocity_confirmation_count = 0  # Reset counter
                                            
                                            # Determine emoji based on signal strength
                                            emoji = "⚡⚡" if alert_data.get('signal_strength') == 'STRONG' else "⚡"
                                            
                                            print(
                                                f"{emoji} VELOCITY DIVERGENCE {ts_str()} "
                                                f"{alert_data['direction']} @ ${alert_data['price']:.2f} "
                                                f"trade_vel_drop={alert_data['trade_vel_drop_pct']:.1f}% "
                                                f"volume_vel_drop={alert_data['volume_vel_drop_pct']:.1f}% "
                                                f"strength={alert_data.get('signal_strength', 'MODERATE')}",
                                                flush=True
                                            )
                                            
                                            # Send to Discord with signal strength indicator
                                            vel_msg = (
                                                f"{emoji} **Velocity Divergence Detected**\n"
                                                f"Signal Strength: **{alert_data.get('signal_strength', 'MODERATE')}**\n"
                                                f"Direction: **{alert_data['direction']}** at **${alert_data['price']:.2f}**\n"
                                                f"Trade Velocity Drop: **{alert_data['trade_vel_drop_pct']:.1f}%**\n"
                                                f"Volume Velocity Drop: **{alert_data['volume_vel_drop_pct']:.1f}%**\n"
                                                f"Current Window: {alert_data['current_trade_count']} trades, "
                                                f"{alert_data['current_volume']:,} shares\n"
                                                f"Previous Avg: {alert_data['prev_avg_trades']:.0f} trades per window\n"
                                                f"Session Range: [{alert_data['session_low']:.2f}, {alert_data['session_high']:.2f}]\n"
                                                f"Time: {ts_str()}\n\n"
                                                f"💡 **What This Means:** Price made new {alert_data['direction'].lower()} but "
                                                f"{'with significantly weaker' if alert_data.get('signal_strength') == 'STRONG' else 'with declining'} "
                                                f"participation. Potential reversal or consolidation ahead."
                                            )
                                            asyncio.create_task(send_discord(vel_msg))
                                    else:
                                        # Reset confirmation counter if divergence not detected
                                        velocity_confirmation_count = 0
                                    
                                    # Handle Exhaustion Alert (separate from classic divergence)
                                    if is_exhaustion and now - last_velocity_alert > VELOCITY_COOLDOWN:
                                        last_velocity_alert = now
                                        
                                        print(
                                            f"💀 EXHAUSTION DETECTED {ts_str()} "
                                            f"{exhaustion_data['direction']} @ ${exhaustion_data['price']:.2f} "
                                            f"volume={exhaustion_data['volume_ratio_pct']:.1f}% of avg "
                                            f"({exhaustion_data['current_volume']:,} vs {exhaustion_data['avg_prev_volume']:,.0f})",
                                            flush=True
                                        )
                                        
                                        exh_msg = (
                                            f"💀 **Exhaustion Pattern Detected**\n"
                                            f"Direction: **{exhaustion_data['direction']}** at **${exhaustion_data['price']:.2f}**\n"
                                            f"Volume Ratio: **{exhaustion_data['volume_ratio_pct']:.1f}%** of recent average\n"
                                            f"Current Volume: **{exhaustion_data['current_volume']:,} shares**\n"
                                            f"Recent Avg: **{exhaustion_data['avg_prev_volume']:,.0f} shares**\n"
                                            f"Current Trades: {exhaustion_data['current_trade_count']}\n"
                                            f"Time: {ts_str()}\n\n"
                                            f"💡 **What This Means:** Price pushed to new {exhaustion_data['direction'].lower()} "
                                            f"on only {exhaustion_data['volume_ratio_pct']:.0f}% of normal volume. "
                                            f"Classic exhaustion - fewer participants willing to chase. "
                                            f"{'Bearish reversal' if exhaustion_data['direction'] == 'HIGH' else 'Bullish reversal'} likely."
                                        )
                                        asyncio.create_task(send_discord(exh_msg))
                                    
                                    # Handle Acceleration Divergence Alert
                                    if is_acceleration and now - last_velocity_alert > VELOCITY_COOLDOWN:
                                        last_velocity_alert = now
                                        
                                        print(
                                            f"🔥 ACCELERATION DIVERGENCE {ts_str()} "
                                            f"{acceleration_data['direction']} @ ${acceleration_data['price']:.2f} "
                                            f"volatility+{acceleration_data['volatility_increase_pct']:.1f}% "
                                            f"velocity-{acceleration_data['velocity_decrease_pct']:.1f}%",
                                            flush=True
                                        )
                                        
                                        acc_msg = (
                                            f"🔥 **Acceleration Divergence Detected**\n"
                                            f"Direction: **{acceleration_data['direction']}** at **${acceleration_data['price']:.2f}**\n"
                                            f"Volatility Increase: **+{acceleration_data['volatility_increase_pct']:.1f}%**\n"
                                            f"Velocity Decrease: **-{acceleration_data['velocity_decrease_pct']:.1f}%**\n"
                                            f"Current Range: **${acceleration_data['current_range']:.2f}**\n"
                                            f"Previous Range: **${acceleration_data['previous_range']:.2f}**\n"
                                            f"Current Trades: {acceleration_data['current_trade_count']}\n"
                                            f"Time: {ts_str()}\n\n"
                                            f"💡 **What This Means:** Price is moving faster (wider ranges) but "
                                            f"with fewer participants (declining velocity). Classic blow-off pattern. "
                                            f"{'Buyers exhausting at top' if acceleration_data['direction'] == 'HIGH' else 'Sellers exhausting at bottom'}. "
                                            f"Sharp reversal often follows."
                                        )
                                        asyncio.create_task(send_discord(acc_msg))

                        # ====================================================================
                        # QCT-AS-PHANTOM DETECTION
                        # Trades with conditions [41, 52, 53] are QCT and excluded from
                        # normal phantom detection, but if they're outside both the previous
                        # AND current range they deserve a special alert.
                        # ====================================================================
                        QCT_CONDITIONS = frozenset([41, 52, 53])
                        is_qct_only = set(conds) == QCT_CONDITIONS
                        if (is_qct_only and exch == 4 and size > 0 and
                                outside_prev and
                                initial_trades_count >= INITIAL_TRADES_THRESHOLD and
                                compare_high is not None and compare_low is not None and
                                (price > compare_high + PHANTOM_GAP_FROM_CURRENT or
                                 price < compare_low - PHANTOM_GAP_FROM_CURRENT)):
                            qct_distance = min(
                                abs(price - compare_high),
                                abs(price - compare_low)
                            )
                            now_str_qct = datetime.now(ET).strftime("%H:%M:%S ET")
                            print(
                                f"🟠 QCT-AS-PHANTOM {ts_str()} ${price} "
                                f"size={size} conds={conds} exch={exch} seq={sequence} "
                                f"distance=${qct_distance:.2f} from current range "
                                f"prev=[{prev_low},{prev_high}] current=[{compare_low},{compare_high}]",
                                flush=True
                            )
                            qct_phantom_msg = (
                                f"🟠 **{SYMBOL} Qualified Contingent Trade as Phantom Print Detected**{' 🌙 Overnight' if in_overnight else ''} ({now_str_qct})\n"
                                f"Price: **${price}**  |  Size: {size:,}  |  Exch: {exch}\n"
                                f"Conditions: [41, 52, 53] — QCT / Contingent / TTE\n"
                                f"Distance from current range: **${qct_distance:.2f}**\n"
                                f"Prev range: [{prev_low}, {prev_high}]  |  "
                                f"Current range: [{compare_low}, {compare_high}]\n"
                                f"Sequence: {sequence}  |  TRF ID: {trf_id}"
                            )
                            asyncio.create_task(send_discord(qct_phantom_msg))
                            asyncio.create_task(send_discord_phantom(qct_phantom_msg))  # duplicate to phantom channel
                            ps_qct_msg = (
                                f"A new $SPY QCT PhantomSpot has recorded... @PSA\n"
                                f"Price: ${price} | Size: {size:,}"
                            )
                            if public_ok(session):
                                asyncio.create_task(send_discord_phantomspot(ps_qct_msg))  # public PhantomSpot Discord

                            # Log to phantom tracker so it appears in EOD summary and CSV.
                            # Skip during the 4:00–4:05 AM overnight carryover flush window.
                            if not (OVERNIGHT_CARRYOVER_FILTER and time(4, 0) <= tm < time(4, 5)):
                                qct_phantom_trade_data = {
                                    'price': price,
                                    'size': size,
                                    'exchange': exch,
                                    'conditions': conds,
                                    'sequence': sequence,
                                    'sip_timestamp': sip_ts_raw,
                                    'trf_timestamp': trf_ts_raw,
                                    'trf_id': trf_id
                                }
                                qct_phantom_record = phantom_tracker.log_phantom_print(qct_phantom_trade_data, qct_distance, session)
                                asyncio.create_task(phantom_tracker.queue_for_alert(qct_phantom_record))

                        # ====================================================================
                        # OPTION-RELATED QCT-AS-PHANTOM DETECTION
                        # Condition 35 = Option-Related. Combos with 52/53 (+optional 41)
                        # are institutional option-linked structures that bypass normal
                        # phantom detection (52/53 are in IGNORE_CONDITIONS). Same gate
                        # logic as QCT-as-phantom above.
                        # ====================================================================
                        OPTION_RELATED_QCT_COMBOS = (
                            frozenset([52, 35]),        # Option-Related Contingent Trade
                            frozenset([53, 35]),        # Option-Related QCT
                            frozenset([52, 35, 41]),    # Option-Related QCT (w/ TTE)
                            frozenset([53, 35, 41]),    # Option-Related QCT (w/ TTE)
                        )
                        is_option_related_qct = frozenset(conds) in OPTION_RELATED_QCT_COMBOS
                        if (is_option_related_qct and exch == 4 and size > 0 and
                                outside_prev and
                                initial_trades_count >= INITIAL_TRADES_THRESHOLD and
                                compare_high is not None and compare_low is not None and
                                (price > compare_high + PHANTOM_GAP_FROM_CURRENT or
                                 price < compare_low - PHANTOM_GAP_FROM_CURRENT)):
                            orqct_distance = min(
                                abs(price - compare_high),
                                abs(price - compare_low)
                            )
                            now_str_orqct = datetime.now(ET).strftime("%H:%M:%S ET")
                            conds_label = ','.join(str(c) for c in sorted(conds))
                            print(
                                f"🟡 OPTION-RELATED-QCT-AS-PHANTOM {ts_str()} ${price} "
                                f"size={size} conds={conds} exch={exch} seq={sequence} "
                                f"distance=${orqct_distance:.2f} from current range "
                                f"prev=[{prev_low},{prev_high}] current=[{compare_low},{compare_high}]",
                                flush=True
                            )
                            orqct_phantom_msg = (
                                f"🟡 **{SYMBOL} Option-Related Qualified Contingent Trade as Phantom Print Detected**{' 🌙 Overnight' if in_overnight else ''} ({now_str_orqct})\n"
                                f"Price: **${price}**  |  Size: {size:,}  |  Exch: {exch}\n"
                                f"Conditions: [{conds_label}] — Option-Related QCT\n"
                                f"Distance from current range: **${orqct_distance:.2f}**\n"
                                f"Prev range: [{prev_low}, {prev_high}]  |  "
                                f"Current range: [{compare_low}, {compare_high}]\n"
                                f"Sequence: {sequence}  |  TRF ID: {trf_id}"
                            )
                            asyncio.create_task(send_discord(orqct_phantom_msg))
                            asyncio.create_task(send_discord_phantom(orqct_phantom_msg))  # duplicate to phantom channel
                            ps_orqct_msg = (
                                f"A new $SPY Option-Related QCT PhantomSpot has recorded... @PSA\n"
                                f"Price: ${price} | Size: {size:,}"
                            )
                            if public_ok(session):
                                asyncio.create_task(send_discord_phantomspot(ps_orqct_msg))  # public PhantomSpot Discord

                            # Log to phantom tracker so it appears in EOD summary and CSV.
                            # Skip during the 4:00–4:05 AM overnight carryover flush window.
                            if not (OVERNIGHT_CARRYOVER_FILTER and time(4, 0) <= tm < time(4, 5)):
                                orqct_phantom_trade_data = {
                                    'price': price,
                                    'size': size,
                                    'exchange': exch,
                                    'conditions': conds,
                                    'sequence': sequence,
                                    'sip_timestamp': sip_ts_raw,
                                    'trf_timestamp': trf_ts_raw,
                                    'trf_id': trf_id
                                }
                                orqct_phantom_record = phantom_tracker.log_phantom_print(orqct_phantom_trade_data, orqct_distance, session)
                                asyncio.create_task(phantom_tracker.queue_for_alert(orqct_phantom_record))

                        # Phantom alert handling (is_phantom was already calculated earlier before range updates)
                        if is_phantom:
                            # ALWAYS PRINT TO CONSOLE
                            distance = min(
                                abs(price - compare_high) if compare_high else float('inf'),
                                abs(price - compare_low) if compare_low else float('inf')
                            )

                            # Detect overnight carryover flush window (4:00–4:05 AM ET).
                            # At 4:00 AM the SIP flushes prior overnight session prints at
                            # overnight prices — they trigger phantom criteria but aren't
                            # actionable intraday prints. Alert with a different label and
                            # skip logging to the phantom tracker so the EOD summary stays clean.
                            is_overnight_carryover = OVERNIGHT_CARRYOVER_FILTER and time(4, 0) <= tm < time(4, 5)

                            if is_overnight_carryover:
                                print(
                                    f"🌙 OVERNIGHT CARRYOVER PRINT {ts_str()} ${price} "
                                    f"size={size} conds={conds} exch={exch} seq={sequence} "
                                    f"distance=${distance:.2f} — skipping phantom log",
                                    flush=True
                                )
                                overnight_msg = (
                                    f"🌙 **{SYMBOL} Overnight Carryover Print** ({tm.strftime('%H:%M:%S ET')})\n"
                                    f"Price: **${price}**  |  Size: {size:,}  |  Exch: {exch}\n"
                                    f"Conditions: {conds}\n"
                                    f"Distance from range: **${distance:.2f}**  |  Sequence: {sequence}\n"
                                    f"_Prior session print flushed at 4 AM open — not logged to phantom tracker_"
                                )
                                asyncio.create_task(phantom_tracker.queue_for_alert(
                                    {'price': price, 'size': size, 'exchange': exch,
                                     'conditions': conds, 'sequence': sequence,
                                     'sip_timestamp': sip_ts_raw, 'trf_timestamp': trf_ts_raw,
                                     'trf_id': trf_id, 'distance': distance, 'session': 'overnight',
                                     'time_est': datetime.fromtimestamp(sip_ts_raw/1000, tz=ET).strftime('%H:%M:%S.%f')[:-3],
                                     'timestamp_ms': sip_ts_raw, 'timestamp': datetime.fromtimestamp(sip_ts_raw/1000, tz=ET).isoformat()}
                                ))
                                asyncio.create_task(send_discord(overnight_msg))
                                # NOTE: Overnight carryover alerts are NOT duplicated to the phantom channel
                            else:
                                print(
                                    f"🚨🚨 PHANTOM PRINT [{session}] {ts_str()} ${price} "
                                    f"size={size} conds={conds} exch={exch} seq={sequence} "
                                    f"distance=${distance:.2f} from current range "
                                    f"prev=[{prev_low},{prev_high}] current=[{compare_low},{compare_high}]",
                                    flush=True
                                )

                                # LOG TO PHANTOM TRACKER
                                phantom_trade_data = {
                                    'price': price,
                                    'size': size,
                                    'exchange': exch,
                                    'conditions': conds,
                                    'sequence': sequence,
                                    'sip_timestamp': sip_ts_raw,
                                    'trf_timestamp': trf_ts_raw,
                                    'trf_id': trf_id
                                }
                                phantom_record = phantom_tracker.log_phantom_print(phantom_trade_data, distance, session)

                                # BATCHED DISCORD ALERT — groups bursts into one message
                                # (replaces per-print fire that caused thousands of pings at 8AM)
                                asyncio.create_task(phantom_tracker.queue_for_alert(phantom_record))
                            
                            # INSERT INTO POSTGRES (with connection check)
                            try:
                                db = await ensure_db_connection(db)
                                await db.execute("""
                                INSERT INTO phantoms (
                                    ts, sip_ts, trf_ts, price, size,
                                    conditions, exchange, sequence, trf_id
                                )
                                VALUES (
                                    NOW(),
                                    to_timestamp($1 / 1000.0),
                                    to_timestamp($2 / 1000.0),
                                    $3, $4, $5, $6, $7, $8
                                );
                                """, sip_ts_raw, trf_ts_raw or sip_ts_raw, price, size,
                                json.dumps(conds), exch, sequence, trf_id)
                            except Exception as db_error:
                                print(f"⚠️ Failed to insert phantom to database: {db_error}", flush=True)
                                # Continue execution even if database insert fails
                            
                            # WINDOW LOGIC
                            if now - last_phantom_alert > PHANTOM_COOLDOWN:
                                last_phantom_alert = now
                                print("🔥🔥 NEW PHANTOM WINDOW OPEN 🔥🔥", flush=True)
                            else:
                                print("⏳ (within cooldown window)", flush=True)
                        
                        # Dark pool large print detection
                        is_darkpool = (exch == 4)  # Exchange 4 is dark pool
                        if is_darkpool and size >= DARK_POOL_SIZE_THRESHOLD and not bad_conditions:
                            # Log to tracker for end-of-day summary (ALWAYS logged individually!)
                            # Returns complete trade_record with calculated notional
                            dp_trade_data = {
                                'price': price,
                                'size': size,
                                'conditions': conds,
                                'sequence': sequence,
                                'sip_timestamp': sip_ts_raw,
                                'trf_timestamp': trf_ts_raw
                            }
                            complete_record = dark_pool_tracker.log_dark_pool_print(dp_trade_data)
                            
                            # Print to console
                            print(
                                f"🟣 LARGE DARK POOL PRINT {ts_str()} ${price} "
                                f"size={size:,} notional=${price * size:,.2f} conds={conds} seq={sequence}",
                                flush=True
                            )
                            
                            # Queue for smart batched Discord alert
                            # Use complete_record which has notional calculated
                            asyncio.create_task(dark_pool_tracker.queue_for_alert(complete_record))
                        
        except websockets.exceptions.ConnectionClosed as e:
            print(f"⚠️ Websocket closed: {e}", flush=True)
            await _weekend_sleep()  # no-op on weekdays
            print("🔁 Reconnecting in 5 seconds...", flush=True)
            await asyncio.sleep(5)
        except Exception as e:
            # Don't generate summaries on every error - this was causing spam
            # Only database connection errors should be handled gracefully
            error_msg = str(e)
            
            # If it's a database error, just log it and continue
            if "connection is closed" in error_msg.lower() or "asyncpg" in error_msg.lower():
                print(f"⚠️ Database connection error (will auto-reconnect): {e}", flush=True)
                # Try to reconnect database
                try:
                    db = await ensure_db_connection(db)
                except:
                    print("⚠️ Database reconnection failed, will retry on next operation", flush=True)
            else:
                # For other errors, print full traceback
                print(f"⚠️ Unexpected error: {e}", flush=True)
                import traceback
                traceback.print_exc()
            
            await _weekend_sleep()  # no-op on weekdays
            print("🔁 Reconnecting websocket in 5 seconds...", flush=True)
            await asyncio.sleep(5)

if __name__ == "__main__":
    import signal

    # We need qct_tracker accessible to both run() and the scheduler.
    # The cleanest approach: run() returns qct_tracker via a shared container,
    # but since run() is an infinite loop, we use a shared mutable dict instead.
    _shared = {}

    async def main():
        # run() now yields qct_tracker via _shared before entering its loop
        # We launch both coroutines; scheduler waits for qct_tracker to be ready
        await asyncio.gather(
            run(_shared),
            _run_scheduler_when_ready(_shared),
            _run_range_scheduler_when_ready(_shared),
        )

    async def _run_range_scheduler_when_ready(shared):
        # Wait until run() has initialized the range manager
        while "range_mgr" not in shared:
            await asyncio.sleep(0.5)
        await run_range_scheduler(shared["range_mgr"], shared)

    async def _run_scheduler_when_ready(shared):
        # Wait until run() has initialized qct_tracker
        while "qct_tracker" not in shared:
            await asyncio.sleep(0.5)
        await run_qct_scheduler(shared["qct_tracker"], shared=shared)
    
    # Global references for signal handler
    global_zero_logger = None
    global_dark_pool_tracker = None
    global_phantom_tracker = None
    
    def signal_handler(signum, frame):
        """Handle shutdown signals and generate final summaries"""
        print("\n\n🛑 Shutdown signal received. Generating final summaries...", flush=True)
        
        async def _shutdown_async():
            # Zero-size summary + CSV upload to Discord
            if global_zero_logger and global_zero_logger.zero_trades:
                await global_zero_logger.save_summary()  # handles CSV upload to Discord
            
            # Dark pool summary
            if global_dark_pool_tracker and global_dark_pool_tracker.dark_pool_prints:
                await global_dark_pool_tracker.save_summary()
            
            # Phantom print summary
            if global_phantom_tracker and global_phantom_tracker.phantom_prints:
                await global_phantom_tracker.save_summary()

        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                asyncio.ensure_future(_shutdown_async())
            else:
                loop.run_until_complete(_shutdown_async())
        except Exception as e:
            print(f"⚠️ Error during shutdown summaries: {e}", flush=True)
        
        exit(0)
    
    # Register signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        asyncio.run(main())
    except Exception as e:
        import traceback
        print("❌ Fatal crash:", e, flush=True)
        traceback.print_exc()
        raise
