# =========================================================
# SMART MONEY V1.2
# INDEPENDENT OKX LONG SCANNER
# =========================================================

import os
import sys
import time
import json
import fcntl
import logging
import threading
import requests
import numpy as np
import pandas as pd

from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================================================
# CONFIGURATION
# =========================================================

VERSION = "SMART MONEY V1.2"

OKX_BASE = "https://www.okx.com"

QUOTE = "USDT"

TOP_N = 180

MIN_VOLUME_24H = 3_000_000

MAX_WORKERS = 5

REQUEST_TIMEOUT = 15

CANDLE_LIMIT = 220

TELEGRAM_RETRIES = 4

MIN_REQUEST_INTERVAL = 0.08

# همگام‌سازی بسته‌شدن کندل 1H
CANDLE_CLOSE_GRACE_SEC = 10
CANDLE_WAIT_TIMEOUT_SEC = 90
CANDLE_WAIT_POLL_SEC = 2.0

# پنجره معتبر برای مقایسه ساعتی Open Interest (ثانیه)
MIN_OI_HOURLY_SEC = 2700       # 45 دقیقه
MAX_OI_HOURLY_SEC = 5400       # 90 دقیقه
MIN_OI_ANY_SEC = 300           # 5 دقیقه
MAX_OI_ANY_SEC = 86400         # 24 ساعت

# =========================================================
# SIGNAL SETTINGS
# =========================================================

MIN_SCORE = 55

MIN_RVOL = 1.15

MAX_RSI = 78

MIN_CLOSE_POSITION = 0.60

BREAKOUT_MIN_RVOL = 1.35

# تنظیمات موتور شروع مومنتوم صعودی (EARLY_MOMENTUM)
EARLY_MOM_MIN_RVOL = float(os.getenv("EARLY_MOM_MIN_RVOL", "1.15"))
EARLY_MOM_MAX_RVOL = float(os.getenv("EARLY_MOM_MAX_RVOL", "3.50"))
EARLY_MOM_MIN_CLOSE_POS = float(os.getenv("EARLY_MOM_MIN_CLOSE_POS", "0.65"))
EARLY_MOM_RSI_MIN = float(os.getenv("EARLY_MOM_RSI_MIN", "50.0"))
EARLY_MOM_RSI_MAX = float(os.getenv("EARLY_MOM_RSI_MAX", "72.0"))
EARLY_MOM_MAX_GAIN_5B_PCT = float(os.getenv("EARLY_MOM_MAX_GAIN_5B_PCT", "12.0"))
EARLY_MOM_REQUIRE_4H_BULL = os.getenv("EARLY_MOM_REQUIRE_4H_BULL", "1").strip() == "1"

# =========================================================
# RISK SETTINGS
# =========================================================

ATR_PERIOD = 14

SL_ATR = 1.5

TP1_R = 1.5

TP2_R = 3.0

MAX_RISK_PCT = 8.0

# =========================================================
# FILE SETTINGS (DEDICATED TO SMART MONEY V1.2)
# =========================================================

LOG_FILE = "smart_money_v1_2_signals.csv"

STATE_FILE = "smart_money_v1_2_state.json"

STATE_LOCK_FILE = "smart_money_v1_2_state.lock"

DIAG_FILE = "smart_money_v1_2_diagnostics.csv"

OUTCOME_FILE = "smart_money_v1_2_outcomes.csv"

# =========================================================
# TELEGRAM
# =========================================================

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()

TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

# =========================================================
# LOGGING
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("SMART_MONEY_V1_2")

# =========================================================
# HTTP SESSION & RATE LIMITER
# =========================================================

SESSION = requests.Session()
SESSION.headers.update({
    "User-Agent": "SMART-MONEY-V1.2",
    "Accept": "application/json"
})

_RATE_LOCK = threading.Lock()
_LAST_REQ_TS = 0.0
_INSTRUMENT_SPECS = {}
_SPECS_LOCK = threading.Lock()
_SPOT_MARKETS_CACHE = None
_SPOT_CACHE_LOCK = threading.Lock()


def throttle_request():
    global _LAST_REQ_TS
    with _RATE_LOCK:
        now = time.monotonic()
        elapsed = now - _LAST_REQ_TS
        if elapsed < MIN_REQUEST_INTERVAL:
            time.sleep(MIN_REQUEST_INTERVAL - elapsed)
        _LAST_REQ_TS = time.monotonic()


# =========================================================
# TIMEFRAME SETTINGS
# =========================================================

TF_MS = {
    "1H": 60 * 60 * 1000,
    "4H": 4 * 60 * 60 * 1000,
    "1D": 24 * 60 * 60 * 1000,
}

# =========================================================
# BASIC HELPERS
# =========================================================

def safe_float(value, default=0.0):
    try:
        result = float(value)
        if not np.isfinite(result):
            return default
        return result
    except Exception:
        return default


def utc_now_ms():
    return int(time.time() * 1000)


def utc_now_sec():
    return int(time.time())


def make_key(symbol, candle_ts):
    return f"{symbol}:{int(candle_ts)}"


def format_window_minutes(seconds):
    if seconds is None or seconds <= 0:
        return "N/A"
    mins = int(round(seconds / 60.0))
    return f"{max(1, mins)} min"


# =========================================================
# HTTP REQUEST
# =========================================================

def get_json(path, params=None, retries=4):
    url = OKX_BASE + path

    for attempt in range(retries):
        try:
            throttle_request()
            response = SESSION.get(
                url,
                params=params,
                timeout=REQUEST_TIMEOUT
            )

            if response.status_code == 429:
                retry_after = safe_float(response.headers.get("Retry-After"), 0.0)
                backoff = min(max(2.0 * (2 ** attempt), retry_after), 30.0)
                logger.warning(
                    "HTTP 429 RATE LIMIT | path=%s | sleep=%.1fs | attempt=%d/%d",
                    path, backoff, attempt + 1, retries
                )
                time.sleep(backoff)
                continue

            if 500 <= response.status_code < 600:
                backoff = min(1.5 * (2 ** attempt), 20.0)
                logger.warning(
                    "HTTP %s SERVER ERROR | path=%s | sleep=%.1fs | attempt=%d/%d",
                    response.status_code, path, backoff, attempt + 1, retries
                )
                time.sleep(backoff)
                continue

            response.raise_for_status()
            payload = response.json()

            if payload.get("code") != "0":
                logger.warning(
                    "OKX API ERROR | path=%s | code=%s | msg=%s",
                    path, payload.get("code"), payload.get("msg")
                )
                return None

            return payload.get("data", [])

        except Exception as exc:
            backoff = min(1.5 * (attempt + 1), 15.0)
            logger.warning(
                "REQUEST ERROR | path=%s | attempt=%d/%d | err=%s",
                path, attempt + 1, retries, exc
            )
            time.sleep(backoff)

    return None


# =========================================================
# OKX INSTRUMENTS & TICKERS
# =========================================================

EXCLUDED_NON_CRYPTO_BASES = {
    "WTI", "BRENT", "OIL", "CRUDE", "USOIL", "UKOIL", "XTI", "XBR",
    "NATGAS", "NG", "GAS", "LNG",
    "AAPL", "TSLA", "NVDA", "MSFT", "AMZN", "META", "GOOGL", "GOOG", "NFLX", "COIN",
    "MSTR", "AMD", "INTC", "ORCL", "IBM", "CRM", "AVGO", "QCOM", "MU", "ADBE",
    "CSCO", "PYPL", "SHOP", "UBER", "ABNB", "DIS", "NKE", "BA", "JPM", "BAC",
    "WFC", "C", "GS", "MS", "V", "MA", "XOM", "CVX", "PFE", "MRNA", "JNJ",
    "LLY", "UNH", "COST", "WMT", "KO", "PEP", "MCD", "SBUX", "T", "VZ",
    "F", "GM", "CAT", "GE", "PLTR", "SNOW", "PANW", "CRWD", "ARM", "SMCI",
    "DELL", "SPX", "SP500", "NDX", "NASDAQ", "DJI", "DJIA", "US30", "US500",
    "US100", "DAX", "FTSE", "NIKKEI", "HSI", "ANTHROPIC", "SNDK", "AAOI"
}


def is_allowed_crypto_swap(inst_id):
    if not isinstance(inst_id, str):
        return False

    parts = inst_id.upper().split("-")
    if len(parts) != 3:
        return False

    base, quote, contract_type = parts
    if quote != QUOTE or contract_type != "SWAP":
        return False

    if base in EXCLUDED_NON_CRYPTO_BASES:
        return False

    return True


def get_instrument_spec(symbol):
    with _SPECS_LOCK:
        cached = _INSTRUMENT_SPECS.get(symbol)
        if cached:
            return cached
    return {
        "ctVal": 1.0,
        "ctValCcy": QUOTE,
        "lotSz": 1.0
    }


def get_okx_symbols():
    rows = get_json("/api/v5/public/instruments", {"instType": "SWAP"})
    if not rows:
        return []

    symbols = []
    excluded_count = 0
    specs = {}

    for item in rows:
        inst = item.get("instId", "")
        if not is_allowed_crypto_swap(inst):
            excluded_count += 1
            continue

        if item.get("settleCcy") != QUOTE:
            continue

        if item.get("ctType") != "linear":
            continue

        if item.get("state") != "live":
            continue

        ct_val = safe_float(item.get("ctVal"), 1.0)
        if ct_val <= 0:
            ct_val = 1.0

        lot_sz = safe_float(item.get("lotSz"), 1.0)
        if lot_sz <= 0:
            lot_sz = 1.0

        specs[inst] = {
            "ctVal": ct_val,
            "ctValCcy": str(item.get("ctValCcy") or QUOTE),
            "lotSz": lot_sz
        }
        symbols.append(inst)

    with _SPECS_LOCK:
        _INSTRUMENT_SPECS.clear()
        _INSTRUMENT_SPECS.update(specs)

    logger.info("OKX SYMBOLS | count=%d | excluded=%d", len(symbols), excluded_count)
    return symbols


def get_okx_tickers():
    rows = get_json("/api/v5/market/tickers", {"instType": "SWAP"})
    if not rows:
        return {}

    tickers = {}

    for item in rows:
        symbol = item.get("instId", "")
        if not is_allowed_crypto_swap(symbol):
            continue

        price = safe_float(item.get("last"))
        if price <= 0:
            continue

        vol_ccy_24h = safe_float(item.get("volCcy24h"))
        vol_24h_contracts = safe_float(item.get("vol24h"))
        spec = get_instrument_spec(symbol)

        if vol_ccy_24h > 0:
            turnover = vol_ccy_24h * price
        else:
            turnover = vol_24h_contracts * spec["ctVal"] * price

        open_price = safe_float(item.get("open24h"))
        change = ((price / open_price) - 1.0) * 100.0 if open_price > 0 else 0.0

        tickers[symbol] = {
            "price": price,
            "volume_24h": turnover,
            "change_24h": change
        }

    return tickers


def select_symbols(symbols, tickers):
    allowed_set = set(symbols)
    selected = []

    for symbol in allowed_set:
        ticker = tickers.get(symbol)
        if not ticker:
            continue
        if ticker["volume_24h"] < MIN_VOLUME_24H:
            continue
        selected.append(symbol)

    selected.sort(key=lambda s: tickers[s]["volume_24h"], reverse=True)
    return selected[:TOP_N]


# =========================================================
# CANDLE SYNC & CLOSED CANDLES
# =========================================================

def latest_closed_candle_open_ms(timeframe, now_ms=None):
    now_val = utc_now_ms() if now_ms is None else int(now_ms)
    duration = TF_MS[timeframe]
    current_bucket_open = (now_val // duration) * duration
    return current_bucket_open - duration


def wait_for_candle_close(
    timeframe="1H",
    grace_sec=CANDLE_CLOSE_GRACE_SEC,
    max_wait_sec=CANDLE_WAIT_TIMEOUT_SEC,
    poll_sec=CANDLE_WAIT_POLL_SEC
):
    duration = TF_MS[timeframe]
    deadline = time.monotonic() + max_wait_sec

    while True:
        now_ms = utc_now_ms()
        current_open = (now_ms // duration) * duration
        elapsed_in_candle_sec = (now_ms - current_open) / 1000.0
        remaining_to_close_sec = (duration - (now_ms - current_open)) / 1000.0

        if elapsed_in_candle_sec < grace_sec:
            sleep_for = min(
                grace_sec - elapsed_in_candle_sec + 0.5,
                max(0.0, deadline - time.monotonic())
            )
            if sleep_for > 0:
                logger.info(
                    "WAIT_FOR_CANDLE_CLOSE | tf=%s | grace_wait=%.1fs",
                    timeframe, sleep_for
                )
                time.sleep(min(sleep_for, max(0.2, poll_sec)))
                continue
            break

        if 0 < remaining_to_close_sec <= grace_sec:
            if time.monotonic() >= deadline:
                break
            sleep_for = min(remaining_to_close_sec + 0.5, deadline - time.monotonic())
            logger.info(
                "WAIT_FOR_CANDLE_CLOSE | tf=%s | closing_in=%.1fs",
                timeframe, remaining_to_close_sec
            )
            time.sleep(min(max(0.2, sleep_for), max(0.2, poll_sec)))
            continue

        break

    closed_open = latest_closed_candle_open_ms(timeframe)
    return {
        "timeframe": timeframe,
        "closed_candle_open_ms": closed_open,
        "closed_candle_close_ms": closed_open + duration
    }


def align_htf_to_1h(df_1h, df_htf, tf_name):
    if df_1h is None or df_htf is None or df_1h.empty or df_htf.empty:
        return None

    target_1h_close_ms = int(df_1h["timestamp"].iloc[-1]) + TF_MS["1H"]
    htf_duration = TF_MS[tf_name]

    aligned = df_htf[
        (df_htf["timestamp"] + htf_duration) <= target_1h_close_ms
    ].sort_values("timestamp").reset_index(drop=True)

    if aligned.empty:
        return None

    return aligned


def fetch_candles(symbol, timeframe, limit=CANDLE_LIMIT, max_close_ms=None):
    rows = get_json(
        "/api/v5/market/candles",
        {
            "instId": symbol,
            "bar": timeframe,
            "limit": str(limit)
        }
    )
    if not rows:
        return None

    candles = []
    now = utc_now_ms()
    duration = TF_MS[timeframe]
    spec = get_instrument_spec(symbol)

    for row in rows:
        if len(row) < 9:
            continue

        timestamp = int(row[0])
        confirm = str(row[8])
        close_ms = timestamp + duration

        if confirm != "1":
            continue

        if close_ms > now:
            continue

        if max_close_ms is not None and close_ms > int(max_close_ms):
            continue

        high_val = safe_float(row[2])
        low_val = safe_float(row[3])
        close_val = safe_float(row[4])
        vol_contracts = safe_float(row[5])
        vol_ccy = safe_float(row[7])

        vol_usdt = vol_ccy if vol_ccy > 0 else (vol_contracts * spec["ctVal"] * close_val)

        candles.append({
            "timestamp": timestamp,
            "close_ms": close_ms,
            "open": safe_float(row[1]),
            "high": high_val,
            "low": low_val,
            "close": close_val,
            "volume": vol_contracts,
            "volume_usdt": vol_usdt
        })

    min_required = 10 if timeframe == "1D" else 60
    if len(candles) < min_required:
        return None

    df = pd.DataFrame(candles)
    df = df.sort_values("timestamp").drop_duplicates("timestamp").reset_index(drop=True)
    return df


# =========================================================
# INDICATORS
# =========================================================

def ema(series, period):
    return series.ewm(span=period, adjust=False).mean()


def rsi(series, period=14):
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(alpha=1 / period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, adjust=False).mean()

    rs = avg_gain / avg_loss.replace(0, np.nan)
    return (100 - 100 / (1 + rs)).fillna(50)


def atr(df, period=ATR_PERIOD):
    prev_close = df["close"].shift(1)
    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - prev_close).abs(),
        (df["low"] - prev_close).abs()
    ], axis=1).max(axis=1)

    return tr.ewm(alpha=1 / period, adjust=False).mean()


def add_indicators(df):
    d = df.copy()

    d["ema20"] = ema(d["close"], 20)
    d["ema50"] = ema(d["close"], 50)
    d["ema200"] = ema(d["close"], 200)

    d["rsi"] = rsi(d["close"])
    d["atr"] = atr(d)

    d["vol_ma"] = d["volume"].rolling(20).mean()
    d["rvol"] = d["volume"] / d["vol_ma"].replace(0, np.nan)

    d["previous_high20"] = d["high"].shift(1).rolling(20).max()
    d["previous_low20"] = d["low"].shift(1).rolling(20).min()

    candle_range = (d["high"] - d["low"]).replace(0, np.nan)
    d["close_position"] = (d["close"] - d["low"]) / candle_range

    d["body_atr"] = (d["close"] - d["open"]).abs() / d["atr"].replace(0, np.nan)
    d["atr_pct"] = d["atr"] / d["close"].replace(0, np.nan) * 100.0
    d["atr_pct_avg"] = d["atr_pct"].rolling(20).mean()
    d["compression"] = d["atr_pct"] < (d["atr_pct_avg"] * 0.90)

    return d.replace([np.inf, -np.inf], np.nan)


# =========================================================
# MARKET STRUCTURE (HH / HL / LH / LL, NO LOOKAHEAD)
# =========================================================

def detect_structure(df, pivot=3):
    d = df.copy()
    n = len(d)
    d["swing_high"] = False
    d["swing_low"] = False
    d["structure_label"] = "RANGE"
    d["last_confirmed_sh"] = np.nan
    d["last_confirmed_sh_ts"] = np.nan
    d["last_confirmed_sl"] = np.nan
    d["last_confirmed_sl_ts"] = np.nan

    if n < (pivot * 2 + 1):
        return d

    confirmed_highs = []
    confirmed_lows = []

    for i in range(pivot, n - pivot):
        high = safe_float(d["high"].iloc[i], np.nan)
        low = safe_float(d["low"].iloc[i], np.nan)
        ts = int(d["timestamp"].iloc[i])

        left_high = d["high"].iloc[i - pivot:i]
        right_high = d["high"].iloc[i + 1:i + pivot + 1]

        left_low = d["low"].iloc[i - pivot:i]
        right_low = d["low"].iloc[i + 1:i + pivot + 1]

        if np.isfinite(high) and high > left_high.max() and high >= right_high.max():
            d.loc[d.index[i], "swing_high"] = True
            confirmed_highs.append((i, ts, high))

        if np.isfinite(low) and low < left_low.min() and low <= right_low.min():
            d.loc[d.index[i], "swing_low"] = True
            confirmed_lows.append((i, ts, low))

    active_sh_val = np.nan
    active_sh_ts = np.nan
    prev_sh_val = np.nan

    active_sl_val = np.nan
    active_sl_ts = np.nan
    prev_sl_val = np.nan

    sh_ptr = 0
    sl_ptr = 0

    for t in range(n):
        while sh_ptr < len(confirmed_highs) and (confirmed_highs[sh_ptr][0] + pivot) <= t:
            _, sh_ts, sh_val = confirmed_highs[sh_ptr]
            prev_sh_val = active_sh_val
            active_sh_val = sh_val
            active_sh_ts = sh_ts
            sh_ptr += 1

        while sl_ptr < len(confirmed_lows) and (confirmed_lows[sl_ptr][0] + pivot) <= t:
            _, sl_ts, sl_val = confirmed_lows[sl_ptr]
            prev_sl_val = active_sl_val
            active_sl_val = sl_val
            active_sl_ts = sl_ts
            sl_ptr += 1

        d.loc[d.index[t], "last_confirmed_sh"] = active_sh_val
        d.loc[d.index[t], "last_confirmed_sh_ts"] = active_sh_ts
        d.loc[d.index[t], "last_confirmed_sl"] = active_sl_val
        d.loc[d.index[t], "last_confirmed_sl_ts"] = active_sl_ts

        has_hh = np.isfinite(active_sh_val) and np.isfinite(prev_sh_val) and (active_sh_val > prev_sh_val)
        has_lh = np.isfinite(active_sh_val) and np.isfinite(prev_sh_val) and (active_sh_val < prev_sh_val)
        has_hl = np.isfinite(active_sl_val) and np.isfinite(prev_sl_val) and (active_sl_val > prev_sl_val)
        has_ll = np.isfinite(active_sl_val) and np.isfinite(prev_sl_val) and (active_sl_val < prev_sl_val)

        if has_hh and has_hl:
            label = "HH+HL (BULLISH)"
        elif has_lh and has_ll:
            label = "LH+LL (BEARISH)"
        elif has_hl:
            label = "HL"
        elif has_hh:
            label = "HH"
        elif has_ll:
            label = "LL"
        elif has_lh:
            label = "LH"
        else:
            label = "RANGE"

        d.loc[d.index[t], "structure_label"] = label

    return d


def get_smc_snapshot(df, idx=-1):
    if df is None or df.empty:
        return {
            "structure_label": "RANGE",
            "last_sh": None,
            "last_sh_ts": None,
            "last_sl": None,
            "last_sl_ts": None,
        }

    row = df.iloc[idx]
    sh = safe_float(row.get("last_confirmed_sh"), np.nan)
    sl = safe_float(row.get("last_confirmed_sl"), np.nan)
    sh_ts = safe_float(row.get("last_confirmed_sh_ts"), np.nan)
    sl_ts = safe_float(row.get("last_confirmed_sl_ts"), np.nan)

    return {
        "structure_label": str(row.get("structure_label") or "RANGE"),
        "last_sh": float(sh) if np.isfinite(sh) else None,
        "last_sh_ts": int(sh_ts) if np.isfinite(sh_ts) else None,
        "last_sl": float(sl) if np.isfinite(sl) else None,
        "last_sl_ts": int(sl_ts) if np.isfinite(sl_ts) else None,
    }


def detect_sweep(df):
    if len(df) < 25:
        return {"active": False, "level": None, "ts": None}

    current = df.iloc[-1]
    snap = get_smc_snapshot(df, idx=-1)
    ref_low = snap["last_sl"]
    ref_ts = snap["last_sl_ts"]

    if ref_low is None or ref_low <= 0:
        ref_low = safe_float(df["low"].iloc[-21:-1].min(), np.nan)
        ref_ts = int(df["timestamp"].iloc[-21:-1][df["low"].iloc[-21:-1].idxmin()]) if np.isfinite(ref_low) else None

    if ref_low is None or not np.isfinite(ref_low) or ref_low <= 0:
        return {"active": False, "level": None, "ts": None}

    matched = bool(
        safe_float(current["low"]) < ref_low
        and safe_float(current["close"]) > ref_low
        and safe_float(current["close"]) > safe_float(current["open"])
    )
    return {
        "active": matched,
        "level": float(ref_low) if matched else None,
        "ts": int(current["timestamp"]) if matched else None,
        "ref_ts": ref_ts
    }


def detect_bos(df):
    if len(df) < 30:
        return {"active": False, "level": None, "ts": None}

    current = df.iloc[-1]
    previous = df.iloc[-2]
    snap = get_smc_snapshot(df, idx=-1)
    ref_high = snap["last_sh"]

    if ref_high is None or ref_high <= 0:
        ref_high = safe_float(df["high"].iloc[-21:-1].max(), np.nan)

    if ref_high is None or not np.isfinite(ref_high) or ref_high <= 0:
        return {"active": False, "level": None, "ts": None}

    matched = bool(
        safe_float(previous["close"]) <= ref_high
        and safe_float(current["close"]) > ref_high
        and safe_float(current["close"]) > safe_float(current["open"])
    )
    return {
        "active": matched,
        "level": float(ref_high) if matched else None,
        "ts": int(current["timestamp"]) if matched else None
    }


def detect_local_choch(df):
    if len(df) < 15:
        return {"active": False, "level": None, "ts": None}

    current = df.iloc[-1]
    previous = df.iloc[-2]
    snap = get_smc_snapshot(df, idx=-1)
    struct_lbl = snap["structure_label"]

    ref_high = snap["last_sh"]
    if ref_high is None or ref_high <= 0:
        ref_high = safe_float(df["high"].iloc[-8:-1].max(), np.nan)

    if ref_high is None or not np.isfinite(ref_high) or ref_high <= 0:
        return {"active": False, "level": None, "ts": None}

    is_bearish_or_reversing = ("LH" in struct_lbl) or ("LL" in struct_lbl) or ("RANGE" in struct_lbl)
    matched = bool(
        is_bearish_or_reversing
        and safe_float(previous["close"]) <= ref_high
        and safe_float(current["close"]) > ref_high
        and safe_float(current["close"]) > safe_float(current["open"])
    )
    return {
        "active": matched,
        "level": float(ref_high) if matched else None,
        "ts": int(current["timestamp"]) if matched else None
    }


def detect_higher_low(df):
    if len(df) < 20:
        return False

    snap = get_smc_snapshot(df, idx=-1)
    if "HL" in snap["structure_label"]:
        return True

    recent = df["low"].iloc[-10:]
    first_low = safe_float(recent.iloc[:5].min())
    second_low = safe_float(recent.iloc[5:].min())
    return bool(first_low > 0 and second_low > first_low)


def detect_compression(df):
    if len(df) < 25:
        return False
    recent = df["compression"].iloc[-6:-1]
    return bool(recent.fillna(False).any())


# =========================================================
# MULTI-TIMEFRAME LEVELS (PDH, PWH, PMH, PYH)
# =========================================================

def extract_mtf_levels(df_1d):
    levels = {
        "PDH": None, "PDL": None,
        "PWH": None, "PWL": None,
        "PMH": None, "PML": None,
        "PYH": None, "PYL": None,
    }

    if df_1d is None or df_1d.empty:
        return levels

    d = df_1d.copy().sort_values("timestamp").reset_index(drop=True)
    d["dt"] = pd.to_datetime(d["timestamp"], unit="ms", utc=True)

    last_day = d.iloc[-1]
    levels["PDH"] = safe_float(last_day["high"], np.nan)
    levels["PDL"] = safe_float(last_day["low"], np.nan)

    ref_dt = last_day["dt"]

    cur_iso = ref_dt.isocalendar()
    cur_week_key = (int(cur_iso.year), int(cur_iso.week))
    d["week_key"] = d["dt"].apply(lambda x: (int(x.isocalendar().year), int(x.isocalendar().week)))
    prev_weeks = d[d["week_key"] != cur_week_key]
    if not prev_weeks.empty:
        last_w = prev_weeks["week_key"].iloc[-1]
        w_df = prev_weeks[prev_weeks["week_key"] == last_w]
        levels["PWH"] = safe_float(w_df["high"].max(), np.nan)
        levels["PWL"] = safe_float(w_df["low"].min(), np.nan)

    cur_month_key = (int(ref_dt.year), int(ref_dt.month))
    d["month_key"] = d["dt"].apply(lambda x: (int(x.year), int(x.month)))
    prev_months = d[d["month_key"] != cur_month_key]
    if not prev_months.empty:
        last_m = prev_months["month_key"].iloc[-1]
        m_df = prev_months[prev_months["month_key"] == last_m]
        levels["PMH"] = safe_float(m_df["high"].max(), np.nan)
        levels["PML"] = safe_float(m_df["low"].min(), np.nan)

    cur_year = int(ref_dt.year)
    prev_years = d[d["dt"].dt.year < cur_year]
    if not prev_years.empty:
        last_y = int(prev_years["dt"].dt.year.iloc[-1])
        y_df = prev_years[prev_years["dt"].dt.year == last_y]
        levels["PYH"] = safe_float(y_df["high"].max(), np.nan)
        levels["PYL"] = safe_float(y_df["low"].min(), np.nan)

    for k, v in list(levels.items()):
        if v is None or not np.isfinite(v) or v <= 0:
            levels[k] = None

    return levels


def evaluate_resistance_level(df_1h, level_val, level_name, min_rvol=BREAKOUT_MIN_RVOL):
    if level_val is None or not np.isfinite(level_val) or level_val <= 0:
        return {
            "name": level_name,
            "level": None,
            "dist_pct": None,
            "near_resistance": False,
            "valid_breakout": False,
            "repeat_breakout": False,
            "successful_retest": False,
            "collision_risk": False,
            "status": "NO_DATA"
        }

    lvl = float(level_val)
    curr = df_1h.iloc[-1]
    prev = df_1h.iloc[-2]
    prev2 = df_1h.iloc[-3] if len(df_1h) >= 3 else prev

    curr_close = safe_float(curr["close"])
    curr_low = safe_float(curr["low"])
    prev_close = safe_float(prev["close"])
    prev2_close = safe_float(prev2["close"])
    rvol = safe_float(curr["rvol"])

    dist_pct = ((lvl - curr_close) / curr_close) * 100.0 if curr_close > 0 else None

    near_resistance = bool(abs(curr_close - lvl) / lvl <= 0.006)

    crossed_now = (prev_close <= lvl) and (curr_close > lvl)
    crossed_prev = (prev2_close <= lvl) and (prev_close > lvl)

    valid_breakout = bool(crossed_now and rvol >= min_rvol)
    repeat_breakout = bool(crossed_prev and curr_close > lvl)

    prior_above = bool((df_1h["close"].iloc[-12:-1] > lvl).any())
    pulled_back_to_zone = bool(curr_low <= lvl * 1.008 and curr_close > lvl and curr_close > safe_float(curr["open"]))
    successful_retest = bool(prior_above and pulled_back_to_zone and not crossed_now)

    bullish_push = curr_close > safe_float(curr["open"])
    collision_risk = bool(bullish_push and (0.0 < ((lvl - curr_close) / lvl) <= 0.030))

    if valid_breakout:
        status = "VALID_BREAKOUT"
    elif successful_retest:
        status = "SUCCESSFUL_RETEST"
    elif repeat_breakout:
        status = "REPEAT_ABOVE"
    elif near_resistance:
        status = "NEAR_RESISTANCE"
    elif collision_risk:
        status = "COLLISION_AHEAD"
    elif curr_close > lvl:
        status = "ABOVE"
    else:
        status = "BELOW"

    return {
        "name": level_name,
        "level": lvl,
        "dist_pct": float(dist_pct) if dist_pct is not None else None,
        "near_resistance": near_resistance,
        "valid_breakout": valid_breakout,
        "repeat_breakout": repeat_breakout,
        "successful_retest": successful_retest,
        "collision_risk": collision_risk,
        "status": status
    }


def analyze_resistance_context(df_1h, df_1d):
    levels = extract_mtf_levels(df_1d)
    curr_close = safe_float(df_1h["close"].iloc[-1])
    snap = get_smc_snapshot(df_1h, idx=-1)

    res_details = {}
    for key in ["PDH", "PWH", "PMH", "PYH"]:
        res_details[key] = evaluate_resistance_level(df_1h, levels.get(key), key)

    valid_breakouts = [k for k, v in res_details.items() if v["valid_breakout"]]
    successful_retests = [k for k, v in res_details.items() if v["successful_retest"]]
    near_resistances = [k for k, v in res_details.items() if v["near_resistance"]]
    collision_resistances = [k for k, v in res_details.items() if v["collision_risk"]]
    repeat_above = [k for k, v in res_details.items() if v["repeat_breakout"]]

    support_candidates = []
    for label, val in [
        ("SwingLow", snap.get("last_sl")),
        ("PDL", levels.get("PDL")),
        ("PWL", levels.get("PWL")),
        ("PML", levels.get("PML")),
        ("PYL", levels.get("PYL")),
    ]:
        fval = safe_float(val, np.nan)
        if np.isfinite(fval) and 0 < fval < curr_close:
            dist_from_price_pct = ((curr_close - fval) / curr_close) * 100.0
            support_candidates.append((dist_from_price_pct, label, fval))

    support_candidates.sort(key=lambda x: x[0])
    nearest_support = (
        {"name": support_candidates[0][1], "level": support_candidates[0][2], "dist_pct": support_candidates[0][0]}
        if support_candidates else None
    )

    resistance_candidates = []
    for label, val in [
        ("SwingHigh", snap.get("last_sh")),
        ("PDH", levels.get("PDH")),
        ("PWH", levels.get("PWH")),
        ("PMH", levels.get("PMH")),
        ("PYH", levels.get("PYH")),
    ]:
        fval = safe_float(val, np.nan)
        if np.isfinite(fval) and fval > curr_close:
            dist_to_res_pct = ((fval - curr_close) / curr_close) * 100.0
            resistance_candidates.append((dist_to_res_pct, label, fval))

    resistance_candidates.sort(key=lambda x: x[0])
    nearest_resistance = (
        {"name": resistance_candidates[0][1], "level": resistance_candidates[0][2], "dist_pct": resistance_candidates[0][0]}
        if resistance_candidates else None
    )

    return {
        "levels": levels,
        "res_details": res_details,
        "pdh": levels.get("PDH"),
        "pwh": levels.get("PWH"),
        "pmh": levels.get("PMH"),
        "pyh": levels.get("PYH"),
        "pdh_dist_pct": res_details["PDH"]["dist_pct"],
        "pwh_dist_pct": res_details["PWH"]["dist_pct"],
        "pmh_dist_pct": res_details["PMH"]["dist_pct"],
        "pyh_dist_pct": res_details["PYH"]["dist_pct"],
        "valid_breakouts": valid_breakouts,
        "successful_retests": successful_retests,
        "near_resistances": near_resistances,
        "collision_resistances": collision_resistances,
        "repeat_above": repeat_above,
        "nearest_support": nearest_support,
        "nearest_resistance": nearest_resistance,
        "day_breakout": "PDH" in valid_breakouts,
    }


# =========================================================
# ENGINES (REVERSAL, CONTINUATION, BREAKOUT, EARLY_MOMENTUM)
# =========================================================

def reversal_engine(df):
    current = df.iloc[-1]
    sweep = detect_sweep(df)
    choch = detect_local_choch(df)
    bos = detect_bos(df)

    bullish_candle = safe_float(current["close"]) > safe_float(current["open"])
    volume_ok = safe_float(current["rvol"]) >= 1.0
    close_ok = safe_float(current["close_position"]) >= MIN_CLOSE_POSITION

    active = bool((sweep["active"] or choch["active"]) and bullish_candle and volume_ok and close_ok)
    return {
        "active": active,
        "sweep": sweep,
        "choch": choch,
        "bos": bos,
        "name": "REVERSAL"
    }


def continuation_engine(df):
    current = df.iloc[-1]
    previous = df.iloc[-2]

    trend = (
        safe_float(current["close"]) > safe_float(current["ema20"])
        and safe_float(current["ema20"]) > safe_float(current["ema50"])
    )
    higher_low = detect_higher_low(df)
    recovery = (
        safe_float(current["close"]) > safe_float(current["open"])
        and safe_float(current["close"]) >= safe_float(previous["high"]) * 0.998
    )
    volume_ok = safe_float(current["rvol"]) >= MIN_RVOL

    active = bool(trend and higher_low and recovery and volume_ok)
    return {
        "active": active,
        "higher_low": higher_low,
        "trend": trend,
        "recovery": recovery,
        "name": "CONTINUATION"
    }


def breakout_engine(df):
    current = df.iloc[-1]
    previous = df.iloc[-2]

    resistance = safe_float(current["previous_high20"])
    prev_res = safe_float(previous["previous_high20"], resistance)

    breakout = bool(
        resistance > 0
        and safe_float(current["close"]) > resistance
        and safe_float(previous["close"]) <= prev_res
    )
    volume_ok = safe_float(current["rvol"]) >= BREAKOUT_MIN_RVOL
    close_ok = safe_float(current["close_position"]) >= 0.65
    bullish = safe_float(current["close"]) > safe_float(current["open"])

    active = bool(breakout and volume_ok and close_ok and bullish)
    return {
        "active": active,
        "breakout": breakout,
        "resistance": resistance,
        "volume_ok": volume_ok,
        "name": "BREAKOUT"
    }


def early_momentum_engine(df, htf=None):
    """
    موتور تشخیص شروع مومنتوم صعودی روی آخرین کندل بسته‌شده 1H:
    - کندل سبز با close_position قوی
    - RVOL در بازه سالم و کنترل‌شده
    - RSI در محدوده سالم (جلوگیری از خرید در اوج کشیدگی)
    - جلوگیری از ورود پس از رشد تند ۵ کندل اخیر
    - ساختار HL یا شکست سقف قبلی / BOS
    - هم‌راستایی 4H (در صورت فعال بودن EARLY_MOM_REQUIRE_4H_BULL)
    """
    if df is None or len(df) < 10:
        return {"active": False, "trigger": None, "gain_5b_pct": 0.0, "name": "EARLY_MOMENTUM"}

    current = df.iloc[-1]
    previous = df.iloc[-2]
    ref_5 = df.iloc[-6] if len(df) >= 6 else df.iloc[0]

    o_now = safe_float(current["open"])
    c_now = safe_float(current["close"])
    h_prev = safe_float(previous["high"])
    c_5 = safe_float(ref_5["close"])

    if o_now <= 0 or c_now <= 0 or c_5 <= 0:
        return {"active": False, "trigger": None, "gain_5b_pct": 0.0, "name": "EARLY_MOMENTUM"}

    rvol_val = safe_float(current["rvol"])
    rsi_val = safe_float(current["rsi"])
    close_pos_val = safe_float(current["close_position"], 0.5)

    is_green = c_now > o_now
    close_pos_ok = close_pos_val >= EARLY_MOM_MIN_CLOSE_POS
    rvol_ok = (EARLY_MOM_MIN_RVOL <= rvol_val <= EARLY_MOM_MAX_RVOL)
    rsi_ok = (EARLY_MOM_RSI_MIN <= rsi_val <= EARLY_MOM_RSI_MAX)

    gain_5b_pct = ((c_now - c_5) / c_5) * 100.0
    not_overextended = gain_5b_pct <= EARLY_MOM_MAX_GAIN_5B_PCT

    has_hl = detect_higher_low(df)
    has_bos = bool(detect_bos(df).get("active"))
    broke_prev_high = c_now > h_prev
    struct_ok = bool(has_hl or has_bos or broke_prev_high)

    h4_bull = bool(htf.get("h4_bull", True)) if isinstance(htf, dict) else True
    htf_ok = h4_bull if EARLY_MOM_REQUIRE_4H_BULL else (int(htf.get("htf_score", 1)) >= 1 if isinstance(htf, dict) else True)

    active = bool(
        is_green
        and close_pos_ok
        and rvol_ok
        and rsi_ok
        and not_overextended
        and struct_ok
        and htf_ok
    )

    trigger = None
    if active:
        if has_bos or broke_prev_high:
            trigger = "BREAK_INIT"
        elif has_hl:
            trigger = "HL_MOMENTUM"
        else:
            trigger = "MOMENTUM"

    return {
        "active": active,
        "trigger": trigger,
        "gain_5b_pct": round(gain_5b_pct, 2),
        "has_hl": has_hl,
        "has_bos": has_bos,
        "broke_prev_high": broke_prev_high,
        "name": "EARLY_MOMENTUM"
    }


def run_engines(df, htf=None):
    return {
        "REVERSAL": reversal_engine(df),
        "CONTINUATION": continuation_engine(df),
        "BREAKOUT": breakout_engine(df),
        "EARLY_MOMENTUM": early_momentum_engine(df, htf=htf),
    }


# =========================================================
# STATE MANAGEMENT (SINGLE LOAD AT START, SAVE AT END)
# =========================================================

STATE_LOCK = threading.Lock()
_STATE_CACHE = None


class _FileLock:
    def __init__(self, lock_path):
        self.lock_path = lock_path
        self.fd = None

    def __enter__(self):
        self.fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR, 0o666)
        fcntl.flock(self.fd, fcntl.LOCK_EX)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        try:
            if self.fd is not None:
                fcntl.flock(self.fd, fcntl.LOCK_UN)
                os.close(self.fd)
        except Exception:
            pass


def _default_state():
    return {
        "oi": {},
        "sent": {},
        "tracked_signals": []
    }


def load_state(force_reload=False):
    global _STATE_CACHE
    with STATE_LOCK:
        if _STATE_CACHE is not None and not force_reload:
            return _STATE_CACHE

        data = _default_state()
        try:
            with _FileLock(STATE_LOCK_FILE):
                if os.path.exists(STATE_FILE):
                    with open(STATE_FILE, "r", encoding="utf-8") as f:
                        loaded = json.load(f)
                        if isinstance(loaded, dict):
                            data.update(loaded)
        except Exception as exc:
            logger.warning("LOAD_STATE_WARNING | err=%s", exc)

        if not isinstance(data.get("oi"), dict):
            data["oi"] = {}
        if not isinstance(data.get("sent"), dict):
            data["sent"] = {}
        if not isinstance(data.get("tracked_signals"), list):
            data["tracked_signals"] = []

        _STATE_CACHE = data
        return _STATE_CACHE


def save_state(state=None):
    with STATE_LOCK:
        target = state if state is not None else _STATE_CACHE
        if target is None:
            target = _default_state()

        try:
            with _FileLock(STATE_LOCK_FILE):
                merged = _default_state()
                if os.path.exists(STATE_FILE):
                    try:
                        with open(STATE_FILE, "r", encoding="utf-8") as f:
                            disk_data = json.load(f)
                            if isinstance(disk_data, dict):
                                merged.update(disk_data)
                    except Exception:
                        pass

                merged_oi = dict(merged.get("oi") or {})
                merged_oi.update(target.get("oi") or {})

                merged_sent = dict(merged.get("sent") or {})
                merged_sent.update(target.get("sent") or {})
                if len(merged_sent) > 5000:
                    keys = list(merged_sent.keys())[-3000:]
                    merged_sent = {k: merged_sent[k] for k in keys}

                tracked_by_id = {}
                for item in (merged.get("tracked_signals") or []):
                    if isinstance(item, dict) and item.get("signal_id"):
                        tracked_by_id[item["signal_id"]] = item
                for item in (target.get("tracked_signals") or []):
                    if isinstance(item, dict) and item.get("signal_id"):
                        tracked_by_id[item["signal_id"]] = item

                final_payload = {
                    "oi": merged_oi,
                    "sent": merged_sent,
                    "tracked_signals": list(tracked_by_id.values())[-500:]
                }

                temp_path = f"{STATE_FILE}.{os.getpid()}.tmp"
                with open(temp_path, "w", encoding="utf-8") as f:
                    json.dump(final_payload, f, ensure_ascii=False, indent=2)
                os.replace(temp_path, STATE_FILE)
        except Exception as exc:
            logger.warning("SAVE_STATE_WARNING | err=%s", exc)


# =========================================================
# DERIVATIVES, OI & TRADE FLOW
# =========================================================

def get_open_interest_snapshot(symbol):
    rows = get_json(
        "/api/v5/public/open-interest",
        {"instType": "SWAP", "instId": symbol}
    )
    if not rows:
        return None

    item = rows[0]
    oi_ccy = safe_float(item.get("oiCcy"), np.nan)
    if np.isfinite(oi_ccy) and oi_ccy > 0:
        val = float(oi_ccy)
        unit = "oiCcy"
    else:
        oi_contracts = safe_float(item.get("oi"), np.nan)
        if not np.isfinite(oi_contracts) or oi_contracts <= 0:
            return None
        val = float(oi_contracts)
        unit = "contracts"

    ts_ms = int(safe_float(item.get("ts"), utc_now_ms()))
    return {
        "value": val,
        "unit": unit,
        "timestamp": ts_ms
    }


def calculate_oi_change(symbol, state=None):
    snap = get_open_interest_snapshot(symbol)
    if snap is None:
        return {
            "oi_value": None,
            "oi_unit": None,
            "oi_change_pct": None,
            "oi_elapsed_sec": None,
            "oi_window_label": "N/A",
            "oi_is_hourly": False,
            "oi_valid": False,
            "oi_reason": "داده OI دریافت نشد"
        }

    current_val = snap["value"]
    current_ts = snap["timestamp"]
    current_unit = snap["unit"]

    st = state if state is not None else load_state()
    with STATE_LOCK:
        oi_map = st.setdefault("oi", {})
        prev_record = oi_map.get(symbol)
        oi_map[symbol] = {
            "value": current_val,
            "timestamp": current_ts,
            "unit": current_unit
        }

    if not isinstance(prev_record, dict):
        return {
            "oi_value": current_val,
            "oi_unit": current_unit,
            "oi_change_pct": None,
            "oi_elapsed_sec": None,
            "oi_window_label": "N/A",
            "oi_is_hourly": False,
            "oi_valid": False,
            "oi_reason": "نمونه قبلی وجود ندارد"
        }

    prev_val = safe_float(prev_record.get("value"), np.nan)
    prev_ts = int(safe_float(prev_record.get("timestamp"), 0))
    prev_unit = prev_record.get("unit", current_unit)

    if not np.isfinite(prev_val) or prev_val <= 0 or prev_ts <= 0 or prev_unit != current_unit:
        return {
            "oi_value": current_val,
            "oi_unit": current_unit,
            "oi_change_pct": None,
            "oi_elapsed_sec": None,
            "oi_window_label": "N/A",
            "oi_is_hourly": False,
            "oi_valid": False,
            "oi_reason": "نمونه قبلی ناسازگار یا نامعتبر است"
        }

    elapsed_sec = (current_ts - prev_ts) / 1000.0
    if elapsed_sec < MIN_OI_ANY_SEC or elapsed_sec > MAX_OI_ANY_SEC:
        return {
            "oi_value": current_val,
            "oi_unit": current_unit,
            "oi_change_pct": None,
            "oi_elapsed_sec": elapsed_sec,
            "oi_window_label": "N/A",
            "oi_is_hourly": False,
            "oi_valid": False,
            "oi_reason": "فاصله نمونه‌برداری خارج از بازه معتبر است"
        }

    is_hourly = bool(MIN_OI_HOURLY_SEC <= elapsed_sec <= MAX_OI_HOURLY_SEC)
    change_pct = ((current_val / prev_val) - 1.0) * 100.0
    window_label = "60 min" if is_hourly else format_window_minutes(elapsed_sec)

    return {
        "oi_value": current_val,
        "oi_unit": current_unit,
        "oi_change_pct": float(change_pct),
        "oi_elapsed_sec": float(elapsed_sec),
        "oi_window_label": window_label,
        "oi_is_hourly": is_hourly,
        "oi_valid": True,
        "oi_reason": "معتبر"
    }


def get_funding_rate(symbol):
    rows = get_json("/api/v5/public/funding-rate", {"instId": symbol})
    if not rows:
        return None
    return safe_float(rows[0].get("fundingRate"), None)


def get_spot_markets_cache(force_refresh=False):
    global _SPOT_MARKETS_CACHE
    with _SPOT_CACHE_LOCK:
        if _SPOT_MARKETS_CACHE is not None and not force_refresh:
            return _SPOT_MARKETS_CACHE

        rows = get_json("/api/v5/public/instruments", {"instType": "SPOT"})
        markets = set()
        if rows:
            for item in rows:
                inst_id = str(item.get("instId") or "").strip().upper()
                state = str(item.get("state") or "").lower()
                if inst_id and (not state or state == "live"):
                    markets.add(inst_id)

        _SPOT_MARKETS_CACHE = markets
        return _SPOT_MARKETS_CACHE


def spot_market_exists(spot_symbol):
    if not isinstance(spot_symbol, str) or not spot_symbol.strip():
        return False
    markets = get_spot_markets_cache()
    return spot_symbol.strip().upper() in markets


def get_trade_flow(inst_id, is_swap=False, target_start_ms=None, target_end_ms=None, max_pages=4):
    collected = []
    after_cursor = None
    covered_full_window = False

    for _ in range(max_pages):
        params = {"instId": inst_id, "limit": "100"}
        if after_cursor:
            params["after"] = str(after_cursor)

        rows = get_json("/api/v5/market/trades", params)
        if not rows:
            break

        oldest_in_batch = None
        for item in rows:
            ts = int(safe_float(item.get("ts"), 0))
            if ts > 0 and (oldest_in_batch is None or ts < oldest_in_batch):
                oldest_in_batch = ts

            if target_end_ms is not None and ts > int(target_end_ms):
                continue
            if target_start_ms is not None and ts < int(target_start_ms):
                covered_full_window = True
                continue

            collected.append(item)

        if covered_full_window or oldest_in_batch is None or len(rows) < 100:
            break

        after_cursor = oldest_in_batch

    if not collected:
        fallback_rows = get_json("/api/v5/market/trades", {"instId": inst_id, "limit": "500"})
        if not fallback_rows:
            return None
        collected = fallback_rows
        covered_full_window = False

    spec = get_instrument_spec(inst_id) if is_swap else {"ctVal": 1.0}
    multiplier = spec["ctVal"] if is_swap else 1.0

    buy_notional = 0.0
    sell_notional = 0.0
    count_used = 0

    for item in collected:
        price = safe_float(item.get("px"))
        size = safe_float(item.get("sz"))
        if price <= 0 or size <= 0:
            continue

        notional = price * size * multiplier
        side = item.get("side")

        if side == "buy":
            buy_notional += notional
            count_used += 1
        elif side == "sell":
            sell_notional += notional
            count_used += 1

    total = buy_notional + sell_notional
    if total <= 0 or count_used == 0:
        return None

    label = "جریان کامل یک‌ساعته" if covered_full_window else "عدم‌توازن 500 معامله اخیر"
    return {
        "imbalance": (buy_notional - sell_notional) / total,
        "buy_notional": buy_notional,
        "sell_notional": sell_notional,
        "total_notional": total,
        "sample_count": count_used,
        "covered_full_hour": covered_full_window,
        "label": label
    }


def get_spot_swap_flow(symbol, candle_open_ms=None, candle_close_ms=None):
    base = symbol.replace("-USDT-SWAP", "")
    spot_symbol = f"{base}-{QUOTE}"

    has_spot = spot_market_exists(spot_symbol)
    spot_res = get_trade_flow(
        spot_symbol,
        is_swap=False,
        target_start_ms=candle_open_ms,
        target_end_ms=candle_close_ms
    ) if has_spot else None

    swap_res = get_trade_flow(
        symbol,
        is_swap=True,
        target_start_ms=candle_open_ms,
        target_end_ms=candle_close_ms
    )

    both_full_hour = bool(
        (not has_spot or (spot_res and spot_res.get("covered_full_hour")))
        and (swap_res and swap_res.get("covered_full_hour"))
    )
    metric_label = "جریان کامل یک‌ساعته" if both_full_hour else "عدم‌توازن 500 معامله اخیر"

    return {
        "has_spot": has_spot,
        "spot_flow": spot_res["imbalance"] if spot_res else None,
        "swap_flow": swap_res["imbalance"] if swap_res else None,
        "spot_buy_notional": spot_res["buy_notional"] if spot_res else None,
        "spot_sell_notional": spot_res["sell_notional"] if spot_res else None,
        "swap_buy_notional": swap_res["buy_notional"] if swap_res else None,
        "swap_sell_notional": swap_res["sell_notional"] if swap_res else None,
        "metric_label": metric_label,
        "covered_full_hour": both_full_hour
    }


# =========================================================
# INDEPENDENT FAKE VS GENUINE PUMP LAYER
# =========================================================

def evaluate_pump_authenticity(df_1h, df_btc_1h, oi_ctx, funding, flow_ctx, res_ctx):
    current = df_1h.iloc[-1]
    previous = df_1h.iloc[-2]
    prev2 = df_1h.iloc[-3] if len(df_1h) >= 3 else previous

    curr_close = safe_float(current["close"])
    prev_close = safe_float(previous["close"])
    price_ret_pct = ((curr_close / prev_close) - 1.0) * 100.0 if prev_close > 0 else 0.0

    rvol = safe_float(current["rvol"])
    close_pos = safe_float(current["close_position"])

    oi_valid = bool(oi_ctx.get("oi_valid"))
    oi_change = oi_ctx.get("oi_change_pct") if oi_valid else None

    spot_flow = flow_ctx.get("spot_flow")
    swap_flow = flow_ctx.get("swap_flow")

    valid_bos = res_ctx.get("valid_breakouts") or []
    retests = res_ctx.get("successful_retests") or []
    repeat_above = res_ctx.get("repeat_above") or []

    rel_to_btc_pct = None
    if df_btc_1h is not None and len(df_btc_1h) >= 2:
        btc_curr = safe_float(df_btc_1h["close"].iloc[-1])
        btc_prev = safe_float(df_btc_1h["close"].iloc[-2])
        if btc_curr > 0 and btc_prev > 0:
            btc_ret_pct = ((btc_curr / btc_prev) - 1.0) * 100.0
            rel_to_btc_pct = price_ret_pct - btc_ret_pct

    prior_up = safe_float(previous["close"]) > safe_float(prev2["close"])
    fast_pullback_rejection = prior_up and (curr_close < safe_float(previous["open"])) and (close_pos < 0.45)

    liquidation_squeeze_risk = bool(
        price_ret_pct > 2.5 and rvol >= 2.5 and (spot_flow is None or spot_flow <= 0.0)
    )

    genuine_score = 0
    fake_score = 0
    signals_count = 0
    notes = []

    if rvol > 0:
        signals_count += 1
        if price_ret_pct > 0 and rvol >= 1.5 and close_pos >= 0.65:
            genuine_score += 2
            notes.append("رشد قیمت همراه با افزایش حجم نسبی و کلوز قوی")
        elif price_ret_pct > 0.5 and rvol < MIN_RVOL:
            fake_score += 2
            notes.append("افزایش قیمت بدون تأیید حجم کافی")

    if spot_flow is not None:
        signals_count += 1
        if spot_flow > 0.10:
            genuine_score += 2
            notes.append("جریان خرید خالص مثبت در بازار Spot")
        elif spot_flow < -0.10:
            fake_score += 2
            notes.append("جریان فروش غالب در Spot با وجود رشد قیمت")

    if swap_flow is not None:
        signals_count += 1
        if swap_flow > 0.10 and (spot_flow is None or spot_flow >= -0.05):
            genuine_score += 1
            notes.append("جریان خرید مثبت در Futures")
        if swap_flow > 0.20 and (spot_flow is None or spot_flow <= 0.02):
            fake_score += 2
            notes.append("رشد اهرمی در Futures بدون تأیید خرید در Spot")

    if oi_change is not None:
        signals_count += 1
        if oi_change >= 1.0 and (spot_flow is None or spot_flow > 0.05) and price_ret_pct > 0:
            genuine_score += 1
            notes.append("افزایش معتبر OI هم‌راستا با رشد قیمت و تقاضا")
        elif oi_change >= 1.5 and (spot_flow is None or spot_flow <= 0.0):
            fake_score += 1
            notes.append("افزایش OI بدون پشتوانه تقاضای Spot")

    if valid_bos or retests:
        genuine_score += 2
        notes.append("شکست معتبر یا پولبک موفق به مقاومت با تثبیت قیمت")

    if repeat_above or fast_pullback_rejection:
        fake_score += 2
        notes.append("عدم تثبیت پایدار یا برگشت سریع قیمت پس از شکست")

    if liquidation_squeeze_risk:
        fake_score += 1
        notes.append("احتمال اسپایک لیکوییدیشن/اهرم با حجم جهشی بدون پشتوانه Spot")

    if rel_to_btc_pct is not None:
        if rel_to_btc_pct > 1.0 and price_ret_pct > 0 and (spot_flow is None or spot_flow >= 0):
            genuine_score += 1
            notes.append(f"قدرت نسبی مثبت نسبت به BTC ({rel_to_btc_pct:+.2f}%)")
        elif rel_to_btc_pct < -1.0 and price_ret_pct > 0:
            fake_score += 1
            notes.append(f"عملکرد ضعیف‌تر از BTC ({rel_to_btc_pct:+.2f}%) با وجود حرکت صعودی")

    if funding is not None and funding > 0.0015 and (spot_flow is None or spot_flow <= 0):
        fake_score += 1
        notes.append("فاندینگ مثبت بالا و شلوغی موقعیت‌های لانگ")

    if signals_count < 2 and genuine_score == 0 and fake_score == 0:
        status = "اطلاعات ناکافی برای قضاوت"
        notes.append("داده کافی از حجم، OI یا جریان معاملات در دسترس نیست")
    elif fake_score >= 3 and fake_score > genuine_score:
        status = "پامپ مشکوک یا احتمالاً فیک"
    elif genuine_score >= 3 and genuine_score >= fake_score + 2:
        status = "پامپ با پشتوانه تقاضای واقعی"
    elif signals_count < 2:
        status = "اطلاعات ناکافی برای قضاوت"
    else:
        status = "پامپ مشکوک یا احتمالاً فیک" if fake_score > genuine_score else "اطلاعات ناکافی برای قضاوت"

    return {
        "status": status,
        "genuine_score": genuine_score,
        "fake_score": fake_score,
        "rel_to_btc_pct": rel_to_btc_pct,
        "notes": notes
    }


# =========================================================
# SCORING (NO DUPLICATE RVOL, WEIGHTED & TRANSPARENT)
# =========================================================

def evaluate_money_flow(oi_ctx, funding, flow_ctx):
    score = 0
    reasons = []

    oi_valid = bool(oi_ctx.get("oi_valid"))
    oi_change = oi_ctx.get("oi_change_pct") if oi_valid else None
    spot_flow = flow_ctx.get("spot_flow")
    swap_flow = flow_ctx.get("swap_flow")

    if oi_change is not None:
        if oi_change >= 1.0 and (spot_flow is None or spot_flow > 0.0):
            score += 9
            reasons.append(f"[+9] افزایش OI ({oi_change:+.2f}%) هم‌سو با جریان خرید")
        elif oi_change >= 1.0:
            score += 2
            reasons.append(f"[+2] افزایش OI ({oi_change:+.2f}%) نیازمند تأیید جریان خرید")
        elif oi_change <= -1.0:
            score -= 5
            reasons.append(f"[-5] کاهش OI ({oi_change:+.2f}%)")
    else:
        reasons.append("[0] تغییر OI نامعتبر یا نامشخص")

    if funding is not None:
        if funding < 0:
            score += 4
            reasons.append("[+4] نرخ فاندینگ منفی")
        elif funding > 0.0015:
            score -= 6
            reasons.append("[-6] نرخ فاندینگ بالا و احتمال ازدحام لانگ")

    if spot_flow is not None:
        if spot_flow > 0.10:
            score += 12
            reasons.append(f"[+12] غلبه خرید در Spot ({flow_ctx['metric_label']})")
        elif spot_flow < -0.10:
            score -= 8
            reasons.append(f"[-8] غلبه فروش در Spot ({flow_ctx['metric_label']})")

    if swap_flow is not None:
        if swap_flow > 0.10 and (spot_flow is None or spot_flow >= -0.05):
            score += 5
            reasons.append(f"[+5] غلبه خرید در Futures ({flow_ctx['metric_label']})")
        elif swap_flow < -0.10:
            score -= 5
            reasons.append(f"[-5] غلبه فروش در Futures ({flow_ctx['metric_label']})")

    if (
        spot_flow is not None
        and swap_flow is not None
        and swap_flow > 0.20
        and spot_flow <= 0
    ):
        score -= 8
        reasons.append("[-8] جریان اهرمی Futures بدون تأیید Spot")

    return score, reasons


def analyze_higher_timeframes(df_4h_aligned, df_1d_aligned):
    h4 = df_4h_aligned.iloc[-1]
    d1 = df_1d_aligned.iloc[-1]

    h4_bull = bool(safe_float(h4["close"]) > safe_float(h4["ema50"]))
    d1_bull = bool(safe_float(d1["close"]) > safe_float(d1["ema50"]))
    htf_score = int(h4_bull) + int(d1_bull)

    return {
        "h4_bull": h4_bull,
        "d1_bull": d1_bull,
        "htf_score": htf_score
    }


def calculate_technical_score(df, engine_results, htf, res_ctx):
    current = df.iloc[-1]
    score = 0
    reasons = []

    rvol = safe_float(current["rvol"])
    rsi_value = safe_float(current["rsi"])
    close_pos = safe_float(current["close_position"])

    active_engines = [name for name, res in engine_results.items() if res.get("active")]
    base_engine_pts = min(len(active_engines) * 12, 24)

    early_mom_res = engine_results.get("EARLY_MOMENTUM") or {}
    early_mom_pts = 0
    if early_mom_res.get("active"):
        trigger = early_mom_res.get("trigger")
        early_mom_pts = 15 if trigger == "BREAK_INIT" else 12
        reasons.append(f"[+{early_mom_pts}] شروع مومنتوم صعودی ({trigger or 'EARLY_MOMENTUM'})")

    engine_pts = min(base_engine_pts + early_mom_pts, 32)
    score += engine_pts
    reasons.append(f"[+{engine_pts}] موتورهای فعال: {', '.join(active_engines)}")

    if rvol >= 2.0:
        score += 14
        reasons.append(f"[+14] حجم نسبی بالا (RVOL={rvol:.2f}x)")
    elif rvol >= MIN_RVOL:
        score += 8
        reasons.append(f"[+8] حجم نسبی مناسب (RVOL={rvol:.2f}x)")
    else:
        reasons.append(f"[0] حجم نسبی پایین (RVOL={rvol:.2f}x)")

    if 45 <= rsi_value <= 70:
        score += 10
        reasons.append(f"[+10] RSI در محدوده سالم ({rsi_value:.1f})")
    elif rsi_value > 75:
        score -= 8
        reasons.append(f"[-8] RSI بالا ({rsi_value:.1f})")

    if close_pos >= 0.75:
        score += 7
        reasons.append("[+7] بسته‌شدن کندل نزدیک سقف")

    if htf["htf_score"] == 2:
        score += 14
        reasons.append("[+14] هم‌راستایی صعودی 4H و 1D")
    elif htf["htf_score"] == 1:
        score += 7
        reasons.append("[+7] هم‌راستایی صعودی یک تایم‌فریم بالاتر")

    valid_bos = res_ctx.get("valid_breakouts") or []
    retests = res_ctx.get("successful_retests") or []
    collision_res = res_ctx.get("collision_resistances") or []

    if valid_bos:
        score += 8
        reasons.append(f"[+8] شکست معتبر مقاومت: {', '.join(valid_bos)}")
    elif retests:
        score += 6
        reasons.append(f"[+6] پولبک موفق به مقاومت: {', '.join(retests)}")

    if collision_res:
        score -= 4
        reasons.append(f"[-4] احتمال برخورد با مقاومت در مسیر رشد: {', '.join(collision_res)}")

    return score, reasons


def calculate_final_score(technical_score, money_score, pump_ctx):
    raw = technical_score + money_score
    status = pump_ctx.get("status")

    if status == "پامپ با پشتوانه تقاضای واقعی":
        raw += 6
    elif status == "پامپ مشکوک یا احتمالاً فیک":
        raw -= 12

    return max(0, min(100, int(round(raw))))


def classify_quality(score, engine_results, pump_ctx, htf, rvol, rsi_value):
    active_count = sum(1 for v in engine_results.values() if v.get("active"))
    is_genuine = pump_ctx.get("status") == "پامپ با پشتوانه تقاضای واقعی"
    not_fake = pump_ctx.get("status") != "پامپ مشکوک یا احتمالاً فیک"

    if (
        score >= 80
        and active_count >= 1
        and is_genuine
        and htf.get("htf_score", 0) >= 1
        and rvol >= 1.35
        and rsi_value <= 74
    ):
        return "A", "⭐⭐⭐"

    if (
        score >= 65
        and not_fake
        and rvol >= MIN_RVOL
        and rsi_value <= 76
    ):
        return "B", "⭐⭐"

    if score >= MIN_SCORE:
        return "C", "⭐"

    return "LOW", "—"


# =========================================================
# RISK & OUTCOME EVALUATION (1H, 4H, 12H, 24H, MFE, MAE)
# =========================================================

def calculate_risk(price, atr_value):
    atr_risk = atr_value * SL_ATR
    cap_risk = price * (MAX_RISK_PCT / 100.0)
    risk = min(atr_risk, cap_risk) if atr_risk > 0 else cap_risk
    risk = max(risk, price * 0.002)

    stop = max(0.0, price - risk)
    tp1 = price + risk * TP1_R
    tp2 = price + risk * TP2_R

    reward_tp2 = max(0.0, tp2 - price)
    rr_ratio = (reward_tp2 / risk) if risk > 0 else 0.0

    return {
        "stop": stop,
        "tp1": tp1,
        "tp2": tp2,
        "risk_pct": (risk / price * 100.0) if price > 0 else 0.0,
        "rr_ratio": round(rr_ratio, 2)
    }


def register_signal_for_tracking(result, state):
    signal_id = make_key(result["symbol"], result["candle_ts"])
    entry = safe_float(result["price"])
    record = {
        "signal_id": signal_id,
        "symbol": result["symbol"],
        "entry_candle_ts": int(result["candle_ts"]),
        "entry_price": entry,
        "stop": safe_float(result["stop"]),
        "tp1": safe_float(result["tp1"]),
        "tp2": safe_float(result["tp2"]),
        "rr_ratio": safe_float(result.get("rr_ratio")),
        "mfe_pct": 0.0,
        "mae_pct": 0.0,
        "ret_1h_pct": None,
        "ret_4h_pct": None,
        "ret_12h_pct": None,
        "ret_24h_pct": None,
        "tp1_hit": False,
        "tp2_hit": False,
        "sl_hit": False,
        "status": "OPEN",
        "outcome": "PENDING",
        "exit_price": None,
        "exit_ts": None,
        "bars_elapsed": 0
    }
    with STATE_LOCK:
        tracked = state.setdefault("tracked_signals", [])
        existing_ids = {x.get("signal_id") for x in tracked if isinstance(x, dict)}
        if signal_id not in existing_ids:
            tracked.append(record)


def update_tracked_outcomes(state, max_close_ms=None):
    with STATE_LOCK:
        tracked = list(state.get("tracked_signals") or [])

    if not tracked:
        return False

    active_items = [x for x in tracked if isinstance(x, dict) and x.get("status") == "OPEN"]
    if not active_items:
        return False

    by_symbol = {}
    for item in active_items:
        by_symbol.setdefault(item["symbol"], []).append(item)

    updated_any = False

    for symbol, items in by_symbol.items():
        df_1h = fetch_candles(symbol, "1H", limit=120, max_close_ms=max_close_ms)
        if df_1h is None or df_1h.empty:
            continue

        for rec in items:
            entry_ts = int(rec.get("entry_candle_ts", 0))
            entry_price = safe_float(rec.get("entry_price"), 0.0)
            stop_price = safe_float(rec.get("stop"), 0.0)
            tp1_price = safe_float(rec.get("tp1"), 0.0)
            tp2_price = safe_float(rec.get("tp2"), 0.0)

            if entry_price <= 0:
                continue

            future_bars = df_1h[df_1h["timestamp"] > entry_ts].sort_values("timestamp")
            if future_bars.empty:
                continue

            mfe_pct = safe_float(rec.get("mfe_pct"), 0.0)
            mae_pct = safe_float(rec.get("mae_pct"), 0.0)
            tp1_hit = bool(rec.get("tp1_hit", False))
            tp2_hit = bool(rec.get("tp2_hit", False))
            sl_hit = bool(rec.get("sl_hit", False))
            status = str(rec.get("status") or "OPEN")
            outcome = str(rec.get("outcome") or "PENDING")
            exit_price = rec.get("exit_price")
            exit_ts = rec.get("exit_ts")

            horizon_map = {
                1: "ret_1h_pct",
                4: "ret_4h_pct",
                12: "ret_12h_pct",
                24: "ret_24h_pct",
            }

            bars_list = list(future_bars.iterrows())
            for idx_bar, (_, bar) in enumerate(bars_list, start=1):
                bar_ts = int(bar["timestamp"])
                bar_high = safe_float(bar["high"])
                bar_low = safe_float(bar["low"])
                bar_close = safe_float(bar["close"])

                high_move = ((bar_high - entry_price) / entry_price) * 100.0
                low_move = ((bar_low - entry_price) / entry_price) * 100.0
                close_move = ((bar_close - entry_price) / entry_price) * 100.0

                if high_move > mfe_pct:
                    mfe_pct = high_move
                if low_move < mae_pct:
                    mae_pct = low_move

                if idx_bar in horizon_map and rec.get(horizon_map[idx_bar]) is None:
                    rec[horizon_map[idx_bar]] = round(close_move, 4)

                touched_sl = (stop_price > 0) and (bar_low <= stop_price)
                touched_tp2 = (tp2_price > 0) and (bar_high >= tp2_price)
                touched_tp1 = (tp1_price > 0) and (bar_high >= tp1_price)

                if status == "OPEN":
                    if touched_sl and (touched_tp1 or touched_tp2):
                        sl_hit = True
                        status = "CLOSED"
                        outcome = "CONSERVATIVE_SL_FIRST"
                        exit_price = stop_price
                        exit_ts = bar_ts
                    elif touched_sl:
                        sl_hit = True
                        status = "CLOSED"
                        outcome = "SL_HIT_AFTER_TP1" if tp1_hit else "SL_HIT"
                        exit_price = stop_price
                        exit_ts = bar_ts
                    elif touched_tp2:
                        tp1_hit = True
                        tp2_hit = True
                        status = "CLOSED"
                        outcome = "TP2_HIT"
                        exit_price = tp2_price
                        exit_ts = bar_ts
                    elif touched_tp1:
                        tp1_hit = True
                        outcome = "TP1_HIT_OPEN"

                if idx_bar >= 24 and status == "OPEN":
                    status = "CLOSED"
                    outcome = "TP1_HIT_24H_CLOSE" if tp1_hit else "TIMEOUT_24H"
                    exit_price = bar_close
                    exit_ts = bar_ts

            rec["mfe_pct"] = round(mfe_pct, 4)
            rec["mae_pct"] = round(mae_pct, 4)
            rec["tp1_hit"] = tp1_hit
            rec["tp2_hit"] = tp2_hit
            rec["sl_hit"] = sl_hit
            rec["status"] = status
            rec["outcome"] = outcome
            rec["exit_price"] = exit_price
            rec["exit_ts"] = exit_ts
            rec["bars_elapsed"] = len(bars_list)
            updated_any = True

    if updated_any:
        rows = [
            {
                "signal_id": r.get("signal_id"),
                "symbol": r.get("symbol"),
                "entry_candle_ts": r.get("entry_candle_ts"),
                "entry_price": r.get("entry_price"),
                "stop": r.get("stop"),
                "tp1": r.get("tp1"),
                "tp2": r.get("tp2"),
                "rr_ratio": r.get("rr_ratio"),
                "ret_1h_pct": r.get("ret_1h_pct"),
                "ret_4h_pct": r.get("ret_4h_pct"),
                "ret_12h_pct": r.get("ret_12h_pct"),
                "ret_24h_pct": r.get("ret_24h_pct"),
                "mfe_pct": r.get("mfe_pct"),
                "mae_pct": r.get("mae_pct"),
                "tp1_hit": r.get("tp1_hit"),
                "tp2_hit": r.get("tp2_hit"),
                "sl_hit": r.get("sl_hit"),
                "outcome": r.get("outcome"),
                "status": r.get("status"),
                "exit_price": r.get("exit_price"),
                "exit_ts": r.get("exit_ts"),
                "bars_elapsed": r.get("bars_elapsed"),
            }
            for r in tracked if isinstance(r, dict)
        ]
        pd.DataFrame(rows).to_csv(OUTCOME_FILE, index=False, encoding="utf-8-sig")

    return updated_any


# =========================================================
# CSV LOGGING & DIAGNOSTICS
# =========================================================

LOG_COLUMNS = [
    "logged_at",
    "symbol",
    "candle_ts",
    "engines",
    "structure_label",
    "score",
    "quality",
    "pump_status",
    "price",
    "stop",
    "tp1",
    "tp2",
    "rr_ratio",
    "rvol",
    "rsi",
    "htf_score",
    "pdh",
    "pwh",
    "pmh",
    "pyh",
    "valid_breakouts",
    "successful_retests",
    "nearest_support_dist_pct",
    "nearest_resistance_dist_pct",
    "oi_value",
    "oi_unit",
    "oi_change_pct",
    "oi_window_label",
    "funding",
    "spot_flow",
    "swap_flow",
    "flow_metric",
    "reasons",
    "delivery"
]

DIAG_COLUMNS = [
    "logged_at",
    "candle_ts",
    "total_instruments",
    "selected_symbols",
    "candidates_found",
    "sent_count",
    "dropped_no_candles_or_htf",
    "dropped_max_rsi",
    "dropped_no_active_engine",
    "dropped_low_tech_precheck",
    "dropped_min_score",
    "dropped_errors",
    "reasons_summary",
]


def record_signal(data):
    row = pd.DataFrame([data], columns=LOG_COLUMNS)
    header = not os.path.exists(LOG_FILE)
    row.to_csv(LOG_FILE, mode="a", header=header, index=False, encoding="utf-8-sig")


def record_diagnostics(diag_row):
    row = pd.DataFrame([diag_row], columns=DIAG_COLUMNS)
    header = not os.path.exists(DIAG_FILE)
    row.to_csv(DIAG_FILE, mode="a", header=header, index=False, encoding="utf-8-sig")


# =========================================================
# TELEGRAM & MESSAGE FORMAT
# =========================================================

def format_price(value):
    val = safe_float(value, np.nan)
    if not np.isfinite(val) or val <= 0:
        return "N/A"
    if val >= 1000:
        return f"{val:,.2f}"
    if val >= 1:
        return f"{val:.5f}".rstrip("0").rstrip(".")
    return f"{val:.10f}".rstrip("0").rstrip(".")


def format_oi_lines(result):
    oi_valid = bool(result.get("oi_valid"))
    oi_pct = result.get("oi_change_pct")
    win_label = result.get("oi_window_label") or "N/A"
    oi_val = result.get("oi_value")
    oi_unit = result.get("oi_unit") or ""

    if not oi_valid or oi_pct is None:
        change_line = "📈 <b>OI Change:</b> N/A"
    else:
        change_line = f"📈 <b>OI Change:</b> {safe_float(oi_pct):+.2f}%"

    window_line = f"⏱️ <b>OI Window:</b> {win_label}"
    if oi_val is not None and safe_float(oi_val) > 0:
        unit_text = f" ({oi_unit})" if oi_unit else ""
        window_line += f"  |  <i>OI: {safe_float(oi_val):,.2f}{unit_text}</i>"

    return [change_line, window_line]


def format_levels_lines(result):
    lines = []

    sup = result.get("nearest_support")
    if isinstance(sup, dict) and sup.get("level") is not None:
        lines.append(
            f"🛡️ <b>حمایت نزدیک ({sup['name']}):</b> <code>{format_price(sup['level'])}</code> "
            f"(فاصله: {safe_float(sup.get('dist_pct')):.2f}%)"
        )
    else:
        lines.append("🛡️ <b>حمایت نزدیک:</b> N/A")

    res = result.get("nearest_resistance")
    if isinstance(res, dict) and res.get("level") is not None:
        lines.append(
            f"🚧 <b>مقاومت بعدی ({res['name']}):</b> <code>{format_price(res['level'])}</code> "
            f"(فاصله: {safe_float(res.get('dist_pct')):+.2f}%)"
        )
    else:
        lines.append("🚧 <b>مقاومت بعدی:</b> N/A")

    for lbl, key in [("PDH", "pdh"), ("PWH", "pwh"), ("PMH", "pmh"), ("PYH", "pyh")]:
        val = result.get(key)
        dist = result.get(f"{key.lower()}_dist_pct")
        if val is not None and dist is not None:
            lines.append(f"📌 <b>{lbl}:</b> <code>{format_price(val)}</code> ({safe_float(dist):+.2f}%)")

    valid_bos = result.get("valid_breakouts") or []
    retests = result.get("successful_retests") or []
    near_res = result.get("near_resistances") or []
    collision_res = result.get("collision_resistances") or []

    if valid_bos:
        lines.append(f"✅ <b>شکست معتبر مقاومت:</b> {', '.join(valid_bos)}")
    if retests:
        lines.append(f"🔁 <b>پولبک موفق به مقاومت:</b> {', '.join(retests)}")
    if near_res:
        lines.append(f"📍 <b>نزدیک مقاومت:</b> {', '.join(near_res)}")
    if collision_res and not valid_bos:
        lines.append(f"⚠️ <b>احتمال برخورد در مسیر رشد:</b> {', '.join(collision_res)}")

    return lines


def build_message(result):
    quality, stars = classify_quality(
        score=result["score"],
        engine_results=result.get("engine_details") or {},
        pump_ctx={"status": result.get("pump_status")},
        htf={"htf_score": result.get("htf_score", 0)},
        rvol=safe_float(result.get("rvol")),
        rsi_value=safe_float(result.get("rsi"))
    )
    reasons = "\n".join("• " + str(x) for x in result["reasons"])
    oi_lines = "\n".join(format_oi_lines(result))
    level_lines = "\n".join(format_levels_lines(result))

    spot_str = f"{result['spot_flow']:+.2f}" if result.get("spot_flow") is not None else "N/A"
    swap_str = f"{result['swap_flow']:+.2f}" if result.get("swap_flow") is not None else "N/A"
    funding_str = f"{result['funding'] * 100:+.4f}%" if result.get("funding") is not None else "N/A"
    flow_metric = result.get("flow_metric") or "عدم‌توازن 500 معامله اخیر"

    return (
        f"🧠 <b>SMART MONEY | {result['symbol']}</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"{stars} <b>کیفیت: {quality}</b>\n"
        f"💪 امتیاز: <b>{result['score']}/100</b>\n"
        f"🎯 موتور: <b>{' + '.join(result['engines'])}</b>\n"
        f"🧭 ساختار: <b>{result.get('structure_label', 'RANGE')}</b>\n"
        f"🔎 وضعیت پامپ: <b>{result['pump_status']}</b>\n"
        f"💰 قیمت: <code>{format_price(result['price'])}</code>\n"
        f"📊 RSI: {result['rsi']:.1f} | RVOL: {result['rvol']:.2f}x\n"
        f"📅 HTF: {result['htf_score']}/2\n"
        f"{oi_lines}\n"
        f"💸 Funding: {funding_str}\n"
        f"🟢 Spot ({flow_metric}): {spot_str}\n"
        f"🔵 Swap ({flow_metric}): {swap_str}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"{level_lines}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🛑 SL: <code>{format_price(result['stop'])}</code>\n"
        f"🎯 TP1: <code>{format_price(result['tp1'])}</code>\n"
        f"🎯 TP2: <code>{format_price(result['tp2'])}</code> (R:R {result.get('rr_ratio', 0):.2f})\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"<b>شواهد:</b>\n{reasons}\n"
        "⚠️ امتیاز، معادل احتمال قطعی موفقیت نیست.\n"
        f"<i>{VERSION}</i>"
    )


def send_telegram(message):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning("TELEGRAM NOT CONFIGURED")
        return False

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"

    for attempt in range(TELEGRAM_RETRIES):
        try:
            throttle_request()
            response = SESSION.post(
                url,
                json={
                    "chat_id": TELEGRAM_CHAT_ID,
                    "text": message,
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True
                },
                timeout=REQUEST_TIMEOUT
            )

            if response.status_code == 429:
                retry_after = safe_float(response.headers.get("Retry-After"), 2.0 * (attempt + 1))
                time.sleep(min(max(1.5, retry_after), 30.0))
                continue

            response.raise_for_status()
            payload = response.json()
            if payload.get("ok"):
                return True

        except Exception as exc:
            logger.warning("TELEGRAM ERROR | attempt=%d/%d | err=%s", attempt + 1, TELEGRAM_RETRIES, exc)
            time.sleep(attempt + 1)

    return False


# =========================================================
# ANALYZE ONE SYMBOL
# =========================================================

def _inc_stat(stats, stats_lock, key):
    if stats is not None:
        if stats_lock is not None:
            with stats_lock:
                stats[key] = stats.get(key, 0) + 1
        else:
            stats[key] = stats.get(key, 0) + 1


def analyze_symbol(
    symbol,
    ticker,
    state,
    max_1h_close_ms=None,
    df_btc_1h=None,
    stats=None,
    stats_lock=None,
):
    try:
        df_1h = fetch_candles(symbol, "1H", limit=CANDLE_LIMIT, max_close_ms=max_1h_close_ms)
        df_4h_raw = fetch_candles(symbol, "4H", limit=CANDLE_LIMIT)
        df_1d_raw = fetch_candles(symbol, "1D", limit=CANDLE_LIMIT)

        if df_1h is None or df_4h_raw is None or df_1d_raw is None:
            _inc_stat(stats, stats_lock, "dropped_no_candles_or_htf")
            return None

        if len(df_1h) < 60:
            _inc_stat(stats, stats_lock, "dropped_no_candles_or_htf")
            return None

        df_4h = align_htf_to_1h(df_1h, df_4h_raw, "4H")
        df_1d = align_htf_to_1h(df_1h, df_1d_raw, "1D")

        if df_4h is None or df_1d is None or len(df_4h) < 55 or len(df_1d) < 2:
            _inc_stat(stats, stats_lock, "dropped_no_candles_or_htf")
            return None

        df_1h = add_indicators(df_1h)
        df_4h = add_indicators(df_4h)
        df_1d = add_indicators(df_1d)
        df_1h = detect_structure(df_1h, pivot=3)

        current = df_1h.iloc[-1]
        price = safe_float(current["close"])
        if price <= 0:
            _inc_stat(stats, stats_lock, "dropped_no_candles_or_htf")
            return None

        rsi_value = safe_float(current["rsi"])
        if rsi_value > MAX_RSI:
            _inc_stat(stats, stats_lock, "dropped_max_rsi")
            return None

        htf = analyze_higher_timeframes(df_4h, df_1d)
        engines = run_engines(df_1h, htf=htf)
        active = [name for name, value in engines.items() if value.get("active")]
        if not active:
            _inc_stat(stats, stats_lock, "dropped_no_active_engine")
            return None

        res_ctx = analyze_resistance_context(df_1h, df_1d)
        smc_snap = get_smc_snapshot(df_1h, idx=-1)

        tech_score, tech_reasons = calculate_technical_score(df_1h, engines, htf, res_ctx)

        if tech_score < 18 and len(active) == 1 and "CONTINUATION" in active:
            _inc_stat(stats, stats_lock, "dropped_low_tech_precheck")
            return None

        candle_open_ms = int(current["timestamp"])
        candle_close_ms = candle_open_ms + TF_MS["1H"]

        oi_ctx = calculate_oi_change(symbol, state=state)
        funding = get_funding_rate(symbol)
        flow_ctx = get_spot_swap_flow(symbol, candle_open_ms=candle_open_ms, candle_close_ms=candle_close_ms)

        money_score, money_reasons = evaluate_money_flow(oi_ctx, funding, flow_ctx)
        pump_ctx = evaluate_pump_authenticity(df_1h, df_btc_1h, oi_ctx, funding, flow_ctx, res_ctx)

        final_score = calculate_final_score(tech_score, money_score, pump_ctx)
        if final_score < MIN_SCORE:
            _inc_stat(stats, stats_lock, "dropped_min_score")
            return None

        quality, _ = classify_quality(
            score=final_score,
            engine_results=engines,
            pump_ctx=pump_ctx,
            htf=htf,
            rvol=safe_float(current["rvol"]),
            rsi_value=rsi_value
        )

        risk = calculate_risk(price, safe_float(current["atr"]))
        reasons = tech_reasons + money_reasons + [f"وضعیت پامپ: {pump_ctx['status']}"]

        sup_info = res_ctx.get("nearest_support")
        res_info = res_ctx.get("nearest_resistance")

        return {
            "symbol": symbol,
            "price": price,
            "candle_ts": candle_open_ms,
            "engines": active,
            "engine_details": engines,
            "structure_label": smc_snap["structure_label"],
            "score": final_score,
            "quality": quality,
            "pump_status": pump_ctx["status"],
            "rsi": rsi_value,
            "rvol": safe_float(current["rvol"]),
            "htf_score": htf["htf_score"],
            "pdh": res_ctx.get("pdh"),
            "pwh": res_ctx.get("pwh"),
            "pmh": res_ctx.get("pmh"),
            "pyh": res_ctx.get("pyh"),
            "pdh_dist_pct": res_ctx.get("pdh_dist_pct"),
            "pwh_dist_pct": res_ctx.get("pwh_dist_pct"),
            "pmh_dist_pct": res_ctx.get("pmh_dist_pct"),
            "pyh_dist_pct": res_ctx.get("pyh_dist_pct"),
            "valid_breakouts": res_ctx.get("valid_breakouts") or [],
            "successful_retests": res_ctx.get("successful_retests") or [],
            "near_resistances": res_ctx.get("near_resistances") or [],
            "collision_resistances": res_ctx.get("collision_resistances") or [],
            "nearest_support": sup_info,
            "nearest_resistance": res_info,
            "nearest_support_dist_pct": sup_info.get("dist_pct") if isinstance(sup_info, dict) else None,
            "nearest_resistance_dist_pct": res_info.get("dist_pct") if isinstance(res_info, dict) else None,
            "oi_value": oi_ctx.get("oi_value"),
            "oi_unit": oi_ctx.get("oi_unit"),
            "oi_change_pct": oi_ctx.get("oi_change_pct"),
            "oi_elapsed_sec": oi_ctx.get("oi_elapsed_sec"),
            "oi_window_label": oi_ctx.get("oi_window_label"),
            "oi_valid": oi_ctx.get("oi_valid"),
            "funding": funding,
            "spot_flow": flow_ctx.get("spot_flow"),
            "swap_flow": flow_ctx.get("swap_flow"),
            "flow_metric": flow_ctx.get("metric_label"),
            "reasons": reasons,
            **risk
        }

    except Exception as exc:
        _inc_stat(stats, stats_lock, "dropped_errors")
        logger.warning("ANALYZE_ERROR | symbol=%s | err=%s", symbol, exc)
        return None


# =========================================================
# DEDUPLICATION
# =========================================================

def is_already_sent(symbol, candle_ts, state=None):
    st = state if state is not None else load_state()
    key = make_key(symbol, candle_ts)
    with STATE_LOCK:
        return key in st.get("sent", {})


def mark_as_sent(symbol, candle_ts, state=None):
    st = state if state is not None else load_state()
    key = make_key(symbol, candle_ts)
    with STATE_LOCK:
        sent_map = st.setdefault("sent", {})
        sent_map[key] = True
        if len(sent_map) > 5000:
            keys = list(sent_map.keys())[-3000:]
            st["sent"] = {k: sent_map[k] for k in keys}


# =========================================================
# SCAN & MAIN
# =========================================================

def scan_symbols(state, max_1h_close_ms=None):
    # کش کردن فهرست بازارهای SPOT یک‌بار در ابتدای اسکن
    get_spot_markets_cache(force_refresh=True)

    symbols = get_okx_symbols()
    tickers = get_okx_tickers()
    selected = select_symbols(symbols, tickers)

    df_btc_1h = fetch_candles("BTC-USDT-SWAP", "1H", limit=60, max_close_ms=max_1h_close_ms)
    if df_btc_1h is not None:
        df_btc_1h = add_indicators(df_btc_1h)

    stats = {
        "total_instruments": len(symbols),
        "selected_symbols": len(selected),
        "candidates_found": 0,
        "dropped_no_candles_or_htf": 0,
        "dropped_max_rsi": 0,
        "dropped_no_active_engine": 0,
        "dropped_low_tech_precheck": 0,
        "dropped_min_score": 0,
        "dropped_errors": 0,
    }
    stats_lock = threading.Lock()

    logger.info("SCAN_SYMBOLS | selected=%d", len(selected))
    results = []

    def _run_one(sym):
        res = analyze_symbol(
            sym,
            tickers[sym],
            state,
            max_1h_close_ms,
            df_btc_1h,
            stats,
            stats_lock,
        )
        return sym, res

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(_run_one, symbol): symbol
            for symbol in selected
        }

        for future in as_completed(futures):
            try:
                _, result = future.result()
                if result:
                    results.append(result)
            except Exception as exc:
                _inc_stat(stats, stats_lock, "dropped_errors")
                logger.warning("FUTURE_ERROR | err=%s", exc)

    results.sort(key=lambda x: x["score"], reverse=True)
    stats["candidates_found"] = len(results)

    reasons_summary = " | ".join([
        f"no_candles_or_htf={stats['dropped_no_candles_or_htf']}",
        f"max_rsi={stats['dropped_max_rsi']}",
        f"no_engine={stats['dropped_no_active_engine']}",
        f"low_tech={stats['dropped_low_tech_precheck']}",
        f"min_score={stats['dropped_min_score']}",
        f"errors={stats['dropped_errors']}",
    ])
    logger.info("DIAGNOSTICS | %s", reasons_summary)

    return results, stats, reasons_summary


def main():
    started = time.time()
    logger.info("=" * 60)
    logger.info("%s STARTED", VERSION)
    logger.info("=" * 60)

    state = load_state(force_reload=True)

    sync_info = wait_for_candle_close(timeframe="1H")
    max_1h_close_ms = sync_info["closed_candle_close_ms"]
    logger.info(
        "CANDLE_SYNC | tf=1H | open_ms=%s | close_ms=%s",
        sync_info["closed_candle_open_ms"], max_1h_close_ms
    )

    outcomes_updated = update_tracked_outcomes(state, max_close_ms=max_1h_close_ms)

    results, diag_stats, reasons_summary = scan_symbols(state, max_1h_close_ms=max_1h_close_ms)

    sent_count = 0
    state_dirty = bool(outcomes_updated)

    for result in results:
        symbol = result["symbol"]
        candle_ts = result["candle_ts"]

        if is_already_sent(symbol, candle_ts, state=state):
            continue

        message = build_message(result)
        delivery = send_telegram(message)

        record_signal({
            "logged_at": datetime.now(timezone.utc).isoformat(),
            "symbol": symbol,
            "candle_ts": candle_ts,
            "engines": "+".join(result["engines"]),
            "structure_label": result.get("structure_label"),
            "score": result["score"],
            "quality": result["quality"],
            "pump_status": result["pump_status"],
            "price": result["price"],
            "stop": result["stop"],
            "tp1": result["tp1"],
            "tp2": result["tp2"],
            "rr_ratio": result.get("rr_ratio"),
            "rvol": result["rvol"],
            "rsi": result["rsi"],
            "htf_score": result["htf_score"],
            "pdh": result.get("pdh"),
            "pwh": result.get("pwh"),
            "pmh": result.get("pmh"),
            "pyh": result.get("pyh"),
            "valid_breakouts": "|".join(result.get("valid_breakouts") or []),
            "successful_retests": "|".join(result.get("successful_retests") or []),
            "nearest_support_dist_pct": result.get("nearest_support_dist_pct"),
            "nearest_resistance_dist_pct": result.get("nearest_resistance_dist_pct"),
            "oi_value": result.get("oi_value"),
            "oi_unit": result.get("oi_unit"),
            "oi_change_pct": result.get("oi_change_pct"),
            "oi_window_label": result.get("oi_window_label"),
            "funding": result.get("funding"),
            "spot_flow": result.get("spot_flow"),
            "swap_flow": result.get("swap_flow"),
            "flow_metric": result.get("flow_metric"),
            "reasons": " | ".join(result["reasons"]),
            "delivery": "sent" if delivery else "failed"
        })

        if delivery:
            mark_as_sent(symbol, candle_ts, state=state)
            register_signal_for_tracking(result, state)
            sent_count += 1
            state_dirty = True

        time.sleep(0.2)

    # ذخیره گزارش تشخیصی حتی در صورت صفر بودن کاندیداها
    record_diagnostics({
        "logged_at": datetime.now(timezone.utc).isoformat(),
        "candle_ts": sync_info["closed_candle_open_ms"],
        "total_instruments": diag_stats["total_instruments"],
        "selected_symbols": diag_stats["selected_symbols"],
        "candidates_found": len(results),
        "sent_count": sent_count,
        "dropped_no_candles_or_htf": diag_stats["dropped_no_candles_or_htf"],
        "dropped_max_rsi": diag_stats["dropped_max_rsi"],
        "dropped_no_active_engine": diag_stats["dropped_no_active_engine"],
        "dropped_low_tech_precheck": diag_stats["dropped_low_tech_precheck"],
        "dropped_min_score": diag_stats["dropped_min_score"],
        "dropped_errors": diag_stats["dropped_errors"],
        "reasons_summary": reasons_summary,
    })

    save_state(state)

    elapsed = time.time() - started
    logger.info("=" * 60)
    logger.info(
        "SCAN_COMPLETED | candidates=%d | sent=%d | state_dirty=%s | elapsed=%.1fs",
        len(results), sent_count, state_dirty, elapsed
    )
    logger.info("=" * 60)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("INTERRUPTED_BY_USER")
        sys.exit(0)
