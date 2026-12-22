import os
import re
import json
import time
import threading
from html import escape as html_escape
import logging
import requests
import numpy as np
import pandas as pd

from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================================================
# OKX HUNTER + FAKE BREAKOUT PRO V27.1
# OKX USDT PERPETUAL | UNIFIED V28 + BITPROFIT 1H SETUPS
# =========================================================

VERSION = "OKX HUNTER UNIFIED V28 + BITPROFIT 1H"
OKX_BASE = "https://www.okx.com"

HUNT_MODE = os.getenv("HUNT_MODE", "1").strip() == "1"
TV_PARITY_MODE = os.getenv("TV_PARITY_MODE", "1" if HUNT_MODE else "0").strip() == "1"
MATCH_INDICATOR_MODE = os.getenv("MATCH_INDICATOR_MODE", "1" if TV_PARITY_MODE else "0").strip() == "1"

# =========================================================
# DATA SETTINGS
# =========================================================

SCAN_TOP = int(os.getenv("SCAN_TOP", "400"))
OHLC_LIMIT = 300
DAILY_LIMIT = 120
MIN_CANDLES_1H = 220
MIN_CANDLES_4H = 220
MIN_AGE_DAYS = 60

MAX_WORKERS = 4
REQUEST_TIMEOUT = 15
TELEGRAM_RETRIES = 3

PRICE_GAP_LIMIT = float(os.getenv("PRICE_GAP_LIMIT", "0.20" if HUNT_MODE else "0.035"))
MIN_VOLUME_24H_USDT = float(os.getenv("MIN_VOLUME_24H_USDT", "0" if MATCH_INDICATOR_MODE else "3000000"))

# =========================================================
# SYMBOL EXCLUSIONS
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
    "US100", "DAX", "FTSE", "NIKKEI", "HSI"
}

def is_allowed_crypto_swap(inst_id):
    if not isinstance(inst_id, str): return False
    parts = inst_id.upper().split("-")
    if len(parts) != 3: return False
    base, quote, contract_type = parts
    if quote != "USDT" or contract_type != "SWAP": return False
    if base in EXCLUDED_NON_CRYPTO_BASES: return False
    return True

# =========================================================
# STRUCTURE SETTINGS
# =========================================================

SUPPORT_LENGTH = int(os.getenv("SUPPORT_LENGTH", "30"))
PIVOT_LENGTH = 5
SWEEP_LOOKBACK = 20
SWEEP_BARS = int(os.getenv("SWEEP_BARS", "10"))
RECENT_HL_BARS = 10
RECENT_BOS_BARS = 10
RECENT_COMPRESSION_BARS = 5

# =========================================================
# HUNTER SIGNAL THRESHOLDS
# =========================================================

HUNTER_BODY_ATR = float(os.getenv("HUNTER_BODY_ATR", "1.5"))
HUNTER_MAX_DIST = float(os.getenv("HUNTER_MAX_DIST", "5.0"))
HUNTER_MAX_RISE = float(os.getenv("HUNTER_MAX_RISE", "10.0"))
HUNTER_CLOSE_POS = float(os.getenv("HUNTER_CLOSE_POS", "0.70"))
HUNTER_RANGE_LOOKBACK = int(os.getenv("HUNTER_RANGE_LOOKBACK", "10"))
HUNTER_SQUEEZE_BARS = int(os.getenv("HUNTER_SQUEEZE_BARS", "10"))
HUNTER_NEED_TREND = os.getenv("HUNTER_NEED_TREND", "0").strip() == "1"

# =========================================================
# BTC / RELATIVE STRENGTH
# =========================================================

BTC_INST_ID = "BTC-USDT-SWAP"
RS_BARS = 24
RS_MIN = 3.0
BTC_BULLISH_BONUS_3 = 5
BTC_BULLISH_BONUS_2 = 2
BTC_NEUTRAL_BONUS_1 = 0
BTC_BEARISH_PENALTY = -10
RS_BONUS = 6
RS_BEARISH_BTC_EXTRA_BONUS = 3

# =========================================================
# RISK SETTINGS
# =========================================================

SL_ATR_MULT = float(os.getenv("SL_ATR_MULT", "1.5"))
MAX_SL_PCT = 0.08

ENTRY_MODE = os.getenv("ENTRY_MODE", "SIGNAL").strip().upper()
MSG_TP1_R = float(os.getenv("MSG_TP1_R", "1.5"))
MSG_TP2_R = float(os.getenv("MSG_TP2_R", "3.0"))
ENTRY_CANCEL_H = 6
EXIT_AFTER_FILL_H = 12
QG_WN_BLOCKED_SESSION = "NEW_YORK"
QG_WN_MIN_BTC_SCORE = 1
QG_WN_MIN_VOL_RATIO_PREV = 1.2
QG_WN_MIN_RS = 2.0
QG_RS_BLOCKED_SESSION = "LATE"
QG_RS_MIN_CLOSE_POS = 0.75
QG_RS_MIN_BODY_ATR = 0.35
QG_BF_MIN_BODY_ATR = 0.2
QG_STAR_MIN_BODY_ATR = 0.2
TP1_R = 1.5
TP2_R = float(os.getenv("TP2_R", "3.0"))

# =========================================================
# MODE SETTINGS
# =========================================================

if MATCH_INDICATOR_MODE or HUNT_MODE:
    STRONG_MIN_HTF = 1
    MIN_STRENGTH_TO_SEND = int(os.getenv("MIN_STRENGTH_TO_SEND", "0"))
else:
    STRONG_MIN_HTF = 2
    MIN_STRENGTH_TO_SEND = int(os.getenv("MIN_STRENGTH_TO_SEND", "45"))

# =========================================================
# LOG SETTINGS
# =========================================================

LOG_FILE = os.getenv("SIGNAL_LOG", "signals_log.csv")
DEDUPE_BY_CANDLE = True

SR_COLUMNS = ["sr_in_zone"] + [f"sr_{side}{k}_{f}" for side in ("res", "sup") for k in (1, 2) for f in ("dist_atr", "score", "touches")]
CHANNEL_COLUMNS = ["channel_type", "channel_slope_atr", "channel_width_atr"]
SR5_COLUMNS = ["sr5_in_zone", "sr5_res_dist_atr", "sr5_res_score", "sr5_sup_dist_atr", "sr5_sup_score"]
ICHI_META_COLUMNS = ["ichi_zone_ctx", "ichi_squeeze", "ichi_seq_n", "ichi_flip_k", "ichi_ext_atr", "ichi_struct_align"]
LOG_COLUMNS = [
    "logged_at", "symbol", "candle_ts", "signals", "price", "strength", "btc_score", "rs",
    "rvol", "adx", "rsi", "htf", "stop", "tp1", "tp2", "r1h", "r4h", "r24h", "mfe", "mae",
    "status", "delivery", "candle_time", "scan_lag_s", "tag", "inst_category"
]

OUT_COLUMNS = ["out_1h", "out_4h", "out_24h", "bars_to_hit"]
LOG_COLUMNS = LOG_COLUMNS + ["turnover_24h"] + OUT_COLUMNS + [
    "direction", "entry_type", "fill_bar", "div_type", "div_align", "ema_dist_atr", "bf_mode",
    "atr_pct", "body_atr", "chg_candle_pct", "chg_4h_pct", "chg_24h_pct", "upper_wick_atr",
    "lower_wick_atr", "wick_body_ratio", "close_pos", "prev_dir", "prev_body_atr",
    "dist_swing_hi_atr", "dist_swing_lo_atr", "btc_ret_1h", "adx_4h", "sweep_type", "sweep_age", "path24"
] + SR_COLUMNS + CHANNEL_COLUMNS + SR5_COLUMNS + ICHI_META_COLUMNS

# =========================================================
# LOGGING & TELEGRAM
# =========================================================

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("OKX_HUNTER_FB")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "PumpHunterOKX/27.1", "Accept": "application/json"})

WAIT_FOR_CANDLE_SEC = int(os.getenv("WAIT_FOR_CANDLE_SEC", "150"))
SCAN_REF_MS = None
SCAN_LAG_SEC = None
DAILY_BAR = os.getenv("DAILY_BAR", "1Dutc").strip() or "1Dutc"
OKX_BAR = {"1H": "1H", "4H": "4H", "1D": DAILY_BAR}
LOG_RETENTION_DAYS = int(os.getenv("LOG_RETENTION_DAYS", "30"))

STATS = Counter()
STATS_LOCK = threading.Lock()

def bump(reason, n=1):
    with STATS_LOCK: STATS[reason] += n

def scan_now_ts():
    if SCAN_REF_MS: return pd.Timestamp(int(SCAN_REF_MS), unit="ms", tz="UTC")
    return pd.Timestamp.now(tz="UTC")

TF_MS = {"1H": 3_600_000, "4H": 14_400_000, "1D": 86_400_000}

# =========================================================
# HELPERS & MARKET DATA
# =========================================================

def get_json(url, params=None, timeout=REQUEST_TIMEOUT, retries=3):
    for attempt in range(retries):
        try:
            response = SESSION.get(url, params=params, timeout=timeout)
            if response.status_code == 429:
                bump("rate_limited")
                time.sleep(1.5 * (attempt + 1))
                continue
            response.raise_for_status()
            data = response.json()
            if not isinstance(data, dict): return None
            if str(data.get("code", "0")) != "0":
                logger.warning("API ERROR | %s", data.get("msg", "Unknown"))
                return None
            return data
        except Exception as exc:
            if attempt == retries - 1: logger.warning("REQUEST ERROR | %s | %s", url, exc)
            else: time.sleep(0.5 * (attempt + 1))
    return None

def rows_from_response(data): return data.get("data", []) if data else []

def safe_float(value, default=0.0):
    try:
        result = float(value)
        return result if np.isfinite(result) else default
    except Exception: return default

def safe_bool(value):
    try: return bool(value) and not pd.isna(value)
    except Exception: return False

def utc_now_ms(): return int(time.time() * 1000)

def make_key(symbol, candle_ts, signals): return f"{symbol}|{int(candle_ts)}|{signals}"

INST_CATEGORY = {}
INST_CATEGORY_NAMES = {"1": "crypto", "3": "stock/ETF", "4": "commodity", "5": "forex", "6": "bond"}
def inst_category_name(symbol):
    raw = str(INST_CATEGORY.get(symbol, "") or "")
    return INST_CATEGORY_NAMES.get(raw, raw)

def get_okx_usdt_swaps():
    data = get_json(f"{OKX_BASE}/api/v5/public/instruments", {"instType": "SWAP"})
    symbols = []
    for item in rows_from_response(data):
        inst_id = item.get("instId", "")
        cat = str(item.get("instCategory", "") or "")
        if cat in ("3", "4", "5", "6"): continue
        if (inst_id.endswith("-USDT-SWAP") and item.get("settleCcy") == "USDT" and item.get("state") == "live" and is_allowed_crypto_swap(inst_id)):
            symbols.append(inst_id)
            INST_CATEGORY[inst_id] = str(item.get("instCategory", "") or "")
    return symbols

def get_okx_tickers():
    data = get_json(f"{OKX_BASE}/api/v5/market/tickers", {"instType": "SWAP"})
    result = {}
    for item in rows_from_response(data):
        inst_id = item.get("instId", "")
        if not is_allowed_crypto_swap(inst_id): continue
        price = safe_float(item.get("last"))
        volume_base = safe_float(item.get("volCcy24h"))
        open_24h = safe_float(item.get("open24h"))
        if price <= 0: continue
        change_24h = ((price / open_24h - 1) * 100) if open_24h > 0 else 0.0
        result[inst_id] = {"price": price, "change_24h": change_24h, "volume_24h": volume_base * price}
    return result

def select_top_symbols(symbols, tickers):
    candidates = [(s, tickers[s]["volume_24h"]) for s in symbols if s in tickers and tickers[s]["volume_24h"] >= MIN_VOLUME_24H_USDT]
    candidates.sort(key=lambda x: x[1], reverse=True)
    if SCAN_TOP > 0: candidates = candidates[:SCAN_TOP]
    return [x[0] for x in candidates]

def fetch_okx_candles(inst_id, timeframe, limit=OHLC_LIMIT, enforce_minimum=True):
    data = get_json(f"{OKX_BASE}/api/v5/market/candles", {"instId": inst_id, "bar": OKX_BAR.get(timeframe, timeframe), "limit": str(limit)})
    rows = rows_from_response(data)
    if not rows: return None
    now = SCAN_REF_MS if SCAN_REF_MS else utc_now_ms()
    duration = TF_MS[timeframe]
    parsed = []
    for row in rows:
        if len(row) < 9: continue
        timestamp = safe_float(row[0])
        if timestamp <= 0 or str(row[8]) != "1" or timestamp + duration > now: continue
        parsed.append({"timestamp": int(timestamp), "open": safe_float(row[1]), "high": safe_float(row[2]), "low": safe_float(row[3]), "close": safe_float(row[4]), "volume": safe_float(row[5])})
    if not parsed: return None
    df = pd.DataFrame(parsed).sort_values("timestamp").drop_duplicates("timestamp").reset_index(drop=True)
    minimums = {"1H": MIN_CANDLES_1H, "4H": MIN_CANDLES_4H, "1D": MIN_AGE_DAYS}
    if enforce_minimum and len(df) < minimums.get(timeframe, 50): return None
    return df if len(df) >= 30 else None

def candles_fresh(df, timeframe, ref_ms):
    if df is None or df.empty: return False
    if not ref_ms: return True
    duration = TF_MS[timeframe]
    age = int(ref_ms) - (int(df["timestamp"].iloc[-1]) + duration)
    return 0 <= age < duration

# =========================================================
# INDICATORS & STRUCTURE
# =========================================================

def ema(series, length): return series.ewm(span=length, adjust=False).mean()

def rma(series, length):
    source = pd.Series(series, index=series.index, dtype=float)
    result = pd.Series(np.nan, index=source.index, dtype=float)
    seed = source.rolling(length, min_periods=length).mean()
    valid = np.flatnonzero(seed.notna().to_numpy())
    if len(valid) == 0: return result
    first = int(valid[0])
    result.iloc[first] = seed.iloc[first]
    for i in range(first + 1, len(source)):
        current, previous = source.iloc[i], result.iloc[i - 1]
        if not np.isfinite(previous): continue
        result.iloc[i] = previous if not np.isfinite(current) else previous + (current - previous) / length
    return result

def calculate_rsi(series, length=14):
    delta = series.diff()
    avg_gain, avg_loss = rma(delta.clip(lower=0), length), rma(-delta.clip(upper=0), length)
    result = pd.Series(50.0, index=series.index)
    normal = (avg_gain > 0) & (avg_loss > 0)
    result.loc[normal] = 100 - 100 / (1 + avg_gain.loc[normal] / avg_loss.loc[normal])
    result.loc[(avg_gain > 0) & (avg_loss == 0)] = 100
    result.loc[(avg_gain == 0) & (avg_loss > 0)] = 0
    return result.fillna(50)

def calculate_atr(df, length=14):
    pc = df["close"].shift(1)
    tr = pd.concat([df["high"] - df["low"], (df["high"] - pc).abs(), (df["low"] - pc).abs()], axis=1).max(axis=1)
    return rma(tr, length)

def calculate_dmi(df, length=14):
    up, dn = df["high"].diff(), -df["low"].diff()
    pdm = pd.Series(np.where((up > dn) & (up > 0), up, 0.0), index=df.index, dtype=float)
    mdm = pd.Series(np.where((dn > up) & (dn > 0), dn, 0.0), index=df.index, dtype=float)
    pdm.iloc[0] = mdm.iloc[0] = np.nan
    atr_v = calculate_atr(df, length).replace(0, np.nan)
    pdi, mdi = 100 * rma(pdm, length) / atr_v, 100 * rma(mdm, length) / atr_v
    dx = 100 * (pdi - mdi).abs() / (pdi + mdi).replace(0, np.nan)
    return rma(dx, length), pdi, mdi

def add_indicators(df):
    df = df.copy()
    close, high, low, volume = df["close"], df["high"], df["low"], df["volume"]
    df["ema20"], df["ema50"], df["ema200"] = ema(close, 20), ema(close, 50), ema(close, 200)
    df["rsi"], df["atr"] = calculate_rsi(close, 14), calculate_atr(df, 14)
    adx, pdi, mdi = calculate_dmi(df, 14)
    df["adx"], df["plus_di"], df["minus_di"] = adx, pdi, mdi
    df["di_bullish"] = (pdi > mdi).fillna(False)
    df["vol_ma20"] = volume.rolling(20, min_periods=20).mean()
    df["rvol"] = (volume / df["vol_ma20"].replace(0, np.nan)).fillna(0)
    df["support"] = low.rolling(SUPPORT_LENGTH, min_periods=SUPPORT_LENGTH).min()
    bb_mid = close.rolling(20).mean()
    bb_std = close.rolling(20).std(ddof=0)
    df["bb_width"] = 4 * bb_std / bb_mid.replace(0, np.nan)
    df["compression"] = ((df["atr"] < df["atr"].rolling(20).mean() * 0.95) | (df["bb_width"] < df["bb_width"].rolling(20).mean() * 0.85)).fillna(False)
    rng = (high - low).replace(0, np.nan)
    df["close_position"] = ((close - low) / rng).fillna(0.5)
    df["bullish"] = close > df["open"]
    return df.replace([np.inf, -np.inf], np.nan)

def calculate_weekly_display_status(df_1d):
    try:
        if df_1d is None or len(df_1d) < 60: return False
        work = df_1d.copy()
        work.index = pd.to_datetime(work["timestamp"], unit="ms", utc=True)
        weekly = work.resample("W-SUN").agg({"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}).dropna()
        current_week_label = pd.Series([0], index=[scan_now_ts()]).resample("W-SUN").max().index[-1]
        weekly = weekly[weekly.index < current_week_label]
        if len(weekly) < 10: return False
        weekly["ema10"] = ema(weekly["close"], 10)
        return bool(weekly["close"].iloc[-1] > weekly["ema10"].iloc[-1] > 0)
    except Exception: return False

def add_structure(df):
    df = df.copy()
    n, length = len(df), PIVOT_LENGTH
    window = 2 * length + 1
    high, low, open_arr, close_arr = (df[k].to_numpy() for k in ("high", "low", "open", "close"))
    roll_max, roll_min = df["high"].rolling(window).max().to_numpy(), df["low"].rolling(window).min().to_numpy()
    last_ph, last_pl = np.full(n, np.nan), np.full(n, np.nan)
    hl_event = np.zeros(n, dtype=bool)
    cur_ph = cur_pl = np.nan
    for i in range(n):
        center = i - length
        if center >= length and np.isfinite(roll_max[i]):
            if high[center] == roll_max[i]: cur_ph = high[center]
            if low[center] == roll_min[i]:
                if np.isfinite(cur_pl) and low[center] > cur_pl: hl_event[i] = True
                cur_pl = low[center]
        last_ph[i], last_pl[i] = cur_ph, cur_pl
    lph = pd.Series(last_ph, index=df.index)
    df["bos"] = ((df["close"] > lph.shift(1)) & (df["close"].shift(1) <= lph.shift(2))).fillna(False)
    df["higher_low"] = hl_event
    ref_low = df["low"].shift(1).rolling(SWEEP_LOOKBACK).min().to_numpy()
    sweep_arr = np.zeros(n, dtype=bool)
    last_sweep_idx, sweep_low_arr = np.full(n, -1, dtype=int), np.full(n, np.nan, dtype=float)
    cur_sweep_idx, cur_sweep_low = -1, np.nan
    for i in range(n):
        if np.isfinite(ref_low[i]) and low[i] < ref_low[i] and close_arr[i] > ref_low[i] and close_arr[i] > open_arr[i]:
            sweep_arr[i] = True
            cur_sweep_idx, cur_sweep_low = i, low[i]
        last_sweep_idx[i], sweep_low_arr[i] = cur_sweep_idx, cur_sweep_low
    df["sweep"], df["last_sweep_idx"], df["sweep_low"], df["last_pl"] = sweep_arr, last_sweep_idx, sweep_low_arr, last_pl
    for col, bars, out in (("sweep", SWEEP_BARS, "recent_sweep"), ("higher_low", RECENT_HL_BARS, "recent_higher_low"), ("bos", RECENT_BOS_BARS, "recent_bos"), ("compression", RECENT_COMPRESSION_BARS, "recent_compression")):
        df[out] = df[col].astype(float).rolling(bars, min_periods=1).max().fillna(0).astype(bool)
    return df

def _pine_rma(x, n):
    out = np.full(len(x), np.nan)
    if len(x) < n: return out
    out[n - 1] = np.nanmean(x[:n])
    for i in range(n, len(x)):
        out[i] = (out[i - 1] * (n - 1) + x[i]) / n
    return out

def _bp_t3ma(series, length, vfactor):
    s = pd.Series(series, dtype=float)
    e1, e2, e3 = ema(s, length), ema(ema(s, length), length), ema(ema(ema(s, length), length), length)
    e4, e5, e6 = ema(e3, length), ema(e4, length), ema(e5, length)
    b = float(vfactor)
    c1, c2 = -b**3, 3 * b**2 + 3 * b**3
    c3, c4 = -6 * b**2 - 3 * b - 3 * b**3, 1 + 3 * b + b**3 + 3 * b**2
    return (c1 * e6 + c2 * e5 + c3 * e4 + c4 * e3).to_numpy(dtype=float)

def _bp_superichi_line(df, length, mult_val):
    high, low, close = (df[k].to_numpy(dtype=float) for k in ("high", "low", "close"))
    n = len(df)
    pc = np.r_[close[0], close[:-1]]
    tr = np.maximum(high - low, np.maximum(np.abs(high - pc), np.abs(low - pc))); tr[0] = high[0] - low[0]
    atr = _pine_rma(tr, length)
    out = np.full(n, np.nan)
    upper = lower = max_v = min_v = spt_prev = np.nan
    os_val = 0
    for i in range(n):
        a = atr[i] if np.isfinite(atr[i]) else (high[i] - low[i])
        hl2 = 0.5 * (high[i] + low[i])
        up, dn = hl2 + a * mult_val, hl2 - a * mult_val
        if i == 0 or not np.isfinite(upper):
            upper, lower, max_v, min_v, os_val, spt = up, dn, close[i], close[i], 0, up
        else:
            upper = min(up, upper) if close[i - 1] < upper else up
            lower = max(dn, lower) if close[i - 1] > lower else dn
            if close[i] > upper: os_val = 1
            elif close[i] < lower: os_val = 0
            spt = lower if os_val == 1 else upper
            ref_prev = spt_prev if np.isfinite(spt_prev) else spt
            crossed = (close[i] > spt and close[i - 1] <= ref_prev) or (close[i] < spt and close[i - 1] >= ref_prev)
            max_v = max(close[i], max_v) if (crossed or os_val == 1) else spt
            min_v = min(close[i], min_v) if (crossed or os_val == 0) else spt
        spt_prev = spt
        out[i] = 0.5 * (max_v + min_v)
    return out

def _ichi_v4_blocks(o, h, l, c, sens_pct=0.30):
    bull, bear = [], []
    created_bear = created_bull = False
    cross_idx = None
    for i in range(5, len(c)):
        pc = (o[i] - o[i - 4]) / o[i - 4] * 100.0 if o[i - 4] != 0 else 0.0
        pc_prev = (o[i - 1] - o[i - 5]) / o[i - 5] * 100.0 if o[i - 5] != 0 else 0.0
        prev_idx = cross_idx
        if pc < -sens_pct and pc_prev >= -sens_pct: created_bear, cross_idx = True, i
        if pc > sens_pct and pc_prev <= sens_pct: created_bull, cross_idx = True, i
        fire = prev_idx is None or cross_idx - prev_idx > 5
        for created, green, store in ((created_bear, True, bear), (created_bull, False, bull)):
            if created and fire:
                for k in range(4, 16):
                    if i - k >= 0 and ((c[i - k] > o[i - k]) if green else (c[i - k] < o[i - k])):
                        store.append((float(l[i - k]), float(h[i - k]))); break
        bear = [b for b in bear if not (c[i - 1] > b[1])]
        bull = [b for b in bull if not (c[i - 1] < b[0])]
    return bull, bear

# =========================================================
# ICHI COLLECTOR / SHADOW LOGGING (NEW)
# =========================================================

ICHI_ENABLED = os.getenv("ICHI_1H_ENABLED", "1").strip() == "1"
ICHI_SHADOW_LOG_ENABLED = os.getenv("ICHI_SHADOW_LOG_ENABLED", "1").strip() == "1"
ICHI_SEND_TELEGRAM = os.getenv("ICHI_SEND_TELEGRAM", "0").strip() == "1"
ICHI_TENKAN = int(os.getenv("ICHI_TENKAN", "12"))
ICHI_SWING_BARS = int(os.getenv("ICHI_SWING_BARS", "24"))
ICHI_PRE_BARS = int(os.getenv("ICHI_PRE_BARS", "48"))
ICHI_MIN_MOVE_ATR = float(os.getenv("ICHI_MIN_MOVE_ATR", "3.0"))
ICHI_MIN_RANGE_ATR = float(os.getenv("ICHI_MIN_RANGE_ATR", "5.0"))
ICHI_OPP_BARS = int(os.getenv("ICHI_OPP_BARS", "12"))
ICHI_STOP_BUF_ATR = float(os.getenv("ICHI_STOP_BUF_ATR", "0.30"))
ICHI_MIN_ROOM_R = float(os.getenv("ICHI_MIN_ROOM_R", "1.0"))
ICHI_TP_BUF_ATR = float(os.getenv("ICHI_TP_BUF_ATR", "0.10"))

def compute_ichi_meta(df_1h, direction, tenkan, kijun):
    meta = {k: "" for k in ICHI_META_COLUMNS}
    try:
        if df_1h is None or len(df_1h) < 60: return meta
        d = df_1h.reset_index(drop=True)
        c, atr_arr = d["close"].to_numpy(dtype=float), d["atr"].to_numpy(dtype=float)
        last = len(d) - 1
        price, atr = float(c[last]), float(atr_arr[last])
        if not (price > 0 and np.isfinite(atr) and atr > 0): return meta

        # 1. Zone context from ranked S/R
        zones = sr_find_zones(d)
        zone_ctx = "MID_RANGE"
        for z in zones:
            if z["low"] <= price <= z["high"]:
                zone_ctx = "AT_SUPPORT" if z["type"] == "SUPPORT" else "AT_RESIST"
                break
        if zone_ctx == "MID_RANGE" and zones:
            near_res = [z for z in zones if z["type"] == "RESISTANCE" and 0 <= (z["low"] - price) / atr <= 1.2]
            near_sup = [z for z in zones if z["type"] == "SUPPORT" and 0 <= (price - z["high"]) / atr <= 1.2]
            if near_res and not near_sup: zone_ctx = "NEAR_RESIST"
            elif near_sup and not near_res: zone_ctx = "NEAR_SUPPORT"
        meta["ichi_zone_ctx"] = zone_ctx

        # 2. Squeeze flag
        comp = d["compression"].to_numpy(dtype=bool) if "compression" in d.columns else np.zeros(len(d), dtype=bool)
        meta["ichi_squeeze"] = int(bool(comp[-5:].any()))

        # 3. Sequence count & flip count in last 24 bars
        is_long = direction == "LONG"
        seq_n = flip_k = 0
        for i in range(max(1, last - 24), last + 1):
            up = tenkan[i - 1] <= kijun[i - 1] and tenkan[i] > kijun[i]
            dn = tenkan[i - 1] >= kijun[i - 1] and tenkan[i] < kijun[i]
            if up or dn:
                flip_k += 1
                if (is_long and up) or ((not is_long) and dn):
                    seq_n += 1
        meta["ichi_seq_n"], meta["ichi_flip_k"] = seq_n, flip_k

        # 4. Extension in ATR from EMA20
        ema20 = float(d["ema20"].iloc[-1]) if "ema20" in d.columns else price
        meta["ichi_ext_atr"] = round((price - ema20) / atr, 2)

        # 5. Structure alignment (HH/HL vs LH/LL)
        ema50 = float(d["ema50"].iloc[-1]) if "ema50" in d.columns else price
        trend_up = price > ema50
        meta["ichi_struct_align"] = "ALIGN" if (trend_up == is_long) else "COUNTER"
    except Exception as exc:
        logger.warning("ICHI META ERROR | %s", exc)
    return meta

def detect_ichi_1h_setups(df_1h):
    out = {}
    if not ICHI_ENABLED or df_1h is None or len(df_1h) < 120: return out
    try:
        d = df_1h.reset_index(drop=True)
        h, l, c, atr_arr, o = (d[k].to_numpy(dtype=float) for k in ("high", "low", "close", "atr", "open"))
        last = len(d) - 1
        price, atr = float(c[last]), float(atr_arr[last])
        if not (price > 0 and np.isfinite(atr) and atr > 0): return out
        tenkan, kijun = _bp_superichi_line(d, ICHI_TENKAN, 2.0), _bp_superichi_line(d, 26, 4.0)
        cross_up = lambda i: bool(tenkan[i - 1] <= kijun[i - 1] and tenkan[i] > kijun[i])
        cross_dn = lambda i: bool(tenkan[i - 1] >= kijun[i - 1] and tenkan[i] < kijun[i])
        is_long, is_short = cross_up(last), cross_dn(last)
        if not (is_long or is_short): return out
        opp = cross_dn if is_long else cross_up
        if any(opp(i) for i in range(last - ICHI_OPP_BARS, last)): return out
        fast, slow = _bp_t3ma(c, 6, 0.6), _bp_t3ma(c, 5, 0.5)
        sign = 1.0 if is_long else -1.0
        if not all(sign * (x[last] - x[last - 1]) > 0 and sign * (x[last - 1] - x[last - 2]) > 0 for x in (fast, slow)): return out
        if np.max(h[last - 47:last + 1]) - np.min(l[last - 47:last + 1]) < ICHI_MIN_RANGE_ATR * atr: return out
        start = last - ICHI_SWING_BARS + 1
        if is_long:
            j = start + int(np.argmin(l[start:last + 1])); swing = float(l[j])
            move = float(np.max(h[max(0, j - ICHI_PRE_BARS):j + 1])) - swing
        else:
            j = start + int(np.argmax(h[start:last + 1])); swing = float(h[j])
            move = swing - float(np.min(l[max(0, j - ICHI_PRE_BARS):j + 1]))
        if j > last - 2 or move < ICHI_MIN_MOVE_ATR * atr: return out
        stop_real = swing - sign * ICHI_STOP_BUF_ATR * atr
        bull_blocks, bear_blocks = _ichi_v4_blocks(o, h, l, c)
        behind, ahead_boxes = (bull_blocks, bear_blocks) if is_long else (bear_blocks, bull_blocks)
        moved = True
        while moved:
            moved = False
            for lo_, hi_ in behind:
                if lo_ <= stop_real <= hi_:
                    stop_real = (lo_ - ICHI_STOP_BUF_ATR * atr) if is_long else (hi_ + ICHI_STOP_BUF_ATR * atr)
                    moved = True
        risk = sign * (price - stop_real)
        if not (stop_real > 0 and risk > 0 and (risk / price) <= MAX_SL_PCT): return out
        dists = [max(sign * ((lo_ if is_long else hi_) - price), 0.0) for lo_, hi_ in ahead_boxes if sign * ((hi_ if is_long else lo_) - price) >= 0]
        room = min(dists) if dists else None
        if room is not None and room < ICHI_MIN_ROOM_R * risk: return out
        d1 = room - ICHI_TP_BUF_ATR * atr if room is not None and room <= 3.0 * risk else 1.5 * risk
        if d1 <= 0: return out
        tp1_real, tp2_real = price + sign * float(d1), price + sign * max(3.0 * risk, float(d1) + risk)
        if tp2_real <= 0: return out
        meta = compute_ichi_meta(d, "LONG" if is_long else "SHORT", tenkan, kijun)
        detail = f"ICHI 1H {'LONG' if is_long else 'SHORT'} | {meta['ichi_zone_ctx']} | {meta['ichi_struct_align']} | seq={meta['ichi_seq_n']}"
        if is_long:
            out["ICHI_LONG_1H"] = {"direct": True, "entry": price, "stop": float(stop_real), "tp1": float(tp1_real), "tp2": float(tp2_real), "detail": detail, "ichi_meta": meta}
        else:
            out["ICHI_SHORT_1H"] = {"direct": True, "entry": price, "stop": float(2 * price - stop_real), "tp1": float(2 * price - tp1_real), "tp2": float(2 * price - tp2_real), "limit": False, "real": {"entry": price, "stop": float(stop_real), "tp1": float(tp1_real), "tp2": float(tp2_real)}, "detail": detail, "ichi_meta": meta}
    except Exception as exc:
        logger.warning("ICHI 1H SETUPS ERROR: %s", exc)
    return out

# FLASH / ARROW LOGGING — OFF BY DEFAULT
ARROW_LOG_ENABLED = os.getenv("ARROW_LOG_ENABLED", "0").strip() == "1"

def detect_live_arrow(df_1h, h_smooth=8.0, mult=3.0):
    if not ARROW_LOG_ENABLED or df_1h is None or len(df_1h) < 250: return None
    src = df_1h["close"].to_numpy(dtype=float)[-500:][::-1]
    n = len(src)
    idx = np.arange(n, dtype=float)
    k = np.exp(-((idx[:, None] - idx[None, :]) ** 2) / (2.0 * h_smooth * h_smooth))
    y = (k @ src) / k.sum(axis=1)
    sae = float(np.abs(src - y).sum()) / (n - 1) * mult
    if src[0] < y[0] - sae and src[1] > y[0] - sae: return "ARROW_LONG"
    if src[0] > y[0] + sae and src[1] < y[0] + sae: return "ARROW_SHORT"
    return None

def log_live_arrow(symbol, result):
    if not ARROW_LOG_ENABLED: return False
    return False

def log_ichi_shadow(symbol, result):
    if not ICHI_SHADOW_LOG_ENABLED: return 0
    raw_ichi = {k: v for k, v in (result.get("_ichi_raw") or {}).items()}
    if not raw_ichi: return 0
    logged = 0
    for name, det in raw_ichi.items():
        is_sh = name.endswith("SHORT_1H")
        rl = det.get("real") if is_sh else None
        entry = float(rl["entry"] if rl else det["entry"])
        stop = float(rl["stop"] if rl else det["stop"])
        tp1 = float(rl["tp1"] if rl else det["tp1"])
        tp2 = float(rl["tp2"] if rl else det["tp2"])
        r = dict(result)
        r.update({
            "signals": [name],
            "new_setups": {name: det},
            "plans": {name: det},
            "strength": 0,
            "price": entry,
            "entry_type": "",
            "stop_loss": stop,
            "target_1": tp1,
            "target_2": tp2,
            "_ichi_meta": det.get("ichi_meta") or {},
        })
        upsert_log(symbol, r, delivery="logonly")
        logged += 1
    return logged
