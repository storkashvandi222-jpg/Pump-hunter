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
LOG_COLUMNS = LOG_COLUMNS + ["turnover_24h"] + OUT_COLUMNS + ["direction", "entry_type", "fill_bar", "div_type", "div_align", "ema_dist_atr", "bf_mode", "atr_pct", "body_atr", "chg_candle_pct", "chg_4h_pct", "chg_24h_pct", "upper_wick_atr", "lower_wick_atr", "wick_body_ratio", "close_pos", "prev_dir", "prev_body_atr", "dist_swing_hi_atr", "dist_swing_lo_atr", "btc_ret_1h", "adx_4h", "sweep_type", "sweep_age", "path24"] + SR_COLUMNS + CHANNEL_COLUMNS + SR5_COLUMNS + ICHI_META_COLUMNS

# =========================================================
# LOGGING
# =========================================================

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("OKX_HUNTER_FB")

# =========================================================
# TELEGRAM
# =========================================================

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

# =========================================================
# HTTP SESSION
# =========================================================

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
# HELPERS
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

# =========================================================
# OKX MARKET DATA
# =========================================================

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
        if cat in ("3", "4", "5", "6"):
            continue
        if (inst_id.endswith("-USDT-SWAP") and item.get("settleCcy") == "USDT" and item.get("state") == "live" and is_allowed_crypto_swap(inst_id)):
            symbols.append(inst_id)
            INST_CATEGORY[inst_id] = str(item.get("instCategory", "") or "")
    logger.info("INSTRUMENT CATEGORIES: %s", dict(Counter(INST_CATEGORY.values())))
    logger.info("ACTIVE CRYPTO USDT SWAPS: %s", len(symbols))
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
    logger.info("CRYPTO OKX TICKERS: %s", len(result))
    return result

def select_top_symbols(symbols, tickers):
    candidates = []
    for symbol in symbols:
        ticker = tickers.get(symbol)
        if not ticker: continue
        volume = ticker["volume_24h"]
        if volume < MIN_VOLUME_24H_USDT: continue
        candidates.append((symbol, volume))
    candidates.sort(key=lambda x: x[1], reverse=True)
    if SCAN_TOP > 0: candidates = candidates[:SCAN_TOP]
    selected = [x[0] for x in candidates]
    logger.info("SELECTED SYMBOLS: %s", len(selected))
    return selected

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
        if timestamp <= 0: continue
        if str(row[8]) != "1": continue
        if timestamp + duration > now: continue
        parsed.append({"timestamp": int(timestamp), "open": safe_float(row[1]), "high": safe_float(row[2]), "low": safe_float(row[3]), "close": safe_float(row[4]), "volume": safe_float(row[5])})
    if not parsed: return None
    df = pd.DataFrame(parsed).sort_values("timestamp").drop_duplicates("timestamp").reset_index(drop=True)
    minimums = {"1H": MIN_CANDLES_1H, "4H": MIN_CANDLES_4H, "1D": MIN_AGE_DAYS}
    if enforce_minimum and len(df) < minimums.get(timeframe, 50): return None
    if len(df) < 30: return None
    return df

def candles_fresh(df, timeframe, ref_ms):
    if df is None or df.empty: return False
    if not ref_ms: return True
    duration = TF_MS[timeframe]
    last_close = int(df["timestamp"].iloc[-1]) + duration
    age = int(ref_ms) - last_close
    return 0 <= age < duration

# =========================================================
# INDICATORS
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
        current = source.iloc[i]
        previous = result.iloc[i - 1]
        if not np.isfinite(previous): continue
        if not np.isfinite(current): result.iloc[i] = previous
        else: result.iloc[i] = previous + (current - previous) / length
    return result

def calculate_rsi(series, length=14):
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = rma(gain, length)
    avg_loss = rma(loss, length)
    result = pd.Series(50.0, index=series.index)
    rs = avg_gain / avg_loss.replace(0, np.nan)
    normal = (avg_gain > 0) & (avg_loss > 0)
    result.loc[normal] = 100 - 100 / (1 + rs.loc[normal])
    result.loc[(avg_gain > 0) & (avg_loss == 0)] = 100
    result.loc[(avg_gain == 0) & (avg_loss > 0)] = 0
    result.loc[(avg_gain == 0) & (avg_loss == 0)] = 50
    return result.fillna(50)

def calculate_atr(df, length=14):
    previous_close = df["close"].shift(1)
    tr = pd.concat([df["high"] - df["low"], (df["high"] - previous_close).abs(), (df["low"] - previous_close).abs()], axis=1).max(axis=1)
    return rma(tr, length)

def calculate_dmi(df, length=14):
    up_move = df["high"].diff()
    down_move = -df["low"].diff()
    plus_values = np.where((up_move > down_move) & (up_move > 0), up_move, 0.0)
    minus_values = np.where((down_move > up_move) & (down_move > 0), down_move, 0.0)
    plus_dm = pd.Series(plus_values, index=df.index, dtype=float)
    minus_dm = pd.Series(minus_values, index=df.index, dtype=float)
    plus_dm.iloc[0] = np.nan
    minus_dm.iloc[0] = np.nan
    atr_value = calculate_atr(df, length).replace(0, np.nan)
    plus_smoothed = rma(plus_dm, length)
    minus_smoothed = rma(minus_dm, length)
    plus_di = 100 * plus_smoothed / atr_value
    minus_di = 100 * minus_smoothed / atr_value
    denominator = (plus_di + minus_di).replace(0, np.nan)
    dx = 100 * (plus_di - minus_di).abs() / denominator
    adx = rma(dx, length)
    return adx, plus_di, minus_di

def add_indicators(df):
    df = df.copy()
    close, high, low, volume = df["close"], df["high"], df["low"], df["volume"]
    df["ema20"] = ema(close, 20)
    df["ema50"] = ema(close, 50)
    df["ema200"] = ema(close, 200)
    df["rsi"] = calculate_rsi(close, 14)
    df["atr"] = calculate_atr(df, 14)
    adx, plus_di, minus_di = calculate_dmi(df, 14)
    df["adx"], df["plus_di"], df["minus_di"] = adx, plus_di, minus_di
    df["di_bullish"] = (df["plus_di"] > df["minus_di"]).fillna(False)
    df["vol_ma20"] = volume.rolling(20, min_periods=20).mean()
    df["rvol"] = (volume / df["vol_ma20"].replace(0, np.nan)).fillna(0)
    df["support"] = low.rolling(SUPPORT_LENGTH, min_periods=SUPPORT_LENGTH).min()
    bb_mid = close.rolling(20).mean()
    bb_std = close.rolling(20).std(ddof=0)
    df["bb_width"] = 4 * bb_std / bb_mid.replace(0, np.nan)
    atr_avg = df["atr"].rolling(20).mean()
    bb_avg = df["bb_width"].rolling(20).mean()
    df["compression"] = ((df["atr"] < atr_avg * 0.95) | (df["bb_width"] < bb_avg * 0.85)).fillna(False)
    candle_range = (high - low).replace(0, np.nan)
    df["close_position"] = ((close - low) / candle_range).fillna(0.5)
    df["bullish"] = close > df["open"]
    return df.replace([np.inf, -np.inf], np.nan)

# =========================================================
# WEEKLY DISPLAY STATUS
# =========================================================

def calculate_weekly_display_status(df_1d):
    try:
        if df_1d is None or len(df_1d) < 60: return False
        work = df_1d.copy()
        work.index = pd.to_datetime(work["timestamp"], unit="ms", utc=True)
        weekly = work.resample("W-SUN").agg({"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}).dropna()
        now = scan_now_ts()
        current_week_label = pd.Series([0], index=[now]).resample("W-SUN").max().index[-1]
        weekly = weekly[weekly.index < current_week_label]
        if len(weekly) < 10: return False
        weekly["ema10"] = ema(weekly["close"], 10)
        last_close = safe_float(weekly["close"].iloc[-1])
        last_ema = safe_float(weekly["ema10"].iloc[-1])
        return bool(last_close > 0 and last_ema > 0 and last_close > last_ema)
    except Exception as exc:
        logger.warning("WEEKLY DISPLAY ERROR: %s", exc)
        return False

# =========================================================
# MARKET STRUCTURE
# =========================================================

def add_structure(df):
    df = df.copy()
    n = len(df)
    length = PIVOT_LENGTH
    window = 2 * length + 1
    high, low, open_arr, close_arr = df["high"].to_numpy(), df["low"].to_numpy(), df["open"].to_numpy(), df["close"].to_numpy()
    roll_max = df["high"].rolling(window).max().to_numpy()
    roll_min = df["low"].rolling(window).min().to_numpy()
    last_ph, last_pl = np.full(n, np.nan), np.full(n, np.nan)
    hl_event = np.zeros(n, dtype=bool)
    cur_ph, cur_pl = np.nan, np.nan
    for i in range(n):
        center = i - length
        if center >= length and np.isfinite(roll_max[i]):
            if high[center] == roll_max[i]: cur_ph = high[center]
            if low[center] == roll_min[i]:
                if np.isfinite(cur_pl) and low[center] > cur_pl: hl_event[i] = True
                cur_pl = low[center]
        last_ph[i], last_pl[i] = cur_ph, cur_pl
    lph = pd.Series(last_ph, index=df.index)
    known_resistance = lph.shift(1)
    previous_resistance = known_resistance.shift(1)
    df["bos"] = ((df["close"] > known_resistance) & (df["close"].shift(1) <= previous_resistance)).fillna(False)
    df["higher_low"] = hl_event
    ref_low = df["low"].shift(1).rolling(SWEEP_LOOKBACK).min().to_numpy()
    sweep_arr = np.zeros(n, dtype=bool)
    last_sweep_idx = np.full(n, -1, dtype=int)
    sweep_low_arr = np.full(n, np.nan, dtype=float)
    cur_sweep_idx, cur_sweep_low = -1, np.nan
    for i in range(n):
        if np.isfinite(ref_low[i]) and low[i] < ref_low[i] and close_arr[i] > ref_low[i] and close_arr[i] > open_arr[i]:
            sweep_arr[i] = True
            cur_sweep_idx, cur_sweep_low = i, low[i]
        last_sweep_idx[i], sweep_low_arr[i] = cur_sweep_idx, cur_sweep_low
    df["sweep"] = sweep_arr
    df["last_sweep_idx"] = last_sweep_idx
    df["sweep_low"] = sweep_low_arr
    df["last_pl"] = last_pl
    def recent(column, bars):
        return df[column].astype(float).rolling(bars, min_periods=1).max().fillna(0).astype(bool)
    df["recent_sweep"] = recent("sweep", SWEEP_BARS)
    df["recent_higher_low"] = recent("higher_low", RECENT_HL_BARS)
    df["recent_bos"] = recent("bos", RECENT_BOS_BARS)
    df["recent_compression"] = recent("compression", RECENT_COMPRESSION_BARS)
    return df

# =========================================================
# PERIOD HIGHS
# =========================================================

def previous_period_high(df_1d, rule="W"):
    if df_1d is None or len(df_1d) < 5: return np.nan
    try:
        work = df_1d.copy()
        work.index = pd.to_datetime(work["timestamp"], unit="ms", utc=True)
        grouped = work["high"].resample(rule).max().dropna()
        now = scan_now_ts()
        current_label = pd.Series([0], index=[now]).resample(rule).max().index[-1]
        previous = grouped[grouped.index < current_label]
        if previous.empty: return np.nan
        return safe_float(previous.iloc[-1], np.nan)
    except Exception: return np.nan

def detect_resistance_status(price, high, low, df_1d):
    prev_day_high = safe_float(df_1d["high"].iloc[-2], np.nan) if df_1d is not None and len(df_1d) >= 2 else np.nan
    prev_week_high, prev_month_high, prev_year_high = previous_period_high(df_1d, "W"), previous_period_high(df_1d, "MS"), previous_period_high(df_1d, "YS")
    def near_level(lvl): return np.isfinite(lvl) and lvl > 0 and high >= lvl * 0.999 and low <= lvl * 1.001
    if near_level(prev_year_high): status, code = "Year", " Y"
    elif near_level(prev_month_high): status, code = "Month", " M"
    elif near_level(prev_week_high): status, code = "Week", " W"
    elif near_level(prev_day_high): status, code = "Day", " D"
    else: status, code = "NO", ""
    return status, code, prev_day_high, prev_week_high, prev_month_high

# =========================================================
# BTC REGIME
# =========================================================

def calculate_btc_regime():
    df_1h = fetch_okx_candles(BTC_INST_ID, "1H", 230, False)
    df_4h = fetch_okx_candles(BTC_INST_ID, "4H", 230, False)
    df_1d = fetch_okx_candles(BTC_INST_ID, "1D", 70, False)
    if df_1h is None or df_4h is None or df_1d is None: raise RuntimeError("BTC DATA UNAVAILABLE")
    if len(df_1h) < 205 or len(df_4h) < 205 or len(df_1d) < 55: raise RuntimeError("BTC HISTORY INSUFFICIENT")
    df_1h, df_4h, df_1d = add_indicators(df_1h), add_indicators(df_4h), add_indicators(df_1d)
    bull_1h = df_1h["close"].iloc[-1] > df_1h["ema50"].iloc[-1]
    bull_4h = df_4h["close"].iloc[-1] > df_4h["ema50"].iloc[-1]
    bull_1d = df_1d["close"].iloc[-1] > df_1d["ema50"].iloc[-1]
    score = int(bull_1h) + int(bull_4h) + int(bull_1d)
    regime = {3: "BULLISH", 2: "MIXED-BULLISH", 1: "WEAK", 0: "BEARISH"}[score]
    close_series = pd.Series(df_1h["close"].to_numpy(), index=df_1h["timestamp"].to_numpy())
    logger.info("BTC REGIME | %s | %s/3", regime, score)
    return {"score": score, "regime": regime, "bull_1h": bool(bull_1h), "bull_4h": bool(bull_4h), "bull_1d": bool(bull_1d), "close_series": close_series}

def unavailable_btc_context():
    return {"score": 0, "regime": "UNAVAILABLE", "bull_1h": False, "bull_4h": False, "bull_1d": False, "close_series": pd.Series(dtype=float)}

# =========================================================
# RELATIVE STRENGTH
# =========================================================

def relative_strength(df_alt, btc_series, bars=RS_BARS):
    try:
        if btc_series is None or btc_series.empty: return np.nan
        alt = pd.Series(df_alt["close"].to_numpy(), index=df_alt["timestamp"].to_numpy())
        btc = btc_series.copy()
        alt.index, btc.index = alt.index.astype(np.int64), btc.index.astype(np.int64)
        common = pd.concat([alt.rename("alt"), btc.rename("btc")], axis=1, join="inner").dropna().sort_index()
        if len(common) < bars + 1: return np.nan
        latest_ts = int(common.index[-1])
        target_ts = latest_ts - bars * TF_MS["1H"]
        distances = np.abs(common.index.to_numpy(dtype=np.int64) - target_ts)
        pos = int(np.argmin(distances))
        previous_ts = int(common.index[pos])
        if abs(previous_ts - target_ts) > TF_MS["1H"]: return np.nan
        alt_now, btc_now = safe_float(common["alt"].iloc[-1]), safe_float(common["btc"].iloc[-1])
        alt_prev, btc_prev = safe_float(common.loc[previous_ts, "alt"]), safe_float(common.loc[previous_ts, "btc"])
        if min(alt_now, btc_now, alt_prev, btc_prev) <= 0: return np.nan
        alt_return, btc_return = alt_now / alt_prev - 1, btc_now / btc_prev - 1
        return float((alt_return - btc_return) * 100)
    except Exception: return np.nan

# =========================================================
# NEW LONG / SHORT SETUPS (V27 + V28 + BITPROFIT 1H)
# =========================================================

NEW_SETUP_INFO = {
    "RANGE_SPRING":  {"emoji": "🐋", "title": "RANGE SPRING",       "fa": "فیک‌اوت کف رنج (نهنگ)",      "weight": 20},
    "BULL_FLAG":     {"emoji": "🚩", "title": "BULL FLAG",          "fa": "شکست پرچم صعودی + ریتست",             "weight": 18},
    "W_NECKLINE":    {"emoji": "🦋", "title": "W NECKLINE",         "fa": "دابل‌باتم؛ شکست نکلاین + ریتست",       "weight": 20},
    "BASE_BREAK":    {"emoji": "🧪", "title": "BASE BREAK",         "fa": "تست شورت: شکست فیک پایه فشرده",       "weight": 18},
    "BOS_FADE":      {"emoji": "🧪", "title": "BOS FADE",           "fa": "تست شورت: فید کندل BOS BUY",           "weight": 18},
    "BULL_ENGULF":                    {"emoji": "🕯️", "title": "TEST BULL ENGULF",     "fa": "انگالفینگ صعودی",                 "weight": 15},
    "BEAR_ENGULF":                    {"emoji": "🕯️", "title": "TEST BEAR ENGULF",     "fa": "انگالفینگ نزولی",                 "weight": 15},
    "LIGHTNING":                      {"emoji": "⚡", "title": "TEST LIGHTNING",       "fa": "لایتنینگ (با فیلتر کیفیت)",       "weight": 15},
    "SETUP_1_VARIABLE_OB_SHORT":      {"emoji": "🧊", "title": "TEST SETUP 1 SHORT",   "fa": "کانال نزولی + OB + ریتست",        "weight": 15},
    "SETUP_2_W_PATTERN_LONG":         {"emoji": "〽️", "title": "TEST SETUP 2 W",       "fa": "الگوی W",                         "weight": 15},
    "SETUP_3_TREND3_LONG":            {"emoji": "📈", "title": "TEST SETUP 3",         "fa": "اسپایک + کانال صعودی + لمس سوم",  "weight": 15},
    "SETUP_3_TREND3_LIQUIDITY_SWEEP": {"emoji": "📈", "title": "TEST SETUP 3 SWEEP",   "fa": "اسپایک + کانال صعودی + سوییپ",    "weight": 15},
    "SETUP_3_PB_LONG":                {"emoji": "🟢", "title": "SETUP 3 PB LONG",      "fa": "ستاپ ۳ بهینه: پولبک روی حمایت",  "weight": 17},
    "RETEST_CONT_LONG":               {"emoji": "🔄", "title": "RETEST CONT LONG",     "fa": "ریتست شکست صعودی",                 "weight": 18},
    "WICK_REJECTION_SHORT":           {"emoji": "🧲", "title": "WICK REJECTION SHORT", "fa": "رد شدن با شدوی بالایی (شورت)",    "weight": 18},
    "BITPROFIT_LONG_1H":              {"emoji": "🧭", "title": "BP LONG 1H",           "fa": "ستاپ لانگ بیت‌پروفیت 1H",          "weight": 18},
    "BITPROFIT_SHORT_1H":             {"emoji": "🎯", "title": "BP SHORT 1H",          "fa": "ستاپ شورت بیت‌پروفیت 1H",         "weight": 18},
    "ICHI_LONG_1H":                   {"emoji": "🟩", "title": "ICHI LONG 1H",         "fa": "ستاپ لانگ ایچی 1H",               "weight": 18},
    "ICHI_SHORT_1H":                  {"emoji": "🟥", "title": "ICHI SHORT 1H",        "fa": "ستاپ شورت ایچی 1H",               "weight": 18},
}
SHORT_SETUPS = {"BASE_BREAK", "BOS_FADE", "BEAR_ENGULF", "SETUP_1_VARIABLE_OB_SHORT", "WICK_REJECTION_SHORT", "BITPROFIT_SHORT_1H", "ICHI_SHORT_1H", "ARROW_SHORT", "SHORT_SCALP_DIR"}

def is_short(name):
    return str(name) in SHORT_SETUPS

SIGNAL_INFO = {}
SIGNAL_INFO.update({k: {"emoji": v["emoji"], "title": v["title"]} for k, v in NEW_SETUP_INFO.items()})

# --- RANGE_SPRING ---
RS_RANGE_BARS = int(os.getenv("RS_RANGE_BARS", "20"))
RS_MAX_WIDTH_ATR = float(os.getenv("RS_MAX_WIDTH_ATR", "4.0"))
RS_MIN_RVOL = float(os.getenv("RS_MIN_RVOL", "1.5"))
RS_MIN_PIERCE_ATR = float(os.getenv("RS_MIN_PIERCE_ATR", "0.1"))
RS_STOP_ATR = 0.2

def _cpos(h, l, c, i):
    rng = h[i] - l[i]
    return (c[i] - l[i]) / rng if rng > 0 else 0.5

def detect_range_spring(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    if rvol < RS_MIN_RVOL: return None
    for k in (0, 1):
        sidx = last - k
        r_end, r_start = sidx, sidx - RS_RANGE_BARS
        if r_start < 0: break
        atr_s = a[sidx]
        if not (np.isfinite(atr_s) and atr_s > 0): continue
        rh, rl = h[r_start:r_end].max(), l[r_start:r_end].min()
        if (rh - rl) > RS_MAX_WIDTH_ATR * atr_s: continue
        if (l[r_start:r_end] <= rl + 0.5 * atr_s).sum() < 2: continue
        if not (np.isfinite(e50[r_start]) and c[r_start] < e50[r_start]): continue
        if not (l[sidx] < rl - RS_MIN_PIERCE_ATR * atr_s and c[sidx] > rl): continue
        if k == 0:
            if _cpos(h, l, c, last) < 0.5: continue
        else:
            if _cpos(h, l, c, sidx) >= 0.5: continue
            if not (c[last] > o[last] and c[last] > c[sidx] and _cpos(h, l, c, last) >= 0.5): continue
        stop = l[sidx] - RS_STOP_ATR * atr_s
        return {"level": rl, "zone_low": l[sidx], "zone_high": rl, "stop": stop,
                "tp_hint": [rl + (rh - rl) / 2.0, rh],
                "detail": f"fake break of {RS_RANGE_BARS}-bar range low | depth {(rl - l[sidx]) / atr_s:.1f} ATR"}
    return None

PIV = 3

def _ok(x):
    return bool(np.isfinite(x) and x > 0)

def _pivots(h, l, upto, lookback, piv=PIV):
    start = max(piv, upto - lookback)
    ph, pl = [], []
    for i in range(start, upto - piv + 1):
        wh, wl = h[i - piv:i + piv + 1], l[i - piv:i + piv + 1]
        if h[i] >= wh.max() and (h[i - piv:i] < h[i]).all(): ph.append(i)
        if l[i] <= wl.min() and (l[i - piv:i] > l[i]).all(): pl.append(i)
    return ph, pl

# --- BASE_BREAK ---
BB_BARS = int(os.getenv("BB_BARS", "24"))
BB_MAX_RANGE_PCT = float(os.getenv("BB_MAX_RANGE_PCT", "6.0"))
BB_CALM_ATR = float(os.getenv("BB_CALM_ATR", "2.0"))
BB_BODY_ATR = float(os.getenv("BB_BODY_ATR", "3.0"))
BB_MIN_MOVE_PCT = float(os.getenv("BB_MIN_MOVE_PCT", "4.0"))
BB_LATE_MOVE_PCT = float(os.getenv("BB_LATE_MOVE_PCT", "15.0"))
BB_MIN_RVOL = float(os.getenv("BB_MIN_RVOL", "3.0"))
BB_MIN_CPOS = 0.70
BB_STOP_ATR = 0.2

# --- BULL_FLAG & W_NECKLINE ---
BF_POLE_ATR = float(os.getenv("BF_POLE_ATR", "5.0"))
BF_MAX_RETRACE = float(os.getenv("BF_MAX_RETRACE", "0.5"))
BF_MAX_AGE = int(os.getenv("BF_MAX_AGE", "8"))
WN_MAX_AGE = int(os.getenv("WN_MAX_AGE", "8"))
PAT_TOUCH_ATR = 0.3
PAT_STOP_ATR = 0.3

def _first_retest_ok(h, l, c, b, last, level_at, atr_b):
    for i in range(b + 1, last):
        lv = level_at(i)
        if c[i] < lv - PAT_TOUCH_ATR * atr_b: return False
        if l[i] <= lv + PAT_TOUCH_ATR * atr_b: return False
    return True

def detect_bull_flag(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    if last < 60: return None
    atr_l = a[last]
    if not _ok(atr_l): return None
    for k in range(1, BF_MAX_AGE + 1):
        b = last - k
        atr_b = a[b]
        if not _ok(atr_b): continue
        for L in range(6, 21):
            fs = b - L
            if fs < 15: break
            fh, fl = h[fs:b], l[fs:b]
            top = fh.max()
            top_i = fs + int(fh.argmax())
            if top_i > fs + max(2, L // 3): continue
            pole_low = l[fs - 12:fs + 1].min()
            pole = top - pole_low
            if pole < BF_POLE_ATR * a[fs] or not _ok(a[fs]): continue
            if (top - fl.min()) > BF_MAX_RETRACE * pole: continue
            x = np.arange(L, dtype=float)
            slope, icpt = np.polyfit(x, fh, 1)
            if slope >= -0.02 * atr_b: continue
            icpt += float((fh - (slope * x + icpt)).max())
            line = lambda i, s_=slope, ic_=icpt, f0=fs: s_ * (i - f0) + ic_
            if not (c[b] > line(b) and (c[b] - o[b]) >= 0.5 * atr_b): continue
            if (c[fs:b] > np.array([line(i) for i in range(fs, b)]) + 0.1 * atr_b).any(): continue
            if not _first_retest_ok(h, l, c, b, last, line, atr_b): continue
            lv = line(last)
            if l[last] <= lv + PAT_TOUCH_ATR * atr_l and c[last] > lv and _cpos(h, l, c, last) >= 0.5:
                stop = min(l[last], lv) - PAT_STOP_ATR * atr_l
                lb = line(b)
                return {"level": lv, "zone_low": lv, "zone_high": lv + PAT_TOUCH_ATR * atr_l, "stop": stop,
                        "leg_low": pole_low, "leg_high": top,
                        "tp_hint": [lb + pole, lb + 1.5 * pole],
                        "detail": f"pole {pole / atr_b:.1f} ATR | {L}-bar flag | broke {k} bars ago | retest {format_price(lv)}"}
    return None

def detect_w_neckline(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    if last < 80: return None
    atr_l = a[last]
    if not _ok(atr_l): return None
    _, pl = _pivots(h, l, last, 90)
    for j in range(len(pl) - 1, 0, -1):
        b2 = pl[j]
        for i in range(j - 1, -1, -1):
            b1 = pl[i]
            if not 8 <= b2 - b1 <= 60: continue
            low1, low2 = l[b1], l[b2]
            atr_b = a[b2]
            if not _ok(atr_b): continue
            if not (low1 - 0.5 * atr_b <= low2 <= low1 + 1.5 * atr_b): continue
            if b1 < 25 or c[b1 - 20] < min(low1, low2) + 2 * atr_b: continue
            neck_i = b1 + int(h[b1:b2 + 1].argmax())
            neck = h[neck_i]
            depth = neck - min(low1, low2)
            if depth < 2 * atr_b: continue
            if h[b2 + 1:last].size and (l[b2 + 1:last].min() < min(low1, low2)): continue
            for k in range(1, WN_MAX_AGE + 1):
                b = last - k
                if b <= b2: break
                if (c[b2 + 1:b] > neck).any(): continue
                if not (c[b] > neck and (c[b] - o[b]) >= 0.5 * a[b]): continue
                if not _first_retest_ok(h, l, c, b, last, lambda _i: neck, a[b]): continue
                if l[last] <= neck + PAT_TOUCH_ATR * atr_l and c[last] > neck and _cpos(h, l, c, last) >= 0.5:
                    stop = min(l[last], neck) - PAT_STOP_ATR * atr_l
                    return {"level": neck, "zone_low": neck, "zone_high": neck + PAT_TOUCH_ATR * atr_l, "stop": stop,
                            "tp_hint": [neck + depth, neck + 1.5 * depth],
                            "detail": f"W bottoms {format_price(low1)} / {format_price(low2)} | neckline {format_price(neck)} | broke {k} bars ago"}
    return None

TP1_MIN_R = 1.2
TP1_MAX_R = 3.0
OWN_TP1_MIN_R = 1.0

def _struct_targets(price, stop, atr, h, l, hints=None, own1=None, own2=None):
    risk = price - stop
    if risk <= 0: return None
    cands = [float(v) for v in (hints or []) if v is not None and np.isfinite(v) and v > price + 0.3 * atr]
    try:
        ph, _ = _pivots(h, l, len(h) - 1, 120)
        cands += [float(h[i]) for i in ph if h[i] > price + 0.3 * atr]
    except Exception:
        pass
    cands = sorted(set(cands))
    if own1 is not None and np.isfinite(own1) and own1 > price:
        if (own1 - price) < OWN_TP1_MIN_R * risk: return None
        t1 = float(own1)
    else:
        t1 = next((v for v in cands if price + TP1_MIN_R * risk <= v <= price + TP1_MAX_R * risk), None)
        if t1 is None: t1 = price + TP1_R * risk
    if own2 is not None and np.isfinite(own2) and own2 > t1:
        t2 = float(own2)
    else:
        t2 = next((v for v in cands if v >= t1 + 0.5 * risk), None)
        if t2 is None: t2 = max(price + TP2_R * risk, t1 + risk)
    return t1, t2

def _make_plan(price, stop, atr, h, l, hints=None, own1=None, own2=None, detail="", zone_low=None, zone_high=None):
    if not (np.isfinite(stop) and stop > 0 and price > stop): return None, "bad_stop"
    if atr > 0: stop = min(stop, price - 0.5 * atr)
    if (price - stop) > price * MAX_SL_PCT: return None, "sl_too_far"
    t = _struct_targets(price, stop, atr, h, l, hints, own1, own2)
    if t is None: return None, "low_rr"
    return {"entry": price, "stop": float(stop), "tp1": t[0], "tp2": t[1], "detail": detail,
            "zone_low": zone_low, "zone_high": zone_high}, None

def detect_base_break(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    n = BB_BARS
    if last < n + 30: return None
    bh, bl = h[last - n:last].max(), l[last - n:last].min()
    if bl <= 0 or c[last] <= bh: return None
    range_pct = (bh - bl) / bl * 100.0
    if range_pct > BB_MAX_RANGE_PCT: return None
    ba = a[last - n:last]
    if not np.isfinite(ba).all(): return None
    if (np.abs(c[last - n:last] - o[last - n:last]) > BB_CALM_ATR * ba).any(): return None
    patr, atr = a[last - 1], a[last]
    body = c[last] - o[last]
    if not (_ok(patr) and _ok(atr) and body >= BB_BODY_ATR * patr and _cpos(h, l, c, last) >= BB_MIN_CPOS): return None
    move = body / o[last] * 100.0 if o[last] > 0 else 0.0
    if move < BB_MIN_MOVE_PCT or move > BB_LATE_MOVE_PCT: return None
    if rvol < BB_MIN_RVOL: return None
    stop = min(l[last], bh) - BB_STOP_ATR * atr
    height = bh - bl
    return {"level": bh, "zone_low": bh, "zone_high": c[last], "stop": stop,
            "tp_hint": [bh + height, bh + 2 * height],
            "detail": f"24-bar base {range_pct:.1f}% wide, base high {format_price(bh)} | candle +{move:.1f}% | body {body / patr:.1f} ATR | breakout expected to fail"}

NEW_SETUP_DETECTORS = {
    "RANGE_SPRING": detect_range_spring,
    "BULL_FLAG": detect_bull_flag,
    "W_NECKLINE": detect_w_neckline,
    "BASE_BREAK": detect_base_break,
}

def detect_new_setups(df):
    out = {}
    try:
        o, h, l, c = (df[x].to_numpy(dtype=float) for x in ("open", "high", "low", "close"))
        a = df["atr"].to_numpy(dtype=float)
        e50 = df["ema50"].to_numpy(dtype=float)
        rv = safe_float(df["rvol"].iloc[-1])
        for name, fn in NEW_SETUP_DETECTORS.items():
            try:
                res = fn(o, h, l, c, a, e50, rv)
            except Exception as exc:
                logger.warning("NEW SETUP ERROR | %s | %s", name, exc)
                res = None
            if res and np.isfinite(res.get("stop", np.nan)) and res["stop"] > 0:
                out[name] = res
    except Exception as exc:
        logger.warning("NEW SETUPS ERROR: %s", exc)
    return out

# =========================================================
# V28 UNIFIED: TEST_DUAL SETUPS
# =========================================================
TD_ENABLED = os.getenv("TD_SETUPS_ENABLED", "1").strip() == "1"
TD_TL_RSI_MIN = float(os.getenv("TL_RSI_MIN", "45"))
TD_TL_MAX_DIST_EMA200 = float(os.getenv("TL_MAX_DIST_EMA200", "3.0"))
TD_TS_RSI_MAX = float(os.getenv("TS_RSI_MAX", "55"))
TD_TS_MAX_DIST_EMA200 = float(os.getenv("TS_MAX_DIST_EMA200", "3.0"))
TD_MIN_BODY_ATR = float(os.getenv("MIN_BODY_ATR", "0.5"))
TD_MIN_RVOL = float(os.getenv("MIN_RVOL", "1.5"))
TD_STOP_ATR = float(os.getenv("STOP_ATR", "0.2"))
TD_MAX_SL_PCT = 0.08
TD_ENABLE_NEW_SETUPS = os.getenv("ENABLE_NEW_SETUPS", "1") == "1"
TD_S_NEW_MIN_RVOL = float(os.getenv("S_NEW_MIN_RVOL", "1.8"))
TD_S_NEW_MIN_BODY_ATR = float(os.getenv("S_NEW_MIN_BODY_ATR", "0.75"))
TD_ENABLE_LIGHTNING = os.getenv("LIGHTNING_ENABLED", "1") == "1"
TD_LIGHTNING_SESSION = os.getenv("LIGHTNING_SESSION", "LONDON").strip().upper()
TD_LIGHTNING_MIN_RVOL = float(os.getenv("LIGHTNING_MIN_RVOL", "1.5"))
TD_LIGHTNING_MAX_LOWER_WICK_ATR = float(os.getenv("LIGHTNING_MAX_LOWER_WICK_ATR", "0.25"))
TD_LIGHTNING_COOLDOWN_BARS = int(os.getenv("LIGHTNING_COOLDOWN_BARS", "8"))
TD_S1_SHARP_DROP_ATR = float(os.getenv("S1_SHARP_DROP_ATR", "4.5"))
TD_S1_DROP_LOOKAHEAD = int(os.getenv("S1_DROP_LOOKAHEAD", "12"))
TD_S1_SL_BUFFER_ATR = float(os.getenv("S1_SL_BUFFER_ATR", "0.3"))
TD_S1_OB_MIN_BARS = int(os.getenv("S1_OB_MIN_BARS", "2"))
TD_S1_OB_MAX_BARS = int(os.getenv("S1_OB_MAX_BARS", "8"))
TD_S1_OB_MAX_RANGE_ATR = float(os.getenv("S1_OB_MAX_RANGE_ATR", "2.0"))
TD_S1_CHANNEL_BARS = int(os.getenv("S1_CHANNEL_BARS", "12"))
TD_S1_INVALIDATION_ATR = float(os.getenv("S1_INVALIDATION_ATR", "0.15"))
TD_S2_ZONE_TOL_ATR = float(os.getenv("S2_ZONE_TOL_ATR", "0.25"))
TD_S2_LOOKBACK = int(os.getenv("S2_LOOKBACK", "60"))
TD_S3_SPIKE_ATR = float(os.getenv("S3_SPIKE_ATR", "4.0"))
TD_S3_TOUCH_TOL_ATR = float(os.getenv("S3_TOUCH_TOL_ATR", "0.22"))
TD_S3_LOOKBACK = int(os.getenv("S3_LOOKBACK", "50"))
TD_S3_MIN_TOUCH_GAP = int(os.getenv("S3_MIN_TOUCH_GAP", "4"))
TD_TP1_R, TD_TP2_R = 1.5, 3.0

def _td_f(x, default=0.0):
    try:
        x = float(x)
        return x if np.isfinite(x) else default
    except (TypeError, ValueError):
        return default

def _td_ema(s, n): return s.ewm(span=n, adjust=False).mean()

def _td_rma(s, n):
    s = pd.Series(s, index=s.index, dtype=float)
    out = pd.Series(np.nan, index=s.index)
    seed = s.rolling(n, min_periods=n).mean()
    ix = np.flatnonzero(seed.notna().to_numpy())
    if not len(ix): return out
    k = int(ix[0])
    out.iloc[k] = seed.iloc[k]
    for i in range(k + 1, len(s)):
        if np.isfinite(out.iloc[i - 1]):
            if np.isfinite(s.iloc[i]): out.iloc[i] = out.iloc[i - 1] + (s.iloc[i] - out.iloc[i - 1]) / n
            else: out.iloc[i] = out.iloc[i - 1]
    return out

def _td_rsi(s, n=14):
    d = s.diff()
    ag = _td_rma(d.clip(lower=0), n)
    al = _td_rma(-d.clip(upper=0), n)
    rs = ag / al.replace(0, np.nan)
    z = pd.Series(50.0, index=s.index)
    m = (ag > 0) & (al > 0)
    z.loc[m] = 100 - 100 / (1 + rs.loc[m])
    z.loc[(ag > 0) & (al == 0)] = 100
    z.loc[(ag == 0) & (al > 0)] = 0
    return z.fillna(50)

def _td_indicators(d):
    d = d.copy()
    d["ema20"] = _td_ema(d.close, 20)
    d["ema50"] = _td_ema(d.close, 50)
    d["ema200"] = _td_ema(d.close, 200)
    tr = pd.concat([d.high - d.low, (d.high - d.close.shift()).abs(), (d.low - d.close.shift()).abs()], axis=1).max(axis=1)
    d["rsi"] = _td_rsi(d.close)
    d["atr"] = _td_rma(tr, 14)
    d["vol_ma20"] = d.volume.rolling(20, min_periods=20).mean()
    d["rvol"] = (d.volume / d.vol_ma20.replace(0, np.nan)).replace([np.inf, -np.inf], np.nan).fillna(0)
    d["ema50_slope_pct"] = (d.ema50 / d.ema50.shift(5) - 1) * 100
    d["atr_pct"] = d.atr / d.close * 100
    d["bullish"] = d.close > d.open
    return d.replace([np.inf, -np.inf], np.nan)

def _td_pct(price, ref): return (price / ref - 1) * 100 if ref and np.isfinite(ref) else np.nan
def _td_session(ts):
    h = int(((ts + TF_MS["1H"]) // TF_MS["1H"]) % 24)
    return ("ASIA" if h < 7 else "LONDON" if h < 13 else "NEW_YORK" if h < 21 else "LATE"), h

def _td_pivots(arr, left=3, right=3, low=True):
    out = []
    for i in range(left, len(arr) - right):
        w = arr[i - left:i + right + 1]
        is_pivot = np.min(w) == arr[i] if low else np.max(w) == arr[i]
        if is_pivot and np.sum(w == arr[i]) == 1: out.append(i)
    return out

def _td_quality_ok(last, d1h, body, av):
    if _td_f(last.rvol) < TD_S_NEW_MIN_RVOL: return False
    if body < TD_S_NEW_MIN_BODY_ATR * av: return False
    avg = float(np.nanmean(d1h.atr.to_numpy()[-50:]))
    return np.isfinite(avg) and av >= 0.9 * avg

def _td_signal(last, d1h, d4h, d1d, btc, direction, stop, body, structure_type, entry_model="SIGNAL_CLOSE",
               tp1_custom=None, tp2_custom=None, entry_custom=None):
    price = _td_f(entry_custom) if (entry_custom and _td_f(entry_custom) > 0) else _td_f(last.close)
    atrv = _td_f(last.atr)
    risk = abs(price - stop)
    if risk <= 0: return None
    tp1 = tp1_custom if tp1_custom and tp1_custom > 0 else (price + risk * TD_TP1_R if direction == "LONG" else price - risk * TD_TP1_R)
    tp2 = tp2_custom if tp2_custom and tp2_custom > 0 else (price + risk * TD_TP2_R if direction == "LONG" else price - risk * TD_TP2_R)
    return dict(price=price, candle_ts=int(last.timestamp), atr=atrv, rsi=_td_f(last.rsi), rvol=_td_f(last.rvol),
                body_atr=(body / atrv if atrv else 0.0), stop=stop, tp1=tp1, tp2=tp2, direction=direction,
                structure_type=structure_type, entry_model=entry_model)

def _td_lightning_long(d1h, d4h, d1d, btc):
    if not TD_ENABLE_LIGHTNING or d1h is None or len(d1h) < 30: return None
    last, prev = d1h.iloc[-1], d1h.iloc[-2]
    op, hi, lo, cl = map(_td_f, (last.open, last.high, last.low, last.close))
    av, rvol = _td_f(last.atr), _td_f(last.rvol)
    if min(op, hi, lo, cl, av) <= 0: return None
    sess, _ = _td_session(int(last.timestamp))
    if TD_LIGHTNING_SESSION and sess != TD_LIGHTNING_SESSION: return None
    if rvol < TD_LIGHTNING_MIN_RVOL: return None
    lower_wick = max(min(op, cl) - lo, 0.0)
    if (lower_wick / av) > TD_LIGHTNING_MAX_LOWER_WICK_ATR: return None
    o, l, c = d1h["open"].to_numpy(dtype=float), d1h["low"].to_numpy(dtype=float), d1h["close"].to_numpy(dtype=float)
    n = len(c)
    last_setup2_idx = None
    for i in range(2, n - 1):
        if c[i] > o[i] and c[i] > c[i - 1] and l[i] <= min(l[i - 1], l[i - 2]) and c[i - 1] < o[i - 1]:
            last_setup2_idx = i
    if last_setup2_idx is not None and ((n - 1) - last_setup2_idx) < TD_LIGHTNING_COOLDOWN_BARS: return None
    if not (cl > op and cl > _td_f(prev.close) and lo <= min(_td_f(prev.low), _td_f(d1h["low"].iloc[-3])) and _td_f(prev.close) < _td_f(prev.open)):
        return None
    stop = min(lo, _td_f(prev.low)) - TD_STOP_ATR * av
    if not (cl > stop > 0) or (cl - stop) / cl > TD_MAX_SL_PCT: return None
    return _td_signal(last, d1h, d4h, d1d, btc, "LONG", stop, cl - op, "LIGHTNING", "SIGNAL_CLOSE")

def _td_base(d1h, d4h, d1d, btc, direction):
    last, prev = d1h.iloc[-1], d1h.iloc[-2]
    price, av = _td_f(last.close), _td_f(last.atr)
    if price <= 0 or av <= 0: return None
    if direction == "LONG":
        body = price - _td_f(last.open)
        prevbody = _td_f(prev.close) - _td_f(prev.open)
        if not (body > 0 and prevbody < 0 and price > _td_f(prev.open) and _td_f(last.open) < _td_f(prev.close)): return None
        if _td_f(last.rsi) < TD_TL_RSI_MIN: return None
        if not (_td_f(d1d.close.iloc[-1]) > _td_f(d1d.ema50.iloc[-1]) and _td_f(d4h.close.iloc[-1]) > _td_f(d4h.ema50.iloc[-1])): return None
        stop = min(_td_f(last.low), _td_f(prev.low)) - TD_STOP_ATR * av
        if not (price > stop > 0) or (price - stop) / price > TD_MAX_SL_PCT: return None
        dist = _td_pct(price, _td_f(last.ema200, np.nan))
        if np.isfinite(dist) and dist > TD_TL_MAX_DIST_EMA200: return None
    else:
        body = _td_f(last.open) - price
        prevbody = _td_f(prev.close) - _td_f(prev.open)
        if not (body > 0 and prevbody > 0 and price < _td_f(prev.open) and _td_f(last.open) > _td_f(prev.close)): return None
        if _td_f(last.rsi) > TD_TS_RSI_MAX: return None
        if not (_td_f(d1d.close.iloc[-1]) < _td_f(d1d.ema50.iloc[-1]) and _td_f(d4h.close.iloc[-1]) < _td_f(d4h.ema50.iloc[-1])): return None
        stop = max(_td_f(last.high), _td_f(prev.high)) + TD_STOP_ATR * av
        if not (stop > price > 0) or (stop - price) / price > TD_MAX_SL_PCT: return None
        dist = _td_pct(price, _td_f(last.ema200, np.nan))
        if np.isfinite(dist) and dist < -TD_TS_MAX_DIST_EMA200: return None
    avg = float(np.nanmean(d1h.atr.to_numpy()[-50:]))
    if not (np.isfinite(avg) and av > avg and body >= TD_MIN_BODY_ATR * av and _td_f(last.rvol) >= TD_MIN_RVOL): return None
    return _td_signal(last, d1h, d4h, d1d, btc, direction, stop, body, "BULL_ENGULF" if direction == "LONG" else "BEAR_ENGULF")

def _td_setup1_short(d1h, d4h, d1d, btc):
    n = len(d1h)
    if n < 55: return None
    last = d1h.iloc[-1]
    price, av = _td_f(last.close), _td_f(last.atr)
    op, hi, lo = _td_f(last.open), _td_f(last.high), _td_f(last.low)
    body = op - price
    if price <= 0 or av <= 0 or body <= 0 or not _td_quality_ok(last, d1h, body, av): return None
    cr = max(hi - lo, 1e-9)
    upper_wick = hi - max(price, op)
    if not (price < _td_f(d1h["close"].iloc[-2]) and (upper_wick >= 0.3 * cr or body >= 0.55 * cr)): return None
    for idx in range(max(20, n - 45), n - 5):
        channel = d1h.iloc[max(0, idx - TD_S1_CHANNEL_BARS):idx]
        if len(channel) < 8: continue
        ch_h, ch_l = channel.high.to_numpy(), channel.low.to_numpy()
        if not (np.mean(ch_h[-4:]) < np.mean(ch_h[:4]) and np.mean(ch_l[-4:]) < np.mean(ch_l[:4])): continue
        for bars in range(TD_S1_OB_MIN_BARS, TD_S1_OB_MAX_BARS + 1):
            z0, z1 = idx, idx + bars
            if z1 >= n - 2: continue
            zone = d1h.iloc[z0:z1]
            ob_hi, ob_lo = float(zone.high.max()), float(zone.low.min())
            if ob_hi <= ob_lo or (ob_hi - ob_lo) > TD_S1_OB_MAX_RANGE_ATR * av: continue
            drop_win = d1h.iloc[z1:min(n - 1, z1 + TD_S1_DROP_LOOKAHEAD)]
            if drop_win.empty or ob_lo - float(drop_win.low.min()) < TD_S1_SHARP_DROP_ATR * av: continue
            between = d1h.iloc[z1:n - 1]
            if between.empty or float(between.low.min()) >= ob_lo - 2 * av: continue
            invalid = False
            for candle in between.itertuples():
                candle_body = _td_f(candle.close) - _td_f(candle.open)
                raw_atr = d1h.loc[candle.Index, "atr"] if "atr" in d1h.columns else av
                candle_atr = _td_f(raw_atr, av) or av
                if _td_f(candle.close) > ob_hi + TD_S1_INVALIDATION_ATR * av and candle_body > 0 and candle_body >= TD_S_NEW_MIN_BODY_ATR * candle_atr:
                    invalid = True; break
            if invalid: continue
            if hi >= ob_lo and lo <= ob_hi and price <= ob_hi and price < op:
                stop = ob_hi + TD_S1_SL_BUFFER_ATR * av
                if stop > price > 0 and (stop - price) / price <= TD_MAX_SL_PCT:
                    return _td_signal(last, d1h, d4h, d1d, btc, "SHORT", stop, body, "SETUP_1_VARIABLE_OB_SHORT", "OB_RETEST")
    return None

def _td_setup2_w(d1h, d4h, d1d, btc):
    n = len(d1h)
    if n < TD_S2_LOOKBACK + 10: return None
    last = d1h.iloc[-1]
    price, av, op = _td_f(last.close), _td_f(last.atr), _td_f(last.open)
    body = abs(price - op)
    if price <= 0 or av <= 0 or not _td_quality_ok(last, d1h, body, av): return None
    win = d1h.iloc[-TD_S2_LOOKBACK:].reset_index(drop=True)
    lows, highs = win.low.to_numpy(), win.high.to_numpy()
    leg_up_prior = _td_f(d1h.iloc[-TD_S2_LOOKBACK].close) > _td_f(d1h.iloc[-TD_S2_LOOKBACK - 10].close) + av
    piv_l = _td_pivots(lows, left=3, right=3, low=True)
    if not leg_up_prior or len(piv_l) < 2: return None
    i1, i2 = piv_l[-2], piv_l[-1]
    l1, l2 = lows[i1], lows[i2]
    if abs(l1 - l2) > TD_S2_ZONE_TOL_ATR * av or i2 < len(win) - 10 or (i2 - i1) < 5: return None
    if float(np.max(highs[i1:i2 + 1])) - max(l1, l2) < 0.8 * av: return None
    if abs(price - min(l1, l2)) > 0.8 * av or price <= op or _td_f(last.rsi) > 68: return None
    stop = min(l1, l2) - TD_STOP_ATR * av
    if not (price > stop > 0) or (price - stop) / price > TD_MAX_SL_PCT: return None
    return _td_signal(last, d1h, d4h, d1d, btc, "LONG", stop, body, "SETUP_2_W_PATTERN_LONG", "W_ZONE_BOUNCE")

def _td_setup3_trend3(d1h, d4h, d1d, btc):
    n = len(d1h)
    if n < TD_S3_LOOKBACK + 20: return None
    last, prev = d1h.iloc[-1], d1h.iloc[-2]
    price, av = _td_f(last.close), _td_f(last.atr)
    op, hi, lo = _td_f(last.open), _td_f(last.high), _td_f(last.low)
    body = price - op
    if price <= 0 or av <= 0 or body <= 0 or not _td_quality_ok(last, d1h, body, av): return None
    pre_win = d1h.iloc[max(0, n - TD_S3_LOOKBACK - 15):n - TD_S3_LOOKBACK]
    if len(pre_win) < 6 or (float(pre_win.high.max()) - float(pre_win.low.min())) < TD_S3_SPIKE_ATR * av: return None
    ch = d1h.iloc[-TD_S3_LOOKBACK:].reset_index(drop=True)
    lows, highs = ch.low.to_numpy(), ch.high.to_numpy()
    piv_l = _td_pivots(lows, left=3, right=3, low=True)
    if len(piv_l) < 2: return None
    i1, i2 = piv_l[-2], piv_l[-1]
    current_idx = len(ch) - 1
    if current_idx <= i2 + 1 or (i2 - i1) < TD_S3_MIN_TOUCH_GAP: return None
    y1, y2 = lows[i1], lows[i2]
    slope = (y2 - y1) / (i2 - i1)
    if slope <= 0: return None
    expected_tl = y1 + slope * (current_idx - i1)
    tol = TD_S3_TOUCH_TOL_ATR * av
    if not (lo <= expected_tl + tol and lo >= expected_tl - tol * 1.5 and price > expected_tl): return None
    cr = max(hi - lo, 1e-9)
    if not (price > op and price > _td_f(prev.close) and (price - lo) / cr >= 0.60): return None
    structure = "SETUP_3_TREND3_LIQUIDITY_SWEEP" if (lo < y2 and price > y2) else "SETUP_3_TREND3_LONG"
    stop = min(lo, expected_tl) - TD_STOP_ATR * av
    if not (price > stop > 0) or (price - stop) / price > TD_MAX_SL_PCT: return None
    ch_high = float(np.max(highs[i1:]))
    tp2_top = ch_high if ch_high > price + (price - stop) else None
    return _td_signal(last, d1h, d4h, d1d, btc, "LONG", stop, body, structure, "TREND3_CONFIRM", tp2_custom=tp2_top)

TD_S3_PB_ENABLED = os.getenv("S3_PB_ENABLED", "1").strip() == "1"
TD_S3_PB_LOOKBACK = int(os.getenv("S3_PB_LOOKBACK", "36"))
TD_S3_PB_IMPULSE_ATR = float(os.getenv("S3_PB_IMPULSE_ATR", "3.0"))
TD_S3_PB_ZONE_TOL_ATR = float(os.getenv("S3_PB_ZONE_TOL_ATR", "0.45"))
TD_S3_PB_MIN_RES_ATR = float(os.getenv("S3_PB_MIN_RES_ATR", "1.2"))
TD_S3_PB_MAX_EMA50_ATR = float(os.getenv("S3_PB_MAX_EMA50_ATR", "4.5"))
TD_S3_PB_MAX_RSI = float(os.getenv("S3_PB_MAX_RSI", "74.0"))
TD_S3_PB_BLOCK_RES = os.getenv("S3_PB_BLOCK_RES", "1").strip() == "1"

def _td_setup3_pb_long(d1h, d4h, d1d, btc):
    if not TD_S3_PB_ENABLED or d1h is None or len(d1h) < TD_S3_PB_LOOKBACK + 20: return None
    last, prev = d1h.iloc[-1], d1h.iloc[-2]
    price, av = _td_f(last.close), _td_f(last.atr)
    op, hi, lo = _td_f(last.open), _td_f(last.high), _td_f(last.low)
    body = price - op
    if price <= 0 or av <= 0 or body <= 0 or _td_f(last.rvol) < 1.2 or body < 0.35 * av: return None
    if _td_f(last.rsi, 50.0) > TD_S3_PB_MAX_RSI: return None
    ema50_v = _td_f(last.ema50, np.nan)
    if np.isfinite(ema50_v) and ema50_v > 0 and (price - ema50_v) / av > TD_S3_PB_MAX_EMA50_ATR: return None
    win = d1h.iloc[-TD_S3_PB_LOOKBACK:].reset_index(drop=True)
    if (float(win.high.max()) - float(win.low.min())) < TD_S3_PB_IMPULSE_ATR * av: return None
    prior_lows = win.low.iloc[:-2].to_numpy(dtype=float)
    if len(prior_lows) < 8: return None
    swing_sup = float(np.percentile(prior_lows, 20))
    cr = max(hi - lo, 1e-9)
    if not ((lo <= swing_sup + TD_S3_PB_ZONE_TOL_ATR * av and price > swing_sup) and (price > op and (price - lo) / cr >= 0.55 and price >= _td_f(prev.close) * 0.995)):
        return None
    zones = sr_find_zones(d1h)
    if zones:
        for z in zones:
            if z["type"] == "RESISTANCE" and z["low"] <= price <= z["high"] and TD_S3_PB_BLOCK_RES: return None
        res_above = [z for z in zones if z["type"] == "RESISTANCE" and z["low"] > price]
        if res_above and (min(res_above, key=lambda z: z["low"])["low"] - price) / av < TD_S3_PB_MIN_RES_ATR: return None
    stop = min(lo, swing_sup) - TD_STOP_ATR * av
    if not (price > stop > 0) or (price - stop) / price > TD_MAX_SL_PCT: return None
    recent_hi = float(win.high.max())
    tp2_opt = recent_hi if recent_hi > price + 1.5 * (price - stop) else None
    return _td_signal(last, d1h, d4h, d1d, btc, "LONG", stop, body, "SETUP_3_PB_LONG", "PB_ZONE_REJECTION", tp2_custom=tp2_opt)

def _td_to_setup(sig):
    price, stop, tp1, tp2 = sig["price"], sig["stop"], sig["tp1"], sig["tp2"]
    if sig["direction"] == "SHORT":
        stop, tp1, tp2 = 2 * price - stop, 2 * price - tp1, 2 * price - tp2
    if not (np.isfinite(stop) and stop > 0 and np.isfinite(tp1) and np.isfinite(tp2)): return None
    return {"direct": True, "entry": price, "stop": float(stop), "tp1": float(tp1), "tp2": float(tp2),
            "detail": f"{sig['structure_type']} | RVOL {sig['rvol']:.1f}x | RSI {sig['rsi']:.0f} | body {sig['body_atr']:.2f} ATR",
            "name": sig["structure_type"]}

def detect_testdual_setups(raw_1h, raw_4h, raw_1d):
    out = {}
    if not TD_ENABLED: return out
    try:
        a, b, c = _td_indicators(raw_1h), _td_indicators(raw_4h), _td_indicators(raw_1d)
        for direction in ("LONG", "SHORT"):
            sig = _td_base(a, b, c, None, direction)
            if sig is None and direction == "LONG": sig = _td_lightning_long(a, b, c, None)
            sig_pb = None
            if sig is None and TD_ENABLE_NEW_SETUPS:
                if direction == "SHORT": sig = _td_setup1_short(a, b, c, None)
                else:
                    sig = _td_setup3_trend3(a, b, c, None) or _td_setup2_w(a, b, c, None)
                    sig_pb = _td_setup3_pb_long(a, b, c, None)
            if sig:
                setup = _td_to_setup(sig)
                if setup: out[setup.pop("name")] = setup
            if sig_pb:
                setup_pb = _td_to_setup(sig_pb)
                if setup_pb: out[setup_pb.pop("name")] = setup_pb
    except Exception as exc:
        logger.warning("TD SETUPS ERROR: %s", exc)
    return out

# =========================================================
# BOS_FADE LEVELS
# =========================================================
BOS_FADE_STRUCTURE = os.getenv("BOS_FADE_STRUCTURE", "1").strip() == "1"
BOS_FADE_ENTRY_BUF_ATR = float(os.getenv("BOS_FADE_ENTRY_BUF_ATR", "0.1"))
BOS_FADE_STOP_BUF_ATR = float(os.getenv("BOS_FADE_STOP_BUF_ATR", "0.3"))
BOS_FADE_SWEEP_BARS = 10
BOS_FADE_PIV = 3

def _bf_pivots(h, l, piv=BOS_FADE_PIV):
    ph, pl = [], []
    for i in range(piv, len(h) - piv):
        wh, wl = h[i - piv:i + piv + 1], l[i - piv:i + piv + 1]
        if h[i] >= wh.max() and (h[i - piv:i] < h[i]).all(): ph.append(i)
        if l[i] <= wl.min() and (l[i - piv:i] > l[i]).all(): pl.append(i)
    return ph, pl

def bos_fade_levels(df):
    try:
        h, l, c = (df[x].to_numpy(dtype=float) for x in ("high", "low", "close"))
        a = df["atr"].to_numpy(dtype=float)
        last = len(c) - 1
        atr, close, high = a[last], c[last], h[last]
        if not (np.isfinite(atr) and atr > 0 and close > 0 and high > 0): return None
        ph, pl = _bf_pivots(h, l)
        above = [float(h[i]) for i in ph if h[i] > close]
        if above:
            res = min(above)
            entry = max(res - BOS_FADE_ENTRY_BUF_ATR * atr, close)
            top = max(res, float(h[max(0, last - BOS_FADE_SWEEP_BARS + 1):].max()))
            mode = "RESISTANCE"
        else:
            res, entry = None, float(high)
            top = float(h[max(0, last - 4):].max())
            mode = "WICK"
        stop = max(top + BOS_FADE_STOP_BUF_ATR * atr, entry + 0.5 * atr)
        capped = False
        if (stop - entry) > entry * MAX_SL_PCT: stop, capped = entry * (1 + MAX_SL_PCT), True
        risk = stop - entry
        if risk <= 0: return None
        lows = sorted({float(l[i]) for i in pl if l[i] < entry - 0.3 * atr}, reverse=True)
        t1 = next((v for v in lows if TP1_MIN_R * risk <= entry - v <= TP1_MAX_R * risk), None)
        src = "structure"
        if t1 is None: t1, src = entry - TP1_R * risk, "R"
        t2 = next((v for v in lows if v <= t1 - 0.5 * risk), None)
        if t2 is None: t2 = min(entry - TP2_R * risk, t1 - risk)
        if not (t2 < t1 < entry < stop) or t2 <= 0: return None
        return {"entry": float(entry), "stop": float(stop), "tp1": float(t1), "tp2": float(t2), "mode": mode,
                "level": res, "capped": capped, "tp_src": src, "close": float(close)}
    except Exception as exc:
        logger.warning("BOS_FADE LEVELS ERROR: %s", exc)
        return None

def _bos_fade_setup(bos, df):
    base = str(bos.get("detail", "")).replace("silent | ", "BOS BUY candle faded | ", 1)
    lv = bos_fade_levels(df) if BOS_FADE_STRUCTURE else None
    if lv is None:
        return {"stop": bos["stop"], "tp1": bos["tp1"], "tp2": bos["tp2"], "detail": base}
    E, S, T1, T2 = lv["entry"], lv["stop"], lv["tp1"], lv["tp2"]
    where = f"resistance {format_price(lv['level'])} ({(lv['level'] / lv['close'] - 1) * 100:.1f}% above close)" if lv["mode"] == "RESISTANCE" else "no resistance above: entry on the signal wick"
    detail = f"{base} | {where} | TP {lv['tp_src']}" + (" | stop capped" if lv["capped"] else "")
    return {"direct": True, "entry": E, "stop": 2 * E - S, "tp1": 2 * E - T1, "tp2": 2 * E - T2, "limit": True,
            "real": {"entry": E, "stop": S, "tp1": T1, "tp2": T2}, "mode": lv["mode"], "detail": detail}

BOS_FADE_ENABLED = os.getenv("BOS_FADE_ENABLED", "1").strip() == "1"

def _pine_rma(x, n):
    out = np.full(len(x), np.nan)
    if len(x) < n: return out
    out[n - 1] = np.nanmean(x[:n])
    for i in range(n, len(x)):
        out[i] = (out[i - 1] * (n - 1) + x[i]) / n
    return out

def _pine_ema(x, n):
    out = np.full(len(x), np.nan)
    if len(x) < n: return out
    out[n - 1] = np.mean(x[:n]); a = 2.0 / (n + 1)
    for i in range(n, len(x)):
        out[i] = a * x[i] + (1 - a) * out[i - 1]
    return out

# =========================================================
# RANKED S/R ZONES & CHANNEL
# =========================================================
SR_PIVOT_LENGTH = int(os.getenv("SR_PIVOT_LENGTH", "5"))
SR_MIN_PIVOT_ATR = float(os.getenv("SR_MIN_PIVOT_ATR", "0.15"))
SR_ABSORB_ATR = float(os.getenv("SR_ABSORB_ATR", "0.55"))
SR_ZONE_WIDTH_ATR = float(os.getenv("SR_ZONE_WIDTH_ATR", "0.6"))
SR_BREAK_BUFFER_ATR = float(os.getenv("SR_BREAK_BUFFER_ATR", "0.12"))
SR_MAX_ZONES = int(os.getenv("SR_MAX_ZONES", "60"))
SR_TREND_EMA = int(os.getenv("SR_TREND_EMA", "50"))
SR_VOL_MA = int(os.getenv("SR_VOL_MA", "20"))
SR_EXCURSION_BARS = 20
SR5_TOP_N = int(os.getenv("SR5_TOP_N", "5"))

def sr_find_zones(df):
    if df is None or len(df) < 60 or "atr" not in df.columns: return []
    d = df.reset_index(drop=True)
    h, l, c, v = (d[k].to_numpy(dtype=float) for k in ("high", "low", "close", "volume"))
    atr = d["atr"].to_numpy(dtype=float)
    ema_col = f"ema{SR_TREND_EMA}"
    ema_arr = d[ema_col].to_numpy(dtype=float) if ema_col in d.columns else ema(d["close"], SR_TREND_EMA).to_numpy(dtype=float)
    vma = d["volume"].rolling(SR_VOL_MA, min_periods=SR_VOL_MA).mean().to_numpy(dtype=float)
    n, piv = len(d), SR_PIVOT_LENGTH
    last_atr = atr[-1] if np.isfinite(atr[-1]) and atr[-1] > 0 else np.nan
    if not np.isfinite(last_atr): return []
    uptrend = bool(np.isfinite(ema_arr[-1]) and c[-1] > ema_arr[-1])
    zones = []
    for i in range(piv, n - piv):
        a = atr[i]
        if not (np.isfinite(a) and a > 0): continue
        wh, wl = h[i - piv:i + piv + 1], l[i - piv:i + piv + 1]
        kinds = []
        if h[i] >= wh.max() and (h[i - piv:i] < h[i]).all() and h[i] - wl.min() >= SR_MIN_PIVOT_ATR * a: kinds.append("RESISTANCE")
        if l[i] <= wl.min() and (l[i - piv:i] > l[i]).all() and wh.max() - l[i] >= SR_MIN_PIVOT_ATR * a: kinds.append("SUPPORT")
        for kind in kinds:
            zlo, zhi = (float(l[i]), float(l[i] + SR_ZONE_WIDTH_ATR * a)) if kind == "SUPPORT" else (float(h[i] - SR_ZONE_WIDTH_ATR * a), float(h[i]))
            touches, broken, prev_in = 0, False, True
            for j in range(i + piv + 1, n):
                aj = atr[j] if np.isfinite(atr[j]) and atr[j] > 0 else a
                if kind == "SUPPORT" and c[j] < zlo - SR_BREAK_BUFFER_ATR * aj: broken = True; break
                if kind == "RESISTANCE" and c[j] > zhi + SR_BREAK_BUFFER_ATR * aj: broken = True; break
                inside = bool(l[j] <= zhi and h[j] >= zlo)
                if inside and not prev_in: touches += 1
                prev_in = inside
            if broken: continue
            seg = slice(i + 1, min(n, i + 1 + SR_EXCURSION_BARS))
            excursion = ((h[seg].max() - zlo) if kind == "SUPPORT" else (zhi - l[seg].min())) / a if i + 1 < n else 0.0
            vr = float(v[i] / vma[i]) if np.isfinite(vma[i]) and vma[i] > 0 else 1.0
            zones.append({"type": kind, "low": zlo, "high": zhi, "pivot_idx": i, "touches": touches, "merged": 0,
                          "excursion_atr": float(max(0.0, excursion)), "vol_ratio": vr})
    kept = []
    for z in sorted(zones, key=lambda z: z["pivot_idx"], reverse=True):
        for k in kept:
            if k["type"] == z["type"] and max(k["low"], z["low"]) - min(k["high"], z["high"]) <= SR_ABSORB_ATR * last_atr:
                k["merged"] += 1; k["touches"] += z["touches"]; k["vol_ratio"] = max(k["vol_ratio"], z["vol_ratio"])
                k["excursion_atr"] = max(k["excursion_atr"], z["excursion_atr"]); break
        else:
            kept.append(z)
    for z in kept:
        age = n - 1 - z["pivot_idx"]
        aligned = (z["type"] == "SUPPORT" and uptrend) or (z["type"] == "RESISTANCE" and not uptrend)
        evidence = z["touches"] + z["merged"]
        z["age"] = age
        z["score"] = round(min(25.0, z["excursion_atr"] / 4.0 * 25.0) + min(20.0, z["vol_ratio"] / 2.0 * 20.0) + min(20.0, evidence * 7.0)
                           + (15.0 if aligned else 0.0) + 20.0 * max(0.0, 1.0 - age / 150.0), 1)
    kept.sort(key=lambda z: z["score"], reverse=True)
    return kept[:SR_MAX_ZONES]

def channel_features(result, lookback=24):
    out = {"channel_type": "", "channel_slope_atr": "", "channel_width_atr": ""}
    try:
        d = result.get("_df_1h")
        if d is None or len(d) < lookback + 5: return out
        sub = d.iloc[-lookback:].reset_index(drop=True)
        h, l = sub["high"].to_numpy(dtype=float), sub["low"].to_numpy(dtype=float)
        atr = safe_float(sub["atr"].iloc[-1], np.nan)
        if not (np.isfinite(atr) and atr > 0): return out
        x = np.arange(lookback, dtype=float)
        sh, ih = np.polyfit(x, h, 1)
        sl, il = np.polyfit(x, l, 1)
        slope_atr = (0.5 * (sh + sl)) / atr
        width_atr = ((sh * (lookback - 1) + ih) - (sl * (lookback - 1) + il)) / atr
        parallel = abs(sh - sl) <= 0.35 * max(abs(sh), abs(sl), 1e-9) and width_atr > 0.5
        ctype = "ASC_CHANNEL" if (parallel and slope_atr > 0.03) else ("DESC_CHANNEL" if (parallel and slope_atr < -0.03) else ("RANGE_CHANNEL" if (width_atr <= 2.2 and abs(slope_atr) <= 0.03) else "NONE"))
        out.update({"channel_type": ctype, "channel_slope_atr": round(float(slope_atr), 4), "channel_width_atr": round(float(width_atr), 2)})
    except Exception as exc:
        logger.warning("CHANNEL FEATURES ERROR | %s", exc)
    return out

def sr_features(result):
    out = {k: "" for k in SR_COLUMNS + SR5_COLUMNS}
    try:
        d = result.get("_df_1h")
        if d is None or len(d) < 60: return out
        close, atr = safe_float(d["close"].iloc[-1], np.nan), safe_float(d["atr"].iloc[-1], np.nan)
        if not (np.isfinite(close) and close > 0 and np.isfinite(atr) and atr > 0): return out
        zones = sr_find_zones(d)
        for z in zones:
            if z["low"] <= close <= z["high"]: out["sr_in_zone"] = "SUP" if z["type"] == "SUPPORT" else "RES"; break
        res = sorted((z for z in zones if z["type"] == "RESISTANCE" and z["low"] > close), key=lambda z: z["low"])[:2]
        sup = sorted((z for z in zones if z["type"] == "SUPPORT" and z["high"] < close), key=lambda z: -z["high"])[:2]
        for side, lst, edge in (("res", res, "low"), ("sup", sup, "high")):
            for k, z in enumerate(lst, 1):
                out[f"sr_{side}{k}_dist_atr"] = round(abs(z[edge] - close) / atr, 2)
                out[f"sr_{side}{k}_score"] = z["score"]
                out[f"sr_{side}{k}_touches"] = int(z["touches"] + z["merged"])
        top = zones[:SR5_TOP_N]
        for z in top:
            if z["low"] <= close <= z["high"]: out["sr5_in_zone"] = "SUP" if z["type"] == "SUPPORT" else "RES"; break
        r5 = sorted((z for z in top if z["type"] == "RESISTANCE" and z["low"] > close), key=lambda z: z["low"])[:1]
        s5 = sorted((z for z in top if z["type"] == "SUPPORT" and z["high"] < close), key=lambda z: -z["high"])[:1]
        if r5: out["sr5_res_dist_atr"], out["sr5_res_score"] = round(abs(r5[0]["low"] - close) / atr, 2), r5[0]["score"]
        if s5: out["sr5_sup_dist_atr"], out["sr5_sup_score"] = round(abs(s5[0]["high"] - close) / atr, 2), s5[0]["score"]
    except Exception as exc:
        logger.warning("SR FEATURES ERROR | %s", exc)
    return out

# =========================================================
# TWO ADDITIONAL SETUPS
# =========================================================
EXTRA_SETUPS_ENABLED = os.getenv("EXTRA_SETUPS_ENABLED", "1").strip() == "1"
RC_MIN_RVOL = float(os.getenv("RC_MIN_RVOL", "1.2"))
RC_LOOKBACK = int(os.getenv("RC_LOOKBACK", "40"))
RC_MAX_PULLBACK_BARS = int(os.getenv("RC_MAX_PULLBACK_BARS", "8"))
RC_TOUCH_TOL_ATR = float(os.getenv("RC_TOUCH_TOL_ATR", "0.35"))
RC_STOP_BUF_ATR = float(os.getenv("RC_STOP_BUF_ATR", "0.30"))
WR_MIN_RVOL = float(os.getenv("WR_MIN_RVOL", "1.2"))
WR_MIN_WICK_ATR = float(os.getenv("WR_MIN_WICK_ATR", "1.0"))
WR_STOP_BUF_ATR = float(os.getenv("WR_STOP_BUF_ATR", "0.25"))

def _extra_pivots(h, l, upto, lookback=40, piv=3):
    start = max(piv, upto - lookback)
    ph, pl = [], []
    for i in range(start, upto - piv + 1):
        wh, wl = h[i - piv:i + piv + 1], l[i - piv:i + piv + 1]
        if h[i] >= wh.max() and (h[i - piv:i] < h[i]).all(): ph.append(i)
        if l[i] <= wl.min() and (l[i - piv:i] > l[i]).all(): pl.append(i)
    return ph, pl

def detect_two_extra_setups(df, bull_4h):
    out = {}
    if not EXTRA_SETUPS_ENABLED or df is None or len(df) < 100: return out
    try:
        o, h, l, c, a = (df[x].to_numpy(dtype=float) for x in ("open", "high", "low", "close", "atr"))
        rvol, adx = safe_float(df["rvol"].iloc[-1]), safe_float(df["adx"].iloc[-1])
        last = len(c) - 1
        atr = float(a[last])
        if not (np.isfinite(atr) and atr > 0): return out
        ph, _ = _extra_pivots(h, l, last, lookback=RC_LOOKBACK, piv=3)
        if bull_4h and rvol >= RC_MIN_RVOL and adx >= 18 and c[last] > o[last]:
            rng = max(h[last] - l[last], 1e-9)
            if (c[last] - l[last]) / rng >= 0.6:
                for idx in reversed(ph):
                    age = last - idx
                    if age < 3 or age > RC_MAX_PULLBACK_BARS + 12 or idx + 1 >= last: continue
                    level = float(h[idx])
                    if c[idx + 1:last].max() < level * 1.005: continue
                    if l[last] <= level + RC_TOUCH_TOL_ATR * atr and c[last] > level:
                        stop = min(l[last], level) - RC_STOP_BUF_ATR * atr
                        if stop > 0 and c[last] > stop and (c[last] - stop) / c[last] <= MAX_SL_PCT:
                            risk = c[last] - stop
                            out["RETEST_CONT_LONG"] = {"direct": True, "entry": float(c[last]), "stop": float(stop),
                                                       "tp1": float(c[last] + 1.5 * risk), "tp2": float(c[last] + 3.0 * risk),
                                                       "detail": f"RETEST_CONT_LONG | lvl {format_price(level)} | RVOL {rvol:.1f}x"}
                            break
        if rvol >= WR_MIN_RVOL and c[last] < o[last]:
            rng = max(h[last] - l[last], 1e-9)
            upper_wick = h[last] - max(o[last], c[last])
            recent_hi = float(h[max(0, last - 20):last].max()) if last >= 1 else float(h[last])
            tested_hi = bool(h[last] >= recent_hi - 0.5 * atr)
            near_swing_hi = tested_hi and (any(abs(float(h[i]) - recent_hi) <= 0.5 * atr for i in ph) if ph else True)
            if upper_wick >= WR_MIN_WICK_ATR * atr and (c[last] - l[last]) / rng <= 0.45 and near_swing_hi:
                entry = float(c[last])
                stop_real = float(h[last] + WR_STOP_BUF_ATR * atr)
                risk = stop_real - entry
                if risk > 0 and (risk / entry) <= MAX_SL_PCT:
                    tp1_real, tp2_real = float(entry - 1.5 * risk), float(entry - 3.0 * risk)
                    out["WICK_REJECTION_SHORT"] = {"direct": True, "entry": entry, "stop": float(2 * entry - stop_real),
                                                   "tp1": float(2 * entry - tp1_real), "tp2": float(2 * entry - tp2_real),
                                                   "limit": False, "real": {"entry": entry, "stop": stop_real, "tp1": tp1_real, "tp2": tp2_real},
                                                   "detail": f"WICK_REJECTION_SHORT | wick {upper_wick / atr:.1f} ATR | RVOL {rvol:.1f}x"}
    except Exception as exc:
        logger.warning("EXTRA SETUPS ERROR: %s", exc)
    return out

# =========================================================
# BITPROFIT 1H SETUPS (LONG & SHORT — NON-REPAINT CLOSE)
# =========================================================
BP_ENABLED = os.getenv("BP_1H_ENABLED", "1").strip() == "1"
BP_T3_FAST = int(os.getenv("BP_T3_FAST", "10"))
BP_T3_SLOW = int(os.getenv("BP_T3_SLOW", "21"))
BP_T3_VFAST = float(os.getenv("BP_T3_VFAST", "0.7"))
BP_T3_VSLOW = float(os.getenv("BP_T3_VSLOW", "0.5"))
BP_ICHI_TENKAN = int(os.getenv("BP_ICHI_TENKAN", "7"))
BP_ICHI_KIJUN = int(os.getenv("BP_ICHI_KIJUN", "14"))
BP_ICHI_TMULT = float(os.getenv("BP_ICHI_TMULT", "1.8"))
BP_ICHI_KMULT = float(os.getenv("BP_ICHI_KMULT", "3.0"))
BP_CHAN_H = float(os.getenv("BP_CHAN_H", "10.0"))
BP_CHAN_MULT = float(os.getenv("BP_CHAN_MULT", "2.8"))
BP_STOP_BUF_ATR = float(os.getenv("BP_STOP_BUF_ATR", "0.30"))
BP_ZONE_TOL_ATR = float(os.getenv("BP_ZONE_TOL_ATR", "0.60"))
BP_MIN_RVOL = float(os.getenv("BP_MIN_RVOL", "1.0"))
BP_CHAN_LOOKBACK = int(os.getenv("BP_CHAN_LOOKBACK", "3"))

def _bp_t3ma(series, length, vfactor):
    s = pd.Series(series, dtype=float)
    e1 = ema(s, length)
    e2 = ema(e1, length)
    e3 = ema(e2, length)
    e4 = ema(e3, length)
    e5 = ema(e4, length)
    e6 = ema(e5, length)
    b = float(vfactor)
    c1 = -b**3
    c2 = 3 * b**2 + 3 * b**3
    c3 = -6 * b**2 - 3 * b - 3 * b**3
    c4 = 1 + 3 * b + b**3 + 3 * b**2
    return (c1 * e6 + c2 * e5 + c3 * e4 + c4 * e3).to_numpy(dtype=float)

def _bp_superichi_line(df, length, mult_val):
    high, low, close = (df[k].to_numpy(dtype=float) for k in ("high", "low", "close"))
    n = len(df)
    pc = np.r_[close[0], close[:-1]]
    tr = np.maximum(high - low, np.maximum(np.abs(high - pc), np.abs(low - pc))); tr[0] = high[0] - low[0]
    atr = _pine_rma(tr, length)
    out = np.full(n, np.nan)
    upper = lower = max_v = min_v = np.nan
    spt_prev = np.nan
    os_val = 0
    for i in range(n):
        a = atr[i] if np.isfinite(atr[i]) else (high[i] - low[i])
        hl2 = 0.5 * (high[i] + low[i])
        up, dn = hl2 + a * mult_val, hl2 - a * mult_val
        if i == 0 or not np.isfinite(upper):
            upper, lower, max_v, min_v = up, dn, close[i], close[i]
            os_val = 0
            spt = upper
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

def _bp_channel_series(close, h_smooth=BP_CHAN_H, mult_val=BP_CHAN_MULT, win=200, mae_len=100):
    n = len(close)
    upper = np.full(n, np.nan); lower = np.full(n, np.nan)
    if n < win + mae_len: return upper, lower
    idx = np.arange(win, dtype=float)
    w = np.exp(-(idx**2) / (2.0 * h_smooth * h_smooth)); w /= w.sum()
    out = np.full(n, np.nan)
    start = n - (mae_len + 6)
    for t in range(max(win - 1, start), n):
        out[t] = float(np.dot(close[t - win + 1:t + 1][::-1], w))
    ad = np.abs(close - out)
    for t in range(max(win - 1, start) + mae_len - 1, n):
        seg = ad[t - mae_len + 1:t + 1]
        if np.all(np.isfinite(seg)):
            m = float(seg.mean()) * mult_val
            upper[t], lower[t] = out[t] + m, out[t] - m
    return upper, lower

def _bp_structure_blocks(o, h, l, c, sens_pct=0.35, max_active=4):
    n = len(c)
    bull, bear = [], []
    last_block = None
    for i in range(5, n):
        pc = (o[i] - o[i - 4]) / o[i - 4] * 100.0 if o[i - 4] != 0 else 0.0
        pc_prev = (o[i - 1] - o[i - 5]) / o[i - 5] * 100.0 if o[i - 5] != 0 else 0.0
        can = last_block is None or (i - last_block > 5)
        if can and pc_prev >= -sens_pct and pc < -sens_pct:
            for k in range(1, 16):
                if i - k >= 0 and c[i - k] > o[i - k]:
                    bear.append((l[i - k], h[i - k]))
                    while len(bear) > max_active: bear.pop(0)
                    last_block = i
                    break
        if can and pc_prev <= sens_pct and pc > sens_pct:
            for k in range(1, 16):
                if i - k >= 0 and c[i - k] < o[i - k]:
                    bull.append((l[i - k], h[i - k]))
                    while len(bull) > max_active: bull.pop(0)
                    last_block = i
                    break
        if bear:
            bear = [b for b in bear if not (c[i - 1] > b[1])]
            bull = [b for b in bull if not (c[i - 1] < b[0])]
    return bull, bear

def detect_bitprofit_1h_setups(df_1h, btc_regime=""):
    out = {}
    if not BP_ENABLED or df_1h is None or len(df_1h) < 220: return out
    try:
        d = df_1h.reset_index(drop=True)
        o, h, l, c, atr_arr = (d[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close", "atr"))
        last = len(d) - 1
        price, atr = float(c[last]), float(atr_arr[last])
        rvol = safe_float(d["rvol"].iloc[-1]) if "rvol" in d.columns else 1.0
        if not (price > 0 and np.isfinite(atr) and atr > 0) or rvol < BP_MIN_RVOL: return out
        t3_fast = _bp_t3ma(c, BP_T3_FAST, BP_T3_VFAST)
        t3_slow = _bp_t3ma(c, BP_T3_SLOW, BP_T3_VSLOW)
        ribbon_bull = bool(t3_fast[last] > t3_slow[last] and t3_fast[last] > t3_fast[last - 1])
        ribbon_bear = bool(t3_fast[last] < t3_slow[last] and t3_fast[last] < t3_fast[last - 1])
        tenkan = _bp_superichi_line(d, BP_ICHI_TENKAN, BP_ICHI_TMULT)
        kijun = _bp_superichi_line(d, BP_ICHI_KIJUN, BP_ICHI_KMULT)
        ichi_bull = bool(tenkan[last - 1] <= kijun[last - 1] and tenkan[last] > kijun[last])
        ichi_bear = bool(tenkan[last - 1] >= kijun[last - 1] and tenkan[last] < kijun[last])
        up_s, lo_s = _bp_channel_series(c)
        chan_bull = chan_bear = False
        for j in range(last, last - BP_CHAN_LOOKBACK, -1):
            if j >= 1 and np.isfinite(lo_s[j]) and np.isfinite(lo_s[j - 1]):
                if c[j] < lo_s[j] and c[j - 1] > lo_s[j - 1]: chan_bull = True
                if c[j] > up_s[j] and c[j - 1] < up_s[j - 1]: chan_bear = True
        zones = sr_find_zones(d)
        bull_blocks, bear_blocks = _bp_structure_blocks(o, h, l, c)
        tol = BP_ZONE_TOL_ATR * atr
        near_sup = any((b[0] - tol) <= price <= (b[1] + tol) for b in bull_blocks)
        near_res = any((b[0] - tol) <= price <= (b[1] + tol) for b in bear_blocks)
        rng = max(h[last] - l[last], 1e-9)
        cpos = (c[last] - l[last]) / rng
        if ribbon_bull and (near_sup or chan_bull) and (ichi_bull or chan_bull) and c[last] > o[last] and cpos >= 0.55:
            stop = float(np.min(l[max(0, last - 8):last + 1])) - BP_STOP_BUF_ATR * atr
            risk = price - stop
            if stop > 0 and risk > 0 and (risk / price) <= MAX_SL_PCT:
                res_above = sorted([z["low"] for z in zones if z["type"] == "RESISTANCE" and z["low"] > price + 1.2 * risk])
                tp1 = float(res_above[0]) if res_above and (res_above[0] - price) <= 3.0 * risk else price + 1.5 * risk
                tp2 = max(price + 3.0 * risk, tp1 + risk)
                out["BITPROFIT_LONG_1H"] = {"direct": True, "entry": price, "stop": float(stop), "tp1": float(tp1), "tp2": float(tp2),
                                            "detail": f"BP 1H LONG | T3MA bull | {'BLOCK' if near_sup else 'CHAN'} | {'ICHI' if ichi_bull else 'BAND'}"}
        if ribbon_bear and str(btc_regime).upper() != "BULLISH" and (near_res or chan_bear) and (ichi_bear or chan_bear) and c[last] < o[last] and cpos <= 0.45:
            stop_real = float(np.max(h[max(0, last - 8):last + 1])) + BP_STOP_BUF_ATR * atr
            risk = stop_real - price
            if risk > 0 and (risk / price) <= MAX_SL_PCT:
                sup_below = sorted([z["high"] for z in zones if z["type"] == "SUPPORT" and z["high"] < price - 1.2 * risk], reverse=True)
                tp1_real = float(sup_below[0]) if sup_below and (price - sup_below[0]) <= 3.0 * risk else price - 1.5 * risk
                tp2_real = min(price - 3.0 * risk, tp1_real - risk)
                if tp2_real > 0:
                    out["BITPROFIT_SHORT_1H"] = {"direct": True, "entry": price, "stop": float(2 * price - stop_real),
                                                 "tp1": float(2 * price - tp1_real), "tp2": float(2 * price - tp2_real),
                                                 "limit": False, "real": {"entry": price, "stop": stop_real, "tp1": tp1_real, "tp2": tp2_real},
                                                 "detail": f"BP 1H SHORT | T3MA bear | {'BLOCK' if near_res else 'CHAN'} | {'ICHI' if ichi_bear else 'BAND'}"}
    except Exception as exc:
        logger.warning("BITPROFIT 1H SETUPS ERROR: %s", exc)
    return out

# ICHI 1H SETUPS (LONG & SHORT) — BITPROFIT V4 SuperIchi cross + ribbon, closed candle only
ICHI_ENABLED = os.getenv("ICHI_1H_ENABLED", "1").strip() == "1"
ICHI_TENKAN = int(os.getenv("ICHI_TENKAN", "12"))
ICHI_SWING_BARS = int(os.getenv("ICHI_SWING_BARS", "24"))
ICHI_PRE_BARS = int(os.getenv("ICHI_PRE_BARS", "48"))
ICHI_MIN_MOVE_ATR = float(os.getenv("ICHI_MIN_MOVE_ATR", "3.0"))
ICHI_MIN_RANGE_ATR = float(os.getenv("ICHI_MIN_RANGE_ATR", "5.0"))
ICHI_OPP_BARS = int(os.getenv("ICHI_OPP_BARS", "12"))
ICHI_STOP_BUF_ATR = float(os.getenv("ICHI_STOP_BUF_ATR", "0.30"))

ICHI_MIN_ROOM_R = float(os.getenv("ICHI_MIN_ROOM_R", "1.0"))
ICHI_TP_BUF_ATR = float(os.getenv("ICHI_TP_BUF_ATR", "0.10"))
ICHI_SHADOW_LOG_ENABLED = os.getenv("ICHI_SHADOW_LOG_ENABLED", "1").strip() == "1"
ICHI_SEND_TELEGRAM = os.getenv("ICHI_SEND_TELEGRAM", "0").strip() == "1"

def _ichi_v4_blocks(o, h, l, c, sens_pct=0.30):
    bull, bear = [], []
    created_bear = created_bull = False
    cross_idx = None
    for i in range(5, len(c)):
        pc = (o[i] - o[i - 4]) / o[i - 4] * 100.0
        pc_prev = (o[i - 1] - o[i - 5]) / o[i - 5] * 100.0
        prev_idx = cross_idx
        down = pc < -sens_pct and pc_prev >= -sens_pct
        up = pc > sens_pct and pc_prev <= sens_pct
        if down: created_bear, cross_idx = True, i
        if up: created_bull, cross_idx = True, i
        fire = prev_idx is None or cross_idx - prev_idx > 5
        for created, green, store in ((created_bear, True, bear), (created_bull, False, bull)):
            if created and fire:
                for k in range(4, 16):
                    if i - k >= 0 and ((c[i - k] > o[i - k]) if green else (c[i - k] < o[i - k])):
                        store.append((float(l[i - k]), float(h[i - k])))
                        break
        bear = [b for b in bear if not (c[i - 1] > b[1])]
        bull = [b for b in bull if not (c[i - 1] < b[0])]
    return bull, bear

def compute_ichi_meta(df_1h, direction, tenkan, kijun):
    meta = {k: "" for k in ICHI_META_COLUMNS}
    try:
        if df_1h is None or len(df_1h) < 60:
            return meta
        d = df_1h.reset_index(drop=True)
        c = d["close"].to_numpy(dtype=float)
        atr_arr = d["atr"].to_numpy(dtype=float) if "atr" in d.columns else np.full(len(d), np.nan)
        last = len(d) - 1
        price, atr = float(c[last]), float(atr_arr[last])
        if not (price > 0 and np.isfinite(atr) and atr > 0):
            return meta
        zones = sr_find_zones(d) if "sr_find_zones" in globals() else []
        zone_ctx = "MID_RANGE"
        for z in zones:
            if z["low"] <= price <= z["high"]:
                zone_ctx = "AT_SUPPORT" if z["type"] == "SUPPORT" else "AT_RESIST"
                break
        if zone_ctx == "MID_RANGE" and zones:
            near_res = [z for z in zones if z["type"] == "RESISTANCE" and 0 <= (z["low"] - price) / atr <= 1.2]
            near_sup = [z for z in zones if z["type"] == "SUPPORT" and 0 <= (price - z["high"]) / atr <= 1.2]
            if near_res and not near_sup:
                zone_ctx = "NEAR_RESIST"
            elif near_sup and not near_res:
                zone_ctx = "NEAR_SUPPORT"
        meta["ichi_zone_ctx"] = zone_ctx
        comp = d["compression"].to_numpy(dtype=bool) if "compression" in d.columns else np.zeros(len(d), dtype=bool)
        meta["ichi_squeeze"] = int(bool(comp[-5:].any()))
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
        ema20 = float(d["ema20"].iloc[-1]) if "ema20" in d.columns else price
        meta["ichi_ext_atr"] = round((price - ema20) / atr, 2)
        ema50 = float(d["ema50"].iloc[-1]) if "ema50" in d.columns else price
        meta["ichi_struct_align"] = "ALIGN" if ((price > ema50) == is_long) else "COUNTER"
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
        tenkan = _bp_superichi_line(d, ICHI_TENKAN, 2.0)
        kijun = _bp_superichi_line(d, 26, 4.0)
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
        dists = [max(sign * ((lo_ if is_long else hi_) - price), 0.0) for lo_, hi_ in ahead_boxes
                 if sign * ((hi_ if is_long else lo_) - price) >= 0]
        room = min(dists) if dists else None
        if room is not None and room < ICHI_MIN_ROOM_R * risk: return out
        d1 = room - ICHI_TP_BUF_ATR * atr if room is not None and room <= 3.0 * risk else 1.5 * risk
        if d1 <= 0: return out
        tp1_real = price + sign * float(d1)
        tp2_real = price + sign * max(3.0 * risk, float(d1) + risk)
        if tp2_real <= 0: return out
        detail = f"ICHI 1H {'LONG' if is_long else 'SHORT'} | cross + ribbon | swing {last - j} bars ago | move {move / atr:.1f} ATR"
        meta = compute_ichi_meta(d, "LONG" if is_long else "SHORT", tenkan, kijun)
        if is_long:
            out["ICHI_LONG_1H"] = {"ichi_meta": meta, "direct": True, "entry": price, "stop": float(stop_real), "tp1": float(tp1_real), "tp2": float(tp2_real), "detail": detail}
        else:
            out["ICHI_SHORT_1H"] = {"ichi_meta": meta, "direct": True, "entry": price, "stop": float(2 * price - stop_real),
                                    "tp1": float(2 * price - tp1_real), "tp2": float(2 * price - tp2_real), "limit": False,
                                    "real": {"entry": price, "stop": float(stop_real), "tp1": float(tp1_real), "tp2": float(tp2_real)}, "detail": detail}
    except Exception as exc:
        logger.warning("ICHI 1H SETUPS ERROR: %s", exc)
    return out

# LOG-ONLY: live (repainting) channel arrow of BITPROFIT V4 as it looks at the close of the candle. No Telegram.
ARROW_LOG_ENABLED = os.getenv("ARROW_LOG_ENABLED", "0").strip() == "1"

# SHORT SCALP DIRECTION-ONLY ALERT (LOGONLY)
SCALP_COMBO_B_ENABLED = os.getenv("SCALP_COMBO_B_ENABLED", "1").strip() == "1"
SCALP_COMBO_B_BODY_ATR = float(os.getenv("SCALP_COMBO_B_BODY_ATR", "1.0"))
SCALP_COMBO_B_CLOSE_POS = float(os.getenv("SCALP_COMBO_B_CLOSE_POS", "0.8"))
SCALP_COMBO_B_PREV_BODY_ATR = float(os.getenv("SCALP_COMBO_B_PREV_BODY_ATR", "0.9"))

def detect_live_arrow(df_1h, h_smooth=8.0, mult=3.0):
    """Returns 'ARROW_LONG' / 'ARROW_SHORT' / None for the last closed candle."""
    if df_1h is None or len(df_1h) < 250: return None
    src = df_1h["close"].to_numpy(dtype=float)[-500:][::-1]
    n = len(src)
    idx = np.arange(n, dtype=float)
    k = np.exp(-((idx[:, None] - idx[None, :]) ** 2) / (2.0 * h_smooth * h_smooth))
    y = (k @ src) / k.sum(axis=1)
    sae = float(np.abs(src - y).sum()) / (n - 1) * mult
    if src[0] < y[0] - sae and src[1] > y[0] - sae: return "ARROW_LONG"
    if src[0] > y[0] + sae and src[1] < y[0] + sae: return "ARROW_SHORT"
    return None

def detect_short_scalp_combo_b(df_1h):
    if not SCALP_COMBO_B_ENABLED or df_1h is None or len(df_1h) < 252:
        return None
    if detect_live_arrow(df_1h) != "ARROW_SHORT":
        return None
    d = df_1h.reset_index(drop=True)
    last, prev = d.iloc[-1], d.iloc[-2]
    atr = safe_float(last.get("atr"), np.nan)
    if not (np.isfinite(atr) and atr > 0):
        return None
    o, h, l, c = map(safe_float, (last["open"], last["high"], last["low"], last["close"]))
    rng = h - l
    if rng <= 0:
        return None
    body_atr = abs(c - o) / atr
    close_pos = (c - l) / rng
    prev_body_atr = abs(safe_float(prev["close"]) - safe_float(prev["open"])) / atr
    if (
        body_atr >= SCALP_COMBO_B_BODY_ATR
        and close_pos >= SCALP_COMBO_B_CLOSE_POS
        and prev_body_atr <= SCALP_COMBO_B_PREV_BODY_ATR
    ):
        return {"body_atr": body_atr, "close_pos": close_pos, "prev_body_atr": prev_body_atr}
    return None

def notify_short_scalp_combo_b(symbol, result, sent_keys=None):
    df_1h = result.get("_df_1h")
    metrics = detect_short_scalp_combo_b(df_1h)
    if not metrics:
        return False
    candle_ts = int(result["candle_ts"])
    key = make_key(symbol, candle_ts, "SHORT_SCALP_DIR")
    if sent_keys is not None and key in sent_keys:
        return False

    utc_dt = pd.Timestamp(candle_ts + TF_MS["1H"], unit="ms", tz="UTC")
    teh_dt = utc_dt + pd.Timedelta(hours=3, minutes=30)
    text = (
        f"📉 <b>SHORT SCALP (1H)</b> | <code>{html_escape(symbol)}</code>\n"
        f"• Time: {utc_dt:%Y-%m-%d %H:%M} UTC | {teh_dt:%Y-%m-%d %H:%M} TEH\n"
        f"• Filter: ARROW_SHORT + body≥1 ATR + close≥0.8 + prev_body≤0.9\n"
        f"• Mode: Direction-only (LOGONLY)"
    )
    if not send_telegram(text):
        return False
    if sent_keys is not None:
        sent_keys.add(key)

    r = dict(result)
    r.update({
        "signals": ["SHORT_SCALP_DIR"],
        "new_setups": {},
        "plans": {},
        "strength": 0,
        "entry_type": "",
        "stop_loss": np.nan,
        "target_1": np.nan,
        "target_2": np.nan,
    })
    upsert_log(symbol, r, delivery="logonly")
    return True

def log_live_arrow(symbol, result):
    """Write one silent row (delivery='logonly'): stop behind the arrow candle, TP 1.5R / 3R."""
    if not ARROW_LOG_ENABLED: return False
    try:
        d = result.get("_df_1h")
        name = detect_live_arrow(d)
        if not name: return False
        price, atr = float(d["close"].iloc[-1]), float(d["atr"].iloc[-1])
        if not (price > 0 and np.isfinite(atr) and atr > 0): return False
        sign = 1.0 if name == "ARROW_LONG" else -1.0
        stop = float(d["low"].iloc[-1]) - 0.3 * atr if sign > 0 else float(d["high"].iloc[-1]) + 0.3 * atr
        risk = sign * (price - stop)
        if not (stop > 0 and risk > 0): return False
        r = dict(result)
        r.update({"signals": [name], "new_setups": {}, "plans": {}, "strength": 0, "price": price, "entry_type": "",
                  "stop_loss": stop, "target_1": price + sign * 1.5 * risk, "target_2": price + sign * 3.0 * risk})
        upsert_log(symbol, r, delivery="logonly")
        return True
    except Exception as exc:
        logger.warning("ARROW LOG ERROR | %s | %s", symbol, exc); return False

def log_ichi_shadow(symbol, result):
    if not ICHI_SHADOW_LOG_ENABLED or "upsert_log" not in globals():
        return 0
    raw_ichi = {k: v for k, v in (result.get("_ichi_raw") or {}).items()}
    if not raw_ichi:
        return 0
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

def detect_silent_signals(df):
    try:
        o, h, l, c, v = (df[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close", "volume"))
        n = len(c)
        if n < 230: return {}
        pc = np.r_[c[0], c[:-1]]
        tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc))); tr[0] = h[0] - l[0]
        atr = _pine_rma(tr, 14)
        chg = np.r_[np.nan, np.diff(c)]
        gain, loss = np.where(np.isnan(chg), 0, np.clip(chg, 0, None)), np.where(np.isnan(chg), 0, np.clip(-chg, 0, None))
        ag, al = _pine_rma(gain, 14), _pine_rma(loss, 14)
        with np.errstate(divide="ignore", invalid="ignore"):
            rsi = np.where(al == 0, 100.0, 100.0 - 100.0 / (1.0 + ag / al))
        volma = pd.Series(v).rolling(20).mean().to_numpy()
        ema200 = _pine_ema(c, 200)
        last_high = last_low = last_low_prev = np.nan
        last_sweep = last_bosbuy = last_early2 = None
        ob_top = ob_bottom = np.nan
        out_bos = out_lit = False
        info = {}
        for i in range(n):
            prev_last_low = last_low
            if i >= 10:
                p = i - 5
                if h[p] > h[p - 5:p].max() and h[p] >= h[p + 1:i + 1].max(): last_high = h[p]
                if l[p] < l[p - 5:p].min() and l[p] <= l[p + 1:i + 1].min(): last_low = l[p]
            bos = bool(np.isfinite(last_high) and i >= 1 and c[i] > last_high and c[i - 1] <= last_high)
            prev_swing_low = l[i - 20:i].min() if i >= 20 else np.nan
            sweep = bool(np.isfinite(prev_swing_low) and l[i] < prev_swing_low and c[i] > prev_swing_low and c[i] > o[i])
            if sweep: last_sweep = i
            recent_sweep = last_sweep is not None and (i - last_sweep) <= 10
            higher_low = bool(np.isfinite(last_low) and np.isfinite(prev_last_low) and last_low > prev_last_low)
            a = atr[i]
            if not np.isfinite(a): continue
            vol_ok = bool(np.isfinite(volma[i]) and v[i] >= volma[i] * 1.2)
            if bos and c[i] > o[i] and (c[i] - o[i]) >= a * 0.5 and vol_ok and i >= 10:
                for k in range(1, 11):
                    if c[i - k] < o[i - k]: ob_top, ob_bottom = o[i - k], l[i - k]; break
            bb_cool = last_bosbuy is None or (i - last_bosbuy) > 10
            bos_buy = bool((recent_sweep or higher_low) and bos and c[i] > o[i] and bb_cool)
            if bos_buy: last_bosbuy = i
            rng = h[i] - l[i]
            vr = (v[i] / volma[i]) if np.isfinite(volma[i]) and volma[i] > 0 else 0.0
            ob_touch = bool(np.isfinite(ob_top) and l[i] <= ob_top and c[i] >= ob_bottom)
            setup2 = bool((recent_sweep or higher_low or ob_touch) and 45 <= rsi[i] <= 75 and vr >= 1.0 and c[i] > o[i]
                          and rng > 0 and c[i] >= l[i] + rng * 0.6 and np.isfinite(ema200[i]) and c[i] > ema200[i])
            cool2 = last_early2 is None or (i - last_early2) >= 8
            lightning = bool(setup2 and cool2)
            if lightning: last_early2 = i
            if i == n - 1:
                out_bos, out_lit = bos_buy, lightning
                info = {"sweep_age": (i - last_sweep) if last_sweep is not None else -1, "recent_sweep": recent_sweep,
                        "higher_low": higher_low, "bos": bos, "ob_touch": ob_touch, "vol_ratio": vr, "rsi": float(rsi[i]), "atr": float(a)}
        res = {}
        price, a = float(c[-1]), info.get("atr", np.nan)
        if not (out_bos or out_lit) or not (np.isfinite(a) and a > 0 and price > 0): return {}
        stop = min(float(l[-1]) - 0.2 * a, price - 0.5 * a)
        capped = False
        if (price - stop) > price * MAX_SL_PCT: stop, capped = price * (1 - MAX_SL_PCT), True
        risk = price - stop
        plan = {"entry": price, "stop": float(stop), "tp1": price + MSG_TP1_R * risk, "tp2": price + MSG_TP2_R * risk, "zone_low": None, "zone_high": None}
        det = (f"silent | sweep_age {info['sweep_age']} | recent_sweep {int(info['recent_sweep'])} | higher_low {int(info['higher_low'])} | "
               f"bos {int(info['bos'])} | ob_touch {int(info['ob_touch'])} | vol {info['vol_ratio']:.2f}x | rsi {info['rsi']:.1f}" + (" | stop capped" if capped else ""))
        if out_bos: res["BOS_BUY"] = dict(plan, detail=det)
        if out_lit: res["LIGHTNING"] = dict(plan, detail=det)
        return res
    except Exception as exc:
        logger.warning("SILENT DETECT ERROR: %s", exc)
        return {}

# =========================================================
# V36 QUALITY GATE
# =========================================================
def _gate_features(result):
    out = {"body": np.nan, "close_pos": np.nan, "vol_prev": np.nan,
           "btc_score": float(safe_float(result.get("btc_score"), 0)), "rs_pct": safe_float(result.get("rs"), np.nan),
           "session": "", "hid": False}
    try:
        d = result.get("_df_1h")
        if d is None or len(d) < 60: return out
        d = d.reset_index(drop=True)
        last, prev = d.iloc[-1], d.iloc[-2]
        atr = safe_float(last.get("atr"), np.nan)
        if np.isfinite(atr) and atr > 0: out["body"] = abs(safe_float(last["close"]) - safe_float(last["open"])) / atr
        out["close_pos"] = safe_float(last.get("close_position"), 0.5)
        pv, sv = safe_float(prev.get("volume"), np.nan), safe_float(last.get("volume"), np.nan)
        if np.isfinite(pv) and pv > 0 and np.isfinite(sv): out["vol_prev"] = sv / pv
        hr = pd.Timestamp(int(result["candle_ts"]) + TF_MS["1H"], unit="ms", tz="UTC").hour
        out["session"] = "ASIA" if hr < 7 else "LONDON" if hr < 13 else "NEW_YORK" if hr < 21 else "LATE"
        _, h, l, c, v = (d[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close", "volume"))
        cs = pd.Series(c)
        macd = cs.ewm(span=12, adjust=False).mean() - cs.ewm(span=26, adjust=False).mean()
        hist = (macd - macd.ewm(span=9, adjust=False).mean()).to_numpy()
        obv = np.cumsum(np.sign(np.diff(c, prepend=c[0])) * v)
        series = {"rsi": d["rsi"].to_numpy(dtype=float), "macd": hist, "obv": obv}
        out["hid"] = any(_s1_divergence(l, h, series[k])[0] == "HID" for k in series)
    except Exception as exc:
        logger.warning("GATE FEATURES ERROR | %s | %s", result.get("candle_ts"), exc)
    return out

TD_TEST_SETUPS = {
    "BULL_ENGULF", "BEAR_ENGULF", "LIGHTNING", "SETUP_1_VARIABLE_OB_SHORT", "SETUP_2_W_PATTERN_LONG",
    "SETUP_3_TREND3_LONG", "SETUP_3_TREND3_LIQUIDITY_SWEEP", "SETUP_3_PB_LONG", "RETEST_CONT_LONG",
    "WICK_REJECTION_SHORT", "BITPROFIT_LONG_1H", "BITPROFIT_SHORT_1H",
    "ICHI_LONG_1H", "ICHI_SHORT_1H"
}

def _quality_check(result, name):
    if name == "BASE_BREAK": return True, "accept:bb_short_test", 0
    if name == "BOS_FADE": return True, "accept:bos_fade_test", 0
    if name in TD_TEST_SETUPS: return True, "accept:td_test", 0
    f = _gate_features(result)
    body, close_pos, vol_prev = f["body"], f["close_pos"], f["vol_prev"]
    btc_score, rs_pct, session, hid = f["btc_score"], f["rs_pct"], f["session"], f["hid"]
    btc_ok = str(result.get("btc_regime", "")).upper() != "BEARISH"
    body_ok = bool(np.isfinite(body) and body >= QG_STAR_MIN_BODY_ATR)
    stars = 3 if (hid and body_ok and btc_ok) else 2
    result.setdefault("_qchecks", {})[name] = {"hid": bool(hid), "body": bool(body_ok), "btc": bool(btc_ok)}
    if name == "W_NECKLINE":
        if session == QG_WN_BLOCKED_SESSION: return False, "reject:wn_new_york_session", 0
        if not (np.isfinite(btc_score) and btc_score >= QG_WN_MIN_BTC_SCORE): return False, "reject:wn_btc_score", 0
        if not (np.isfinite(vol_prev) and vol_prev >= QG_WN_MIN_VOL_RATIO_PREV): return False, "reject:wn_vol_ratio_prev", 0
        if not (np.isfinite(rs_pct) and rs_pct >= QG_WN_MIN_RS): return False, "reject:wn_rs", 0
        return True, "accept:wn", stars
    if name == "RANGE_SPRING":
        if session == QG_RS_BLOCKED_SESSION: return False, "reject:rs_late_session", 0
        if not (np.isfinite(close_pos) and close_pos >= QG_RS_MIN_CLOSE_POS): return False, "reject:rs_close_pos", 0
        if not (np.isfinite(body) and body >= QG_RS_MIN_BODY_ATR): return False, "reject:rs_body_atr", 0
        return True, "accept:rs", stars
    if name == "BULL_FLAG":
        if not hid: return False, "reject:bf_no_hidden_divergence", 0
        if not (np.isfinite(body) and body >= QG_BF_MIN_BODY_ATR): return False, "reject:bf_body_atr", 0
        if not btc_ok: return False, "reject:bf_btc_bearish", 0
        return True, "accept:bf", 3
    return False, "reject:not_active", 0

def _apply_quality_gate(result):
    raw = list(result.get("signals") or [])
    quality, kept = {}, []
    for name in raw:
        try:
            ok, why, stars = _quality_check(result, name)
        except Exception as exc:
            logger.warning("QUALITY GATE ERROR | %s | %s", name, exc)
            ok, why, stars = False, "reject:gate_error", 0
        result["diag"][f"QUALITY.{name}.{why}"] += 1
        if ok:
            kept.append(name)
            quality[name] = {"stars": stars, "reason": why, **((result.get("_qchecks") or {}).get(name) or {})}
    result["signals"] = kept
    result["plans"] = {k: v for k, v in result["plans"].items() if k in kept}
    result["new_setups"] = {k: v for k, v in (result.get("new_setups") or {}).items() if k in kept}
    result["quality"] = quality
    if kept:
        first = result["plans"][kept[0]]
        risk = result["price"] - first["stop"]
        result["stop_loss"] = result["price"] - risk
        result["target_1"] = result["price"] + risk * TP1_R
        result["target_2"] = result["price"] + risk * TP2_R
    return result

# =========================================================
# SIGNAL ANALYSIS
# =========================================================
def analyze_signal(df_1h, df_4h, df_1d, btc):
    raw_1h, raw_4h, raw_1d = df_1h, df_4h, df_1d
    df_1h = add_structure(add_indicators(df_1h))
    df_4h, df_1d = add_indicators(df_4h), add_indicators(df_1d)
    if len(df_1h) < 205 or len(df_4h) < 205 or len(df_1d) < MIN_AGE_DAYS:
        bump("short_history"); return None
    last, prev = df_1h.iloc[-1], df_1h.iloc[-2]
    price, high_now, low_now = safe_float(last["close"]), safe_float(last["high"]), safe_float(last["low"])
    if price <= 0: bump("bad_price"); return None
    rsi_value, rvol = safe_float(last["rsi"]), safe_float(last["rvol"])
    if safe_float(last["volume"]) <= 0 or rvol <= 0.05: bump("volume_zero"); return None
    adx_value = safe_float(last["adx"])
    plus_di, minus_di = safe_float(last["plus_di"]), safe_float(last["minus_di"])
    di_bullish = plus_di > minus_di
    close_pos = safe_float(last["close_position"], 0.5)
    atr_value = safe_float(last["atr"])
    ema20, ema50, ema200 = safe_float(last["ema20"]), safe_float(last["ema50"]), safe_float(last["ema200"])
    htf_bull_1h = price > ema200
    bull_1h = bool(htf_bull_1h)
    bull_4h = bool(safe_float(df_4h["close"].iloc[-1]) > safe_float(df_4h["ema50"].iloc[-1]))
    bull_1d = bool(safe_float(df_1d["close"].iloc[-1]) > safe_float(df_1d["ema50"].iloc[-1]))
    bull_1w = calculate_weekly_display_status(df_1d)
    htf_score = int(bull_1h) + int(bull_4h) + int(bull_1d)
    btc_score = int(btc.get("score", 0))
    rs = relative_strength(df_1h, btc.get("close_series"), RS_BARS)
    rs_strong = bool(np.isfinite(rs) and rs >= RS_MIN)
    last_sweep_idx = int(safe_float(last["last_sweep_idx"], -1))
    sweep_low_val = safe_float(last["sweep_low"], np.nan)
    last_idx = len(df_1h) - 1
    if last_sweep_idx >= 0 and np.isfinite(sweep_low_val) and sweep_low_val > 0:
        sweep_age = last_idx - last_sweep_idx
        sweep_age_str = f"{sweep_age} bars ago"
        sweep_depth_pct = ((price - sweep_low_val) / sweep_low_val) * 100.0
    else:
        sweep_age, sweep_age_str, sweep_depth_pct = -1, "None", np.nan
    support = safe_float(last["support"])
    dist_to_support_pct = (((price - support) / support) * 100.0) if support > 0 else np.nan
    dist_to_ema200_pct = (((price - ema200) / ema200) * 100.0) if ema200 > 0 else np.nan
    res_status, res_code, prev_day_high, weekly_high, monthly_high = detect_resistance_status(price, high_now, low_now, df_1d)
    diag = Counter()

    comp_prev = df_1h["compression"].iloc[:-1].to_numpy(dtype=bool)
    true_indices = np.flatnonzero(comp_prev)
    bars_since_squeeze = int((len(comp_prev) - 1) - true_indices[-1]) if len(true_indices) > 0 else -1
    prev_atr = safe_float(prev["atr"], atr_value)
    body = price - safe_float(last["open"])
    body_atr_mult = body / prev_atr if prev_atr > 0 else 0.0
    bos_now = safe_bool(last["bos"])
    range_high_10 = safe_float(df_1h["high"].iloc[-HUNTER_RANGE_LOOKBACK - 1:-1].max())
    range_break = bool(np.isfinite(range_high_10) and price > range_high_10)
    low_ref = safe_float(df_1h["low"].iloc[-25:-1].min())
    prev_close = safe_float(prev["close"])
    rise_before = (((prev_close - low_ref) / low_ref) * 100.0) if low_ref > 0 else 0.0

    signals, plans = [], {}
    arr_h, arr_l = df_1h["high"].to_numpy(dtype=float), df_1h["low"].to_numpy(dtype=float)

    def _accept(name, **kw):
        plan, why = _make_plan(price, atr=atr_value, h=arr_h, l=arr_l, **kw)
        if plan:
            plans[name] = plan; signals.append(name); diag[f"PLAN.{name}.OK"] += 1
        else:
            diag[f"PLAN.{name}.REJECT_{why}"] += 1

    new_setups = detect_new_setups(df_1h)
    silent_found = detect_silent_signals(df_1h) if BOS_FADE_ENABLED else {}
    if BOS_FADE_ENABLED:
        bos = silent_found.pop("BOS_BUY", None)
        if bos: new_setups["BOS_FADE"] = _bos_fade_setup(bos, df_1h)
    for name, det in detect_testdual_setups(raw_1h, raw_4h, raw_1d).items():
        new_setups[name] = det
    for name, det in detect_two_extra_setups(df_1h, bull_4h).items():
        new_setups[name] = det
    for name, det in detect_bitprofit_1h_setups(df_1h, btc.get("regime", "")).items():
        new_setups[name] = det

    ichi_found = detect_ichi_1h_setups(df_1h)
    ichi_raw = {}
    if ICHI_SEND_TELEGRAM:
        new_setups.update(ichi_found)
    else:
        ichi_raw = ichi_found

    for name, det in list(new_setups.items()):
        diag[f"NEW_SETUP.{name}"] += 1
        if det.get("direct"):
            plans[name] = {"entry": det["entry"], "stop": det["stop"], "tp1": det["tp1"], "tp2": det["tp2"], "detail": det.get("detail", ""),
                           "zone_low": None, "zone_high": None, "real": det.get("real"), "limit": det.get("limit", False), "mode": det.get("mode", "")}
            signals.append(name); diag[f"PLAN.{name}.OK"] += 1
            continue
        _accept(name, stop=det["stop"], hints=det.get("tp_hint"), own1=det.get("tp1"), own2=det.get("tp2"),
                detail=det.get("detail", ""), zone_low=det.get("zone_low"), zone_high=det.get("zone_high"))
        if name not in plans: new_setups.pop(name, None)
        elif det.get("leg_low") is not None and det.get("leg_high") is not None:
            plans[name]["leg_low"], plans[name]["leg_high"] = float(det["leg_low"]), float(det["leg_high"])

    max_risk = price * MAX_SL_PCT
    risk = min(atr_value * SL_ATR_MULT, max_risk) if atr_value > 0 else max_risk
    if plans: risk = price - next(iter(plans.values()))["stop"]
    stop_loss = price - risk
    target_1, target_2 = price + risk * TP1_R, price + risk * TP2_R

    result = {
        "_ichi_raw": ichi_raw,
        "price": price, "candle_ts": int(last["timestamp"]), "atr": atr_value, "rsi": rsi_value, "rvol": rvol,
        "adx": adx_value, "plus_di": plus_di, "minus_di": minus_di, "di_bullish": di_bullish,
        "htf_bull_1h": htf_bull_1h, "bull_1h": bull_1h, "bull_4h": bull_4h, "bull_1d": bull_1d,
        "bull_1w": bull_1w, "htf_score": htf_score, "btc_score": btc_score, "btc_regime": btc.get("regime", "UNAVAILABLE"),
        "btc_1h": btc.get("bull_1h", False), "btc_4h": btc.get("bull_4h", False), "btc_1d": btc.get("bull_1d", False),
        "rs": rs, "rs_strong": rs_strong, "signals": signals, "strength": 0,
        "stop_loss": stop_loss, "target_1": target_1, "target_2": target_2,
        "prev_day_high": prev_day_high, "weekly_high": weekly_high, "monthly_high": monthly_high,
        "res_status": res_status, "res_code": res_code, "dist_to_support_pct": dist_to_support_pct,
        "dist_to_ema200_pct": dist_to_ema200_pct, "sweep_age": sweep_age, "sweep_age_str": sweep_age_str,
        "sweep_depth_pct": sweep_depth_pct, "bars_since_squeeze": bars_since_squeeze, "body_atr_mult": body_atr_mult,
        "bos_now": bos_now, "range_break": range_break, "support_dist": (dist_to_support_pct if np.isfinite(dist_to_support_pct) else 999.0),
        "rise_before": rise_before, "diag": diag, "above_ema20_1h": bool(ema20 > 0 and price > ema20),
        "new_setups": new_setups, "plans": plans, "_df_1h": df_1h, "_df_4h": df_4h, "_df_1d": df_1d, "_btc": btc
    }
    return _apply_quality_gate(result) if signals else result

# =========================================================
# STRENGTH & TELEGRAM
# =========================================================
def calculate_signal_strength(result):
    weights = {k: v["weight"] for k, v in NEW_SETUP_INFO.items()}
    score = sum(weights.get(s, 0) for s in result["signals"])
    rvol, adx = safe_float(result["rvol"]), safe_float(result["adx"])
    score += 12 if rvol >= 2.0 else (8 if rvol >= 1.5 else (5 if rvol >= 1.2 else (3 if rvol >= 1.0 else 0)))
    score += 6 if adx >= 30 else (4 if adx >= 25 else (2 if adx >= 20 else 0))
    score += int(result["htf_score"]) * 3
    btc_score, btc_regime = int(result["btc_score"]), result["btc_regime"]
    if btc_regime != "UNAVAILABLE":
        score += BTC_BULLISH_BONUS_3 if btc_score >= 3 else (BTC_BULLISH_BONUS_2 if btc_score == 2 else (BTC_NEUTRAL_BONUS_1 if btc_score == 1 else BTC_BEARISH_PENALTY))
    if result["rs_strong"]:
        score += RS_BONUS
        if btc_score <= 1 and btc_regime != "UNAVAILABLE": score += RS_BEARISH_BTC_EXTRA_BONUS
    if result["di_bullish"]: score += 4
    return max(0, min(100, int(score)))

def format_price(value):
    value = safe_float(value)
    if value <= 0: return "N/A"
    if value >= 1000: return f"{value:,.1f}"
    if value >= 1: return f"{value:.4f}".rstrip("0").rstrip(".")
    return f"{value:.4g}" if value >= 1e-4 else f"{value:.3e}"

def mf_circle(text):
    t = str(text)
    if t.startswith("✅"): return "🟢 Inflow"
    if t.startswith("⚠️"): return "🟡 Overheated"
    if t.startswith("❌"): return "🔴 Outflow"
    if t.startswith("❔"): return "❔ No data"
    return "⚪ Neutral"

def symbol_link(symbol):
    base = symbol.replace("-USDT-SWAP", "")
    return f'<a href="https://www.okx.com/trade-swap/{html_escape(symbol.lower())}">{html_escape(base)}</a>'

def trade_levels(result, name):
    plan = result["plans"][name]
    price, stop = plan["entry"], plan["stop"]
    if is_short(name) and plan.get("real"):
        rl = plan["real"]
        return rl["entry"], rl["stop"], rl["tp1"], rl["tp2"], bool(plan.get("limit", False))
    if is_short(name):
        risk = price - stop
        if risk > 0: return price, price + risk, price - MSG_TP1_R * risk, price - MSG_TP2_R * risk, False
    entry, limit = price, False
    try:
        if ENTRY_MODE == "ZONE_MID":
            zl, zh = safe_float(plan.get("zone_low"), np.nan), safe_float(plan.get("zone_high"), np.nan)
            if np.isfinite(zl) and np.isfinite(zh) and zh >= zl > 0: entry, limit = 0.5 * (zl + zh), True
        elif ENTRY_MODE == "PULLBACK_050":
            atr = safe_float(result.get("atr"), np.nan)
            if np.isfinite(atr) and atr > 0: entry, limit = price - 0.5 * atr, True
        if limit and not (stop < entry < price): entry, limit = price, False
    except Exception:
        entry, limit = price, False
    if limit:
        risk = entry - stop
        return entry, stop, entry + MSG_TP1_R * risk, entry + MSG_TP2_R * risk, True
    risk = price - stop
    if ENTRY_MODE == "SIGNAL" and risk > 0:
        return price, stop, price + MSG_TP1_R * risk, price + MSG_TP2_R * risk, False
    return price, stop, plan["tp1"], plan["tp2"], False

def _bos_fade_danger(result):
    out = []
    if str(result.get("btc_regime", "")) != "UNAVAILABLE" and int(safe_float(result.get("btc_score"), 0)) > 1:
        out.append(f"BTC {int(safe_float(result.get('btc_score'), 0))}/3")
    if result.get("bull_1d"): out.append("1D 🟢")
    if result.get("bull_1w"): out.append("1W 🟢")
    return out

HELPER_EMA = int(os.getenv("HELPER_EMA", "50"))
HELPER_DIV_MAX_AGE = int(os.getenv("HELPER_DIV_MAX_AGE", "12"))

def helper_features(result):
    cached = result.get("_helper")
    if cached is not None: return cached
    out = {"div": "", "div_age": np.nan, "ema_dist": np.nan}
    try:
        d = result.get("_df_1h")
        if d is not None and len(d) >= 60:
            d = d.reset_index(drop=True)
            col = f"ema{HELPER_EMA}" if f"ema{HELPER_EMA}" in d.columns else "ema50"
            atr, ema_v, close = safe_float(d["atr"].iloc[-1], np.nan), safe_float(d[col].iloc[-1], np.nan), safe_float(d["close"].iloc[-1], np.nan)
            if np.isfinite(atr) and atr > 0 and np.isfinite(ema_v) and np.isfinite(close): out["ema_dist"] = (close - ema_v) / atr
            h, l, rsi = (d[k].to_numpy(dtype=float) for k in ("high", "low", "rsi"))
            n = len(d)
            ph, pl = _s1_pivots(h, l, S1_DIV_K)
            best = None
            if len(pl) >= 2:
                p1, p2 = pl[-2], pl[-1]
                if (p2 - p1 >= S1_DIV_MIN_GAP and p1 >= n - 1 - S1_DIV_LOOKBACK and np.isfinite(rsi[p1]) and np.isfinite(rsi[p2]) and l[p2] < l[p1] and rsi[p2] > rsi[p1]):
                    best = (p2, "BULL")
            if len(ph) >= 2:
                p1, p2 = ph[-2], ph[-1]
                if (p2 - p1 >= S1_DIV_MIN_GAP and p1 >= n - 1 - S1_DIV_LOOKBACK and np.isfinite(rsi[p1]) and np.isfinite(rsi[p2]) and h[p2] > h[p1] and rsi[p2] < rsi[p1]):
                    if best is None or p2 > best[0]: best = (p2, "BEAR")
            if best and n - 1 - best[0] <= HELPER_DIV_MAX_AGE: out["div"], out["div_age"] = best[1], n - 1 - best[0]
    except Exception as exc:
        logger.warning("HELPER FEATURES ERROR | %s", exc)
    result["_helper"] = out
    return out

def helper_align(div, short):
    if not div: return ""
    return "ALIGN" if ((div == "BEAR") == bool(short)) else "AGAINST"

def helper_lines(result, short):
    f = helper_features(result)
    al = helper_align(f["div"], short)
    mark = {"ALIGN": "✅", "AGAINST": "⚠️", "": "➖"}[al]
    name = {"BULL": "Bullish", "BEAR": "Bearish", "": "none"}[f["div"]]
    lines = [f"🧭 RSI div: {name} {mark}"]
    e = f["ema_dist"]
    if np.isfinite(e): lines.append(f"🧭 EMA{HELPER_EMA}: {abs(e):.1f} ATR {'above' if e >= 0 else 'below'}")
    return lines

def build_signal_message(symbol, result, name):
    entry, stop, t1, t2, limit = trade_levels(result, name)
    short = is_short(name)
    pct = lambda x: (x / entry - 1.0) * 100.0
    tf = lambda k: "🟢" if result[k] else "🔴"
    btc_map = {"BULLISH": "🟢 Bullish (3/3)", "MIXED-BULLISH": "🟡 Mild bull (2/3)", "WEAK": "🟠 Weak (1/3)", "BEARISH": "🔴 Bearish (0/3)"}
    rvol = safe_float(result.get("rvol"))
    rvol_text = f"{rvol:.1f}x" if rvol < 10 else f"{rvol:.0f}x"
    lines = [
        f"🔵 {symbol_link(symbol)}",
        ("🔴 SHORT" if short else "🟢 LONG") + f" | {html_escape(str(SIGNAL_INFO[name]['title']), quote=False)}",
        "",
        f"Entry{' (limit)' if limit else ''}: <code>{format_price(entry)}</code>",
        f"🛑 SL: <code>{format_price(stop)}</code> ({pct(stop):+.1f}%)",
        f"🎯 TP1: <code>{format_price(t1)}</code> ({pct(t1):+.1f}%)",
        f"🎯 TP2: <code>{format_price(t2)}</code> ({pct(t2):+.1f}%)",
        "",
        f"📊 Vol <b>{rvol_text}</b> | RSI <b>{safe_float(result.get('rsi')):.1f}</b> | ADX <b>{safe_float(result.get('adx')):.1f}</b>",
        f"📅 4H {tf('bull_4h')} | 1D {tf('bull_1d')} | 1W {tf('bull_1w')}",
        f"₿ BTC: {btc_map.get(str(result.get('btc_regime')), '⚪ N/A')}",
        f"💵 {mf_circle(result.get('money_flow_status', ''))}",
    ] + helper_lines(result, short)
    if name == "BOS_FADE":
        danger = _bos_fade_danger(result)
        if danger: lines += ["", "🚨 DANGER: " + " | ".join(danger)]
    return "\n".join(lines)

def send_telegram(message):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning("TELEGRAM NOT CONFIGURED")
        return False
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    for attempt in range(TELEGRAM_RETRIES):
        try:
            response = SESSION.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": message, "parse_mode": "HTML", "disable_web_page_preview": True}, timeout=REQUEST_TIMEOUT)
            if response.status_code == 429:
                try: wait_time = safe_float(response.json().get("parameters", {}).get("retry_after", 2), 2)
                except Exception: wait_time = 2
                time.sleep(max(1, wait_time)); continue
            response.raise_for_status()
            if response.json().get("ok", False): return True
        except Exception as exc:
            logger.warning("TELEGRAM ATTEMPT %s FAILED: %s", attempt + 1, exc)
        if attempt < TELEGRAM_RETRIES - 1: time.sleep(1.5 * (attempt + 1))
    return False

# =========================================================
# CSV LOG & OUTCOME TRACKING
# =========================================================
def load_log():
    if not os.path.exists(LOG_FILE): return pd.DataFrame(columns=LOG_COLUMNS)
    try:
        df = pd.read_csv(LOG_FILE, dtype={"symbol": str, "signals": str, "status": str, "delivery": str})
        for col in LOG_COLUMNS:
            if col not in df.columns: df[col] = "sent" if col == "delivery" else np.nan
        df["status"] = df["status"].fillna("pending")
        df["delivery"] = df["delivery"].fillna("sent")
        return df[LOG_COLUMNS]
    except Exception as exc:
        logger.warning("LOG READ ERROR: %s", exc)
        return pd.DataFrame(columns=LOG_COLUMNS)

def prune_log(df):
    if df.empty: return df
    logged = pd.to_datetime(df["logged_at"], errors="coerce", utc=True)
    cutoff = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=LOG_RETENTION_DAYS)
    return df[logged.isna() | (logged >= cutoff) | (df["status"].astype(str) == "pending")]

def save_log(df):
    df = prune_log(df)
    temp_file = LOG_FILE + ".tmp"
    df[LOG_COLUMNS].to_csv(temp_file, index=False)
    os.replace(temp_file, LOG_FILE)

def load_logged_keys():
    df = load_log()
    if df.empty: return set()
    keys = set()
    for row in df.itertuples():
        if pd.isna(row.candle_ts): continue
        delivery_val = str(getattr(row, "delivery", "sent")).lower()
        sigs = [s for s in str(row.signals).split("+") if s]
        if delivery_val != "sent" and "SHORT_SCALP_DIR" not in sigs:
            continue
        for signal in sigs:
            if delivery_val == "sent" or signal == "SHORT_SCALP_DIR":
                keys.add(make_key(row.symbol, row.candle_ts, signal))
    return keys

def compute_tags(result):
    tags = []
    regime = str(result.get("btc_regime", "") or "")
    if regime and regime != "UNAVAILABLE": tags.append("btc_" + regime.lower().replace("-", "_"))
    if result.get("rs_strong"): tags.append("rs_strong")
    if result.get("htf_bull_1h"): tags.append("above_ema200_1h")
    if result.get("bull_4h"): tags.append("bull_4h")
    if result.get("bull_1d"): tags.append("bull_1d")
    if result.get("bull_1w"): tags.append("bull_1w")
    res_status = str(result.get("res_status", "") or "")
    if res_status and res_status != "NO": tags.append("res_" + res_status.lower())
    if result.get("bos_now"): tags.append("bos")
    if result.get("range_break"): tags.append("range_break")
    for name in result.get("new_setups") or {}: tags.append("new_" + name.lower())
    if "BOS_FADE" in (result.get("new_setups") or {}):
        if int(safe_float(result.get("btc_score"), 0)) > 1 and regime != "UNAVAILABLE": tags.append("danger_btc")
        if result.get("bull_1d"): tags.append("danger_1d")
        if result.get("bull_1w"): tags.append("danger_1w")
    return tags

def _build_log_row_base(symbol, result, delivery):
    return {
        "logged_at": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()), "symbol": symbol,
        "candle_ts": result["candle_ts"], "signals": "+".join(result["signals"]), "price": result["price"],
        "strength": result["strength"], "btc_score": result["btc_score"], "rs": (round(result["rs"], 2) if np.isfinite(result["rs"]) else ""),
        "rvol": round(result["rvol"], 2), "adx": round(result["adx"], 1), "rsi": round(result["rsi"], 1), "htf": result["htf_score"],
        "stop": result["stop_loss"], "tp1": result["target_1"], "tp2": result["target_2"],
        "r1h": "", "r4h": "", "r24h": "", "mfe": "", "mae": "", "status": "pending", "delivery": delivery,
        "candle_time": pd.Timestamp(int(result["candle_ts"]) + TF_MS["1H"], unit="ms", tz="UTC").strftime("%Y-%m-%d %H:%M"),
        "scan_lag_s": (round(SCAN_LAG_SEC, 1) if SCAN_LAG_SEC is not None else ""),
        "tag": ",".join(compute_tags(result)), "inst_category": inst_category_name(symbol)
    }

def extra_features(result):
    out = {k: "" for k in ['upper_wick_atr', 'lower_wick_atr', 'wick_body_ratio', 'close_pos', 'prev_dir', 'prev_body_atr', 'dist_swing_hi_atr', 'dist_swing_lo_atr', 'btc_ret_1h', 'adx_4h', 'sweep_type', 'sweep_age']}
    try:
        d = result.get("_df_1h")
        if d is None or len(d) < 40: return out
        d = d.reset_index(drop=True)
        o, h, l, c = (d[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close"))
        atr, n = safe_float(d["atr"].iloc[-1], np.nan), len(d)
        if np.isfinite(atr) and atr > 0:
            body = abs(c[-1] - o[-1])
            uw, lw = h[-1] - max(o[-1], c[-1]), min(o[-1], c[-1]) - l[-1]
            out["upper_wick_atr"], out["lower_wick_atr"] = round(uw / atr, 2), round(lw / atr, 2)
            if body > 0: out["wick_body_ratio"] = round((uw + lw) / body, 2)
            out["prev_dir"] = int(np.sign(c[-2] - o[-2]))
            out["prev_body_atr"] = round(abs(c[-2] - o[-2]) / atr, 2)
            ph, pl = _s1_pivots(h, l, S1_DIV_K)
            if ph: out["dist_swing_hi_atr"] = round((h[ph[-1]] - c[-1]) / atr, 2)
            if pl: out["dist_swing_lo_atr"] = round((c[-1] - l[pl[-1]]) / atr, 2)
        rng = h[-1] - l[-1]
        if rng > 0: out["close_pos"] = round((c[-1] - l[-1]) / rng, 2)
        bs = (result.get("_btc") or {}).get("close_series")
        if bs is not None and len(bs) >= 2 and safe_float(bs.iloc[-2]) > 0: out["btc_ret_1h"] = round((safe_float(bs.iloc[-1]) / safe_float(bs.iloc[-2]) - 1) * 100, 2)
        d4 = result.get("_df_4h")
        if d4 is not None and len(d4) and np.isfinite(safe_float(d4["adx"].iloc[-1], np.nan)): out["adx_4h"] = round(safe_float(d4["adx"].iloc[-1]), 1)
        for i in range(n - 1, max(n - 11, 20), -1):
            lo_prev, hi_prev = l[i - 20:i].min(), h[i - 20:i].max()
            if l[i] < lo_prev and c[i] > lo_prev: out["sweep_type"], out["sweep_age"] = "SELL", n - 1 - i; break
            if h[i] > hi_prev and c[i] < hi_prev: out["sweep_type"], out["sweep_age"] = "BUY", n - 1 - i; break
    except Exception as exc:
        logger.warning("EXTRA FEATURES ERROR | %s", exc)
    return out

def build_log_row(symbol, result, delivery):
    row = _build_log_row_base(symbol, result, delivery)
    row["turnover_24h"] = round(safe_float(result.get("volume_24h")))
    for col in OUT_COLUMNS: row[col] = ""
    row["direction"] = "SHORT" if any(is_short(x) for x in (result.get("signals") or [])) else "LONG"
    row["entry_type"] = result.get("entry_type", "")
    row["fill_bar"] = ""
    hf = helper_features(result)
    row["div_type"], row["div_align"] = hf["div"], helper_align(hf["div"], row["direction"] == "SHORT")
    row["ema_dist_atr"] = round(hf["ema_dist"], 2) if np.isfinite(hf["ema_dist"]) else ""
    row["bf_mode"] = str(((result.get("plans") or {}).get("BOS_FADE") or {}).get("mode", "") or "")
    row["atr_pct"] = row["body_atr"] = row["path24"] = row["chg_candle_pct"] = row["chg_4h_pct"] = row["chg_24h_pct"] = ""
    row.update(extra_features(result))
    row.update(sr_features(result))
    row.update(channel_features(result))
    ichi_meta = result.get("_ichi_meta") or {}
    if not ichi_meta:
        for sig in result.get("signals") or []:
            if str(sig).startswith("ICHI_"):
                ichi_meta = ((result.get("new_setups") or {}).get(sig) or {}).get("ichi_meta") or {}
    for col in ICHI_META_COLUMNS:
        row[col] = ichi_meta.get(col, "")
    try:
        d = result.get("_df_1h")
        if d is not None and len(d) > 2:
            last = d.iloc[-1]
            atr, cl, op = safe_float(last.get("atr"), np.nan), safe_float(last["close"], np.nan), safe_float(last["open"], np.nan)
            if np.isfinite(atr) and atr > 0 and np.isfinite(cl) and cl > 0:
                row["atr_pct"], row["body_atr"] = round(atr / cl * 100, 3), round(abs(cl - op) / atr, 2)
            if np.isfinite(op) and op > 0: row["chg_candle_pct"] = round((cl / op - 1) * 100, 2)
            for k, col in ((4, "chg_4h_pct"), (24, "chg_24h_pct")):
                if len(d) > k:
                    ref = safe_float(d["close"].iloc[-1 - k], np.nan)
                    if np.isfinite(ref) and ref > 0 and np.isfinite(cl): row[col] = round((cl / ref - 1) * 100, 2)
    except Exception: pass
    return row

def upsert_log(symbol, result, delivery="sent"):
    row = build_log_row(symbol, result, delivery)
    df = load_log()
    if df.empty:
        save_log(pd.DataFrame([row], columns=LOG_COLUMNS)); return
    candle_numeric = pd.to_numeric(df["candle_ts"], errors="coerce")
    mask = (df["symbol"].astype(str) == symbol) & (candle_numeric == int(result["candle_ts"])) & (df["signals"].astype(str) == row["signals"])
    matches = df.index[mask]
    if len(matches):
        idx = matches[-1]
        df = df.astype(object)
        preserve = ["r1h", "r4h", "r24h", "mfe", "mae", "status", "fill_bar", "path24"] + OUT_COLUMNS + CHANNEL_COLUMNS + SR5_COLUMNS
        for col in LOG_COLUMNS:
            if col not in preserve: df.at[idx, col] = row[col]
    else:
        df = pd.concat([df, pd.DataFrame([row], columns=LOG_COLUMNS)], ignore_index=True)
    save_log(df)

def classify_outcome(after, stop, tp1, tp2, horizon):
    hi, lo = after["high"].to_numpy(dtype=float)[:horizon], after["low"].to_numpy(dtype=float)[:horizon]
    reached_at = None
    for k in range(len(hi)):
        if reached_at is None:
            if lo[k] <= stop: return "SL", k + 1
            if hi[k] >= tp2: return "TP2", k + 1
            if hi[k] >= tp1: reached_at = k + 1
        else:
            if hi[k] >= tp2: return "TP2", reached_at
            if lo[k] <= stop: return "TP1>SL", reached_at
    return ("TP1", reached_at) if reached_at else ("none", None)

def _path24(candles, ts):
    H1 = TF_MS["1H"]
    c0 = candles[candles["timestamp"] == ts]
    if c0.empty: return ""
    ref = safe_float(c0["close"].iloc[0], np.nan)
    if not (np.isfinite(ref) and ref > 0): return ""
    by = candles.drop_duplicates("timestamp").set_index("timestamp")
    prev, out = ref, []
    for h in range(1, 25):
        t = int(ts) + h * H1
        if t in by.index:
            r = by.loc[t]; hi, lo, cl = float(r["high"]), float(r["low"]), float(r["close"])
        else:
            hi = lo = cl = prev
        out.append(f"{(hi / ref - 1) * 100:.2f}/{(lo / ref - 1) * 100:.2f}/{(cl / ref - 1) * 100:.2f}")
        prev = cl
    return "|".join(out)

def update_outcomes():
    df = load_log()
    if df.empty: return
    for col in ["candle_ts", "price", "r1h", "r4h", "r24h", "mfe", "mae"]: df[col] = pd.to_numeric(df[col], errors="coerce")
    for col in OUT_COLUMNS + ["fill_bar", "entry_type", "path24", "bf_mode", "div_type", "div_align"]: df[col] = df[col].astype(object)
    now, cache, changed = utc_now_ms(), {}, False
    for idx, row in df.iterrows():
        if row["status"] == "expired" or str(row["delivery"]).lower() not in ("sent", "logonly"): continue
        ts = row["candle_ts"]
        if pd.isna(ts) or now < ts + TF_MS["1H"]: continue
        finished = row["status"] == "done"
        need_path = str(row.get("path24", "")) in ("", "nan", "None") and ts + 25 * TF_MS["1H"] <= now < ts + 95 * TF_MS["1H"]
        if finished and not need_path: continue
        symbol = row["symbol"]
        if symbol not in cache:
            cache[symbol] = fetch_okx_candles(symbol, "1H", limit=100, enforce_minimum=False)
            time.sleep(0.1)
        candles = cache[symbol]
        if candles is None: continue
        H1, ref_now = TF_MS["1H"], SCAN_REF_MS or now
        if candles["timestamp"].iloc[0] > ts:
            if now > ts + 95 * H1: df.at[idx, "status"] = "expired"; changed = True
            continue
        after_all = candles[candles["timestamp"] > ts].reset_index(drop=True)
        if after_all.empty:
            if now > ts + 100 * H1: df.at[idx, "status"] = "expired"; changed = True
            continue
        if need_path:
            pth = _path24(candles, ts)
            if pth: df.at[idx, "path24"] = pth; changed = True
        if finished: continue
        entry = safe_float(row["price"])
        if entry <= 0: continue
        eff_ts = ts
        if str(row.get("entry_type", "")) == "LIMIT":
            is_sh = str(row.get("direction", "")).upper() == "SHORT"
            win = after_all[after_all["timestamp"] <= ts + ENTRY_CANCEL_H * H1]
            hit = win[win["high"] >= entry] if is_sh else win[win["low"] <= entry]
            if len(hit):
                fill_ts = int(hit["timestamp"].iloc[0]); eff_ts = fill_ts - H1
                df.at[idx, "fill_bar"] = int((fill_ts - ts) // H1)
                after_all = candles[candles["timestamp"] > eff_ts].reset_index(drop=True)
            elif ref_now >= ts + (ENTRY_CANCEL_H + 1) * H1:
                for col in ("out_1h", "out_4h", "out_24h"): df.at[idx, col] = "nofill"
                df.at[idx, "fill_bar"], df.at[idx, "status"] = "nofill", "done"; changed = True; continue
            else: continue
        upto = lambda n: after_all[after_all["timestamp"] <= eff_ts + n * H1]
        complete = lambda n: ref_now >= eff_ts + (n + 1) * H1
        def ret(n):
            sub = upto(n)
            return round((sub["close"].iloc[-1] / entry - 1) * 100, 2) if len(sub) else 0.0
        if complete(1): df.at[idx, "r1h"] = ret(1)
        if complete(4): df.at[idx, "r4h"] = ret(4)
        if complete(24): df.at[idx, "r24h"] = ret(24)
        window = upto(24)
        if len(window):
            df.at[idx, "mfe"] = round((window["high"].max() / entry - 1) * 100, 2)
            df.at[idx, "mae"] = round((window["low"].min() / entry - 1) * 100, 2)
        stop_, tp1_, tp2_ = safe_float(row["stop"]), safe_float(row["tp1"]), safe_float(row["tp2"])
        if stop_ > 0 and tp1_ > 0 and tp2_ > 0:
            for hrs, col in ((1, "out_1h"), (4, "out_4h"), (24, "out_24h")):
                if complete(hrs):
                    sub = upto(hrs)
                    if str(row.get("direction", "")).upper() == "SHORT" and len(sub):
                        sub = sub.copy(); hi_, lo_ = sub["high"].to_numpy(dtype=float), sub["low"].to_numpy(dtype=float)
                        sub["high"], sub["low"] = 2 * entry - lo_, 2 * entry - hi_
                        stop_m, tp1_m, tp2_m = 2 * entry - stop_, 2 * entry - tp1_, 2 * entry - tp2_
                    else:
                        stop_m, tp1_m, tp2_m = stop_, tp1_, tp2_
                    label, at = classify_outcome(sub, stop_m, tp1_m, tp2_m, hrs) if len(sub) else ("none", None)
                    df.at[idx, col] = label
                    if hrs == 24: df.at[idx, "bars_to_hit"] = ("" if at is None else int((int(sub["timestamp"].iloc[at - 1]) - int(eff_ts)) // H1))
        df.at[idx, "status"] = "done" if complete(24) else "pending"
        changed = True
    if changed:
        save_log(df); logger.info("OUTCOMES UPDATED")

def analyze_symbol(symbol, ticker, btc):
    try:
        df_1h = fetch_okx_candles(symbol, "1H", OHLC_LIMIT)
        df_4h = fetch_okx_candles(symbol, "4H", OHLC_LIMIT)
        df_1d = fetch_okx_candles(symbol, "1D", DAILY_LIMIT)
        if df_1h is None or df_4h is None or df_1d is None: bump("no_data_or_short"); return None
        if not candles_fresh(df_1h, "1H", SCAN_REF_MS): bump("stale_1h"); return None
        if not candles_fresh(df_4h, "4H", SCAN_REF_MS): bump("stale_4h"); return None
        if not candles_fresh(df_1d, "1D", SCAN_REF_MS): bump("stale_1d"); return None
        result = analyze_signal(df_1h, df_4h, df_1d, btc)
        if result is None: return None
        ticker_price, candle_price = safe_float(ticker.get("price")), safe_float(result["price"])
        if ticker_price <= 0 or candle_price <= 0: bump("bad_ticker_price"); return None
        if abs(ticker_price - candle_price) / candle_price > PRICE_GAP_LIMIT: bump("price_gap"); return None
        result["change_24h"] = safe_float(ticker.get("change_24h"))
        result["volume_24h"] = safe_float(ticker.get("volume_24h"))
        result["candle_close_ms"] = int(result["candle_ts"]) + TF_MS["1H"]
        if result["signals"]: result["strength"] = calculate_signal_strength(result)
        result["silent"] = result.get("silent") or {}
        return {"symbol": symbol, "result": result}
    except Exception as exc:
        bump("exception"); logger.warning("ANALYZE ERROR | %s | %s", symbol, exc); return None

def wait_for_candle_close(max_wait=WAIT_FOR_CANDLE_SEC):
    hour, now = TF_MS["1H"], utc_now_ms()
    to_boundary_ms = hour - (now % hour)
    if to_boundary_ms <= 180_000:
        expected_close, extra_wait = (now // hour) * hour + hour, to_boundary_ms / 1000.0
    else:
        expected_close, extra_wait = (now // hour) * hour, 0.0
    expected_ts = expected_close - hour
    if (now - expected_close) / 1000.0 > 600: return expected_close
    deadline, confirmed = time.time() + extra_wait + max_wait, False
    while True:
        data = get_json(f"{OKX_BASE}/api/v5/market/candles", {"instId": BTC_INST_ID, "bar": "1H", "limit": "3"}, retries=2)
        for row in rows_from_response(data):
            if len(row) >= 9 and str(row[8]) == "1" and int(safe_float(row[0])) == expected_ts:
                confirmed = True; break
        if confirmed or time.time() >= deadline: break
        time.sleep(3)
    if not confirmed:
        bump("candle_not_confirmed"); return expected_close - hour
    return expected_close

def format_ref_time(ms):
    utc = pd.Timestamp(int(ms), unit="ms", tz="UTC")
    tehran = utc + pd.Timedelta(hours=3, minutes=30)
    return f"{tehran:%H:%M} Tehran | {utc:%H:%M} UTC"

MF_OI_HOURS = int(os.getenv("MF_OI_HOURS", "4"))
MF_OI_MIN_PCT = float(os.getenv("MF_OI_MIN_PCT", "0.5"))
MF_FUNDING_HOT = 0.0015

def get_money_flow_warning(symbol):
    try:
        funding_rows = rows_from_response(get_json(f"{OKX_BASE}/api/v5/public/funding-rate", {"instId": symbol}, retries=2))
        oi_rows = rows_from_response(get_json(f"{OKX_BASE}/api/v5/rubik/stat/contracts/open-interest-history", {"instId": symbol, "period": "1H", "limit": str(MF_OI_HOURS + 2)}, retries=2))
        if not funding_rows or len(oi_rows) < MF_OI_HOURS + 2: return "❔ داده نیامد"
        funding = safe_float(funding_rows[0].get("fundingRate"))
        cur_oi, prev_oi = safe_float(oi_rows[1][1]), safe_float(oi_rows[MF_OI_HOURS + 1][1])
        if cur_oi <= 0 or prev_oi <= 0: return "❔ داده نیامد"
        oi_chg = (cur_oi / prev_oi - 1) * 100.0
        if oi_chg > MF_OI_MIN_PCT and funding < MF_FUNDING_HOT: return "✅ تایید شده (OI افزایشی + Funding نرمال)"
        if oi_chg > MF_OI_MIN_PCT: return "⚠️ اشباع لانگ (OI افزایشی + Funding بالا)"
        if oi_chg < -MF_OI_MIN_PCT: return "❌ خروج پول (OI کاهشی)"
        return "⚪ خنثی (تغییرات ناچیز)"
    except Exception:
        return "❔ داده نیامد"

S1_DIV_K, S1_DIV_LOOKBACK, S1_DIV_MIN_GAP = 3, 40, 4

def _s1_pivots(high, low, k, end=None):
    n = len(high) if end is None else end
    ph, pl = [], []
    if n < 2 * k + 1: return ph, pl
    w = 2 * k + 1
    hv = np.lib.stride_tricks.sliding_window_view(np.asarray(high[:n], dtype=float), w)
    lv = np.lib.stride_tricks.sliding_window_view(np.asarray(low[:n], dtype=float), w)
    hmax, lmin = hv.max(axis=1), lv.min(axis=1)
    for j in range(len(hmax)):
        c = j + k
        if hv[j, k] >= hmax[j] and hv[j, :k].max() < hv[j, k]: ph.append(c)
        if lv[j, k] <= lmin[j] and lv[j, :k].min() > lv[j, k]: pl.append(c)
    return ph, pl

def _s1_divergence(price_low, price_high, ind, k=S1_DIV_K):
    n = len(price_low)
    ind = np.asarray(ind, dtype=float)
    ph, pl = _s1_pivots(price_high, price_low, k)
    lo_edge = n - 1 - S1_DIV_LOOKBACK
    bull = bear = ""
    age = np.nan
    if len(pl) >= 2 and pl[-2] >= lo_edge and pl[-1] - pl[-2] >= S1_DIV_MIN_GAP:
        p1, p2 = pl[-2], pl[-1]
        if np.isfinite(ind[p1]) and np.isfinite(ind[p2]):
            if price_low[p2] < price_low[p1] and ind[p2] > ind[p1]: bull = "REG"
            elif price_low[p2] > price_low[p1] and ind[p2] < ind[p1]: bull = "HID"
            if bull: age = n - 1 - p2
    if len(ph) >= 2 and ph[-2] >= lo_edge and ph[-1] - ph[-2] >= S1_DIV_MIN_GAP:
        p1, p2 = ph[-2], ph[-1]
        if np.isfinite(ind[p1]) and np.isfinite(ind[p2]):
            if price_high[p2] > price_high[p1] and ind[p2] < ind[p1]: bear = "REG"
            elif price_high[p2] < price_high[p1] and ind[p2] > ind[p1]: bear = "HID"
    return bull, bear, age

def main():
    started = time.time()
    logger.info("=" * 65)
    logger.info(VERSION)
    logger.info("=" * 65)
    global SCAN_LAG_SEC, SCAN_REF_MS
    try: SCAN_REF_MS = wait_for_candle_close()
    except Exception: SCAN_REF_MS = (utc_now_ms() // TF_MS["1H"]) * TF_MS["1H"]
    SCAN_LAG_SEC = (utc_now_ms() - SCAN_REF_MS) / 1000.0
    try: btc = calculate_btc_regime()
    except Exception as exc:
        logger.warning("BTC DATA UNAVAILABLE: %s", exc); btc = unavailable_btc_context()
    try: update_outcomes()
    except Exception as exc: logger.warning("OUTCOME UPDATE ERROR: %s", exc)
    symbols, tickers = get_okx_usdt_swaps(), get_okx_tickers()
    if not symbols or not tickers: return
    selected = select_top_symbols(symbols, tickers)
    if not selected: return
    logged_keys = load_logged_keys() if DEDUPE_BY_CANDLE else set()
    signal_summary = Counter()
    sent = failed_delivery = duplicates = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(analyze_symbol, symbol, tickers[symbol], btc): symbol for symbol in selected if symbol in tickers}
        for future in as_completed(futures):
            symbol = futures[future]
            try:
                item = future.result()
                if item is None: continue
                result = item["result"]
                if log_live_arrow(symbol, result): signal_summary["ARROW(log only)"] += 1
                if notify_short_scalp_combo_b(symbol, result, logged_keys):
                    signal_summary["SHORT_SCALP_DIR"] += 1
                try:
                    n_ichi = log_ichi_shadow(symbol, result)
                    if n_ichi: logger.info("ICHI LOG ONLY | %s | %s", symbol, n_ichi)
                except Exception as exc:
                    logger.warning("ICHI SHADOW LOG ERROR | %s | %s", symbol, exc)
                signals = result["signals"]
                if not signals: continue
                if DEDUPE_BY_CANDLE:
                    new_signals = [s for s in signals if make_key(symbol, result["candle_ts"], s) not in logged_keys]
                    if not new_signals: duplicates += 1; continue
                    signals = new_signals
                for s in signals: signal_summary[s] += 1
                result["money_flow_status"] = get_money_flow_warning(symbol)
                for sname in signals:
                    plan = result["plans"][sname]
                    r = dict(result); r["signals"] = [sname]
                    r["stop_loss"], r["target_1"], r["target_2"] = plan["stop"], plan["tp1"], plan["tp2"]
                    if is_short(sname):
                        _e, r["stop_loss"], r["target_1"], r["target_2"], _l = trade_levels(result, sname)
                        if _l: r["price"], r["entry_type"] = _e, "LIMIT"
                    r["new_setups"] = {k: v for k, v in (result.get("new_setups") or {}).items() if k == sname}
                    r["strength"] = calculate_signal_strength(r)
                    if send_telegram(build_signal_message(symbol, r, sname)):
                        upsert_log(symbol, r, delivery="sent")
                        logged_keys.add(make_key(symbol, result["candle_ts"], sname))
                        sent += 1
                    else:
                        upsert_log(symbol, r, delivery="failed"); failed_delivery += 1
                    time.sleep(0.15)
            except Exception as exc:
                logger.warning("FUTURE ERROR | %s | %s", symbol, exc)
    logger.info("DONE | SENT=%s | FAILED=%s | DUP=%s | %.1fs", sent, failed_delivery, duplicates, time.time() - started)

if __name__ == "__main__":
    main()
