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
# OKX USDT PERPETUAL | LONG ONLY
# =========================================================

VERSION = "OKX HUNTER + FAKE BREAKOUT PRO V27.1"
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

HUNTER_VOL_MULT = float(os.getenv("HUNTER_VOL_MULT", "2.5"))
HUNTER_BODY_ATR = float(os.getenv("HUNTER_BODY_ATR", "1.5"))
HUNTER_MAX_DIST = float(os.getenv("HUNTER_MAX_DIST", "5.0"))
HUNTER_MAX_RISE = float(os.getenv("HUNTER_MAX_RISE", "10.0"))
HUNTER_CLOSE_POS = float(os.getenv("HUNTER_CLOSE_POS", "0.70"))
HUNTER_RANGE_LOOKBACK = int(os.getenv("HUNTER_RANGE_LOOKBACK", "10"))
HUNTER_SQUEEZE_BARS = int(os.getenv("HUNTER_SQUEEZE_BARS", "10"))
HUNTER_NEED_TREND = os.getenv("HUNTER_NEED_TREND", "0").strip() == "1"

# =========================================================
# FAKE BREAKOUT SETTINGS (NEW)
# =========================================================

FB_MIN_RVOL = 1.5
FB_MIN_BODY_ATR = 0.5
FB_MIN_CLOSE_POS = 0.6
FB_SWEEP_LOOKBACK = 20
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

LOG_COLUMNS = [
    "logged_at", "symbol", "candle_ts", "signals", "price", "strength", "btc_score", "rs",
    "rvol", "adx", "rsi", "htf", "stop", "tp1", "tp2", "r1h", "r4h", "r24h", "mfe", "mae",
    "status", "delivery", "candle_time", "scan_lag_s", "tag", "inst_category"
]

EXTRA_LOG_COLUMNS = [
    "dist_resist_R", "upper_wick_pct", "ext_ema20_atr", "body_atr",
    "oi_chg_1h", "oi_chg_4h", "funding", "hour_utc",
    "dist_vwap_pct", "above_vwap", "dist_vwap24_atr", "ema9_above_vwap",
    "dist_pdh_pct", "dist_pdl_pct", "session_utc", "spot_rvol"      # V32 research columns (never used as filters)
]
# V29: what happened after the signal, per horizon: SL / TP1 / TP2 / TP1>SL / none  (+ the bar of the first event)
OUT_COLUMNS = ["out_1h", "out_4h", "out_24h", "bars_to_hit"]
LOG_COLUMNS = LOG_COLUMNS + EXTRA_LOG_COLUMNS + ["turnover_24h", "n_signals_hour", "breadth_pct"] + OUT_COLUMNS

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
DIAG_FILE = os.getenv("DIAG_FILE", "diagnostics.csv")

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
# ORDER BLOCK
# =========================================================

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
# DIAGNOSTICS
# =========================================================

def run_gates(diag, name, gates):
    passed = True
    for idx, (gate_name, condition) in enumerate(gates, 1):
        condition = bool(condition)
        if condition: diag[f"{name}.S.{gate_name}"] += 1
        passed = passed and condition
        if passed: diag[f"{name}.C{idx:02d}.{gate_name}"] += 1
    if passed: diag[f"{name}.FINAL"] += 1
    return passed

def print_diagnostic_report(diag_counts, analyzed):
    logger.info("=" * 60)
    logger.info("DIAGNOSTIC REPORT | ANALYZED: %s", analyzed)
    logger.info("=" * 60)
    last_group = None
    for key in sorted(diag_counts):
        group = key.split(".")[0]
        if group != last_group:
            logger.info("")
            logger.info("[%s]", group)
            last_group = group
        logger.info("%-38s : %s", key, diag_counts[key])

# =========================================================
# NEW LONG SETUPS (V27)
# Separate signals with their own names / rules / messages.
# They never touch HUNTER or FAKE_BREAKOUT logic.
# Entry happens on the CLOSED 1H candle that touches the zone,
# so one alert = the entry moment (no state file needed).
# =========================================================

NEW_SETUP_INFO = {
    "BRK_RETEST":    {"emoji": "🔁", "title": "BREAKOUT RETEST",    "fa": "شکست رنج + پولبک",           "weight": 20},
    "HALF_CANDLE":   {"emoji": "✂️", "title": "HALF CANDLE",        "fa": "۵۰٪ کندل خروج از فشردگی",    "weight": 18},
    "RANGE_SPRING":  {"emoji": "🐋", "title": "RANGE SPRING",       "fa": "فیک‌اوت کف رنج (نهنگ)",      "weight": 20},
    "NODE_PULLBACK": {"emoji": "📍", "title": "NODE PULLBACK",      "fa": "برگشت به گره در مسیر صعود",  "weight": 18},
    "ASC_TRIANGLE":  {"emoji": "📐", "title": "ASCENDING TRIANGLE", "fa": "شکست مثلث صعودی",            "weight": 20},
    # V28 additions (long only, own stop AND own targets)
    "VALID_LOW":     {"emoji": "🟩", "title": "VALID LOW",          "fa": "کف معتبر (بسته‌شدن زیر کف و بازگشت)", "weight": 18},
    "DOUBLE_SWEEP":  {"emoji": "🌀", "title": "DOUBLE SWEEP",       "fa": "کف اصلاح لگ اول + جمع‌آوری نقدینگی",  "weight": 20},
    "ABCD_COLLAR":   {"emoji": "🧥", "title": "ABCD COLLAR",        "fa": "AB=CD + جمع‌آوری نقدینگی (یقه)",     "weight": 20},
    "FVG_CHANNEL":   {"emoji": "🧲", "title": "FVG CHANNEL",        "fa": "FVG سقف لگ اول + کانال نزولی",        "weight": 18},
    # V29 additions (ported from the second scanner, with structural entry / stop / targets)
    "SWEEP_CHOCH":   {"emoji": "💎", "title": "SWEEP CHOCH",        "fa": "جمع‌آوری نقدینگی کف + CHoCH",         "weight": 20},
    "BASE_BREAK":    {"emoji": "💥", "title": "BASE BREAK",         "fa": "شکست پایه فشرده با کندل بزرگ",        "weight": 18},
    # V30 additions (breakout of a classic pattern + first retest)
    "BULL_FLAG":     {"emoji": "🚩", "title": "BULL FLAG",          "fa": "شکست پرچم صعودی + ریتست",             "weight": 18},
    "W_NECKLINE":    {"emoji": "🦋", "title": "W NECKLINE",         "fa": "دابل‌باتم؛ شکست نکلاین + ریتست",       "weight": 20},
    "CUP_HANDLE":    {"emoji": "☕", "title": "CUP AND HANDLE",     "fa": "فنجان و دسته؛ شکست لبه + ریتست",      "weight": 20},
    # V31 addition (explosive coins: entry on the first pullback)
    "MOMENTUM_PULLBACK": {"emoji": "🚀", "title": "MOMENTUM PULLBACK", "fa": "پولبک اول در حرکت انفجاری",           "weight": 18},
    # V32 addition (smart money: order block after a break of structure)
    "OB_RETEST":     {"emoji": "🧱", "title": "ORDER BLOCK RETEST", "fa": "ریتست اردر بلاک بعد از BOS",           "weight": 20},
}

# every signal of the scanner (2 original + 16 new) with its own emoji
SIGNAL_INFO = {
    "HUNTER":        {"emoji": "🏹", "title": "HUNTER"},
    "FAKE_BREAKOUT": {"emoji": "🪤", "title": "FAKE BREAKOUT"},
}
SIGNAL_INFO.update({k: {"emoji": v["emoji"], "title": v["title"]} for k, v in NEW_SETUP_INFO.items()})

# --- BRK_RETEST (range breakout + pullback) ---
BR_RANGE_BARS = int(os.getenv("BR_RANGE_BARS", "12"))
BR_MAX_WIDTH_ATR = float(os.getenv("BR_MAX_WIDTH_ATR", "4.0"))
BR_BREAK_BODY_ATR = float(os.getenv("BR_BREAK_BODY_ATR", "1.0"))
BR_MAX_AGE = int(os.getenv("BR_MAX_AGE", "8"))
BR_TOUCH_ATR = 0.3
BR_STOP_ATR = 0.3

# --- HALF_CANDLE (50% of the candle that exits a squeeze) ---
HC_PRIOR_BARS = int(os.getenv("HC_PRIOR_BARS", "8"))
HC_MAX_WIDTH_ATR = float(os.getenv("HC_MAX_WIDTH_ATR", "3.0"))
HC_BODY_ATR = float(os.getenv("HC_BODY_ATR", "1.5"))
HC_MAX_AGE = int(os.getenv("HC_MAX_AGE", "8"))
HC_STOP_ATR = 0.2

# --- RANGE_SPRING (fake breakdown below a range, quick return) ---
RS_RANGE_BARS = int(os.getenv("RS_RANGE_BARS", "20"))
RS_MAX_WIDTH_ATR = float(os.getenv("RS_MAX_WIDTH_ATR", "4.0"))
RS_MIN_RVOL = float(os.getenv("RS_MIN_RVOL", "1.5"))  # liquidity grab needs a volume spike
RS_MIN_PIERCE_ATR = float(os.getenv("RS_MIN_PIERCE_ATR", "0.1"))
RS_STOP_ATR = 0.2

# --- NODE_PULLBACK (tight node inside an up-move, price returns to it) ---
NP_NODE_BARS = int(os.getenv("NP_NODE_BARS", "6"))
NP_MAX_WIDTH_ATR = float(os.getenv("NP_MAX_WIDTH_ATR", "1.5"))
NP_IMPULSE_BARS = int(os.getenv("NP_IMPULSE_BARS", "10"))
NP_IMPULSE_ATR = float(os.getenv("NP_IMPULSE_ATR", "3.0"))
NP_LEAVE_ATR = float(os.getenv("NP_LEAVE_ATR", "2.0"))
NP_MAX_AGE = int(os.getenv("NP_MAX_AGE", "25"))
NP_STOP_ATR = 0.3

# --- ASC_TRIANGLE (flat resistance + rising lows, breakout) ---
AT_WINDOW = int(os.getenv("AT_WINDOW", "40"))
AT_FLAT_TOL_ATR = float(os.getenv("AT_FLAT_TOL_ATR", "0.4"))
AT_BREAK_BODY_ATR = float(os.getenv("AT_BREAK_BODY_ATR", "0.8"))
AT_MIN_RVOL = float(os.getenv("AT_MIN_RVOL", "1.2"))
AT_STOP_ATR = 0.2


def _cpos(h, l, c, i):
    rng = h[i] - l[i]
    return (c[i] - l[i]) / rng if rng > 0 else 0.5


def detect_brk_retest(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    for k in range(2, BR_MAX_AGE + 1):
        b = last - k
        s = b - BR_RANGE_BARS
        if s < 0: break
        atr_b = a[b]
        if not (np.isfinite(atr_b) and atr_b > 0): continue
        rh, rl = h[s:b].max(), l[s:b].min()
        if (rh - rl) > BR_MAX_WIDTH_ATR * atr_b: continue
        if not (c[b] > rh and (c[b] - o[b]) >= BR_BREAK_BODY_ATR * atr_b): continue
        if c[b + 1:last].min() < rh - BR_TOUCH_ATR * atr_b: continue
        if (l[b + 1:last] <= rh + BR_TOUCH_ATR * atr_b).any(): continue  # first retest only
        atr_l = a[last]
        if not (np.isfinite(atr_l) and atr_l > 0): continue
        if l[last] <= rh + BR_TOUCH_ATR * atr_l and c[last] > rh and _cpos(h, l, c, last) >= 0.5:
            stop = min(l[last], rh) - BR_STOP_ATR * atr_l
            return {"level": rh, "zone_low": rh, "zone_high": rh + BR_TOUCH_ATR * atr_l, "stop": stop,
                    "tp_hint": [rh + (rh - rl), rh + 2 * (rh - rl)],
                    "detail": f"{BR_RANGE_BARS}-bar range | broke {k} bars ago"}
    return None


def detect_half_candle(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    for k in range(1, HC_MAX_AGE + 1):
        b = last - k
        s = b - HC_PRIOR_BARS
        if s < 0: break
        atr_b = a[b]
        if not (np.isfinite(atr_b) and atr_b > 0): continue
        ph, pl = h[s:b].max(), l[s:b].min()
        if (ph - pl) > HC_MAX_WIDTH_ATR * atr_b: continue
        if (c[b] - o[b]) < HC_BODY_ATR * atr_b or _cpos(h, l, c, b) < 0.7: continue
        if not (c[b] >= ph and o[b] <= pl + 0.25 * (ph - pl)): continue  # candle covers the squeeze
        mid = (o[b] + c[b]) / 2.0
        if k > 1 and (l[b + 1:last] <= mid).any(): continue  # first return only
        atr_l = a[last]
        if not (np.isfinite(atr_l) and atr_l > 0): continue
        if l[last] <= mid + 0.1 * atr_l and c[last] > mid:
            stop = min(o[b], l[last]) - HC_STOP_ATR * atr_l
            return {"level": mid, "zone_low": mid - 0.1 * atr_l, "zone_high": mid + 0.1 * atr_l, "stop": stop,
                    "tp_hint": [h[b], c[b] + (c[b] - o[b])],
                    "detail": f"exit candle {k} bars ago | body {(c[b] - o[b]) / atr_b:.1f} ATR"}
    return None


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
        if not (np.isfinite(e50[r_start]) and c[r_start] < e50[r_start]): continue  # range formed after a decline
        if not (l[sidx] < rl - RS_MIN_PIERCE_ATR * atr_s and c[sidx] > rl): continue
        if k == 0:
            if _cpos(h, l, c, last) < 0.5: continue
        else:
            if _cpos(h, l, c, sidx) >= 0.5: continue  # strong spring candle already alerted last hour
            if not (c[last] > o[last] and c[last] > c[sidx] and _cpos(h, l, c, last) >= 0.5): continue
        stop = l[sidx] - RS_STOP_ATR * atr_s
        return {"level": rl, "zone_low": l[sidx], "zone_high": rl, "stop": stop,
                "tp_hint": [rl + (rh - rl) / 2.0, rh],
                "detail": f"fake break of {RS_RANGE_BARS}-bar range low | depth {(rl - l[sidx]) / atr_s:.1f} ATR"}
    return None


def detect_node_pullback(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    for e in range(last - 3, last - NP_MAX_AGE - 1, -1):
        st = e - NP_NODE_BARS + 1
        base = st - 1 - NP_IMPULSE_BARS
        if base < 0: break
        atr_e = a[e]
        if not (np.isfinite(atr_e) and atr_e > 0): continue
        nh, nl = h[st:e + 1].max(), l[st:e + 1].min()
        if (nh - nl) > NP_MAX_WIDTH_ATR * atr_e: continue
        if (c[st - 1] - c[base]) < NP_IMPULSE_ATR * atr_e: continue      # impulse into the node
        if (h[e + 1:last].max() - nh) < NP_LEAVE_ATR * atr_e: continue   # price left the node upward
        if (l[e + 2:last] <= nh + 0.2 * atr_e).any(): continue           # first return only (bar e+1 starts the leg, may touch the node edge)
        if c[e + 1:last + 1].min() < nl - 0.2 * atr_e: continue
        atr_l = a[last]
        if not (np.isfinite(atr_l) and atr_l > 0): continue
        if l[last] <= nh + 0.2 * atr_l and c[last] >= nl and _cpos(h, l, c, last) >= 0.5:
            stop = nl - NP_STOP_ATR * atr_l
            return {"level": nh, "zone_low": nl, "zone_high": nh, "stop": stop,
                    "tp_hint": [h[e + 1:last].max()],
                    "detail": f"{NP_NODE_BARS}-bar node | {last - e} bars ago"}
    return None


def detect_asc_triangle(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    if last < AT_WINDOW + 6: return None
    atr = a[last]
    if not (np.isfinite(atr) and atr > 0): return None
    w0 = last - AT_WINDOW
    hh, ll = h[w0:last], l[w0:last]
    piv = 3
    ph_idx = [i for i in range(piv, len(hh) - piv) if hh[i] == hh[i - piv:i + piv + 1].max()]
    pl_idx = [i for i in range(piv, len(ll) - piv) if ll[i] == ll[i - piv:i + piv + 1].min()]
    if len(ph_idx) < 2 or len(pl_idx) < 2: return None
    top = max(hh[i] for i in ph_idx)
    tol = AT_FLAT_TOL_ATR * atr
    touches = [i for i in ph_idx if top - hh[i] <= tol]
    if len(touches) < 2 or touches[-1] - touches[0] < 5: return None
    if hh.max() > top + tol: return None
    if not (ll[pl_idx[-1]] > ll[pl_idx[-2]] and pl_idx[-1] > touches[0]): return None
    if not (c[last] > top and c[last - 1] <= top + tol): return None
    if (c[last] - o[last]) < AT_BREAK_BODY_ATR * atr or _cpos(h, l, c, last) < 0.6: return None
    if rvol < AT_MIN_RVOL: return None
    if (c[last] - top) > 1.5 * atr: return None
    stop = ll[pl_idx[-1]] - AT_STOP_ATR * atr
    return {"level": top, "zone_low": top - tol, "zone_high": top + tol, "stop": stop,
            "tp_hint": [top + (top - ll[pl_idx[0]])],
            "detail": f"{len(touches)} touches on top | higher lows"}


# =========================================================
# V28 ADDITIONS: four more LONG setups.
# Unlike the V27 setups, each one also supplies its OWN targets (tp1 / tp2)
# taken from its own structure.
#   VALID_LOW     a candle closes below a low, the next candle closes back above it
#   DOUBLE_SWEEP  leg 1 + correction + break of leg-1 high + return to correction low, sweep + confirm
#   ABCD_COLLAR   AB=CD legs, liquidity-sweep "collar" at D, entry on pullback to D
#   FVG_CHANNEL   FVG at leg-1 high, descending channel, fake break, reaction from the FVG
# All numbers below are my own working assumptions (not taken from the videos) and can be overridden by env vars.
# =========================================================

PIV = 3  # bars on each side of a confirmed swing pivot

# --- VALID_LOW ---
VL_LOOKBACK = int(os.getenv("VL_LOOKBACK", "100"))
VL_DOWN_BARS = int(os.getenv("VL_DOWN_BARS", "60"))
VL_RISE_ATR = float(os.getenv("VL_RISE_ATR", "4.0"))        # rally before the decline
VL_MIN_DROP_ATR = float(os.getenv("VL_MIN_DROP_ATR", "3.0"))  # decline from the swing high to the low
VL_MIN_BROKEN = int(os.getenv("VL_MIN_BROKEN", "2"))        # lows broken during the decline
VL_MAX_DEPTH_ATR = float(os.getenv("VL_MAX_DEPTH_ATR", "1.5"))
VL_STOP_ATR = 0.2
VL_CONF_BODY_ATR = float(os.getenv("VL_CONF_BODY_ATR", "0.3"))   # the confirmation candle must be a real green candle
VL_CONF_CPOS = float(os.getenv("VL_CONF_CPOS", "0.5"))

# --- DOUBLE_SWEEP ---
DS_LOOKBACK = int(os.getenv("DS_LOOKBACK", "140"))
DS_MAX_C_AGE = int(os.getenv("DS_MAX_C_AGE", "60"))
DS_LEG_SPAN = int(os.getenv("DS_LEG_SPAN", "80"))
DS_LEG1_ATR = float(os.getenv("DS_LEG1_ATR", "3.0"))
DS_MIN_PULL_ATR = float(os.getenv("DS_MIN_PULL_ATR", "1.5"))
DS_BREAK_ATR = float(os.getenv("DS_BREAK_ATR", "0.1"))
DS_MIN_DROP_ATR = float(os.getenv("DS_MIN_DROP_ATR", "2.0"))
DS_MIN_PIERCE_ATR = float(os.getenv("DS_MIN_PIERCE_ATR", "0.05"))
DS_MAX_PIERCE_ATR = float(os.getenv("DS_MAX_PIERCE_ATR", "2.0"))
DS_STOP_ATR = 0.2
DS_CONF_BODY_ATR = float(os.getenv("DS_CONF_BODY_ATR", "0.3"))
DS_CONF_CPOS = float(os.getenv("DS_CONF_CPOS", "0.5"))

# --- ABCD_COLLAR ---
AC_LOOKBACK = int(os.getenv("AC_LOOKBACK", "140"))
AC_MAX_D_AGE = int(os.getenv("AC_MAX_D_AGE", "40"))
AC_LEG_SPAN = int(os.getenv("AC_LEG_SPAN", "80"))
AC_MIN_LEG_ATR = float(os.getenv("AC_MIN_LEG_ATR", "3.0"))
AC_LEG_TOL = float(os.getenv("AC_LEG_TOL", "0.15"))         # |CD - AB| <= 15% of AB
AC_NODE_ATR = float(os.getenv("AC_NODE_ATR", "2.0"))
AC_MIN_SHOULDER_ATR = float(os.getenv("AC_MIN_SHOULDER_ATR", "0.5"))
AC_SHOULDER_RATIO = float(os.getenv("AC_SHOULDER_RATIO", "0.5"))
AC_MIN_DIP_ATR = float(os.getenv("AC_MIN_DIP_ATR", "0.1"))
AC_MAX_DIP_ATR = float(os.getenv("AC_MAX_DIP_ATR", "2.5"))
AC_MAX_DIP_BARS = int(os.getenv("AC_MAX_DIP_BARS", "6"))
AC_TOUCH_ATR = 0.2
AC_STOP_ATR = 0.2

# --- FVG_CHANNEL ---
FC_LOOKBACK = int(os.getenv("FC_LOOKBACK", "140"))
FC_H2_MIN_AGE = int(os.getenv("FC_H2_MIN_AGE", "6"))
FC_H2_MAX_AGE = int(os.getenv("FC_H2_MAX_AGE", "70"))
FC_LEG_SPAN = int(os.getenv("FC_LEG_SPAN", "80"))
FC_LEG1_ATR = float(os.getenv("FC_LEG1_ATR", "3.0"))
FC_BREAK_ATR = float(os.getenv("FC_BREAK_ATR", "0.1"))
FC_FVG_TOL_ATR = float(os.getenv("FC_FVG_TOL_ATR", "1.0"))
FC_MIN_GAP_ATR = float(os.getenv("FC_MIN_GAP_ATR", "0.1"))
FC_BREAK_BARS = int(os.getenv("FC_BREAK_BARS", "6"))
FC_FAKE_ATR = 0.05
FC_REACT_BODY_ATR = float(os.getenv("FC_REACT_BODY_ATR", "0.8"))
FC_REACT_CPOS = float(os.getenv("FC_REACT_CPOS", "0.7"))
FC_CONS_BARS = int(os.getenv("FC_CONS_BARS", "4"))
FC_CONS_MAX_ATR = float(os.getenv("FC_CONS_MAX_ATR", "1.5"))
FC_TOUCH_ATR = 0.3
FC_STOP_ATR = 0.2


def _ok(x):
    return bool(np.isfinite(x) and x > 0)


def _pivots(h, l, upto, lookback, piv=PIV):
    """Confirmed swing pivots (piv bars each side) using only bars <= upto."""
    start = max(piv, upto - lookback)
    ph, pl = [], []
    for i in range(start, upto - piv + 1):
        wh, wl = h[i - piv:i + piv + 1], l[i - piv:i + piv + 1]
        if h[i] >= wh.max() and (h[i - piv:i] < h[i]).all(): ph.append(i)
        if l[i] <= wl.min() and (l[i - piv:i] > l[i]).all(): pl.append(i)
    return ph, pl


def detect_valid_low(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    r = last - 1                                   # the red candle that closed below the low
    atr = a[last]
    if last < 80 or not _ok(atr): return None
    if not (c[r] < o[r] and c[last] > c[r]): return None
    if not ((c[last] - o[last]) >= VL_CONF_BODY_ATR * atr and _cpos(h, l, c, last) >= VL_CONF_CPOS): return None
    ph, pl = _pivots(h, l, r - 1, VL_LOOKBACK)
    if len(pl) < 2: return None
    ws = max(0, r - VL_DOWN_BARS)
    p = ws + int(np.argmax(h[ws:r]))               # swing high where the decline started
    if p < 5 or r - p < 8: return None
    atr_p = a[p] if _ok(a[p]) else atr
    base = l[max(0, p - 40):p]
    if base.size == 0 or (h[p] - base.min()) < VL_RISE_ATR * atr_p: return None   # there was a rise first
    price = c[last]
    for i in reversed(pl):
        L = l[i]
        if i > r - 2: continue
        if c[i + 1:r].size and c[i + 1:r].min() < L: continue      # level not already lost by a close
        if not (c[r] < L < c[last]): continue                       # closed below, next candle back above
        if c[r - 1] < L: continue                                   # only ONE candle closed below
        if (L - c[r]) > VL_MAX_DEPTH_ATR * atr: continue
        if (h[p] - L) < VL_MIN_DROP_ATR * atr: continue
        broken = [j for j in pl if j > p and j != i and (l[j + 1:r + 1] < l[j]).any()]
        if len(broken) < VL_MIN_BROKEN: continue                    # staircase of broken lows
        tp1 = None
        for j in reversed(ph):                                      # last bounce high above price
            if j >= p and h[j] > price + 0.5 * atr:
                tp1 = h[j]
                break
        if tp1 is None and h[p] > price + 0.5 * atr: tp1 = h[p]
        tp2 = None
        if tp1 is not None:
            lv = sorted(l[j] for j in broken if l[j] > tp1 + 0.25 * atr)   # a previously broken low
            if lv: tp2 = lv[0]
            elif h[p] > tp1 + 0.25 * atr: tp2 = h[p]
        stop = min(l[r], l[last]) - VL_STOP_ATR * atr
        return {"level": L, "zone_low": min(l[r], l[last]), "zone_high": L, "stop": stop,
                "tp1": tp1, "tp2": tp2,
                "detail": f"closed below low {format_price(L)} then reclaimed | {len(broken)} lows broken before"}
    return None


def detect_double_sweep(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    s = last - 1                                   # sweep candle; the last candle confirms
    atr = a[last]
    if last < 80 or not _ok(atr): return None
    if not ((c[last] - o[last]) >= DS_CONF_BODY_ATR * atr and _cpos(h, l, c, last) >= DS_CONF_CPOS): return None
    ph, pl = _pivots(h, l, s - 1, DS_LOOKBACK)
    for ci in reversed(ph):                        # C: the high that broke leg-1 high
        if s - ci > DS_MAX_C_AGE: break
        if s - ci < 3: continue
        atr_c = a[ci]
        if not _ok(atr_c): continue
        ws = max(0, ci - DS_LEG_SPAN)
        for ai in reversed([x for x in ph if ws <= x < ci - 3]):     # A candidates: leg-1 high
            if h[ai] >= h[ci] - DS_BREAK_ATR * atr_c: continue        # C must break A
            seg = l[ai + 1:ci]
            if seg.size < 3: continue
            bi = ai + 1 + int(np.argmin(seg))                         # correction low of leg 1
            L = l[bi]
            if h[ai] < h[ws:bi + 1].max(): continue                   # A is the top before the correction
            base = l[max(0, ai - 40):ai]
            if base.size == 0 or (h[ai] - base.min()) < DS_LEG1_ATR * atr_c: continue
            if (h[ai] - L) < DS_MIN_PULL_ATR * atr_c: continue
            if (h[ci] - L) < DS_MIN_DROP_ATR * atr: continue
            if l[ci + 1:s].min() < L - DS_MIN_PIERCE_ATR * atr: continue    # first return to L only
            if c[ci + 1:s].min() < L: continue                              # no earlier close below L
            pierce = L - l[s]
            if not (DS_MIN_PIERCE_ATR * atr <= pierce <= DS_MAX_PIERCE_ATR * atr): continue
            if c[last] <= L: continue
            price = c[last]
            tp1 = h[ai] if h[ai] > price + 0.25 * atr else None
            tp2 = h[ci] if h[ci] > price + 0.25 * atr else None
            stop = min(l[s], l[last]) - DS_STOP_ATR * atr
            return {"level": L, "zone_low": min(l[s], l[last]), "zone_high": L, "stop": stop,
                    "tp1": tp1, "tp2": tp2,
                    "detail": f"leg-1 high {format_price(h[ai])} broken, back to correction low {format_price(L)}, swept and confirmed"}
    return None


def detect_abcd_collar(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    atr = a[last]
    if last < 80 or not _ok(atr): return None
    ph, pl = _pivots(h, l, last - 1, AC_LOOKBACK)
    for di in reversed(pl):                        # D: end of leg 2 (first touch of the line)
        if last - di > AC_MAX_D_AGE: break
        prev_h = [x for x in ph if x < di]
        if not prev_h: continue
        ci = prev_h[-1]                            # C: top of the correction (node)
        if di - ci < 3: continue
        atr_c = a[ci]
        if not _ok(atr_c): continue
        ws = max(0, ci - AC_LEG_SPAN)
        found = None
        for ai in reversed([x for x in ph if ws <= x < ci - 2]):     # A candidates: top of leg 1
            if h[ai] <= h[ci]: continue
            seg = l[ai:ci]
            if seg.size < 3: continue
            bi = ai + int(np.argmin(seg))                             # B: bottom of leg 1
            if h[ai:bi + 1].max() > h[ai]: continue                   # A must be the top before the drop to B
            AB, CD = h[ai] - l[bi], h[ci] - l[di]
            if AB < AC_MIN_LEG_ATR * atr_c: continue
            if abs(CD - AB) > AC_LEG_TOL * AB: continue
            found = (ai, bi, AB, CD)
            break
        if found is None: continue
        ai, bi, AB, CD = found
        n0, n1 = max(0, ci - 1), ci + 2                 # node = the 3 bars around C (before the leg-2 drop)
        node_low, node_high = l[n0:n1].min(), h[n0:n1].max()
        if (node_high - node_low) > AC_NODE_ATR * atr_c: continue              # a tight node at C
        line = l[di]
        k = None
        for t in range(di + 2, last):              # first bar that dips below the line
            if l[t] < line - AC_MIN_DIP_ATR * atr:
                k = t
                break
        if k is None: continue
        s1 = h[di + 1:k].max()                     # left shoulder
        if s1 - line < AC_MIN_SHOULDER_ATR * atr: continue
        j = None
        for t in range(k, min(last, k + AC_MAX_DIP_BARS + 1)):   # first close back above the line
            if c[t] > line:
                j = t
                break
        if j is None or j > last - 1: continue
        dip_low = l[k:j + 1].min()
        if (line - dip_low) > AC_MAX_DIP_ATR * atr: continue
        rs = h[j:last].max()                       # right shoulder
        if rs - line < AC_MIN_SHOULDER_ATR * atr: continue
        sh1, sh2 = s1 - line, rs - line
        if min(sh1, sh2) / max(sh1, sh2) < AC_SHOULDER_RATIO: continue
        if j + 1 < last and (l[j + 1:last] <= line + AC_TOUCH_ATR * atr).any(): continue   # first pullback only
        if not (l[last] <= line + AC_TOUCH_ATR * atr and c[last] > line): continue         # pullback to D that holds
        price = c[last]
        tp1 = node_low if node_low > price + 0.25 * atr else None
        tp2 = node_high if (tp1 is not None and node_high > tp1) else None
        stop = dip_low - AC_STOP_ATR * atr
        return {"level": line, "zone_low": line, "zone_high": line + AC_TOUCH_ATR * atr, "stop": stop,
                "tp1": tp1, "tp2": tp2,
                "detail": f"AB={format_price(AB)} CD={format_price(CD)} | entry line D {format_price(line)} | target: node"}
    return None


def _fc_try(o, h, l, c, a, ph, pl, hi, ai, atr):
    """FVG_CHANNEL check for one (leg-2 top, leg-1 top) pair. Returns a setup dict or None."""
    last = len(c) - 1
    atr_h = a[hi]
    bi = ai + int(np.argmin(l[ai:hi]))             # correction low between the legs
    gaps = []
    for j in range(bi + 1, hi):                    # bullish FVGs made while leg 2 crossed A
        gl, gh = h[j - 1], l[j + 1]
        if gh - gl < FC_MIN_GAP_ATR * atr_h: continue
        if gh >= h[ai] - FC_FVG_TOL_ATR * atr_h and gl <= h[ai] + FC_FVG_TOL_ATR * atr_h:
            gaps.append((abs((gl + gh) / 2.0 - h[ai]), gl, gh, j))
    if not gaps: return None
    gaps.sort()                                    # closest to the leg-1 high first
    hs = [x for x in ph if x >= hi]
    ls = [x for x in pl if x > hi]
    if len(hs) < 2 or len(ls) < 2: return None     # needs a descending channel
    i1, i2 = hs[-2], hs[-1]
    if not (h[i2] < h[i1]): return None
    fb_low = None
    for t in range(last - FC_BREAK_BARS + 1, last + 1):                     # fake break of the lower channel line
        lt = [x for x in ls if x < t]              # only pivots that existed before bar t (the break itself is not one)
        if len(lt) < 2: continue
        j1, j2 = lt[-2], lt[-1]
        if not (l[j2] < l[j1]): continue           # descending lows
        line_t = l[j2] + (l[j2] - l[j1]) / (j2 - j1) * (t - j2)
        if l[t] < line_t - FC_FAKE_ATR * atr and c[t] >= line_t:
            fb_low = l[t] if fb_low is None else min(fb_low, l[t])
    if fb_low is None: return None
    case = None
    if ((c[last] - o[last]) >= FC_REACT_BODY_ATR * atr and _cpos(h, l, c, last) >= FC_REACT_CPOS):
        case = "strong reaction candle"
    else:
        cs = slice(last - FC_CONS_BARS, last)
        if (h[cs].max() - l[cs].min()) <= FC_CONS_MAX_ATR * atr and c[last] > h[cs].max() and c[last] > o[last]:
            case = "consolidation break"
    if case is None: return None
    price = c[last]
    for _, gl, gh, gj in gaps:
        if c[gj + 2:last + 1].min() < gl - FC_TOUCH_ATR * atr: continue            # FVG lost
        if l[last - 5:last + 1].min() > gh + FC_TOUCH_ATR * atr: continue          # price not at this FVG
        if case == "strong reaction candle" and l[last - 1:last + 1].min() > gh + FC_TOUCH_ATR * atr: continue
        if case == "consolidation break" and l[last - FC_CONS_BARS:last].min() > gh + FC_TOUCH_ATR * atr: continue
        tp1 = h[i2] if h[i2] > price + 0.25 * atr else None
        tp2 = h[hi] if (tp1 is not None and h[hi] > tp1) else None
        stop = min(gl, fb_low) - FC_STOP_ATR * atr
        return {"level": gh, "zone_low": gl, "zone_high": gh, "stop": stop, "tp1": tp1, "tp2": tp2,
                "detail": f"{case} from FVG {format_price(gl)}-{format_price(gh)} | channel fake break"}
    return None


def detect_fvg_channel(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    atr = a[last]
    if last < 80 or not _ok(atr): return None
    ph, pl = _pivots(h, l, last - 1, FC_LOOKBACK)
    for hi in reversed(ph):                        # H2: top of leg 2
        age = last - hi
        if age < FC_H2_MIN_AGE: continue
        if age > FC_H2_MAX_AGE: break
        atr_h = a[hi]
        if not _ok(atr_h): continue
        ws = max(0, hi - FC_LEG_SPAN)
        for ai in reversed([x for x in ph if ws <= x < hi - 3]):    # A candidates: leg-1 high
            if h[ai] >= h[hi] - FC_BREAK_ATR * atr_h: continue      # leg 2 must break A
            seg = l[ai:hi]
            bi = ai + int(np.argmin(seg))
            if h[ai] < h[ws:bi + 1].max(): continue                 # A is the top before the correction
            base = l[max(0, ai - 40):ai]
            if base.size == 0 or (h[ai] - base.min()) < FC_LEG1_ATR * atr_h: continue
            res = _fc_try(o, h, l, c, a, ph, pl, hi, ai, atr)
            if res: return res
    return None


# --- SWEEP_CHOCH (from the second scanner): liquidity sweep of a 20-bar low, then CHoCH ---
SC_LOOKBACK = int(os.getenv("SC_LOOKBACK", "20"))
SC_SWEEP_BARS = int(os.getenv("SC_SWEEP_BARS", "5"))
SC_CHOCH_BARS = int(os.getenv("SC_CHOCH_BARS", "10"))
SC_MIN_RVOL = float(os.getenv("SC_MIN_RVOL", "1.5"))
SC_MIN_BODY_ATR = float(os.getenv("SC_MIN_BODY_ATR", "0.5"))
SC_MIN_CPOS = float(os.getenv("SC_MIN_CPOS", "0.60"))
SC_RSI_MIN, SC_RSI_MAX = 40.0, 75.0
SC_STOP_ATR = 0.2
SC_MAX_RISK_ATR = float(os.getenv("SC_MAX_RISK_ATR", "5.0"))   # entry too far from the sweep low = late entry

# --- BASE_BREAK (from the second scanner): flat 24-bar base, huge candle closes above it ---
BB_BARS = int(os.getenv("BB_BARS", "24"))
BB_MAX_RANGE_PCT = float(os.getenv("BB_MAX_RANGE_PCT", "6.0"))
BB_CALM_ATR = float(os.getenv("BB_CALM_ATR", "2.0"))
BB_BODY_ATR = float(os.getenv("BB_BODY_ATR", "3.0"))
BB_MIN_MOVE_PCT = float(os.getenv("BB_MIN_MOVE_PCT", "4.0"))
BB_LATE_MOVE_PCT = float(os.getenv("BB_LATE_MOVE_PCT", "15.0"))  # above this the entry is too late -> no signal
BB_MIN_RVOL = float(os.getenv("BB_MIN_RVOL", "3.0"))
BB_MIN_CPOS = 0.70
BB_STOP_ATR = 0.2


def _rsi_last(c, period=14):
    d = np.diff(c)
    if d.size < period + 1: return 50.0
    ag = pd.Series(np.clip(d, 0, None)).ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean().iloc[-1]
    al = pd.Series(np.clip(-d, 0, None)).ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean().iloc[-1]
    if not (np.isfinite(ag) and np.isfinite(al)): return 50.0
    if al == 0: return 100.0 if ag > 0 else 50.0
    return float(100.0 - 100.0 / (1.0 + ag / al))


def detect_sweep_choch(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    atr = a[last]
    if last < 60 or not _ok(atr): return None
    sweep = None
    for i in range(last, max(SC_LOOKBACK, last - SC_SWEEP_BARS) - 1, -1):
        ref_low = l[i - SC_LOOKBACK:i].min()
        if ref_low <= 0: continue
        if not (c[i] > o[i] and l[i] < ref_low < c[i] and _cpos(h, l, c, i) >= 0.5): continue
        if i < last and l[i + 1:].min() < l[i]: continue          # the sweep low must still hold
        sweep = (i, ref_low, l[i])
        break
    if sweep is None: return None
    si, ref_low, sweep_low = sweep
    ref_high = h[last - SC_CHOCH_BARS - 1:last - 1].max()
    if not (c[last - 1] <= ref_high < c[last]): return None        # CHoCH: this candle closes above the recent high
    if not ((c[last] - o[last]) >= SC_MIN_BODY_ATR * atr and _cpos(h, l, c, last) >= SC_MIN_CPOS): return None
    if rvol < SC_MIN_RVOL: return None
    if not (SC_RSI_MIN <= _rsi_last(c) <= SC_RSI_MAX): return None
    e200 = pd.Series(c).ewm(span=200, adjust=False).mean().iloc[-1]   # ~ 4H EMA50 on the 1H chart
    if not c[last] > e200: return None
    stop = sweep_low - SC_STOP_ATR * atr
    if (c[last] - stop) > SC_MAX_RISK_ATR * atr: return None
    return {"level": ref_low, "zone_low": sweep_low, "zone_high": ref_low, "stop": stop,
            "detail": f"swept 20-bar low {format_price(ref_low)} ({last - si} bars ago) | CHoCH above {format_price(ref_high)}"}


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
    if (np.abs(c[last - n:last] - o[last - n:last]) > BB_CALM_ATR * ba).any(): return None   # base must be calm
    patr, atr = a[last - 1], a[last]
    body = c[last] - o[last]
    if not (_ok(patr) and _ok(atr) and body >= BB_BODY_ATR * patr and _cpos(h, l, c, last) >= BB_MIN_CPOS): return None
    move = body / o[last] * 100.0 if o[last] > 0 else 0.0
    if move < BB_MIN_MOVE_PCT or move > BB_LATE_MOVE_PCT: return None
    if rvol < BB_MIN_RVOL: return None
    stop = min(l[last], bh) - BB_STOP_ATR * atr      # back inside the base = the breakout failed
    height = bh - bl
    return {"level": bh, "zone_low": bh, "zone_high": c[last], "stop": stop,
            "tp_hint": [bh + height, bh + 2 * height],
            "detail": f"24-bar base {range_pct:.1f}% wide, base high {format_price(bh)} | candle +{move:.1f}% | body {body / patr:.1f} ATR"}


# --- V30 additions: BULL_FLAG, W_NECKLINE, CUP_HANDLE (breakout of the pattern, then entry on the first retest) ---
BF_POLE_ATR = float(os.getenv("BF_POLE_ATR", "5.0"))      # flagpole must be at least this tall (ATR)
BF_MAX_RETRACE = float(os.getenv("BF_MAX_RETRACE", "0.5"))  # flag may give back at most this part of the pole
BF_MAX_AGE = int(os.getenv("BF_MAX_AGE", "8"))
WN_MAX_AGE = int(os.getenv("WN_MAX_AGE", "8"))
CH_MAX_AGE = int(os.getenv("CH_MAX_AGE", "8"))
PAT_TOUCH_ATR = 0.3
PAT_STOP_ATR = 0.3


def _first_retest_ok(h, l, c, b, last, level_at, atr_b):
    """Bars between the breakout bar b and the signal bar must not have closed back under the level
    and must not have touched it already (first retest only). level_at(i) gives the level on bar i."""
    for i in range(b + 1, last):
        lv = level_at(i)
        if c[i] < lv - PAT_TOUCH_ATR * atr_b: return False
        if l[i] <= lv + PAT_TOUCH_ATR * atr_b: return False
    return True


def detect_bull_flag(o, h, l, c, a, e50, rvol):
    """Flagpole -> descending flag channel -> close above the flag resistance -> first retest of that line."""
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
            if top_i > fs + max(2, L // 3): continue              # flag starts right under the pole top
            pole_low = l[fs - 12:fs + 1].min()
            pole = top - pole_low
            if pole < BF_POLE_ATR * a[fs] or not _ok(a[fs]): continue
            if (top - fl.min()) > BF_MAX_RETRACE * pole: continue
            x = np.arange(L, dtype=float)
            slope, icpt = np.polyfit(x, fh, 1)
            if slope >= -0.02 * atr_b: continue                    # flag must drift down
            icpt += float((fh - (slope * x + icpt)).max())         # resistance line touches the highest flag high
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
    """Double bottom (2nd low equal or higher) -> close above the neckline -> first retest of the neckline."""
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
            if not (low1 - 0.5 * atr_b <= low2 <= low1 + 1.5 * atr_b): continue   # equal low or higher low
            if b1 < 25 or c[b1 - 20] < min(low1, low2) + 2 * atr_b: continue        # came from a downtrend
            neck_i = b1 + int(h[b1:b2 + 1].argmax())
            neck = h[neck_i]
            depth = neck - min(low1, low2)
            if depth < 2 * atr_b: continue
            if h[b2 + 1:last].size and (l[b2 + 1:last].min() < min(low1, low2)): continue  # bottoms must hold
            for k in range(1, WN_MAX_AGE + 1):
                b = last - k
                if b <= b2: break
                if (c[b2 + 1:b] > neck).any(): continue                                # an earlier close above = not the first break
                if not (c[b] > neck and (c[b] - o[b]) >= 0.5 * a[b]): continue
                if not _first_retest_ok(h, l, c, b, last, lambda _i: neck, a[b]): continue
                if l[last] <= neck + PAT_TOUCH_ATR * atr_l and c[last] > neck and _cpos(h, l, c, last) >= 0.5:
                    stop = min(l[last], neck) - PAT_STOP_ATR * atr_l
                    return {"level": neck, "zone_low": neck, "zone_high": neck + PAT_TOUCH_ATR * atr_l, "stop": stop,
                            "tp_hint": [neck + depth, neck + 1.5 * depth],
                            "detail": f"W bottoms {format_price(low1)} / {format_price(low2)} | neckline {format_price(neck)} | broke {k} bars ago"}
    return None


def detect_cup_handle(o, h, l, c, a, e50, rvol):
    """Rounded cup between two equal rims -> short handle under the rim -> close above the rim -> first retest."""
    last = len(c) - 1
    if last < 85: return None
    atr_l = a[last]
    if not _ok(atr_l): return None
    ph, _ = _pivots(h, l, last, 110)
    for j in range(len(ph) - 1, 0, -1):
        rr = ph[j]
        for i in range(j - 1, -1, -1):
            ll = ph[i]
            span = rr - ll
            if not 20 <= span <= 70: continue
            rim = max(h[ll], h[rr])
            seg_l = l[ll:rr + 1]
            depth = rim - seg_l.min()
            atr_b = a[rr]
            if not _ok(atr_b) or depth < 3 * atr_b or depth > 0.35 * rim: continue
            if abs(h[ll] - h[rr]) > 0.15 * depth: continue                   # rims at about the same height
            if h[ll:rr + 1].max() > rim + 0.2 * atr_b: continue
            bot_i = ll + int(seg_l.argmin())
            if not (ll + 0.25 * span <= bot_i <= ll + 0.75 * span): continue   # bottom in the middle
            if (c[ll:rr + 1] <= seg_l.min() + 0.25 * depth).mean() < 0.30: continue   # rounded (U), not a V
            if ll < 20 or c[ll] <= c[ll - 20]: continue                       # prior uptrend
            for k in range(1, CH_MAX_AGE + 1):
                b = last - k
                hl = b - rr - 1                                               # handle length
                if hl < 2: break
                if hl > 15: continue
                handle_l, handle_h = l[rr + 1:b].min(), h[rr + 1:b].max()
                if handle_l < rim - 0.5 * depth or handle_h > rim + PAT_TOUCH_ATR * atr_b: continue
                if not (c[b] > rim and (c[b] - o[b]) >= 0.5 * a[b]) or not _ok(a[b]): continue
                if (c[rr + 1:b] > rim).any(): continue
                if not _first_retest_ok(h, l, c, b, last, lambda _i: rim, a[b]): continue
                if l[last] <= rim + PAT_TOUCH_ATR * atr_l and c[last] > rim and _cpos(h, l, c, last) >= 0.5:
                    stop = min(l[last], rim) - PAT_STOP_ATR * atr_l
                    return {"level": rim, "zone_low": rim, "zone_high": rim + PAT_TOUCH_ATR * atr_l, "stop": stop,
                            "tp_hint": [rim + depth, rim + 1.5 * depth],
                            "detail": f"cup {span} bars, depth {depth / rim * 100:.1f}% | handle {hl} bars | rim {format_price(rim)} | broke {k} bars ago"}
    return None


# --- V31 addition: MOMENTUM_PULLBACK (first pullback inside an explosive up-move that holds its upper half) ---
MP_IMPULSE_ATR = float(os.getenv("MP_IMPULSE_ATR", "4.0"))   # impulse leg size in ATR
MP_MIN_PCT = float(os.getenv("MP_MIN_PCT", "6.0"))           # ... and at least this many percent
MP_STRONG_BODY_ATR = float(os.getenv("MP_STRONG_BODY_ATR", "1.0"))
MP_MIN_STRONG = int(os.getenv("MP_MIN_STRONG", "2"))         # green candles with a big body inside the leg
MP_MAX_AGE = int(os.getenv("MP_MAX_AGE", "8"))               # bars between the leg top and the signal bar
MP_MIN_RETRACE = float(os.getenv("MP_MIN_RETRACE", "0.15"))  # a real pullback, not a pause
MP_MAX_RETRACE = float(os.getenv("MP_MAX_RETRACE", "0.5"))   # must hold the upper half of the leg
MP_STOP_ATR = 0.3
MP_MAX_RED_BODY_ATR = float(os.getenv("MP_MAX_RED_BODY_ATR", "1.2"))  # no strong red candle inside the pullback
MP_MIN_BOUNCE_BODY_ATR = float(os.getenv("MP_MIN_BOUNCE_BODY_ATR", "0.5"))
MP_RSI_MAX = float(os.getenv("MP_RSI_MAX", "72"))


def detect_momentum_pullback(o, h, l, c, a, e50, rvol):
    """Explosive leg (>= MP_MIN_STRONG big green candles) -> pullback that holds the upper half of the leg
    -> entry on the green bounce candle after a down candle. Entry stays below the leg top (never chases it)."""
    last = len(c) - 1
    if last < 60: return None
    atr_l = a[last]
    if not _ok(atr_l): return None
    lo = max(0, last - MP_MAX_AGE)
    t = lo + int(h[lo:last].argmax())                       # top of the leg (must be before the signal bar)
    if t < 12 or t >= last: return None
    s = t - 12 + int(l[t - 12:t + 1].argmin())              # start of the leg
    if not _ok(a[s]) or t - s < 2: return None
    leg = h[t] - l[s]
    if leg < MP_IMPULSE_ATR * a[s] or l[s] <= 0 or leg / l[s] * 100.0 < MP_MIN_PCT: return None
    body = c[s:t + 1] - o[s:t + 1]
    if int((body >= MP_STRONG_BODY_ATR * a[s:t + 1]).sum()) < MP_MIN_STRONG: return None
    pb_low = l[t + 1:last + 1].min()
    retrace = (h[t] - pb_low) / leg
    if not (MP_MIN_RETRACE <= retrace <= MP_MAX_RETRACE): return None
    if not (c[last] > o[last] and _cpos(h, l, c, last) >= 0.5 and c[last] > c[last - 1]): return None
    if not c[last - 1] < o[last - 1]: return None           # bounce right after a down candle
    if c[last] >= h[t]: return None                         # already back at the top -> would be chasing
    if (c[last] - o[last]) < MP_MIN_BOUNCE_BODY_ATR * atr_l: return None
    pb = slice(t + 1, last)
    if len(c[pb]) < 1 or ((o[pb] - c[pb]) > MP_MAX_RED_BODY_ATR * a[pb]).any(): return None   # sellers not in control
    if _rsi_last(c) > MP_RSI_MAX: return None
    if np.isfinite(e50[last]) and c[last] < e50[last]: return None
    stop = pb_low - MP_STOP_ATR * atr_l
    return {"level": pb_low, "zone_low": pb_low, "zone_high": c[last], "stop": stop,
            "leg_low": l[s], "leg_high": h[t],
            "tp_hint": [h[t], h[t] + 0.618 * leg],
            "detail": f"leg +{leg / l[s] * 100:.0f}% ({leg / a[s]:.1f} ATR) | pullback {retrace * 100:.0f}% of leg | top {format_price(h[t])}"}


# --- V32 addition: OB_RETEST (bullish order block created by a break of structure, first retest) ---
OB_BARS_BACK = int(os.getenv("OB_BARS_BACK", "15"))           # structure high = highest high of these bars
OB_BODY_ATR = float(os.getenv("OB_BODY_ATR", "1.0"))          # the BOS candle must be a real impulse
OB_MAX_AGE = int(os.getenv("OB_MAX_AGE", "30"))
OB_MAX_HEIGHT_ATR = float(os.getenv("OB_MAX_HEIGHT_ATR", "2.5"))
OB_STOP_ATR = 0.3


def detect_ob_retest(o, h, l, c, a, e50, rvol):
    """Break of structure (green impulse candle closes above the 15-bar high) -> the last red candle before it is the
    order block -> the first time price comes back into that block and closes up from it. Only with price above EMA50."""
    last = len(c) - 1
    if last < 60: return None
    atr_l = a[last]
    if not _ok(atr_l) or (np.isfinite(e50[last]) and c[last] < e50[last]): return None
    for j in range(last - 2, max(OB_BARS_BACK, last - OB_MAX_AGE) - 1, -1):
        if not (_ok(a[j]) and c[j] > o[j] and (c[j] - o[j]) >= OB_BODY_ATR * a[j]): continue
        ph = h[j - OB_BARS_BACK:j].max()
        if not (c[j] > ph and c[j - 1] <= ph): continue                     # this candle is the first close above structure
        i = next((k for k in range(j - 1, max(j - 7, 0), -1) if c[k] < o[k]), None)
        if i is None: continue
        ob_low, ob_top = l[i], o[i]
        if ob_top - ob_low > OB_MAX_HEIGHT_ATR * a[j]: continue
        if (l[j + 1:last] <= ob_top).any(): continue                         # first retest only
        if l[last] > ob_top or l[last] < ob_low - 0.2 * atr_l: continue      # must be inside the block and not through it
        if not (c[last] > (ob_low + ob_top) / 2.0 and c[last] > o[last] and _cpos(h, l, c, last) >= 0.5): continue
        top = h[j:last].max()
        return {"level": ob_top, "zone_low": ob_low, "zone_high": ob_top, "stop": ob_low - OB_STOP_ATR * atr_l,
                "leg_low": ob_low, "leg_high": top,
                "tp_hint": [top, top + 0.5 * (top - ob_low)],
                "detail": f"BOS {last - j} bars ago (closed above {format_price(ph)}) | order block {format_price(ob_low)}-{format_price(ob_top)}"}
    return None


TP1_MIN_R = 1.2     # nearest structural target must pay at least this much to be used as TP1
TP1_MAX_R = 3.0     # a structural level further than this is not a realistic first target
OWN_TP1_MIN_R = 1.0  # setups that bring their own TP1: below this the trade is not worth taking


def _struct_targets(price, stop, atr, h, l, hints=None, own1=None, own2=None):
    """Entry = signal-candle close. TP1/TP2 come from structure (measured moves / swing highs);
    R-based only as fallback. Returns (tp1, tp2) or None when the setup's own TP1 pays < 1R."""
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
    """Returns (plan, reject_reason). The stop is structural; if it is too far the signal is REJECTED, never clamped."""
    if not (np.isfinite(stop) and stop > 0 and price > stop): return None, "bad_stop"
    if atr > 0: stop = min(stop, price - 0.5 * atr)        # never tighter than half an ATR (noise)
    if (price - stop) > price * MAX_SL_PCT: return None, "sl_too_far"
    t = _struct_targets(price, stop, atr, h, l, hints, own1, own2)
    if t is None: return None, "low_rr"
    return {"entry": price, "stop": float(stop), "tp1": t[0], "tp2": t[1], "detail": detail,
            "zone_low": zone_low, "zone_high": zone_high}, None


NEW_SETUP_DETECTORS = {
    "BRK_RETEST": detect_brk_retest,
    "HALF_CANDLE": detect_half_candle,
    "RANGE_SPRING": detect_range_spring,
    "NODE_PULLBACK": detect_node_pullback,
    "ASC_TRIANGLE": detect_asc_triangle,
    "VALID_LOW": detect_valid_low,
    "DOUBLE_SWEEP": detect_double_sweep,
    "ABCD_COLLAR": detect_abcd_collar,
    "FVG_CHANNEL": detect_fvg_channel,
    "SWEEP_CHOCH": detect_sweep_choch,
    "BASE_BREAK": detect_base_break,
    "BULL_FLAG": detect_bull_flag,
    "W_NECKLINE": detect_w_neckline,
    "CUP_HANDLE": detect_cup_handle,
    "MOMENTUM_PULLBACK": detect_momentum_pullback,
    "OB_RETEST": detect_ob_retest,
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
# SIGNAL ANALYSIS
# =========================================================

def analyze_signal(df_1h, df_4h, df_1d, btc):
    df_1h = add_structure(add_indicators(df_1h))
    df_4h, df_1d = add_indicators(df_4h), add_indicators(df_1d)
    if len(df_1h) < 205 or len(df_4h) < 205 or len(df_1d) < MIN_AGE_DAYS:
        bump("short_history")
        return None
    last, prev = df_1h.iloc[-1], df_1h.iloc[-2]
    price, high_now, low_now = safe_float(last["close"]), safe_float(last["high"]), safe_float(last["low"])
    if price <= 0:
        bump("bad_price")
        return None
    rsi_value, rvol = safe_float(last["rsi"]), safe_float(last["rvol"])
    if safe_float(last["volume"]) <= 0 or rvol <= 0.05:
        bump("volume_zero")
        return None
    adx_value = safe_float(last["adx"])
    plus_di, minus_di = safe_float(last["plus_di"]), safe_float(last["minus_di"])
    di_bullish = plus_di > minus_di
    close_pos = safe_float(last["close_position"], 0.5)
    atr_value = safe_float(last["atr"])
    ema20, ema50, ema200 = safe_float(last["ema20"]), safe_float(last["ema50"]), safe_float(last["ema200"])
    bullish = safe_bool(last["bullish"])
    htf_bull_1h = price > ema200
    bull_1h = bool(htf_bull_1h)
    bull_4h = bool(safe_float(df_4h["close"].iloc[-1]) > safe_float(df_4h["ema50"].iloc[-1]))
    bull_1d = bool(safe_float(df_1d["close"].iloc[-1]) > safe_float(df_1d["ema50"].iloc[-1]))
    bull_1w = calculate_weekly_display_status(df_1d)
    htf_score = int(bull_1h) + int(bull_4h) + int(bull_1d)
    btc_score = int(btc.get("score", 0))
    rs = relative_strength(df_1h, btc.get("close_series"), RS_BARS)
    rs_strong = bool(np.isfinite(rs) and rs >= RS_MIN)
    strong_btc_ok = True
    recent_sweep = safe_bool(last["recent_sweep"])
    recent_hl = safe_bool(last["recent_higher_low"])
    recent_bos = safe_bool(last["recent_bos"])
    bos_now = safe_bool(last["bos"])
    recent_compression = safe_bool(last["recent_compression"])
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
    htf_gate_strong = (htf_bull_1h if (TV_PARITY_MODE or HUNT_MODE) else htf_score >= STRONG_MIN_HTF)
    diag = Counter()

    # =====================================================
    # 1. HUNTER SIGNAL (ONLY)
    # =====================================================
    comp_prev = df_1h["compression"].iloc[:-1].to_numpy(dtype=bool)
    true_indices = np.flatnonzero(comp_prev)
    if len(true_indices) > 0:
        bars_since_squeeze = int((len(comp_prev) - 1) - true_indices[-1])
        squeeze_recent = bars_since_squeeze < HUNTER_SQUEEZE_BARS
    else:
        bars_since_squeeze, squeeze_recent = -1, False
    near_support_ok = bool(np.isfinite(dist_to_support_pct) and dist_to_support_pct <= HUNTER_MAX_DIST)
    prev_atr = safe_float(prev["atr"], atr_value)
    body = price - safe_float(last["open"])
    body_atr_mult = body / prev_atr if prev_atr > 0 else 0.0
    explosive = bool(prev_atr > 0 and body >= prev_atr * HUNTER_BODY_ATR and close_pos >= HUNTER_CLOSE_POS)
    range_high_10 = safe_float(df_1h["high"].iloc[-HUNTER_RANGE_LOOKBACK - 1:-1].max())
    range_break = bool(np.isfinite(range_high_10) and price > range_high_10)
    hunter_structure = bool(bos_now or range_break)
    low_ref = safe_float(df_1h["low"].iloc[-25:-1].min())
    prev_close = safe_float(prev["close"])
    rise_before = (((prev_close - low_ref) / low_ref) * 100.0) if low_ref > 0 else 0.0
    not_pumped_ok = rise_before <= HUNTER_MAX_RISE
    hunter_trend_ok = True if not HUNTER_NEED_TREND else htf_bull_1h
    hunter_signal = run_gates(diag, "HUNTER", [
        ("SQUEEZE", squeeze_recent),
        ("SUPPORT", near_support_ok),
        ("EXPLOSIVE", explosive),
        ("RVOL", rvol >= HUNTER_VOL_MULT),
        ("STRUCTURE", hunter_structure),
        ("RISE", not_pumped_ok),
        ("TREND", hunter_trend_ok),
        ("BTC_SOFT", strong_btc_ok)
    ])

    # =====================================================
    # 2. FAKE BREAKOUT HUNTER SIGNAL (NEW)
    # =====================================================
    fb_signal = False
    if True:  # V29: FAKE_BREAKOUT is evaluated independently; HUNTER never blocks it
        fb_squeeze = bool(recent_compression)
        fb_sweep = bool(last_sweep_idx >= 0 and (last_idx - last_sweep_idx) <= FB_SWEEP_LOOKBACK)
        fb_sweep_level = safe_float(last["sweep_low"], np.nan)
        fb_rejection = bool(np.isfinite(fb_sweep_level) and price > fb_sweep_level * 1.005)
        fb_body = abs(price - safe_float(last["open"]))
        fb_body_atr = fb_body / atr_value if atr_value > 0 else 0
        fb_strong_body = fb_body_atr >= FB_MIN_BODY_ATR
        fb_close_pos = close_pos >= FB_MIN_CLOSE_POS
        fb_volume = rvol >= FB_MIN_RVOL
        fb_trend = price > safe_float(last["ema50"])
        fb_bullish = bullish

        fb_signal = run_gates(diag, "FAKE_BREAKOUT", [
            ("SQUEEZE", fb_squeeze),
            ("SWEEP", fb_sweep),
            ("REJECTION", fb_rejection),
            ("STRONG_BODY", fb_strong_body),
            ("CLOSE_POS", fb_close_pos),
            ("VOLUME", fb_volume),
            ("TREND", fb_trend),
            ("BULLISH", fb_bullish),
        ])

    # V29: every signal carries its OWN entry / stop / targets (entry = close of the signal candle).
    signals, plans = [], {}
    arr_h = df_1h["high"].to_numpy(dtype=float)
    arr_l = df_1h["low"].to_numpy(dtype=float)

    def _accept(name, **kw):
        plan, why = _make_plan(price, atr=atr_value, h=arr_h, l=arr_l, **kw)
        if plan:
            plans[name] = plan
            signals.append(name)
            diag[f"PLAN.{name}.OK"] += 1
        else:
            diag[f"PLAN.{name}.REJECT_{why}"] += 1

    if hunter_signal:
        sq_end = int(true_indices[-1])
        sq_start = sq_end
        while sq_start - 1 >= 0 and comp_prev[sq_start - 1]: sq_start -= 1
        sq_high = float(arr_h[sq_start:sq_end + 1].max())
        sq_low = float(arr_l[sq_start:len(arr_l)].min())          # squeeze low (and anything since)
        _accept("HUNTER", stop=sq_low - 0.2 * atr_value, hints=[sq_high + (sq_high - sq_low)],
                detail=f"squeeze {sq_end - sq_start + 1} bars | body {body_atr_mult:.1f} ATR | breakout above {format_price(range_high_10)}",
                zone_low=sq_low, zone_high=sq_high)
    if fb_signal:
        fb_lo = safe_float(last["sweep_low"], np.nan)
        rng_hi = float(arr_h[-26:-1].max())
        _accept("FAKE_BREAKOUT", stop=fb_lo - 0.2 * atr_value, hints=[(rng_hi + fb_lo) / 2.0, rng_hi],
                detail=f"sweep {last_idx - last_sweep_idx} bars ago | closed back above the swept low",
                zone_low=fb_lo, zone_high=price)

    # NEW setups (independent signals, own names / rules / stop / targets)
    new_setups = detect_new_setups(df_1h)
    for name, det in list(new_setups.items()):
        diag[f"NEW_SETUP.{name}"] += 1
        _accept(name, stop=det["stop"], hints=det.get("tp_hint"), own1=det.get("tp1"), own2=det.get("tp2"),
                detail=det.get("detail", ""), zone_low=det.get("zone_low"), zone_high=det.get("zone_high"))
        if name not in plans: new_setups.pop(name, None)
        elif det.get("leg_low") is not None and det.get("leg_high") is not None:
            plans[name]["leg_low"], plans[name]["leg_high"] = float(det["leg_low"]), float(det["leg_high"])

    max_risk = price * MAX_SL_PCT
    risk = min(atr_value * SL_ATR_MULT, max_risk) if atr_value > 0 else max_risk
    if plans: risk = price - next(iter(plans.values()))["stop"]
    stop_loss = price - risk
    target_1 = price + risk * TP1_R
    target_2 = price + risk * TP2_R
    extra = compute_extra_metrics(df_1h, price, atr_value, risk, body_atr_mult) if signals else {}

    return {
        "price": price, "candle_ts": int(last["timestamp"]), "atr": atr_value, "rsi": rsi_value, "rvol": rvol,
        "adx": adx_value, "plus_di": plus_di, "minus_di": minus_di, "di_bullish": di_bullish,
        "htf_bull_1h": htf_bull_1h, "bull_1h": bull_1h, "bull_4h": bull_4h, "bull_1d": bull_1d,
        "bull_1w": bull_1w, "htf_score": htf_score, "btc_score": btc_score, "btc_regime": btc.get("regime", "UNAVAILABLE"),
        "btc_1h": btc.get("bull_1h", False), "btc_4h": btc.get("bull_4h", False), "btc_1d": btc.get("bull_1d", False),
        "rs": rs, "rs_strong": rs_strong,
        "signals": signals, "strength": 0, "stop_loss": stop_loss, "target_1": target_1, "target_2": target_2,
        "prev_day_high": prev_day_high, "weekly_high": weekly_high, "monthly_high": monthly_high,
        "res_status": res_status, "res_code": res_code, "dist_to_support_pct": dist_to_support_pct,
        "dist_to_ema200_pct": dist_to_ema200_pct, "sweep_age": sweep_age, "sweep_age_str": sweep_age_str,
        "sweep_depth_pct": sweep_depth_pct, "bars_since_squeeze": bars_since_squeeze, "body_atr_mult": body_atr_mult,
        "bos_now": bos_now, "range_break": range_break, "support_dist": (dist_to_support_pct if np.isfinite(dist_to_support_pct) else 999.0),
        "rise_before": rise_before, "diag": diag,
        "extra": extra, "above_ema20_1h": bool(ema20 > 0 and price > ema20),
        "research_context": research_context_metrics(df_1h) if signals else {},
        "new_setups": new_setups, "plans": plans, "_df_1h": df_1h,
        "_df_4h": df_4h, "_df_1d": df_1d, "_btc": btc
    }

# =========================================================
# V25.9 DATA-ONLY METRICS (logged to CSV, never used for signals)
# =========================================================

def compute_extra_metrics(df, price, atr_value, risk, body_atr_mult):
    out = {}
    try:
        last = df.iloc[-1]
        o, h, l, c = (safe_float(last["open"]), safe_float(last["high"]), safe_float(last["low"]), safe_float(last["close"]))
        rng = h - l
        out["upper_wick_pct"] = round((h - max(o, c)) / rng * 100.0, 1) if rng > 0 else ""
        out["body_atr"] = round(float(body_atr_mult), 2)
        ema20 = safe_float(last["ema20"])
        out["ext_ema20_atr"] = round((price - ema20) / atr_value, 2) if (atr_value > 0 and ema20 > 0) else ""

        highs = df["high"].to_numpy(dtype=float)[-201:-1]
        w, cands = 3, []
        for i in range(w, len(highs) - w):
            if highs[i] == highs[i - w:i + w + 1].max() and highs[i] > price * 1.0001:
                cands.append(highs[i])
        for hv in highs[-w:]:
            if hv > price * 1.0001: cands.append(hv)
        out["dist_resist_R"] = round((min(cands) - price) / risk, 2) if (cands and risk > 0) else ""

        ts = pd.to_numeric(df["timestamp"], errors="coerce").to_numpy(dtype=float)
        tp = ((df["high"] + df["low"] + df["close"]) / 3.0).to_numpy(dtype=float)
        vol = df["volume"].to_numpy(dtype=float)
        day_start = (int(ts[-1]) // 86_400_000) * 86_400_000
        m = ts >= day_start
        v_sum = vol[m].sum()
        vwap_d = (tp[m] * vol[m]).sum() / v_sum if v_sum > 0 else np.nan
        if np.isfinite(vwap_d) and vwap_d > 0:
            out["dist_vwap_pct"] = round((price / vwap_d - 1) * 100.0, 2)
            out["above_vwap"] = int(price > vwap_d)
            ema9 = float(df["close"].ewm(span=9, adjust=False).mean().iloc[-1])
            out["ema9_above_vwap"] = int(ema9 > vwap_d)
        v24 = vol[-24:].sum()
        vwap_24 = (tp[-24:] * vol[-24:]).sum() / v24 if v24 > 0 else np.nan
        out["dist_vwap24_atr"] = round((price - vwap_24) / atr_value, 2) if (np.isfinite(vwap_24) and atr_value > 0) else ""
        out["hour_utc"] = int(((int(ts[-1]) + TF_MS["1H"]) // TF_MS["1H"]) % 24)
        hr = out["hour_utc"]
        out["session_utc"] = "ASIA" if hr < 7 else "LONDON" if hr < 13 else "NEW_YORK" if hr < 21 else "LATE"
        pm = (ts >= day_start - 86_400_000) & (ts < day_start)
        if pm.any():
            hi_d, lo_d = float(df["high"].to_numpy(dtype=float)[pm].max()), float(df["low"].to_numpy(dtype=float)[pm].min())
            out["dist_pdh_pct"] = round((price / hi_d - 1) * 100.0, 2) if hi_d > 0 else ""
            out["dist_pdl_pct"] = round((price / lo_d - 1) * 100.0, 2) if lo_d > 0 else ""
    except Exception as exc:
        logger.warning("EXTRA METRICS ERROR: %s", exc)
    return out

def fetch_derivative_context(symbol):
    out = {"funding": "", "oi_chg_1h": "", "oi_chg_4h": ""}
    try:
        d = get_json(f"{OKX_BASE}/api/v5/public/funding-rate", {"instId": symbol}, retries=2)
        rows = rows_from_response(d)
        if rows and rows[0].get("fundingRate") not in (None, ""):
            out["funding"] = round(safe_float(rows[0].get("fundingRate")) * 100.0, 4)
    except Exception as exc:
        logger.warning("FUNDING ERROR | %s | %s", symbol, exc)
    try:
        d = get_json(f"{OKX_BASE}/api/v5/rubik/stat/contracts/open-interest-history", {"instId": symbol, "period": "1H", "limit": "6"}, retries=2)
        rows = rows_from_response(d)
        if rows and len(rows) >= 2:
            cur, p1 = safe_float(rows[0][1]), safe_float(rows[1][1])
            if cur > 0 and p1 > 0: out["oi_chg_1h"] = round((cur / p1 - 1) * 100.0, 2)
            if len(rows) >= 5:
                p4 = safe_float(rows[4][1])
                if cur > 0 and p4 > 0: out["oi_chg_4h"] = round((cur / p4 - 1) * 100.0, 2)
    except Exception as exc:
        logger.warning("OI ERROR | %s | %s", symbol, exc)
    return out

def fetch_spot_context(symbol):
    """Research only: relative volume of the SPOT market (last closed hour vs the 20 before). Empty on any failure."""
    out = {"spot_rvol": ""}
    try:
        d = get_json(f"{OKX_BASE}/api/v5/market/candles", {"instId": symbol.replace("-SWAP", ""), "bar": "1H", "limit": "25"}, retries=1)
        rows = [r for r in rows_from_response(d) if len(r) >= 9 and str(r[8]) == "1"]      # closed candles, newest first
        if len(rows) >= 21:
            cur = safe_float(rows[0][5]); avg = float(np.mean([safe_float(r[5]) for r in rows[1:21]]))
            if avg > 0: out["spot_rvol"] = round(cur / avg, 2)
    except Exception as exc:
        logger.warning("SPOT CONTEXT ERROR | %s | %s", symbol, exc)
    return out

def backfill_scan_context(run_rows, breadth_pct):
    if not run_rows: return
    df = load_log()
    if df.empty: return
    ts_num = pd.to_numeric(df["candle_ts"], errors="coerce")
    n = len(run_rows)
    for symbol, cts in run_rows:
        mask = (df["symbol"].astype(str) == symbol) & (ts_num == cts)
        df.loc[mask, "n_signals_hour"] = n
        df.loc[mask, "breadth_pct"] = (round(breadth_pct, 1) if breadth_pct is not None else np.nan)
    save_log(df)

# =========================================================
# STRENGTH
# =========================================================

def calculate_signal_strength(result):
    weights = {"HUNTER": 25, "FAKE_BREAKOUT": 20}
    weights.update({k: v["weight"] for k, v in NEW_SETUP_INFO.items()})
    signals = result["signals"]
    score = sum(weights.get(s, 0) for s in signals)
    rvol, adx = safe_float(result["rvol"]), safe_float(result["adx"])
    if rvol >= 2.0: score += 12
    elif rvol >= 1.5: score += 8
    elif rvol >= 1.2: score += 5
    elif rvol >= 1.0: score += 3
    if adx >= 30: score += 6
    elif adx >= 25: score += 4
    elif adx >= 20: score += 2
    score += int(result["htf_score"]) * 3
    btc_score, btc_regime = int(result["btc_score"]), result["btc_regime"]
    if btc_regime == "UNAVAILABLE": btc_adjustment = 0
    elif btc_score >= 3: btc_adjustment = BTC_BULLISH_BONUS_3
    elif btc_score == 2: btc_adjustment = BTC_BULLISH_BONUS_2
    elif btc_score == 1: btc_adjustment = BTC_NEUTRAL_BONUS_1
    else: btc_adjustment = BTC_BEARISH_PENALTY
    score += btc_adjustment
    if result["rs_strong"]:
        score += RS_BONUS
        if btc_score <= 1 and btc_regime != "UNAVAILABLE": score += RS_BEARISH_BTC_EXTRA_BONUS
    if result["di_bullish"]: score += 4
    if "HUNTER" in signals: score += 5
    return max(0, min(100, int(score)))

# =========================================================
# TELEGRAM FORMAT
# =========================================================
def format_price(value):
  value = safe_float(value)
  if value <= 0:
    return "N/A"
  if value >= 1000:
    return f"{value:,.1f}"
  if value >= 1:
    return f"{value:.4f}".rstrip("0").rstrip(".")
  return f"{value:.4g}" if value >= 1e-4 else f"{value:.3e}"


def mf_circle(text):
    """Money flow display only: green = inflow confirmed, white = none. Logic untouched."""
    t = str(text)
    if t.startswith("✅"): return "🟢 Inflow"
    if t.startswith("⚠️"): return "🟡 Overheated"
    if t.startswith("❌"): return "🔴 Outflow"
    if t.startswith("❔"): return "❔ No data"
    return "⚪ Neutral"


# =========================================================
# TELEGRAM MESSAGE
# =========================================================

def symbol_link(symbol):
    """Coin name as a link to its OKX swap page: Telegram draws links in blue (HTML cannot colour text)."""
    base = symbol.replace("-USDT-SWAP", "")
    return f'<a href="https://www.okx.com/trade-swap/{html_escape(symbol.lower())}">{html_escape(base)}</a>'


def build_signal_message(symbol, result, name):
    """One Telegram message per signal: its own emoji, blue coin name, entry / SL / TP1 / TP2 from its own plan."""
    plan = result["plans"][name]
    info = SIGNAL_INFO[name]
    price, stop, t1, t2 = plan["entry"], plan["stop"], plan["tp1"], plan["tp2"]
    risk = price - stop
    pct = lambda x: (x / price - 1.0) * 100.0
    rr = lambda x: f"{(x - price) / risk:.2f}".rstrip("0").rstrip(".")
    rvol = safe_float(result.get("rvol"))
    rvol_text = f"{rvol:.1f}x" if rvol < 10 else f"{rvol:.0f}x"
    tf = lambda k: "🟢" if result[k] else "🔴"
    btc_map = {"BULLISH": "🟢 Bullish (3/3)", "MIXED-BULLISH": "🟡 Mild bull (2/3)", "WEAK": "🟠 Weak (1/3)", "BEARISH": "🔴 Bearish (0/3)"}
    lines = [
        f"{info['emoji']} <b>{info['title']}</b> | 1H | LONG",
        f"🔵 {symbol_link(symbol)}",
        "",
        f"🟢 Entry: <code>{format_price(price)}</code>",
    ]
    if plan.get("zone_low") and plan.get("zone_high"):
        lines.append(f"📍 Zone: <code>{format_price(plan['zone_low'])}</code> – <code>{format_price(plan['zone_high'])}</code>")
    if plan.get("detail"): lines.append(f"📝 {html_escape(str(plan['detail']), quote=False)}")
    lines += [
        f"🛑 SL: <code>{format_price(stop)}</code> ({pct(stop):.1f}%)",
        f"🎯 TP1: <code>{format_price(t1)}</code> (+{pct(t1):.1f}%) | {rr(t1)}R",
        f"🎯 TP2: <code>{format_price(t2)}</code> (+{pct(t2):.1f}%) | {rr(t2)}R",
        "",
        f"📊 Vol <b>{rvol_text}</b> | RSI <b>{result['rsi']:.1f}</b> | Score <b>{int(result['strength'])}/100</b>",
        f"📅 4H {tf('bull_4h')} | 1D {tf('bull_1d')} | 1W {tf('bull_1w')}",
        f"₿ BTC: {btc_map.get(str(result.get('btc_regime')), '⚪ N/A')}",
        f"💵 Money flow: {mf_circle(result.get('money_flow_status', ''))}",
    ]
    return "\n".join(lines)


# =========================================================
# TELEGRAM SEND
# =========================================================

def send_telegram(message):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning("TELEGRAM NOT CONFIGURED")
        return False
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    for attempt in range(TELEGRAM_RETRIES):
        try:
            response = SESSION.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": message, "parse_mode": "HTML", "disable_web_page_preview": True}, timeout=REQUEST_TIMEOUT)
            if response.status_code == 429:
                try: data = response.json(); wait_time = safe_float(data.get("parameters", {}).get("retry_after", 2), 2)
                except Exception: wait_time = 2
                time.sleep(max(1, wait_time))
                continue
            response.raise_for_status()
            data = response.json()
            if data.get("ok", False): return True
            logger.error("TELEGRAM API REJECTED: %s", data)
        except Exception as exc:
            logger.warning("TELEGRAM ATTEMPT %s FAILED: %s", attempt + 1, exc)
        if attempt < TELEGRAM_RETRIES - 1: time.sleep(1.5 * (attempt + 1))
    return False

# =========================================================
# CSV LOG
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
    keep = logged.isna() | (logged >= cutoff) | (df["status"].astype(str) == "pending")
    return df[keep]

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
        if str(getattr(row, "delivery", "sent")).lower() != "sent": continue
        try:
            for signal in str(row.signals).split("+"):
                keys.add(make_key(row.symbol, row.candle_ts, signal))
        except Exception: continue
    return keys

def compute_tags(result):
    """Short descriptive tags stored in the 'tag' log column (data only, never used for signals)."""
    tags = []
    try:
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
    except Exception as exc:
        logger.warning("TAGS ERROR: %s", exc)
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

def build_log_row(symbol, result, delivery):
    row = _build_log_row_base(symbol, result, delivery)
    ex = result.get("extra") or {}
    for col in EXTRA_LOG_COLUMNS: row[col] = ex.get(col, "")
    row["turnover_24h"] = round(safe_float(result.get("volume_24h")))
    row["n_signals_hour"] = ""
    row["breadth_pct"] = ""
    for col in OUT_COLUMNS: row[col] = ""
    return row

def upsert_log(symbol, result, delivery="sent"):
    row = build_log_row(symbol, result, delivery)
    df = load_log()
    if df.empty:
        save_log(pd.DataFrame([row], columns=LOG_COLUMNS))
        return
    candle_numeric = pd.to_numeric(df["candle_ts"], errors="coerce")
    mask = (df["symbol"].astype(str) == symbol) & (candle_numeric == int(result["candle_ts"])) & (df["signals"].astype(str) == row["signals"])
    matches = df.index[mask]
    if len(matches):
        idx = matches[-1]
        df = df.astype(object)  # newer pandas rejects '' written into float columns
        preserve = ["r1h", "r4h", "r24h", "mfe", "mae", "status"] + OUT_COLUMNS
        for col in LOG_COLUMNS:
            if col not in preserve: df.at[idx, col] = row[col]
    else:
        df = pd.concat([df, pd.DataFrame([row], columns=LOG_COLUMNS)], ignore_index=True)
    save_log(df)

# =========================================================
# OUTCOME TRACKING
# =========================================================

def classify_outcome(after, stop, tp1, tp2, horizon):
    """Look at the first `horizon` closed 1H bars after the signal and say what happened:
    SL = stop touched first (a bar touching both counts as SL), TP1 / TP2 = target reached,
    TP1>SL = TP1 was reached and the stop was touched afterwards, none = neither touched.
    Returns (label, bar number of the first event or None)."""
    hi = after["high"].to_numpy(dtype=float)[:horizon]
    lo = after["low"].to_numpy(dtype=float)[:horizon]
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


def update_outcomes():
    df = load_log()
    if df.empty: return
    numeric_cols = ["candle_ts", "price", "r1h", "r4h", "r24h", "mfe", "mae"]
    for col in numeric_cols: df[col] = pd.to_numeric(df[col], errors="coerce")
    for col in OUT_COLUMNS: df[col] = df[col].astype(object)
    now = utc_now_ms()
    cache = {}
    changed = False
    for idx, row in df.iterrows():
        if row["status"] in ("done", "expired") or str(row["delivery"]).lower() != "sent": continue
        ts = row["candle_ts"]
        if pd.isna(ts) or now < ts + TF_MS["1H"]: continue
        symbol = row["symbol"]
        if symbol not in cache:
            cache[symbol] = fetch_okx_candles(symbol, "1H", limit=100, enforce_minimum=False)
            time.sleep(0.1)
        candles = cache[symbol]
        if candles is None: continue
        # V29 FIX: horizons are measured in TIME (hours after the signal candle), not by counting candles,
        # so a missing candle on a thin coin (no trades that hour) neither blocks nor shifts the result.
        H1 = TF_MS["1H"]
        ref_now = SCAN_REF_MS or now
        if candles["timestamp"].iloc[0] > ts:      # fetched history does not reach back to the signal candle
            if now > ts + 95 * H1: df.at[idx, "status"] = "expired"; changed = True
            continue
        after_all = candles[candles["timestamp"] > ts].reset_index(drop=True)
        if after_all.empty:
            if now > ts + 100 * H1: df.at[idx, "status"] = "expired"; changed = True
            continue
        entry = safe_float(row["price"])
        if entry <= 0: continue
        upto = lambda n: after_all[after_all["timestamp"] <= ts + n * H1]
        complete = lambda n: ref_now >= ts + (n + 1) * H1      # the candle at ts + n hours has closed
        def ret(n):
            sub = upto(n)
            return round((sub["close"].iloc[-1] / entry - 1) * 100, 2) if len(sub) else 0.0   # no trades = price unchanged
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
                    label, at = classify_outcome(sub, stop_, tp1_, tp2_, hrs) if len(sub) else ("none", None)
                    df.at[idx, col] = label
                    if hrs == 24: df.at[idx, "bars_to_hit"] = ("" if at is None else int((int(sub["timestamp"].iloc[at - 1]) - int(ts)) // H1))
        df.at[idx, "status"] = "done" if complete(24) else "pending"
        changed = True
    if changed:
        save_log(df)
        logger.info("OUTCOMES UPDATED")

# =========================================================
# ANALYZE ONE SYMBOL
# =========================================================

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
        gap = abs(ticker_price - candle_price) / candle_price
        if gap > PRICE_GAP_LIMIT: bump("price_gap"); return None
        result["change_24h"] = safe_float(ticker.get("change_24h"))
        result["volume_24h"] = safe_float(ticker.get("volume_24h"))
        result["candle_close_ms"] = int(result["candle_ts"]) + TF_MS["1H"]
        if result["signals"]: result["strength"] = calculate_signal_strength(result)
        return {"symbol": symbol, "result": result}
    except Exception as exc:
        bump("exception")
        logger.warning("ANALYZE ERROR | %s | %s", symbol, exc)
        return None

# =========================================================
# CANDLE CLOSE SYNC
# =========================================================

def wait_for_candle_close(max_wait=WAIT_FOR_CANDLE_SEC):
    hour = TF_MS["1H"]
    now = utc_now_ms()
    to_boundary_ms = hour - (now % hour)
    if to_boundary_ms <= 180_000:
        expected_close = (now // hour) * hour + hour
        extra_wait = to_boundary_ms / 1000.0
    else:
        expected_close = (now // hour) * hour
        extra_wait = 0.0
    expected_ts = expected_close - hour
    since_close = (now - expected_close) / 1000.0
    if since_close > 600:
        logger.info("CANDLE SYNC | late start: %.1f min after candle close", since_close / 60)
        return expected_close
    deadline = time.time() + extra_wait + max_wait
    confirmed = False
    while True:
        data = get_json(f"{OKX_BASE}/api/v5/market/candles", {"instId": BTC_INST_ID, "bar": "1H", "limit": "3"}, retries=2)
        for row in rows_from_response(data):
            if (len(row) >= 9 and str(row[8]) == "1" and int(safe_float(row[0])) == expected_ts):
                confirmed = True
                break
        if confirmed: break
        if time.time() >= deadline: break
        time.sleep(3)
    if not confirmed:
        bump("candle_not_confirmed")
        logger.warning("CANDLE SYNC | candle not confirmed in time, falling back to the previous closed candle")
        return expected_close - hour
    logger.info("CANDLE SYNC | confirmed | %.1f sec after candle close", (utc_now_ms() - expected_close) / 1000.0)
    return expected_close

def format_ref_time(ms):
    utc = pd.Timestamp(int(ms), unit="ms", tz="UTC")
    tehran = utc + pd.Timedelta(hours=3, minutes=30)
    return f"{tehran:%H:%M} Tehran | {utc:%H:%M} UTC"

def write_diagnostics_csv(diag_counts, analyzed):
    try:
        run_utc = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())
        rows = [{"run_utc": run_utc, "section": "RUN", "key": "analyzed", "count": analyzed}]
        if SCAN_REF_MS: rows.append({"run_utc": run_utc, "section": "RUN", "key": "candle_close_ms", "count": int(SCAN_REF_MS)})
        if SCAN_LAG_SEC is not None: rows.append({"run_utc": run_utc, "section": "RUN", "key": "scan_lag_s", "count": round(SCAN_LAG_SEC, 1)})
        for key, value in sorted(STATS.items()): rows.append({"run_utc": run_utc, "section": "REJECT", "key": key, "count": value})
        for key, value in sorted(diag_counts.items()): rows.append({"run_utc": run_utc, "section": key.split(".")[0], "key": key, "count": value})
        pd.DataFrame(rows, dtype=object).to_csv(DIAG_FILE, index=False)
        logger.info("DIAGNOSTICS CSV WRITTEN: %s", DIAG_FILE)
    except Exception as exc:
        logger.warning("DIAGNOSTICS CSV ERROR: %s", exc)

# =========================================================
# MONEY FLOW (NEW)
# =========================================================

MF_OI_HOURS = int(os.getenv("MF_OI_HOURS", "4"))       # OI change is measured over this many CLOSED hours
MF_OI_MIN_PCT = float(os.getenv("MF_OI_MIN_PCT", "0.5"))
MF_FUNDING_HOT = 0.0015


def get_money_flow_warning(symbol):
    """Display only. A failed request returns '❔ داده نیامد' (never confused with neutral)."""
    try:
        funding_data = get_json(f"{OKX_BASE}/api/v5/public/funding-rate", {"instId": symbol}, retries=2)
        funding_rows = rows_from_response(funding_data)
        oi_data = get_json(f"{OKX_BASE}/api/v5/rubik/stat/contracts/open-interest-history",
                           {"instId": symbol, "period": "1H", "limit": str(MF_OI_HOURS + 2)}, retries=2)
        oi_rows = rows_from_response(oi_data)
        # rows are newest first; row 0 is the still-running hour, so use closed hours 1 .. MF_OI_HOURS+1
        if not funding_rows or len(oi_rows) < MF_OI_HOURS + 2:
            logger.warning("MONEY FLOW NO DATA | %s | funding=%s oi_rows=%s", symbol, len(funding_rows), len(oi_rows))
            return "❔ داده نیامد"
        funding = safe_float(funding_rows[0].get("fundingRate"))
        cur_oi, prev_oi = safe_float(oi_rows[1][1]), safe_float(oi_rows[MF_OI_HOURS + 1][1])
        if cur_oi <= 0 or prev_oi <= 0:
            return "❔ داده نیامد"
        oi_chg = (cur_oi / prev_oi - 1) * 100.0
        logger.info("MONEY FLOW | %s | oi_%dh=%+.2f%% funding=%.5f", symbol, MF_OI_HOURS, oi_chg, funding)
        if oi_chg > MF_OI_MIN_PCT and funding < MF_FUNDING_HOT: return "✅ تایید شده (OI افزایشی + Funding نرمال)"
        if oi_chg > MF_OI_MIN_PCT: return "⚠️ اشباع لانگ (OI افزایشی + Funding بالا)"
        if oi_chg < -MF_OI_MIN_PCT: return "❌ خروج پول (OI کاهشی)"
        return "⚪ خنثی (تغییرات ناچیز)"
    except Exception as exc:
        logger.warning("MONEY FLOW ERROR | %s | %s", symbol, exc)
        return "❔ داده نیامد"

# =========================================================
# ANALYTICS (V30): Signal Behavior Tracker + Golden Trading Hours
# Research only. Runs AFTER signals were sent, inside try/except: it can never filter, block or delay a signal.
#  - signal_analytics.csv      one row per signal (id = symbol|candle_ts|setup), updated on every run until 24h are complete (V35)
#  - pattern_report.csv        per pattern: real results of the signals that were sent (kind = REAL_SIGNAL)
#  - entry_models_report.csv   per pattern x entry model x RR: hypothetical limit/next-open orders (kind = SIMULATED),
#                              unfilled orders are counted separately and are NOT losses; timeouts are NOT losses
#  - golden_hours_report.csv   per pattern and for the whole market: signal hour / weekday (UTC and Europe/Berlin),
#                              hour of TP1 and of the lowest low. Descriptive only, never used as a filter.
# Conventions: signal time = close of the signal candle; k = hours after the signal candle (bar at ts + k hours).
# realized_R: SL = -1, TP1 / TP1_THEN_SL = R at TP1 (exit at TP1), TP2 = R at TP2, NO_HIT_xxH = R of the close at the horizon (time exit),
# V35: tracking stops after 24h. Every report is built for two horizons: 12h (primary) and 24h (final); *_12h columns hold the 12h result.
# same-bar SL+TP = AMBIGUOUS (excluded from averages).
# =========================================================

ANALYTICS_ENABLED = os.getenv("ANALYTICS_ENABLED", "1").strip() == "1"
ANALYTICS_FILE = os.getenv("ANALYTICS_FILE", "signal_analytics.csv")
PATTERN_REPORT_FILE = os.getenv("PATTERN_REPORT_FILE", "pattern_report.csv")
ENTRY_MODELS_REPORT_FILE = os.getenv("ENTRY_MODELS_REPORT_FILE", "entry_models_report.csv")
GOLDEN_HOURS_FILE = os.getenv("GOLDEN_HOURS_FILE", "golden_hours_report.csv")
ANALYTICS_RETENTION_DAYS = int(os.getenv("ANALYTICS_RETENTION_DAYS", "180"))
ANALYTICS_MAX_SECONDS = int(os.getenv("ANALYTICS_MAX_SECONDS", "150"))
ANALYTICS_MIN_SAMPLE = int(os.getenv("ANALYTICS_MIN_SAMPLE", "20"))
ANALYTICS_TRACK_H = 24                     # V35: a signal is tracked for 24h at most (older rows keep their 48h / 72h columns)
ANALYTICS_PRIMARY_H = 12                   # primary evaluation horizon; 24h is the final one
ANALYTICS_REPORT_H = (ANALYTICS_PRIMARY_H, ANALYTICS_TRACK_H)
ANALYTICS_COLUMN_HORIZONS = (1, 4, 12, 24, 48, 72)     # columns kept for file compatibility
ANALYTICS_HORIZONS = tuple(h for h in ANALYTICS_COLUMN_HORIZONS if h <= ANALYTICS_TRACK_H)   # horizons that are filled for new rows
ANALYTICS_FILL_H = 6                       # a hypothetical limit order is cancelled if not filled within 6 hours
ANALYTICS_RR = (("1R", 1.0), ("1_5R", 1.5), ("2R", 2.0), ("3R", 3.0))
# V34: parallel SL / TP variants on the real signal-close entry (research only, never changes a signal).
# stop = entry - mult * (entry - real stop); target = k * (entry - variant stop), so every variant is measured in its own R.
ANALYTICS_SL_MULTS = (("sl075", 0.75), ("sl100", 1.0), ("sl125", 1.25), ("sl150", 1.5))
VARIANTS_REPORT_FILE = os.getenv("VARIANTS_REPORT_FILE", "variants_report.csv")
VARIANT_BURST_MIN = int(os.getenv("VARIANT_BURST_MIN", "30"))   # hours with this many signals = market-wide event, reported separately
ANALYTICS_MODELS = ("signal_close", "next_open", "pullback_025_atr", "pullback_050_atr", "pullback_100_atr", "zone_mid",
                    "ote_062", "ote_0705", "ote_079")
ANALYTICS_OTE = {"ote_062": 0.62, "ote_0705": 0.705, "ote_079": 0.79}   # fib retracement of the signal leg (ICT optimal trade entry)
ANALYTICS_QUEUE = []

# V33: research-only market context. These fields are recorded AFTER a setup has fired;
# they are deliberately not referenced by any detector, gate, score, plan or delivery rule.
RESEARCH_CONTEXT_COLUMNS = [
    "support_level", "support_dist_pct", "support_dist_atr",
    "bull_ob_low", "bull_ob_high", "bull_ob_dist_pct", "bull_ob_dist_atr", "bull_ob_age_bars", "bull_ob_near",
    "bull_fvg_low", "bull_fvg_high", "bull_fvg_dist_pct", "bull_fvg_dist_atr", "bull_fvg_age_bars", "bull_fvg_near",
    "bb_mid", "bb_upper", "bb_lower", "bb_pct_b", "bb_bandwidth_pct", "bb_squeeze",
    "cmf20", "obv_slope10_pct", "oi_chg_1h_pct", "oi_chg_4h_pct", "funding_pct", "money_flow_status"
]


def research_context_metrics(df):
    """Snapshot objective context at signal close. Research/logging only; never filters signals."""
    out = {k: np.nan for k in RESEARCH_CONTEXT_COLUMNS}
    out.update({"bull_ob_near": False, "bull_fvg_near": False, "bb_squeeze": False, "money_flow_status": ""})
    try:
        if df is None or len(df) < 30:
            return out
        d = df.reset_index(drop=True)
        i = len(d) - 1
        row = d.iloc[i]
        price = safe_float(row.get("close"), np.nan)
        atr = safe_float(row.get("atr"), np.nan)
        if not (np.isfinite(price) and price > 0):
            return out

        def zone_distance(zlo, zhi):
            if not (np.isfinite(zlo) and np.isfinite(zhi) and zlo > 0 and zhi >= zlo):
                return np.nan, np.nan
            if price < zlo: dist = zlo - price
            elif price > zhi: dist = price - zhi
            else: dist = 0.0
            return dist / price * 100.0, (dist / atr if np.isfinite(atr) and atr > 0 else np.nan)

        h = d["high"].to_numpy(float); l = d["low"].to_numpy(float)
        o = d["open"].to_numpy(float); c = d["close"].to_numpy(float)
        a = pd.to_numeric(d["atr"], errors="coerce").to_numpy(float)

        # Nearest confirmed swing-low support below current price (pivot already confirmed by add_structure).
        pivot_len = PIVOT_LENGTH
        pivot_lows = []
        first = max(pivot_len, i - 120)
        for pi in range(first, i - pivot_len + 1):
            window = l[pi - pivot_len:pi + pivot_len + 1]
            if l[pi] <= float(np.min(window)) and np.all(l[pi - pivot_len:pi] > l[pi]):
                if l[pi] <= price:
                    pivot_lows.append(float(l[pi]))
        if pivot_lows:
            support = max(pivot_lows)
            out["support_level"] = support
            out["support_dist_pct"] = (price / support - 1.0) * 100.0
            out["support_dist_atr"] = ((price - support) / atr) if np.isfinite(atr) and atr > 0 else np.nan

        # Bullish OB: last bearish candle before a bullish displacement closing above prior 15-bar high.
        ob_found = None
        for j in range(i - 1, max(15, i - 60), -1):
            if not (np.isfinite(a[j]) and a[j] > 0 and c[j] > o[j] and c[j] - o[j] >= 1.0 * a[j]):
                continue
            prior_high = np.max(h[j - 15:j])
            if not (c[j] > prior_high and c[j - 1] <= prior_high):
                continue
            red_idx = next((k for k in range(j - 1, max(j - 7, 0), -1) if c[k] < o[k]), None)
            if red_idx is None:
                continue
            zlo, zhi = float(l[red_idx]), float(o[red_idx])
            if zhi <= zlo or zhi - zlo > 2.5 * a[j]:
                continue
            # Fully invalidated blocks are not reported; partial retests remain measurable.
            if np.min(l[j + 1:i + 1]) < zlo:
                continue
            ob_found = (zlo, zhi, i - j)
            break
        if ob_found:
            zlo, zhi, age = ob_found
            dp, da = zone_distance(zlo, zhi)
            out.update({"bull_ob_low": zlo, "bull_ob_high": zhi, "bull_ob_dist_pct": dp,
                        "bull_ob_dist_atr": da, "bull_ob_age_bars": age,
                        "bull_ob_near": bool(np.isfinite(da) and da <= 1.0)})

        # Most recent still-valid bullish 3-candle FVG: low[i] > high[i-2].
        fvg_found = None
        for j in range(i - 1, max(2, i - 80), -1):
            zlo, zhi = float(h[j - 2]), float(l[j])
            if zhi <= zlo or (j + 1 <= i and np.min(l[j + 1:i + 1]) < zlo):
                continue
            fvg_found = (zlo, zhi, i - j)
            break
        if fvg_found:
            zlo, zhi, age = fvg_found
            dp, da = zone_distance(zlo, zhi)
            out.update({"bull_fvg_low": zlo, "bull_fvg_high": zhi, "bull_fvg_dist_pct": dp,
                        "bull_fvg_dist_atr": da, "bull_fvg_age_bars": age,
                        "bull_fvg_near": bool(np.isfinite(da) and da <= 1.0)})

        # Bollinger Bands (20, 2) snapshot.
        closes = pd.to_numeric(d["close"], errors="coerce")
        mid = closes.rolling(20, min_periods=20).mean().iloc[-1]
        std = closes.rolling(20, min_periods=20).std(ddof=0).iloc[-1]
        if np.isfinite(mid) and mid > 0 and np.isfinite(std):
            upper, lower = float(mid + 2 * std), float(mid - 2 * std)
            width = (upper - lower) / mid * 100.0
            width_series = (4.0 * closes.rolling(20, min_periods=20).std(ddof=0) / closes.rolling(20, min_periods=20).mean().replace(0, np.nan)) * 100.0
            recent_widths = width_series.iloc[max(0, i - 119):i + 1].dropna()
            squeeze_cut = float(recent_widths.quantile(0.20)) if len(recent_widths) >= 20 else np.nan
            out.update({"bb_mid": float(mid), "bb_upper": upper, "bb_lower": lower,
                        "bb_pct_b": ((price - lower) / (upper - lower)) if upper > lower else np.nan,
                        "bb_bandwidth_pct": width,
                        "bb_squeeze": bool(np.isfinite(squeeze_cut) and width <= squeeze_cut)})

        # Volume-derived money-flow proxies from OHLCV (not exchange order-flow delta).
        typical = (d["high"] + d["low"] + d["close"]) / 3.0
        money_flow_mult = ((2 * d["close"] - d["high"] - d["low"]) / (d["high"] - d["low"]).replace(0, np.nan)).fillna(0.0)
        vol = pd.to_numeric(d["volume"], errors="coerce").fillna(0.0)
        mfv = money_flow_mult * vol
        vol20 = vol.tail(20).sum()
        if vol20 > 0:
            out["cmf20"] = float(mfv.tail(20).sum() / vol20)
        direction = np.sign(d["close"].diff()).fillna(0.0)
        obv = (direction * vol).cumsum()
        if len(obv) >= 11:
            volume_base = float(vol.iloc[-10:].sum())
            delta = float(obv.iloc[-1] - obv.iloc[-11])
            out["obv_slope10_pct"] = (delta / volume_base * 100.0) if volume_base > 0 else np.nan
    except Exception as exc:
        logger.warning("RESEARCH CONTEXT ERROR: %s", exc)
    return out

_A_BASE = ["signal_id", "logged_at", "symbol", "setup", "candle_ts", "signal_time_utc", "signal_hour_utc", "signal_hour_berlin",
           "weekday_utc", "weekday_berlin", "price", "atr", "stop", "tp1", "tp2", "zone_low", "zone_high", "leg_low", "leg_high", "strength", "rvol", "rsi",
           "btc_regime", "status", "hours_observed"]
_A_PATH = ([f"{k}_{h}h_pct" for h in ANALYTICS_COLUMN_HORIZONS for k in ("ret", "mfe", "mae")] +
           ["lowest_low_pct", "lowest_low_time_utc", "lowest_low_hour_utc", "lowest_low_hour_berlin", "pullback_before_tp1_pct",
            "hours_to_tp1", "hours_to_tp2", "hours_to_sl", "tp1_hour_utc", "tp1_hour_berlin", "tp2_hour_utc", "tp2_hour_berlin",
            "outcome", "same_bar_ambiguity", "risk_pct", "r_tp1", "r_tp2", "realized_R"])
_A_MODEL = []
for _m in ANALYTICS_MODELS:
    _A_MODEL += [f"{_m}_entry", f"{_m}_fill_hour", f"{_m}_mfe_72h_pct", f"{_m}_mae_72h_pct"] + [f"{_m}_{_rr}_outcome" for _rr, _ in ANALYTICS_RR]
_A_VAR = [f"var_{_sl}_{_rr}" for _sl, _ in ANALYTICS_SL_MULTS for _rr, _ in ANALYTICS_RR]
# V35: per-horizon results. Empty until the horizon is complete (so quick SLs are never over-counted); the unsuffixed
# entry-model / variant columns hold the 24h result, the *_12h ones the 12h result.
_A_HZ = [f"{k}_{h}h" for h in ANALYTICS_REPORT_H for k in ("outcome", "realized_R")]
_A_MODEL12 = [f"{_m}_{_rr}_outcome_12h" for _m in ANALYTICS_MODELS for _rr, _ in ANALYTICS_RR]
_A_VAR12 = [f"{c}_12h" for c in _A_VAR]
ANALYTICS_COLUMNS = _A_BASE + RESEARCH_CONTEXT_COLUMNS + _A_PATH + _A_MODEL + _A_VAR + _A_HZ + _A_MODEL12 + _A_VAR12
_A_FINAL_EARLY = {"SL", "TP2", "TP1_THEN_SL", "AMBIGUOUS_SAME_BAR", "AMBIGUOUS_AFTER_TP1"}

# V35: columns for repeat-signal history, run context and the entry-time snapshot (research only, appended at the end of the file).
SIG_HISTORY_COLUMNS = ["sig_24h_count_total", "sig_24h_count_same_setup", "sig_24h_hours_since_last", "sig_24h_last_setup",
                       "sig_24h_last_outcome", "sig_24h_setups_list", "sig_same_candle_n_setups", "sig_same_candle_setups",
                       "n_signals_hour", "breadth_pct"]
ENTRY_SNAPSHOT_COLUMNS = [
    "entry_tf_1h_bull", "entry_tf_4h_bull", "entry_tf_1d_bull", "entry_tf_1w_bull", "entry_htf_score",
    "entry_dist_ema20_pct", "entry_dist_ema20_atr", "entry_dist_ema50_pct", "entry_dist_ema50_atr", "entry_dist_ema200_pct", "entry_dist_ema200_atr",
    "entry_candle_body_atr", "entry_upper_wick_atr", "entry_lower_wick_atr", "entry_upper_wick_pct", "entry_lower_wick_pct", "entry_close_pos",
    "entry_struct_break_atr", "entry_sweep_pierce_atr", "entry_sweep_age_bars",
    "entry_prev_vol", "entry_sig_vol", "entry_vol_ratio_prev", "entry_btc_score", "entry_rs_pct",
    "entry_price_to_entry_pct", "entry_price_to_entry_atr", "entry_price_to_zone_mid_pct", "entry_price_to_zone_mid_atr",
    "entry_dist_stop_pct", "entry_dist_stop_atr", "entry_rr_tp1", "entry_rr_tp2", "entry_deriv_data_status",
]
ANALYTICS_COLUMNS = ANALYTICS_COLUMNS + SIG_HISTORY_COLUMNS + ENTRY_SNAPSHOT_COLUMNS
ANALYTICS_RUN_CONTEXT = {}            # filled by main(): {"n_signals": symbols with a signal in this run, "breadth_pct": ...}
_HIST_BASE = None


def _hz_suffix(hrs):
    """Column suffix of a report horizon: the final (tracking) horizon uses the plain column names."""
    return "" if hrs == ANALYTICS_TRACK_H else f"_{hrs}h"


def _compute_entry_snapshot(df_1h, result, setup_name):
    """Entry-time snapshot (only data known at signal close, no future data). Research only; never used by a detector."""
    snap = {col: np.nan for col in ENTRY_SNAPSHOT_COLUMNS}
    try:
        if df_1h is None or len(df_1h) < 2:
            return snap
        d = df_1h.reset_index(drop=True)
        last, prev = d.iloc[-1], d.iloc[-2]
        plan = (result.get("plans") or {}).get(setup_name, {})
        price, open_c = safe_float(last.get("close"), np.nan), safe_float(last.get("open"), np.nan)
        high_c, low_c = safe_float(last.get("high"), np.nan), safe_float(last.get("low"), np.nan)
        atr = safe_float(last.get("atr"), np.nan)
        has_atr = np.isfinite(atr) and atr > 0
        rng_c = (high_c - low_c) if (np.isfinite(high_c) and np.isfinite(low_c)) else np.nan
        for tf in ("1h", "4h", "1d", "1w"):
            snap[f"entry_tf_{tf}_bull"] = int(bool(result.get(f"bull_{tf}", False)))
        snap["entry_htf_score"] = int(safe_float(result.get("htf_score"), 0))
        for tag in ("ema20", "ema50", "ema200"):
            ev = safe_float(last.get(tag), np.nan)
            if np.isfinite(price) and price > 0 and np.isfinite(ev) and ev > 0:
                snap[f"entry_dist_{tag}_pct"] = round((price / ev - 1.0) * 100.0, 3)
                if has_atr: snap[f"entry_dist_{tag}_atr"] = round((price - ev) / atr, 3)
        if np.isfinite(open_c) and np.isfinite(price) and has_atr:
            snap["entry_candle_body_atr"] = round(abs(price - open_c) / atr, 3)
        if np.isfinite(high_c) and np.isfinite(open_c) and np.isfinite(price):
            uw = max(0.0, high_c - max(open_c, price))
            lw = max(0.0, min(open_c, price) - low_c) if np.isfinite(low_c) else np.nan
            if has_atr:
                snap["entry_upper_wick_atr"] = round(uw / atr, 3)
                if np.isfinite(lw): snap["entry_lower_wick_atr"] = round(lw / atr, 3)
            if np.isfinite(rng_c) and rng_c > 0:
                snap["entry_upper_wick_pct"] = round(uw / rng_c * 100.0, 2)
                if np.isfinite(lw): snap["entry_lower_wick_pct"] = round(lw / rng_c * 100.0, 2)
        snap["entry_close_pos"] = round(safe_float(last.get("close_position"), 0.5), 3)
        # plans do not carry the detector level, so the top of the zone (the swept / broken / retested level) is the reference:
        # struct_break = close above (+) or below (-) that level, sweep_pierce = how far the signal candle's low went under it.
        lvl = safe_float(plan.get("zone_high"), np.nan)
        if np.isfinite(lvl) and lvl > 0 and has_atr:
            if np.isfinite(price): snap["entry_struct_break_atr"] = round((price - lvl) / atr, 3)
            if np.isfinite(low_c): snap["entry_sweep_pierce_atr"] = round(max(0.0, lvl - low_c) / atr, 3)
        sweep_age = safe_float(result.get("sweep_age"), np.nan)
        if np.isfinite(sweep_age) and sweep_age >= 0: snap["entry_sweep_age_bars"] = int(sweep_age)
        prev_vol, sig_vol = safe_float(prev.get("volume"), np.nan), safe_float(last.get("volume"), np.nan)
        if np.isfinite(prev_vol): snap["entry_prev_vol"] = round(prev_vol, 4)
        if np.isfinite(sig_vol): snap["entry_sig_vol"] = round(sig_vol, 4)
        if np.isfinite(prev_vol) and prev_vol > 0 and np.isfinite(sig_vol): snap["entry_vol_ratio_prev"] = round(sig_vol / prev_vol, 3)
        snap["entry_btc_score"] = int(safe_float(result.get("btc_score"), 0))
        rs_val = safe_float(result.get("rs"), np.nan)
        if np.isfinite(rs_val): snap["entry_rs_pct"] = round(rs_val, 3)
        entry_p = safe_float(plan.get("entry"), price)
        stop_p, tp1_p, tp2_p = (safe_float(plan.get(k), np.nan) for k in ("stop", "tp1", "tp2"))
        zl, zh = safe_float(plan.get("zone_low"), np.nan), safe_float(plan.get("zone_high"), np.nan)
        if np.isfinite(price) and price > 0 and np.isfinite(entry_p) and entry_p > 0:
            snap["entry_price_to_entry_pct"] = round((entry_p / price - 1.0) * 100.0, 3)
            if has_atr: snap["entry_price_to_entry_atr"] = round((entry_p - price) / atr, 3)
        if np.isfinite(zl) and np.isfinite(zh) and zh >= zl > 0 and np.isfinite(price) and price > 0:
            zmid = 0.5 * (zl + zh)
            snap["entry_price_to_zone_mid_pct"] = round((zmid / price - 1.0) * 100.0, 3)
            if has_atr: snap["entry_price_to_zone_mid_atr"] = round((zmid - price) / atr, 3)
        if np.isfinite(entry_p) and entry_p > 0 and np.isfinite(stop_p) and 0 < stop_p < entry_p:
            risk = entry_p - stop_p
            snap["entry_dist_stop_pct"] = round(risk / entry_p * 100.0, 3)
            if has_atr: snap["entry_dist_stop_atr"] = round(risk / atr, 3)
            if np.isfinite(tp1_p) and tp1_p > entry_p: snap["entry_rr_tp1"] = round((tp1_p - entry_p) / risk, 3)
            if np.isfinite(tp2_p) and tp2_p > entry_p: snap["entry_rr_tp2"] = round((tp2_p - entry_p) / risk, 3)
        extra = result.get("extra") or {}
        have = sum(1 for k in ("funding", "oi_chg_1h", "oi_chg_4h") if str(extra.get(k, "")) != "" and np.isfinite(safe_float(extra.get(k), np.nan)))
        snap["entry_deriv_data_status"] = "FULL" if have == 3 else ("PARTIAL" if have else "UNAVAILABLE")
    except Exception as exc:
        logger.warning("ENTRY SNAPSHOT ERROR | %s | %s", result.get("candle_ts"), exc)
    return snap


# =========================================================
# V35 STAGE 1 RESEARCH COLUMNS (s1_*): divergences, MACD, approximate CVD, higher-timeframe state, market structure
# (BOS / CHoCH / HH / HL / LH / LL), market state, session and a per-setup meta block. Everything is computed from candles that
# are already fetched (no extra API call) and only from data known at signal close. Research only: no detector or message uses it.
# =========================================================
S1_DIV_K = 3                 # bars on each side of a divergence pivot (a pivot is only used once it is confirmed)
S1_DIV_LOOKBACK = 40         # both pivots must lie inside the last 40 bars
S1_DIV_MIN_GAP = 4           # minimum bars between the two pivots
S1_STRUCT_K = 3              # 1H swing size for structure (4H / 1D / 1W use 2)
S1_EVENT_BARS = 30           # BOS / CHoCH are searched inside the last 30 bars
S1_DIV_INDICATORS = ("rsi", "obv", "macd", "cmf", "cvd")
S1_HTF_COLS = ["rsi", "dist_ema20_pct", "dist_ema50_pct", "dist_ema200_pct", "struct", "macd_hist_sign", "ret5_pct"]
S1_COLUMNS = (
    ["s1_macd_line_pct", "s1_macd_hist_atr", "s1_macd_hist_slope_atr", "s1_macd_bars_since_cross_up", "s1_macd_above_zero",
     "s1_cvd_slope3_pct", "s1_cvd_slope10_pct"] +
    [f"s1_div_{i}_{k}" for i in S1_DIV_INDICATORS for k in ("bull", "bear", "bull_age")] +
    ["s1_div_bull_count", "s1_div_bear_count", "s1_div_reg_bull_count"] +
    [f"s1_htf4h_{c}" for c in S1_HTF_COLS] + [f"s1_htf1d_{c}" for c in S1_HTF_COLS] +
    ["s1_htf1w_rsi", "s1_htf1w_dist_ema10_pct", "s1_htf1w_dist_ema20_pct", "s1_htf1w_struct", "s1_htf1w_ret4_pct"] +
    ["s1_struct_1h", "s1_last_pl_vs_prev", "s1_last_ph_vs_prev", "s1_bars_since_bos_up", "s1_bars_since_bos_down",
     "s1_bars_since_choch_up", "s1_bars_since_choch_down", "s1_dist_swing_high_atr", "s1_dist_swing_low_atr",
     "s1_bars_since_pivot_low", "s1_range50_pos"] +
    ["s1_btc_ret_1h_pct", "s1_btc_ret_4h_pct", "s1_btc_ret_24h_pct", "s1_btc_vol24_pct",
     "s1_coin_ret_24h_pct", "s1_coin_vol24_pct", "s1_coin_atr_pct", "s1_coin_atr_ratio100"] +
    ["s1_session_utc", "s1_is_weekend", "s1_setup_meta"]
)
ANALYTICS_COLUMNS = ANALYTICS_COLUMNS + S1_COLUMNS


def _s1_pivots(high, low, k, end=None):
    """Confirmed swing highs / lows (index lists) using only bars before `end` (a pivot needs k bars after it)."""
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


def _s1_struct_state(high, low, k, end=None):
    """UP (higher high + higher low), DOWN (lower high + lower low), MIXED, or '' when there are too few swings."""
    ph, pl = _s1_pivots(high, low, k, end)
    if len(ph) < 2 or len(pl) < 2: return "", ph, pl
    hh, hl = high[ph[-1]] > high[ph[-2]], low[pl[-1]] > low[pl[-2]]
    lh, ll = high[ph[-1]] < high[ph[-2]], low[pl[-1]] < low[pl[-2]]
    return ("UP" if (hh and hl) else "DOWN" if (lh and ll) else "MIXED"), ph, pl


def _s1_divergence(price_low, price_high, ind, k=S1_DIV_K):
    """Divergence of one indicator against price using the last two confirmed swing lows / highs.
    bull: REG (price lower low, indicator higher low) or HID (price higher low, indicator lower low); bear is the mirror on swing highs.
    Returns (bull, bear, bull_age)."""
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


def _s1_htf_block(df, prefix, out):
    """RSI / EMA distances / structure / MACD histogram sign / 5-bar return of a higher-timeframe frame (indicators already added)."""
    if df is None or len(df) < 40: return
    c = df["close"].to_numpy(dtype=float); price = c[-1]
    out[f"{prefix}_rsi"] = round(safe_float(df["rsi"].iloc[-1], np.nan), 2)
    for e in (20, 50, 200):
        ev = safe_float(df[f"ema{e}"].iloc[-1], np.nan)
        if np.isfinite(ev) and ev > 0 and price > 0: out[f"{prefix}_dist_ema{e}_pct"] = round((price / ev - 1) * 100, 3)
    out[f"{prefix}_struct"] = _s1_struct_state(df["high"].to_numpy(dtype=float), df["low"].to_numpy(dtype=float), 2)[0]
    cs = pd.Series(c)
    hist = (cs.ewm(span=12, adjust=False).mean() - cs.ewm(span=26, adjust=False).mean())
    hist = hist - hist.ewm(span=9, adjust=False).mean()
    out[f"{prefix}_macd_hist_sign"] = int(np.sign(hist.iloc[-1]))
    if len(c) > 5 and c[-6] > 0: out[f"{prefix}_ret5_pct"] = round((price / c[-6] - 1) * 100, 3)


def _compute_stage1(result, setup_name):
    out = {col: np.nan for col in S1_COLUMNS}
    try:
        df = result.get("_df_1h")
        if df is None or len(df) < 60: return out
        d = df.reset_index(drop=True)
        o, h, l, c, v = (d[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close", "volume"))
        n, price = len(d), c[-1]
        atr = safe_float(d["atr"].iloc[-1], np.nan); has_atr = np.isfinite(atr) and atr > 0
        # ---- indicator series: MACD, CMF(20), OBV, approximate CVD (candle delta = volume x close-location) ----
        cs = pd.Series(c)
        macd = cs.ewm(span=12, adjust=False).mean() - cs.ewm(span=26, adjust=False).mean()
        sig = macd.ewm(span=9, adjust=False).mean(); hist = (macd - sig).to_numpy()
        rng = h - l
        clv = np.where(rng > 0, ((c - l) - (h - c)) / np.where(rng > 0, rng, 1.0), 0.0)
        mfv = clv * v
        vs = pd.Series(v)
        cmf = (pd.Series(mfv).rolling(20).sum() / vs.rolling(20).sum().replace(0, np.nan)).to_numpy()
        obv = np.cumsum(np.sign(np.diff(c, prepend=c[0])) * v)
        cvd = np.cumsum(mfv)
        if price > 0: out["s1_macd_line_pct"] = round(macd.iloc[-1] / price * 100, 4)
        if has_atr:
            out["s1_macd_hist_atr"] = round(hist[-1] / atr, 4)
            out["s1_macd_hist_slope_atr"] = round((hist[-1] - hist[-2]) / atr, 4)
        md = (macd - sig).to_numpy(); cross = np.where((md[1:] > 0) & (md[:-1] <= 0))[0]
        out["s1_macd_bars_since_cross_up"] = int(n - 2 - cross[-1]) if len(cross) else np.nan
        out["s1_macd_above_zero"] = int(macd.iloc[-1] > 0)
        for nb, key in ((3, "s1_cvd_slope3_pct"), (10, "s1_cvd_slope10_pct")):
            vsum = v[-nb:].sum()
            if vsum > 0: out[key] = round(mfv[-nb:].sum() / vsum * 100, 2)
        # ---- divergences ----
        series = {"rsi": d["rsi"].to_numpy(dtype=float), "obv": obv, "macd": hist, "cmf": cmf, "cvd": cvd}
        nb_, nr_, rb_ = 0, 0, 0
        for name in S1_DIV_INDICATORS:
            bull, bear, age = _s1_divergence(l, h, series[name])
            out[f"s1_div_{name}_bull"], out[f"s1_div_{name}_bear"], out[f"s1_div_{name}_bull_age"] = bull, bear, age
            nb_ += int(bool(bull)); nr_ += int(bool(bear)); rb_ += int(bull == "REG")
        out["s1_div_bull_count"], out["s1_div_bear_count"], out["s1_div_reg_bull_count"] = nb_, nr_, rb_
        # ---- higher timeframes (4H and 1D carry indicators already; 1W is built from the daily candles, current week excluded) ----
        _s1_htf_block(result.get("_df_4h"), "s1_htf4h", out); _s1_htf_block(result.get("_df_1d"), "s1_htf1d", out)
        try:
            d1 = result.get("_df_1d")
            if d1 is not None and len(d1) >= 60:
                w = d1.copy(); w.index = pd.to_datetime(w["timestamp"], unit="ms", utc=True)
                wk = w.resample("W-SUN").agg({"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}).dropna()
                wk = wk[wk.index < pd.Series([0], index=[scan_now_ts()]).resample("W-SUN").max().index[-1]]
                if len(wk) >= 15:
                    wc = wk["close"]; out["s1_htf1w_rsi"] = round(safe_float(calculate_rsi(wc, 14).iloc[-1], np.nan), 2)
                    e10 = float(ema(wc, 10).iloc[-1]); out["s1_htf1w_dist_ema10_pct"] = round((wc.iloc[-1] / e10 - 1) * 100, 3)
                    if len(wk) >= 20:
                        e20 = float(ema(wc, 20).iloc[-1]); out["s1_htf1w_dist_ema20_pct"] = round((wc.iloc[-1] / e20 - 1) * 100, 3)
                    out["s1_htf1w_struct"] = _s1_struct_state(wk["high"].to_numpy(dtype=float), wk["low"].to_numpy(dtype=float), 2)[0]
                    if len(wc) > 4: out["s1_htf1w_ret4_pct"] = round((wc.iloc[-1] / wc.iloc[-5] - 1) * 100, 3)
        except Exception as exc:
            logger.warning("S1 WEEKLY ERROR: %s", exc)
        # ---- 1H market structure: state, last swings, BOS / CHoCH events inside the last bars ----
        state, ph, pl = _s1_struct_state(h, l, S1_STRUCT_K)
        out["s1_struct_1h"] = state
        if len(pl) >= 2: out["s1_last_pl_vs_prev"] = "HL" if l[pl[-1]] > l[pl[-2]] else "LL" if l[pl[-1]] < l[pl[-2]] else "EQ"
        if len(ph) >= 2: out["s1_last_ph_vs_prev"] = "HH" if h[ph[-1]] > h[ph[-2]] else "LH" if h[ph[-1]] < h[ph[-2]] else "EQ"
        if ph and has_atr: out["s1_dist_swing_high_atr"] = round((price - h[ph[-1]]) / atr, 3)
        if pl and has_atr: out["s1_dist_swing_low_atr"] = round((price - l[pl[-1]]) / atr, 3)
        if pl: out["s1_bars_since_pivot_low"] = int(n - 1 - pl[-1])
        hi50, lo50 = h[-50:].max(), l[-50:].min()
        if hi50 > lo50: out["s1_range50_pos"] = round((price - lo50) / (hi50 - lo50), 3)
        ev = {"bos_up": np.nan, "bos_down": np.nan, "choch_up": np.nan, "choch_down": np.nan}
        for i in range(max(2 * S1_STRUCT_K + 8, n - S1_EVENT_BARS), n):
            st_prev, ph_i, pl_i = _s1_struct_state(h, l, S1_STRUCT_K, end=i)       # structure known BEFORE bar i
            if not ph_i or not pl_i: continue
            up_lvl, dn_lvl = h[ph_i[-1]], l[pl_i[-1]]
            age = n - 1 - i
            if c[i] > up_lvl and c[i - 1] <= up_lvl:
                ev["choch_up" if st_prev == "DOWN" else "bos_up"] = age
            if c[i] < dn_lvl and c[i - 1] >= dn_lvl:
                ev["choch_down" if st_prev == "UP" else "bos_down"] = age
        for k_, v_ in ev.items(): out[f"s1_bars_since_{k_}"] = v_
        # ---- market state ----
        btc = result.get("_btc") or {}
        bs = btc.get("close_series")
        if bs is not None and len(bs) > 25:
            b = bs.to_numpy(dtype=float)
            out["s1_btc_ret_1h_pct"] = round((b[-1] / b[-2] - 1) * 100, 3)
            out["s1_btc_ret_4h_pct"] = round((b[-1] / b[-5] - 1) * 100, 3)
            out["s1_btc_ret_24h_pct"] = round((b[-1] / b[-25] - 1) * 100, 3)
            out["s1_btc_vol24_pct"] = round(float(np.std(np.diff(np.log(b[-25:])))) * 100, 3)
        if n > 25 and c[-25] > 0:
            out["s1_coin_ret_24h_pct"] = round((price / c[-25] - 1) * 100, 3)
            out["s1_coin_vol24_pct"] = round(float(np.std(np.diff(np.log(np.maximum(c[-25:], 1e-12))))) * 100, 3)
        if has_atr and price > 0:
            out["s1_coin_atr_pct"] = round(atr / price * 100, 3)
            am = safe_float(d["atr"].iloc[-100:].mean(), np.nan)
            if np.isfinite(am) and am > 0: out["s1_coin_atr_ratio100"] = round(atr / am, 3)
        # ---- time ----
        sig_time = pd.Timestamp(int(result["candle_ts"]) + TF_MS["1H"], unit="ms", tz="UTC")
        hr = int(sig_time.hour)
        out["s1_session_utc"] = "ASIA" if hr < 7 else "LONDON" if hr < 13 else "NEW_YORK" if hr < 21 else "LATE"
        out["s1_is_weekend"] = int(sig_time.dayofweek >= 5)
        # ---- per-setup meta (JSON): the setup's own text plus generic zone / range numbers, so setup-specific questions can be asked later ----
        plan = (result.get("plans") or {}).get(setup_name, {})
        meta = {}
        detail = str(plan.get("detail", ""))
        meta["detail"] = detail[:240]
        meta["nums"] = [float(x) for x in re.findall(r"[-+]?\d+(?:\.\d+)?", detail)][:8]
        zl, zh = safe_float(plan.get("zone_low"), np.nan), safe_float(plan.get("zone_high"), np.nan)
        if np.isfinite(zl) and np.isfinite(zh) and zh >= zl > 0:
            meta["zone_w_pct"] = round((zh - zl) / price * 100, 3)
            if has_atr:
                meta["zone_w_atr"] = round((zh - zl) / atr, 3)
                meta["stop_below_zone_atr"] = round((zl - safe_float(plan.get("stop"), zl)) / atr, 3)
                meta["low_touches_50"] = int((np.abs(l[-50:] - zl) <= 0.3 * atr).sum())
            meta["closes_in_zone_30"] = int(((c[-30:] >= zl) & (c[-30:] <= zh)).sum())
        meta["range50_width_pct"] = round((hi50 - lo50) / price * 100, 3) if price > 0 else None
        ll_, lh_ = safe_float(plan.get("leg_low"), np.nan), safe_float(plan.get("leg_high"), np.nan)
        if np.isfinite(ll_) and np.isfinite(lh_) and lh_ > ll_ > 0:
            meta["leg_height_pct"] = round((lh_ / ll_ - 1) * 100, 3)
            meta["retrace_frac"] = round((lh_ - price) / (lh_ - ll_), 3)
        out["s1_setup_meta"] = json.dumps(meta, ensure_ascii=False, separators=(",", ":"))
    except Exception as exc:
        logger.warning("STAGE1 ERROR | %s | %s | %s", result.get("candle_ts"), setup_name, exc)
    return out


def _history_base():
    """Delivered signals already in signal_analytics.csv, read once per run: (symbol, candle_ts, setup, outcome)."""
    global _HIST_BASE
    if _HIST_BASE is None:
        _HIST_BASE = []
        try:
            fr = _analytics_read()
            if fr is not None and not fr.empty:
                for sym, cts, st, oc in zip(fr["symbol"], pd.to_numeric(fr["candle_ts"], errors="coerce"), fr["setup"], fr["outcome"]):
                    if np.isfinite(cts): _HIST_BASE.append((str(sym), int(cts), str(st), "" if pd.isna(oc) else str(oc)))
        except Exception as exc:
            logger.warning("SIGNAL HISTORY READ ERROR: %s", exc)
    return _HIST_BASE


def _signal_history(symbol, ts, setup, result):
    """How many signals this coin already had in the 24h before this one, and which other setups fired on the same candle."""
    H1 = TF_MS["1H"]
    out = {"sig_24h_count_total": 0, "sig_24h_count_same_setup": 0, "sig_24h_hours_since_last": np.nan, "sig_24h_last_setup": "",
           "sig_24h_last_outcome": "", "sig_24h_setups_list": "", "sig_same_candle_n_setups": 0, "sig_same_candle_setups": ""}
    try:
        events, seen = [], set()
        pool = list(_history_base()) + [(str(q.get("symbol", "")), int(safe_float(q.get("candle_ts"), -1)), str(q.get("setup", "")),
                                        "" if pd.isna(q.get("outcome")) else str(q.get("outcome"))) for q in ANALYTICS_QUEUE]
        for sym, cts, st, oc in pool:
            if sym == str(symbol) and ts - 24 * H1 <= cts < ts and (cts, st) not in seen:
                seen.add((cts, st)); events.append((cts, st, oc))
        events.sort(key=lambda e: e[0])
        out["sig_24h_count_total"] = len(events)
        out["sig_24h_count_same_setup"] = sum(1 for e in events if e[1] == setup)
        out["sig_24h_setups_list"] = ", ".join(f"{e[1]}@{pd.Timestamp(e[0] + H1, unit='ms', tz='UTC').strftime('%H:%M')}" for e in events)
        if events:
            out["sig_24h_hours_since_last"] = round((ts - events[-1][0]) / H1, 1)
            out["sig_24h_last_setup"], out["sig_24h_last_outcome"] = events[-1][1], events[-1][2]
        others = sorted(k for k in (result.get("plans") or {}) if k != setup)
        out["sig_same_candle_n_setups"] = len(others)
        out["sig_same_candle_setups"] = ", ".join(others)
    except Exception as exc:
        logger.warning("SIGNAL HISTORY ERROR | %s | %s", symbol, exc)
    return out


def analytics_record(symbol, result, setup):
    """Queue one research row for a delivered signal (written once at the end of the run)."""
    if not ANALYTICS_ENABLED: return
    try:
        plan = result["plans"][setup]
        ts = int(result["candle_ts"])
        sig_time = pd.Timestamp(ts + TF_MS["1H"], unit="ms", tz="UTC")
        ber = sig_time.tz_convert("Europe/Berlin")
        row = {c: np.nan for c in ANALYTICS_COLUMNS}
        row.update({
            "signal_id": f"{symbol}|{ts}|{setup}", "logged_at": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()),
            "symbol": symbol, "setup": setup, "candle_ts": ts, "signal_time_utc": sig_time.strftime("%Y-%m-%d %H:%M:%S"),
            "signal_hour_utc": int(sig_time.hour), "signal_hour_berlin": int(ber.hour),
            "weekday_utc": sig_time.day_name(), "weekday_berlin": ber.day_name(),
            "price": float(plan["entry"]), "atr": safe_float(result.get("atr")), "stop": float(plan["stop"]),
            "tp1": float(plan["tp1"]), "tp2": float(plan["tp2"]),
            "zone_low": safe_float(plan.get("zone_low"), np.nan), "zone_high": safe_float(plan.get("zone_high"), np.nan),
            "leg_low": safe_float(plan.get("leg_low"), np.nan), "leg_high": safe_float(plan.get("leg_high"), np.nan),
            "strength": safe_float(result.get("strength")), "rvol": safe_float(result.get("rvol")), "rsi": safe_float(result.get("rsi")),
            "btc_regime": str(result.get("btc_regime", "")), "status": "PENDING", "hours_observed": 0,
        })
        context = result.get("research_context") or {}
        for col in RESEARCH_CONTEXT_COLUMNS:
            if col in context:
                row[col] = context[col]
        extra = result.get("extra") or {}
        row["oi_chg_1h_pct"] = safe_float(extra.get("oi_chg_1h"), np.nan) if extra.get("oi_chg_1h", "") != "" else np.nan
        row["oi_chg_4h_pct"] = safe_float(extra.get("oi_chg_4h"), np.nan) if extra.get("oi_chg_4h", "") != "" else np.nan
        row["funding_pct"] = safe_float(extra.get("funding"), np.nan) if extra.get("funding", "") != "" else np.nan
        row["money_flow_status"] = str(result.get("money_flow_status", ""))
        try:                                   # V35 research columns: repeat-signal history + entry-time snapshot (failure never drops the row)
            row.update(_signal_history(symbol, ts, setup, result))
            row.update(_compute_entry_snapshot(result.get("_df_1h"), result, setup))
            row.update(_compute_stage1(result, setup))
        except Exception as exc:
            logger.warning("ANALYTICS CONTEXT ERROR | %s | %s | %s", symbol, setup, exc)
        ANALYTICS_QUEUE.append(row)
    except Exception as exc:
        logger.warning("ANALYTICS RECORD ERROR | %s | %s | %s", symbol, setup, exc)


def _analytics_read():
    if not os.path.exists(ANALYTICS_FILE): return pd.DataFrame(columns=ANALYTICS_COLUMNS, dtype=object)
    try:
        frame = pd.read_csv(ANALYTICS_FILE, dtype={"signal_id": str, "symbol": str, "setup": str, "status": str, "outcome": str})
    except Exception as exc:
        logger.warning("ANALYTICS READ ERROR: %s", exc)
        return None            # None = unreadable: never overwrite an existing file with an empty one
    missing = [col for col in ANALYTICS_COLUMNS if col not in frame.columns]
    if missing: frame = pd.concat([frame, pd.DataFrame(np.nan, index=frame.index, columns=missing)], axis=1)   # one concat, no fragmented frame
    return frame[ANALYTICS_COLUMNS].astype(object)


def _analytics_write(frame, path):
    temp = path + ".tmp"
    frame.to_csv(temp, index=False)
    os.replace(temp, path)


def _path_events(after, ts, stop, tp1, tp2):
    """First event on the hourly path: SL / TP1 / TP2, same-bar SL+TP is AMBIGUOUS (never silently a win or a loss)."""
    H1 = TF_MS["1H"]
    hi, lo, bt = after["high"].to_numpy(dtype=float), after["low"].to_numpy(dtype=float), after["timestamp"].to_numpy(dtype=np.int64)
    outcome, k1, k2, ks = "OPEN", None, None, None
    for i in range(len(hi)):
        k = int((bt[i] - ts) // H1)
        hit_sl, hit1, hit2 = lo[i] <= stop, hi[i] >= tp1, hi[i] >= tp2
        if k1 is None:
            if hit_sl and (hit1 or hit2): outcome = "AMBIGUOUS_SAME_BAR"; ks = k; break
            if hit_sl: outcome = "SL"; ks = k; break
            if hit2: outcome, k1, k2 = "TP2", k, k; break
            if hit1: outcome, k1 = "TP1_REACHED", k
        else:
            if hit_sl and hit2: outcome = "AMBIGUOUS_AFTER_TP1"; break
            if hit2: outcome, k2 = "TP2", k; break
            if hit_sl: outcome, ks = "TP1_THEN_SL", k; break
    return outcome, k1, k2, ks


def _simulate_entry(after, ts, entry, stop, rr, market, complete72, fill_complete):
    """Hypothetical trade with a structural stop and a fixed-RR target inside the given window (V35: 12h or 24h).
    Returns (label, fill_hour, mfe, mae). complete72 = the window is complete (the name is kept for compatibility)."""
    H1 = TF_MS["1H"]
    if not (np.isfinite(entry) and np.isfinite(stop) and entry > stop > 0): return "INVALID", None, None, None
    if after.empty: return "PENDING_FILL", None, None, None
    if market: fi = 0
    else:
        win = after[after["timestamp"] <= ts + ANALYTICS_FILL_H * H1]
        touched = np.flatnonzero((win["low"].to_numpy(dtype=float) <= entry))
        if not len(touched): return ("UNFILLED" if fill_complete else "PENDING_FILL"), None, None, None
        fi = int(touched[0])
    fill_hour = int((int(after["timestamp"].iloc[fi]) - ts) // H1)
    path = after.iloc[fi:]
    target = entry + rr * (entry - stop)
    mfe = mae = None
    if complete72 and len(path):
        mfe = round((float(path["high"].max()) / entry - 1) * 100, 3); mae = round((float(path["low"].min()) / entry - 1) * 100, 3)
    for h_, l_ in zip(path["high"].to_numpy(dtype=float), path["low"].to_numpy(dtype=float)):
        hit_sl, hit_tp = l_ <= stop, h_ >= target
        if hit_sl and hit_tp: return "AMBIGUOUS_SAME_BAR", fill_hour, mfe, mae
        if hit_sl: return "SL", fill_hour, mfe, mae
        if hit_tp: return "TP", fill_hour, mfe, mae
    return ("TIMEOUT" if complete72 else "PENDING"), fill_hour, mfe, mae


def _horizon_outcome(after, ts, entry, stop, tp1, tp2, hrs, ret_pct):
    """Result of the signal inside the first `hrs` hours. The order of SL and TP is respected (a stop that came first is a loss
    even if a target is touched later); SL and TP in the same bar = AMBIGUOUS; neither = time exit at the horizon close."""
    H1 = TF_MS["1H"]
    sub = after[after["timestamp"] <= ts + hrs * H1]
    outcome = _path_events(sub, ts, stop, tp1, tp2)[0]
    if outcome == "OPEN": outcome = f"NO_HIT_{hrs}H"
    elif outcome == "TP1_REACHED": outcome = "TP1_ONLY"
    risk = entry - stop
    if outcome.startswith("NO_HIT"): R = (ret_pct / (risk / entry * 100)) if np.isfinite(ret_pct) else np.nan
    else: R = {"SL": -1.0, "TP1_ONLY": (tp1 - entry) / risk, "TP1_THEN_SL": (tp1 - entry) / risk, "TP2": (tp2 - entry) / risk}.get(outcome, np.nan)
    return outcome, (round(R, 3) if np.isfinite(R) else np.nan)


def _analytics_update_row(frame, idx, row, candles, ref_now):
    H1 = TF_MS["1H"]
    ts = int(safe_float(row["candle_ts"]))
    entry, stop, tp1, tp2 = (safe_float(row[c]) for c in ("price", "stop", "tp1", "tp2"))
    atr_v = safe_float(row["atr"])
    if ts <= 0 or not (entry > stop > 0): return
    complete = lambda n: ref_now >= ts + (n + 1) * H1
    if candles["timestamp"].iloc[0] > ts:                     # fetched history no longer reaches back to the signal
        if ref_now > ts + 95 * H1: frame.at[idx, "status"] = "INCOMPLETE_DATA"
        return
    after = candles[(candles["timestamp"] > ts) & (candles["timestamp"] <= ts + ANALYTICS_TRACK_H * H1)].reset_index(drop=True)
    frame.at[idx, "hours_observed"] = int(max(0, min(ANALYTICS_TRACK_H, (ref_now - ts) // H1 - 1)))
    risk = entry - stop
    frame.at[idx, "risk_pct"] = round(risk / entry * 100, 3)
    frame.at[idx, "r_tp1"] = round((tp1 - entry) / risk, 3); frame.at[idx, "r_tp2"] = round((tp2 - entry) / risk, 3)
    for hrs in ANALYTICS_HORIZONS:                            # return / MFE / MAE per horizon, measured in time
        if not complete(hrs): continue
        sub = after[after["timestamp"] <= ts + hrs * H1]
        frame.at[idx, f"ret_{hrs}h_pct"] = round((float(sub["close"].iloc[-1]) / entry - 1) * 100, 3) if len(sub) else 0.0
        frame.at[idx, f"mfe_{hrs}h_pct"] = round((float(sub["high"].max()) / entry - 1) * 100, 3) if len(sub) else 0.0
        frame.at[idx, f"mae_{hrs}h_pct"] = round((float(sub["low"].min()) / entry - 1) * 100, 3) if len(sub) else 0.0
    if len(after):
        lp = int(after["low"].to_numpy(dtype=float).argmin())
        lt = pd.Timestamp(int(after["timestamp"].iloc[lp]), unit="ms", tz="UTC")
        frame.at[idx, "lowest_low_pct"] = round((float(after["low"].iloc[lp]) / entry - 1) * 100, 3)
        frame.at[idx, "lowest_low_time_utc"] = lt.strftime("%Y-%m-%d %H:%M")
        frame.at[idx, "lowest_low_hour_utc"] = int(lt.hour); frame.at[idx, "lowest_low_hour_berlin"] = int(lt.tz_convert("Europe/Berlin").hour)
    outcome, k1, k2, ks = _path_events(after, ts, stop, tp1, tp2)
    done_track = complete(ANALYTICS_TRACK_H)
    if outcome == "OPEN" and done_track: outcome = f"NO_HIT_{ANALYTICS_TRACK_H}H"      # timeout: neither SL nor TP, NOT a loss
    if outcome == "TP1_REACHED" and done_track: outcome = "TP1_ONLY"
    frame.at[idx, "outcome"] = outcome
    frame.at[idx, "same_bar_ambiguity"] = bool(outcome.startswith("AMBIGUOUS"))
    for key, k in (("tp1", k1), ("tp2", k2)):
        if k is not None:
            t = pd.Timestamp(ts + k * H1, unit="ms", tz="UTC")
            frame.at[idx, f"hours_to_{key}"] = k; frame.at[idx, f"{key}_hour_utc"] = int(t.hour); frame.at[idx, f"{key}_hour_berlin"] = int(t.tz_convert("Europe/Berlin").hour)
    if ks is not None: frame.at[idx, "hours_to_sl"] = ks
    if k1 is not None:
        upto = after[after["timestamp"] <= ts + k1 * H1]
        frame.at[idx, "pullback_before_tp1_pct"] = round((float(upto["low"].min()) / entry - 1) * 100, 3)
    r_end = safe_float(frame.at[idx, f"ret_{ANALYTICS_TRACK_H}h_pct"], np.nan)
    R = {"SL": -1.0, "TP1_ONLY": (tp1 - entry) / risk, "TP1_THEN_SL": (tp1 - entry) / risk, "TP2": (tp2 - entry) / risk,
         f"NO_HIT_{ANALYTICS_TRACK_H}H": (r_end / (risk / entry * 100)) if np.isfinite(r_end) else np.nan}.get(outcome, np.nan)
    frame.at[idx, "realized_R"] = round(R, 3) if np.isfinite(R) else np.nan
    # ---- per report horizon (12h primary, 24h final): outcome + realized R, only once the horizon is complete ----
    for hrs in ANALYTICS_REPORT_H:
        if complete(hrs):
            oc_h, R_h = _horizon_outcome(after, ts, entry, stop, tp1, tp2, hrs, safe_float(frame.at[idx, f"ret_{hrs}h_pct"], np.nan))
            frame.at[idx, f"outcome_{hrs}h"] = oc_h; frame.at[idx, f"realized_R_{hrs}h"] = R_h
    # ---- parallel hypothetical entry models (same structural stop) ----
    nxt = float(after["open"].iloc[0]) if len(after) else np.nan
    zl, zh = safe_float(row["zone_low"], np.nan), safe_float(row["zone_high"], np.nan)
    zmid = (zl + zh) / 2.0 if np.isfinite(zl) and np.isfinite(zh) and zh >= zl > 0 else np.nan
    entries = {"signal_close": (entry, True), "next_open": (nxt, True),
               "pullback_025_atr": (entry - 0.25 * atr_v if atr_v > 0 else np.nan, False),
               "pullback_050_atr": (entry - 0.50 * atr_v if atr_v > 0 else np.nan, False),
               "pullback_100_atr": (entry - 1.00 * atr_v if atr_v > 0 else np.nan, False),
               "zone_mid": (zmid if (np.isfinite(zmid) and zmid < entry) else np.nan, False)}
    ll_, lh_ = safe_float(row["leg_low"], np.nan), safe_float(row["leg_high"], np.nan)
    for m_, f_ in ANALYTICS_OTE.items():                      # only for signals that carry a leg; limit orders, same stop
        e_ = lh_ - f_ * (lh_ - ll_) if (np.isfinite(ll_) and np.isfinite(lh_) and lh_ > ll_ > 0) else np.nan
        entries[m_] = (e_ if (np.isfinite(e_) and stop < e_ < entry) else np.nan, False)
    win = {hrs: after[after["timestamp"] <= ts + hrs * H1] for hrs in ANALYTICS_REPORT_H}
    for m, (e_, market) in entries.items():
        if not np.isfinite(e_): continue
        frame.at[idx, f"{m}_entry"] = round(e_, 10)
        for rr_label, rr in ANALYTICS_RR:
            for hrs in ANALYTICS_REPORT_H:
                label, fh, mfe, mae = _simulate_entry(win[hrs], ts, e_, stop, rr, market, complete(hrs), complete(ANALYTICS_FILL_H))
                frame.at[idx, f"{m}_{rr_label}_outcome{_hz_suffix(hrs)}"] = label
                if hrs == ANALYTICS_TRACK_H:                   # the plain columns describe the whole tracking window
                    if fh is not None: frame.at[idx, f"{m}_fill_hour"] = fh
                    if mfe is not None: frame.at[idx, f"{m}_mfe_72h_pct"] = mfe; frame.at[idx, f"{m}_mae_72h_pct"] = mae
    for sl_label, mult in ANALYTICS_SL_MULTS:                 # SL / TP variants, all from the real entry
        stop_v = entry - mult * risk
        if stop_v <= 0: continue
        for rr_label, rr in ANALYTICS_RR:
            for hrs in ANALYTICS_REPORT_H:
                frame.at[idx, f"var_{sl_label}_{rr_label}{_hz_suffix(hrs)}"] = _simulate_entry(win[hrs], ts, entry, stop_v, rr, True, complete(hrs), True)[0]
    frame.at[idx, "status"] = f"COMPLETE_{ANALYTICS_TRACK_H}H" if done_track else "PENDING"


def _q(series): return pd.to_numeric(series, errors="coerce")


def _quality(n): return "REVIEWABLE" if n >= ANALYTICS_MIN_SAMPLE else "EARLY_SAMPLE"


def _done_at(frame, hrs):
    """Rows whose `hrs`-hour result is complete (a horizon result is only written once the horizon is over)."""
    col = frame[f"outcome_{hrs}h"]
    return frame[col.notna() & (col.astype(str) != "") & (col.astype(str) != "nan")].copy()


def _analytics_reports(frame):
    scopes = lambda f: [("ALL", f)] + [(s, g) for s, g in f.groupby("setup")]
    is_filled = lambda oc: oc.isin(["SL", "TP", "AMBIGUOUS_SAME_BAR"]) | oc.str.startswith("TIMEOUT")
    pattern_rows, entry_rows, var_rows, golden_rows = [], [], [], []
    hour_key = (pd.to_numeric(frame["candle_ts"], errors="coerce") // TF_MS["1H"])
    burst_hours = set(hour_key.value_counts()[lambda v: v >= VARIANT_BURST_MIN].index)
    for hrs in ANALYTICS_REPORT_H:
        done = _done_at(frame, hrs); sfx = _hz_suffix(hrs); oc_col = f"outcome_{hrs}h"; r_col = f"realized_R_{hrs}h"
        # ---- 1) per pattern: results of the REAL signals ----
        for scope, g in scopes(done):
            allg = frame if scope == "ALL" else frame[frame["setup"] == scope]
            n = len(g); oc = g[oc_col].astype(str)
            pct = lambda mask: round(float(mask.sum()) / n * 100, 1) if n else np.nan
            mean = lambda col: round(float(_q(g[col]).mean()), 3) if n and _q(g[col]).notna().any() else np.nan
            pattern_rows.append({"horizon_h": hrs, "kind": "REAL_SIGNAL", "setup": scope, "n_total": len(allg), "n_complete": n,
                         "n_pending": int((allg["status"].astype(str) == "PENDING").sum()),
                         "tp1_or_better_pct": pct(oc.isin(["TP1_ONLY", "TP1_THEN_SL", "TP2"])), "tp2_pct": pct(oc == "TP2"), "sl_pct": pct(oc == "SL"),
                         "tp1_then_sl_pct": pct(oc == "TP1_THEN_SL"), "ambiguous_pct": pct(oc.str.startswith("AMBIGUOUS")), "time_exit_pct": pct(oc.str.startswith("NO_HIT")),
                         "avg_realized_R": mean(r_col), "avg_ret_pct": mean(f"ret_{hrs}h_pct"),
                         "avg_mfe_pct": mean(f"mfe_{hrs}h_pct"), "avg_mae_pct": mean(f"mae_{hrs}h_pct"),
                         "avg_pullback_before_tp1_pct": mean("pullback_before_tp1_pct"), "avg_hours_to_tp1": mean("hours_to_tp1"), "sample_quality": _quality(n)})
        # ---- 2) entry models (hypothetical orders, filled vs unfilled kept apart) ----
        for scope, g in scopes(done):
            for m in ANALYTICS_MODELS:
                for rr_label, rr in ANALYTICS_RR:
                    oc = g[f"{m}_{rr_label}_outcome{sfx}"].astype(str)
                    n_sig = int(len(g)); filled = is_filled(oc)
                    tp, sl = int((oc == "TP").sum()), int((oc == "SL").sum())
                    fh = _q(g.loc[filled, f"{m}_fill_hour"])
                    entry_rows.append({"horizon_h": hrs, "kind": "REAL_ENTRY" if m == "signal_close" else "SIMULATED", "setup": scope, "entry_model": m, "rr": rr_label,
                                 "n_signals": n_sig, "n_filled": int(filled.sum()), "fill_rate_pct": round(float(filled.sum()) / n_sig * 100, 1) if n_sig else np.nan,
                                 "n_unfilled": int((oc == "UNFILLED").sum()), "n_tp": tp, "n_sl": sl, "n_ambiguous": int((oc == "AMBIGUOUS_SAME_BAR").sum()),
                                 "n_timeout": int(oc.str.startswith("TIMEOUT").sum()),
                                 "win_rate_pct": round(tp / (tp + sl) * 100, 1) if tp + sl else np.nan,
                                 "expectancy_R": round((tp * rr - sl) / (tp + sl), 3) if tp + sl else np.nan,
                                 "avg_fill_hour": round(float(fh.mean()), 2) if fh.notna().any() else np.nan, "sample_quality": _quality(tp + sl)})
        # ---- 2b) SL / TP variants on the real entry (complete rows only, so quick SLs are not over-counted) ----
        done_hour = pd.to_numeric(done["candle_ts"], errors="coerce") // TF_MS["1H"]
        for scope, g in scopes(done) + [("ALL_EXCL_BURST_HOURS", done[~done_hour.isin(burst_hours)])]:
            for sl_label, mult in ANALYTICS_SL_MULTS:
                for rr_label, rr in ANALYTICS_RR:
                    col = f"var_{sl_label}_{rr_label}{sfx}"
                    if col not in g.columns: continue
                    oc = g[col].astype(str)
                    tp, sl = int((oc == "TP").sum()), int((oc == "SL").sum())
                    var_rows.append({"horizon_h": hrs, "setup": scope, "sl_mult": mult, "tp_R": rr, "n_signals": int(len(g)), "n_tp": tp, "n_sl": sl,
                                 "n_ambiguous": int((oc == "AMBIGUOUS_SAME_BAR").sum()), "n_timeout": int(oc.str.startswith("TIMEOUT").sum()),
                                 "win_rate_pct": round(tp / (tp + sl) * 100, 1) if tp + sl else np.nan,
                                 "expectancy_R": round((tp * rr - sl) / (tp + sl), 3) if tp + sl else np.nan, "sample_quality": _quality(tp + sl)})
        # ---- 3) golden hours / weekdays (descriptive, never a filter) ----
        dims = (("signal_hour", "signal_hour_{}", True), ("weekday", "weekday_{}", True), ("tp1_hour", "tp1_hour_{}", False), ("lowest_low_hour", "lowest_low_hour_{}", False))
        for scope, g in scopes(done):
            for basis in ("utc", "berlin"):
                for dim, pattern, full in dims:
                    col = pattern.format(basis)
                    sub = g[g[col].notna()]
                    for key, grp in sub.groupby(col):
                        n = len(grp); oc = grp[oc_col].astype(str)
                        r = {"horizon_h": hrs, "setup": scope, "timezone": basis.upper() if basis == "utc" else "Europe/Berlin", "dimension": dim, "key": key if dim == "weekday" else int(key), "n": n,
                             "share_pct": round(n / max(1, len(sub)) * 100, 1), "sample_quality": _quality(n)}
                        if full:
                            r.update({"tp1_or_better_pct": round(float(oc.isin(["TP1_ONLY", "TP1_THEN_SL", "TP2"]).sum()) / n * 100, 1), "sl_pct": round(float((oc == "SL").sum()) / n * 100, 1),
                                      "avg_realized_R": round(float(_q(grp[r_col]).mean()), 3) if _q(grp[r_col]).notna().any() else np.nan,
                                      "avg_mfe_pct": round(float(_q(grp[f"mfe_{hrs}h_pct"]).mean()), 3), "avg_mae_pct": round(float(_q(grp[f"mae_{hrs}h_pct"]).mean()), 3)})
                        golden_rows.append(r)
    if pattern_rows: _analytics_write(pd.DataFrame(pattern_rows), PATTERN_REPORT_FILE)
    if entry_rows: _analytics_write(pd.DataFrame(entry_rows), ENTRY_MODELS_REPORT_FILE)
    if var_rows: _analytics_write(pd.DataFrame(var_rows), VARIANTS_REPORT_FILE)
    if golden_rows:
        rep = pd.DataFrame(golden_rows)
        rep["rank_by_avg_R"] = np.nan
        ok = rep["sample_quality"].eq("REVIEWABLE") & rep["avg_realized_R"].notna()
        rep.loc[ok, "rank_by_avg_R"] = rep[ok].groupby(["horizon_h", "setup", "timezone", "dimension"])["avg_realized_R"].rank(ascending=False, method="min")
        _analytics_write(rep.sort_values(["horizon_h", "setup", "timezone", "dimension", "key"], key=lambda s: s.astype(str)), GOLDEN_HOURS_FILE)
    # ---- research context: descriptive metrics at signal time, grouped by setup (unchanged) ----
    context_rows = []
    context_frame = frame.copy()
    for col in RESEARCH_CONTEXT_COLUMNS:
        if col not in context_frame.columns: context_frame[col] = np.nan
    for setup_name, grp in [("ALL", context_frame)] + [(str(k), v) for k, v in context_frame.groupby("setup")]:
        n = len(grp)
        if not n: continue
        r = {"setup": setup_name, "n_signals": n, "sample_quality": _quality(n)}
        for col in ("support_dist_pct", "support_dist_atr", "bull_ob_dist_pct", "bull_ob_dist_atr", "bull_fvg_dist_pct", "bull_fvg_dist_atr", "bb_pct_b", "bb_bandwidth_pct",
                    "cmf20", "obv_slope10_pct", "oi_chg_1h_pct", "oi_chg_4h_pct", "funding_pct"):
            vals = _q(grp[col])
            r[f"avg_{col}"] = round(float(vals.mean()), 4) if vals.notna().any() else np.nan
            r[f"median_{col}"] = round(float(vals.median()), 4) if vals.notna().any() else np.nan
        for col in ("bull_ob_near", "bull_fvg_near", "bb_squeeze"):
            r[f"{col}_pct"] = round(float(grp[col].astype(str).str.lower().isin(["true", "1"]).mean()) * 100.0, 2)
        context_rows.append(r)
    if context_rows: _analytics_write(pd.DataFrame(context_rows), "context_report.csv")


def analytics_finalize():
    """Merge the queued rows, update every pending row from closed 1H candles and rewrite the reports."""
    if not ANALYTICS_ENABLED: return
    started = time.time()
    try:
        frame = _analytics_read()
        if frame is None: ANALYTICS_QUEUE.clear(); return        # unreadable file: keep it untouched
        known = set(frame["signal_id"].astype(str))
        fresh = [r for r in ANALYTICS_QUEUE if r["signal_id"] not in known]
        for r in fresh:                                          # run context: how many coins had a signal in this scan, market breadth
            r["n_signals_hour"] = ANALYTICS_RUN_CONTEXT.get("n_signals", np.nan)
            r["breadth_pct"] = ANALYTICS_RUN_CONTEXT.get("breadth_pct", np.nan)
        if fresh: frame = pd.concat([frame, pd.DataFrame(fresh, columns=ANALYTICS_COLUMNS).astype(object)], ignore_index=True)
        ANALYTICS_QUEUE.clear()
        if frame.empty: return
        ref_now = SCAN_REF_MS or utc_now_ms()
        cache, updated = {}, 0
        for idx, row in frame.iterrows():
            if str(row["status"]) in ("COMPLETE_24H", "COMPLETE_72H", "INCOMPLETE_DATA"): continue
            if time.time() - started > ANALYTICS_MAX_SECONDS: logger.warning("ANALYTICS TIME BUDGET REACHED"); break
            sym = str(row["symbol"])
            if sym not in cache:
                cache[sym] = fetch_okx_candles(sym, "1H", limit=100, enforce_minimum=False); time.sleep(0.08)
            if cache[sym] is None or cache[sym].empty: continue
            try: _analytics_update_row(frame, idx, row, cache[sym], ref_now); updated += 1
            except Exception as exc: logger.warning("ANALYTICS ROW ERROR | %s | %s", row["signal_id"], exc)
        logged = pd.to_datetime(frame["logged_at"], errors="coerce", utc=True)
        keep = logged.isna() | (logged >= pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=ANALYTICS_RETENTION_DAYS)) | (frame["status"].astype(str) == "PENDING")
        frame = frame[keep]
        _analytics_write(frame[ANALYTICS_COLUMNS], ANALYTICS_FILE)
        try: _analytics_reports(frame)
        except Exception as exc: logger.warning("ANALYTICS REPORT ERROR: %s", exc)
        logger.info("ANALYTICS | rows=%s new=%s updated=%s complete=%s", len(frame), len(fresh), updated, int(frame["status"].astype(str).str.startswith("COMPLETE").sum()))
    except Exception as exc:
        logger.warning("ANALYTICS ERROR: %s", exc)


# =========================================================
# MAIN
# =========================================================

def main():
    started = time.time()
    logger.info("=" * 65)
    logger.info(VERSION)
    logger.info("HUNT_MODE = %s", HUNT_MODE)
    logger.info("TV_PARITY_MODE = %s", TV_PARITY_MODE)
    logger.info("MATCH_INDICATOR_MODE = %s", MATCH_INDICATOR_MODE)
    logger.info("PRICE_GAP_LIMIT = %.2f%%", PRICE_GAP_LIMIT * 100)
    logger.info("MIN STRENGTH TO SEND = %s", MIN_STRENGTH_TO_SEND)
    logger.info("MIN VOLUME 24H = %s USDT", MIN_VOLUME_24H_USDT)
    logger.info("SCAN TOP = %s", SCAN_TOP)
    logger.info("EXCLUDED NON-CRYPTO BASES = %s", len(EXCLUDED_NON_CRYPTO_BASES))
    logger.info("WEEKLY CANDLES = DISABLED (DISPLAY FROM DAILY)")
    logger.info("=" * 65)

    global SCAN_LAG_SEC, SCAN_REF_MS
    try: SCAN_REF_MS = wait_for_candle_close()
    except Exception as exc:
        logger.warning("CANDLE SYNC ERROR: %s", exc)
        SCAN_REF_MS = (utc_now_ms() // TF_MS["1H"]) * TF_MS["1H"]
    SCAN_LAG_SEC = (utc_now_ms() - SCAN_REF_MS) / 1000.0
    logger.info("REFERENCE TIME | candle close = %s | scan lag = %.1f s", format_ref_time(SCAN_REF_MS), SCAN_LAG_SEC)

    try: btc = calculate_btc_regime()
    except Exception as exc:
        logger.warning("BTC DATA UNAVAILABLE | CONTINUING WITHOUT BTC: %s", exc)
        btc = unavailable_btc_context()

    try: update_outcomes()
    except Exception as exc: logger.warning("OUTCOME UPDATE ERROR: %s", exc)

    symbols = get_okx_usdt_swaps()
    tickers = get_okx_tickers()
    if not symbols or not tickers:
        logger.error("NO SYMBOLS OR TICKERS")
        return
    selected = select_top_symbols(symbols, tickers)
    if not selected:
        logger.error("NO SYMBOLS SELECTED")
        return

    logged_keys = load_logged_keys() if DEDUPE_BY_CANDLE else set()
    diag_counts, signal_summary = Counter(), Counter()
    analyzed, rejected, sent, failed_delivery, below_strength, duplicates = 0, 0, 0, 0, 0, 0
    breadth_total, breadth_up, run_rows = 0, 0, []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(analyze_symbol, symbol, tickers[symbol], btc): symbol for symbol in selected if symbol in tickers}
        for future in as_completed(futures):
            symbol = futures[future]
            try:
                item = future.result()
                if item is None: rejected += 1; continue
                result = item["result"]; analyzed += 1
                breadth_total += 1; breadth_up += int(bool(result.get("above_ema20_1h", False)))
                diag_counts.update(result["diag"])
                signals = result["signals"]
                if not signals: continue
                if DEDUPE_BY_CANDLE:
                    new_signals = [signal for signal in signals if make_key(symbol, result["candle_ts"], signal) not in logged_keys]
                    if not new_signals: duplicates += 1; continue
                    result["all_signals"] = list(signals)
                    result["signals"] = new_signals
                    signals = new_signals
                for signal in signals: signal_summary[signal] += 1
                logger.info("SIGNAL | %s | %s | RS=%s | BTC=%s", symbol, ",".join(signals), (f"{result['rs']:.1f}%" if np.isfinite(result["rs"]) else "NA"), result["btc_regime"])
                result["money_flow_status"] = get_money_flow_warning(symbol)
                try: result["extra"].update(fetch_derivative_context(symbol))
                except Exception as exc: logger.warning("DERIVATIVE CONTEXT ERROR | %s | %s", symbol, exc)
                try: result["extra"].update(fetch_spot_context(symbol))
                except Exception as exc: logger.warning("SPOT CONTEXT ERROR | %s | %s", symbol, exc)
                for sname in signals:   # one message and one log row per signal, each with its own levels
                    plan = result["plans"][sname]
                    r = dict(result)
                    r["signals"] = [sname]
                    r["stop_loss"], r["target_1"], r["target_2"] = plan["stop"], plan["tp1"], plan["tp2"]
                    r["new_setups"] = {k: v for k, v in (result.get("new_setups") or {}).items() if k == sname}
                    r["strength"] = calculate_signal_strength(r)
                    delivery_ok = send_telegram(build_signal_message(symbol, r, sname))
                    if delivery_ok:
                        upsert_log(symbol, r, delivery="sent")
                        logged_keys.add(make_key(symbol, result["candle_ts"], sname))
                        analytics_record(symbol, r, sname)
                        sent += 1
                    else:
                        upsert_log(symbol, r, delivery="failed")
                        failed_delivery += 1
                    time.sleep(0.15)
                run_rows.append((symbol, int(result["candle_ts"])))
                time.sleep(0.15)
            except Exception as exc:
                rejected += 1
                logger.warning("FUTURE ERROR | %s | %s", symbol, exc)

    try: backfill_scan_context(run_rows, (breadth_up / breadth_total * 100.0) if breadth_total else None)
    except Exception as exc: logger.warning("SCAN CONTEXT BACKFILL ERROR: %s", exc)

    ANALYTICS_RUN_CONTEXT.update({"n_signals": len(run_rows), "breadth_pct": (round(breadth_up / breadth_total * 100.0, 1) if breadth_total else np.nan)})
    analytics_finalize()   # research only, after all signals were sent
    elapsed = time.time() - started
    logger.info("")
    logger.info("=" * 65)
    logger.info("SCAN COMPLETED")
    logger.info("=" * 65)
    logger.info("SELECTED: %s | ANALYZED: %s | REJECTED: %s", len(selected), analyzed, rejected)
    logger.info("SENT: %s | FAILED DELIVERY: %s", sent, failed_delivery)
    logger.info("BELOW STRENGTH: %s | DUPLICATES: %s", below_strength, duplicates)
    logger.info("BTC: %s (%s/3)", btc["regime"], btc["score"])
    logger.info("SIGNAL SUMMARY:")
    for name, count in signal_summary.items(): logger.info("%-15s : %s", name, count)
    logger.info("REJECTION REASONS: %s", dict(STATS))
    print_diagnostic_report(diag_counts, analyzed)
    write_diagnostics_csv(diag_counts, analyzed)
    # V29: no status / summary message to Telegram. Telegram only ever receives signals.
    logger.info("TOTAL TIME: %.1f seconds", elapsed)

if __name__ == "__main__":
    main()
