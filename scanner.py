import os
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
FB_SQUEEZE_BARS = 10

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
# Research-only files. These never participate in signal generation or filtering.
ANALYTICS_FILE = os.getenv("ANALYTICS_FILE", "signal_analytics.csv")
GOLDEN_HOURS_FILE = os.getenv("GOLDEN_HOURS_FILE", "golden_hours_report.csv")
ANALYTICS_RETENTION_DAYS = int(os.getenv("ANALYTICS_RETENTION_DAYS", "180"))
ANALYTICS_HORIZONS = (1, 4, 12, 24, 48, 72)
DEDUPE_BY_CANDLE = True

LOG_COLUMNS = [
    "logged_at", "symbol", "candle_ts", "signals", "price", "strength", "btc_score", "rs",
    "rvol", "adx", "rsi", "htf", "stop", "tp1", "tp2", "r1h", "r4h", "r24h", "mfe", "mae",
    "status", "delivery", "candle_time", "scan_lag_s", "tag", "inst_category"
]

EXTRA_LOG_COLUMNS = [
    "dist_resist_R", "upper_wick_pct", "ext_ema20_atr", "body_atr",
    "oi_chg_1h", "oi_chg_4h", "funding", "hour_utc",
    "dist_vwap_pct", "above_vwap", "dist_vwap24_atr", "ema9_above_vwap"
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
INST_CATEGORY_LABELS_FA = {"3": "📈 سهام/ETF", "4": "🛢 کامودیتی", "5": "💱 فارکس", "6": "🏦 اوراق"}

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

def add_order_block(df):
    df = df.copy()
    n = len(df)
    o, l, c = df["open"].to_numpy(), df["low"].to_numpy(), df["close"].to_numpy()
    atr, vol, vol_ma, bos = df["atr"].to_numpy(), df["volume"].to_numpy(), df["vol_ma20"].to_numpy(), df["bos"].to_numpy()
    retest = np.zeros(n, dtype=bool)
    zone_hi_arr, zone_lo_arr = np.full(n, np.nan, dtype=float), np.full(n, np.nan, dtype=float)
    zone_lo, zone_hi, zone_i = np.nan, np.nan, -1
    for i in range(n):
        created = False
        if np.isfinite(zone_lo):
            age = i - zone_i
            if c[i] < zone_lo or age > 50: zone_lo, zone_hi, zone_i = np.nan, np.nan, -1
        if bos[i] and atr[i] > 0 and vol_ma[i] > 0:
            strong = c[i] > o[i] and (c[i] - o[i]) >= 0.5 * atr[i]
            volume_ok = vol[i] >= 1.2 * vol_ma[i]
            if strong and volume_ok:
                for k in range(1, 11):
                    if i - k >= 0 and c[i - k] < o[i - k]:
                        zone_lo, zone_hi, zone_i, created = l[i - k], o[i - k], i, True
                        break
        if np.isfinite(zone_lo) and np.isfinite(zone_hi):
            zone_hi_arr[i], zone_lo_arr[i] = zone_hi, zone_lo
        if created: continue
        if np.isfinite(zone_lo) and 0 < i - zone_i <= 50 and l[i] <= zone_hi and c[i] >= zone_lo: retest[i] = True
    df["ob_retest_raw"] = retest
    df["ob_top"], df["ob_bottom"] = zone_hi_arr, zone_lo_arr
    df["ob_retest"] = df["ob_retest_raw"].astype(float).rolling(3, min_periods=1).max().fillna(0).astype(bool)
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
}

# every signal of the scanner (2 original + 11 new) with its own emoji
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
RS_MIN_RVOL = float(os.getenv("RS_MIN_RVOL", "1.5"))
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
        if (l[b + 1:last] <= rh + BR_TOUCH_ATR * atr_b).any(): continue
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
        if not (c[b] >= ph and o[b] <= pl + 0.25 * (ph - pl)): continue
        mid = (o[b] + c[b]) / 2.0
        if k > 1 and (l[b + 1:last] <= mid).any(): continue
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
        if (c[st - 1] - c[base]) < NP_IMPULSE_ATR * atr_e: continue
        if (h[e + 1:last].max() - nh) < NP_LEAVE_ATR * atr_e: continue
        if (l[e + 2:last] <= nh + 0.2 * atr_e).any(): continue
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
# =========================================================

PIV = 3

# --- VALID_LOW ---
VL_LOOKBACK = int(os.getenv("VL_LOOKBACK", "100"))
VL_DOWN_BARS = int(os.getenv("VL_DOWN_BARS", "60"))
VL_RISE_ATR = float(os.getenv("VL_RISE_ATR", "4.0"))
VL_MIN_DROP_ATR = float(os.getenv("VL_MIN_DROP_ATR", "3.0"))
VL_MIN_BROKEN = int(os.getenv("VL_MIN_BROKEN", "2"))
VL_MAX_DEPTH_ATR = float(os.getenv("VL_MAX_DEPTH_ATR", "1.5"))
VL_STOP_ATR = 0.2
VL_CONF_BODY_ATR = float(os.getenv("VL_CONF_BODY_ATR", "0.3"))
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
AC_LEG_TOL = float(os.getenv("AC_LEG_TOL", "0.15"))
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
    start = max(piv, upto - lookback)
    ph, pl = [], []
    for i in range(start, upto - piv + 1):
        wh, wl = h[i - piv:i + piv + 1], l[i - piv:i + piv + 1]
        if h[i] >= wh.max() and (h[i - piv:i] < h[i]).all(): ph.append(i)
        if l[i] <= wl.min() and (l[i - piv:i] > l[i]).all(): pl.append(i)
    return ph, pl


def detect_valid_low(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    r = last - 1
    atr = a[last]
    if last < 80 or not _ok(atr): return None
    if not (c[r] < o[r] and c[last] > c[r]): return None
    if not ((c[last] - o[last]) >= VL_CONF_BODY_ATR * atr and _cpos(h, l, c, last) >= VL_CONF_CPOS): return None
    ph, pl = _pivots(h, l, r - 1, VL_LOOKBACK)
    if len(pl) < 2: return None
    ws = max(0, r - VL_DOWN_BARS)
    p = ws + int(np.argmax(h[ws:r]))
    if p < 5 or r - p < 8: return None
    atr_p = a[p] if _ok(a[p]) else atr
    base = l[max(0, p - 40):p]
    if base.size == 0 or (h[p] - base.min()) < VL_RISE_ATR * atr_p: return None
    price = c[last]
    for i in reversed(pl):
        L = l[i]
        if i > r - 2: continue
        if c[i + 1:r].size and c[i + 1:r].min() < L: continue
        if not (c[r] < L < c[last]): continue
        if c[r - 1] < L: continue
        if (L - c[r]) > VL_MAX_DEPTH_ATR * atr: continue
        if (h[p] - L) < VL_MIN_DROP_ATR * atr: continue
        broken = [j for j in pl if j > p and j != i and (l[j + 1:r + 1] < l[j]).any()]
        if len(broken) < VL_MIN_BROKEN: continue
        tp1 = None
        for j in reversed(ph):
            if j >= p and h[j] > price + 0.5 * atr:
                tp1 = h[j]
                break
        if tp1 is None and h[p] > price + 0.5 * atr: tp1 = h[p]
        tp2 = None
        if tp1 is not None:
            lv = sorted(l[j] for j in broken if l[j] > tp1 + 0.25 * atr)
            if lv: tp2 = lv[0]
            elif h[p] > tp1 + 0.25 * atr: tp2 = h[p]
        stop = min(l[r], l[last]) - VL_STOP_ATR * atr
        return {"level": L, "zone_low": min(l[r], l[last]), "zone_high": L, "stop": stop,
                "tp1": tp1, "tp2": tp2,
                "detail": f"closed below low {format_price(L)} then reclaimed | {len(broken)} lows broken before"}
    return None


def detect_double_sweep(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    s = last - 1
    atr = a[last]
    if last < 80 or not _ok(atr): return None
    if not ((c[last] - o[last]) >= DS_CONF_BODY_ATR * atr and _cpos(h, l, c, last) >= DS_CONF_CPOS): return None
    ph, pl = _pivots(h, l, s - 1, DS_LOOKBACK)
    for ci in reversed(ph):
        if s - ci > DS_MAX_C_AGE: break
        if s - ci < 3: continue
        atr_c = a[ci]
        if not _ok(atr_c): continue
        ws = max(0, ci - DS_LEG_SPAN)
        for ai in reversed([x for x in ph if ws <= x < ci - 3]):
            if h[ai] >= h[ci] - DS_BREAK_ATR * atr_c: continue
            seg = l[ai + 1:ci]
            if seg.size < 3: continue
            bi = ai + 1 + int(np.argmin(seg))
            L = l[bi]
            if h[ai] < h[ws:bi + 1].max(): continue
            base = l[max(0, ai - 40):ai]
            if base.size == 0 or (h[ai] - base.min()) < DS_LEG1_ATR * atr_c: continue
            if (h[ai] - L) < DS_MIN_PULL_ATR * atr_c: continue
            if (h[ci] - L) < DS_MIN_DROP_ATR * atr: continue
            if l[ci + 1:s].min() < L - DS_MIN_PIERCE_ATR * atr: continue
            if c[ci + 1:s].min() < L: continue
            pierce = L - l[s]
            if not (DS_MIN_PIERCE_ATR * atr <= pierce <= DS_MAX_PIERCE_ATR * atr): continue
            if c[last] <= L: continue
            price = c[last]
            tp1 = h[ai] if h[ai] > price + 0.25 * atr else None
            tp2 = h[ci] if h[ci] > price + 0.25 * atr else None
            stop = min(l[s], l[last]) - DS_STOP_ATR * atr
            return {"level": L, "zone_low": min(l[s], l[last]), "zone_high": L, "stop": stop,
                    "tp1": tp1, "tp2": tp2,
                    "detail": f"leg-1 high {format_price(h[ai])} broken, back to correction low {format_price(L)}, swept & confirmed"}
    return None


def detect_abcd_collar(o, h, l, c, a, e50, rvol):
    last = len(c) - 1
    atr = a[last]
    if last < 80 or not _ok(atr): return None
    ph, pl = _pivots(h, l, last - 1, AC_LOOKBACK)
    for di in reversed(pl):
        if last - di > AC_MAX_D_AGE: break
        prev_h = [x for x in ph if x < di]
        if not prev_h: continue
        ci = prev_h[-1]
        if di - ci < 3: continue
        atr_c = a[ci]
        if not _ok(atr_c): continue
        ws = max(0, ci - AC_LEG_SPAN)
        found = None
        for ai in reversed([x for x in ph if ws <= x < ci - 2]):
            if h[ai] <= h[ci]: continue
            seg = l[ai:ci]
            if seg.size < 3: continue
            bi = ai + int(np.argmin(seg))
            if h[ai:bi + 1].max() > h[ai]: continue
            AB, CD = h[ai] - l[bi], h[ci] - l[di]
            if AB < AC_MIN_LEG_ATR * atr_c: continue
            if abs(CD - AB) > AC_LEG_TOL * AB: continue
            found = (ai, bi, AB, CD)
            break
        if found is None: continue
        ai, bi, AB, CD = found
        n0, n1 = max(0, ci - 1), ci + 2
        node_low, node_high = l[n0:n1].min(), h[n0:n1].max()
        if (node_high - node_low) > AC_NODE_ATR * atr_c: continue
        line = l[di]
        k = None
        for t in range(di + 2, last):
            if l[t] < line - AC_MIN_DIP_ATR * atr:
                k = t
                break
        if k is None: continue
        s1 = h[di + 1:k].max()
        if s1 - line < AC_MIN_SHOULDER_ATR * atr: continue
        j = None
        for t in range(k, min(last, k + AC_MAX_DIP_BARS + 1)):
            if c[t] > line:
                j = t
                break
        if j is None or j > last - 1: continue
        dip_low = l[k:j + 1].min()
        if (line - dip_low) > AC_MAX_DIP_ATR * atr: continue
        rs = h[j:last].max()
        if rs - line < AC_MIN_SHOULDER_ATR * atr: continue
        sh1, sh2 = s1 - line, rs - line
        if min(sh1, sh2) / max(sh1, sh2) < AC_SHOULDER_RATIO: continue
        if j + 1 < last and (l[j + 1:last] <= line + AC_TOUCH_ATR * atr).any(): continue
        if not (l[last] <= line + AC_TOUCH_ATR * atr and c[last] > line): continue
        price = c[last]
        tp1 = node_low if node_low > price + 0.25 * atr else None
        tp2 = node_high if (tp1 is not None and node_high > tp1) else None
        stop = dip_low - AC_STOP_ATR * atr
        return {"level": line, "zone_low": line, "zone_high": line + AC_TOUCH_ATR * atr, "stop": stop,
                "tp1": tp1, "tp2": tp2,
                "detail": f"AB={format_price(AB)} CD={format_price(CD)} | entry line D {format_price(line)} | target: node"}
    return None


def _fc_try(o, h, l, c, a, ph, pl, hi, ai, atr):
    last = len(c) - 1
    atr_h = a[hi]
    bi = ai + int(np.argmin(l[ai:hi]))
    gaps = []
    for j in range(bi + 1, hi):
        gl, gh = h[j - 1], l[j + 1]
        if gh - gl < FC_MIN_GAP_ATR * atr_h: continue
        if gh >= h[ai] - FC_FVG_TOL_ATR * atr_h and gl <= h[ai] + FC_FVG_TOL_ATR * atr_h:
            gaps.append((abs((gl + gh) / 2.0 - h[ai]), gl, gh, j))
    if not gaps: return None
    gaps.sort()
    hs = [x for x in ph if x >= hi]
    ls = [x for x in pl if x > hi]
    if len(hs) < 2 or len(ls) < 2: return None
    i1, i2 = hs[-2], hs[-1]
    if not (h[i2] < h[i1]): return None
    fb_low = None
    for t in range(last - FC_BREAK_BARS + 1, last + 1):
        lt = [x for x in ls if x < t]
        if len(lt) < 2: continue
        j1, j2 = lt[-2], lt[-1]
        if not (l[j2] < l[j1]): continue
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
        if c[gj + 2:last + 1].min() < gl - FC_TOUCH_ATR * atr: continue
        if l[last - 5:last + 1].min() > gh + FC_TOUCH_ATR * atr: continue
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
    for hi in reversed(ph):
        age = last - hi
        if age < FC_H2_MIN_AGE: continue
        if age > FC_H2_MAX_AGE: break
        atr_h = a[hi]
        if not _ok(atr_h): continue
        ws = max(0, hi - FC_LEG_SPAN)
        for ai in reversed([x for x in ph if ws <= x < hi - 3]):
            if h[ai] >= h[hi] - FC_BREAK_ATR * atr_h: continue
            seg = l[ai:hi]
            bi = ai + int(np.argmin(seg))
            if h[ai] < h[ws:bi + 1].max(): continue
            base = l[max(0, ai - 40):ai]
            if base.size == 0 or (h[ai] - base.min()) < FC_LEG1_ATR * atr_h: continue
            res = _fc_try(o, h, l, c, a, ph, pl, hi, ai, atr)
            if res: return res
    return None


# --- SWEEP_CHOCH ---
SC_LOOKBACK = int(os.getenv("SC_LOOKBACK", "20"))
SC_SWEEP_BARS = int(os.getenv("SC_SWEEP_BARS", "5"))
SC_CHOCH_BARS = int(os.getenv("SC_CHOCH_BARS", "10"))
SC_MIN_RVOL = float(os.getenv("SC_MIN_RVOL", "1.5"))
SC_MIN_BODY_ATR = float(os.getenv("SC_MIN_BODY_ATR", "0.5"))
SC_MIN_CPOS = float(os.getenv("SC_MIN_CPOS", "0.60"))
SC_RSI_MIN, SC_RSI_MAX = 40.0, 75.0
SC_STOP_ATR = 0.2
SC_MAX_RISK_ATR = float(os.getenv("SC_MAX_RISK_ATR", "5.0"))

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
        if i < last and l[i + 1:].min() < l[i]: continue
        sweep = (i, ref_low, l[i])
        break
    if sweep is None: return None
    si, ref_low, sweep_low = sweep
    ref_high = h[last - SC_CHOCH_BARS - 1:last - 1].max()
    if not (c[last - 1] <= ref_high < c[last]): return None
    if not ((c[last] - o[last]) >= SC_MIN_BODY_ATR * atr and _cpos(h, l, c, last) >= SC_MIN_CPOS): return None
    if rvol < SC_MIN_RVOL: return None
    if not (SC_RSI_MIN <= _rsi_last(c) <= SC_RSI_MAX): return None
    e200 = pd.Series(c).ewm(span=200, adjust=False).mean().iloc[-1]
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
            "detail": f"24-bar base {range_pct:.1f}% wide, base high {format_price(bh)} | candle +{move:.1f}% | body {body / patr:.1f} ATR"}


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
    df_1h = add_order_block(add_structure(add_indicators(df_1h)))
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
    ob_retest = safe_bool(last["ob_retest"])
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

    fb_signal = False
    if True:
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
        sq_low = float(arr_l[sq_start:len(arr_l)].min())
        _accept("HUNTER", stop=sq_low - 0.2 * atr_value, hints=[sq_high + (sq_high - sq_low)],
                detail=f"squeeze {sq_end - sq_start + 1} bars | body {body_atr_mult:.1f} ATR | breakout above {format_price(range_high_10)}",
                zone_low=sq_low, zone_high=sq_high)
    if fb_signal:
        fb_lo = safe_float(last["sweep_low"], np.nan)
        rng_hi = float(arr_h[-26:-1].max())
        _accept("FAKE_BREAKOUT", stop=fb_lo - 0.2 * atr_value, hints=[(rng_hi + fb_lo) / 2.0, rng_hi],
                detail=f"sweep {last_idx - last_sweep_idx} bars ago | closed back above the swept low",
                zone_low=fb_lo, zone_high=price)

    new_setups = detect_new_setups(df_1h)
    for name, det in list(new_setups.items()):
        diag[f"NEW_SETUP.{name}"] += 1
        _accept(name, stop=det["stop"], hints=det.get("tp_hint"), own1=det.get("tp1"), own2=det.get("tp2"),
                detail=det.get("detail", ""), zone_low=det.get("zone_low"), zone_high=det.get("zone_high"))
        if name not in plans: new_setups.pop(name, None)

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
        "new_setups": new_setups, "plans": plans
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
    t = str(text)
    if t.startswith("✅"): return "🟢 Inflow"
    if t.startswith("⚠️"): return "🟡 Overheated"
    if t.startswith("❌"): return "🔴 Outflow"
    return "⚪ None"


# =========================================================
# TELEGRAM MESSAGE
# =========================================================

def build_new_setup_lines(symbol, result, names):
    price = safe_float(result["price"])
    stop = safe_float(result["stop_loss"])
    t1, t2 = safe_float(result["target_1"]), safe_float(result["target_2"])
    stop_pct = ((price - stop) / price * 100.0) if price > 0 else 0.0
    t1_pct = ((t1 - price) / price * 100.0) if price > 0 else 0.0
    t2_pct = ((t2 - price) / price * 100.0) if price > 0 else 0.0
    out = []
    for name in names:
        info = NEW_SETUP_INFO.get(name)
        det = (result.get("new_setups") or {}).get(name)
        if not info or not det: continue
        out += [
            f"{info['emoji']} <b>{info['title']}</b>",
            f"📍 Zone: <code>{format_price(det['zone_low'])}</code> – <code>{format_price(det['zone_high'])}</code>",
            f"📝 {det['detail']}",
            ""
        ]
    risk_ = price - stop
    _rr = lambda x: f"{x:.2f}".rstrip("0").rstrip(".")
    r1 = (t1 - price) / risk_ if risk_ > 0 else 0.0
    r2 = (t2 - price) / risk_ if risk_ > 0 else 0.0
    out += [
        f"🛑 SL: <code>{format_price(stop)}</code> (−{stop_pct:.1f}%)",
        f"🎯 TP1: <code>{format_price(t1)}</code> (+{t1_pct:.1f}%) | {_rr(r1)}R",
        f"🎯 TP2: <code>{format_price(t2)}</code> (+{t2_pct:.1f}%) | {_rr(r2)}R",
    ]
    return out


def symbol_link(symbol):
    base = symbol.replace("-USDT-SWAP", "")
    return f'<a href="https://www.okx.com/trade-swap/{html_escape(symbol.lower())}">{html_escape(base)}</a>'


def build_signal_message(symbol, result, name):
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
    if plan.get("detail"): lines.append(f"📝 {plan['detail']}")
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


def build_new_setup_message(symbol, result, names):
    strength = int(result["strength"])
    clean_symbol = symbol.replace("-USDT-SWAP", "")
    rvol = safe_float(result.get("rvol"))
    rvol_text = f"{rvol:.1f}x" if rvol < 10 else f"{rvol:.0f}x"
    tf_4h = "🟢" if result["bull_4h"] else "🔴"
    tf_1d = "🟢" if result["bull_1d"] else "🔴"
    tf_1w = "🟢" if result["bull_1w"] else "🔴"
    btc_regime = str(result.get("btc_regime", "UNAVAILABLE"))
    btc_map = {"BULLISH": "🟢 Bullish (3/3)", "MIXED-BULLISH": "🟡 Mild bull (2/3)",
               "WEAK": "🟠 Weak (1/3)", "BEARISH": "🔴 Bearish (0/3)"}
    btc_status = btc_map.get(btc_regime, "⚪ N/A")
    money_flow = mf_circle(result.get("money_flow_status", ""))
    first = NEW_SETUP_INFO[names[0]]
    lines = [
        f"{first['emoji']} <b>{' + '.join(NEW_SETUP_INFO[n]['title'] for n in names)}</b>",
        f"<code>{clean_symbol}</code> | 1H | LONG",
        f"💰 Price: <code>{format_price(result['price'])}</code>",
        ""
    ]
    lines += build_new_setup_lines(symbol, result, names)
    lines += [
        "",
        f"📊 Vol <b>{rvol_text}</b> | RSI <b>{result['rsi']:.1f}</b> | Score <b>{strength}/100</b>",
        f"📅 4H {tf_4h} | 1D {tf_1d} | 1W {tf_1w}",
        f"₿ BTC: {btc_status}",
        f"💵 Money flow: {money_flow}",
    ]
    return "\n".join(lines)


def build_telegram_message(symbol, result):
    signals = result["signals"]
    new_names = [s for s in signals if s in NEW_SETUP_INFO]
    if new_names and len(new_names) == len(signals):
        return build_new_setup_message(symbol, result, new_names)
    strength = int(result["strength"])
    clean_symbol = symbol.replace("-USDT-SWAP", "")

    rvol = safe_float(result.get("rvol"))
    rvol_text = f"{rvol:.1f}x" if rvol < 10 else f"{rvol:.0f}x"

    change = safe_float(result.get("change_24h"))
    change_emoji = "🟢" if change >= 0 else "🔴"
    change_sign = "+" if change >= 0 else ""

    tf_4h = "🟢" if result['bull_4h'] else "🔴"
    tf_1d = "🟢" if result['bull_1d'] else "🔴"
    tf_1w = "🟢" if result['bull_1w'] else "🔴"

    dist_support = safe_float(result.get("dist_to_support_pct"), np.nan)
    dist_text = f"{dist_support:.1f}%" if np.isfinite(dist_support) else "N/A"

    entry_price = result['price'] * 0.95
    exit_price = result['price'] * 1.05

    btc_regime = str(result.get("btc_regime", "UNAVAILABLE"))
    if btc_regime == "BULLISH": btc_status = "🟢 Bullish (3/3)"
    elif btc_regime == "MIXED-BULLISH": btc_status = "🟡 Mild bull (2/3)"
    elif btc_regime == "WEAK": btc_status = "🟠 Weak (1/3)"
    elif btc_regime == "BEARISH": btc_status = "🔴 Bearish (0/3)"
    else: btc_status = "⚪ N/A"

    money_flow = mf_circle(result.get("money_flow_status", ""))

    if "HUNTER" in signals:
        header = "🏹 <b>HUNTER</b>"
    else:
        header = "🪤 <b>FAKE BREAKOUT</b>"

    lines = [
        header,
        f"<code>{clean_symbol}</code>",
        f"💰 Price: <code>{format_price(result['price'])}</code>",
        f"📊 Vol <b>{rvol_text}</b> | RSI <b>{result['rsi']:.1f}</b> | Score <b>{strength}/100</b>",
        f"📅 4H {tf_4h} | 1D {tf_1d} | 1W {tf_1w}",
        f"🛡 Dist to support: <b>{dist_text}</b>",
        "",
        f"₿ BTC: {btc_status}",
        f"💵 Money flow: {money_flow}",
        "",
        f"🟢 Entry: <code>{format_price(entry_price)}</code> (-5%)",
        f"🔴 Exit: <code>{format_price(exit_price)}</code> (+5%)"
    ]

    if new_names:
        lines += [""] + build_new_setup_lines(symbol, result, new_names)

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

def send_scan_status(selected, analyzed, rejected, sent, failed_delivery, below_strength, duplicates, signal_summary, btc, elapsed):
    summary_text = ", ".join(f"{k}: <b>{v}</b>" for k, v in sorted(signal_summary.items())) if signal_summary else "No new signals"
    with STATS_LOCK: reject_items = sorted(STATS.items(), key=lambda kv: kv[1], reverse=True)
    reject_text = ", ".join(f"{k}: <b>{v}</b>" for k, v in reject_items) if reject_items else "none"
    lines = [
        f"🤖 <b>{VERSION}</b> (<code>{elapsed:.1f}s</code>)",
        f"🔍 Selected/Analyzed/Rejected: <b>{selected}/{analyzed}/{rejected}</b>",
        f"📨 Sent: <b>{sent}</b>",
        f"🕒 Candle: <b>{format_ref_time(SCAN_REF_MS)}</b>" if SCAN_REF_MS else "🕒 Candle: N/A",
        f"⏱ Scan lag: <b>{SCAN_LAG_SEC / 60:.1f} min</b>" if SCAN_LAG_SEC is not None else "⏱ Scan lag: N/A",
        f"♻️ Dup: <b>{duplicates}</b> | ⏭ Below: <b>{below_strength}</b> | ❌ Failed: <b>{failed_delivery}</b>",
        f"🚫 Rejected by: {reject_text}",
        f"₿ BTC: <b>{btc.get('regime', 'N/A')} ({btc.get('score', 0)}/3)</b>",
        f"📌 {summary_text}"
    ]
    ok = send_telegram("\n".join(lines))
    logger.info("TELEGRAM SCAN STATUS: %s", "SENT" if ok else "FAILED")
    return ok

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
        df = df.astype(object)
        preserve = ["r1h", "r4h", "r24h", "mfe", "mae", "status"] + OUT_COLUMNS
        for col in LOG_COLUMNS:
            if col not in preserve: df.at[idx, col] = row[col]
    else:
        df = pd.concat([df, pd.DataFrame([row], columns=LOG_COLUMNS)], ignore_index=True)
    save_log(df)

def count_signal_repeats_24h(symbol, signals):
    df = load_log()
    counts = {signal: 0 for signal in signals}
    if df.empty: return counts
    try:
        now = pd.Timestamp.now(tz="UTC")
        cutoff = now - pd.Timedelta(hours=24)
        logged_times = pd.to_datetime(df["logged_at"], errors="coerce", utc=True)
        recent = df[(df["symbol"].astype(str) == symbol) & (logged_times >= cutoff) & (logged_times <= now) & (df["delivery"].astype(str).str.lower() == "sent")].copy()
        for saved_signals in recent["signals"].dropna():
            saved_set = set(str(saved_signals).split("+"))
            for signal in signals:
                if signal in saved_set: counts[signal] += 1
        return counts
    except Exception as exc:
        logger.warning("24H REPEAT COUNT ERROR | %s | %s", symbol, exc)
        return counts

def get_signal_previous_prices(symbol, signals):
    df = load_log()
    result = {signal: {"previous_price": None, "change_pct": None} for signal in signals}
    if df.empty: return result
    try:
        prices = pd.to_numeric(df["price"], errors="coerce")
        logged_times = pd.to_datetime(df["logged_at"], errors="coerce", utc=True)
        recent = df[(df["symbol"].astype(str) == symbol) & (df["delivery"].astype(str).str.lower() == "sent")].copy()
        recent["_price"] = prices.loc[recent.index]
        recent["_logged_time"] = logged_times.loc[recent.index]
        recent = recent[(recent["_price"] > 0) & recent["_logged_time"].notna()].sort_values("_logged_time")
        for signal in signals:
            previous_rows = recent[recent["signals"].apply(lambda value: signal in set(str(value).split("+")))]
            if previous_rows.empty: continue
            previous_price = safe_float(previous_rows["_price"].iloc[-1])
            result[signal]["previous_price"] = previous_price
        return result
    except Exception as exc:
        logger.warning("PREVIOUS SIGNAL PRICE ERROR | %s | %s", symbol, exc)
        return result

def calculate_repeat_price_changes(symbol, result):
    signals = result["signals"]
    previous_info = get_signal_previous_prices(symbol, signals)
    current_price = safe_float(result["price"])
    for signal in signals:
        previous_price = previous_info[signal]["previous_price"]
        if previous_price is not None and previous_price > 0 and current_price > 0:
            previous_info[signal]["change_pct"] = ((current_price - previous_price) / previous_price) * 100.0
    return previous_info

HISTORY_24H_MAX_LINES = 8

def get_symbol_history_24h(symbol, currenth_price):
    df = load_log()
    if df.empty: return []
    try:
        rows = df[(df["symbol"].astype(str) == symbol) & (df["delivery"].astype(str).str.lower() == "sent")].copy()
        if rows.empty: return []
        rows["h_logged"] = pd.to_datetime(rows["logged_at"], errors="coerce", utc=True)
        rows["h_price"] = pd.to_numeric(rows["price"], errors="coerce")
        rows["h_cts"] = pd.to_numeric(rows["candle_ts"], errors="coerce")
        cutoff = pd.Timestamp.now(tz="UTC") - pd.Timedelta(hours=24)
        rows = rows[rows["h_logged"].notna() & (rows["h_logged"] >= cutoff) & (rows["h_price"] > 0)].sort_values("h_logged", ascending=False)
        history = []
        for row in rows.itertuples():
            if pd.notna(row.h_cts): when = pd.Timestamp(int(row.h_cts) + TF_MS["1H"], unit="ms", tz="UTC")
            else: when = row.h_logged
            tehran = when + pd.Timedelta(hours=3, minutes=30)
            change_pct = None
            if currenth_price and currenth_price > 0: change_pct = ((currenth_price - row.h_price) / row.h_price) * 100.0
            history.append({"time_tehran": f"{tehran:%H:%M}", "signals": str(row.signals).replace("+", " + "), "price": float(row.h_price), "change_pct": change_pct})
        return history
    except Exception as exc:
        logger.warning("HISTORY 24H ERROR | %s | %s", symbol, exc)
        return []

# =========================================================
# OUTCOME TRACKING
# =========================================================

def classify_outcome(after, stop, tp1, tp2, horizon):
    hi = after["high"].to_numpy(dtype=float)[:horizon]
    lo = after["low"].to_numpy(dtype=float)[:horizon]
    reached_at = None
    for k in range(len(hi)):
        if reached_at is None:
            if lo[k] <= stop: return "SL", k + 1
            if hi[k] >= tp2: return "TP2", k + 1
            if hi[k] >= tp1: reached_at = k + 1
        else:
            hit_stop = lo[k] <= stop
            hit_tp2 = hi[k] >= tp2
            if hit_stop and hit_tp2: return "AMBIGUOUS_TP2_SL", reached_at
            if hit_tp2: return "TP2", reached_at
            if hit_stop: return "TP1>SL", reached_at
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
        after = candles[candles["timestamp"] > ts].reset_index(drop=True)
        if after.empty:
            if now > ts + 100 * TF_MS["1H"]: df.at[idx, "status"] = "expired"; changed = True
            continue
        expected_ts = int(ts) + TF_MS["1H"]
        first_ts = int(after["timestamp"].iloc[0])
        # V30 FIX: tolerate missing candles (1-6h gap) instead of skipping forever
        if first_ts < expected_ts or first_ts > expected_ts + 6 * TF_MS["1H"]:
            if now > ts + 100 * TF_MS["1H"]: df.at[idx, "status"] = "expired"; changed = True
            continue
        entry = safe_float(row["price"])
        if entry <= 0: continue
        def ret(n):
            if len(after) >= n: return round((after["close"].iloc[n - 1] / entry - 1) * 100, 2)
            return np.nan
        if len(after) >= 1: df.at[idx, "r1h"] = ret(1); changed = True
        if len(after) >= 4: df.at[idx, "r4h"] = ret(4); changed = True
        if len(after) >= 24: df.at[idx, "r24h"] = ret(24)
        window = after.iloc[:24]
        df.at[idx, "mfe"] = round((window["high"].max() / entry - 1) * 100, 2)
        df.at[idx, "mae"] = round((window["low"].min() / entry - 1) * 100, 2)
        stop_, tp1_, tp2_ = safe_float(row["stop"]), safe_float(row["tp1"]), safe_float(row["tp2"])
        if stop_ > 0 and tp1_ > 0 and tp2_ > 0:
            for hrs, col in ((1, "out_1h"), (4, "out_4h"), (24, "out_24h")):
                if len(after) >= hrs:
                    label, at = classify_outcome(after, stop_, tp1_, tp2_, hrs)
                    df.at[idx, col] = label
                    if hrs == 24: df.at[idx, "bars_to_hit"] = ("" if at is None else int(at))
        df.at[idx, "status"] = "done" if len(after) >= 24 else "pending"
        changed = True
    if changed:
        save_log(df)
        logger.info("OUTCOMES UPDATED")


# =========================================================
# RESEARCH ANALYTICS (DATA ONLY - NEVER A SIGNAL FILTER)
# =========================================================

ANALYTICS_BASE_COLUMNS = [
    "signal_id", "logged_at", "symbol", "setup", "candle_ts", "signal_time_utc",
    "signal_hour_utc", "signal_hour_berlin", "weekday_utc", "weekday_berlin",
    "price", "atr", "stop", "tp1", "tp2", "zone_low", "zone_high", "strength",
    "rvol", "rsi", "adx", "htf_score", "bull_4h", "btc_regime", "btc_score",
    "status", "bars_observed", "best_low_time_utc", "best_low_hour_utc",
    "best_low_hour_berlin", "pullback_before_1r_pct", "bars_to_tp1", "bars_to_tp2",
    "outcome_72h", "same_bar_ambiguity"
]
for _h in ANALYTICS_HORIZONS:
    ANALYTICS_BASE_COLUMNS += [f"ret_{_h}h_pct", f"mfe_{_h}h_pct", f"mae_{_h}h_pct"]
for _label in ("next_open", "pullback_025_atr", "pullback_050_atr", "pullback_100_atr", "zone_retest"):
    ANALYTICS_BASE_COLUMNS += [f"{_label}_entry", f"{_label}_fill_3bars", f"{_label}_fill_6bars", f"{_label}_mfe_72h_pct", f"{_label}_mae_72h_pct"]
    _expiries = (1,) if _label == "next_open" else (3, 6)
    for _expiry in _expiries:
        for _rr in ("1R", "1_5R", "2R", "3R"):
            ANALYTICS_BASE_COLUMNS.append(f"{_label}_{_expiry}bar_{_rr}_outcome")


def _analytics_read():
    if not os.path.exists(ANALYTICS_FILE):
        return pd.DataFrame(columns=ANALYTICS_BASE_COLUMNS)
    try:
        frame = pd.read_csv(ANALYTICS_FILE, dtype={"signal_id": str, "symbol": str, "setup": str, "status": str})
        for col in ANALYTICS_BASE_COLUMNS:
            if col not in frame.columns: frame[col] = np.nan
        return frame[ANALYTICS_BASE_COLUMNS].astype(object)
    except Exception as exc:
        logger.warning("ANALYTICS READ ERROR: %s", exc)
        return pd.DataFrame(columns=ANALYTICS_BASE_COLUMNS)


def _analytics_save(frame):
    try:
        if not frame.empty:
            logged = pd.to_datetime(frame["logged_at"], errors="coerce", utc=True)
            cutoff = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=ANALYTICS_RETENTION_DAYS)
            frame = frame[logged.isna() | (logged >= cutoff) | (frame["status"].astype(str) == "PENDING")].copy()
        for col in ANALYTICS_BASE_COLUMNS:
            if col not in frame.columns: frame[col] = np.nan
        temp = ANALYTICS_FILE + ".tmp"
        frame[ANALYTICS_BASE_COLUMNS].to_csv(temp, index=False)
        os.replace(temp, ANALYTICS_FILE)
    except Exception as exc:
        logger.warning("ANALYTICS SAVE ERROR: %s", exc)


def record_research_signal(symbol, result, setup):
    """Persist one independent research row for each delivered setup signal."""
    try:
        ts = int(result["candle_ts"])
        signal_id = f"{symbol}|{ts}|{setup}"
        frame = _analytics_read()
        if not frame.empty and (frame["signal_id"].astype(str) == signal_id).any():
            return
        candle_open = pd.Timestamp(ts, unit="ms", tz="UTC")
        signal_time = candle_open + pd.Timedelta(hours=1)
        berlin = signal_time.tz_convert("Europe/Berlin")
        plan = (result.get("plans") or {}).get(setup, {})
        entry = safe_float(result.get("price"))
        atr = safe_float(result.get("atr"))
        zone_low, zone_high = safe_float(plan.get("zone_low"), np.nan), safe_float(plan.get("zone_high"), np.nan)
        zone_entry = ((zone_low + zone_high) / 2.0) if np.isfinite(zone_low) and np.isfinite(zone_high) and zone_low > 0 and zone_high >= zone_low else np.nan
        row = {c: np.nan for c in ANALYTICS_BASE_COLUMNS}
        row.update({
            "signal_id": signal_id, "logged_at": pd.Timestamp.now(tz="UTC").strftime("%Y-%m-%d %H:%M:%S"),
            "symbol": symbol, "setup": setup, "candle_ts": ts,
            "signal_time_utc": signal_time.strftime("%Y-%m-%d %H:%M:%S"),
            "signal_hour_utc": int(signal_time.hour), "signal_hour_berlin": int(berlin.hour),
            "weekday_utc": signal_time.day_name(), "weekday_berlin": berlin.day_name(),
            "price": entry, "atr": atr, "stop": safe_float(result.get("stop_loss")),
            "tp1": safe_float(result.get("target_1")), "tp2": safe_float(result.get("target_2")),
            "zone_low": zone_low, "zone_high": zone_high, "strength": safe_float(result.get("strength")),
            "rvol": safe_float(result.get("rvol")), "rsi": safe_float(result.get("rsi")),
            "adx": safe_float(result.get("adx")), "htf_score": safe_float(result.get("htf_score")),
            "bull_4h": bool(result.get("bull_4h")), "btc_regime": result.get("btc_regime", "UNAVAILABLE"),
            "btc_score": safe_float(result.get("btc_score")), "status": "PENDING", "bars_observed": 0,
            "next_open_entry": np.nan, "pullback_025_atr_entry": entry - 0.25 * atr if atr > 0 else np.nan,
            "pullback_050_atr_entry": entry - 0.50 * atr if atr > 0 else np.nan,
            "pullback_100_atr_entry": entry - 1.00 * atr if atr > 0 else np.nan,
            "zone_retest_entry": zone_entry
        })
        if frame.empty:
            frame = pd.DataFrame([row], columns=ANALYTICS_BASE_COLUMNS)
        else:
            frame = pd.concat([frame, pd.DataFrame([row], columns=ANALYTICS_BASE_COLUMNS)], ignore_index=True)
        _analytics_save(frame)
    except Exception as exc:
        logger.warning("RESEARCH SIGNAL RECORD ERROR | %s | %s | %s", symbol, setup, exc)


def _candidate_fill_metrics(after, entry, max_bars):
    if not np.isfinite(entry) or entry <= 0 or after.empty:
        return False, np.nan, np.nan
    window = after.iloc[:max_bars]
    hits = (window["low"] <= entry) & (window["high"] >= entry)
    if not hits.any(): return False, np.nan, np.nan
    fill_idx = int(np.flatnonzero(hits.to_numpy())[0])
    tail = after.iloc[fill_idx:fill_idx + 72]
    mfe = (safe_float(tail["high"].max()) / entry - 1) * 100 if not tail.empty else np.nan
    mae = (safe_float(tail["low"].min()) / entry - 1) * 100 if not tail.empty else np.nan
    return True, round(mfe, 3), round(mae, 3)


def _classify_research_path(after, entry, stop, tp1, tp2):
    if after.empty or min(entry, stop, tp1, tp2) <= 0: return "PENDING", np.nan, np.nan, False, np.nan
    bars_tp1 = bars_tp2 = np.nan
    ambiguous = False
    first_tp1 = None
    outcome = "NO_HIT_72H"
    for i, bar in after.iloc[:72].iterrows():
        hit_sl = safe_float(bar["low"]) <= stop
        hit_tp1 = safe_float(bar["high"]) >= tp1
        hit_tp2 = safe_float(bar["high"]) >= tp2
        n = int(after.index.get_loc(i)) + 1
        if hit_sl and (hit_tp1 or hit_tp2):
            ambiguous = True
            if first_tp1 is None: outcome = "AMBIGUOUS_SL_TP_SAME_BAR"
            else: outcome = "AMBIGUOUS_AFTER_TP1"
            break
        if first_tp1 is None:
            if hit_sl: outcome = "SL"; break
            if hit_tp2: bars_tp2 = n; outcome = "TP2"; break
            if hit_tp1: first_tp1 = n; bars_tp1 = n; outcome = "TP1_REACHED"
        else:
            if hit_tp2: bars_tp2 = n; outcome = "TP2_AFTER_TP1"; break
            if hit_sl: outcome = "TP1_THEN_SL"; break
    return outcome, bars_tp1, bars_tp2, ambiguous, first_tp1


def _simulate_candidate_trade(after, entry, stop, rr, expiry_bars, is_market=False):
    """Research-only limit/next-open simulation; same-bar SL+TP is explicitly ambiguous."""
    if not np.isfinite(entry) or entry <= 0 or not np.isfinite(stop) or stop <= 0 or entry <= stop:
        return "INVALID_ENTRY_OR_STOP", np.nan
    if after.empty: return "PENDING_FILL", np.nan
    if is_market:
        fill_idx = 0
    else:
        window = after.iloc[:expiry_bars]
        touched = (window["low"] <= entry) & (window["high"] >= entry)
        if not touched.any():
            return ("UNFILLED" if len(after) >= expiry_bars else "PENDING_FILL"), np.nan
        fill_idx = int(np.flatnonzero(touched.to_numpy())[0])
    target = entry + (entry - stop) * rr
    path = after.iloc[fill_idx:min(len(after), fill_idx + 72)]
    for offset, bar in enumerate(path.itertuples(index=False)):
        hit_sl = safe_float(bar.low) <= stop
        hit_tp = safe_float(bar.high) >= target
        if hit_sl and hit_tp: return "AMBIGUOUS_SAME_BAR", fill_idx + offset + 1
        if hit_sl: return "SL", fill_idx + offset + 1
        if hit_tp: return "TP", fill_idx + offset + 1
    if len(path) >= 72: return "TIMEOUT_72H", np.nan
    return "PENDING", np.nan


def update_research_analytics():
    """Update forward behavior and candidate-entry research from closed 1H candles."""
    try:
        frame = _analytics_read()
        if frame.empty: return
        changed = False
        cache = {}
        now_ms = utc_now_ms()
        for idx, row in frame.iterrows():
            if str(row.get("status", "")) == "COMPLETE_72H": continue
            symbol, ts = str(row["symbol"]), safe_float(row["candle_ts"])
            if not symbol or ts <= 0: continue
            if symbol not in cache:
                cache[symbol] = fetch_okx_candles(symbol, "1H", limit=100, enforce_minimum=False)
                time.sleep(0.08)
            candles = cache[symbol]
            if candles is None: continue
            after = candles[candles["timestamp"] > int(ts)].reset_index(drop=True)
            if after.empty: continue
            expected = int(ts) + TF_MS["1H"]
            after = after[after["timestamp"] >= expected].reset_index(drop=True)
            if after.empty or int(after["timestamp"].iloc[0]) != expected: continue
            after = after.iloc[:72].reset_index(drop=True)
            entry = safe_float(row.get("price")); stop = safe_float(row.get("stop")); tp1 = safe_float(row.get("tp1")); tp2 = safe_float(row.get("tp2"))
            if entry <= 0: continue
            n = len(after)
            frame.at[idx, "bars_observed"] = n
            for horizon in ANALYTICS_HORIZONS:
                if n >= horizon:
                    w = after.iloc[:horizon]
                    frame.at[idx, f"ret_{horizon}h_pct"] = round((safe_float(w["close"].iloc[-1]) / entry - 1) * 100, 3)
                    frame.at[idx, f"mfe_{horizon}h_pct"] = round((safe_float(w["high"].max()) / entry - 1) * 100, 3)
                    frame.at[idx, f"mae_{horizon}h_pct"] = round((safe_float(w["low"].min()) / entry - 1) * 100, 3)
            low_pos = int(after["low"].to_numpy(dtype=float).argmin())
            low_ts = int(after["timestamp"].iloc[low_pos])
            low_time = pd.Timestamp(low_ts, unit="ms", tz="UTC")
            low_berlin = low_time.tz_convert("Europe/Berlin")
            frame.at[idx, "best_low_time_utc"] = low_time.strftime("%Y-%m-%d %H:%M")
            frame.at[idx, "best_low_hour_utc"] = int(low_time.hour)
            frame.at[idx, "best_low_hour_berlin"] = int(low_berlin.hour)
            if stop > 0 and tp1 > entry and tp2 >= tp1:
                risk = entry - stop
                tp1_pos = np.flatnonzero(after["high"].to_numpy(dtype=float) >= tp1)
                if len(tp1_pos):
                    p = int(tp1_pos[0]); frame.at[idx, "bars_to_tp1"] = p + 1
                    frame.at[idx, "pullback_before_1r_pct"] = round((safe_float(after["low"].iloc[:p + 1].min()) / entry - 1) * 100, 3)
                tp2_pos = np.flatnonzero(after["high"].to_numpy(dtype=float) >= tp2)
                if len(tp2_pos): frame.at[idx, "bars_to_tp2"] = int(tp2_pos[0]) + 1
                outcome, _, _, ambiguous, _ = _classify_research_path(after, entry, stop, tp1, tp2)
                frame.at[idx, "outcome_72h"] = outcome
                frame.at[idx, "same_bar_ambiguity"] = bool(ambiguous)
            if n >= 1:
                frame.at[idx, "next_open_entry"] = safe_float(after["open"].iloc[0])
            candidates = {
                "next_open": safe_float(after["open"].iloc[0]) if n else np.nan,
                "pullback_025_atr": safe_float(row.get("pullback_025_atr_entry")),
                "pullback_050_atr": safe_float(row.get("pullback_050_atr_entry")),
                "pullback_100_atr": safe_float(row.get("pullback_100_atr_entry")),
                "zone_retest": safe_float(row.get("zone_retest_entry")),
            }
            for label, candidate in candidates.items():
                if not np.isfinite(candidate) or candidate <= 0: continue
                market_entry = label == "next_open"
                expiries = (1,) if market_entry else (3, 6)
                if market_entry:
                    frame.at[idx, f"{label}_fill_3bars"] = True
                    frame.at[idx, f"{label}_fill_6bars"] = True
                    tail = after.iloc[:72]
                    frame.at[idx, f"{label}_mfe_72h_pct"] = round((safe_float(tail["high"].max()) / candidate - 1) * 100, 3)
                    frame.at[idx, f"{label}_mae_72h_pct"] = round((safe_float(tail["low"].min()) / candidate - 1) * 100, 3)
                else:
                    for expiry in (3, 6):
                        filled, mfe, mae = _candidate_fill_metrics(after, candidate, expiry)
                        frame.at[idx, f"{label}_fill_{expiry}bars"] = filled
                        if filled and n >= 72:
                            frame.at[idx, f"{label}_mfe_72h_pct"] = mfe
                            frame.at[idx, f"{label}_mae_72h_pct"] = mae
                for expiry in expiries:
                    for rr_label, rr_value in (("1R", 1.0), ("1_5R", 1.5), ("2R", 2.0), ("3R", 3.0)):
                        outcome, _bars = _simulate_candidate_trade(after, candidate, stop, rr_value, expiry, is_market=market_entry)
                        frame.at[idx, f"{label}_{expiry}bar_{rr_label}_outcome"] = outcome
            if n >= 72:
                frame.at[idx, "status"] = "COMPLETE_72H"
            else:
                frame.at[idx, "status"] = "PENDING"
            changed = True
        if changed:
            _analytics_save(frame)
            _write_golden_hours_report(frame)
    except Exception as exc:
        logger.warning("RESEARCH ANALYTICS UPDATE ERROR: %s", exc)


def _write_golden_hours_report(frame=None):
    """Descriptive UTC/Berlin issuance-hour and best-pullback-hour summaries; not filters."""
    try:
        frame = _analytics_read() if frame is None else frame
        if frame.empty: return
        completed = frame[frame["status"].astype(str) == "COMPLETE_72H"].copy()
        if completed.empty: return
        rows = []
        for setup, subset in completed.groupby("setup"):
            for timezone_name, hour_col in (("UTC", "signal_hour_utc"), ("Europe/Berlin", "signal_hour_berlin"), ("BEST_LOW_UTC", "best_low_hour_utc"), ("BEST_LOW_BERLIN", "best_low_hour_berlin")):
                for hour, group in subset.groupby(hour_col):
                    if pd.isna(hour): continue
                    returns = pd.to_numeric(group["ret_72h_pct"], errors="coerce")
                    mfe = pd.to_numeric(group["mfe_72h_pct"], errors="coerce")
                    mae = pd.to_numeric(group["mae_72h_pct"], errors="coerce")
                    rows.append({"setup": setup, "hour_basis": timezone_name, "hour": int(hour), "n": int(len(group)),
                                 "avg_return_72h_pct": round(returns.mean(), 3) if returns.notna().any() else np.nan,
                                 "median_return_72h_pct": round(returns.median(), 3) if returns.notna().any() else np.nan,
                                 "avg_mfe_72h_pct": round(mfe.mean(), 3) if mfe.notna().any() else np.nan,
                                 "avg_mae_72h_pct": round(mae.mean(), 3) if mae.notna().any() else np.nan,
                                 "sample_quality": "EARLY_SAMPLE" if len(group) < 20 else "REVIEWABLE"})
        if rows:
            temp = GOLDEN_HOURS_FILE + ".tmp"
            pd.DataFrame(rows).sort_values(["setup", "hour_basis", "hour"]).to_csv(temp, index=False)
            os.replace(temp, GOLDEN_HOURS_FILE)
    except Exception as exc:
        logger.warning("GOLDEN HOURS REPORT ERROR: %s", exc)


# =========================================================
# ANALYZE ONE SYMBOL
# =========================================================

def analyze_symbol(symbol, ticker, btc):
    try:
        # V30 FIX: reject signals if scan ran too soon after candle close (incomplete candle)
        if SCAN_LAG_SEC is not None and SCAN_LAG_SEC < 30:
            bump("candle_not_ready")
            return None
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

def get_money_flow_warning(symbol):
    try:
        funding_data = get_json(f"{OKX_BASE}/api/v5/public/funding-rate", {"instId": symbol}, retries=2)
        funding_rows = rows_from_response(funding_data)
        funding = safe_float(funding_rows[0].get("fundingRate")) if funding_rows else 0.0
        oi_data = get_json(f"{OKX_BASE}/api/v5/rubik/stat/contracts/open-interest-history", {"instId": symbol, "period": "1H", "limit": "2"}, retries=2)
        oi_rows = rows_from_response(oi_data)
        oi_chg = 0.0
        if oi_rows and len(oi_rows) >= 2:
            cur_oi = safe_float(oi_rows[0][1])
            prev_oi = safe_float(oi_rows[1][1])
            if prev_oi > 0: oi_chg = (cur_oi / prev_oi - 1) * 100.0
        if oi_chg > 1.0 and funding < 0.0015: return "✅ تایید شده (OI افزایشی + Funding نرمال)"
        elif oi_chg > 1.0 and funding >= 0.0015: return "⚠️ اشباع لانگ (OI افزایشی + Funding بالا)"
        elif oi_chg < -1.0: return "❌ خروج پول (OI کاهشی)"
        else: return "⚪ خنثی (تغییرات ناچیز)"
    except Exception as exc:
        logger.warning("MONEY FLOW ERROR | %s | %s", symbol, exc)
        return "⚪ نامشخص"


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
    # Research analytics are isolated: failures never stop market scanning or Telegram delivery.
    try: update_research_analytics()
    except Exception as exc: logger.warning("RESEARCH ANALYTICS ERROR: %s", exc)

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
                for sname in signals:
                    plan = result["plans"][sname]
                    r = dict(result)
                    r["signals"] = [sname]
                    r["stop_loss"], r["target_1"], r["target_2"] = plan["stop"], plan["tp1"], plan["tp2"]
                    r["new_setups"] = {k: v for k, v in (result.get("new_setups") or {}).items() if k == sname}
                    r["strength"] = calculate_signal_strength(r)
                    delivery_ok = send_telegram(build_signal_message(symbol, r, sname))
                    if delivery_ok:
                        upsert_log(symbol, r, delivery="sent")
                        try: record_research_signal(symbol, r, sname)
                        except Exception as exc: logger.warning("RESEARCH RECORD ERROR | %s | %s", symbol, exc)
                        logged_keys.add(make_key(symbol, result["candle_ts"], sname))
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
    logger.info("TOTAL TIME: %.1f seconds", elapsed)


if __name__ == "__main__":
    main()
