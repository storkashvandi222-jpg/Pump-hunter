import os
import time
import threading
import logging
import requests
import numpy as np
import pandas as pd

from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================================================
# PUMP HUNTER OKX PRO V25.4 (HUNT MODE: PUMP & EARLY)
# OKX USDT PERPETUAL | LONG ONLY
# SIGNAL DATA: CLOSED 1H + 4H + 1D
# DISPLAY ONLY: 1D + 4H + 1W
# WEEKLY STATUS: CALCULATED FROM DAILY CANDLES
# =========================================================

VERSION = "PUMP HUNTER OKX PRO V25.5 (HUNT)"
OKX_BASE = "https://www.okx.com"

HUNT_MODE = os.getenv("HUNT_MODE", "1").strip() == "1"

TV_PARITY_MODE = (
    os.getenv("TV_PARITY_MODE", "1" if HUNT_MODE else "0").strip() == "1"
)

MATCH_INDICATOR_MODE = (
    os.getenv(
        "MATCH_INDICATOR_MODE",
        "1" if TV_PARITY_MODE else "0"
    ).strip() == "1"
)

# =========================================================
# DATA SETTINGS
# =========================================================

SCAN_TOP = int(os.getenv("SCAN_TOP", "200"))

OHLC_LIMIT = 300
DAILY_LIMIT = 120

MIN_CANDLES_1H = 220
MIN_CANDLES_4H = 220
MIN_AGE_DAYS = 60

MAX_WORKERS = 4
REQUEST_TIMEOUT = 15
TELEGRAM_RETRIES = 3

PRICE_GAP_LIMIT = float(
    os.getenv(
        "PRICE_GAP_LIMIT",
        "0.20" if HUNT_MODE else "0.035"
    )
)

MIN_VOLUME_24H_USDT = float(
    os.getenv(
        "MIN_VOLUME_24H_USDT",
        "0" if MATCH_INDICATOR_MODE else "3000000"
    )
)

# =========================================================
# SYMBOL EXCLUSIONS
# =========================================================

EXCLUDED_NON_CRYPTO_BASES = {
    "WTI", "BRENT", "OIL", "CRUDE",
    "USOIL", "UKOIL", "XTI", "XBR",
    "NATGAS", "NG", "GAS", "LNG",

    "AAPL", "TSLA", "NVDA", "MSFT", "AMZN",
    "META", "GOOGL", "GOOG", "NFLX", "COIN",
    "MSTR", "AMD", "INTC", "ORCL", "IBM",
    "CRM", "AVGO", "QCOM", "MU", "ADBE",
    "CSCO", "PYPL", "SHOP", "UBER", "ABNB",
    "DIS", "NKE", "BA", "JPM", "BAC",
    "WFC", "C", "GS", "MS", "V", "MA",
    "XOM", "CVX", "PFE", "MRNA", "JNJ",
    "LLY", "UNH", "COST", "WMT", "KO",
    "PEP", "MCD", "SBUX", "T", "VZ",
    "F", "GM", "CAT", "GE", "PLTR",
    "SNOW", "PANW", "CRWD", "ARM", "SMCI",
    "DELL",

    "SPX", "SP500", "NDX", "NASDAQ",
    "DJI", "DJIA", "US30", "US500",
    "US100", "DAX", "FTSE", "NIKKEI", "HSI"
}


def is_allowed_crypto_swap(inst_id):
    if not isinstance(inst_id, str):
        return False

    parts = inst_id.upper().split("-")

    if len(parts) != 3:
        return False

    base, quote, contract_type = parts

    if quote != "USDT" or contract_type != "SWAP":
        return False

    if base in EXCLUDED_NON_CRYPTO_BASES:
        return False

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
# SIGNAL THRESHOLDS
# =========================================================

EARLY_MIN_RVOL = float(
    os.getenv("EARLY_MIN_RVOL", "1.00" if HUNT_MODE else "1.20")
)

EARLY_FLOOR_RVOL = float(
    os.getenv("EARLY_FLOOR_RVOL", "0.75" if HUNT_MODE else "0.85")
)

EARLY_CLOSE_POS = 0.60
EARLY_MIN_SCORE = int(os.getenv("EARLY_MIN_SCORE", "2"))

EARLY2_MIN_RVOL = float(
    os.getenv("EARLY2_MIN_RVOL", "0.75" if HUNT_MODE else "1.00")
)

EARLY2_CLOSE_POS = 0.60

PUMP_MIN_RVOL = float(os.getenv("PUMP_MIN_RVOL", "1.30"))
PUMP_RSI_MAX = float(
    os.getenv("PUMP_RSI_MAX", "85.0" if HUNT_MODE else "75.0")
)

RANGE_LOOKBACK = 20
RANGE_MIN_RVOL = 1.50
BO_MIN_RVOL = float(os.getenv("BO_MIN_RVOL", "1.50"))

HUNTER_VOL_MULT = float(os.getenv("HUNTER_VOL_MULT", "2.5"))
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

TP1_R = 1.5
TP2_R = float(os.getenv("TP2_R", "3.0"))

# =========================================================
# MODE SETTINGS
# =========================================================

if MATCH_INDICATOR_MODE or HUNT_MODE:
    EARLY_MIN_ADX = 0
    EARLY_MIN_HTF = 1
    STRONG_MIN_HTF = 1

    MIN_STRENGTH_TO_SEND = int(
        os.getenv("MIN_STRENGTH_TO_SEND", "0")
    )
else:
    EARLY_MIN_ADX = 12
    EARLY_MIN_HTF = 2
    STRONG_MIN_HTF = 2

    MIN_STRENGTH_TO_SEND = int(
        os.getenv("MIN_STRENGTH_TO_SEND", "45")
    )

# =========================================================
# LOG SETTINGS
# =========================================================

LOG_FILE = os.getenv("SIGNAL_LOG", "signals_log.csv")
DEDUPE_BY_CANDLE = True

LOG_COLUMNS = [
    "logged_at", "symbol", "candle_ts", "signals",
    "price", "strength", "btc_score", "rs",
    "rvol", "adx", "rsi", "htf",
    "stop", "tp1", "tp2",
    "r1h", "r4h", "r24h", "mfe", "mae",
    "status", "delivery",
    "candle_time", "scan_lag_s", "tag", "inst_category"
]

# =========================================================
# LOGGING
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("PUMP_HUNTER")

# =========================================================
# TELEGRAM
# =========================================================

TELEGRAM_BOT_TOKEN = os.getenv(
    "TELEGRAM_BOT_TOKEN", ""
).strip()

TELEGRAM_CHAT_ID = os.getenv(
    "TELEGRAM_CHAT_ID", ""
).strip()

# =========================================================
# HTTP SESSION
# =========================================================

SESSION = requests.Session()

SESSION.headers.update({
    "User-Agent": "PumpHunterOKX/25.5",
    "Accept": "application/json"
})

# Max seconds to wait for OKX to confirm the latest closed 1H candle
WAIT_FOR_CANDLE_SEC = int(os.getenv("WAIT_FOR_CANDLE_SEC", "150"))

# ---------------------------------------------------------
# SHARED REFERENCE TIME
# SCAN_REF_MS = close time (ms) of the latest fully closed 1H
# candle. 1H, 4H and 1D data are all cut at this same moment,
# so no timeframe can contain a candle newer than the others.
# SCAN_LAG_SEC = seconds between that close and scan start.
# ---------------------------------------------------------
SCAN_REF_MS = None
SCAN_LAG_SEC = None

# OKX "1D" opens at 00:00 UTC+8. "1Dutc" opens at 00:00 UTC
# (same as TradingView), so daily/weekly/monthly levels match.
DAILY_BAR = os.getenv("DAILY_BAR", "1Dutc").strip() or "1Dutc"

OKX_BAR = {
    "1H": "1H",
    "4H": "4H",
    "1D": DAILY_BAR
}

LOG_RETENTION_DAYS = int(os.getenv("LOG_RETENTION_DAYS", "30"))
DIAG_FILE = os.getenv("DIAG_FILE", "diagnostics.csv")

# Rejection / event counters (thread safe)
STATS = Counter()
STATS_LOCK = threading.Lock()


def bump(reason, n=1):
    with STATS_LOCK:
        STATS[reason] += n


def scan_now_ts():
    if SCAN_REF_MS:
        return pd.Timestamp(int(SCAN_REF_MS), unit="ms", tz="UTC")

    return pd.Timestamp.now(tz="UTC")

TF_MS = {
    "1H": 3_600_000,
    "4H": 14_400_000,
    "1D": 86_400_000
}


# =========================================================
# HELPERS
# =========================================================

def get_json(url, params=None, timeout=REQUEST_TIMEOUT, retries=3):
    for attempt in range(retries):
        try:
            response = SESSION.get(
                url,
                params=params,
                timeout=timeout
            )

            if response.status_code == 429:
                bump("rate_limited")
                time.sleep(1.5 * (attempt + 1))
                continue

            response.raise_for_status()
            data = response.json()

            if not isinstance(data, dict):
                return None

            if str(data.get("code", "0")) != "0":
                logger.warning(
                    "API ERROR | %s",
                    data.get("msg", "Unknown")
                )
                return None

            return data

        except Exception as exc:
            if attempt == retries - 1:
                logger.warning(
                    "REQUEST ERROR | %s | %s",
                    url,
                    exc
                )
            else:
                time.sleep(0.5 * (attempt + 1))

    return None


def rows_from_response(data):
    return data.get("data", []) if data else []


def safe_float(value, default=0.0):
    try:
        result = float(value)
        return result if np.isfinite(result) else default
    except Exception:
        return default


def safe_bool(value):
    try:
        return bool(value) and not pd.isna(value)
    except Exception:
        return False


def utc_now_ms():
    return int(time.time() * 1000)


def make_key(symbol, candle_ts, signals):
    return f"{symbol}|{int(candle_ts)}|{signals}"


# =========================================================
# OKX MARKET DATA
# =========================================================

# OKX instCategory: 1 crypto, 3 stocks, 4 commodities, 5 forex, 6 bonds
INST_CATEGORY = {}

INST_CATEGORY_NAMES = {
    "1": "crypto",
    "3": "stock/ETF",
    "4": "commodity",
    "5": "forex",
    "6": "bond",
}

INST_CATEGORY_LABELS_FA = {
    "3": "📈 سهام/ETF",
    "4": "🛢 کامودیتی",
    "5": "💱 فارکس",
    "6": "🏦 اوراق",
}


def inst_category_name(symbol):
    raw = str(INST_CATEGORY.get(symbol, "") or "")
    return INST_CATEGORY_NAMES.get(raw, raw)


def get_okx_usdt_swaps():
    data = get_json(
        f"{OKX_BASE}/api/v5/public/instruments",
        {"instType": "SWAP"}
    )

    symbols = []

    for item in rows_from_response(data):
        inst_id = item.get("instId", "")

        if (
            inst_id.endswith("-USDT-SWAP") and
            item.get("settleCcy") == "USDT" and
            item.get("state") == "live" and
            is_allowed_crypto_swap(inst_id)
        ):
            symbols.append(inst_id)
            INST_CATEGORY[inst_id] = str(
                item.get("instCategory", "") or ""
            )

    logger.info(
        "INSTRUMENT CATEGORIES: %s",
        dict(Counter(INST_CATEGORY.values()))
    )

    logger.info(
        "ACTIVE CRYPTO USDT SWAPS: %s",
        len(symbols)
    )

    return symbols


def get_okx_tickers():
    data = get_json(
        f"{OKX_BASE}/api/v5/market/tickers",
        {"instType": "SWAP"}
    )

    result = {}

    for item in rows_from_response(data):
        inst_id = item.get("instId", "")

        if not is_allowed_crypto_swap(inst_id):
            continue

        price = safe_float(item.get("last"))
        volume_base = safe_float(item.get("volCcy24h"))
        open_24h = safe_float(item.get("open24h"))

        if price <= 0:
            continue

        change_24h = (
            (price / open_24h - 1) * 100
            if open_24h > 0 else 0.0
        )

        result[inst_id] = {
            "price": price,
            "change_24h": change_24h,
            "volume_24h": volume_base * price
        }

    logger.info(
        "CRYPTO OKX TICKERS: %s",
        len(result)
    )

    return result


def select_top_symbols(symbols, tickers):
    candidates = []

    for symbol in symbols:
        ticker = tickers.get(symbol)

        if not ticker:
            continue

        volume = ticker["volume_24h"]

        if volume < MIN_VOLUME_24H_USDT:
            continue

        candidates.append((symbol, volume))

    candidates.sort(
        key=lambda x: x[1],
        reverse=True
    )

    if SCAN_TOP > 0:
        candidates = candidates[:SCAN_TOP]

    selected = [x[0] for x in candidates]

    logger.info(
        "SELECTED SYMBOLS: %s",
        len(selected)
    )

    return selected


def fetch_okx_candles(
    inst_id,
    timeframe,
    limit=OHLC_LIMIT,
    enforce_minimum=True
):
    data = get_json(
        f"{OKX_BASE}/api/v5/market/candles",
        {
            "instId": inst_id,
            "bar": OKX_BAR.get(timeframe, timeframe),
            "limit": str(limit)
        }
    )

    rows = rows_from_response(data)

    if not rows:
        return None

    # Cut every timeframe at the shared reference time.
    now = SCAN_REF_MS if SCAN_REF_MS else utc_now_ms()
    duration = TF_MS[timeframe]

    parsed = []

    for row in rows:
        if len(row) < 9:
            continue

        timestamp = safe_float(row[0])

        if timestamp <= 0:
            continue

        if str(row[8]) != "1":
            continue

        if timestamp + duration > now:
            continue

        parsed.append({
            "timestamp": int(timestamp),
            "open": safe_float(row[1]),
            "high": safe_float(row[2]),
            "low": safe_float(row[3]),
            "close": safe_float(row[4]),
            "volume": safe_float(row[5])
        })

    if not parsed:
        return None

    df = (
        pd.DataFrame(parsed)
        .sort_values("timestamp")
        .drop_duplicates("timestamp")
        .reset_index(drop=True)
    )

    minimums = {
        "1H": MIN_CANDLES_1H,
        "4H": MIN_CANDLES_4H,
        "1D": MIN_AGE_DAYS
    }

    if enforce_minimum:
        if len(df) < minimums.get(timeframe, 50):
            return None

    if len(df) < 30:
        return None

    return df


def candles_fresh(df, timeframe, ref_ms):
    """True only if the newest candle is the latest one that should
    be closed at the reference time (not stale / not missing)."""
    if df is None or df.empty:
        return False

    if not ref_ms:
        return True

    duration = TF_MS[timeframe]
    last_close = int(df["timestamp"].iloc[-1]) + duration
    age = int(ref_ms) - last_close

    return 0 <= age < duration


# =========================================================
# INDICATORS
# =========================================================

def ema(series, length):
    return series.ewm(
        span=length,
        adjust=False
    ).mean()


def rma(series, length):
    source = pd.Series(
        series,
        index=series.index,
        dtype=float
    )

    result = pd.Series(
        np.nan,
        index=source.index,
        dtype=float
    )

    seed = source.rolling(
        length,
        min_periods=length
    ).mean()

    valid = np.flatnonzero(
        seed.notna().to_numpy()
    )

    if len(valid) == 0:
        return result

    first = int(valid[0])
    result.iloc[first] = seed.iloc[first]

    for i in range(first + 1, len(source)):
        current = source.iloc[i]
        previous = result.iloc[i - 1]

        if not np.isfinite(previous):
            continue

        if not np.isfinite(current):
            result.iloc[i] = previous
        else:
            result.iloc[i] = (
                previous + (current - previous) / length
            )

    return result


def calculate_rsi(series, length=14):
    delta = series.diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = rma(gain, length)
    avg_loss = rma(loss, length)

    result = pd.Series(
        50.0,
        index=series.index
    )

    rs = avg_gain / avg_loss.replace(0, np.nan)

    normal = (
        (avg_gain > 0) &
        (avg_loss > 0)
    )

    result.loc[normal] = (
        100 - 100 / (1 + rs.loc[normal])
    )

    result.loc[
        (avg_gain > 0) & (avg_loss == 0)
    ] = 100

    result.loc[
        (avg_gain == 0) & (avg_loss > 0)
    ] = 0

    result.loc[
        (avg_gain == 0) & (avg_loss == 0)
    ] = 50

    return result.fillna(50)


def calculate_atr(df, length=14):
    previous_close = df["close"].shift(1)

    tr = pd.concat(
        [
            df["high"] - df["low"],
            (df["high"] - previous_close).abs(),
            (df["low"] - previous_close).abs()
        ],
        axis=1
    ).max(axis=1)

    return rma(tr, length)


def calculate_dmi(df, length=14):
    up_move = df["high"].diff()
    down_move = -df["low"].diff()

    plus_values = np.where(
        (up_move > down_move) & (up_move > 0),
        up_move,
        0.0
    )

    minus_values = np.where(
        (down_move > up_move) & (down_move > 0),
        down_move,
        0.0
    )

    plus_dm = pd.Series(
        plus_values,
        index=df.index,
        dtype=float
    )

    minus_dm = pd.Series(
        minus_values,
        index=df.index,
        dtype=float
    )

    plus_dm.iloc[0] = np.nan
    minus_dm.iloc[0] = np.nan

    atr_value = calculate_atr(
        df,
        length
    ).replace(0, np.nan)

    plus_smoothed = rma(plus_dm, length)
    minus_smoothed = rma(minus_dm, length)

    plus_di = 100 * plus_smoothed / atr_value
    minus_di = 100 * minus_smoothed / atr_value

    denominator = (
        plus_di + minus_di
    ).replace(0, np.nan)

    dx = (
        100 *
        (plus_di - minus_di).abs() /
        denominator
    )

    adx = rma(dx, length)

    return adx, plus_di, minus_di


def add_indicators(df):
    df = df.copy()

    close = df["close"]
    high = df["high"]
    low = df["low"]
    volume = df["volume"]

    df["ema20"] = ema(close, 20)
    df["ema50"] = ema(close, 50)
    df["ema200"] = ema(close, 200)

    df["rsi"] = calculate_rsi(close, 14)
    df["atr"] = calculate_atr(df, 14)

    adx, plus_di, minus_di = calculate_dmi(df, 14)

    df["adx"] = adx
    df["plus_di"] = plus_di
    df["minus_di"] = minus_di

    df["di_bullish"] = (
        df["plus_di"] > df["minus_di"]
    ).fillna(False)

    df["vol_ma20"] = volume.rolling(
        20,
        min_periods=20
    ).mean()

    df["rvol"] = (
        volume /
        df["vol_ma20"].replace(0, np.nan)
    ).fillna(0)

    df["support"] = low.rolling(
        SUPPORT_LENGTH,
        min_periods=SUPPORT_LENGTH
    ).min()

    bb_mid = close.rolling(20).mean()
    bb_std = close.rolling(20).std(ddof=0)

    df["bb_width"] = (
        4 * bb_std /
        bb_mid.replace(0, np.nan)
    )

    atr_avg = df["atr"].rolling(20).mean()
    bb_avg = df["bb_width"].rolling(20).mean()

    df["compression"] = (
        (df["atr"] < atr_avg * 0.95) |
        (df["bb_width"] < bb_avg * 0.85)
    ).fillna(False)

    candle_range = (
        high - low
    ).replace(0, np.nan)

    df["close_position"] = (
        (close - low) / candle_range
    ).fillna(0.5)

    df["bullish"] = close > df["open"]

    return df.replace(
        [np.inf, -np.inf],
        np.nan
    )


# =========================================================
# WEEKLY DISPLAY STATUS FROM DAILY CANDLES
# DISPLAY ONLY - NO WEEKLY API REQUEST
# =========================================================

def calculate_weekly_display_status(df_1d):
    try:
        if df_1d is None or len(df_1d) < 60:
            return False

        work = df_1d.copy()

        work.index = pd.to_datetime(
            work["timestamp"],
            unit="ms",
            utc=True
        )

        weekly = work.resample("W-SUN").agg({
            "open": "first",
            "high": "max",
            "low": "min",
            "close": "last",
            "volume": "sum"
        }).dropna()

        now = scan_now_ts()

        current_week_label = (
            pd.Series([0], index=[now])
            .resample("W-SUN")
            .max()
            .index[-1]
        )

        weekly = weekly[
            weekly.index < current_week_label
        ]

        if len(weekly) < 10:
            return False

        weekly["ema10"] = ema(
            weekly["close"],
            10
        )

        last_close = safe_float(
            weekly["close"].iloc[-1]
        )

        last_ema = safe_float(
            weekly["ema10"].iloc[-1]
        )

        return bool(
            last_close > 0 and
            last_ema > 0 and
            last_close > last_ema
        )

    except Exception as exc:
        logger.warning(
            "WEEKLY DISPLAY ERROR: %s",
            exc
        )

        return False


# =========================================================
# MARKET STRUCTURE + SWEEP TRACKING
# =========================================================

def add_structure(df):
    df = df.copy()

    n = len(df)
    length = PIVOT_LENGTH
    window = 2 * length + 1

    high = df["high"].to_numpy()
    low = df["low"].to_numpy()
    open_arr = df["open"].to_numpy()
    close_arr = df["close"].to_numpy()

    roll_max = (
        df["high"].rolling(window).max().to_numpy()
    )

    roll_min = (
        df["low"].rolling(window).min().to_numpy()
    )

    last_ph = np.full(n, np.nan)
    last_pl = np.full(n, np.nan)

    hl_event = np.zeros(n, dtype=bool)

    cur_ph = np.nan
    cur_pl = np.nan

    for i in range(n):
        center = i - length

        if center >= length and np.isfinite(roll_max[i]):
            if high[center] == roll_max[i]:
                cur_ph = high[center]

            if low[center] == roll_min[i]:
                if (
                    np.isfinite(cur_pl) and
                    low[center] > cur_pl
                ):
                    hl_event[i] = True

                cur_pl = low[center]

        last_ph[i] = cur_ph
        last_pl[i] = cur_pl

    lph = pd.Series(
        last_ph,
        index=df.index
    )

    known_resistance = lph.shift(1)
    previous_resistance = known_resistance.shift(1)

    df["bos"] = (
        (df["close"] > known_resistance) &
        (df["close"].shift(1) <= previous_resistance)
    ).fillna(False)

    df["higher_low"] = hl_event

    ref_low = (
        df["low"].shift(1)
        .rolling(SWEEP_LOOKBACK)
        .min()
        .to_numpy()
    )

    sweep_arr = np.zeros(n, dtype=bool)
    last_sweep_idx = np.full(n, -1, dtype=int)
    sweep_low_arr = np.full(n, np.nan, dtype=float)

    cur_sweep_idx = -1
    cur_sweep_low = np.nan

    for i in range(n):
        if np.isfinite(ref_low[i]):
            if (
                low[i] < ref_low[i] and
                close_arr[i] > ref_low[i] and
                close_arr[i] > open_arr[i]
            ):
                sweep_arr[i] = True
                cur_sweep_idx = i
                cur_sweep_low = low[i]

        last_sweep_idx[i] = cur_sweep_idx
        sweep_low_arr[i] = cur_sweep_low

    df["sweep"] = sweep_arr
    df["last_sweep_idx"] = last_sweep_idx
    df["sweep_low"] = sweep_low_arr
    df["last_pl"] = last_pl

    def recent(column, bars):
        return (
            df[column].astype(float)
            .rolling(bars, min_periods=1)
            .max()
            .fillna(0)
            .astype(bool)
        )

    df["recent_sweep"] = recent(
        "sweep",
        SWEEP_BARS
    )

    df["recent_higher_low"] = recent(
        "higher_low",
        RECENT_HL_BARS
    )

    df["recent_bos"] = recent(
        "bos",
        RECENT_BOS_BARS
    )

    df["recent_compression"] = recent(
        "compression",
        RECENT_COMPRESSION_BARS
    )

    return df


# =========================================================
# ORDER BLOCK
# =========================================================

def add_order_block(df):
    df = df.copy()

    n = len(df)

    o = df["open"].to_numpy()
    l = df["low"].to_numpy()
    c = df["close"].to_numpy()

    atr = df["atr"].to_numpy()
    vol = df["volume"].to_numpy()
    vol_ma = df["vol_ma20"].to_numpy()
    bos = df["bos"].to_numpy()

    retest = np.zeros(n, dtype=bool)

    zone_hi_arr = np.full(n, np.nan, dtype=float)
    zone_lo_arr = np.full(n, np.nan, dtype=float)

    zone_lo = np.nan
    zone_hi = np.nan
    zone_i = -1

    for i in range(n):
        created = False

        if np.isfinite(zone_lo):
            age = i - zone_i

            if c[i] < zone_lo or age > 50:
                zone_lo = np.nan
                zone_hi = np.nan
                zone_i = -1

        if bos[i] and atr[i] > 0 and vol_ma[i] > 0:
            strong = (
                c[i] > o[i] and
                (c[i] - o[i]) >= 0.5 * atr[i]
            )

            volume_ok = (
                vol[i] >= 1.2 * vol_ma[i]
            )

            if strong and volume_ok:
                for k in range(1, 11):
                    if i - k >= 0 and c[i - k] < o[i - k]:
                        zone_lo = l[i - k]
                        zone_hi = o[i - k]
                        zone_i = i
                        created = True
                        break

        if np.isfinite(zone_lo) and np.isfinite(zone_hi):
            zone_hi_arr[i] = zone_hi
            zone_lo_arr[i] = zone_lo

        if created:
            continue

        if np.isfinite(zone_lo) and 0 < i - zone_i <= 50:
            if l[i] <= zone_hi and c[i] >= zone_lo:
                retest[i] = True

    df["ob_retest_raw"] = retest
    df["ob_top"] = zone_hi_arr
    df["ob_bottom"] = zone_lo_arr

    df["ob_retest"] = (
        df["ob_retest_raw"].astype(float)
        .rolling(3, min_periods=1)
        .max()
        .fillna(0)
        .astype(bool)
    )

    return df


# =========================================================
# PERIOD HIGHS & RESISTANCE STATUS
# =========================================================

def previous_period_high(df_1d, rule="W"):
    if df_1d is None or len(df_1d) < 5:
        return np.nan

    try:
        work = df_1d.copy()

        work.index = pd.to_datetime(
            work["timestamp"],
            unit="ms",
            utc=True
        )

        grouped = (
            work["high"]
            .resample(rule)
            .max()
            .dropna()
        )

        now = scan_now_ts()

        current_label = (
            pd.Series([0], index=[now])
            .resample(rule)
            .max()
            .index[-1]
        )

        previous = grouped[
            grouped.index < current_label
        ]

        if previous.empty:
            return np.nan

        return safe_float(
            previous.iloc[-1],
            np.nan
        )

    except Exception:
        return np.nan


def detect_resistance_status(price, high, low, df_1d):
    prev_day_high = np.nan

    if df_1d is not None and len(df_1d) >= 2:
        prev_day_high = safe_float(
            df_1d["high"].iloc[-2],
            np.nan
        )

    prev_week_high = previous_period_high(
        df_1d,
        "W"
    )

    prev_month_high = previous_period_high(
        df_1d,
        "MS"
    )

    prev_year_high = previous_period_high(
        df_1d,
        "YS"
    )

    def near_level(lvl):
        return (
            np.isfinite(lvl) and
            lvl > 0 and
            high >= lvl * 0.999 and
            low <= lvl * 1.001
        )

    if near_level(prev_year_high):
        status, code = "Year", " Y"
    elif near_level(prev_month_high):
        status, code = "Month", " M"
    elif near_level(prev_week_high):
        status, code = "Week", " W"
    elif near_level(prev_day_high):
        status, code = "Day", " D"
    else:
        status, code = "NO", ""

    return (
        status,
        code,
        prev_day_high,
        prev_week_high,
        prev_month_high
    )


# =========================================================
# BTC REGIME
# =========================================================

def calculate_btc_regime():
    df_1h = fetch_okx_candles(
        BTC_INST_ID,
        "1H",
        230,
        False
    )

    df_4h = fetch_okx_candles(
        BTC_INST_ID,
        "4H",
        230,
        False
    )

    df_1d = fetch_okx_candles(
        BTC_INST_ID,
        "1D",
        70,
        False
    )

    if (
        df_1h is None or
        df_4h is None or
        df_1d is None
    ):
        raise RuntimeError("BTC DATA UNAVAILABLE")

    if (
        len(df_1h) < 205 or
        len(df_4h) < 205 or
        len(df_1d) < 55
    ):
        raise RuntimeError("BTC HISTORY INSUFFICIENT")

    df_1h = add_indicators(df_1h)
    df_4h = add_indicators(df_4h)
    df_1d = add_indicators(df_1d)

    bull_1h = (
        df_1h["close"].iloc[-1] >
        df_1h["ema50"].iloc[-1]
    )

    bull_4h = (
        df_4h["close"].iloc[-1] >
        df_4h["ema50"].iloc[-1]
    )

    bull_1d = (
        df_1d["close"].iloc[-1] >
        df_1d["ema50"].iloc[-1]
    )

    score = (
        int(bull_1h) +
        int(bull_4h) +
        int(bull_1d)
    )

    regime = {
        3: "BULLISH",
        2: "MIXED-BULLISH",
        1: "WEAK",
        0: "BEARISH"
    }[score]

    close_series = pd.Series(
        df_1h["close"].to_numpy(),
        index=df_1h["timestamp"].to_numpy()
    )

    logger.info(
        "BTC REGIME | %s | %s/3",
        regime,
        score
    )

    return {
        "score": score,
        "regime": regime,
        "bull_1h": bool(bull_1h),
        "bull_4h": bool(bull_4h),
        "bull_1d": bool(bull_1d),
        "close_series": close_series
    }


def unavailable_btc_context():
    return {
        "score": 0,
        "regime": "UNAVAILABLE",
        "bull_1h": False,
        "bull_4h": False,
        "bull_1d": False,
        "close_series": pd.Series(dtype=float)
    }


# =========================================================
# RELATIVE STRENGTH
# =========================================================

def relative_strength(df_alt, btc_series, bars=RS_BARS):
    try:
        if btc_series is None or btc_series.empty:
            return np.nan

        alt = pd.Series(
            df_alt["close"].to_numpy(),
            index=df_alt["timestamp"].to_numpy()
        )

        btc = btc_series.copy()

        alt.index = alt.index.astype(np.int64)
        btc.index = btc.index.astype(np.int64)

        common = pd.concat(
            [
                alt.rename("alt"),
                btc.rename("btc")
            ],
            axis=1,
            join="inner"
        ).dropna().sort_index()

        if len(common) < bars + 1:
            return np.nan

        latest_ts = int(common.index[-1])
        target_ts = latest_ts - bars * TF_MS["1H"]

        distances = np.abs(
            common.index.to_numpy(dtype=np.int64) -
            target_ts
        )

        pos = int(np.argmin(distances))
        previous_ts = int(common.index[pos])

        if abs(previous_ts - target_ts) > TF_MS["1H"]:
            return np.nan

        alt_now = safe_float(
            common["alt"].iloc[-1]
        )

        btc_now = safe_float(
            common["btc"].iloc[-1]
        )

        alt_prev = safe_float(
            common.loc[previous_ts, "alt"]
        )

        btc_prev = safe_float(
            common.loc[previous_ts, "btc"]
        )

        if min(
            alt_now,
            btc_now,
            alt_prev,
            btc_prev
        ) <= 0:
            return np.nan

        alt_return = alt_now / alt_prev - 1
        btc_return = btc_now / btc_prev - 1

        return float(
            (alt_return - btc_return) * 100
        )

    except Exception:
        return np.nan


# =========================================================
# DIAGNOSTICS
# =========================================================

def run_gates(diag, name, gates):
    passed = True

    for idx, (gate_name, condition) in enumerate(gates, 1):
        condition = bool(condition)

        if condition:
            diag[f"{name}.S.{gate_name}"] += 1

        passed = passed and condition

        if passed:
            diag[f"{name}.C{idx:02d}.{gate_name}"] += 1

    if passed:
        diag[f"{name}.FINAL"] += 1

    return passed


def print_diagnostic_report(diag_counts, analyzed):
    logger.info("=" * 60)
    logger.info(
        "DIAGNOSTIC REPORT | ANALYZED: %s",
        analyzed
    )
    logger.info("=" * 60)

    last_group = None

    for key in sorted(diag_counts):
        group = key.split(".")[0]

        if group != last_group:
            logger.info("")
            logger.info("[%s]", group)
            last_group = group

        logger.info(
            "%-38s : %s",
            key,
            diag_counts[key]
        )


# =========================================================
# SIGNAL ANALYSIS
# =========================================================

def analyze_signal(df_1h, df_4h, df_1d, btc):
    df_1h = add_order_block(
        add_structure(
            add_indicators(df_1h)
        )
    )

    df_4h = add_indicators(df_4h)
    df_1d = add_indicators(df_1d)

    if (
        len(df_1h) < 205 or
        len(df_4h) < 205 or
        len(df_1d) < MIN_AGE_DAYS
    ):
        bump("short_history")
        return None

    last = df_1h.iloc[-1]
    prev = df_1h.iloc[-2]

    price = safe_float(last["close"])
    high_now = safe_float(last["high"])
    low_now = safe_float(last["low"])

    if price <= 0:
        bump("bad_price")
        return None

    rsi_value = safe_float(last["rsi"])
    rvol = safe_float(last["rvol"])

    if (
        safe_float(last["volume"]) <= 0 or
        rvol <= 0.05
    ):
        bump("volume_zero")
        return None

    adx_value = safe_float(last["adx"])
    plus_di = safe_float(last["plus_di"])
    minus_di = safe_float(last["minus_di"])

    di_bullish = plus_di > minus_di

    close_pos = safe_float(
        last["close_position"],
        0.5
    )

    atr_value = safe_float(last["atr"])

    ema20 = safe_float(last["ema20"])
    ema50 = safe_float(last["ema50"])
    ema200 = safe_float(last["ema200"])

    bullish = safe_bool(last["bullish"])

    htf_bull_1h = price > ema200

    bull_1h = bool(htf_bull_1h)

    bull_4h = bool(
        safe_float(df_4h["close"].iloc[-1]) >
        safe_float(df_4h["ema50"].iloc[-1])
    )

    bull_1d = bool(
        safe_float(df_1d["close"].iloc[-1]) >
        safe_float(df_1d["ema50"].iloc[-1])
    )

    # Weekly status is display-only.
    # It is calculated from completed daily candles.
    # It does not affect signals or strength.

    bull_1w = calculate_weekly_display_status(
        df_1d
    )

    htf_score = (
        int(bull_1h) +
        int(bull_4h) +
        int(bull_1d)
    )

    btc_score = int(btc.get("score", 0))

    rs = relative_strength(
        df_1h,
        btc.get("close_series"),
        RS_BARS
    )

    rs_strong = bool(
        np.isfinite(rs) and rs >= RS_MIN
    )

    early_btc_ok = True
    strong_btc_ok = True

    # -----------------------------------------------------
    # STRUCTURE + METRICS
    # -----------------------------------------------------

    recent_sweep = safe_bool(last["recent_sweep"])
    recent_hl = safe_bool(last["recent_higher_low"])
    recent_bos = safe_bool(last["recent_bos"])
    bos_now = safe_bool(last["bos"])
    ob_retest = safe_bool(last["ob_retest"])

    recent_compression = safe_bool(
        last["recent_compression"]
    )

    last_sweep_idx = int(
        safe_float(last["last_sweep_idx"], -1)
    )

    sweep_low_val = safe_float(
        last["sweep_low"],
        np.nan
    )

    last_idx = len(df_1h) - 1

    if (
        last_sweep_idx >= 0 and
        np.isfinite(sweep_low_val) and
        sweep_low_val > 0
    ):
        sweep_age = last_idx - last_sweep_idx
        sweep_age_str = f"{sweep_age} bars ago"

        sweep_depth_pct = (
            (price - sweep_low_val) /
            sweep_low_val
        ) * 100.0

    else:
        sweep_age = -1
        sweep_age_str = "None"
        sweep_depth_pct = np.nan

    support = safe_float(last["support"])

    dist_to_support_pct = (
        ((price - support) / support) * 100.0
        if support > 0 else np.nan
    )

    dist_to_ema200_pct = (
        ((price - ema200) / ema200) * 100.0
        if ema200 > 0 else np.nan
    )

    (
        res_status,
        res_code,
        prev_day_high,
        weekly_high,
        monthly_high
    ) = detect_resistance_status(
        price,
        high_now,
        low_now,
        df_1d
    )

    htf_gate_early = (
        htf_bull_1h
        if (TV_PARITY_MODE or HUNT_MODE)
        else htf_score >= EARLY_MIN_HTF
    )

    htf_gate_strong = (
        htf_bull_1h
        if (TV_PARITY_MODE or HUNT_MODE)
        else htf_score >= STRONG_MIN_HTF
    )

    diag = Counter()

    # =====================================================
    # 1. EARLY SIGNAL
    # =====================================================

    structure_score = int(
        recent_sweep or
        recent_hl or
        bos_now or
        recent_bos or
        ob_retest
    )

    volume_score = int(
        rvol >= EARLY_MIN_RVOL and
        bullish and
        close_pos >= EARLY_CLOSE_POS
    )

    compression_score = int(recent_compression)

    early_score = (
        structure_score +
        volume_score +
        compression_score
    )

    early_rvol_ok = (
        rvol >= EARLY_MIN_RVOL or
        (
            rvol >= EARLY_FLOOR_RVOL and
            structure_score >= 1 and
            bullish and
            close_pos >= EARLY_CLOSE_POS
        )
    )

    ema20_reclaim = (
        price > ema20 and
        safe_float(prev["close"]) <=
        safe_float(prev["ema20"])
    )

    ema20_hold = price > ema20

    ema20_context = (
        ema20_hold or
        (
            ema20_reclaim and
            structure_score >= 1 and
            bullish
        )
    )

    ema50_context = (
        True
        if (TV_PARITY_MODE or HUNT_MODE)
        else (
            price > ema50 or
            (
                ema20_hold and
                (
                    recent_sweep or
                    recent_hl or
                    recent_bos
                ) and
                recent_compression
            )
        )
    )

    ema200_context = (
        True
        if (TV_PARITY_MODE or HUNT_MODE)
        else (
            price > ema200 or
            (
                ema20_hold and
                structure_score >= 1 and
                volume_score == 1 and
                bullish and
                close_pos >= EARLY_CLOSE_POS
            )
        )
    )

    early_signal = run_gates(
        diag,
        "EARLY",
        [
            ("RVOL", early_rvol_ok),
            ("ADX", adx_value >= EARLY_MIN_ADX),
            ("RSI", 40 <= rsi_value <= 78),
            ("EMA20_CONTEXT", ema20_context),
            ("EMA50_CONTEXT", ema50_context),
            ("EMA200_CONTEXT", ema200_context),
            ("BULLISH", bullish),
            ("CLOSEPOS", close_pos >= EARLY_CLOSE_POS),
            ("SCORE", early_score >= EARLY_MIN_SCORE),
            ("HTF", htf_gate_early),
            ("BTC_SOFT", early_btc_ok)
        ]
    )

    # =====================================================
    # 2. EARLY_2
    # =====================================================

    ob_top = safe_float(
        last["ob_top"],
        np.nan
    )

    ob_bottom = safe_float(
        last["ob_bottom"],
        np.nan
    )

    ob_zone_hit = bool(
        np.isfinite(ob_top) and
        np.isfinite(ob_bottom) and
        low_now <= ob_top and
        price >= ob_bottom
    )

    early2_struct_ok = bool(
        recent_sweep or
        recent_hl or
        ob_zone_hit or
        ob_retest
    )

    early2_signal = run_gates(
        diag,
        "EARLY2",
        [
            ("STRUCT", early2_struct_ok),
            ("RSI", 45 <= rsi_value <= 78),
            ("RVOL", rvol >= EARLY2_MIN_RVOL),
            ("BULLISH", bullish),
            ("CLOSEPOS", close_pos >= EARLY2_CLOSE_POS),
            ("HTF", htf_gate_early),
            ("BTC_SOFT", early_btc_ok)
        ]
    )

    # =====================================================
    # 3. BOS BUY
    # =====================================================

    bos_signal = run_gates(
        diag,
        "BOS",
        [
            ("STRUCTURE", recent_sweep or recent_hl),
            ("BREAK", bos_now),
            ("BULLISH", bullish),
            (
                "DI",
                True
                if (TV_PARITY_MODE or HUNT_MODE)
                else di_bullish
            ),
            ("HTF", htf_gate_strong),
            ("BTC_SOFT", strong_btc_ok)
        ]
    )

    # =====================================================
    # 4. PUMP SIGNAL
    # =====================================================

    pump_signal = run_gates(
        diag,
        "PUMP",
        [
            ("BOS", bos_now),
            ("RSI", 45 <= rsi_value <= PUMP_RSI_MAX),
            ("RVOL", rvol >= PUMP_MIN_RVOL),
            ("BULLISH", bullish if HUNT_MODE else True),
            (
                "DI",
                True
                if (TV_PARITY_MODE or HUNT_MODE)
                else di_bullish
            ),
            ("HTF", htf_gate_strong),
            ("BTC_SOFT", strong_btc_ok)
        ]
    )

    # =====================================================
    # 5. HUNTER SIGNAL
    # =====================================================

    comp_prev = (
        df_1h["compression"]
        .iloc[:-1]
        .to_numpy(dtype=bool)
    )

    true_indices = np.flatnonzero(comp_prev)

    if len(true_indices) > 0:
        bars_since_squeeze = int(
            (len(comp_prev) - 1) -
            true_indices[-1]
        )

        squeeze_recent = (
            bars_since_squeeze < HUNTER_SQUEEZE_BARS
        )

    else:
        bars_since_squeeze = -1
        squeeze_recent = False

    near_support_ok = bool(
        np.isfinite(dist_to_support_pct) and
        dist_to_support_pct <= HUNTER_MAX_DIST
    )

    prev_atr = safe_float(
        prev["atr"],
        atr_value
    )

    body = (
        price -
        safe_float(last["open"])
    )

    body_atr_mult = (
        body / prev_atr
        if prev_atr > 0 else 0.0
    )

    explosive = bool(
        prev_atr > 0 and
        body >= prev_atr * HUNTER_BODY_ATR and
        close_pos >= HUNTER_CLOSE_POS
    )

    range_high_10 = safe_float(
        df_1h["high"]
        .iloc[-HUNTER_RANGE_LOOKBACK - 1:-1]
        .max()
    )

    range_break = bool(
        np.isfinite(range_high_10) and
        price > range_high_10
    )

    hunter_structure = bool(
        bos_now or range_break
    )

    low_ref = safe_float(
        df_1h["low"].iloc[-25:-1].min()
    )

    prev_close = safe_float(prev["close"])

    rise_before = (
        ((prev_close - low_ref) / low_ref) * 100.0
        if low_ref > 0 else 0.0
    )

    not_pumped_ok = (
        rise_before <= HUNTER_MAX_RISE
    )

    hunter_trend_ok = (
        True
        if not HUNTER_NEED_TREND
        else htf_bull_1h
    )

    hunter_signal = run_gates(
        diag,
        "HUNTER",
        [
            ("SQUEEZE", squeeze_recent),
            ("SUPPORT", near_support_ok),
            ("EXPLOSIVE", explosive),
            ("RVOL", rvol >= HUNTER_VOL_MULT),
            ("STRUCTURE", hunter_structure),
            ("RISE", not_pumped_ok),
            ("TREND", hunter_trend_ok),
            ("BTC_SOFT", strong_btc_ok)
        ]
    )

    # =====================================================
    # 6. RANGE BREAK
    # =====================================================

    range_high = safe_float(
        df_1h["high"]
        .iloc[-RANGE_LOOKBACK - 1:-1]
        .max()
    )

    range_break_signal_cond = (
        np.isfinite(range_high) and
        price > range_high and
        prev_close <= range_high
    )

    range_signal = run_gates(
        diag,
        "RANGE",
        [
            ("BREAK", range_break_signal_cond),
            ("RVOL", rvol >= RANGE_MIN_RVOL),
            ("BULLISH", bullish),
            ("CLOSEPOS", close_pos >= 0.60),
            ("RSI", 45 <= rsi_value <= 78),
            ("DI", di_bullish),
            ("HTF", htf_gate_strong),
            ("BTC_SOFT", strong_btc_ok)
        ]
    )

    # =====================================================
    # 7. BO - WEEKLY / MONTHLY BREAKOUT
    # =====================================================

    weekly_break = (
        np.isfinite(weekly_high) and
        price > weekly_high and
        prev_close <= weekly_high
    )

    monthly_break = (
        np.isfinite(monthly_high) and
        price > monthly_high and
        prev_close <= monthly_high
    )

    bo_signal = run_gates(
        diag,
        "BO",
        [
            ("BREAK", weekly_break or monthly_break),
            ("RVOL", rvol > BO_MIN_RVOL),
            ("BULLISH", bullish),
            (
                "DI",
                True
                if (TV_PARITY_MODE or HUNT_MODE)
                else di_bullish
            ),
            ("HTF", htf_gate_strong),
            ("BTC_SOFT", strong_btc_ok)
        ]
    )

    # =====================================================
    # SIGNAL LIST
    # =====================================================

    signals = []

    if early_signal:
        signals.append("EARLY")

    if early2_signal:
        signals.append("EARLY_2")

    if bos_signal:
        signals.append("BOS BUY")

    if pump_signal:
        signals.append("PUMP")

    if hunter_signal:
        signals.append("HUNTER")

    if range_signal:
        signals.append("RANGE BREAK")

    if bo_signal:
        signals.append("BO")

    if early_signal and early_score >= 3 and rvol >= 1.20:
        early_grade = "EARLY ⚡"
    elif early_signal:
        early_grade = "EARLY E"
    else:
        early_grade = ""

    # =====================================================
    # TRADE LEVELS
    # =====================================================

    max_risk = price * MAX_SL_PCT

    risk = (
        min(atr_value * SL_ATR_MULT, max_risk)
        if atr_value > 0 else max_risk
    )

    stop_loss = price - risk
    target_1 = price + risk * TP1_R
    target_2 = price + risk * TP2_R

    return {
        "price": price,
        "candle_ts": int(last["timestamp"]),
        "rsi": rsi_value,
        "rvol": rvol,
        "adx": adx_value,
        "plus_di": plus_di,
        "minus_di": minus_di,
        "di_bullish": di_bullish,
        "htf_bull_1h": htf_bull_1h,
        "bull_1h": bull_1h,
        "bull_4h": bull_4h,
        "bull_1d": bull_1d,
        "bull_1w": bull_1w,
        "htf_score": htf_score,
        "btc_score": btc_score,
        "btc_regime": btc.get("regime", "UNAVAILABLE"),
        "btc_1h": btc.get("bull_1h", False),
        "btc_4h": btc.get("bull_4h", False),
        "btc_1d": btc.get("bull_1d", False),
        "rs": rs,
        "rs_strong": rs_strong,
        "early_score": early_score,
        "early_grade": early_grade,
        "signals": signals,
        "strength": 0,
        "stop_loss": stop_loss,
        "target_1": target_1,
        "target_2": target_2,
        "prev_day_high": prev_day_high,
        "weekly_high": weekly_high,
        "monthly_high": monthly_high,
        "res_status": res_status,
        "res_code": res_code,
        "dist_to_support_pct": dist_to_support_pct,
        "dist_to_ema200_pct": dist_to_ema200_pct,
        "sweep_age": sweep_age,
        "sweep_age_str": sweep_age_str,
        "sweep_depth_pct": sweep_depth_pct,
        "bars_since_squeeze": bars_since_squeeze,
        "body_atr_mult": body_atr_mult,
        "bos_now": bos_now,
        "range_break": range_break,
        "support_dist": (
            dist_to_support_pct
            if np.isfinite(dist_to_support_pct)
            else 999.0
        ),
        "rise_before": rise_before,
        "diag": diag
    }


# =========================================================
# STRENGTH
# =========================================================

def calculate_signal_strength(result):
    weights = {
        "EARLY": 15,
        "EARLY_2": 15,
        "BOS BUY": 20,
        "PUMP": 25,
        "HUNTER": 25,
        "RANGE BREAK": 20,
        "BO": 15
    }

    signals = result["signals"]

    score = sum(
        weights.get(s, 0)
        for s in signals
    )

    rvol = safe_float(result["rvol"])
    adx = safe_float(result["adx"])

    if rvol >= 2.0:
        score += 12
    elif rvol >= 1.5:
        score += 8
    elif rvol >= 1.2:
        score += 5
    elif rvol >= 1.0:
        score += 3

    if adx >= 30:
        score += 6
    elif adx >= 25:
        score += 4
    elif adx >= 20:
        score += 2

    score += int(result["htf_score"]) * 3

    btc_score = int(result["btc_score"])
    btc_regime = result["btc_regime"]

    if btc_regime == "UNAVAILABLE":
        btc_adjustment = 0
    elif btc_score >= 3:
        btc_adjustment = BTC_BULLISH_BONUS_3
    elif btc_score == 2:
        btc_adjustment = BTC_BULLISH_BONUS_2
    elif btc_score == 1:
        btc_adjustment = BTC_NEUTRAL_BONUS_1
    else:
        btc_adjustment = BTC_BEARISH_PENALTY

    score += btc_adjustment

    if result["rs_strong"]:
        score += RS_BONUS

        if btc_score <= 1 and btc_regime != "UNAVAILABLE":
            score += RS_BEARISH_BTC_EXTRA_BONUS

    if result["early_score"] >= 3:
        score += 4

    if result["di_bullish"]:
        score += 4

    if "HUNTER" in signals:
        score += 5

    if "PUMP" in signals:
        score += 4

    return max(
        0,
        min(100, int(score))
    )


# =========================================================
# TELEGRAM FORMAT
# =========================================================

def format_price(value):
    value = safe_float(value)

    if value <= 0:
        return "N/A"

    if value >= 1000:
        return f"{value:,.2f}"

    if value >= 1:
        return f"{value:.5f}".rstrip("0").rstrip(".")

    return f"{value:.10f}".rstrip("0").rstrip(".")


def format_volume(value):
    value = safe_float(value)

    if value >= 1_000_000_000:
        return f"${value / 1_000_000_000:.2f}B"

    if value >= 1_000_000:
        return f"${value / 1_000_000:.2f}M"

    if value >= 1_000:
        return f"${value / 1_000:.2f}K"

    return f"${value:,.2f}"


SIGNAL_EMOJI = {
    "EARLY": "🟢",
    "EARLY_2": "⚡",
    "BOS BUY": "🚀",
    "PUMP": "🔥",
    "HUNTER": "🏹",
    "RANGE BREAK": "📈",
    "BO": "💥"
}


def format_candle_line(result):
    close_ms = result.get("candle_close_ms")

    if not close_ms:
        return None

    lag_min = (utc_now_ms() - int(close_ms)) / 60000.0

    return (
        f"🕒 <b>Candle close:</b> {format_ref_time(close_ms)}"
        f"  (lag {lag_min:.1f}m)"
    )


# --- برچسب‌های کیفیت و نمایش ستاره/خطر در تلگرام (فقط نمایش و ثبت؛ هیچ سیگنالی حذف نمی‌شود) ---
TAG_HIGH_QUALITY = "HQ"
TAG_RSI_HIGH = "RSI75"
TAG_WEAK_EARLY = "WEAK_EARLY"
TAG_LOW_VOL = "LOWVOL"
TAG_STAR2 = "STAR2"
TAG_FIRST = "FIRST"

STRONG_SIGNALS = {"PUMP", "HUNTER", "BOS BUY", "RANGE BREAK", "BO"}

TAG_LABELS = {
    TAG_STAR2: "⭐⭐ ستارهٔ ویژه (حجم ≥ 2x، RSI ≤ 75، سیگنال قوی، قدرت ≥ 60)",
    TAG_FIRST: "🆕 اولین سیگنال این ارز در ۲۴ ساعت",
    TAG_HIGH_QUALITY: "⭐ کیفیت بالا (حجم ≥ 2x و RSI ≤ 75)",
    TAG_RSI_HIGH: "⚠️ RSI بالای ۷۵",
    TAG_WEAK_EARLY: "🔸 EARLY ضعیف (فقط EARLY، حجم کم)",
    TAG_LOW_VOL: "🔻 حجم خیلی کم (زیر 0.8x)",
}


def compute_tags(result):
    signals = set(result.get("signals") or [])
    rvol = safe_float(result.get("rvol"))
    rsi = safe_float(result.get("rsi"))
    strength = safe_float(result.get("strength"))

    tags = []

    is_hq = rvol >= 2.0 and 0 < rsi <= 75

    if is_hq:
        tags.append(TAG_HIGH_QUALITY)

    if (
        is_hq
        and signals & STRONG_SIGNALS
        and strength >= 60
    ):
        tags.append(TAG_STAR2)

    if "history_24h" in result and not result.get("history_24h"):
        tags.append(TAG_FIRST)

    if rsi > 75:
        tags.append(TAG_RSI_HIGH)

    only_early = bool(signals) and signals.issubset(
        {"EARLY", "EARLY_2"}
    )

    if only_early and rvol < 1.5 and strength < 80:
        tags.append(TAG_WEAK_EARLY)

    if 0 < rvol < 0.8:
        tags.append(TAG_LOW_VOL)

    return tags


def build_telegram_stars_and_risk_lines(result):
    """فقط برای نمایش بصری ستاره و هشدار خطر در پیام تلگرام؛ هیچ سیگنالی را حذف نمی‌کند."""
    signals = set(result.get("signals") or [])
    strength = int(safe_float(result.get("strength")))
    rsi = safe_float(result.get("rsi"))
    rvol = safe_float(result.get("rvol"))
    adx = safe_float(result.get("adx"))
    htf_score = int(safe_float(result.get("htf_score")))
    dist_support = safe_float(result.get("dist_to_support_pct"), np.nan)
    res_status = str(result.get("res_status") or "NO")

    risk_reasons = []

    if rsi > 75:
        risk_reasons.append(f"RSI بالا ({rsi:.1f})")

    if 0 < rvol < 0.8:
        risk_reasons.append(f"حجم پایین ({rvol:.2f}x)")

    if res_status in ("Week", "Month", "Year"):
        res_fa = {"Week": "هفتگی", "Month": "ماهانه", "Year": "سالانه"}.get(res_status, res_status)
        risk_reasons.append(f"مقاومت {res_fa}")

    if np.isfinite(dist_support) and dist_support >= 18.0:
        risk_reasons.append(f"فاصله زیاد تا حمایت ({dist_support:.1f}%)")

    if htf_score == 0 and adx < 20 and not (signals & {"HUNTER", "PUMP"}):
        risk_reasons.append(f"روند بالاتر ضعیف و ADX پایین ({adx:.1f})")

    has_strong_signal = bool(signals & STRONG_SIGNALS)

    if (
        strength >= 70
        and has_strong_signal
        and rvol >= 1.5
        and rsi <= 72
        and len(risk_reasons) == 0
    ):
        star_line = "⭐⭐⭐ <b>وضعیت: سیگنال خیلی قوی</b>"
    elif (
        strength >= 50
        and (has_strong_signal or rvol >= 1.2)
        and rsi <= 75
    ):
        star_line = "⭐⭐ <b>وضعیت: سیگنال قوی</b>"
    else:
        star_line = "⭐ <b>وضعیت: سیگنال معمولی</b>"

    if risk_reasons:
        risk_line = f"⚠️ <b>وضعیت پرریسک:</b> {' | '.join(risk_reasons)}"
        return [star_line, risk_line]

    return [star_line]


def build_telegram_message(symbol, result):
    signals = result["signals"]
    strength = int(result["strength"])

    # --- بخش سیگنال‌ها ---
    signal_lines = []
    for signal in signals:
        if signal == "EARLY":
            label = result.get("early_grade") or "EARLY E"
        elif signal == "EARLY_2":
            label = "EARLY ⚡"
        else:
            label = signal
        signal_lines.append(
            f"{SIGNAL_EMOJI.get(signal, '🟢')} <b>{label}</b>"
        )
    signal_text = " | ".join(signal_lines)

    # --- بخش تغییر قیمت نسبت به سیگنال قبلی ---
    repeat_price_info = result.get("repeat_price_info", {})
    price_change_lines = []

    merged = {}
    order = []

    for signal in signals:
        info = repeat_price_info.get(signal, {})
        change_pct = info.get("change_pct")
        previous_price = info.get("previous_price")

        if previous_price is None or change_pct is None:
            continue

        key = (round(change_pct, 4), previous_price)

        if key not in merged:
            merged[key] = []
            order.append(key)

        merged[key].append(signal)

    for key in order:
        change_pct, previous_price = key
        emoji = (
            "🟢" if change_pct > 0
            else "🔴" if change_pct < 0
            else "⚪"
        )
        price_change_lines.append(
            f"{' + '.join(merged[key])}: {emoji} <b>{change_pct:+.2f}%</b> "
            f"(قبلی: {format_price(previous_price)})"
        )

    price_change_text = "\n".join(price_change_lines)
    if not price_change_text:
        price_change_text = "🆕 اولین سیگنال این کندل"

    # --- اطلاعات حجم و تغییر ۲۴ ساعته ---
    change = safe_float(result.get("change_24h"))
    change_emoji = "🟢" if change >= 0 else "🔴"
    volume = safe_float(result.get("volume_24h"))

    candle_line = format_candle_line(result) or ""

    rating_lines = build_telegram_stars_and_risk_lines(result)

    _tags = compute_tags(result)
    if TAG_STAR2 in _tags and TAG_HIGH_QUALITY in _tags:
        _tags.remove(TAG_HIGH_QUALITY)  # فقط ستارهٔ بالاتر نمایش داده شود
    tag_text = "\n".join(TAG_LABELS[t] for t in _tags)

    # --- سیگنال‌های ۲۴ ساعت گذشته‌ی همین ارز ---
    history = result.get("history_24h") or []

    if history:
        history_lines = []

        for item in history[:HISTORY_24H_MAX_LINES]:
            pct = item.get("change_pct")
            pct_text = ""

            if pct is not None:
                pct_emoji = (
                    "🟢" if pct > 0 else "🔴" if pct < 0 else "⚪"
                )
                pct_text = f"  → اکنون {pct_emoji} {pct:+.2f}%"

            history_lines.append(
                f"• {item['time_tehran']} | {item['signals']} | "
                f"<code>{format_price(item['price'])}</code>{pct_text}"
            )

        extra = len(history) - HISTORY_24H_MAX_LINES

        if extra > 0:
            history_lines.append(f"… و {extra} سیگنال دیگر")

        history_text = "\n".join(history_lines)

    else:
        history_text = "🆕 سیگنالی در ۲۴ ساعت گذشته نبوده"

    cat_label = INST_CATEGORY_LABELS_FA.get(
        str(INST_CATEGORY.get(symbol, "") or ""), ""
    )
    title = f"🪙 <b>{symbol}</b>" + (f"  {cat_label}" if cat_label else "")

    lines = [
        title,
        "━━━━━━━━━━━━━━━━━━",
        *rating_lines,
        signal_text,
        "",
        (
            f"💰 <b>Price:</b> <code>{format_price(result['price'])}</code>"
            f"  ({change_emoji} {change:+.2f}%)"
        ),
        (
            f"📊 <b>RSI:</b> {result['rsi']:.1f}  |  "
            f"<b>ADX:</b> {result['adx']:.1f}  |  "
            f"<b>Vol:</b> {safe_float(result.get('rvol')):.2f}x"
        ),
        f"💪 <b>Strength:</b> {strength}/100",
        *([tag_text] if tag_text else []),
        candle_line,
        "",
        (
            f"📅 <b>TF:</b> 1D {'🟢' if result['bull_1d'] else '🔴'} | "
            f"4H {'🟢' if result['bull_4h'] else '🔴'} | "
            f"1W {'🟢' if result['bull_1w'] else '🔴'}"
        ),
        "",
        "🔄 <b>Price Change:</b>",
        price_change_text,
        "",
        "🕓 <b>۲۴ ساعت گذشته:</b>",
        history_text,
        "",
        f"<i>{VERSION}</i>"
    ]

    return "\n".join(lines)


# =========================================================
# TELEGRAM SEND
# =========================================================

def send_telegram(message):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning("TELEGRAM NOT CONFIGURED")
        return False

    url = (
        "https://api.telegram.org/"
        f"bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    )

    for attempt in range(TELEGRAM_RETRIES):
        try:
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
                try:
                    data = response.json()

                    wait_time = safe_float(
                        data.get(
                            "parameters",
                            {}
                        ).get("retry_after", 2),
                        2
                    )

                except Exception:
                    wait_time = 2

                time.sleep(max(1, wait_time))
                continue

            response.raise_for_status()

            data = response.json()

            if data.get("ok", False):
                return True

            logger.error(
                "TELEGRAM API REJECTED: %s",
                data
            )

        except Exception as exc:
            logger.warning(
                "TELEGRAM ATTEMPT %s FAILED: %s",
                attempt + 1,
                exc
            )

        if attempt < TELEGRAM_RETRIES - 1:
            time.sleep(1.5 * (attempt + 1))

    return False


def send_scan_status(
    selected,
    analyzed,
    rejected,
    sent,
    failed_delivery,
    below_strength,
    duplicates,
    signal_summary,
    btc,
    elapsed
):
    summary_text = (
        ", ".join(
            f"{k}: <b>{v}</b>"
            for k, v in sorted(signal_summary.items())
        )
        if signal_summary
        else "No new signals"
    )

    with STATS_LOCK:
        reject_items = sorted(
            STATS.items(),
            key=lambda kv: kv[1],
            reverse=True
        )

    reject_text = (
        ", ".join(f"{k}: <b>{v}</b>" for k, v in reject_items)
        if reject_items else "none"
    )

    lines = [
        f"🤖 <b>{VERSION}</b> (<code>{elapsed:.1f}s</code>)",
        (
            f"🔍 Selected/Analyzed/Rejected: "
            f"<b>{selected}/{analyzed}/{rejected}</b>"
        ),
        f"📨 Sent: <b>{sent}</b>",
        (
            f"🕒 Candle: <b>{format_ref_time(SCAN_REF_MS)}</b>"
            if SCAN_REF_MS else "🕒 Candle: N/A"
        ),
        (
            f"⏱ Scan lag: <b>{SCAN_LAG_SEC / 60:.1f} min</b>"
            if SCAN_LAG_SEC is not None else "⏱ Scan lag: N/A"
        ),
        (
            f"♻️ Dup: <b>{duplicates}</b> | "
            f"⏭ Below: <b>{below_strength}</b> | "
            f"❌ Failed: <b>{failed_delivery}</b>"
        ),
        f"🚫 Rejected by: {reject_text}",
        f"₿ BTC: <b>{btc.get('regime', 'N/A')} ({btc.get('score', 0)}/3)</b>",
        f"📌 {summary_text}"
    ]

    ok = send_telegram(
        "\n".join(lines)
    )

    logger.info(
        "TELEGRAM SCAN STATUS: %s",
        "SENT" if ok else "FAILED"
    )

    return ok


# =========================================================
# CSV LOG
# =========================================================

def load_log():
    if not os.path.exists(LOG_FILE):
        return pd.DataFrame(columns=LOG_COLUMNS)

    try:
        df = pd.read_csv(
            LOG_FILE,
            dtype={
                "symbol": str,
                "signals": str,
                "status": str,
                "delivery": str
            }
        )

        for col in LOG_COLUMNS:
            if col not in df.columns:
                df[col] = (
                    "sent"
                    if col == "delivery"
                    else np.nan
                )

        df["status"] = df["status"].fillna("pending")
        df["delivery"] = df["delivery"].fillna("sent")

        return df[LOG_COLUMNS]

    except Exception as exc:
        logger.warning(
            "LOG READ ERROR: %s",
            exc
        )

        return pd.DataFrame(columns=LOG_COLUMNS)


def prune_log(df):
    if df.empty:
        return df

    logged = pd.to_datetime(
        df["logged_at"],
        errors="coerce",
        utc=True
    )

    cutoff = (
        pd.Timestamp.now(tz="UTC") -
        pd.Timedelta(days=LOG_RETENTION_DAYS)
    )

    keep = (
        logged.isna() |
        (logged >= cutoff) |
        (df["status"].astype(str) == "pending")
    )

    return df[keep]


def save_log(df):
    df = prune_log(df)
    temp_file = LOG_FILE + ".tmp"

    df[LOG_COLUMNS].to_csv(
        temp_file,
        index=False
    )

    os.replace(
        temp_file,
        LOG_FILE
    )


def load_logged_keys():
    """Keys are per SIGNAL: symbol|candle_ts|signal.
    A signal already sent for the same candle is never sent again,
    while a genuinely new signal on that candle still is."""
    df = load_log()

    if df.empty:
        return set()

    keys = set()

    for row in df.itertuples():
        if pd.isna(row.candle_ts):
            continue

        if str(getattr(row, "delivery", "sent")).lower() != "sent":
            continue

        try:
            for signal in str(row.signals).split("+"):
                keys.add(
                    make_key(
                        row.symbol,
                        row.candle_ts,
                        signal
                    )
                )

        except Exception:
            continue

    return keys


def build_log_row(symbol, result, delivery):
    return {
        "logged_at": time.strftime(
            "%Y-%m-%d %H:%M:%S",
            time.gmtime()
        ),
        "symbol": symbol,
        "candle_ts": result["candle_ts"],
        "signals": "+".join(result["signals"]),
        "price": result["price"],
        "strength": result["strength"],
        "btc_score": result["btc_score"],
        "rs": (
            round(result["rs"], 2)
            if np.isfinite(result["rs"])
            else ""
        ),
        "rvol": round(result["rvol"], 2),
        "adx": round(result["adx"], 1),
        "rsi": round(result["rsi"], 1),
        "htf": result["htf_score"],
        "stop": result["stop_loss"],
        "tp1": result["target_1"],
        "tp2": result["target_2"],
        "r1h": "",
        "r4h": "",
        "r24h": "",
        "mfe": "",
        "mae": "",
        "status": "pending",
        "delivery": delivery,
        "candle_time": pd.Timestamp(
            int(result["candle_ts"]) + TF_MS["1H"],
            unit="ms",
            tz="UTC"
        ).strftime("%Y-%m-%d %H:%M"),
        "scan_lag_s": (
            round(SCAN_LAG_SEC, 1)
            if SCAN_LAG_SEC is not None else ""
        ),
        "tag": ",".join(compute_tags(result)),
        "inst_category": inst_category_name(symbol)
    }


def upsert_log(symbol, result, delivery="sent"):
    row = build_log_row(
        symbol,
        result,
        delivery
    )

    df = load_log()

    if df.empty:
        save_log(
            pd.DataFrame(
                [row],
                columns=LOG_COLUMNS
            )
        )
        return

    candle_numeric = pd.to_numeric(
        df["candle_ts"],
        errors="coerce"
    )

    mask = (
        (df["symbol"].astype(str) == symbol) &
        (candle_numeric == int(result["candle_ts"])) &
        (df["signals"].astype(str) == row["signals"])
    )

    matches = df.index[mask]

    if len(matches):
        idx = matches[-1]

        preserve = [
            "r1h", "r4h", "r24h",
            "mfe", "mae", "status"
        ]

        for col in LOG_COLUMNS:
            if col not in preserve:
                df.at[idx, col] = row[col]

    else:
        df = pd.concat(
            [
                df,
                pd.DataFrame(
                    [row],
                    columns=LOG_COLUMNS
                )
            ],
            ignore_index=True
        )

    save_log(df)


# =========================================================
# 24H SIGNAL REPEAT COUNT
# =========================================================

def count_signal_repeats_24h(symbol, signals):
    df = load_log()

    counts = {
        signal: 0
        for signal in signals
    }

    if df.empty:
        return counts

    try:
        now = pd.Timestamp.now(tz="UTC")
        cutoff = now - pd.Timedelta(hours=24)

        logged_times = pd.to_datetime(
            df["logged_at"],
            errors="coerce",
            utc=True
        )

        recent = df[
            (df["symbol"].astype(str) == symbol) &
            (logged_times >= cutoff) &
            (logged_times <= now) &
            (
                df["delivery"].astype(str).str.lower()
                == "sent"
            )
        ].copy()

        for saved_signals in recent["signals"].dropna():
            saved_set = set(
                str(saved_signals).split("+")
            )

            for signal in signals:
                if signal in saved_set:
                    counts[signal] += 1

        return counts

    except Exception as exc:
        logger.warning(
            "24H REPEAT COUNT ERROR | %s | %s",
            symbol,
            exc
        )

        return counts


# =========================================================
# PREVIOUS SIGNAL PRICE COMPARISON
# Same symbol + same signal type
# Uses the latest previously sent record
# =========================================================

def get_signal_previous_prices(symbol, signals):
    df = load_log()

    result = {
        signal: {
            "previous_price": None,
            "change_pct": None
        }
        for signal in signals
    }

    if df.empty:
        return result

    try:
        prices = pd.to_numeric(
            df["price"],
            errors="coerce"
        )

        logged_times = pd.to_datetime(
            df["logged_at"],
            errors="coerce",
            utc=True
        )

        recent = df[
            (df["symbol"].astype(str) == symbol) &
            (
                df["delivery"].astype(str).str.lower()
                == "sent"
            )
        ].copy()

        recent["_price"] = prices.loc[
            recent.index
        ]

        recent["_logged_time"] = logged_times.loc[
            recent.index
        ]

        recent = recent[
            (recent["_price"] > 0) &
            recent["_logged_time"].notna()
        ].sort_values("_logged_time")

        for signal in signals:
            previous_rows = recent[
                recent["signals"].apply(
                    lambda value: signal in set(
                        str(value).split("+")
                    )
                )
            ]

            if previous_rows.empty:
                continue

            previous_price = safe_float(
                previous_rows["_price"].iloc[-1]
            )

            result[signal]["previous_price"] = (
                previous_price
            )

        return result

    except Exception as exc:
        logger.warning(
            "PREVIOUS SIGNAL PRICE ERROR | %s | %s",
            symbol,
            exc
        )

        return result


def calculate_repeat_price_changes(symbol, result):
    signals = result["signals"]

    previous_info = get_signal_previous_prices(
        symbol,
        signals
    )

    current_price = safe_float(
        result["price"]
    )

    for signal in signals:
        previous_price = previous_info[signal][
            "previous_price"
        ]

        if (
            previous_price is not None and
            previous_price > 0 and
            current_price > 0
        ):
            previous_info[signal]["change_pct"] = (
                (current_price - previous_price) /
                previous_price
            ) * 100.0

    return previous_info


HISTORY_24H_MAX_LINES = 8


def get_symbol_history_24h(symbol, currenth_price):
    """Signals already SENT for this symbol in the last 24h
    (read from signals_log.csv, before the current one is logged).
    Returns a list, newest first:
    {time_tehran, signals, price, change_pct}"""
    df = load_log()

    if df.empty:
        return []

    try:
        rows = df[
            (df["symbol"].astype(str) == symbol) &
            (df["delivery"].astype(str).str.lower() == "sent")
        ].copy()

        if rows.empty:
            return []

        rows["h_logged"] = pd.to_datetime(
            rows["logged_at"], errors="coerce", utc=True
        )
        rows["h_price"] = pd.to_numeric(
            rows["price"], errors="coerce"
        )
        rows["h_cts"] = pd.to_numeric(
            rows["candle_ts"], errors="coerce"
        )

        cutoff = (
            pd.Timestamp.now(tz="UTC") - pd.Timedelta(hours=24)
        )

        rows = rows[
            rows["h_logged"].notna() &
            (rows["h_logged"] >= cutoff) &
            (rows["h_price"] > 0)
        ].sort_values("h_logged", ascending=False)

        history = []

        for row in rows.itertuples():
            if pd.notna(row.h_cts):
                when = pd.Timestamp(
                    int(row.h_cts) + TF_MS["1H"],
                    unit="ms",
                    tz="UTC"
                )
            else:
                when = row.h_logged

            tehran = when + pd.Timedelta(hours=3, minutes=30)

            change_pct = None
            if currenth_price and currenth_price > 0:
                change_pct = (
                    (currenth_price - row.h_price) / row.h_price
                ) * 100.0

            history.append({
                "time_tehran": f"{tehran:%H:%M}",
                "signals": str(row.signals).replace("+", " + "),
                "price": float(row.h_price),
                "change_pct": change_pct
            })

        return history

    except Exception as exc:
        logger.warning(
            "HISTORY 24H ERROR | %s | %s",
            symbol,
            exc
        )

        return []


# =========================================================
# OUTCOME TRACKING
# =========================================================

def update_outcomes():
    df = load_log()

    if df.empty:
        return

    numeric_cols = [
        "candle_ts",
        "price",
        "r1h",
        "r4h",
        "r24h",
        "mfe",
        "mae"
    ]

    for col in numeric_cols:
        df[col] = pd.to_numeric(
            df[col],
            errors="coerce"
        )

    now = utc_now_ms()

    cache = {}
    changed = False

    for idx, row in df.iterrows():
        if row["status"] in ("done", "expired"):
            continue

        if str(row["delivery"]).lower() != "sent":
            continue

        ts = row["candle_ts"]

        if pd.isna(ts) or now < ts + TF_MS["1H"]:
            continue

        symbol = row["symbol"]

        if symbol not in cache:
            cache[symbol] = fetch_okx_candles(
                symbol,
                "1H",
                limit=100,
                enforce_minimum=False
            )

            time.sleep(0.1)

        candles = cache[symbol]

        if candles is None:
            continue

        after = (
            candles[candles["timestamp"] > ts]
            .reset_index(drop=True)
        )

        if after.empty:
            if now > ts + 100 * TF_MS["1H"]:
                df.at[idx, "status"] = "expired"
                changed = True

            continue

        expected_ts = int(ts) + TF_MS["1H"]

        if int(after["timestamp"].iloc[0]) != expected_ts:
            if now > ts + 100 * TF_MS["1H"]:
                df.at[idx, "status"] = "expired"
                changed = True

            continue

        entry = safe_float(row["price"])

        if entry <= 0:
            continue

        def ret(n):
            if len(after) >= n:
                return round(
                    (
                        after["close"].iloc[n - 1] /
                        entry - 1
                    ) * 100,
                    2
                )

            return np.nan

        if len(after) >= 1:
            df.at[idx, "r1h"] = ret(1)
            changed = True

        if len(after) >= 4:
            df.at[idx, "r4h"] = ret(4)
            changed = True

        if len(after) >= 24:
            df.at[idx, "r24h"] = ret(24)

        window = after.iloc[:24]

        df.at[idx, "mfe"] = round(
            (
                window["high"].max() /
                entry - 1
            ) * 100,
            2
        )

        df.at[idx, "mae"] = round(
            (
                window["low"].min() /
                entry - 1
            ) * 100,
            2
        )

        df.at[idx, "status"] = (
            "done"
            if len(after) >= 24
            else "pending"
        )

        changed = True

    if changed:
        save_log(df)
        logger.info("OUTCOMES UPDATED")


# =========================================================
# ANALYZE ONE SYMBOL
# =========================================================

def analyze_symbol(symbol, ticker, btc):
    try:
        df_1h = fetch_okx_candles(
            symbol,
            "1H",
            OHLC_LIMIT
        )

        df_4h = fetch_okx_candles(
            symbol,
            "4H",
            OHLC_LIMIT
        )

        df_1d = fetch_okx_candles(
            symbol,
            "1D",
            DAILY_LIMIT
        )

        # No 1W API request.
        if (
            df_1h is None or
            df_4h is None or
            df_1d is None
        ):
            bump("no_data_or_short")
            return None

        # Every timeframe must end at the shared reference time.
        # A stale or incomplete series never produces a signal.
        if not candles_fresh(df_1h, "1H", SCAN_REF_MS):
            bump("stale_1h")
            return None

        if not candles_fresh(df_4h, "4H", SCAN_REF_MS):
            bump("stale_4h")
            return None

        if not candles_fresh(df_1d, "1D", SCAN_REF_MS):
            bump("stale_1d")
            return None

        result = analyze_signal(
            df_1h,
            df_4h,
            df_1d,
            btc
        )

        if result is None:
            return None

        ticker_price = safe_float(
            ticker.get("price")
        )

        candle_price = safe_float(
            result["price"]
        )

        if ticker_price <= 0 or candle_price <= 0:
            bump("bad_ticker_price")
            return None

        gap = (
            abs(ticker_price - candle_price) /
            candle_price
        )

        if gap > PRICE_GAP_LIMIT:
            bump("price_gap")
            logger.warning(
                "PRICE GAP REJECTED | %s | %.2f%%",
                symbol,
                gap * 100
            )

            return None

        result["change_24h"] = safe_float(
            ticker.get("change_24h")
        )

        result["volume_24h"] = safe_float(
            ticker.get("volume_24h")
        )

        result["candle_close_ms"] = (
            int(result["candle_ts"]) + TF_MS["1H"]
        )

        if result["signals"]:
            result["strength"] = calculate_signal_strength(
                result
            )

        return {
            "symbol": symbol,
            "result": result
        }

    except Exception as exc:
        bump("exception")
        logger.warning(
            "ANALYZE ERROR | %s | %s",
            symbol,
            exc
        )

        return None


# =========================================================
# CANDLE CLOSE SYNC
# =========================================================

def wait_for_candle_close(max_wait=WAIT_FOR_CANDLE_SEC):
    """Return the shared reference time (close of the latest 1H candle).

    - Started a little BEFORE the hour: wait for the boundary, then for
      OKX to confirm the candle.
    - Started just AFTER the hour: poll until it is confirmed.
    - Started late (> 10 min after the hour): no waiting.
    - Not confirmed in time: fall back to the PREVIOUS closed candle,
      so a half-confirmed candle is never used.
    """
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
        logger.info(
            "CANDLE SYNC | late start: %.1f min after candle close",
            since_close / 60
        )
        return expected_close

    deadline = time.time() + extra_wait + max_wait
    confirmed = False

    while True:
        data = get_json(
            f"{OKX_BASE}/api/v5/market/candles",
            {
                "instId": BTC_INST_ID,
                "bar": "1H",
                "limit": "3"
            },
            retries=2
        )

        for row in rows_from_response(data):
            if (
                len(row) >= 9 and
                str(row[8]) == "1" and
                int(safe_float(row[0])) == expected_ts
            ):
                confirmed = True
                break

        if confirmed:
            break

        if time.time() >= deadline:
            break

        time.sleep(3)

    if not confirmed:
        bump("candle_not_confirmed")
        logger.warning(
            "CANDLE SYNC | candle not confirmed in time, "
            "falling back to the previous closed candle"
        )
        return expected_close - hour

    logger.info(
        "CANDLE SYNC | confirmed | %.1f sec after candle close",
        (utc_now_ms() - expected_close) / 1000.0
    )

    return expected_close


def format_ref_time(ms):
    utc = pd.Timestamp(int(ms), unit="ms", tz="UTC")
    tehran = utc + pd.Timedelta(hours=3, minutes=30)

    return f"{tehran:%H:%M} Tehran | {utc:%H:%M} UTC"


def write_diagnostics_csv(diag_counts, analyzed):
    try:
        run_utc = time.strftime(
            "%Y-%m-%d %H:%M:%S",
            time.gmtime()
        )

        rows = [
            {
                "run_utc": run_utc,
                "section": "RUN",
                "key": "analyzed",
                "count": analyzed
            }
        ]

        if SCAN_REF_MS:
            rows.append({
                "run_utc": run_utc,
                "section": "RUN",
                "key": "candle_close_ms",
                "count": int(SCAN_REF_MS)
            })

        if SCAN_LAG_SEC is not None:
            rows.append({
                "run_utc": run_utc,
                "section": "RUN",
                "key": "scan_lag_s",
                "count": round(SCAN_LAG_SEC, 1)
            })

        for key, value in sorted(STATS.items()):
            rows.append({
                "run_utc": run_utc,
                "section": "REJECT",
                "key": key,
                "count": value
            })

        for key, value in sorted(diag_counts.items()):
            rows.append({
                "run_utc": run_utc,
                "section": key.split(".")[0],
                "key": key,
                "count": value
            })

        pd.DataFrame(rows, dtype=object).to_csv(DIAG_FILE, index=False)

        logger.info("DIAGNOSTICS CSV WRITTEN: %s", DIAG_FILE)

    except Exception as exc:
        logger.warning("DIAGNOSTICS CSV ERROR: %s", exc)


# =========================================================
# MAIN
# =========================================================

def main():
    started = time.time()

    logger.info("=" * 65)
    logger.info(VERSION)
    logger.info("HUNT_MODE = %s", HUNT_MODE)
    logger.info("TV_PARITY_MODE = %s", TV_PARITY_MODE)
    logger.info(
        "MATCH_INDICATOR_MODE = %s",
        MATCH_INDICATOR_MODE
    )
    logger.info(
        "PRICE_GAP_LIMIT = %.2f%%",
        PRICE_GAP_LIMIT * 100
    )
    logger.info(
        "MIN STRENGTH TO SEND = %s",
        MIN_STRENGTH_TO_SEND
    )
    logger.info(
        "MIN VOLUME 24H = %s USDT",
        MIN_VOLUME_24H_USDT
    )
    logger.info("SCAN TOP = %s", SCAN_TOP)
    logger.info(
        "EXCLUDED NON-CRYPTO BASES = %s",
        len(EXCLUDED_NON_CRYPTO_BASES)
    )
    logger.info(
        "WEEKLY CANDLES = DISABLED (DISPLAY FROM DAILY)"
    )
    logger.info("=" * 65)

    global SCAN_LAG_SEC, SCAN_REF_MS

    try:
        SCAN_REF_MS = wait_for_candle_close()
    except Exception as exc:
        logger.warning("CANDLE SYNC ERROR: %s", exc)

        SCAN_REF_MS = (
            (utc_now_ms() // TF_MS["1H"]) * TF_MS["1H"]
        )

    SCAN_LAG_SEC = (utc_now_ms() - SCAN_REF_MS) / 1000.0

    logger.info(
        "REFERENCE TIME | candle close = %s | scan lag = %.1f s",
        format_ref_time(SCAN_REF_MS),
        SCAN_LAG_SEC
    )

    try:
        btc = calculate_btc_regime()

    except Exception as exc:
        logger.warning(
            "BTC DATA UNAVAILABLE | CONTINUING WITHOUT BTC: %s",
            exc
        )

        btc = unavailable_btc_context()

    try:
        update_outcomes()

    except Exception as exc:
        logger.warning(
            "OUTCOME UPDATE ERROR: %s",
            exc
        )

    symbols = get_okx_usdt_swaps()
    tickers = get_okx_tickers()

    if not symbols or not tickers:
        logger.error("NO SYMBOLS OR TICKERS")

        send_telegram(
            f"⚠️ <b>{VERSION}</b>\n"
            "Scan could not start: no symbols or tickers received."
        )

        return

    selected = select_top_symbols(
        symbols,
        tickers
    )

    if not selected:
        logger.error("NO SYMBOLS SELECTED")

        send_telegram(
            f"⚠️ <b>{VERSION}</b>\n"
            "Scan could not start: no symbols passed the volume filter."
        )

        return

    logged_keys = (
        load_logged_keys()
        if DEDUPE_BY_CANDLE
        else set()
    )

    diag_counts = Counter()
    signal_summary = Counter()

    analyzed = 0
    rejected = 0
    sent = 0
    failed_delivery = 0
    below_strength = 0
    duplicates = 0

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    ) as executor:

        futures = {
            executor.submit(
                analyze_symbol,
                symbol,
                tickers[symbol],
                btc
            ): symbol

            for symbol in selected
            if symbol in tickers
        }

        for future in as_completed(futures):
            symbol = futures[future]

            try:
                item = future.result()

                if item is None:
                    rejected += 1
                    continue

                result = item["result"]
                analyzed += 1

                diag_counts.update(
                    result["diag"]
                )

                signals = result["signals"]

                if not signals:
                    continue

                if result["strength"] < MIN_STRENGTH_TO_SEND:
                    below_strength += 1
                    continue

                # Only signals not already sent for this candle.
                if DEDUPE_BY_CANDLE:
                    new_signals = [
                        signal for signal in signals
                        if make_key(
                            symbol,
                            result["candle_ts"],
                            signal
                        ) not in logged_keys
                    ]

                    if not new_signals:
                        duplicates += 1
                        continue

                    result["all_signals"] = list(signals)
                    result["signals"] = new_signals
                    signals = new_signals

                for signal in signals:
                    signal_summary[signal] += 1

                logger.info(
                    "SIGNAL | %s | %s | STRENGTH=%s | RS=%s | BTC=%s",
                    symbol,
                    ",".join(signals),
                    result["strength"],
                    (
                        f"{result['rs']:.1f}%"
                        if np.isfinite(result["rs"])
                        else "NA"
                    ),
                    result["btc_regime"]
                )

                # Count previous successful signals before
                # current Telegram delivery and log update.

                result["repeat_24h"] = count_signal_repeats_24h(
                    symbol,
                    signals
                )

                # Compare each signal type against its latest
                # previously sent signal for this same symbol.

                result["repeat_price_info"] = (
                    calculate_repeat_price_changes(
                        symbol,
                        result
                    )
                )

                result["history_24h"] = get_symbol_history_24h(
                    symbol,
                    safe_float(result["price"])
                )

                message = build_telegram_message(
                    symbol,
                    result
                )

                delivery_ok = send_telegram(message)

                if delivery_ok:
                    upsert_log(
                        symbol,
                        result,
                        delivery="sent"
                    )

                    for signal in signals:
                        logged_keys.add(
                            make_key(
                                symbol,
                                result["candle_ts"],
                                signal
                            )
                        )

                    sent += 1

                else:
                    upsert_log(
                        symbol,
                        result,
                        delivery="failed"
                    )

                    failed_delivery += 1

                time.sleep(0.15)

            except Exception as exc:
                rejected += 1

                logger.warning(
                    "FUTURE ERROR | %s | %s",
                    symbol,
                    exc
                )

    elapsed = time.time() - started

    logger.info("")
    logger.info("=" * 65)
    logger.info("SCAN COMPLETED")
    logger.info("=" * 65)

    logger.info(
        "SELECTED: %s | ANALYZED: %s | REJECTED: %s",
        len(selected),
        analyzed,
        rejected
    )

    logger.info(
        "SENT: %s | FAILED DELIVERY: %s",
        sent,
        failed_delivery
    )

    logger.info(
        "BELOW STRENGTH: %s | DUPLICATES: %s",
        below_strength,
        duplicates
    )

    logger.info(
        "BTC: %s (%s/3)",
        btc["regime"],
        btc["score"]
    )

    logger.info("SIGNAL SUMMARY:")

    for name, count in signal_summary.items():
        logger.info(
            "%-15s : %s",
            name,
            count
        )

    logger.info("REJECTION REASONS: %s", dict(STATS))

    print_diagnostic_report(
        diag_counts,
        analyzed
    )

    write_diagnostics_csv(
        diag_counts,
        analyzed
    )

    send_scan_status(
        selected=len(selected),
        analyzed=analyzed,
        rejected=rejected,
        sent=sent,
        failed_delivery=failed_delivery,
        below_strength=below_strength,
        duplicates=duplicates,
        signal_summary=signal_summary,
        btc=btc,
        elapsed=elapsed
    )

    logger.info(
        "TOTAL TIME: %.1f seconds",
        elapsed
    )


if __name__ == "__main__":
    main()
