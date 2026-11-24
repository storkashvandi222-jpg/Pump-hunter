import os
import time
import json
import logging
import threading
import requests
import numpy as np
import pandas as pd

from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================================================
# PUMP HUNTER OKX PRO V25.2
# OKX USDT PERPETUAL | LONG ONLY
# CLOSED 1H + 4H + 1D
#
# V25.2:
# - Forced diagnostic scan for OPG-USDT-SWAP
# - OPG bypasses volume ranking only
# - Original signal logic and thresholds preserved
# - Detailed rejection reasons in diagnostics.csv
# - Gate-by-gate diagnostic results
# - Diagnostic-only signals are never sent to Telegram
# =========================================================

VERSION = "PUMP HUNTER OKX PRO V25.2"
OKX_BASE = "https://www.okx.com"

MATCH_INDICATOR_MODE = (
    os.getenv("MATCH_INDICATOR_MODE", "0").strip() == "1"
)

# =========================================================
# DIAGNOSTIC SETTINGS
# =========================================================

DIAG_SYMBOLS_RAW = os.getenv(
    "DIAG_SYMBOLS", "OPG-USDT-SWAP"
)

def normalize_symbol(symbol):
    symbol = str(symbol).strip().upper()

    if not symbol:
        return ""

    if symbol.endswith("-USDT-SWAP"):
        return symbol

    if symbol.endswith("-USDT"):
        return symbol + "-SWAP"

    if "-" not in symbol:
        return symbol + "-USDT-SWAP"

    return symbol


DIAG_SYMBOLS = {
    normalize_symbol(s)
    for s in DIAG_SYMBOLS_RAW.split(",")
    if normalize_symbol(s)
}

DIAGNOSTICS_FILE = os.getenv(
    "DIAGNOSTICS_FILE", "diagnostics.csv"
)

DIAG_COLUMNS = [
    "timestamp",
    "symbol",
    "stage",
    "reason",
    "selected",
    "diagnostic_only",
    "volume_24h",
    "candle_ts",
    "price",
    "ticker_price",
    "price_gap_pct",
    "volume",
    "rvol",
    "rsi",
    "adx",
    "plus_di",
    "minus_di",
    "di_bullish",
    "htf_score",
    "btc_score",
    "btc_regime",
    "rs",
    "early_score",
    "signals",
    "strength",
    "gate_results"
]

_DIAG_LOCAL = threading.local()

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
    os.getenv("PRICE_GAP_LIMIT", "0.035")
)

MIN_VOLUME_24H_USDT = float(
    os.getenv(
        "MIN_VOLUME_24H_USDT",
        "0" if MATCH_INDICATOR_MODE else "3000000"
    )
)

# =========================================================
# BLOCKLIST
# =========================================================

DEFAULT_BLOCKLIST = (
    "NG,AAPL,MRNA,SQQQ,UVXY,SOXL,SOXS,"
    "SPY,QQQ,FLNC,ANTHROPIC,INTW,SKUU,MUU"
)

BLOCKLIST = {
    s.strip().upper()
    for s in os.getenv(
        "SYMBOL_BLOCKLIST", DEFAULT_BLOCKLIST
    ).split(",")
    if s.strip()
}

# =========================================================
# STRUCTURE SETTINGS
# =========================================================

SUPPORT_LENGTH = 30
PIVOT_LENGTH = 5

SWEEP_LOOKBACK = 20
SWEEP_BARS = 10
RECENT_HL_BARS = 10
RECENT_BOS_BARS = 10
RECENT_COMPRESSION_BARS = 5

# =========================================================
# SIGNAL THRESHOLDS
# =========================================================

EARLY_MIN_RVOL = 1.20
EARLY_FLOOR_RVOL = 0.85
EARLY_CLOSE_POS = 0.60
EARLY_MIN_SCORE = 2

PUMP_MIN_RVOL = 1.30

RANGE_LOOKBACK = 20
RANGE_MIN_RVOL = 1.50
BO_MIN_RVOL = 1.50

HUNTER_VOL_MULT = 2.5
HUNTER_BODY_ATR = 1.5
HUNTER_MAX_DIST = 5.0
HUNTER_MAX_RISE = 10.0
HUNTER_CLOSE_POS = 0.70
HUNTER_RANGE_LOOKBACK = 10
HUNTER_SQUEEZE_BARS = 10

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

SL_ATR_MULT = 1.5
MAX_SL_PCT = 0.08

TP1_R = 1.5
TP2_R = 3.0

# =========================================================
# MODE SETTINGS
# =========================================================

if MATCH_INDICATOR_MODE:
    EARLY_MIN_ADX = 0
    EARLY_MIN_HTF = 1
    STRONG_MIN_HTF = 1
    MIN_STRENGTH_TO_SEND = 0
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
    "status", "delivery"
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
    "User-Agent": "PumpHunterOKX/25.2",
    "Accept": "application/json"
})

TF_MS = {
    "1H": 3_600_000,
    "4H": 14_400_000,
    "1D": 86_400_000
}

# =========================================================
# HELPERS
# =========================================================

def get_json(
    url,
    params=None,
    timeout=REQUEST_TIMEOUT,
    retries=3
):
    for attempt in range(retries):
        try:
            response = SESSION.get(
                url,
                params=params,
                timeout=timeout
            )

            if response.status_code == 429:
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


def is_blocked(symbol):
    if not BLOCKLIST:
        return False

    base = symbol.replace(
        "-USDT-SWAP", ""
    ).upper()

    return base in BLOCKLIST


# =========================================================
# DIAGNOSTIC HELPERS
# =========================================================

def diagnostic_row(
    symbol,
    stage,
    reason,
    selected=False,
    diagnostic_only=False,
    ticker=None,
    result=None,
    gate_results=None
):
    ticker = ticker or {}
    result = result or {}

    rs = result.get("rs", np.nan)

    if not isinstance(rs, (int, float, np.number)):
        rs = np.nan

    if not np.isfinite(rs):
        rs = ""

    gates = gate_results or result.get(
        "gate_results", {}
    )

    row = {
        "timestamp": time.strftime(
            "%Y-%m-%d %H:%M:%S",
            time.gmtime()
        ),
        "symbol": symbol,
        "stage": stage,
        "reason": reason,
        "selected": bool(selected),
        "diagnostic_only": bool(diagnostic_only),
        "volume_24h": ticker.get("volume_24h", ""),
        "candle_ts": result.get("candle_ts", ""),
        "price": result.get("price", ""),
        "ticker_price": ticker.get("price", ""),
        "price_gap_pct": result.get("price_gap_pct", ""),
        "volume": result.get("volume", ""),
        "rvol": result.get("rvol", ""),
        "rsi": result.get("rsi", ""),
        "adx": result.get("adx", ""),
        "plus_di": result.get("plus_di", ""),
        "minus_di": result.get("minus_di", ""),
        "di_bullish": result.get("di_bullish", ""),
        "htf_score": result.get("htf_score", ""),
        "btc_score": result.get("btc_score", ""),
        "btc_regime": result.get("btc_regime", ""),
        "rs": rs,
        "early_score": result.get("early_score", ""),
        "signals": "+".join(
            result.get("signals", [])
        ),
        "strength": result.get("strength", ""),
        "gate_results": json.dumps(
            gates,
            ensure_ascii=False,
            sort_keys=True,
            default=str
        )
    }

    return row


def write_diagnostics(rows):
    if not rows:
        return

    try:
        df = pd.DataFrame(
            rows,
            columns=DIAG_COLUMNS
        )

        file_exists = (
            os.path.exists(DIAGNOSTICS_FILE) and
            os.path.getsize(DIAGNOSTICS_FILE) > 0
        )

        df.to_csv(
            DIAGNOSTICS_FILE,
            mode="a",
            header=not file_exists,
            index=False
        )

        logger.info(
            "DIAGNOSTICS SAVED | %s rows | %s",
            len(rows),
            DIAGNOSTICS_FILE
        )

    except Exception as exc:
        logger.error(
            "DIAGNOSTICS WRITE ERROR | %s",
            exc
        )


# =========================================================
# OKX MARKET DATA
# =========================================================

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
            item.get("state") == "live"
        ):
            symbols.append(inst_id)

    logger.info(
        "ACTIVE USDT SWAPS: %s",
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

        if not inst_id.endswith("-USDT-SWAP"):
            continue

        price = safe_float(item.get("last"))
        volume_base = safe_float(
            item.get("volCcy24h")
        )

        if price <= 0:
            continue

        result[inst_id] = {
            "price": price,
            "volume_24h": volume_base * price
        }

    logger.info(
        "OKX TICKERS: %s",
        len(result)
    )

    return result


def select_top_symbols(symbols, tickers):
    candidates = []
    blocked_count = 0

    for symbol in symbols:
        if is_blocked(symbol):
            blocked_count += 1
            continue

        ticker = tickers.get(symbol)

        if not ticker:
            continue

        volume = ticker["volume_24h"]

        if volume < MIN_VOLUME_24H_USDT:
            continue

        candidates.append((symbol, volume))

    if blocked_count:
        logger.info(
            "BLOCKLIST SKIPPED: %s symbols",
            blocked_count
        )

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
            "bar": timeframe,
            "limit": str(limit)
        }
    )

    rows = rows_from_response(data)

    if not rows:
        return None

    now = utc_now_ms()
    duration = TF_MS[timeframe]
    parsed = []

    for row in rows:
        if len(row) < 9:
            continue

        timestamp = safe_float(row[0])

        if timestamp <= 0:
            continue

        # Only confirmed and fully closed candles.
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
                previous +
                (current - previous) / length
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

    rs = (
        avg_gain /
        avg_loss.replace(0, np.nan)
    )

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
            (
                df["high"] - previous_close
            ).abs(),
            (
                df["low"] - previous_close
            ).abs()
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
        df, length
    ).replace(0, np.nan)

    plus_smoothed = rma(
        plus_dm, length
    )

    minus_smoothed = rma(
        minus_dm, length
    )

    plus_di = (
        100 * plus_smoothed / atr_value
    )

    minus_di = (
        100 * minus_smoothed / atr_value
    )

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

    df["rsi"] = calculate_rsi(
        close, 14
    )

    df["atr"] = calculate_atr(
        df, 14
    )

    adx, plus_di, minus_di = calculate_dmi(
        df, 14
    )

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
# MARKET STRUCTURE
# =========================================================

def add_structure(df):
    df = df.copy()

    n = len(df)
    length = PIVOT_LENGTH
    window = 2 * length + 1

    high = df["high"].to_numpy()
    low = df["low"].to_numpy()

    roll_max = (
        df["high"]
        .rolling(window)
        .max()
        .to_numpy()
    )

    roll_min = (
        df["low"]
        .rolling(window)
        .min()
        .to_numpy()
    )

    last_ph = np.full(n, np.nan)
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

    lph = pd.Series(
        last_ph,
        index=df.index
    )

    known_resistance = lph.shift(1)
    previous_resistance = known_resistance.shift(1)

    df["bos"] = (
        (df["close"] > known_resistance) &
        (
            df["close"].shift(1) <=
            previous_resistance
        )
    ).fillna(False)

    df["higher_low"] = hl_event

    ref_low = (
        df["low"].shift(1)
        .rolling(SWEEP_LOOKBACK)
        .min()
    )

    df["sweep"] = (
        (df["low"] < ref_low) &
        (df["close"] > ref_low) &
        (df["close"] > df["open"])
    ).fillna(False)

    def recent(column, bars):
        return (
            df[column].astype(float)
            .rolling(bars, min_periods=1)
            .max()
            .fillna(0)
            .astype(bool)
        )

    df["recent_sweep"] = recent(
        "sweep", SWEEP_BARS
    )

    df["recent_higher_low"] = recent(
        "higher_low", RECENT_HL_BARS
    )

    df["recent_bos"] = recent(
        "bos", RECENT_BOS_BARS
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

        if (
            bos[i] and
            atr[i] > 0 and
            vol_ma[i] > 0
        ):
            strong = (
                c[i] > o[i] and
                (c[i] - o[i]) >= 0.5 * atr[i]
            )

            volume_ok = (
                vol[i] >= 1.2 * vol_ma[i]
            )

            if strong and volume_ok:
                for k in range(1, 11):
                    if (
                        i - k >= 0 and
                        c[i - k] < o[i - k]
                    ):
                        zone_lo = l[i - k]
                        zone_hi = o[i - k]
                        zone_i = i
                        created = True
                        break

        if created:
            continue

        if (
            np.isfinite(zone_lo) and
            0 < i - zone_i <= 50
        ):
            if (
                l[i] <= zone_hi and
                c[i] >= zone_lo
            ):
                retest[i] = True

    df["ob_retest_raw"] = retest

    df["ob_retest"] = (
        df["ob_retest_raw"].astype(float)
        .rolling(3, min_periods=1)
        .max()
        .fillna(0)
        .astype(bool)
    )

    return df


# =========================================================
# PERIOD HIGH
# =========================================================

def previous_period_high(df_1d, rule="W"):
    if df_1d is None or len(df_1d) < 10:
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

        now = pd.Timestamp.now(tz="UTC")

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
        # =========================================================
# BTC REGIME
# =========================================================

def calculate_btc_regime():
    df_1h = fetch_okx_candles(
        BTC_INST_ID, "1H", 230, False
    )

    df_4h = fetch_okx_candles(
        BTC_INST_ID, "4H", 230, False
    )

    df_1d = fetch_okx_candles(
        BTC_INST_ID, "1D", 70, False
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

def relative_strength(
    df_alt,
    btc_series,
    bars=RS_BARS
):
    try:
        if (
            btc_series is None or
            btc_series.empty
        ):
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

        target_ts = (
            latest_ts -
            bars * TF_MS["1H"]
        )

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
# DIAGNOSTICS / GATE TRACKING
# =========================================================

def run_gates(
    diag,
    name,
    gates,
    gate_results=None
):
    passed = True

    for idx, (gate_name, condition) in enumerate(
        gates, 1
    ):
        condition = bool(condition)

        if gate_results is not None:
            gate_results[
                f"{name}.{gate_name}"
            ] = condition

        if condition:
            diag[
                f"{name}.S.{gate_name}"
            ] += 1

        passed = passed and condition

        if passed:
            diag[
                f"{name}.C{idx:02d}.{gate_name}"
            ] += 1

    if passed:
        diag[f"{name}.FINAL"] += 1

    return passed


def print_diagnostic_report(
    diag_counts,
    analyzed
):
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

def analyze_signal(
    df_1h,
    df_4h,
    df_1d,
    btc
):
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
        return None

    last = df_1h.iloc[-1]
    prev = df_1h.iloc[-2]

    price = safe_float(last["close"])

    if price <= 0:
        return None

    rsi_value = safe_float(last["rsi"])
    rvol = safe_float(last["rvol"])

    # V25.1 Golden Rule #7:
    # Zero volume or near-zero RVOL is rejected.
    if (
        safe_float(last["volume"]) <= 0 or
        rvol <= 0.05
    ):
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

    htf_score = (
        int(price > ema200) +
        int(
            safe_float(df_4h["close"].iloc[-1]) >
            safe_float(df_4h["ema50"].iloc[-1])
        ) +
        int(
            safe_float(df_1d["close"].iloc[-1]) >
            safe_float(df_1d["ema50"].iloc[-1])
        )
    )

    # =====================================================
    # BTC IS CONTEXT ONLY - NEVER BLOCKS
    # =====================================================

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
    # STRUCTURE
    # -----------------------------------------------------

    recent_sweep = safe_bool(
        last["recent_sweep"]
    )

    recent_hl = safe_bool(
        last["recent_higher_low"]
    )

    recent_bos = safe_bool(
        last["recent_bos"]
    )

    bos_now = safe_bool(last["bos"])
    ob_retest = safe_bool(last["ob_retest"])

    recent_compression = safe_bool(
        last["recent_compression"]
    )

    diag = Counter()

    gate_results = getattr(
        _DIAG_LOCAL,
        "gate_results",
        None
    )

    if gate_results is None:
        gate_results = {}

    # =====================================================
    # EARLY
    # =====================================================

    structure_score = int(
        recent_sweep or
        recent_hl or
        recent_bos or
        ob_retest
    )

    volume_score = int(
        rvol >= EARLY_MIN_RVOL and
        bullish and
        close_pos >= EARLY_CLOSE_POS
    )

    compression_score = int(
        recent_compression
    )

    early_score = (
        structure_score +
        volume_score +
        compression_score
    )

    early_rvol_ok = (
        rvol >= EARLY_MIN_RVOL or
        (
            rvol >= EARLY_FLOOR_RVOL and
            structure_score == 1 and
            compression_score == 1
        )
    )

    ema20_reclaim = (
        price > ema20 and
        safe_float(prev["close"]) <=
        safe_float(prev["ema20"])
    )

    ema20_hold = price > ema20

    ema50_context = (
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

    ema200_context = (
        price > ema200 or
        (
            ema20_hold and
            structure_score >= 1 and
            volume_score == 1 and
            rvol >= EARLY_MIN_RVOL and
            bullish and
            close_pos >= EARLY_CLOSE_POS
        )
    )

    ema20_context = (
        ema20_hold or
        (
            ema20_reclaim and
            structure_score >= 1 and
            volume_score == 1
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
            ("HTF", htf_score >= EARLY_MIN_HTF),
            ("BTC_SOFT", early_btc_ok)
        ],
        gate_results
    )

    # =====================================================
    # BOS BUY
    # =====================================================

    bos_signal = run_gates(
        diag,
        "BOS",
        [
            ("STRUCTURE", recent_sweep or recent_hl),
            ("BREAK", bos_now),
            ("BULLISH", bullish),
            ("DI", di_bullish),
            ("HTF", htf_score >= STRONG_MIN_HTF),
            ("BTC_SOFT", strong_btc_ok)
        ],
        gate_results
    )

    # =====================================================
    # PUMP
    # =====================================================

    pump_signal = run_gates(
        diag,
        "PUMP",
        [
            ("BOS", bos_now),
            ("RSI", 45 <= rsi_value <= 75),
            ("RVOL", rvol >= PUMP_MIN_RVOL),
            ("DI", di_bullish),
            ("HTF", htf_score >= STRONG_MIN_HTF),
            ("BTC_SOFT", strong_btc_ok)
        ],
        gate_results
    )

    # =====================================================
    # HUNTER
    # =====================================================

    squeeze = bool(
        df_1h["compression"].iloc[
            -HUNTER_SQUEEZE_BARS - 1:-1
        ].any()
    )

    support = safe_float(last["support"])

    support_dist = (
        (price - support) / support * 100
        if support > 0 else 999.0
    )

    prev_atr = safe_float(prev["atr"])
    body = price - safe_float(last["open"])

    explosive = (
        prev_atr > 0 and
        body >= prev_atr * HUNTER_BODY_ATR and
        close_pos >= HUNTER_CLOSE_POS
    )

    range_high_10 = safe_float(
        df_1h["high"].iloc[
            -HUNTER_RANGE_LOOKBACK - 1:-1
        ].max()
    )

    hunter_structure = (
        bos_now or price > range_high_10
    )

    low_ref = safe_float(
        df_1h["low"].iloc[-25:-1].min()
    )

    rise_before = (
        (
            safe_float(prev["close"]) - low_ref
        ) / low_ref * 100
        if low_ref > 0 else 999.0
    )

    hunter_signal = run_gates(
        diag,
        "HUNTER",
        [
            ("SQUEEZE", squeeze),
            ("SUPPORT", 0 <= support_dist <= HUNTER_MAX_DIST),
            ("EXPLOSIVE", explosive),
            ("RVOL", rvol >= HUNTER_VOL_MULT),
            ("STRUCTURE", hunter_structure),
            ("RISE", rise_before <= HUNTER_MAX_RISE),
            ("DI", di_bullish),
            ("BTC_SOFT", strong_btc_ok)
        ],
        gate_results
    )

    # =====================================================
    # RANGE BREAK
    # =====================================================

    range_high = safe_float(
        df_1h["high"].iloc[
            -RANGE_LOOKBACK - 1:-1
        ].max()
    )

    range_break = (
        price > range_high and
        safe_float(prev["close"]) <= range_high
    )

    range_signal = run_gates(
        diag,
        "RANGE",
        [
            ("BREAK", range_break),
            ("RVOL", rvol >= RANGE_MIN_RVOL),
            ("BULLISH", bullish),
            ("CLOSEPOS", close_pos >= 0.60),
            ("RSI", 45 <= rsi_value <= 78),
            ("DI", di_bullish),
            ("HTF", htf_score >= STRONG_MIN_HTF),
            ("BTC_SOFT", strong_btc_ok)
        ],
        gate_results
    )

    # =====================================================
    # WEEKLY / MONTHLY BREAKOUT
    # =====================================================

    weekly_high = previous_period_high(
        df_1d, "W"
    )

    monthly_high = previous_period_high(
        df_1d, "MS"
    )

    prev_close = safe_float(prev["close"])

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
            ("RVOL", rvol >= BO_MIN_RVOL),
            ("BULLISH", bullish),
            ("DI", di_bullish),
            ("HTF", htf_score >= STRONG_MIN_HTF),
            ("BTC_SOFT", strong_btc_ok)
        ],
        gate_results
    )

    # =====================================================
    # SIGNAL LIST
    # =====================================================

    signals = []

    if early_signal:
        signals.append("EARLY")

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

    if (
        early_signal and
        early_score >= 3 and
        rvol >= 1.20
    ):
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
        min(
            atr_value * SL_ATR_MULT,
            max_risk
        )
        if atr_value > 0 else max_risk
    )

    stop_loss = price - risk
    target_1 = price + risk * TP1_R
    target_2 = price + risk * TP2_R

    return {
        "price": price,
        "candle_ts": int(last["timestamp"]),
        "volume": safe_float(last["volume"]),
        "rsi": rsi_value,
        "rvol": rvol,
        "adx": adx_value,
        "plus_di": plus_di,
        "minus_di": minus_di,
        "di_bullish": di_bullish,
        "htf_score": htf_score,
        "btc_score": btc_score,
        "btc_regime": btc.get(
            "regime", "UNAVAILABLE"
        ),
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
        "weekly_high": weekly_high,
        "monthly_high": monthly_high,
        "support_dist": support_dist,
        "rise_before": rise_before,
        "diag": diag,
        "gate_results": gate_results
    }


# =========================================================
# STRENGTH
# =========================================================

def calculate_signal_strength(result):
    weights = {
        "EARLY": 15,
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

    # BTC adjusts strength only.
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

        if (
            btc_score <= 1 and
            btc_regime != "UNAVAILABLE"
        ):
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
        return (
            f"{value:.5f}"
            .rstrip("0")
            .rstrip(".")
        )

    return (
        f"{value:.10f}"
        .rstrip("0")
        .rstrip(".")
    )


SIGNAL_EMOJI = {
    "EARLY": "🟢",
    "BOS BUY": "🚀",
    "PUMP": "🔥",
    "HUNTER": "🎯",
    "RANGE BREAK": "📈",
    "BO": "💥"
}


def build_telegram_message(symbol, result):
    signals = result["signals"]
    strength = int(result["strength"])

    if strength >= 80:
        strength_emoji = "🔥"
    elif strength >= 60:
        strength_emoji = "🟢"
    elif strength >= 40:
        strength_emoji = "🟡"
    else:
        strength_emoji = "⚪"

    signal_lines = []

    for signal in signals:
        if signal == "EARLY":
            label = (
                result.get("early_grade") or
                "EARLY E"
            )
        else:
            label = signal

        signal_lines.append(
            f"{SIGNAL_EMOJI.get(signal, '🟢')} "
            f"<b>{label}</b>"
        )

    rs = result["rs"]

    if np.isfinite(rs):
        rs_text = f"{rs:+.1f}%"

        if rs >= RS_MIN:
            rs_state = "OUTPERFORMING BTC 🟢"
        elif rs <= -RS_MIN:
            rs_state = "UNDERPERFORMING BTC 🔴"
        else:
            rs_state = "IN-LINE WITH BTC ⚪"
    else:
        rs_text = "N/A"
        rs_state = "UNKNOWN"

    def dot(flag):
        return "🟢" if flag else "🔴"

    lines = [
        "━━━━━━━━━━━━━━━━━━",
        f"🪙 <b>{symbol}</b>",
        "━━━━━━━━━━━━━━━━━━",
        "",
        "\n".join(signal_lines),
        "",
        f"💰 Price: <code>{format_price(result['price'])}</code>",
        f"📊 RSI: <b>{result['rsi']:.1f}</b>",
        f"📦 RVOL: <b>{result['rvol']:.2f}x</b>",
        f"💪 ADX: <b>{result['adx']:.1f}</b>",
        (
            f"DI: +{result['plus_di']:.1f} / "
            f"-{result['minus_di']:.1f}"
        ),
        f"{strength_emoji} Strength: <b>{strength}/100</b>",
        "",
        f"⏱ HTF Score: <b>{result['htf_score']}/3</b>",
        (
            f"₿ BTC Regime: <b>{result['btc_regime']}</b> "
            f"({result['btc_score']}/3)"
        ),
        (
            "BTC 1H / 4H / 1D: "
            f"{dot(result['btc_1h'])} / "
            f"{dot(result['btc_4h'])} / "
            f"{dot(result['btc_1d'])}"
        ),
        f"⚔️ RS vs BTC ({RS_BARS}h): <b>{rs_text}</b>",
        f"🧭 Relative Strength: <b>{rs_state}</b>",
        "",
        "━━━━━━━━━━━━━━━━━━",
        f"🛑 SL: <code>{format_price(result['stop_loss'])}</code>",
        f"🎯 TP1: <code>{format_price(result['target_1'])}</code>",
        f"🚀 TP2: <code>{format_price(result['target_2'])}</code>"
    ]

    if np.isfinite(result["weekly_high"]):
        lines.append(
            "📅 Weekly High: "
            f"<code>{format_price(result['weekly_high'])}</code>"
        )

    if np.isfinite(result["monthly_high"]):
        lines.append(
            "🗓 Monthly High: "
            f"<code>{format_price(result['monthly_high'])}</code>"
        )

    lines.extend([
        "",
        "━━━━━━━━━━━━━━━━━━",
        "<i>PUMP HUNTER V25.2 | BTC ADJUSTS ONLY</i>"
    ])

    return "\n".join(lines)


# =========================================================
# TELEGRAM SEND
# =========================================================

def send_telegram(message):
    if (
        not TELEGRAM_BOT_TOKEN or
        not TELEGRAM_CHAT_ID
    ):
        logger.warning(
            "TELEGRAM NOT CONFIGURED"
        )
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
                            "parameters", {}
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
            time.sleep(
                1.5 * (attempt + 1)
            )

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
    lines = [
        "━━━━━━━━━━━━━━━━━━",
        "🤖 <b>PUMP HUNTER V25.2 STATUS</b>",
        "━━━━━━━━━━━━━━━━━━",
        f"🪙 Selected: <b>{selected}</b>",
        f"🔍 Analyzed: <b>{analyzed}</b>",
        f"⚠️ Rejected: <b>{rejected}</b>",
        f"📨 Alerts sent: <b>{sent}</b>",
        f"❌ Delivery failed: <b>{failed_delivery}</b>",
        f"⏭ Below strength: <b>{below_strength}</b>",
        f"♻️ Duplicates: <b>{duplicates}</b>",
        (
            f"₿ BTC: <b>{btc.get('regime', 'N/A')} "
            f"({btc.get('score', 0)}/3)</b>"
        ),
        f"⏱ Runtime: <b>{elapsed:.1f}s</b>",
        "",
        "<b>Signal summary</b>"
    ]

    if signal_summary:
        for name, count in sorted(
            signal_summary.items()
        ):
            lines.append(
                f"• {name}: <b>{count}</b>"
            )
    else:
        lines.append("No new signals")

    ok = send_telegram(
        "\n".join(lines)
    )

    logger.info(
        "TELEGRAM SCAN STATUS: %s",
        "SENT" if ok else "FAILED"
    )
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

        df["status"] = (
            df["status"].fillna("pending")
        )

        df["delivery"] = (
            df["delivery"].fillna("sent")
        )

        return df[LOG_COLUMNS]

    except Exception as exc:
        logger.warning(
            "LOG READ ERROR: %s",
            exc
        )

        return pd.DataFrame(
            columns=LOG_COLUMNS
        )


def save_log(df):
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
    df = load_log()

    if df.empty:
        return set()

    keys = set()

    for row in df.itertuples():
        if pd.isna(row.candle_ts):
            continue

        delivery = getattr(
            row,
            "delivery",
            "sent"
        )

        if str(delivery).lower() != "sent":
            continue

        try:
            keys.add(
                make_key(
                    row.symbol,
                    row.candle_ts,
                    row.signals
                )
            )

        except Exception:
            continue

    return keys


def build_log_row(
    symbol,
    result,
    delivery
):
    return {
        "logged_at": time.strftime(
            "%Y-%m-%d %H:%M:%S",
            time.gmtime()
        ),
        "symbol": symbol,
        "candle_ts": result["candle_ts"],
        "signals": "+".join(
            result["signals"]
        ),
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
        "delivery": delivery
    }


def upsert_log(
    symbol,
    result,
    delivery="sent"
):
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
        (
            candle_numeric ==
            int(result["candle_ts"])
        ) &
        (
            df["signals"].astype(str) ==
            row["signals"]
        )
    )

    matches = df.index[mask]

    if len(matches):
        idx = matches[-1]

        preserve = [
            "r1h",
            "r4h",
            "r24h",
            "mfe",
            "mae",
            "status"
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
        if row["status"] in (
            "done",
            "expired"
        ):
            continue

        if (
            str(row["delivery"]).lower()
            != "sent"
        ):
            continue

        ts = row["candle_ts"]

        if (
            pd.isna(ts) or
            now < ts + TF_MS["1H"]
        ):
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
            candles[
                candles["timestamp"] > ts
            ]
            .reset_index(drop=True)
        )

        if after.empty:
            if now > ts + 100 * TF_MS["1H"]:
                df.at[idx, "status"] = "expired"
                changed = True

            continue

        expected_ts = (
            int(ts) + TF_MS["1H"]
        )

        if (
            int(after["timestamp"].iloc[0])
            != expected_ts
        ):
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
                        after["close"].iloc[n - 1]
                        / entry - 1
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
                window["high"].max()
                / entry - 1
            ) * 100,
            2
        )

        df.at[idx, "mae"] = round(
            (
                window["low"].min()
                / entry - 1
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

        logger.info(
            "OUTCOMES UPDATED"
        )


# =========================================================
# ANALYZE ONE SYMBOL
# =========================================================

def analyze_symbol(
    symbol,
    ticker,
    btc
):
    gate_results = {}

    try:
        # Diagnostic fetch bypasses only the automatic
        # minimum-history rejection in the fetch function.
        df_1h = fetch_okx_candles(
            symbol,
            "1H",
            OHLC_LIMIT,
            enforce_minimum=False
        )

        df_4h = fetch_okx_candles(
            symbol,
            "4H",
            OHLC_LIMIT,
            enforce_minimum=False
        )

        df_1d = fetch_okx_candles(
            symbol,
            "1D",
            DAILY_LIMIT,
            enforce_minimum=False
        )

        # -------------------------------------------------
        # DATA AVAILABILITY
        # -------------------------------------------------

        if df_1h is None:
            return {
                "symbol": symbol,
                "ok": False,
                "stage": "DATA_1H",
                "reason": "NO_1H_DATA",
                "gate_results": gate_results
            }

        if df_4h is None:
            return {
                "symbol": symbol,
                "ok": False,
                "stage": "DATA_4H",
                "reason": "NO_4H_DATA",
                "gate_results": gate_results
            }

        if df_1d is None:
            return {
                "symbol": symbol,
                "ok": False,
                "stage": "DATA_1D",
                "reason": "NO_1D_DATA",
                "gate_results": gate_results
            }

        # -------------------------------------------------
        # MINIMUM HISTORY
        # Same original limits as V25.1
        # -------------------------------------------------

        if len(df_1h) < MIN_CANDLES_1H:
            return {
                "symbol": symbol,
                "ok": False,
                "stage": "HISTORY_1H",
                "reason": (
                    f"INSUFFICIENT_1H:{len(df_1h)}"
                    f"/{MIN_CANDLES_1H}"
                ),
                "gate_results": gate_results
            }

        if len(df_4h) < MIN_CANDLES_4H:
            return {
                "symbol": symbol,
                "ok": False,
                "stage": "HISTORY_4H",
                "reason": (
                    f"INSUFFICIENT_4H:{len(df_4h)}"
                    f"/{MIN_CANDLES_4H}"
                ),
                "gate_results": gate_results
            }

        if len(df_1d) < MIN_AGE_DAYS:
            return {
                "symbol": symbol,
                "ok": False,
                "stage": "HISTORY_1D",
                "reason": (
                    f"INSUFFICIENT_1D:{len(df_1d)}"
                    f"/{MIN_AGE_DAYS}"
                ),
                "gate_results": gate_results
            }

        # -------------------------------------------------
        # SIGNAL ANALYSIS
        # -------------------------------------------------

        _DIAG_LOCAL.gate_results = gate_results

        result = analyze_signal(
            df_1h,
            df_4h,
            df_1d,
            btc
        )

        if result is None:
            # Identify common early rejections.
            last = df_1h.iloc[-1]

            price = safe_float(last["close"])
            volume = safe_float(last["volume"])

            if price <= 0:
                reason = "PRICE_INVALID"

            elif volume <= 0:
                reason = "ZERO_VOLUME"

            else:
                try:
                    vol_ma = safe_float(
                        last["volume"]
                    )

                    if len(df_1h) >= 20:
                        recent_mean = safe_float(
                            df_1h["volume"]
                            .rolling(20)
                            .mean()
                            .iloc[-1]
                        )

                        rvol = (
                            vol_ma / recent_mean
                            if recent_mean > 0
                            else 0
                        )
                    else:
                        rvol = 0

                    if rvol <= 0.05:
                        reason = "LOW_RVOL"
                    else:
                        reason = "ANALYZE_REJECTED"

                except Exception:
                    reason = "ANALYZE_REJECTED"

            return {
                "symbol": symbol,
                "ok": False,
                "stage": "ANALYSIS",
                "reason": reason,
                "gate_results": gate_results
            }

        # -------------------------------------------------
        # TICKER / CANDLE PRICE CHECK
        # -------------------------------------------------

        ticker_price = safe_float(
            ticker.get("price")
        )

        candle_price = safe_float(
            result["price"]
        )

        if (
            ticker_price <= 0 or
            candle_price <= 0
        ):
            return {
                "symbol": symbol,
                "ok": False,
                "stage": "PRICE",
                "reason": "PRICE_INVALID",
                "result": result,
                "gate_results": gate_results
            }

        gap = (
            abs(ticker_price - candle_price)
            / candle_price
        )

        result["ticker_price"] = ticker_price
        result["price_gap_pct"] = gap * 100

        if gap > PRICE_GAP_LIMIT:
            logger.warning(
                "PRICE GAP REJECTED | %s | %.2f%%",
                symbol,
                gap * 100
            )

            return {
                "symbol": symbol,
                "ok": False,
                "stage": "PRICE_GAP",
                "reason": (
                    f"PRICE_GAP:{gap * 100:.2f}%"
                ),
                "result": result,
                "gate_results": gate_results
            }

        # -------------------------------------------------
        # STRENGTH
        # -------------------------------------------------

        if result["signals"]:
            result["strength"] = (
                calculate_signal_strength(result)
            )

        return {
            "symbol": symbol,
            "ok": True,
            "stage": "ANALYSIS",
            "reason": "ANALYZED",
            "result": result,
            "gate_results": gate_results
        }

    except Exception as exc:
        logger.warning(
            "ANALYZE ERROR | %s | %s",
            symbol,
            exc
        )

        return {
            "symbol": symbol,
            "ok": False,
            "stage": "EXCEPTION",
            "reason": (
                f"ANALYZE_EXCEPTION:{type(exc).__name__}"
            ),
            "error": str(exc),
            "gate_results": gate_results
        }

    finally:
        if hasattr(
            _DIAG_LOCAL,
            "gate_results"
        ):
            del _DIAG_LOCAL.gate_results


# =========================================================
# MAIN
# =========================================================

def main():
    started = time.time()

    diagnostic_rows = []

    logger.info("=" * 65)
    logger.info(VERSION)
    logger.info(
        "MATCH_INDICATOR_MODE = %s",
        MATCH_INDICATOR_MODE
    )
    logger.info(
        "DIAGNOSTIC SYMBOLS = %s",
        sorted(DIAG_SYMBOLS)
    )
    logger.info(
        "BTC = ADJUSTS STRENGTH ONLY / NEVER BLOCKS"
    )
    logger.info(
        "BTC PENALTY (0/3) = %s",
        BTC_BEARISH_PENALTY
    )
    logger.info(
        "BTC BONUS (3/3) = %s",
        BTC_BULLISH_BONUS_3
    )
    logger.info(
        "RS BONUS = %s",
        RS_BONUS
    )
    logger.info(
        "MIN STRENGTH TO SEND = %s",
        MIN_STRENGTH_TO_SEND
    )
    logger.info(
        "BLOCKLIST = %s",
        BLOCKLIST or "EMPTY"
    )
    logger.info(
        "MIN VOLUME 24H = %s USDT",
        MIN_VOLUME_24H_USDT
    )
    logger.info(
        "SCAN TOP = %s",
        SCAN_TOP
    )
    logger.info("=" * 65)

    # -----------------------------------------------------
    # BTC CONTEXT
    # -----------------------------------------------------

    try:
        btc = calculate_btc_regime()

    except Exception as exc:
        logger.warning(
            "BTC DATA UNAVAILABLE | "
            "CONTINUING WITHOUT BTC: %s",
            exc
        )

        btc = unavailable_btc_context()

    # -----------------------------------------------------
    # UPDATE PREVIOUS SIGNALS
    # -----------------------------------------------------

    try:
        update_outcomes()

    except Exception as exc:
        logger.warning(
            "OUTCOME UPDATE ERROR: %s",
            exc
        )

    # -----------------------------------------------------
    # MARKET UNIVERSE
    # -----------------------------------------------------

    symbols = get_okx_usdt_swaps()
    tickers = get_okx_tickers()

    if not symbols or not tickers:
        logger.error(
            "NO SYMBOLS OR TICKERS"
        )

        for symbol in DIAG_SYMBOLS:
            diagnostic_rows.append(
                diagnostic_row(
                    symbol,
                    "MARKET",
                    "NO_SYMBOLS_OR_TICKERS",
                    diagnostic_only=True
                )
            )

        write_diagnostics(
            diagnostic_rows
        )

        send_telegram(
            "⚠️ <b>PUMP HUNTER V25.2</b>\n"
            "Scan could not start: "
            "no symbols or tickers returned."
        )

        return

    # -----------------------------------------------------
    # NORMAL TOP SYMBOL SELECTION
    # -----------------------------------------------------

    selected_normal = select_top_symbols(
        symbols,
        tickers
    )

    selected_set = set(selected_normal)

    # -----------------------------------------------------
    # FORCED DIAGNOSTIC TARGETS
    # -----------------------------------------------------

    active_symbols = set(symbols)

    diagnostic_targets = set()

    for symbol in sorted(DIAG_SYMBOLS):

        # Blocklist remains active.
        if is_blocked(symbol):
            diagnostic_rows.append(
                diagnostic_row(
                    symbol,
                    "UNIVERSE",
                    "BLOCKLIST",
                    selected=False,
                    diagnostic_only=True,
                    ticker=tickers.get(symbol)
                )
            )

            logger.warning(
                "DIAGNOSTIC TARGET BLOCKED | %s",
                symbol
            )

            continue

        # Must exist as an active OKX instrument.
        if symbol not in active_symbols:
            diagnostic_rows.append(
                diagnostic_row(
                    symbol,
                    "UNIVERSE",
                    "NOT_ACTIVE_INSTRUMENT",
                    selected=False,
                    diagnostic_only=True,
                    ticker=tickers.get(symbol)
                )
            )

            logger.warning(
                "DIAGNOSTIC TARGET NOT ACTIVE | %s",
                symbol
            )

            continue

        # Must have a valid ticker.
        if symbol not in tickers:
            diagnostic_rows.append(
                diagnostic_row(
                    symbol,
                    "UNIVERSE",
                    "NO_TICKER",
                    selected=False,
                    diagnostic_only=True
                )
            )

            logger.warning(
                "DIAGNOSTIC TARGET HAS NO TICKER | %s",
                symbol
            )

            continue

        diagnostic_targets.add(symbol)

    # -----------------------------------------------------
    # UNION OF NORMAL + DIAGNOSTIC SYMBOLS
    # -----------------------------------------------------

    scan_symbols = sorted(
        selected_set | diagnostic_targets
    )

    logger.info(
        "NORMAL SELECTED: %s",
        len(selected_normal)
    )

    logger.info(
        "DIAGNOSTIC TARGETS: %s",
        len(diagnostic_targets)
    )

    logger.info(
        "TOTAL UNIQUE SCAN SYMBOLS: %s",
        len(scan_symbols)
    )

    if not scan_symbols:
        logger.error(
            "NO SYMBOLS TO SCAN"
        )

        write_diagnostics(
            diagnostic_rows
        )

        send_telegram(
            "⚠️ <b>PUMP HUNTER V25.2</b>\n"
            "No symbols passed universe selection."
        )

        return

    # -----------------------------------------------------
    # DEDUPE
    # -----------------------------------------------------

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

    # -----------------------------------------------------
    # SCAN
    # -----------------------------------------------------

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    ) as executor:

        futures = {}

        for symbol in scan_symbols:
            ticker = tickers.get(symbol)

            if not ticker:
                rejected += 1

                diagnostic_rows.append(
                    diagnostic_row(
                        symbol,
                        "UNIVERSE",
                        "NO_TICKER",
                        selected=(
                            symbol in selected_set
                        ),
                        diagnostic_only=(
                            symbol not in selected_set
                        )
                    )
                )

                continue

            futures[
                executor.submit(
                    analyze_symbol,
                    symbol,
                    ticker,
                    btc
                )
            ] = symbol

        for future in as_completed(futures):
            symbol = futures[future]

            is_normal_selected = (
                symbol in selected_set
            )

            diagnostic_only = (
                not is_normal_selected
            )

            ticker = tickers.get(
                symbol,
                {}
            )

            try:
                item = future.result()

                # -------------------------------------------------
                # ANALYSIS REJECTION
                # -------------------------------------------------

                if item is None:
                    rejected += 1

                    diagnostic_rows.append(
                        diagnostic_row(
                            symbol,
                            "ANALYSIS",
                            "UNKNOWN_REJECTION",
                            selected=is_normal_selected,
                            diagnostic_only=diagnostic_only,
                            ticker=ticker
                        )
                    )

                    continue

                if not item.get("ok", False):
                    rejected += 1

                    result = item.get(
                        "result",
                        {}
                    )

                    diagnostic_rows.append(
                        diagnostic_row(
                            symbol,
                            item.get(
                                "stage",
                                "ANALYSIS"
                            ),
                            item.get(
                                "reason",
                                "UNKNOWN_REJECTION"
                            ),
                            selected=is_normal_selected,
                            diagnostic_only=diagnostic_only,
                            ticker=ticker,
                            result=result,
                            gate_results=item.get(
                                "gate_results",
                                {}
                            )
                        )
                    )

                    logger.info(
                        "REJECTED | %s | %s | %s",
                        symbol,
                        item.get("stage"),
                        item.get("reason")
                    )

                    continue

                # -------------------------------------------------
                # ANALYSIS SUCCESS
                # -------------------------------------------------

                result = item["result"]
                analyzed += 1

                diag_counts.update(
                    result["diag"]
                )

                signals = result["signals"]

                # -------------------------------------------------
                # NO SIGNAL
                # -------------------------------------------------

                if not signals:
                    diagnostic_rows.append(
                        diagnostic_row(
                            symbol,
                            "ANALYSIS",
                            "NO_SIGNAL",
                            selected=is_normal_selected,
                            diagnostic_only=diagnostic_only,
                            ticker=ticker,
                            result=result,
                            gate_results=result.get(
                                "gate_results",
                                {}
                            )
                        )
                    )

                    logger.info(
                        "NO SIGNAL | %s | "
                        "RSI=%.1f RVOL=%.2f ADX=%.1f "
                        "HTF=%s/3",
                        symbol,
                        result["rsi"],
                        result["rvol"],
                        result["adx"],
                        result["htf_score"]
                    )

                    continue

                # -------------------------------------------------
                # DIAGNOSTIC-ONLY SIGNAL
                # Never send it and never log it as a trade.
                # -------------------------------------------------

                if diagnostic_only:
                    diagnostic_rows.append(
                        diagnostic_row(
                            symbol,
                            "SIGNAL",
                            "DIAGNOSTIC_ONLY_NO_DELIVERY",
                            selected=False,
                            diagnostic_only=True,
                            ticker=ticker,
                            result=result,
                            gate_results=result.get(
                                "gate_results",
                                {}
                            )
                        )
                    )

                    logger.info(
                        "DIAGNOSTIC SIGNAL | %s | %s | "
                        "STRENGTH=%s | NOT SENT",
                        symbol,
                        ",".join(signals),
                        result["strength"]
                    )

                    continue

                # -------------------------------------------------
                # STRENGTH FILTER
                # -------------------------------------------------

                if (
                    result["strength"] <
                    MIN_STRENGTH_TO_SEND
                ):
                    below_strength += 1

                    diagnostic_rows.append(
                        diagnostic_row(
                            symbol,
                            "STRENGTH",
                            "BELOW_STRENGTH",
                            selected=True,
                            diagnostic_only=False,
                            ticker=ticker,
                            result=result,
                            gate_results=result.get(
                                "gate_results",
                                {}
                            )
                        )
                    )

                    continue

                # -------------------------------------------------
                # DEDUPE
                # -------------------------------------------------

                signal_string = "+".join(
                    signals
                )

                key = make_key(
                    symbol,
                    result["candle_ts"],
                    signal_string
                )

                if (
                    DEDUPE_BY_CANDLE and
                    key in logged_keys
                ):
                    duplicates += 1

                    diagnostic_rows.append(
                        diagnostic_row(
                            symbol,
                            "DEDUPE",
                            "DUPLICATE",
                            selected=True,
                            diagnostic_only=False,
                            ticker=ticker,
                            result=result,
                            gate_results=result.get(
                                "gate_results",
                                {}
                            )
                        )
                    )

                    continue

                # -------------------------------------------------
                # SIGNAL SUMMARY
                # -------------------------------------------------

                for signal in signals:
                    signal_summary[signal] += 1

                logger.info(
                    "SIGNAL | %s | %s | "
                    "STRENGTH=%s | RS=%s | BTC=%s",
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

                # -------------------------------------------------
                # TELEGRAM DELIVERY
                # -------------------------------------------------

                message = build_telegram_message(
                    symbol,
                    result
                )

                delivery_ok = send_telegram(
                    message
                )

                if delivery_ok:
                    upsert_log(
                        symbol,
                        result,
                        delivery="sent"
                    )

                    logged_keys.add(key)
                    sent += 1

                    diagnostic_rows.append(
                        diagnostic_row(
                            symbol,
                            "DELIVERY",
                            "TELEGRAM_SENT",
                            selected=True,
                            diagnostic_only=False,
                            ticker=ticker,
                            result=result,
                            gate_results=result.get(
                                "gate_results",
                                {}
                            )
                        )
                    )

                else:
                    upsert_log(
                        symbol,
                        result,
                        delivery="failed"
                    )

                    failed_delivery += 1

                    diagnostic_rows.append(
                        diagnostic_row(
                            symbol,
                            "DELIVERY",
                            "TELEGRAM_FAILED",
                            selected=True,
                            diagnostic_only=False,
                            ticker=ticker,
                            result=result,
                            gate_results=result.get(
                                "gate_results",
                                {}
                            )
                        )
                    )

                time.sleep(0.15)

            except Exception as exc:
                rejected += 1

                logger.warning(
                    "FUTURE ERROR | %s | %s",
                    symbol,
                    exc
                )

                diagnostic_rows.append(
                    diagnostic_row(
                        symbol,
                        "FUTURE",
                        (
                            f"FUTURE_EXCEPTION:"
                            f"{type(exc).__name__}"
                        ),
                        selected=is_normal_selected,
                        diagnostic_only=diagnostic_only,
                        ticker=ticker
                    )
                )

    # -----------------------------------------------------
    # SAVE DIAGNOSTICS
    # -----------------------------------------------------

    write_diagnostics(
        diagnostic_rows
    )

    # -----------------------------------------------------
    # FINAL REPORT
    # -----------------------------------------------------

    elapsed = time.time() - started

    logger.info("")
    logger.info("=" * 65)
    logger.info("SCAN COMPLETED")
    logger.info("=" * 65)

    logger.info(
        "NORMAL SELECTED: %s | TOTAL SCANNED: %s",
        len(selected_normal),
        len(scan_symbols)
    )

    logger.info(
        "ANALYZED: %s | REJECTED: %s",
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

    logger.info(
        "DIAGNOSTICS ROWS: %s",
        len(diagnostic_rows)
    )

    logger.info(
        "DIAGNOSTICS FILE: %s",
        DIAGNOSTICS_FILE
    )

    logger.info("SIGNAL SUMMARY:")

    for name, count in signal_summary.items():
        logger.info(
            "%-15s : %s",
            name,
            count
        )

    print_diagnostic_report(
        diag_counts,
        analyzed
    )

    # -----------------------------------------------------
    # TELEGRAM END-OF-SCAN REPORT
    # -----------------------------------------------------

    send_scan_status(
        selected=len(selected_normal),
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


# =========================================================
# RUN
# =========================================================

if __name__ == "__main__":
    main()
    
    return ok
