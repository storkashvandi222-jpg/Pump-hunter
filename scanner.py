
import os
import time
import logging
import requests
import numpy as np
import pandas as pd

from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================================================
# PUMP HUNTER OKX PRO V19
# OKX ONLY | USDT PERPETUAL SWAPS | LONG ONLY
# CLOSED 1H + 4H + 1D
# NO COOLDOWN | NO DUPLICATE FILTER
# DETAILED DIAGNOSTICS
# =========================================================

VERSION = "PUMP HUNTER OKX PRO V19"

OKX_BASE = "https://www.okx.com"

TIMEFRAME_1H = "1H"
TIMEFRAME_4H = "4H"
TIMEFRAME_1D = "1D"

SCAN_TOP = 200
OHLC_LIMIT = 300
DAILY_LIMIT = 100

MIN_CANDLES_1H = 220
MIN_CANDLES_4H = 220
MIN_CANDLES_1D = 60

MAX_WORKERS = 4
PRICE_GAP_LIMIT = 0.035

# Structure
SUPPORT_LENGTH = 30
PIVOT_LENGTH = 5
SWEEP_BARS = 10
RECENT_HL_BARS = 10
RECENT_COMPRESSION_BARS = 5

# EARLY E
EARLY_MIN_RVOL = 0.80
EARLY_VOLUME_RVOL = 0.90
EARLY_VOLUME_CLOSE_POS = 0.50
EARLY_MIN_ADX = 15
EARLY_MIN_SCORE = 2

# EARLY WARNING
WARNING_MIN_RVOL = 0.80
WARNING_CLOSE_POSITION = 0.50

# PUMP / RANGE BREAK
PUMP_MIN_RVOL = 1.20
RANGE_BREAK_LOOKBACK = 20
RANGE_BREAK_MIN_RVOL = 1.50

# HUNTER
HUNTER_VOL_MULT = 1.80
HUNTER_BODY_ATR = 1.20
HUNTER_MAX_DIST = 5.0
HUNTER_MAX_RISE = 10.0
HUNTER_CLOSE_POS = 0.60
HUNTER_RANGE_LOOKBACK = 10

# =========================================================
# LOGGING & HTTP
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

log = logging.getLogger(VERSION)

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

SESSION = requests.Session()

SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 PUMP-HUNTER-V19",
    "Accept": "application/json",
})

# =========================================================
# HELPERS
# =========================================================

def get_json(url, params=None, retries=3, timeout=20):

    last_error = None

    for attempt in range(retries):

        try:

            response = SESSION.get(
                url,
                params=params,
                timeout=timeout
            )

            if response.status_code == 429:

                wait = 2 ** (attempt + 1)

                log.warning(
                    "OKX rate limit: waiting %s seconds",
                    wait
                )

                time.sleep(wait)
                continue

            response.raise_for_status()

            data = response.json()

            if not isinstance(data, dict):
                raise ValueError("Invalid JSON response")

            if url.startswith(OKX_BASE):

                api_code = data.get("code")

                if api_code is not None and str(api_code) != "0":

                    raise RuntimeError(
                        f"OKX API error: {api_code} | "
                        f"{data.get('msg', '')}"
                    )

            return data

        except Exception as exc:

            last_error = exc

            log.warning(
                "HTTP attempt %s/%s failed: %s",
                attempt + 1,
                retries,
                str(exc)[:250]
            )

            if attempt < retries - 1:
                time.sleep(1 + attempt)

    raise RuntimeError(
        f"GET failed: {url} | {last_error}"
    )


def rows_from_response(data):

    if isinstance(data, list):
        return data

    if not isinstance(data, dict):
        return []

    for key in (
        "data",
        "result",
        "list",
        "rows",
        "tickers"
    ):

        value = data.get(key)

        if isinstance(value, list):
            return value

        if isinstance(value, dict):

            for subkey in ("data", "list", "rows"):

                if isinstance(value.get(subkey), list):
                    return value[subkey]

    return []


def safe_float(value, default=0.0):

    try:

        result = float(value)

        if np.isfinite(result):
            return result

    except (TypeError, ValueError):
        pass

    return default


def safe_bool(value):

    return bool(value) if value is not None else False


def percent(count, total):

    return 100.0 * count / total if total else 0.0


# =========================================================
# OKX DATA
# =========================================================

def get_okx_usdt_swaps():

    url = f"{OKX_BASE}/api/v5/public/instruments"

    data = get_json(
        url,
        params={"instType": "SWAP"}
    )

    symbols = {}

    for row in rows_from_response(data):

        if not isinstance(row, dict):
            continue

        inst_id = str(
            row.get("instId", "")
        ).upper()

        if not inst_id.endswith("-USDT-SWAP"):
            continue

        if str(
            row.get("settleCcy", "")
        ).upper() != "USDT":
            continue

        if str(
            row.get("state", "")
        ).lower() != "live":
            continue

        base = (
            str(row.get("baseCcy", "")).upper().strip()
            or inst_id.split("-")[0]
        )

        if base:
            symbols[base] = inst_id

    if not symbols:

        raise RuntimeError(
            "OKX returned zero active USDT perpetual contracts"
        )

    log.info(
        "OKX active USDT perpetual contracts: %s",
        len(symbols)
    )

    return symbols


def get_okx_tickers():

    url = f"{OKX_BASE}/api/v5/market/tickers"

    data = get_json(
        url,
        params={"instType": "SWAP"}
    )

    result = {}

    for row in rows_from_response(data):

        if not isinstance(row, dict):
            continue

        inst_id = str(
            row.get("instId", "")
        ).upper()

        if not inst_id.endswith("-USDT-SWAP"):
            continue

        last = safe_float(row.get("last"))
        quote_volume = safe_float(row.get("volCcy24h"))

        if last > 0:

            result[inst_id] = {
                "price": last,
                "volume": quote_volume
            }

    return result


def select_top_symbols(okx_symbols, tickers):

    selected = []

    for base, inst_id in okx_symbols.items():

        ticker = tickers.get(inst_id)

        if ticker:

            selected.append({
                "base": base,
                "inst_id": inst_id,
                "price": ticker["price"],
                "volume": ticker["volume"]
            })

    selected.sort(
        key=lambda item: item["volume"],
        reverse=True
    )

    return selected[:SCAN_TOP]


def fetch_okx_candles(inst_id, timeframe, limit=300):

    url = f"{OKX_BASE}/api/v5/market/candles"

    data = get_json(
        url,
        params={
            "instId": inst_id,
            "bar": timeframe,
            "limit": str(min(limit, 300))
        }
    )

    rows = rows_from_response(data)

    if not rows:

        raise RuntimeError(
            f"OKX returned no candles: {inst_id} {timeframe}"
        )

    durations = {
        "1H": 3600000,
        "4H": 14400000,
        "1D": 86400000
    }

    now_ms = int(time.time() * 1000)

    duration_ms = durations[timeframe]

    candles = []

    for row in rows:

        if not isinstance(row, list) or len(row) < 9:
            continue

        timestamp = safe_float(row[0])

        if timestamp <= 0:
            continue

        # Closed candles only
        if str(row[8]) != "1":
            continue

        if timestamp + duration_ms > now_ms:
            continue

        open_price = safe_float(row[1])
        high = safe_float(row[2])
        low = safe_float(row[3])
        close = safe_float(row[4])
        volume = safe_float(row[5])

        if min(open_price, high, low, close) <= 0:
            continue

        if high < max(open_price, close, low):
            continue

        if low > min(open_price, close, high):
            continue

        candles.append({
            "timestamp": int(timestamp),
            "open": open_price,
            "high": high,
            "low": low,
            "close": close,
            "volume": volume
        })

    df = pd.DataFrame(candles)

    if df.empty:

        raise RuntimeError(
            f"No valid closed candles: {inst_id} {timeframe}"
        )

    df = (
        df.drop_duplicates(subset=["timestamp"])
        .sort_values("timestamp")
        .reset_index(drop=True)
    )

    minimum = {
        "1H": MIN_CANDLES_1H,
        "4H": MIN_CANDLES_4H,
        "1D": MIN_CANDLES_1D
    }[timeframe]

    if len(df) < minimum:

        raise RuntimeError(
            f"Insufficient {timeframe} candles: "
            f"{len(df)} / {minimum}"
        )

    return df


# =========================================================
# INDICATORS
# =========================================================

def ema(series, length):

    return series.ewm(
        span=length,
        adjust=False,
        min_periods=length
    ).mean()


def rma(series, length):

    return series.ewm(
        alpha=1 / length,
        adjust=False,
        min_periods=length
    ).mean()


def calculate_rsi(close, length=14):

    delta = close.diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = rma(gain, length)
    avg_loss = rma(loss, length)

    rs = (
        avg_gain
        / avg_loss.replace(0, np.nan)
    )

    result = 100 - (100 / (1 + rs))

    result = result.where(avg_loss != 0, 100)
    result = result.where(avg_gain != 0, 0)

    return result


def calculate_atr(df, length=14):

    prev_close = df["close"].shift(1)

    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - prev_close).abs(),
        (df["low"] - prev_close).abs()
    ], axis=1).max(axis=1)

    return rma(tr, length)


def calculate_adx(df, length=14):

    up_move = df["high"].diff()
    down_move = -df["low"].diff()

    plus_dm = pd.Series(
        np.where(
            (up_move > down_move) & (up_move > 0),
            up_move,
            0
        ),
        index=df.index
    )

    minus_dm = pd.Series(
        np.where(
            (down_move > up_move) & (down_move > 0),
            down_move,
            0
        ),
        index=df.index
    )

    atr = calculate_atr(df, length)

    plus_di = (
        100 * rma(plus_dm, length)
        / atr.replace(0, np.nan)
    )

    minus_di = (
        100 * rma(minus_dm, length)
        / atr.replace(0, np.nan)
    )

    dx = (
        100 * (plus_di - minus_di).abs()
        / (plus_di + minus_di).replace(0, np.nan)
    )

    return rma(dx, length)


def add_indicators(df):

    df = df.copy().reset_index(drop=True)

    df["ema20"] = ema(df["close"], 20)
    df["ema50"] = ema(df["close"], 50)
    df["ema200"] = ema(df["close"], 200)

    df["rsi"] = calculate_rsi(df["close"], 14)
    df["atr"] = calculate_atr(df, 14)
    df["adx"] = calculate_adx(df, 14)

    df["vol_ma"] = df["volume"].rolling(20).mean()

    df["rvol"] = (
        df["volume"]
        / df["vol_ma"].replace(0, np.nan)
    )

    df["support"] = df["low"].rolling(
        SUPPORT_LENGTH
    ).min()

    atr_average = df["atr"].rolling(20).mean()

    bb_width = (
        4 * df["close"].rolling(20).std(ddof=0)
        / df["close"].rolling(20).mean().replace(0, np.nan)
    )

    bb_average = bb_width.rolling(20).mean()

    df["compression"] = (
        (df["atr"] < atr_average * 0.95)
        | (bb_width < bb_average * 0.85)
    ).fillna(False)

    candle_range = (
        df["high"] - df["low"]
    ).replace(0, np.nan)

    df["close_position"] = (
        (df["close"] - df["low"]) / candle_range
    )

    df["bullish"] = df["close"] > df["open"]

    # Existing SMA-based confirmation retained.
    df["tenkan"] = df["close"].rolling(9).mean()
    df["kijun"] = df["close"].rolling(26).mean()

    df["ichi_bull"] = (
        (df["tenkan"] > df["kijun"])
        & (df["tenkan"].shift(1) <= df["kijun"].shift(1))
    )

    return df


# =========================================================
# MARKET STRUCTURE
# =========================================================

def add_structure(df, pivot_length=PIVOT_LENGTH):

    df = df.copy().reset_index(drop=True)

    n = len(df)

    last_high_series = np.full(n, np.nan)
    last_low_series = np.full(n, np.nan)

    bos = np.zeros(n, dtype=bool)
    sweep = np.zeros(n, dtype=bool)
    higher_low = np.zeros(n, dtype=bool)

    last_high = np.nan
    last_low = np.nan
    previous_pivot_low = np.nan

    for i in range(n):

        pivot_index = i - pivot_length

        if pivot_index >= pivot_length:

            left = pivot_index - pivot_length
            right = pivot_index + pivot_length + 1

            highs = df["high"].iloc[left:right]
            lows = df["low"].iloc[left:right]

            candidate_high = df["high"].iloc[pivot_index]
            candidate_low = df["low"].iloc[pivot_index]

            if candidate_high == highs.max():
                last_high = candidate_high

            if candidate_low == lows.min():

                previous_pivot_low = last_low
                last_low = candidate_low

                if (
                    np.isfinite(previous_pivot_low)
                    and last_low > previous_pivot_low
                ):

                    higher_low[i] = True

        last_high_series[i] = last_high
        last_low_series[i] = last_low

        if i > 0 and np.isfinite(last_high):

            bos[i] = (
                df["close"].iloc[i] > last_high
                and df["close"].iloc[i - 1] <= last_high
            )

        if i >= 20 and np.isfinite(last_low):

            prior_low = df["low"].iloc[i - 20:i].min()

            sweep[i] = (
                df["low"].iloc[i] < prior_low
                and df["close"].iloc[i] > last_low
                and df["close"].iloc[i] > df["open"].iloc[i]
            )

    df["last_high"] = last_high_series
    df["last_low"] = last_low_series

    df["bos"] = bos
    df["sweep"] = sweep
    df["higher_low"] = higher_low

    df["recent_sweep"] = (
        pd.Series(sweep, index=df.index)
        .rolling(SWEEP_BARS, min_periods=1)
        .max()
        .fillna(0)
        .astype(bool)
    )

    df["recent_higher_low"] = (
        pd.Series(higher_low, index=df.index)
        .rolling(RECENT_HL_BARS, min_periods=1)
        .max()
        .fillna(0)
        .astype(bool)
    )

    return df


def add_order_block(df):

    df = df.copy().reset_index(drop=True)

    n = len(df)

    ob_top = np.full(n, np.nan)
    ob_bottom = np.full(n, np.nan)
    ob_retest = np.zeros(n, dtype=bool)

    current_top = np.nan
    current_bottom = np.nan

    for i in range(n):

        if i >= 1:

            valid_ob = (
                bool(df["bos"].iloc[i])
                and bool(df["bullish"].iloc[i])
                and np.isfinite(df["atr"].iloc[i])
                and (
                    df["close"].iloc[i] - df["open"].iloc[i]
                ) >= 0.5 * df["atr"].iloc[i]
                and np.isfinite(df["vol_ma"].iloc[i])
                and df["volume"].iloc[i]
                >= 1.2 * df["vol_ma"].iloc[i]
            )

            if valid_ob:

                for j in range(
                    i - 1,
                    max(-1, i - 11),
                    -1
                ):

                    if df["close"].iloc[j] < df["open"].iloc[j]:

                        current_top = df["open"].iloc[j]
                        current_bottom = df["low"].iloc[j]

                        break

        ob_top[i] = current_top
        ob_bottom[i] = current_bottom

        if (
            np.isfinite(current_top)
            and np.isfinite(current_bottom)
        ):

            ob_retest[i] = (
                df["low"].iloc[i] <= current_top
                and df["close"].iloc[i] >= current_bottom
            )

    df["ob_top"] = ob_top
    df["ob_bottom"] = ob_bottom
    df["ob_retest"] = ob_retest

    return df


# =========================================================
# PREVIOUS WEEK / MONTH HIGH
# =========================================================

def previous_period_high(df, period):

    if df.empty or len(df) < 2:
        return np.nan

    temp = df.copy()

    dates = pd.DatetimeIndex(
        pd.to_datetime(
            temp["timestamp"].to_numpy(),
            unit="ms",
            utc=True
        )
    ).tz_convert(None)

    if period == "W":
        period_keys = dates.to_period("W-SUN")

    elif period == "M":
        period_keys = dates.to_period("M")

    else:
        return np.nan

    temp["_period"] = period_keys

    completed = temp[
        temp["_period"] < period_keys[-1]
    ]

    if completed.empty:
        return np.nan

    grouped = (
        completed.groupby("_period")["high"]
        .max()
        .sort_index()
    )

    return (
        float(grouped.iloc[-1])
        if not grouped.empty
        else np.nan
    )


# =========================================================
# DIAGNOSTIC KEYS
# Each gate is counted independently.
# PASS keys show cumulative intersections.
# =========================================================

DIAG_KEYS = [

    "HTF_GE_1",
    "HTF_GE_2",

    # EARLY E individual gates
    "E_RVOL",
    "E_ADX",
    "E_RSI",
    "E_EMA50",
    "E_BULLISH",
    "E_SCORE",
    "E_HTF",

    "EARLY_STRUCTURE",
    "EARLY_VOLUME_SCORE",
    "EARLY_COMPRESSION_SCORE",
    "EARLY_SCORE_GE_2",

    "E_PASS_01_RVOL",
    "E_PASS_02_ADX",
    "E_PASS_03_RSI",
    "E_PASS_04_EMA50",
    "E_PASS_05_BULLISH",
    "E_PASS_06_SCORE",
    "E_PASS_07_HTF",

    "EARLY_FINAL",

    # WARNING
    "W_STRUCTURE",
    "W_RSI",
    "W_RVOL",
    "W_BULLISH",
    "W_CLOSE_POS",
    "W_EMA50",
    "W_HTF",

    "W_PASS_01_STRUCTURE",
    "W_PASS_02_RSI",
    "W_PASS_03_RVOL",
    "W_PASS_04_BULLISH",
    "W_PASS_05_CLOSE_POS",
    "W_PASS_06_EMA50",
    "W_PASS_07_HTF",

    "WARNING_STRUCTURE",
    "WARNING_RVOL",
    "WARNING_FINAL",

    # BOS BUY
    "B_STRUCTURE",
    "B_BOS",
    "B_BULLISH",
    "B_HTF",

    "B_PASS_01_STRUCTURE",
    "B_PASS_02_BOS",
    "B_PASS_03_BULLISH",
    "B_PASS_04_HTF",

    "BOS_BUY_STRUCTURE",
    "BOS_BUY_BOS",
    "BOS_BUY_FINAL",

    # PUMP
    "P_BOS",
    "P_RSI",
    "P_RVOL",
    "P_HTF",

    "P_PASS_01_BOS",
    "P_PASS_02_RSI",
    "P_PASS_03_RVOL",
    "P_PASS_04_HTF",

    "PUMP_BOS",
    "PUMP_RVOL",
    "PUMP_FINAL",

    # HUNTER
    "H_SQUEEZE",
    "H_SUPPORT",
    "H_EXPLOSIVE",
    "H_RVOL",
    "H_STRUCTURE",
    "H_RISE",
    "H_HTF",

    "H_PASS_01_SQUEEZE",
    "H_PASS_02_SUPPORT",
    "H_PASS_03_EXPLOSIVE",
    "H_PASS_04_RVOL",
    "H_PASS_05_STRUCTURE",
    "H_PASS_06_RISE",
    "H_PASS_07_HTF",

    "HUNTER_SQUEEZE",
    "HUNTER_SUPPORT",
    "HUNTER_EXPLOSIVE",
    "HUNTER_RVOL",
    "HUNTER_STRUCTURE",
    "HUNTER_RISE",
    "HUNTER_FINAL",

    # RANGE BREAK
    "R_LEVEL",
    "R_RVOL",
    "R_BULLISH",
    "R_CLOSE_POS",
    "R_RSI",
    "R_HTF",

    "R_PASS_01_LEVEL",
    "R_PASS_02_RVOL",
    "R_PASS_03_BULLISH",
    "R_PASS_04_CLOSE_POS",
    "R_PASS_05_RSI",
    "R_PASS_06_HTF",

    "RANGE_BREAK_LEVEL",
    "RANGE_BREAK_RVOL",
    "RANGE_BREAK_FINAL",

    # WEEKLY / MONTHLY BO
    "BO_LEVEL",
    "BO_RVOL",
    "BO_BULLISH",
    "BO_HTF",

    "BO_PASS_01_LEVEL",
    "BO_PASS_02_RVOL",
    "BO_PASS_03_BULLISH",
    "BO_PASS_04_HTF",

    "BO_FINAL",
]


def set_diag(diag, key, value):

    diag[key] = bool(value)


def cumulative_pass(diag, prefix, gates):

    passed = True

    for index, (name, condition) in enumerate(gates, start=1):

        passed = passed and bool(condition)

        key = f"{prefix}_PASS_{index:02d}_{name}"

        diag[key] = passed


# =========================================================
# SIGNAL ANALYSIS
# =========================================================

def analyze_signal(df_1h, df_4h, df_1d):

    df = add_indicators(df_1h)
    df = add_structure(df)
    df = add_order_block(df)

    if len(df) < 30:
        raise RuntimeError("Not enough prepared 1H candles")

    row = df.iloc[-1]
    previous = df.iloc[-2]

    close = safe_float(row["close"])
    open_price = safe_float(row["open"])

    rsi = safe_float(row["rsi"])
    adx = safe_float(row["adx"])
    rvol = safe_float(row["rvol"])
    atr = safe_float(row["atr"])

    support = safe_float(row["support"])

    close_position = safe_float(
        row["close_position"]
    )

    bullish = close > open_price

    bos = safe_bool(row["bos"])

    recent_sweep = safe_bool(
        row["recent_sweep"]
    )

    higher_low = safe_bool(
        row["higher_low"]
    )

    recent_higher_low = safe_bool(
        row["recent_higher_low"]
    )

    ob_retest = safe_bool(
        row["ob_retest"]
    )

    compression = safe_bool(
        row["compression"]
    )

    ichi_bull = safe_bool(
        row["ichi_bull"]
    )

    above_ema50 = (
        close > safe_float(row["ema50"])
    )

    above_ema200 = (
        close > safe_float(row["ema200"])
    )

    # -----------------------------------------------------
    # RECENT COMPRESSION
    # Excludes current candle
    # -----------------------------------------------------

    recent_compression = bool(
        df["compression"]
        .iloc[
            max(
                0,
                len(df) - RECENT_COMPRESSION_BARS - 1
            ):-1
        ]
        .any()
    )

    # -----------------------------------------------------
    # HTF
    # -----------------------------------------------------

    df_4h_ind = add_indicators(df_4h)
    df_1d_ind = add_indicators(df_1d)

    htf = df_4h_ind.iloc[-1]
    daily = df_1d_ind.iloc[-1]

    htf_4h_bull = (
        safe_float(htf["close"])
        > safe_float(htf["ema50"])
    )

    daily_bull = (
        safe_float(daily["close"])
        > safe_float(daily["ema50"])
    )

    htf_score = (
        int(above_ema200)
        + int(htf_4h_bull)
        + int(daily_bull)
    )

    # -----------------------------------------------------
    # STRUCTURE
    # -----------------------------------------------------

    structure_recent = (
        recent_sweep
        or recent_higher_low
        or bos
    )

    warning_structure = (
        recent_sweep
        or recent_higher_low
        or ob_retest
        or bos
    )

    signals = []

    diag = {
        key: False
        for key in DIAG_KEYS
    }

    diag["HTF_GE_1"] = htf_score >= 1
    diag["HTF_GE_2"] = htf_score >= 2

    # =====================================================
    # EARLY E
    # =====================================================

    structure_score = int(structure_recent)

    volume_score = (
        rvol >= EARLY_VOLUME_RVOL
        and bullish
        and close_position >= EARLY_VOLUME_CLOSE_POS
    )

    compression_score = recent_compression

    early_score = (
        structure_score
        + int(volume_score)
        + int(compression_score)
    )

    e_rvol = rvol >= EARLY_MIN_RVOL
    e_adx = adx >= EARLY_MIN_ADX
    e_rsi = 40 <= rsi <= 78
    e_ema50 = above_ema50
    e_bullish = bullish
    e_score = early_score >= EARLY_MIN_SCORE
    e_htf = htf_score >= 1

    early_gates = [
        ("RVOL", e_rvol),
        ("ADX", e_adx),
        ("RSI", e_rsi),
        ("EMA50", e_ema50),
        ("BULLISH", e_bullish),
        ("SCORE", e_score),
        ("HTF", e_htf),
    ]

    for key, value in [
        ("E_RVOL", e_rvol),
        ("E_ADX", e_adx),
        ("E_RSI", e_rsi),
        ("E_EMA50", e_ema50),
        ("E_BULLISH", e_bullish),
        ("E_SCORE", e_score),
        ("E_HTF", e_htf),
        ("EARLY_STRUCTURE", structure_score == 1),
        ("EARLY_VOLUME_SCORE", volume_score),
        ("EARLY_COMPRESSION_SCORE", compression_score),
        ("EARLY_SCORE_GE_2", e_score),
    ]:

        set_diag(diag, key, value)

    cumulative_pass(
        diag,
        "E",
        early_gates
    )

    early_valid = all(
        condition for _, condition in early_gates
    )

    diag["EARLY_FINAL"] = early_valid

    if early_valid:
        signals.append("EARLY E")

    # =====================================================
    # EARLY WARNING
    # =====================================================

    w_structure = warning_structure
    w_rsi = 45 <= rsi <= 78
    w_rvol = rvol >= WARNING_MIN_RVOL
    w_bullish = bullish
    w_close_pos = (
        close_position >= WARNING_CLOSE_POSITION
    )
    w_ema50 = above_ema50
    w_htf = htf_score >= 1

    warning_gates = [
        ("STRUCTURE", w_structure),
        ("RSI", w_rsi),
        ("RVOL", w_rvol),
        ("BULLISH", w_bullish),
        ("CLOSE_POS", w_close_pos),
        ("EMA50", w_ema50),
        ("HTF", w_htf),
    ]

    for key, value in [
        ("W_STRUCTURE", w_structure),
        ("W_RSI", w_rsi),
        ("W_RVOL", w_rvol),
        ("W_BULLISH", w_bullish),
        ("W_CLOSE_POS", w_close_pos),
        ("W_EMA50", w_ema50),
        ("W_HTF", w_htf),
        ("WARNING_STRUCTURE", w_structure),
        ("WARNING_RVOL", w_rvol),
    ]:

        set_diag(diag, key, value)

    cumulative_pass(
        diag,
        "W",
        warning_gates
    )

    warning_valid = all(
        condition for _, condition in warning_gates
    )

    diag["WARNING_FINAL"] = warning_valid

    if warning_valid:
        signals.append("EARLY⚡")

    # =====================================================
    # BOS BUY
    # =====================================================

    b_structure = (
        recent_sweep or recent_higher_low
    )

    b_bos = bos
    b_bullish = bullish
    b_htf = htf_score >= 2

    bos_gates = [
        ("STRUCTURE", b_structure),
        ("BOS", b_bos),
        ("BULLISH", b_bullish),
        ("HTF", b_htf),
    ]

    for key, value in [
        ("B_STRUCTURE", b_structure),
        ("B_BOS", b_bos),
        ("B_BULLISH", b_bullish),
        ("B_HTF", b_htf),
        ("BOS_BUY_STRUCTURE", b_structure),
        ("BOS_BUY_BOS", b_bos),
    ]:

        set_diag(diag, key, value)

    cumulative_pass(
        diag,
        "B",
        bos_gates
    )

    bos_buy_valid = all(
        condition for _, condition in bos_gates
    )

    diag["BOS_BUY_FINAL"] = bos_buy_valid

    if bos_buy_valid:
        signals.append("BOS BUY")

    # =====================================================
    # PUMP
    # =====================================================

    p_bos = bos
    p_rsi = 45 <= rsi <= 75
    p_rvol = rvol >= PUMP_MIN_RVOL
    p_htf = htf_score >= 2

    pump_gates = [
        ("BOS", p_bos),
        ("RSI", p_rsi),
        ("RVOL", p_rvol),
        ("HTF", p_htf),
    ]

    for key, value in [
        ("P_BOS", p_bos),
        ("P_RSI", p_rsi),
        ("P_RVOL", p_rvol),
        ("P_HTF", p_htf),
        ("PUMP_BOS", p_bos),
        ("PUMP_RVOL", p_rvol),
    ]:

        set_diag(diag, key, value)

    cumulative_pass(
        diag,
        "P",
        pump_gates
    )

    pump_valid = all(
        condition for _, condition in pump_gates
    )

    diag["PUMP_FINAL"] = pump_valid

    if pump_valid:
        signals.append("PUMP")

    # =====================================================
    # HUNTER
    # =====================================================

    previous_atr = safe_float(previous["atr"])

    body = close - open_price

    support_distance = (
        (close - support) / support * 100
        if support > 0
        else 999
    )

    recent_squeeze = bool(
        df["compression"]
        .iloc[-11:-1]
        .any()
    )

    prior_range_high_10 = (
        df["high"].iloc[
            -HUNTER_RANGE_LOOKBACK - 1:-1
        ].max()
        if len(df) > HUNTER_RANGE_LOOKBACK
        else np.nan
    )

    prior_24_low = (
        df["low"].iloc[-25:-1].min()
        if len(df) >= 25
        else np.nan
    )

    rise_before = (
        (
            safe_float(previous["close"])
            / prior_24_low - 1
        ) * 100
        if prior_24_low > 0
        else 999
    )

    # Fresh break above previous 10-candle range.
    previous_close = safe_float(previous["close"])

    range_break_10 = (
        np.isfinite(prior_range_high_10)
        and close > prior_range_high_10
        and previous_close <= prior_range_high_10
    )

    explosive_candle = (
        previous_atr > 0
        and body >= previous_atr * HUNTER_BODY_ATR
        and close_position >= HUNTER_CLOSE_POS
    )

    hunter_structure = (
        bos or range_break_10
    )

    h_squeeze = recent_squeeze

    h_support = (
        support_distance <= HUNTER_MAX_DIST
    )

    h_explosive = explosive_candle

    h_rvol = (
        rvol >= HUNTER_VOL_MULT
    )

    h_structure = hunter_structure

    h_rise = (
        rise_before <= HUNTER_MAX_RISE
    )

    h_htf = (
        htf_score >= 1
    )

    hunter_gates = [
        ("SQUEEZE", h_squeeze),
        ("SUPPORT", h_support),
        ("EXPLOSIVE", h_explosive),
        ("RVOL", h_rvol),
        ("STRUCTURE", h_structure),
        ("RISE", h_rise),
        ("HTF", h_htf),
    ]

    for key, value in [
        ("H_SQUEEZE", h_squeeze),
        ("H_SUPPORT", h_support),
        ("H_EXPLOSIVE", h_explosive),
        ("H_RVOL", h_rvol),
        ("H_STRUCTURE", h_structure),
        ("H_RISE", h_rise),
        ("H_HTF", h_htf),
        ("HUNTER_SQUEEZE", h_squeeze),
        ("HUNTER_SUPPORT", h_support),
        ("HUNTER_EXPLOSIVE", h_explosive),
        ("HUNTER_RVOL", h_rvol),
        ("HUNTER_STRUCTURE", h_structure),
        ("HUNTER_RISE", h_rise),
    ]:

        set_diag(diag, key, value)

    cumulative_pass(
        diag,
        "H",
        hunter_gates
    )

    hunter_valid = all(
        condition for _, condition in hunter_gates
    )

    diag["HUNTER_FINAL"] = hunter_valid

    if hunter_valid:
        signals.append("HUNTER")

    hunter_sl = (
        close - atr * 1.5
        if atr > 0
        else 0
    )

    hunter_tp = (
        close + atr * 3.0
        if atr > 0
        else 0
    )

    # =====================================================
    # RANGE BREAK
    # =====================================================

    prior_20_high = (
        df["high"].iloc[
            -RANGE_BREAK_LOOKBACK - 1:-1
        ].max()
        if len(df) > RANGE_BREAK_LOOKBACK
        else np.nan
    )

    range_break_level = (
        np.isfinite(prior_20_high)
        and close > prior_20_high
        and previous_close <= prior_20_high
    )

    r_level = range_break_level
    r_rvol = rvol >= RANGE_BREAK_MIN_RVOL
    r_bullish = bullish
    r_close_pos = close_position >= 0.60
    r_rsi = 45 <= rsi <= 78
    r_htf = htf_score >= 2

    range_gates = [
        ("LEVEL", r_level),
        ("RVOL", r_rvol),
        ("BULLISH", r_bullish),
        ("CLOSE_POS", r_close_pos),
        ("RSI", r_rsi),
        ("HTF", r_htf),
    ]

    for key, value in [
        ("R_LEVEL", r_level),
        ("R_RVOL", r_rvol),
        ("R_BULLISH", r_bullish),
        ("R_CLOSE_POS", r_close_pos),
        ("R_RSI", r_rsi),
        ("R_HTF", r_htf),
        ("RANGE_BREAK_LEVEL", r_level),
        ("RANGE_BREAK_RVOL", r_rvol),
    ]:

        set_diag(diag, key, value)

    cumulative_pass(
        diag,
        "R",
        range_gates
    )

    range_break_valid = all(
        condition for _, condition in range_gates
    )

    diag["RANGE_BREAK_FINAL"] = range_break_valid

    if range_break_valid:
        signals.append("RANGE BREAK")

    # =====================================================
    # WEEKLY / MONTHLY BO
    # =====================================================

    weekly_high = previous_period_high(
        df,
        "W"
    )

    monthly_high = previous_period_high(
        df_1d,
        "M"
    )

    weekly_break = (
        np.isfinite(weekly_high)
        and close > weekly_high
        and previous_close <= weekly_high
    )

    monthly_break = (
        np.isfinite(monthly_high)
        and close > monthly_high
        and previous_close <= monthly_high
    )

    bo_level = (
        weekly_break or monthly_break
    )

    bo_rvol = rvol > 1.3
    bo_bullish = bullish
    bo_htf = htf_score >= 2

    bo_gates = [
        ("LEVEL", bo_level),
        ("RVOL", bo_rvol),
        ("BULLISH", bo_bullish),
        ("HTF", bo_htf),
    ]

    for key, value in [
        ("BO_LEVEL", bo_level),
        ("BO_RVOL", bo_rvol),
        ("BO_BULLISH", bo_bullish),
        ("BO_HTF", bo_htf),
    ]:

        set_diag(diag, key, value)

    cumulative_pass(
        diag,
        "BO",
        bo_gates
    )

    bo_valid = all(
        condition for _, condition in bo_gates
    )

    diag["BO_FINAL"] = bo_valid

    if bo_valid:
        signals.append("BO")

    # =====================================================
    # RESULT
    # =====================================================

    return {

        "signals": signals,
        "diagnostics": diag,

        "price": close,
        "rsi": rsi,
        "rvol": rvol,
        "adx": adx,
        "atr": atr,

        "support": support,
        "support_distance": support_distance,

        "pine_htf_bull": above_ema200,

        "htf_4h_bull": htf_4h_bull,

        "htf_4h_ema200_bull": (
            safe_float(htf["close"])
            > safe_float(htf["ema200"])
        ),

        "daily_bull": daily_bull,

        "htf_score": htf_score,

        "bos": bos,
        "sweep": recent_sweep,
        "higher_low": higher_low,
        "recent_higher_low": recent_higher_low,
        "ob_retest": ob_retest,

        "compression": compression,
        "recent_compression": recent_compression,
        "ichi_bull": ichi_bull,

        "early_score": early_score,

        "hunter_sl": hunter_sl,
        "hunter_tp": hunter_tp,

        "weekly_high": weekly_high,
        "monthly_high": monthly_high,

        "timestamp": int(row["timestamp"])
    }


# =========================================================
# SIGNAL STRENGTH
# =========================================================

def calculate_signal_strength(result):

    weights = {
        "EARLY E": 15,
        "EARLY⚡": 10,
        "BOS BUY": 20,
        "PUMP": 25,
        "HUNTER": 25,
        "RANGE BREAK": 20,
        "BO": 15
    }

    score = sum(
        weights.get(signal, 0)
        for signal in result["signals"]
    )

    score += min(
        max((result["rvol"] - 1) * 10, 0),
        15
    )

    score += min(
        max((result["adx"] - 20) * 0.5, 0),
        10
    )

    score += (
        8 if result["htf_4h_bull"] else 0
    )

    score += (
        7 if result["daily_bull"] else 0
    )

    score += (
        5 if result["ichi_bull"] else 0
    )

    score += (
        5 if result["bos"] else 0
    )

    score += (
        5 if result["sweep"] else 0
    )

    score += (
        3 if result["recent_higher_low"] else 0
    )

    return min(int(score), 100)


# =========================================================
# TELEGRAM
# =========================================================

def send_telegram(message):

    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:

        log.error(
            "Telegram token or chat ID missing"
        )

        return False

    try:

        response = SESSION.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",

            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": message,
                "parse_mode": "HTML",
                "disable_web_page_preview": True
            },

            timeout=20
        )

        response.raise_for_status()

        data = response.json()

        if not data.get("ok", False):

            log.error(
                "Telegram API rejected message: %s",
                data
            )

            return False

        return True

    except Exception as exc:

        log.error(
            "Telegram send failed: %s",
            str(exc)[:250]
        )

        return False


def format_message(symbol, result):

    strength = calculate_signal_strength(result)

    vol_icon = (
        "🟢" if result["rvol"] >= 1.5
        else "🟡" if result["rvol"] >= 1.0
        else "🔴"
    )

    str_icon = (
        "🟢" if strength >= 70
        else "🟡" if strength >= 45
        else "🔴"
    )

    signal_names = {

        "EARLY E": "🟡 EARLY E",
        "EARLY⚡": "⚡ EARLY WARNING",
        "BOS BUY": "🔥 BOS BUY",
        "PUMP": "🚀 PUMP",
        "HUNTER": "🏹 HUNTER",
        "RANGE BREAK": "📈 RANGE BREAK",
        "BO": "💥 WEEKLY / MONTHLY BO"
    }

    signal_text = " | ".join(
        signal_names.get(signal, signal)
        for signal in result["signals"]
    )

    message = (

        f"🚀 <b>PUMP HUNTER PRO V19</b>\n"

        f"━━━━━━━━━━━━━━\n"

        f"🔥 <b>{symbol}/USDT</b>\n"

        f"🟢 LONG\n"

        f"💰 Price: {result['price']:.10g}\n"

        f"━━━━━━━━━━━━━━\n"

        f"🎯 {signal_text}\n"

        f"━━━━━━━━━━━━━━\n"

        f"📊 RSI: {result['rsi']:.1f}\n"

        f"📈 Volume: {vol_icon} "
        f"<b>{result['rvol']:.2f}x</b>\n"

        f"💪 Strength: {str_icon} "
        f"<b>{strength}/100</b>\n"

        f"🕓 4H: "
        f"{'🟢 BULLISH' if result['htf_4h_bull'] else '🔴 BEARISH'}\n"

        f"📅 1D: "
        f"{'🟢 BULLISH' if result['daily_bull'] else '🔴 BEARISH'}\n"

        f"━━━━━━━━━━━━━━\n"

        f"🏦 OKX | CLOSED 1H + 4H"
    )

    if "HUNTER" in result["signals"]:

        message += (

            f"\n━━━━━━━━━━━━━━\n"

            f"🛑 SL: {result['hunter_sl']:.10g}\n"

            f"🎯 TP: {result['hunter_tp']:.10g}"
        )

    return message


# =========================================================
# SYMBOL ANALYSIS
# =========================================================

def analyze_symbol(item):

    try:

        df_1h = fetch_okx_candles(
            item["inst_id"],
            TIMEFRAME_1H,
            OHLC_LIMIT
        )

        df_4h = fetch_okx_candles(
            item["inst_id"],
            TIMEFRAME_4H,
            OHLC_LIMIT
        )

        df_1d = fetch_okx_candles(
            item["inst_id"],
            TIMEFRAME_1D,
            DAILY_LIMIT
        )

        result = analyze_signal(
            df_1h,
            df_4h,
            df_1d
        )

        if result and item["price"] > 0:

            gap = (
                abs(item["price"] - result["price"])
                / result["price"]
            )

            if gap > PRICE_GAP_LIMIT:

                return {
                    "symbol": item["base"],
                    "error": (
                        f"Price gap: {gap * 100:.2f}%"
                    )
                }

        return {
            "symbol": item["base"],
            "result": result
        }

    except Exception as exc:

        return {
            "symbol": item["base"],
            "error": (
                f"{type(exc).__name__}: {str(exc)}"
            )
        }


# =========================================================
# DIAGNOSTIC REPORT
# =========================================================

DIAG_GROUPS = {

    "HTF CONTEXT": [
        "HTF_GE_1",
        "HTF_GE_2"
    ],

    "EARLY E - INDIVIDUAL GATES": [
        "E_RVOL",
        "E_ADX",
        "E_RSI",
        "E_EMA50",
        "E_BULLISH",
        "E_SCORE",
        "E_HTF",
        "EARLY_STRUCTURE",
        "EARLY_VOLUME_SCORE",
        "EARLY_COMPRESSION_SCORE",
        "EARLY_SCORE_GE_2"
    ],

    "EARLY E - CUMULATIVE": [
        "E_PASS_01_RVOL",
        "E_PASS_02_ADX",
        "E_PASS_03_RSI",
        "E_PASS_04_EMA50",
        "E_PASS_05_BULLISH",
        "E_PASS_06_SCORE",
        "E_PASS_07_HTF",
        "EARLY_FINAL"
    ],

    "EARLY WARNING - INDIVIDUAL": [
        "W_STRUCTURE",
        "W_RSI",
        "W_RVOL",
        "W_BULLISH",
        "W_CLOSE_POS",
        "W_EMA50",
        "W_HTF"
    ],

    "EARLY WARNING - CUMULATIVE": [
        "W_PASS_01_STRUCTURE",
        "W_PASS_02_RSI",
        "W_PASS_03_RVOL",
        "W_PASS_04_BULLISH",
        "W_PASS_05_CLOSE_POS",
        "W_PASS_06_EMA50",
        "W_PASS_07_HTF",
        "WARNING_FINAL"
    ],

    "BOS BUY - INDIVIDUAL": [
        "B_STRUCTURE",
        "B_BOS",
        "B_BULLISH",
        "B_HTF"
    ],

    "BOS BUY - CUMULATIVE": [
        "B_PASS_01_STRUCTURE",
        "B_PASS_02_BOS",
        "B_PASS_03_BULLISH",
        "B_PASS_04_HTF",
        "BOS_BUY_FINAL"
    ],

    "PUMP - INDIVIDUAL": [
        "P_BOS",
        "P_RSI",
        "P_RVOL",
        "P_HTF"
    ],

    "PUMP - CUMULATIVE": [
        "P_PASS_01_BOS",
        "P_PASS_02_RSI",
        "P_PASS_03_RVOL",
        "P_PASS_04_HTF",
        "PUMP_FINAL"
    ],

    "HUNTER - INDIVIDUAL": [
        "H_SQUEEZE",
        "H_SUPPORT",
        "H_EXPLOSIVE",
        "H_RVOL",
        "H_STRUCTURE",
        "H_RISE",
        "H_HTF"
    ],

    "HUNTER - CUMULATIVE": [
        "H_PASS_01_SQUEEZE",
        "H_PASS_02_SUPPORT",
        "H_PASS_03_EXPLOSIVE",
        "H_PASS_04_RVOL",
        "H_PASS_05_STRUCTURE",
        "H_PASS_06_RISE",
        "H_PASS_07_HTF",
        "HUNTER_FINAL"
    ],

    "RANGE BREAK - INDIVIDUAL": [
        "R_LEVEL",
        "R_RVOL",
        "R_BULLISH",
        "R_CLOSE_POS",
        "R_RSI",
        "R_HTF"
    ],

    "RANGE BREAK - CUMULATIVE": [
        "R_PASS_01_LEVEL",
        "R_PASS_02_RVOL",
        "R_PASS_03_BULLISH",
        "R_PASS_04_CLOSE_POS",
        "R_PASS_05_RSI",
        "R_PASS_06_HTF",
        "RANGE_BREAK_FINAL"
    ],

    "BO - INDIVIDUAL": [
        "BO_LEVEL",
        "BO_RVOL",
        "BO_BULLISH",
        "BO_HTF"
    ],

    "BO - CUMULATIVE": [
        "BO_PASS_01_LEVEL",
        "BO_PASS_02_RVOL",
        "BO_PASS_03_BULLISH",
        "BO_PASS_04_HTF",
        "BO_FINAL"
    ]
}


def print_diagnostic_report(diag_counts, total):

    log.info(
        "================ DIAGNOSTIC REPORT V19 ================"
    )

    log.info(
        "Successfully analyzed symbols: %s",
        total
    )

    for group_name, keys in DIAG_GROUPS.items():

        log.info(
            "--------------- %s ---------------",
            group_name
        )

        for key in keys:

            count = diag_counts.get(key, 0)

            log.info(
                "DIAG | %-30s | %3s / %s | %5.1f%%",
                key,
                count,
                total,
                percent(count, total)
            )

    log.info(
        "================ END DIAGNOSTIC REPORT ================"
    )


# =========================================================
# MAIN
# =========================================================

def main():

    start_time = time.time()

    log.info(
        "============== %s ==============",
        VERSION
    )

    log.info(
        "TELEGRAM CONFIG | TOKEN: %s | CHAT_ID: %s",
        "OK" if TELEGRAM_TOKEN else "MISSING",
        "OK" if TELEGRAM_CHAT_ID else "MISSING"
    )

    log.info(
        "TELEGRAM READY: %s",
        bool(TELEGRAM_TOKEN and TELEGRAM_CHAT_ID)
    )

    okx_symbols = get_okx_usdt_swaps()

    tickers = get_okx_tickers()

    log.info(
        "OKX contracts with ticker: %s",
        len(tickers)
    )

    selected = select_top_symbols(
        okx_symbols,
        tickers
    )

    if not selected:
        raise RuntimeError("No symbols available")

    log.info(
        "Selected top symbols: %s",
        len(selected)
    )

    scanned = 0
    errors = 0

    candidate_symbols = 0

    signals_sent = 0
    telegram_messages_sent = 0
    messages_failed = 0

    diag_counts = {
        key: 0
        for key in DIAG_KEYS
    }

    signal_counts = {

        "EARLY E": 0,
        "EARLY⚡": 0,
        "BOS BUY": 0,
        "PUMP": 0,
        "HUNTER": 0,
        "RANGE BREAK": 0,
        "BO": 0
    }

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    ) as executor:

        futures = {

            executor.submit(
                analyze_symbol,
                item
            ): item

            for item in selected
        }

        for future in as_completed(futures):

            try:

                output = future.result()

                if not output:
                    continue

                if "error" in output:

                    errors += 1

                    log.warning(
                        "SCAN ERROR | %s | %s",
                        output["symbol"],
                        output["error"]
                    )

                    continue

                scanned += 1

                result = output["result"]

                # Diagnostic counters
                for key, value in result["diagnostics"].items():

                    if value:
                        diag_counts[key] += 1

                if not result["signals"]:
                    continue

                candidate_symbols += 1

                for signal in result["signals"]:

                    signal_counts[signal] += 1

                message = format_message(
                    output["symbol"],
                    result
                )

                if send_telegram(message):

                    telegram_messages_sent += 1

                    signals_sent += len(
                        result["signals"]
                    )

                    log.info(
                        "TELEGRAM SENT | %s | %s",
                        output["symbol"],
                        ",".join(result["signals"])
                    )

                else:

                    messages_failed += 1

                    log.error(
                        "TELEGRAM FAILED | %s",
                        output["symbol"]
                    )

            except Exception as exc:

                errors += 1

                log.exception(
                    "FUTURE ERROR: %s",
                    str(exc)[:250]
                )

    # Diagnostics
    print_diagnostic_report(
        diag_counts,
        scanned
    )

    # Signal counts
    log.info(
        "================ SIGNAL COUNTS ================"
    )

    for signal, count in signal_counts.items():

        log.info(
            "SIGNAL | %-15s | %s",
            signal,
            count
        )

    # Final results
    log.info(
        "================ SCAN RESULTS ================"
    )

    log.info(
        "OKX active USDT perpetual: %s",
        len(okx_symbols)
    )

    log.info(
        "Selected: %s",
        len(selected)
    )

    log.info(
        "Scanned: %s | Errors: %s",
        scanned,
        errors
    )

    log.info(
        "Candidate symbols: %s",
        candidate_symbols
    )

    log.info(
        "Telegram messages sent: %s",
        telegram_messages_sent
    )

    log.info(
        "Signals sent: %s",
        signals_sent
    )

    log.info(
        "Telegram failed messages: %s",
        messages_failed
    )

    log.info(
        "Duration: %.1f seconds",
        time.time() - start_time
    )

    log.info(
        "================ SCAN COMPLETE ================"
    )


if __name__ == "__main__":
    main()
