
import os
import time
import logging
import requests
import numpy as np
import pandas as pd

from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================================================
# PUMP HUNTER OKX PRO V17 DIAGNOSTIC
# LONG ONLY | OKX USDT PERPETUAL
# CLOSED 1H + 4H + 1D
# ALL QUALIFIED RESULTS SENT EVERY SCAN
# =========================================================

VERSION = "PUMP HUNTER OKX PRO V17 DIAGNOSTIC"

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

# Pine settings
SUPPORT_LENGTH = 30
PIVOT_LENGTH = 5
SWEEP_BARS = 10

VOL_EARLY = 1.2
EARLY_SCORE_MIN = 2

HUNTER_VOL_MULT = 2.5
HUNTER_BODY_ATR = 1.5
HUNTER_MAX_DIST = 5.0
HUNTER_MAX_RISE = 10.0
HUNTER_CLOSE_POS = 0.70

# =========================================================
# LOGGING
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

log = logging.getLogger(VERSION)

# =========================================================
# TELEGRAM
# =========================================================

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

log.info(
    "TELEGRAM CONFIG | TOKEN: %s | CHAT_ID: %s",
    "OK" if TELEGRAM_TOKEN else "MISSING",
    "OK" if TELEGRAM_CHAT_ID else "MISSING"
)

# =========================================================
# HTTP SESSION
# =========================================================

SESSION = requests.Session()

SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 PUMP-HUNTER/17.0",
    "Accept": "application/json",
})

# =========================================================
# GENERAL HELPERS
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
                log.warning("OKX rate limit: waiting %s seconds", wait)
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
                        f"OKX API error: {api_code} | {data.get('msg', '')}"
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

    raise RuntimeError(f"GET failed: {url} | {last_error}")


def rows_from_response(data):

    if isinstance(data, list):
        return data

    if not isinstance(data, dict):
        return []

    for key in ("data", "result", "list", "rows", "tickers"):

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


# =========================================================
# OKX ACTIVE USDT PERPETUAL CONTRACTS
# =========================================================

def get_okx_usdt_swaps():

    url = f"{OKX_BASE}/api/v5/public/instruments"

    data = get_json(url, params={"instType": "SWAP"})

    rows = rows_from_response(data)
    symbols = {}

    for row in rows:

        if not isinstance(row, dict):
            continue

        inst_id = str(row.get("instId", "")).upper()
        settle = str(row.get("settleCcy", "")).upper()
        state = str(row.get("state", "")).lower()

        if not inst_id.endswith("-USDT-SWAP"):
            continue

        if settle != "USDT" or state != "live":
            continue

        base = str(row.get("baseCcy", "")).upper().strip()

        if not base:
            base = inst_id.split("-")[0]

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


# =========================================================
# OKX TICKERS
# =========================================================

def get_okx_tickers():

    url = f"{OKX_BASE}/api/v5/market/tickers"

    data = get_json(url, params={"instType": "SWAP"})

    rows = rows_from_response(data)
    result = {}

    for row in rows:

        if not isinstance(row, dict):
            continue

        inst_id = str(row.get("instId", "")).upper()

        if not inst_id.endswith("-USDT-SWAP"):
            continue

        last = safe_float(row.get("last"))
        quote_volume = safe_float(row.get("volCcy24h"))

        if last <= 0:
            continue

        result[inst_id] = {
            "price": last,
            "volume": quote_volume
        }

    return result


def select_top_symbols(okx_symbols, tickers):

    selected = []

    for base, inst_id in okx_symbols.items():

        ticker = tickers.get(inst_id)

        if not ticker:
            continue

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


# =========================================================
# OKX CLOSED CANDLES
# =========================================================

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
        "1H": 60 * 60 * 1000,
        "4H": 4 * 60 * 60 * 1000,
        "1D": 24 * 60 * 60 * 1000
    }

    if timeframe not in durations:
        raise ValueError(f"Unsupported timeframe: {timeframe}")

    now_ms = int(time.time() * 1000)
    duration_ms = durations[timeframe]

    candles = []

    for row in rows:

        if not isinstance(row, list) or len(row) < 9:
            continue

        timestamp = safe_float(row[0])

        if timestamp <= 0:
            continue

        # Confirmed closed candles only.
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

    df = df.drop_duplicates(
        subset=["timestamp"]
    )

    df = df.sort_values(
        "timestamp"
    ).reset_index(drop=True)

    minimum = {
        "1H": MIN_CANDLES_1H,
        "4H": MIN_CANDLES_4H,
        "1D": MIN_CANDLES_1D
    }[timeframe]

    if len(df) < minimum:
        raise RuntimeError(
            f"Insufficient {timeframe} candles: {len(df)} / {minimum}"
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
        avg_gain /
        avg_loss.replace(0, np.nan)
    )

    result = 100 - (100 / (1 + rs))
    result = result.where(avg_loss != 0, 100)
    result = result.where(avg_gain != 0, 0)

    return result


def calculate_atr(df, length=14):

    prev_close = df["close"].shift(1)

    tr = pd.concat(
        [
            df["high"] - df["low"],
            (df["high"] - prev_close).abs(),
            (df["low"] - prev_close).abs()
        ],
        axis=1
    ).max(axis=1)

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
        df["volume"] /
        df["vol_ma"].replace(0, np.nan)
    )

    df["support"] = df["low"].rolling(
        SUPPORT_LENGTH
    ).min()

    atr_average = df["atr"].rolling(20).mean()

    atr_compression = (
        df["atr"] < atr_average * 0.95
    )

    middle = df["close"].rolling(20).mean()
    deviation = df["close"].rolling(20).std(ddof=0)

    bb_width = (
        4 * deviation /
        middle.replace(0, np.nan)
    )

    bb_average = bb_width.rolling(20).mean()

    bb_compression = (
        bb_width < bb_average * 0.85
    )

    df["compression"] = (
        atr_compression | bb_compression
    ).fillna(False)

    candle_range = (
        df["high"] - df["low"]
    ).replace(0, np.nan)

    df["close_position"] = (
        (df["close"] - df["low"]) /
        candle_range
    )

    df["bullish"] = df["close"] > df["open"]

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

        if i >= 20:

            prior_low = df["low"].iloc[i - 20:i].min()

            if np.isfinite(last_low):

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

    # Diagnostic only: recent HL is measured separately.
    # Original signal logic continues to use current-bar higher_low.
    df["recent_higher_low"] = (
        pd.Series(higher_low, index=df.index)
        .rolling(SWEEP_BARS, min_periods=1)
        .max()
        .fillna(0)
        .astype(bool)
    )

    return df


# =========================================================
# BULLISH ORDER BLOCK
# =========================================================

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

            valid_bos = bool(df["bos"].iloc[i])
            bullish = bool(df["bullish"].iloc[i])

            body = (
                df["close"].iloc[i] -
                df["open"].iloc[i]
            )

            atr_value = df["atr"].iloc[i]
            vol_ma = df["vol_ma"].iloc[i]
            volume = df["volume"].iloc[i]

            valid_ob = (
                valid_bos
                and bullish
                and np.isfinite(atr_value)
                and body >= 0.5 * atr_value
                and np.isfinite(vol_ma)
                and volume >= 1.2 * vol_ma
            )

            if valid_ob:

                for j in range(i - 1, max(-1, i - 11), -1):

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
    )

    dates = dates.tz_convert(None)

    if period == "W":
        period_keys = dates.to_period("W-SUN")
    elif period == "M":
        period_keys = dates.to_period("M")
    else:
        return np.nan

    temp["_period"] = period_keys
    current_period = period_keys[-1]

    completed = temp[
        temp["_period"] < current_period
    ]

    if completed.empty:
        return np.nan

    grouped = (
        completed.groupby("_period")["high"]
        .max()
        .sort_index()
    )

    if grouped.empty:
        return np.nan

    return float(grouped.iloc[-1])


# =========================================================
# SIGNAL ANALYSIS + DIAGNOSTICS
# =========================================================

def analyze_signal(df_1h, df_4h, df_1d):

    df = add_indicators(df_1h)
    df = add_structure(df)
    df = add_order_block(df)

    if len(df) < 2:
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

    close_position = safe_float(row["close_position"])

    bullish = close > open_price

    bos = safe_bool(row["bos"])
    recent_sweep = safe_bool(row["recent_sweep"])
    higher_low = safe_bool(row["higher_low"])
    recent_higher_low = safe_bool(row["recent_higher_low"])
    ob_retest = safe_bool(row["ob_retest"])
    compression = safe_bool(row["compression"])
    ichi_bull = safe_bool(row["ichi_bull"])

    above_ema50 = close > safe_float(row["ema50"])
    above_ema200 = close > safe_float(row["ema200"])

    pine_htf_bull = above_ema200

    signals = []

    # -----------------------------------------------------
    # EARLY E
    # -----------------------------------------------------

    structure_score = int(
        recent_sweep or higher_low or bos
    )

    volume_ok = (
        rvol >= VOL_EARLY
        and bullish
        and close_position >= 0.60
    )

    volume_score = int(volume_ok)
    compression_score = int(compression)

    early_score = (
        structure_score
        + volume_score
        + compression_score
    )

    early_rvol_ok = rvol >= 0.80
    early_adx_ok = adx >= 18
    early_rsi_ok = 40 <= rsi <= 78
    early_ema200_ok = pine_htf_bull
    early_ema50_ok = above_ema50
    early_bullish_ok = bullish
    early_score_ok = early_score >= EARLY_SCORE_MIN

    early_valid = (
        early_rvol_ok
        and early_adx_ok
        and early_rsi_ok
        and early_ema200_ok
        and early_ema50_ok
        and early_bullish_ok
        and early_score_ok
    )

    if early_valid:
        signals.append("EARLY E")

    # -----------------------------------------------------
    # BOS BUY
    # -----------------------------------------------------

    bos_buy_structure_ok = recent_sweep or higher_low
    bos_buy_bos_ok = bos
    bos_buy_bullish_ok = bullish

    bos_buy_valid = (
        bos_buy_structure_ok
        and bos_buy_bos_ok
        and bos_buy_bullish_ok
    )

    if bos_buy_valid:
        signals.append("BOS BUY")

    # -----------------------------------------------------
    # PUMP
    # -----------------------------------------------------

    pump_bos_ok = bos
    pump_rsi_ok = 45 <= rsi <= 75
    pump_rvol_ok = rvol >= 1.3
    pump_ema200_ok = pine_htf_bull

    pump_valid = (
        pump_bos_ok
        and pump_rsi_ok
        and pump_rvol_ok
        and pump_ema200_ok
    )

    if pump_valid:
        signals.append("PUMP")

    # -----------------------------------------------------
    # EARLY WARNING
    # -----------------------------------------------------

    warning_structure_ok = (
        recent_sweep or higher_low or ob_retest
    )

    warning_rsi_ok = 45 <= rsi <= 75
    warning_rvol_ok = rvol >= 1.0
    warning_bullish_ok = bullish
    warning_close_pos_ok = close_position >= 0.60
    warning_ema200_ok = pine_htf_bull

    early_warning_valid = (
        warning_structure_ok
        and warning_rsi_ok
        and warning_rvol_ok
        and warning_bullish_ok
        and warning_close_pos_ok
        and warning_ema200_ok
    )

    if early_warning_valid:
        signals.append("EARLY⚡")

    # -----------------------------------------------------
    # HUNTER
    # -----------------------------------------------------

    previous_atr = safe_float(previous["atr"])
    body = close - open_price

    support_distance = (
        (close - support) / support * 100
        if support > 0
        else 999
    )

    recent_squeeze = (
        df["compression"]
        .iloc[max(0, len(df) - 11):-1]
        .any()
    )

    prior_range_high = (
        df["high"].iloc[-11:-1].max()
        if len(df) >= 11
        else np.nan
    )

    prior_24_low = (
        df["low"].iloc[-25:-1].min()
        if len(df) >= 25
        else np.nan
    )

    previous_close = safe_float(previous["close"])

    rise_before = (
        (previous_close / prior_24_low - 1) * 100
        if prior_24_low > 0
        else 999
    )

    range_break = (
        np.isfinite(prior_range_high)
        and close > prior_range_high
    )

    hunter_structure = bos or range_break

    explosive_candle = (
        previous_atr > 0
        and body >= previous_atr * HUNTER_BODY_ATR
        and close_position >= HUNTER_CLOSE_POS
    )

    hunter_squeeze_ok = bool(recent_squeeze)
    hunter_support_ok = support_distance <= HUNTER_MAX_DIST
    hunter_explosive_ok = bool(explosive_candle)
    hunter_rvol_ok = rvol >= HUNTER_VOL_MULT
    hunter_structure_ok = bool(hunter_structure)
    hunter_rise_ok = rise_before <= HUNTER_MAX_RISE

    hunter_valid = (
        hunter_squeeze_ok
        and hunter_support_ok
        and hunter_explosive_ok
        and hunter_rvol_ok
        and hunter_structure_ok
        and hunter_rise_ok
    )

    if hunter_valid:
        signals.append("HUNTER")

    hunter_sl = (
        close - atr * 1.5
        if atr > 0
        else 0
    )

    hunter_tp = (
        close + atr * 1.5 * 2.0
        if atr > 0
        else 0
    )

    # -----------------------------------------------------
    # WEEKLY / MONTHLY BREAKOUT
    # -----------------------------------------------------

    weekly_high = previous_period_high(df_1h, "W")
    monthly_high = previous_period_high(df_1d, "M")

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

    breakout_level_ok = weekly_break or monthly_break
    breakout_rvol_ok = rvol > 1.5
    breakout_bullish_ok = bullish

    breakout_valid = (
        breakout_level_ok
        and breakout_rvol_ok
        and breakout_bullish_ok
    )

    if breakout_valid:
        signals.append("BO")

    # -----------------------------------------------------
    # 4H CONTEXT
    # -----------------------------------------------------

    htf = add_indicators(df_4h)
    htf_row = htf.iloc[-1]

    htf_4h_bull = (
        safe_float(htf_row["close"])
        > safe_float(htf_row["ema50"])
    )

    htf_4h_ema200_bull = (
        safe_float(htf_row["close"])
        > safe_float(htf_row["ema200"])
    )

    # -----------------------------------------------------
    # DAILY CONTEXT
    # -----------------------------------------------------

    daily = add_indicators(df_1d)
    daily_row = daily.iloc[-1]

    daily_bull = (
        safe_float(daily_row["close"])
        > safe_float(daily_row["ema50"])
    )

    # -----------------------------------------------------
    # DIAGNOSTIC CONDITIONS
    # -----------------------------------------------------

    diagnostics = {
        # General market conditions
        "RSI_40_78": 40 <= rsi <= 78,
        "RSI_45_75": 45 <= rsi <= 75,
        "ADX_GE_18": adx >= 18,
        "ABOVE_EMA50": above_ema50,
        "ABOVE_EMA200": above_ema200,
        "RVOL_GE_0_8": rvol >= 0.80,
        "RVOL_GE_1_0": rvol >= 1.0,
        "RVOL_GE_1_2": rvol >= 1.2,
        "RVOL_GE_1_3": rvol >= 1.3,
        "RVOL_GE_1_5": rvol >= 1.5,
        "RVOL_GE_2_5": rvol >= 2.5,
        "BULLISH_CANDLE": bullish,
        "CLOSE_POS_GE_0_60": close_position >= 0.60,
        "CLOSE_POS_GE_0_70": close_position >= 0.70,

        # Structure
        "BOS": bos,
        "RECENT_SWEEP": recent_sweep,
        "HIGHER_LOW_CURRENT": higher_low,
        "HIGHER_LOW_RECENT_10": recent_higher_low,
        "OB_RETEST": ob_retest,
        "STRUCTURE_SWEEP_OR_HL_OR_BOS": bool(
            recent_sweep or higher_low or bos
        ),
        "STRUCTURE_SWEEP_OR_HL": bool(
            recent_sweep or higher_low
        ),

        # Compression
        "COMPRESSION_CURRENT": compression,
        "HUNTER_RECENT_SQUEEZE": bool(recent_squeeze),

        # EARLY E individual gates
        "EARLY_E_RVOL": early_rvol_ok,
        "EARLY_E_ADX": early_adx_ok,
        "EARLY_E_RSI": early_rsi_ok,
        "EARLY_E_EMA200": early_ema200_ok,
        "EARLY_E_EMA50": early_ema50_ok,
        "EARLY_E_BULLISH": early_bullish_ok,
        "EARLY_E_STRUCTURE_SCORE": bool(structure_score),
        "EARLY_E_VOLUME_SCORE": bool(volume_score),
        "EARLY_E_COMPRESSION_SCORE": bool(compression_score),
        "EARLY_E_SCORE_GE_2": early_score_ok,
        "EARLY_E_FINAL": early_valid,

        # BOS BUY individual gates
        "BOS_BUY_STRUCTURE": bos_buy_structure_ok,
        "BOS_BUY_BOS": bos_buy_bos_ok,
        "BOS_BUY_BULLISH": bos_buy_bullish_ok,
        "BOS_BUY_FINAL": bos_buy_valid,

        # PUMP individual gates
        "PUMP_BOS": pump_bos_ok,
        "PUMP_RSI": pump_rsi_ok,
        "PUMP_RVOL": pump_rvol_ok,
        "PUMP_EMA200": pump_ema200_ok,
        "PUMP_FINAL": pump_valid,

        # EARLY WARNING individual gates
        "WARNING_STRUCTURE": warning_structure_ok,
        "WARNING_RSI": warning_rsi_ok,
        "WARNING_RVOL": warning_rvol_ok,
        "WARNING_BULLISH": warning_bullish_ok,
        "WARNING_CLOSE_POSITION": warning_close_pos_ok,
        "WARNING_EMA200": warning_ema200_ok,
        "WARNING_FINAL": early_warning_valid,

        # HUNTER individual gates
        "HUNTER_SQUEEZE": hunter_squeeze_ok,
        "HUNTER_SUPPORT_DISTANCE": hunter_support_ok,
        "HUNTER_EXPLOSIVE_CANDLE": hunter_explosive_ok,
        "HUNTER_RVOL": hunter_rvol_ok,
        "HUNTER_STRUCTURE": hunter_structure_ok,
        "HUNTER_RISE_LIMIT": hunter_rise_ok,
        "HUNTER_FINAL": hunter_valid,

        # BO individual gates
        "BO_LEVEL": breakout_level_ok,
        "BO_RVOL": breakout_rvol_ok,
        "BO_BULLISH": breakout_bullish_ok,
        "BO_FINAL": breakout_valid,
    }

    return {
        "signals": signals,
        "diagnostics": diagnostics,

        "ichi_bull": ichi_bull,

        "price": close,
        "rsi": rsi,
        "rvol": rvol,
        "adx": adx,
        "atr": atr,

        "support": support,
        "support_distance": support_distance,

        "pine_htf_bull": pine_htf_bull,
        "htf_4h_bull": htf_4h_bull,
        "htf_4h_ema200_bull": htf_4h_ema200_bull,
        "daily_bull": daily_bull,

        "bos": bos,
        "sweep": recent_sweep,
        "higher_low": higher_low,
        "ob_retest": ob_retest,
        "compression": compression,

        "early_score": early_score,

        "hunter_sl": hunter_sl,
        "hunter_tp": hunter_tp,

        "weekly_high": weekly_high,
        "monthly_high": monthly_high,

        "timestamp": int(row["timestamp"])
    }


# =========================================================
# SIGNAL STRENGTH 0-100
# =========================================================

def calculate_signal_strength(result):

    weights = {
        "EARLY E": 15,
        "EARLY⚡": 10,
        "BOS BUY": 20,
        "PUMP": 25,
        "HUNTER": 25,
        "BO": 15
    }

    score = sum(
        weights.get(signal, 0)
        for signal in result["signals"]
    )

    rvol = result["rvol"]
    adx = result["adx"]

    score += min(max((rvol - 1) * 10, 0), 15)
    score += min(max((adx - 20) * 0.5, 0), 10)

    score += 8 if result["htf_4h_bull"] else 0
    score += 7 if result["daily_bull"] else 0
    score += 5 if result["ichi_bull"] else 0
    score += 5 if result["bos"] else 0
    score += 5 if result["sweep"] else 0

    return min(int(score), 100)


# =========================================================
# TELEGRAM
# =========================================================

def send_telegram(message):

    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:

        log.error(
            "TELEGRAM SEND BLOCKED | TOKEN: %s | CHAT_ID: %s",
            "OK" if TELEGRAM_TOKEN else "MISSING",
            "OK" if TELEGRAM_CHAT_ID else "MISSING"
        )

        return False

    url = (
        "https://api.telegram.org/"
        f"bot{TELEGRAM_TOKEN}/sendMessage"
    )

    try:

        response = SESSION.post(
            url,
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": message,
                "parse_mode": "HTML",
                "disable_web_page_preview": True
            },
            timeout=20
        )

        response.raise_for_status()
        result = response.json()

        if not result.get("ok"):
            log.error(
                "Telegram API rejected message: %s",
                str(result)[:500]
            )
            return False

        log.info("TELEGRAM MESSAGE ACCEPTED")
        return True

    except requests.exceptions.HTTPError as exc:

        status = (
            exc.response.status_code
            if exc.response is not None
            else "unknown"
        )

        log.error(
            "Telegram HTTP error | status=%s | %s",
            status,
            str(exc)[:300]
        )

        return False

    except Exception as exc:

        log.error(
            "Telegram send failed: %s",
            str(exc)[:300]
        )

        return False


# =========================================================
# MESSAGE FORMAT
# =========================================================

def format_message(symbol, result):

    rvol = result["rvol"]
    strength = calculate_signal_strength(result)

    if rvol >= 1.5:
        volume_icon = "🟢"
    elif rvol >= 1.0:
        volume_icon = "🟡"
    else:
        volume_icon = "🔴"

    if strength >= 70:
        strength_icon = "🟢"
    elif strength >= 45:
        strength_icon = "🟡"
    else:
        strength_icon = "🔴"

    signal_names = {
        "EARLY E": "🟡 EARLY E",
        "EARLY⚡": "⚡ EARLY WARNING",
        "BOS BUY": "🔥 BOS BUY",
        "PUMP": "🚀 PUMP",
        "HUNTER": "🏹 HUNTER",
        "BO": "📈 BREAKOUT"
    }

    signals_text = " | ".join(
        signal_names.get(signal, signal)
        for signal in result["signals"]
    )

    trend_4h = (
        "🟢 BULLISH"
        if result["htf_4h_bull"]
        else "🔴 BEARISH"
    )

    message = (
        f"🚀 <b>PUMP HUNTER PRO V17</b>\n"
        f"━━━━━━━━━━━━━━\n"
        f"🔥 <b>{symbol}/USDT</b>\n"
        f"🟢 LONG\n"
        f"💰 Price: {result['price']:.10g}\n"
        f"━━━━━━━━━━━━━━\n"
        f"🎯 {signals_text}\n"
        f"━━━━━━━━━━━━━━\n"
        f"📊 RSI: {result['rsi']:.1f}\n"
        f"📈 Volume: {volume_icon} "
        f"<b>{rvol:.2f}x</b>\n"
        f"💪 Strength: {strength_icon} "
        f"<b>{strength}/100</b>\n"
        f"🕓 4H: {trend_4h}\n"
        f"━━━━━━━━━━━━━━\n"
        f"🏦 OKX | 1H + 4H"
    )

    if "HUNTER" in result["signals"]:

        message += (
            f"\n━━━━━━━━━━━━━━"
            f"\n🛑 SL: {result['hunter_sl']:.10g}"
            f"\n🎯 TP: {result['hunter_tp']:.10g}"
        )

    return message


# =========================================================
# SYMBOL SCANNER
# =========================================================

def analyze_symbol(item):

    base = item["base"]
    inst_id = item["inst_id"]

    try:

        df_1h = fetch_okx_candles(
            inst_id,
            TIMEFRAME_1H,
            OHLC_LIMIT
        )

        df_4h = fetch_okx_candles(
            inst_id,
            TIMEFRAME_4H,
            OHLC_LIMIT
        )

        df_1d = fetch_okx_candles(
            inst_id,
            TIMEFRAME_1D,
            DAILY_LIMIT
        )

        result = analyze_signal(
            df_1h,
            df_4h,
            df_1d
        )

        current_price = item["price"]

        if current_price > 0:

            gap = (
                abs(current_price - result["price"])
                / result["price"]
            )

            if gap > PRICE_GAP_LIMIT:

                return {
                    "symbol": base,
                    "error": (
                        f"Price gap rejected: {gap * 100:.2f}%"
                    )
                }

        return {
            "symbol": base,
            "result": result
        }

    except Exception as exc:

        return {
            "symbol": base,
            "error": f"{type(exc).__name__}: {str(exc)}"
        }


# =========================================================
# DIAGNOSTIC REPORT
# =========================================================

def print_diagnostic_report(diagnostic_counts, scanned):

    log.info(
        "================ DIAGNOSTIC REPORT ================"
    )

    log.info("Successfully analyzed symbols: %s", scanned)

    if scanned == 0:
        log.warning("No symbols available for diagnostic analysis.")
        return

    sections = {
        "GENERAL CONDITIONS": [
            "RSI_40_78",
            "RSI_45_75",
            "ADX_GE_18",
            "ABOVE_EMA50",
            "ABOVE_EMA200",
            "RVOL_GE_0_8",
            "RVOL_GE_1_0",
            "RVOL_GE_1_2",
            "RVOL_GE_1_3",
            "RVOL_GE_1_5",
            "RVOL_GE_2_5",
            "BULLISH_CANDLE",
            "CLOSE_POS_GE_0_60",
            "CLOSE_POS_GE_0_70"
        ],

        "MARKET STRUCTURE": [
            "BOS",
            "RECENT_SWEEP",
            "HIGHER_LOW_CURRENT",
            "HIGHER_LOW_RECENT_10",
            "OB_RETEST",
            "STRUCTURE_SWEEP_OR_HL_OR_BOS",
            "STRUCTURE_SWEEP_OR_HL"
        ],

        "COMPRESSION": [
            "COMPRESSION_CURRENT",
            "HUNTER_RECENT_SQUEEZE"
        ],

        "EARLY E": [
            "EARLY_E_RVOL",
            "EARLY_E_ADX",
            "EARLY_E_RSI",
            "EARLY_E_EMA200",
            "EARLY_E_EMA50",
            "EARLY_E_BULLISH",
            "EARLY_E_STRUCTURE_SCORE",
            "EARLY_E_VOLUME_SCORE",
            "EARLY_E_COMPRESSION_SCORE",
            "EARLY_E_SCORE_GE_2",
            "EARLY_E_FINAL"
        ],

        "BOS BUY": [
            "BOS_BUY_STRUCTURE",
            "BOS_BUY_BOS",
            "BOS_BUY_BULLISH",
            "BOS_BUY_FINAL"
        ],

        "PUMP": [
            "PUMP_BOS",
            "PUMP_RSI",
            "PUMP_RVOL",
            "PUMP_EMA200",
            "PUMP_FINAL"
        ],

        "EARLY WARNING": [
            "WARNING_STRUCTURE",
            "WARNING_RSI",
            "WARNING_RVOL",
            "WARNING_BULLISH",
            "WARNING_CLOSE_POSITION",
            "WARNING_EMA200",
            "WARNING_FINAL"
        ],

        "HUNTER": [
            "HUNTER_SQUEEZE",
            "HUNTER_SUPPORT_DISTANCE",
            "HUNTER_EXPLOSIVE_CANDLE",
            "HUNTER_RVOL",
            "HUNTER_STRUCTURE",
            "HUNTER_RISE_LIMIT",
            "HUNTER_FINAL"
        ],

        "BREAKOUT": [
            "BO_LEVEL",
            "BO_RVOL",
            "BO_BULLISH",
            "BO_FINAL"
        ]
    }

    for section, keys in sections.items():

        log.info("--------------- %s ---------------", section)

        for key in keys:

            count = diagnostic_counts.get(key, 0)
            percentage = count / scanned * 100

            log.info(
                "DIAG | %-34s | %3s / %3s | %5.1f%%",
                key,
                count,
                scanned,
                percentage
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
        "TELEGRAM READY: %s",
        bool(TELEGRAM_TOKEN and TELEGRAM_CHAT_ID)
    )

    # 1. Active OKX USDT perpetual contracts.

    okx_symbols = get_okx_usdt_swaps()

    # 2. Market tickers.

    tickers = get_okx_tickers()

    # 3. Select top contracts by 24h volume.

    selected = select_top_symbols(
        okx_symbols,
        tickers
    )

    log.info(
        "OKX contracts with ticker: %s",
        sum(
            1 for inst_id in okx_symbols.values()
            if inst_id in tickers
        )
    )

    log.info(
        "Selected top symbols: %s",
        len(selected)
    )

    if not selected:
        raise RuntimeError(
            "No OKX USDT perpetual symbols available"
        )

    scanned = 0
    errors = 0
    signals_sent = 0
    signal_candidates = 0
    candidate_symbols = 0

    signal_counts = Counter()
    diagnostic_counts = Counter()

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    ) as executor:

        futures = {
            executor.submit(analyze_symbol, item): item
            for item in selected
        }

        for future in as_completed(futures):

            try:

                output = future.result()
                symbol = output["symbol"]

                if "error" in output:

                    errors += 1

                    log.warning(
                        "SCAN ERROR | %s | %s",
                        symbol,
                        output["error"]
                    )

                    continue

                scanned += 1

                result = output["result"]

                # Count all individual diagnostic conditions.
                for key, passed in result["diagnostics"].items():

                    if passed:
                        diagnostic_counts[key] += 1

                # No signal = no Telegram message.
                # ICHI alone does not qualify.

                if not result["signals"]:
                    continue

                candidate_symbols += 1

                signal_candidates += len(
                    result["signals"]
                )

                for signal in result["signals"]:
                    signal_counts[signal] += 1

                # Send ALL qualified signals every scan.
                # No duplicate filtering.
                # No cooldown filtering.
                # No signal_state.json dependency.

                message = format_message(
                    symbol,
                    result
                )

                if send_telegram(message):

                    signals_sent += len(
                        result["signals"]
                    )

                    log.info(
                        "SIGNAL SENT | %s | %s",
                        symbol,
                        ",".join(result["signals"])
                    )

                else:

                    log.error(
                        "SIGNAL NOT SENT | %s",
                        symbol
                    )

            except Exception as exc:

                errors += 1

                log.exception(
                    "Worker error: %s",
                    exc
                )

    # Diagnostic report after scan.
    print_diagnostic_report(
        diagnostic_counts,
        scanned
    )

    duration = time.time() - start_time

    log.info(
        "================ SCAN RESULTS ================"
    )

    log.info(
        "OKX active USDT perpetual: %s",
        len(okx_symbols)
    )

    log.info("Selected: %s", len(selected))
    log.info("Scanned: %s", scanned)
    log.info("Errors: %s", errors)

    log.info(
        "Candidate symbols: %s",
        candidate_symbols
    )

    log.info(
        "Signal candidates: %s",
        signal_candidates
    )

    for signal, count in signal_counts.most_common():

        log.info(
            "SIGNAL COUNT | %s | %s",
            signal,
            count
        )

    log.info(
        "Signals sent: %s",
        signals_sent
    )

    log.info(
        "Duration: %.1f seconds",
        duration
    )

    log.info(
        "================ SCAN COMPLETE ================"
    )


if __name__ == "__main__":
    main()
