
import os
import time
import json
import logging
import requests
import numpy as np
import pandas as pd

from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================================================
# PUMP HUNTER LBANK PRO V9
# LONG ONLY | CLOSED 1H + 4H
# LBank contracts and prices
# Candle priority: Gate -> Bitget -> OKX
# Correct exchange-specific OHLC normalization
# =========================================================

VERSION = "PUMP HUNTER LBANK PRO V9"

SCAN_TOP = 200
OHLC_LIMIT = 300
MIN_CANDLES = 220
MAX_WORKERS = 8

TIMEFRAME_1H = "1h"
TIMEFRAME_4H = "4h"

PRICE_GAP_LIMIT = 0.035

# EARLY E V9 filters
EARLY_MIN_RVOL = 0.80
EARLY_MIN_ADX = 18.0
EARLY_MIN_RSI = 40.0
EARLY_MAX_RSI = 75.0
EARLY_SCORE_MIN = 2

COOLDOWN = {
    "EARLY E": 8,
    "EARLY WARNING": 8,
    "BOS BUY": 10,
    "PUMP": 10,
    "HUNTER": 12,
    "BREAKOUT": 10,
}

STATE_FILE = "signal_state.json"

LBANK_BASE = "https://lbkperp.lbank.com"
GATE_BASE = "https://api.gateio.ws/api/v4"
BITGET_BASE = "https://api.bitget.com"
OKX_BASE = "https://www.okx.com"

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
CHAT_ID = os.getenv("CHAT_ID", "")

SESSION = requests.Session()
SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 PUMP-HUNTER-V9",
    "Accept": "application/json",
})

# Source symbol lists
SOURCE_SYMBOLS = {
    "Gate": None,
    "Bitget": None,
    "OKX": None,
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

log = logging.getLogger("PUMP-HUNTER")


# =========================================================
# HTTP HELPERS
# =========================================================

def get_json(url, params=None, timeout=20):
    response = SESSION.get(
        url,
        params=params,
        timeout=timeout,
    )

    response.raise_for_status()
    return response.json()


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

            for subkey in ("list", "rows", "data", "result"):

                subvalue = value.get(subkey)

                if isinstance(subvalue, list):
                    return subvalue

    return []


def safe_float(value, default=0.0):

    try:

        if value is None or value == "":
            return default

        result = float(value)

        if not np.isfinite(result):
            return default

        return result

    except (ValueError, TypeError):
        return default


def first_value(row, keys, default=None):

    for key in keys:

        if key in row and row[key] is not None:
            return row[key]

    return default


# =========================================================
# LBANK CONTRACTS
# =========================================================

def get_lbank_contracts():

    url = LBANK_BASE + "/cfd/openApi/v1/pub/instrument"

    data = get_json(
        url,
        params={"productGroup": "SwapU"},
    )

    rows = rows_from_response(data)

    if not rows:
        raise RuntimeError(
            "LBank instrument API returned no contracts"
        )

    contracts = []

    for row in rows:

        if not isinstance(row, dict):
            continue

        symbol = first_value(
            row,
            [
                "symbol",
                "instrumentId",
                "contractCode",
                "name",
            ],
        )

        if not symbol:
            continue

        symbol = (
            str(symbol)
            .upper()
            .replace("/", "")
            .replace("-", "")
            .replace("_", "")
        )

        base = first_value(
            row,
            [
                "baseCurrency",
                "baseCoin",
                "baseAsset",
            ],
        )

        quote = first_value(
            row,
            [
                "quoteCurrency",
                "quoteCoin",
                "quoteAsset",
            ],
            "USDT",
        )

        if str(quote).upper() != "USDT":
            continue

        if not symbol.endswith("USDT"):
            continue

        if base:
            base = str(base).upper()
        else:
            base = symbol[:-4]

        if not base:
            continue

        contracts.append({
            "symbol": symbol,
            "base": base,
            "quote": "USDT",
            "raw": row,
        })

    unique = {}

    for item in contracts:
        unique[item["symbol"]] = item

    result = list(unique.values())

    log.info(
        "LBank valid USDT contracts: %s",
        len(result),
    )

    return result


# =========================================================
# LBANK MARKET PRICES
# =========================================================

def get_lbank_prices():

    url = LBANK_BASE + "/cfd/openApi/v1/pub/marketData"

    data = get_json(
        url,
        params={"productGroup": "SwapU"},
    )

    rows = rows_from_response(data)

    prices = {}

    for row in rows:

        if not isinstance(row, dict):
            continue

        symbol = first_value(
            row,
            [
                "symbol",
                "instrumentId",
                "contractCode",
            ],
        )

        price = first_value(
            row,
            [
                "lastPrice",
                "last",
                "close",
                "price",
                "markPrice",
            ],
        )

        if not symbol or price is None:
            continue

        symbol = (
            str(symbol)
            .upper()
            .replace("/", "")
            .replace("-", "")
            .replace("_", "")
        )

        price = safe_float(price)

        if price > 0:
            prices[symbol] = price

    log.info(
        "LBank market prices: %s",
        len(prices),
    )

    return prices


# =========================================================
# SYMBOL MAPPING
# =========================================================

def gate_symbol(base):
    return base + "_USDT"


def bitget_symbol(base):
    return base + "USDT"


def okx_symbol(base):
    return base + "-USDT-SWAP"


# =========================================================
# EXCHANGE SYMBOL LISTS
# =========================================================

def get_gate_symbols():

    url = GATE_BASE + "/futures/usdt/contracts"

    rows = get_json(url)

    result = set()

    for row in rows:

        name = str(
            row.get("name", "")
        ).upper()

        if name.endswith("_USDT"):
            result.add(name)

    log.info(
        "Gate USDT futures symbols: %s",
        len(result),
    )

    return result


def get_bitget_symbols():

    url = BITGET_BASE + "/api/v2/mix/market/contracts"

    data = get_json(
        url,
        params={
            "productType": "USDT-FUTURES",
        },
    )

    rows = rows_from_response(data)

    result = set()

    for row in rows:

        symbol = str(
            row.get("symbol", "")
        ).upper()

        if symbol.endswith("USDT"):
            result.add(symbol)

    log.info(
        "Bitget USDT futures symbols: %s",
        len(result),
    )

    return result


def get_okx_symbols():

    url = OKX_BASE + "/api/v5/public/instruments"

    data = get_json(
        url,
        params={
            "instType": "SWAP",
        },
    )

    rows = rows_from_response(data)

    result = set()

    for row in rows:

        symbol = str(
            row.get("instId", "")
        ).upper()

        if symbol.endswith("-USDT-SWAP"):
            result.add(symbol)

    log.info(
        "OKX USDT swap symbols: %s",
        len(result),
    )

    return result


def source_supports(source, base):

    available = SOURCE_SYMBOLS.get(source)

    # If symbol discovery failed, try the API directly.
    if not available:
        return True

    if source == "Gate":
        return gate_symbol(base) in available

    if source == "Bitget":
        return bitget_symbol(base) in available

    if source == "OKX":
        return okx_symbol(base) in available

    return True


# =========================================================
# CANDLE NORMALIZATION
# IMPORTANT: Each exchange has a different array format.
# =========================================================

def normalize_candles(
    rows,
    source,
    timeframe,
):

    parsed = []

    for row in rows:

        try:

            if isinstance(row, dict):

                timestamp = first_value(
                    row,
                    [
                        "t",
                        "ts",
                        "timestamp",
                        "time",
                    ],
                )

                open_price = first_value(
                    row,
                    ["o", "open"],
                )

                high = first_value(
                    row,
                    ["h", "high"],
                )

                low = first_value(
                    row,
                    ["l", "low"],
                )

                close = first_value(
                    row,
                    ["c", "close"],
                )

                volume = first_value(
                    row,
                    [
                        "sum",
                        "quoteVolume",
                        "volCcyQuote",
                        "volume",
                        "v",
                    ],
                    0,
                )

            elif isinstance(row, (list, tuple)):

                if len(row) < 6:
                    continue

                timestamp = row[0]

                # GATE:
                # [timestamp, volume, close, high, low, open, sum]
                if source == "Gate":

                    open_price = row[5]
                    high = row[3]
                    low = row[4]
                    close = row[2]

                    # Quote turnover
                    volume = row[6] if len(row) > 6 else row[1]

                # BITGET:
                # [timestamp, open, high, low, close,
                #  baseVolume, quoteVolume]
                elif source == "Bitget":

                    open_price = row[1]
                    high = row[2]
                    low = row[3]
                    close = row[4]

                    volume = row[6] if len(row) > 6 else row[5]

                # OKX:
                # [timestamp, open, high, low, close,
                #  volume, volCcy, volCcyQuote, confirm]
                elif source == "OKX":

                    open_price = row[1]
                    high = row[2]
                    low = row[3]
                    close = row[4]

                    if len(row) > 7:
                        volume = row[7]
                    elif len(row) > 6:
                        volume = row[6]
                    else:
                        volume = row[5]

                else:
                    continue

            else:
                continue

            timestamp = int(float(timestamp))

            # Normalize seconds to milliseconds.
            if timestamp < 100_000_000_000:
                timestamp *= 1000

            open_price = safe_float(open_price, np.nan)
            high = safe_float(high, np.nan)
            low = safe_float(low, np.nan)
            close = safe_float(close, np.nan)
            volume = safe_float(volume, 0)

            if not all(
                np.isfinite(x)
                for x in [
                    open_price,
                    high,
                    low,
                    close,
                ]
            ):
                continue

            if min(
                open_price,
                high,
                low,
                close,
            ) <= 0:
                continue

            if high < max(open_price, close, low):
                continue

            if low > min(open_price, close, high):
                continue

            parsed.append({
                "timestamp": timestamp,
                "open": open_price,
                "high": high,
                "low": low,
                "close": close,
                "volume": max(volume, 0),
            })

        except Exception:
            continue

    if not parsed:
        return pd.DataFrame()

    df = pd.DataFrame(parsed)

    df = df.drop_duplicates(
        subset=["timestamp"],
        keep="last",
    )

    df = df.sort_values("timestamp")
    df = df.reset_index(drop=True)

    # Remove currently forming candle.
    now_ms = int(time.time() * 1000)

    timeframe_ms = (
        60 * 60 * 1000
        if timeframe == "1h"
        else 4 * 60 * 60 * 1000
    )

    df = df[
        df["timestamp"] + timeframe_ms <= now_ms
    ]

    return df.reset_index(drop=True)


# =========================================================
# OHLC VALIDATION
# =========================================================

def validate_ohlc(df, label):

    if df is None or len(df) < MIN_CANDLES:

        count = 0 if df is None else len(df)

        raise ValueError(
            f"{label}: insufficient candles: {count}"
        )

    required = [
        "timestamp",
        "open",
        "high",
        "low",
        "close",
        "volume",
    ]

    for column in required:

        if column not in df.columns:
            raise ValueError(
                f"{label}: missing {column}"
            )

    df = df.replace(
        [np.inf, -np.inf],
        np.nan,
    )

    df = df.dropna(
        subset=required,
    )

    df = df[
        (df["open"] > 0)
        & (df["high"] > 0)
        & (df["low"] > 0)
        & (df["close"] > 0)
        & (df["volume"] >= 0)
        & (df["high"] >= df["low"])
    ]

    if len(df) < MIN_CANDLES:

        raise ValueError(
            f"{label}: insufficient valid candles: {len(df)}"
        )

    return df.reset_index(drop=True)


# =========================================================
# GATE CANDLES
# =========================================================

def fetch_gate_candles(base, timeframe):

    interval = (
        "1h" if timeframe == "1h" else "4h"
    )

    url = GATE_BASE + "/futures/usdt/candlesticks"

    data = get_json(
        url,
        params={
            "contract": gate_symbol(base),
            "interval": interval,
            "limit": OHLC_LIMIT,
        },
    )

    df = normalize_candles(
        data,
        source="Gate",
        timeframe=timeframe,
    )

    return validate_ohlc(
        df,
        "Gate",
    )


# =========================================================
# BITGET CANDLES
# =========================================================

def fetch_bitget_candles(base, timeframe):

    granularity = (
        "1H" if timeframe == "1h" else "4H"
    )

    url = BITGET_BASE + "/api/v2/mix/market/candles"

    data = get_json(
        url,
        params={
            "symbol": bitget_symbol(base),
            "productType": "USDT-FUTURES",
            "granularity": granularity,
            "limit": str(OHLC_LIMIT),
        },
    )

    if str(data.get("code")) != "00000":

        raise RuntimeError(
            "Bitget API error: " + str(data.get("msg"))
        )

    rows = rows_from_response(data)

    df = normalize_candles(
        rows,
        source="Bitget",
        timeframe=timeframe,
    )

    return validate_ohlc(
        df,
        "Bitget",
    )


# =========================================================
# OKX CANDLES
# =========================================================

def fetch_okx_candles(base, timeframe):

    bar = (
        "1H" if timeframe == "1h" else "4H"
    )

    url = OKX_BASE + "/api/v5/market/candles"

    data = get_json(
        url,
        params={
            "instId": okx_symbol(base),
            "bar": bar,
            "limit": str(OHLC_LIMIT),
        },
    )

    if str(data.get("code")) != "0":

        raise RuntimeError(
            "OKX API error: " + str(data.get("msg"))
        )

    rows = rows_from_response(data)

    df = normalize_candles(
        rows,
        source="OKX",
        timeframe=timeframe,
    )

    return validate_ohlc(
        df,
        "OKX",
    )


# =========================================================
# MULTI-SOURCE CANDLE FETCH
# =========================================================

def fetch_candles(base, timeframe):

    errors = []

    sources = [
        ("Gate", fetch_gate_candles),
        ("Bitget", fetch_bitget_candles),
        ("OKX", fetch_okx_candles),
    ]

    for source_name, fetch_function in sources:

        if not source_supports(source_name, base):

            errors.append(
                f"{source_name}: symbol not listed"
            )

            continue

        try:

            df = fetch_function(
                base,
                timeframe,
            )

            if len(df) >= MIN_CANDLES:

                log.debug(
                    "%s %s candles from %s: %s",
                    base,
                    timeframe,
                    source_name,
                    len(df),
                )

                return df, source_name

        except Exception as exc:

            errors.append(
                f"{source_name}: {exc}"
            )

    raise RuntimeError(
        " | ".join(errors)
    )


# =========================================================
# INDICATORS
# =========================================================

def ema(series, length):

    return series.ewm(
        span=length,
        adjust=False,
        min_periods=length,
    ).mean()


def wilder_rma(series, length):

    values = series.astype(float).to_numpy()

    output = np.full(
        len(values),
        np.nan,
    )

    valid = np.where(
        np.isfinite(values)
    )[0]

    if len(valid) < length:

        return pd.Series(
            output,
            index=series.index,
        )

    seed_positions = valid[:length]

    seed_index = seed_positions[-1]

    output[seed_index] = np.mean(
        values[seed_positions]
    )

    for i in range(seed_index + 1, len(values)):

        if np.isfinite(values[i]):

            output[i] = (
                output[i - 1] * (length - 1)
                + values[i]
            ) / length

        else:

            output[i] = output[i - 1]

    return pd.Series(
        output,
        index=series.index,
    )


def calculate_rsi(close, length=14):

    delta = close.diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = wilder_rma(
        gain,
        length,
    )

    avg_loss = wilder_rma(
        loss,
        length,
    )

    rs = (
        avg_gain
        / avg_loss.replace(0, np.nan)
    )

    rsi = 100 - (100 / (1 + rs))

    rsi = rsi.where(
        avg_loss != 0,
        100,
    )

    rsi = rsi.where(
        avg_gain != 0,
        0,
    )

    rsi = rsi.where(
        ~((avg_gain == 0) & (avg_loss == 0)),
        50,
    )

    return rsi


def calculate_atr(df, length=14):

    high = df["high"]
    low = df["low"]
    close = df["close"]

    previous_close = close.shift(1)

    tr = pd.concat(
        [
            high - low,
            (high - previous_close).abs(),
            (low - previous_close).abs(),
        ],
        axis=1,
    ).max(axis=1)

    return wilder_rma(
        tr,
        length,
    )


def calculate_adx(df, length=14):

    high = df["high"]
    low = df["low"]

    up_move = high.diff()
    down_move = -low.diff()

    plus_dm = pd.Series(
        np.where(
            (up_move > down_move) & (up_move > 0),
            up_move,
            0.0,
        ),
        index=df.index,
    )

    minus_dm = pd.Series(
        np.where(
            (down_move > up_move) & (down_move > 0),
            down_move,
            0.0,
        ),
        index=df.index,
    )

    atr = calculate_atr(
        df,
        length,
    )

    plus_di = (
        100 * wilder_rma(plus_dm, length)
        / atr.replace(0, np.nan)
    )

    minus_di = (
        100 * wilder_rma(minus_dm, length)
        / atr.replace(0, np.nan)
    )

    dx = (
        100
        * (plus_di - minus_di).abs()
        / (plus_di + minus_di).replace(0, np.nan)
    )

    return wilder_rma(
        dx,
        length,
    )


def add_indicators(df):

    df = df.copy()

    df["ema20"] = ema(
        df["close"],
        20,
    )

    df["ema50"] = ema(
        df["close"],
        50,
    )

    df["ema200"] = ema(
        df["close"],
        200,
    )

    df["rsi"] = calculate_rsi(
        df["close"],
        14,
    )

    df["atr"] = calculate_atr(
        df,
        14,
    )

    df["adx"] = calculate_adx(
        df,
        14,
    )

    df["vol_ma"] = (
        df["volume"]
        .rolling(20)
        .mean()
    )

    df["rvol"] = (
        df["volume"]
        / df["vol_ma"].replace(0, np.nan)
    )

    df["support"] = (
        df["low"]
        .rolling(30)
        .min()
    )

    atr_ma = (
        df["atr"]
        .rolling(20)
        .mean()
    )

    atr_compression = (
        df["atr"] < atr_ma * 0.95
    )

    bb_mid = (
        df["close"]
        .rolling(20)
        .mean()
    )

    bb_std = (
        df["close"]
        .rolling(20)
        .std(ddof=0)
    )

    bb_width = (
        4 * bb_std
        / bb_mid.replace(0, np.nan)
    )

    bb_compression = (
        bb_width
        < bb_width.rolling(20).mean() * 0.85
    )

    df["compression"] = (
        atr_compression | bb_compression
    ).fillna(False)

    candle_range = (
        df["high"] - df["low"]
    ).replace(0, np.nan)

    df["close_position"] = (
        (df["close"] - df["low"])
        / candle_range
    ).fillna(0)

    return df


# =========================================================
# MARKET STRUCTURE
# =========================================================

def add_structure(df, pivot_length=5):

    df = df.copy()

    high = df["high"]
    low = df["low"]
    close = df["close"]

    center_high = high.shift(
        pivot_length
    )

    center_low = low.shift(
        pivot_length
    )

    left_high = (
        high.shift(pivot_length + 1)
        .rolling(pivot_length)
        .max()
    )

    right_high = (
        high.rolling(pivot_length).max()
    )

    left_low = (
        low.shift(pivot_length + 1)
        .rolling(pivot_length)
        .min()
    )

    right_low = (
        low.rolling(pivot_length).min()
    )

    pivot_high_event = (
        center_high.notna()
        & (center_high >= left_high)
        & (center_high > right_high)
    )

    pivot_low_event = (
        center_low.notna()
        & (center_low <= left_low)
        & (center_low < right_low)
    )

    pivot_high_value = center_high.where(
        pivot_high_event
    )

    pivot_low_value = center_low.where(
        pivot_low_event
    )

    df["last_pivot_high"] = (
        pivot_high_value.ffill()
    )

    df["last_pivot_low"] = (
        pivot_low_value.ffill()
    )

    previous_pivot_low = (
        df["last_pivot_low"].shift(1)
    )

    df["higher_low"] = (
        pivot_low_event
        & (
            center_low > previous_pivot_low
        )
    ).fillna(False)

    df["bos"] = (
        df["last_pivot_high"].notna()
        & (close > df["last_pivot_high"])
        & (
            close.shift(1)
            <= df["last_pivot_high"]
        )
    ).fillna(False)

    previous_low_20 = (
        low.rolling(20).min().shift(1)
    )

    df["sweep"] = (
        (low < previous_low_20)
        & (
            close
            > df["last_pivot_low"].shift(1)
        )
        & (close > df["open"])
    ).fillna(False)

    df["recent_sweep"] = (
        df["sweep"]
        .rolling(10)
        .max()
        .fillna(0) > 0
    )

    return df


# =========================================================
# ORDER BLOCK
# =========================================================

def add_order_block(df):

    df = df.copy()

    ob_top = np.nan
    ob_bottom = np.nan

    tops = []
    bottoms = []

    for i in range(len(df)):

        row = df.iloc[i]

        body = (
            row["close"] - row["open"]
        )

        atr_value = row["atr"]

        strong_bull = (
            row["close"] > row["open"]
            and np.isfinite(atr_value)
            and body >= 0.5 * atr_value
        )

        volume_ok = (
            np.isfinite(row["vol_ma"])
            and row["volume"] >= 1.2 * row["vol_ma"]
        )

        if (
            row["bos"]
            and strong_bull
            and volume_ok
        ):

            for offset in range(
                1,
                min(11, i + 1),
            ):

                previous = df.iloc[
                    i - offset
                ]

                if previous["close"] < previous["open"]:

                    ob_top = previous["open"]
                    ob_bottom = previous["low"]

                    break

        tops.append(ob_top)
        bottoms.append(ob_bottom)

    df["ob_top"] = tops
    df["ob_bottom"] = bottoms

    df["ob_retest"] = (
        df["ob_top"].notna()
        & (df["low"] <= df["ob_top"])
        & (df["close"] >= df["ob_bottom"])
    )

    return df


# =========================================================
# WEEKLY / MONTHLY BREAKOUT
# =========================================================

def previous_period_high(
    df4,
    last_timestamp,
    period,
):

    temp = df4.copy()

    temp["date"] = pd.to_datetime(
        temp["timestamp"],
        unit="ms",
        utc=True,
    )

    last_date = pd.to_datetime(
        last_timestamp,
        unit="ms",
        utc=True,
    )

    temp["period"] = (
        temp["date"]
        .dt.tz_localize(None)
        .dt.to_period(
            "W-SUN" if period == "week" else "M"
        )
    )

    current_period = (
        last_date
        .tz_localize(None)
        .to_period(
            "W-SUN" if period == "week" else "M"
        )
    )

    grouped = (
        temp.groupby("period")["high"]
        .max()
    )

    previous_period = current_period - 1

    if previous_period in grouped.index:

        return safe_float(
            grouped.loc[previous_period],
            np.nan,
        )

    return np.nan


# =========================================================
# SIGNAL ENGINE
# =========================================================

def analyze_signal(df1, df4):

    df1 = add_indicators(df1)
    df1 = add_structure(df1)
    df1 = add_order_block(df1)

    last = df1.iloc[-1]
    previous = df1.iloc[-2]

    price = safe_float(last["close"])

    rsi = safe_float(
        last["rsi"],
        50,
    )

    rvol = safe_float(
        last["rvol"],
        0,
    )

    adx = safe_float(
        last["adx"],
        0,
    )

    atr = safe_float(
        last["atr"],
        0,
    )

    bullish = (
        last["close"] > last["open"]
    )

    ema50_ok = (
        last["close"] > last["ema50"]
        if np.isfinite(last["ema50"])
        else False
    )

    ema200_ok = (
        last["close"] > last["ema200"]
        if np.isfinite(last["ema200"])
        else False
    )

    recent_sweep = bool(
        last["recent_sweep"]
    )

    higher_low = bool(
        last["higher_low"]
    )

    bos = bool(
        last["bos"]
    )

    compression = bool(
        last["compression"]
    )

    close_position = safe_float(
        last["close_position"],
        0,
    )

    signals = []

    # -----------------------------------------------------
    # EARLY E V9
    # -----------------------------------------------------

    structure_score = int(
        recent_sweep
        or higher_low
        or bos
    )

    volume_score = int(
        rvol >= 1.2
        and bullish
        and close_position >= 0.60
    )

    compression_score = int(
        compression
    )

    early_score = (
        structure_score
        + volume_score
        + compression_score
    )

    early = (
        early_score >= EARLY_SCORE_MIN
        and rvol >= EARLY_MIN_RVOL
        and adx >= EARLY_MIN_ADX
        and EARLY_MIN_RSI <= rsi <= EARLY_MAX_RSI
        and ema200_ok
        and ema50_ok
        and bullish
    )

    if early:
        signals.append("EARLY E")

    # -----------------------------------------------------
    # BOS BUY
    # -----------------------------------------------------

    bos_buy = (
        (recent_sweep or higher_low)
        and bos
        and bullish
    )

    if bos_buy:
        signals.append("BOS BUY")

    # -----------------------------------------------------
    # PUMP
    # -----------------------------------------------------

    pump = (
        bos
        and 45 <= rsi <= 75
        and rvol >= 1.3
        and ema200_ok
    )

    if pump:
        signals.append("PUMP")

    # -----------------------------------------------------
    # EARLY WARNING
    # -----------------------------------------------------

    ob_retest = bool(
        last["ob_retest"]
    )

    early_warning = (
        (
            recent_sweep
            or higher_low
            or ob_retest
        )
        and 45 <= rsi <= 75
        and rvol >= 1.0
        and bullish
        and close_position >= 0.60
        and ema200_ok
    )

    if early_warning:
        signals.append("EARLY WARNING")

    # -----------------------------------------------------
    # HUNTER
    # -----------------------------------------------------

    previous_atr = safe_float(
        previous["atr"],
        0,
    )

    # Hunter requires a bullish candle body.
    body = (
        last["close"] - last["open"]
    )

    support = safe_float(
        last["support"],
        0,
    )

    support_distance = (
        (price - support) / support * 100
        if support > 0
        else 999
    )

    squeeze_recent = (
        df1["compression"]
        .iloc[-11:-1]
        .any()
    )

    previous_24_low = safe_float(
        df1["low"].iloc[-25:-1].min(),
        price,
    )

    previous_close = safe_float(
        previous["close"],
        price,
    )

    rise_before = (
        (
            previous_close - previous_24_low
        ) / previous_24_low * 100
        if previous_24_low > 0
        else 999
    )

    range_high = (
        df1["high"]
        .iloc[-11:-1]
        .max()
    )

    range_break = (
        price > range_high
    )

    hunter_structure = (
        bos or range_break
    )

    hunter = (
        rvol >= 2.5
        and previous_atr > 0
        and body >= 1.5 * previous_atr
        and bullish
        and support_distance <= 5
        and squeeze_recent
        and rise_before <= 10
        and close_position >= 0.70
        and hunter_structure
    )

    if hunter:
        signals.append("HUNTER")

    # -----------------------------------------------------
    # WEEKLY / MONTHLY BREAKOUT
    # -----------------------------------------------------

    timestamp = int(
        last["timestamp"]
    )

    previous_week_high = previous_period_high(
        df4,
        timestamp,
        "week",
    )

    previous_month_high = previous_period_high(
        df4,
        timestamp,
        "month",
    )

    weekly_break = (
        np.isfinite(previous_week_high)
        and price > previous_week_high
        and previous["close"] <= previous_week_high
    )

    monthly_break = (
        np.isfinite(previous_month_high)
        and price > previous_month_high
        and previous["close"] <= previous_month_high
    )

    breakout = (
        (weekly_break or monthly_break)
        and rvol >= 1.5
        and bullish
    )

    if breakout:
        signals.append("BREAKOUT")

    # -----------------------------------------------------
    # 4H TREND
    # -----------------------------------------------------

    df4 = df4.copy()

    df4["ema50"] = ema(
        df4["close"],
        50,
    )

    last4 = df4.iloc[-1]

    trend4h = (
        "BULLISH"
        if (
            np.isfinite(last4["ema50"])
            and last4["close"] > last4["ema50"]
        )
        else "BEARISH"
    )

    return {
        "price": price,
        "rsi": rsi,
        "rvol": rvol,
        "adx": adx,
        "atr": atr,
        "signals": signals,
        "trend4h": trend4h,
        "support": support,
        "support_distance": support_distance,
        "early_score": early_score,
        "candle_timestamp": timestamp,
    }


# =========================================================
# STATE / COOLDOWN
# =========================================================

def load_state():

    try:

        with open(
            STATE_FILE,
            "r",
            encoding="utf-8",
        ) as file:

            state = json.load(file)

            return state if isinstance(state, dict) else {}

    except Exception:
        return {}


def save_state(state):

    temporary = STATE_FILE + ".tmp"

    with open(
        temporary,
        "w",
        encoding="utf-8",
    ) as file:

        json.dump(
            state,
            file,
            ensure_ascii=False,
            indent=2,
        )

    os.replace(
        temporary,
        STATE_FILE,
    )


def fresh_signals(
    symbol,
    signals,
    state,
    now,
):

    result = []

    for signal in signals:

        key = f"{symbol}:{signal}"

        previous_time = safe_float(
            state.get(key),
            0,
        )

        cooldown_hours = COOLDOWN.get(
            signal,
            10,
        )

        if (
            now - previous_time
            >= cooldown_hours * 3600
        ):

            result.append(signal)

    return result


def mark_signals_sent(
    symbol,
    signals,
    state,
    now,
):

    for signal in signals:

        key = f"{symbol}:{signal}"

        state[key] = now


# =========================================================
# TELEGRAM
# =========================================================

def send_telegram(message):

    if not BOT_TOKEN or not CHAT_ID:

        log.warning(
            "Telegram credentials are missing"
        )

        return False

    url = (
        f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    )

    try:

        response = SESSION.post(
            url,
            json={
                "chat_id": CHAT_ID,
                "text": message,
                "disable_web_page_preview": True,
            },
            timeout=20,
        )

        response.raise_for_status()

        data = response.json()

        if not data.get("ok", False):

            raise RuntimeError(
                str(data)
            )

        return True

    except Exception as exc:

        log.error(
            "Telegram send failed: %s",
            exc,
        )

        return False


def format_signal(
    symbol,
    result,
    source1,
    source4,
):

    signal_text = "\n".join(
        f"🔥 {signal}"
        for signal in result["signals"]
    )

    return (
        "🎯 PUMP HUNTER LBANK PRO V9\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🪙 {symbol}\n"
        "⏱ TIMEFRAME: 1H\n"
        "🟢 LONG ONLY\n"
        f"💰 Price: {result['price']:.10g}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"{signal_text}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"📊 RSI: {result['rsi']:.2f}\n"
        f"📈 RVOL: {result['rvol']:.2f}x\n"
        f"ADX: {result['adx']:.2f}\n"
        f"🎯 EARLY SCORE: {result['early_score']}/3\n"
        f"📍 Support: {result['support']:.10g}\n"
        f"📏 Support distance: "
        f"{result['support_distance']:.2f}%\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🕓 4H Trend: {result['trend4h']}\n"
        f"📡 1H Source: {source1}\n"
        f"📡 4H Source: {source4}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "⚠️ Signal based on closed candles"
    )


# =========================================================
# SYMBOL ANALYSIS
# =========================================================

def analyze_symbol(
    contract,
    lbank_prices,
):

    symbol = contract["symbol"]
    base = contract["base"]

    try:

        price_lbank = safe_float(
            lbank_prices.get(symbol)
        )

        # 1H closed candles
        df1, source1 = fetch_candles(
            base,
            "1h",
        )

        # 4H closed candles
        df4, source4 = fetch_candles(
            base,
            "4h",
        )

        result = analyze_signal(
            df1,
            df4,
        )

        price_signal = result["price"]

        # Compare signal price with LBank price.
        if (
            price_lbank > 0
            and price_signal > 0
        ):

            gap = (
                abs(price_lbank - price_signal)
                / price_lbank
            )

            if gap > PRICE_GAP_LIMIT:

                return {
                    "status": "PRICE_GAP",
                    "symbol": symbol,
                    "gap": gap,
                }

        result["lbank_price"] = price_lbank

        return {
            "status": "OK",
            "symbol": symbol,
            "result": result,
            "source1": source1,
            "source4": source4,
        }

    except Exception as exc:

        return {
            "status": "ERROR",
            "symbol": symbol,
            "error": str(exc),
        }


# =========================================================
# MAIN
# =========================================================

def main():

    start_time = time.time()

    log.info(
        "=============== %s ===============",
        VERSION,
    )

    # -----------------------------------------------------
    # LBank data
    # -----------------------------------------------------

    contracts = get_lbank_contracts()

    lbank_prices = get_lbank_prices()

    # -----------------------------------------------------
    # Exchange symbol lists
    # -----------------------------------------------------

    try:

        SOURCE_SYMBOLS["Gate"] = get_gate_symbols()

    except Exception as exc:

        log.error(
            "Gate symbol list failed: %s",
            exc,
        )

    try:

        SOURCE_SYMBOLS["Bitget"] = get_bitget_symbols()

    except Exception as exc:

        log.error(
            "Bitget symbol list failed: %s",
            exc,
        )

    try:

        SOURCE_SYMBOLS["OKX"] = get_okx_symbols()

    except Exception as exc:

        log.error(
            "OKX symbol list failed: %s",
            exc,
        )

    gate_symbols = SOURCE_SYMBOLS["Gate"] or set()
    bitget_symbols = SOURCE_SYMBOLS["Bitget"] or set()
    okx_symbols = SOURCE_SYMBOLS["OKX"] or set()

    log.info(
        "Source symbols | Gate: %s | Bitget: %s | OKX: %s",
        len(gate_symbols),
        len(bitget_symbols),
        len(okx_symbols),
    )

    # -----------------------------------------------------
    # Rank LBank contracts
    # -----------------------------------------------------

    def contract_turnover(contract):

        row = contract["raw"]

        return safe_float(
            first_value(
                row,
                [
                    "turnover",
                    "quoteVolume",
                    "volume24h",
                    "amount",
                    "volume",
                ],
                0,
            )
        )

    contracts.sort(
        key=contract_turnover,
        reverse=True,
    )

    selected = contracts[:SCAN_TOP]

    # -----------------------------------------------------
    # Source coverage
    # -----------------------------------------------------

    gate_count = 0
    bitget_count = 0
    okx_count = 0
    neither_count = 0

    for contract in selected:

        base = contract["base"]

        has_gate = (
            gate_symbol(base) in gate_symbols
        )

        has_bitget = (
            bitget_symbol(base) in bitget_symbols
        )

        has_okx = (
            okx_symbol(base) in okx_symbols
        )

        gate_count += int(has_gate)
        bitget_count += int(has_bitget)
        okx_count += int(has_okx)

        if not (
            has_gate
            or has_bitget
            or has_okx
        ):

            neither_count += 1

    log.info(
        "Selected LBank contracts: %s",
        len(selected),
    )

    log.info(
        "Coverage | Gate: %s | Bitget: %s | OKX: %s | Neither: %s",
        gate_count,
        bitget_count,
        okx_count,
        neither_count,
    )

    # -----------------------------------------------------
    # Parallel scan
    # -----------------------------------------------------

    state = load_state()

    now = time.time()

    scanned = 0
    errors = 0
    price_rejected = 0
    signals_found = 0

    results = []

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    ) as executor:

        futures = {
            executor.submit(
                analyze_symbol,
                contract,
                lbank_prices,
            ): contract
            for contract in selected
        }

        for future in as_completed(futures):

            try:

                item = future.result()

                results.append(item)

            except Exception as exc:

                errors += 1

                log.error(
                    "Worker error: %s",
                    exc,
                )

    # -----------------------------------------------------
    # Process results and send alerts
    # -----------------------------------------------------

    for item in results:

        if item["status"] == "ERROR":

            errors += 1

            log.warning(
                "DATA ERROR | %s | %s",
                item["symbol"],
                item["error"],
            )

            continue

        if item["status"] == "PRICE_GAP":

            price_rejected += 1

            log.warning(
                "PRICE GAP REJECTED | %s | %.2f%%",
                item["symbol"],
                item["gap"] * 100,
            )

            continue

        scanned += 1

        result = item["result"]

        if not result["signals"]:
            continue

        fresh = fresh_signals(
            item["symbol"],
            result["signals"],
            state,
            now,
        )

        if not fresh:
            continue

        result_for_message = dict(result)

        result_for_message["signals"] = fresh

        message = format_signal(
            item["symbol"],
            result_for_message,
            item["source1"],
            item["source4"],
        )

        sent = send_telegram(message)

        if sent:

            signals_found += len(fresh)

            # Save cooldown only after successful Telegram send.
            mark_signals_sent(
                item["symbol"],
                fresh,
                state,
                now,
            )

            log.info(
                "SIGNAL SENT | %s | %s",
                item["symbol"],
                ",".join(fresh),
            )

        else:

            log.warning(
                "SIGNAL NOT SENT | %s | %s",
                item["symbol"],
                ",".join(fresh),
            )

        time.sleep(0.15)

    # -----------------------------------------------------
    # Save state
    # -----------------------------------------------------

    save_state(state)

    # -----------------------------------------------------
    # Final report
    # -----------------------------------------------------

    log.info(
        "================ SCAN RESULTS ================"
    )

    log.info(
        "Selected: %s",
        len(selected),
    )

    log.info(
        "Scanned: %s",
        scanned,
    )

    log.info(
        "Errors: %s",
        errors,
    )

    log.info(
        "Price gap rejected: %s",
        price_rejected,
    )

    log.info(
        "Signals sent: %s",
        signals_found,
    )

    log.info(
        "Duration: %.1f seconds",
        time.time() - start_time,
    )

    log.info(
        "================ SCAN COMPLETE ==============="
    )


# =========================================================
# ENTRY POINT
# =========================================================

if __name__ == "__main__":

    try:

        main()

    except Exception:

        log.exception(
            "FATAL SCANNER ERROR"
        )

        raise
