
import os
import json
import time
import logging
import requests
import pandas as pd
import numpy as np

from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================================================
# PUMP HUNTER LBANK PRO V6
# LONG ONLY | CLOSED 1H + 4H
# SIGNAL LOGIC ALIGNED WITH USER PINE SCRIPT
# PRIMARY: OKX | FALLBACK: BYBIT
# =========================================================

VERSION = "V6"

SCAN_TOP = int(os.getenv("SCAN_TOP", "200"))
OHLC_LIMIT = 300
MIN_CANDLES = 220

MIN_24H_TURNOVER = float(os.getenv("MIN_24H_TURNOVER_USDT", "100000"))
MAX_PRICE_GAP_PCT = float(os.getenv("MAX_PRICE_GAP_PCT", "3"))
MAX_ALERTS = int(os.getenv("MAX_ALERTS", "60"))
MAX_WORKERS = int(os.getenv("MAX_WORKERS", "6"))

PRODUCT_GROUP = os.getenv("LBANK_PRODUCT_GROUP", "SwapU")

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
CHAT_ID = os.getenv("CHAT_ID", "")

STATE_FILE = "state.json"

LBANK_BASE = "https://lbkperp.lbank.com"
OKX_BASE = "https://www.okx.com"
BYBIT_BASE = "https://api.bybit.com"

SESSION = requests.Session()
SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 PumpHunter-LBank-V6"
})

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
log = logging.getLogger("PUMP_HUNTER")


# =========================================================
# HTTP
# =========================================================

def http_get(url, params=None, timeout=25):
    response = SESSION.get(url, params=params, timeout=timeout)
    response.raise_for_status()
    return response.json()


# =========================================================
# HELPERS
# =========================================================

def safe_float(value, default=0.0):
    try:
        value = float(value)
        return value if np.isfinite(value) else default
    except (TypeError, ValueError):
        return default


def extract_rows(data):
    if isinstance(data, list):
        return data

    if isinstance(data, dict):
        for key in ("data", "result", "list"):
            value = data.get(key)

            if isinstance(value, list):
                return value

            if isinstance(value, dict):
                for subkey in ("list", "data", "rows"):
                    subvalue = value.get(subkey)
                    if isinstance(subvalue, list):
                        return subvalue

    return []


def load_state():
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_state(state):
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)


def truth(value):
    return bool(value) if not pd.isna(value) else False


# =========================================================
# TELEGRAM
# =========================================================

def send_telegram(message):

    if not BOT_TOKEN or not CHAT_ID:
        log.warning("Telegram credentials missing")
        return False

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    try:
        response = SESSION.post(
            url,
            data={
                "chat_id": CHAT_ID,
                "text": message
            },
            timeout=20
        )
        response.raise_for_status()

        result = response.json()

        if not result.get("ok"):
            log.error("Telegram API error: %s", result)
            return False

        return True

    except Exception as exc:
        log.error("Telegram send failed: %s", exc)
        return False


# =========================================================
# LBANK CONTRACTS
# =========================================================

def get_lbank_contracts():

    instrument_response = http_get(
        LBANK_BASE + "/cfd/openApi/v1/pub/instrument",
        {"productGroup": PRODUCT_GROUP}
    )

    instruments = extract_rows(instrument_response)

    if not instruments:
        raise RuntimeError(
            "LBank returned no instruments: "
            + str(instrument_response)[:500]
        )

    market_response = http_get(
        LBANK_BASE + "/cfd/openApi/v1/pub/marketData",
        {"productGroup": PRODUCT_GROUP}
    )

    markets = extract_rows(market_response)

    market_map = {}

    for item in markets:
        symbol = str(item.get("symbol", "")).upper()

        market_map[symbol] = {
            "price": safe_float(item.get("lastPrice")),
            "turnover": safe_float(item.get("turnover"))
        }

    contracts = {}

    for item in instruments:

        base = str(item.get("baseCurrency", "")).upper().strip()
        quote = str(item.get("clearCurrency", "")).upper().strip()
        raw_symbol = str(item.get("symbol", "")).upper().strip()

        if not base or quote != "USDT":
            continue

        market = market_map.get(raw_symbol, {})

        price = market.get("price", 0)
        turnover = market.get("turnover", 0)

        if price <= 0 or turnover < MIN_24H_TURNOVER:
            continue

        contracts[base] = {
            "base": base,
            "symbol": raw_symbol,
            "price": price,
            "turnover": turnover
        }

    log.info("LBank valid USDT contracts: %d", len(contracts))

    if not contracts:
        raise RuntimeError(
            "No LBank contracts passed filters. "
            "Check productGroup and turnover units."
        )

    return contracts


# =========================================================
# OKX SYMBOLS
# =========================================================

def get_okx_symbols():

    response = http_get(
        OKX_BASE + "/api/v5/public/instruments",
        {"instType": "SWAP"}
    )

    if str(response.get("code")) != "0":
        raise RuntimeError("OKX instruments API: " + str(response)[:500])

    symbols = {}

    for item in response.get("data", []):

        inst_id = str(item.get("instId", "")).upper().strip()
        state = str(item.get("state", "")).lower()
        settle = str(item.get("settleCcy", "")).upper()

        parts = inst_id.split("-")

        if len(parts) != 3:
            continue

        base, quote, contract_type = parts

        if quote != "USDT" or contract_type != "SWAP":
            continue

        if settle and settle != "USDT":
            continue

        if state != "live":
            continue

        symbols[base] = inst_id

    log.info("OKX USDT swap symbols: %d", len(symbols))

    if not symbols:
        raise RuntimeError("OKX returned zero USDT swaps")

    return symbols


# =========================================================
# BYBIT SYMBOLS
# =========================================================

def get_bybit_symbols():

    url = BYBIT_BASE + "/v5/market/instruments-info"

    symbols = {}
    cursor = None

    while True:

        params = {
            "category": "linear",
            "limit": 1000
        }

        if cursor:
            params["cursor"] = cursor

        response = http_get(url, params)

        if str(response.get("retCode")) != "0":
            raise RuntimeError("Bybit instruments API: " + str(response)[:500])

        result = response.get("result", {})

        for item in result.get("list", []):

            if item.get("status") != "Trading":
                continue

            if item.get("contractType") != "LinearPerpetual":
                continue

            if item.get("quoteCoin") != "USDT":
                continue

            if item.get("settleCoin") != "USDT":
                continue

            base = str(item.get("baseCoin", "")).upper()
            symbol = str(item.get("symbol", "")).upper()

            if base and symbol:
                symbols[base] = symbol

        cursor = result.get("nextPageCursor")

        if not cursor:
            break

    log.info("Bybit USDT perpetual symbols: %d", len(symbols))

    if not symbols:
        raise RuntimeError("Bybit returned zero USDT perpetual symbols")

    return symbols


# =========================================================
# NORMALIZE CANDLES
# =========================================================

def validate_ohlc(df, source):

    if df.empty:
        raise RuntimeError(f"{source}: empty candles")

    df = (
        df.sort_values("time")
        .drop_duplicates(subset=["time"])
        .reset_index(drop=True)
    )

    for col in ("open", "high", "low", "close", "volume"):
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df = df.dropna(
        subset=["open", "high", "low", "close", "volume"]
    ).reset_index(drop=True)

    df = df[
        (df["open"] > 0)
        & (df["high"] > 0)
        & (df["low"] > 0)
        & (df["close"] > 0)
    ].reset_index(drop=True)

    if len(df) < MIN_CANDLES:
        raise RuntimeError(
            f"{source}: insufficient candles: {len(df)}"
        )

    return df


# =========================================================
# OKX CLOSED CANDLES
# =========================================================

def get_okx_ohlc(inst_id, interval):

    bar = "1H" if interval == "1h" else "4H"

    response = http_get(
        OKX_BASE + "/api/v5/market/candles",
        {
            "instId": inst_id,
            "bar": bar,
            "limit": str(OHLC_LIMIT)
        }
    )

    if str(response.get("code")) != "0":
        raise RuntimeError("OKX candle API: " + str(response)[:300])

    records = []

    for row in response.get("data", []):

        if len(row) < 9 or str(row[8]) != "1":
            continue

        records.append({
            "time": pd.to_datetime(int(row[0]), unit="ms", utc=True),
            "open": safe_float(row[1]),
            "high": safe_float(row[2]),
            "low": safe_float(row[3]),
            "close": safe_float(row[4]),
            "volume": safe_float(row[5])
        })

    return validate_ohlc(pd.DataFrame(records), "OKX")


# =========================================================
# BYBIT CLOSED CANDLES
# =========================================================

def get_bybit_ohlc(symbol, interval):

    interval_code = "60" if interval == "1h" else "240"

    response = http_get(
        BYBIT_BASE + "/v5/market/kline",
        {
            "category": "linear",
            "symbol": symbol,
            "interval": interval_code,
            "limit": OHLC_LIMIT
        }
    )

    if str(response.get("retCode")) != "0":
        raise RuntimeError("Bybit candle API: " + str(response)[:300])

    rows = response.get("result", {}).get("list", [])
    now_ms = int(time.time() * 1000)

    duration_ms = 60 * 60 * 1000
    if interval == "4h":
        duration_ms *= 4

    records = []

    for row in rows:

        if len(row) < 6:
            continue

        start_ms = int(row[0])
        close_time_ms = start_ms + duration_ms - 1

        if close_time_ms >= now_ms:
            continue

        records.append({
            "time": pd.to_datetime(start_ms, unit="ms", utc=True),
            "open": safe_float(row[1]),
            "high": safe_float(row[2]),
            "low": safe_float(row[3]),
            "close": safe_float(row[4]),
            "volume": safe_float(row[5])
        })

    return validate_ohlc(pd.DataFrame(records), "BYBIT")


# =========================================================
# DATA ROUTER
# =========================================================

def get_market_data(base, okx_symbols, bybit_symbols):

    errors = []

    if base in okx_symbols:
        try:
            inst_id = okx_symbols[base]
            df1 = get_okx_ohlc(inst_id, "1h")
            df4 = get_okx_ohlc(inst_id, "4h")
            return df1, df4, "OKX"
        except Exception as exc:
            errors.append("OKX: " + str(exc))
            log.warning("%s OKX failed: %s", base, exc)
    else:
        errors.append("OKX: symbol not listed")

    if base in bybit_symbols:
        try:
            symbol = bybit_symbols[base]
            df1 = get_bybit_ohlc(symbol, "1h")
            df4 = get_bybit_ohlc(symbol, "4h")
            return df1, df4, "BYBIT"
        except Exception as exc:
            errors.append("Bybit: " + str(exc))
            log.warning("%s Bybit failed: %s", base, exc)
    else:
        errors.append("Bybit: symbol not listed")

    raise RuntimeError(" | ".join(errors))


# =========================================================
# INDICATORS
# =========================================================

def calculate_rsi(series, period=14):

    delta = series.diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1 / period,
        adjust=False,
        min_periods=period
    ).mean()

    avg_loss = loss.ewm(
        alpha=1 / period,
        adjust=False,
        min_periods=period
    ).mean()

    rs = avg_gain / avg_loss.replace(0, np.nan)

    rsi = 100 - (100 / (1 + rs))

    rsi = rsi.mask((avg_loss == 0) & (avg_gain > 0), 100)
    rsi = rsi.mask((avg_gain == 0) & (avg_loss > 0), 0)

    return rsi


def calculate_indicators(df):

    df = df.copy()

    for length in (20, 50, 200):
        df[f"ema{length}"] = df["close"].ewm(
            span=length,
            adjust=False
        ).mean()

    df["rsi"] = calculate_rsi(df["close"], 14)

    previous_close = df["close"].shift(1)

    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - previous_close).abs(),
        (df["low"] - previous_close).abs()
    ], axis=1).max(axis=1)

    df["atr"] = tr.ewm(
        alpha=1 / 14,
        adjust=False
    ).mean()

    # Correct directional movement calculation
    up_move = df["high"].diff()
    down_move = -df["low"].diff()

    plus_dm = pd.Series(
        np.where(
            (up_move > down_move) & (up_move > 0),
            up_move,
            0.0
        ),
        index=df.index
    )

    minus_dm = pd.Series(
        np.where(
            (down_move > up_move) & (down_move > 0),
            down_move,
            0.0
        ),
        index=df.index
    )

    atr_safe = df["atr"].replace(0, np.nan)

    plus_di = (
        100
        * plus_dm.ewm(alpha=1/14, adjust=False).mean()
        / atr_safe
    )

    minus_di = (
        100
        * minus_dm.ewm(alpha=1/14, adjust=False).mean()
        / atr_safe
    )

    dx = (
        100
        * (plus_di - minus_di).abs()
        / (plus_di + minus_di).replace(0, np.nan)
    )

    df["adx"] = dx.ewm(
        alpha=1/14,
        adjust=False
    ).mean()

    df["vol_ma"] = df["volume"].rolling(20).mean()

    df["rvol"] = (
        df["volume"]
        / df["vol_ma"].replace(0, np.nan)
    )

    # Pine: lowest(low, 30)
    df["support"] = df["low"].rolling(30).min()

    # Pine: (close - blueLine) / blueLine * 100
    df["support_distance"] = (
        (df["close"] - df["support"])
        / df["support"].replace(0, np.nan)
    ) * 100

    df["body"] = (df["close"] - df["open"]).abs()

    candle_range = (
        df["high"] - df["low"]
    ).replace(0, np.nan)

    df["close_position"] = (
        (df["close"] - df["low"]) / candle_range
    )

    df["bullish"] = df["close"] > df["open"]

    # Pine ATR compression
    df["atr_average"] = df["atr"].rolling(20).mean()

    df["atr_compression"] = (
        df["atr"] < df["atr_average"] * 0.95
    )

    # Pine Bollinger width compression
    bb_basis = df["close"].rolling(20).mean()
    bb_std = df["close"].rolling(20).std()

    df["bb_width"] = (
        (4 * bb_std)
        / bb_basis.replace(0, np.nan)
    )

    df["bb_width_average"] = df["bb_width"].rolling(20).mean()

    df["bb_compression"] = (
        df["bb_width"] < df["bb_width_average"] * 0.85
    )

    df["compression"] = (
        df["atr_compression"].fillna(False)
        | df["bb_compression"].fillna(False)
    )

    # Pine liquidity sweep: lowest(low, 20)[1]
    prior_low_20 = df["low"].rolling(20).min().shift(1)

    df["sweep"] = (
        (df["low"] < prior_low_20)
        & (df["close"] > prior_low_20)
        & (df["close"] > df["open"])
    )

    # Pine pivot structure, pivot length = 5
    pivot_len = 5

    pivot_high = df["high"].shift(pivot_len).rolling(
        2 * pivot_len + 1
    ).max()

    pivot_low = df["low"].shift(pivot_len).rolling(
        2 * pivot_len + 1
    ).min()

    center_high = df["high"].shift(pivot_len)
    center_low = df["low"].shift(pivot_len)

    confirmed_ph = (
        center_high.notna()
        & (center_high == pivot_high)
    )

    confirmed_pl = (
        center_low.notna()
        & (center_low == pivot_low)
    )

    df["pivot_high_event"] = confirmed_ph
    df["pivot_low_event"] = confirmed_pl

    ph_values = center_high.where(confirmed_ph)
    pl_values = center_low.where(confirmed_pl)

    df["last_pivot_high"] = ph_values.ffill()
    df["last_pivot_low"] = pl_values.ffill()

    df["previous_pivot_low"] = (
        df["last_pivot_low"].shift(1)
    )

    # Pine higherLow: new confirmed pivot low > previous pivot low
    df["higher_low"] = (
        confirmed_pl
        & df["previous_pivot_low"].notna()
        & (df["last_pivot_low"] > df["previous_pivot_low"])
    )

    previous_pivot_high = df["last_pivot_high"].shift(1)

    df["bos"] = (
        df["last_pivot_high"].notna()
        & (df["close"] > df["last_pivot_high"])
        & (df["close"].shift(1) <= previous_pivot_high)
    )

    # Range breakout for Hunter
    df["range_break"] = (
        df["close"] > df["high"].rolling(10).max().shift(1)
    )

    # Approximate last bullish BOS order block
    df["ob_top"] = np.nan
    df["ob_bottom"] = np.nan

    last_ob_top = np.nan
    last_ob_bottom = np.nan

    for i in range(len(df)):

        if bool(df["bos"].iloc[i]):

            strong_bull = (
                df["close"].iloc[i] > df["open"].iloc[i]
                and df["body"].iloc[i] >= df["atr"].iloc[i] * 0.5
            )

            volume_ok = (
                df["volume"].iloc[i]
                >= df["vol_ma"].iloc[i] * 1.2
                if pd.notna(df["vol_ma"].iloc[i])
                else False
            )

            if strong_bull and volume_ok:

                for offset in range(1, 11):

                    j = i - offset

                    if j < 0:
                        break

                    if df["close"].iloc[j] < df["open"].iloc[j]:
                        last_ob_top = df["open"].iloc[j]
                        last_ob_bottom = df["low"].iloc[j]
                        break

        df.loc[df.index[i], "ob_top"] = last_ob_top
        df.loc[df.index[i], "ob_bottom"] = last_ob_bottom

    return df


# =========================================================
# SIGNAL ENGINE - PINE ALIGNED
# =========================================================

def analyze_symbol(df1, df4):

    df1 = calculate_indicators(df1)
    df4 = calculate_indicators(df4)

    if len(df1) < MIN_CANDLES or len(df4) < MIN_CANDLES:
        return None

    x = df1.iloc[-1]
    y = df4.iloc[-1]

    required = [
        x["rsi"], x["ema20"], x["ema50"], x["ema200"],
        x["atr"], x["adx"], x["rvol"],
        x["support"], x["support_distance"],
        x["close_position"],
        y["close"], y["ema50"]
    ]

    if any(pd.isna(v) for v in required):
        return None

    price = safe_float(x["close"])
    rsi = safe_float(x["rsi"])
    rvol = safe_float(x["rvol"])
    adx = safe_float(x["adx"])

    # Pine htf_bull is current chart TF close > EMA200.
    # On the 1H chart, this is the 1H EMA200 condition.
    htf_bull_1h = (
        price > safe_float(x["ema200"])
    )

    above_ema50 = (
        price > safe_float(x["ema50"])
    )

    # Pine dashboard 4H trend: 4H close > 4H EMA50
    htf_bull_4h = (
        safe_float(y["close"]) > safe_float(y["ema50"])
    )

    bullish = truth(x["bullish"])
    close_position = safe_float(x["close_position"])

    # Recent sweep: Pine sweepBars = 10
    sweep_recent = truth(
        df1["sweep"].tail(10).any()
    )

    # Higher low and BOS are current-bar events in Pine.
    higher_low = truth(x["higher_low"])
    bos = truth(x["bos"])

    # Pine compression: ATR OR Bollinger compression
    compression_now = truth(x["compression"])

    compression_recent = truth(
        df1["compression"].iloc[-15:-1].any()
    )

    # -----------------------------------------------------
    # EARLY E - minimum score 2 of 3
    # -----------------------------------------------------

    structure_score = int(
        sweep_recent or higher_low or bos
    )

    volume_ok = (
        rvol >= 1.2
        and bullish
        and close_position >= 0.60
    )

    volume_score = int(volume_ok)

    compression_score = int(
        compression_now
    )

    early_score = (
        structure_score
        + volume_score
        + compression_score
    )

    early_signal = (
        early_score >= 2
        and 40 <= rsi <= 78
        and htf_bull_1h
        and above_ema50
    )

    # -----------------------------------------------------
    # BOS BUY
    # Pine: (recentSweep OR higherLow) AND current BOS
    # -----------------------------------------------------

    bos_buy_signal = (
        (sweep_recent or higher_low)
        and bos
        and bullish
    )

    # -----------------------------------------------------
    # PUMP
    # Pine: current BOS + RSI 45..75 + RVOL 1.3
    # + 1H close > EMA200
    # -----------------------------------------------------

    pump_signal = (
        bos
        and 45 <= rsi <= 75
        and rvol >= 1.3
        and htf_bull_1h
    )

    # -----------------------------------------------------
    # EARLY WARNING
    # -----------------------------------------------------

    ob_top = safe_float(x["ob_top"], np.nan)
    ob_bottom = safe_float(x["ob_bottom"], np.nan)

    ob_retest = (
        np.isfinite(ob_top)
        and np.isfinite(ob_bottom)
        and safe_float(x["low"]) <= ob_top
        and price >= ob_bottom
    )

    early_warning = (
        (sweep_recent or higher_low or ob_retest)
        and 45 <= rsi <= 75
        and rvol >= 1.0
        and bullish
        and close_position >= 0.60
        and htf_bull_1h
    )

    # -----------------------------------------------------
    # HUNTER
    # Pine defaults:
    # volume 2.5x, body 1.5 ATR, support 5%,
    # squeeze recent 10 bars, range 10 bars,
    # max rise 10% over 24 bars.
    # -----------------------------------------------------

    bars_since_squeeze = None

    compression_flags = (
        df1["compression"].fillna(False).to_numpy()
    )

    for offset in range(1, min(100, len(df1))):
        if compression_flags[-1 - offset]:
            bars_since_squeeze = offset
            break

    squeeze_recent = (
        bars_since_squeeze is not None
        and bars_since_squeeze < 10
    )

    near_support = (
        safe_float(x["support_distance"]) <= 5.0
    )

    body_atr = (
        safe_float(x["body"])
        / max(safe_float(x["atr"]), 1e-12)
    )

    explosive_candle = (
        body_atr >= 1.5
        and close_position >= 0.70
        and bullish
    )

    vol_spike = rvol >= 2.5

    struct_break = (
        bos or truth(x["range_break"])
    )

    low_ref = safe_float(
        df1["low"].iloc[-25:-1].min(),
        price
    )

    previous_close = safe_float(
        df1["close"].iloc[-2],
        price
    )

    rise_before = (
        (previous_close - low_ref) / low_ref * 100
        if low_ref > 0
        else 0
    )

    not_pumped = rise_before <= 10.0

    hunter_signal = (
        squeeze_recent
        and near_support
        and explosive_candle
        and vol_spike
        and struct_break
        and not_pumped
    )

    # -----------------------------------------------------
    # BREAKOUT APPROXIMATION
    # Weekly/monthly levels are not supplied by this
    # scanner's current candle requests.
    # -----------------------------------------------------

    breakout_signal = (
        truth(x["range_break"])
        and rvol >= 1.5
    )

    signals = []

    if early_signal:
        signals.append("EARLY E")

    if bos_buy_signal:
        signals.append("BOS BUY")

    if pump_signal:
        signals.append("PUMP")

    if early_warning:
        signals.append("EARLY WARNING")

    if hunter_signal:
        signals.append("HUNTER")

    if breakout_signal:
        signals.append("BREAKOUT")

    if not signals:
        return None

    return {
        "price": price,
        "rsi": rsi,
        "rvol": rvol,
        "adx": adx,
        "support_distance": safe_float(x["support_distance"]),
        "htf_bullish": htf_bull_4h,
        "htf_bull_1h": htf_bull_1h,
        "signals": signals,
        "ema20": safe_float(x["ema20"]),
        "ema50": safe_float(x["ema50"]),
        "ema200": safe_float(x["ema200"]),
        "early_score": early_score,
        "structure_score": structure_score,
        "volume_score": volume_score,
        "compression_score": compression_score,
        "bos": bos,
        "sweep_recent": sweep_recent,
        "higher_low": higher_low,
        "body_atr": body_atr,
        "rise_before": rise_before
    }


# =========================================================
# COOLDOWN
# =========================================================

COOLDOWNS = {
    "EARLY E": 8,
    "EARLY WARNING": 8,
    "BOS BUY": 10,
    "PUMP": 10,
    "HUNTER": 12,
    "BREAKOUT": 10
}


def filter_new_signals(base, signals, state):

    now = int(time.time())
    fresh = []

    for signal in signals:

        key = f"{base}:{signal}"
        last_time = int(state.get(key, 0))

        cooldown = COOLDOWNS.get(signal, 8) * 3600

        if now - last_time >= cooldown:
            fresh.append(signal)

    return fresh


def update_signal_state(base, signals, state):

    now = int(time.time())

    for signal in signals:
        state[f"{base}:{signal}"] = now


# =========================================================
# TELEGRAM MESSAGE
# =========================================================

def build_message(base, lbank, result, source, gap):

    signals_text = "\n".join(
        f"🔥 {signal}" for signal in result["signals"]
    )

    htf = (
        "BULLISH 🟢"
        if result["htf_bullish"]
        else "BEARISH 🔴"
    )

    trend_1h = (
        "BULLISH 🟢"
        if result["htf_bull_1h"]
        else "BEARISH 🔴"
    )

    return (
        f"🎯 PUMP HUNTER LBANK PRO {VERSION}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🪙 {base}/USDT\n"
        "⏱ TIMEFRAME: 1H CLOSED\n"
        "🟢 LONG ONLY\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"💰 Source Price: {result['price']:.8g}\n"
        f"🏦 LBank Price: {lbank['price']:.8g}\n"
        f"📏 Price Gap: {gap:.2f}%\n"
        f"📡 Candle Source: {source}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"{signals_text}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"📊 RSI: {result['rsi']:.2f}\n"
        f"📈 RVOL: {result['rvol']:.2f}x\n"
        f"ADX: {result['adx']:.2f}\n"
        f"📍 Support Distance: {result['support_distance']:.2f}%\n"
        f"🧭 1H Trend: {trend_1h}\n"
        f"🧭 4H Trend: {htf}\n"
        f"🎯 EARLY Score: {result['early_score']}/3\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "⚠️ Verify price and liquidity on LBank."
    )


# =========================================================
# SCAN ONE SYMBOL
# =========================================================

def scan_one(base, lbank, okx_symbols, bybit_symbols):

    try:

        df1, df4, source = get_market_data(
            base,
            okx_symbols,
            bybit_symbols
        )

        result = analyze_symbol(df1, df4)

        if not result:
            return {
                "base": base,
                "status": "no_signal",
                "source": source
            }

        lbank_price = lbank["price"]

        if lbank_price <= 0:
            return {
                "base": base,
                "status": "invalid_lbank_price"
            }

        gap = abs(
            (result["price"] - lbank_price)
            / lbank_price
        ) * 100

        if gap > MAX_PRICE_GAP_PCT:
            return {
                "base": base,
                "status": "price_gap",
                "gap": gap,
                "source": source
            }

        return {
            "base": base,
            "status": "signal",
            "source": source,
            "result": result,
            "lbank": lbank,
            "gap": gap
        }

    except Exception as exc:

        return {
            "base": base,
            "status": "error",
            "error": str(exc)
        }


# =========================================================
# MAIN
# =========================================================

def main():

    start = time.time()

    log.info("=============== PUMP HUNTER %s ===============", VERSION)

    state = load_state()

    # LBank contracts
    lbank_contracts = get_lbank_contracts()

    # OKX symbols
    try:
        okx_symbols = get_okx_symbols()
    except Exception as exc:
        log.error("OKX symbol list failed: %s", exc)
        okx_symbols = {}

    # Bybit symbols
    try:
        bybit_symbols = get_bybit_symbols()
    except Exception as exc:
        log.error("Bybit symbol list failed: %s", exc)
        bybit_symbols = {}

    log.info(
        "Source symbols | OKX: %d | Bybit: %d",
        len(okx_symbols),
        len(bybit_symbols)
    )

    selected = sorted(
        lbank_contracts.items(),
        key=lambda item: item[1]["turnover"],
        reverse=True
    )[:SCAN_TOP]

    log.info("Symbols selected: %d", len(selected))

    okx_count = sum(
        1 for base, _ in selected if base in okx_symbols
    )

    bybit_count = sum(
        1 for base, _ in selected if base in bybit_symbols
    )

    both_count = sum(
        1 for base, _ in selected
        if base in okx_symbols and base in bybit_symbols
    )

    neither_count = sum(
        1 for base, _ in selected
        if base not in okx_symbols and base not in bybit_symbols
    )

    log.info(
        "Coverage | OKX: %d | Bybit: %d | Both: %d | Neither: %d",
        okx_count, bybit_count, both_count, neither_count
    )

    results = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:

        futures = {
            executor.submit(
                scan_one,
                base,
                lbank,
                okx_symbols,
                bybit_symbols
            ): base
            for base, lbank in selected
        }

        for future in as_completed(futures):

            try:
                results.append(future.result())

            except Exception as exc:

                base = futures[future]

                results.append({
                    "base": base,
                    "status": "error",
                    "error": str(exc)
                })

    scanned = sum(
        1 for r in results
        if r["status"] in ("signal", "no_signal", "price_gap")
    )

    errors = [
        r for r in results
        if r["status"] == "error"
    ]

    signals = [
        r for r in results
        if r["status"] == "signal"
    ]

    no_signal = sum(
        1 for r in results if r["status"] == "no_signal"
    )

    price_gap = sum(
        1 for r in results if r["status"] == "price_gap"
    )

    log.info("================ SCAN RESULTS ================")
    log.info("Selected: %d", len(selected))
    log.info("Scanned: %d", scanned)
    log.info("No signal: %d", no_signal)
    log.info("Price gap rejected: %d", price_gap)
    log.info("Errors: %d", len(errors))
    log.info("Signals found: %d", len(signals))

    for item in errors[:30]:
        log.warning(
            "DATA ERROR | %s | %s",
            item["base"],
            item.get("error", "unknown")
        )

    sent = 0

    for item in signals:

        if sent >= MAX_ALERTS:
            break

        base = item["base"]

        fresh = filter_new_signals(
            base,
            item["result"]["signals"],
            state
        )

        if not fresh:
            continue

        item["result"]["signals"] = fresh

        message = build_message(
            base,
            item["lbank"],
            item["result"],
            item["source"],
            item["gap"]
        )

        if send_telegram(message):

            update_signal_state(base, fresh, state)
            sent += 1

            log.info(
                "TELEGRAM SENT | %s | %s | %s",
                base,
                item["source"],
                ",".join(fresh)
            )

    save_state(state)

    elapsed = time.time() - start

    log.info("Telegram sent: %d", sent)
    log.info("Elapsed: %.1f seconds", elapsed)
    log.info("================ SCAN COMPLETE ================")


if __name__ == "__main__":

    try:
        main()

    except Exception as exc:
        log.exception("FATAL SCANNER ERROR: %s", exc)
        raise
