
import os
import json
import time
import logging
import requests
import pandas as pd
import numpy as np

from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================================================
# PUMP HUNTER LBANK PRO V4
# LONG ONLY | 1H CLOSED CANDLES
# PRIMARY: BINANCE FUTURES
# FALLBACK: OKX SWAP
# TARGET MARKET: LBANK FUTURES
# =========================================================

# ---------------- CONFIG ----------------

TIMEFRAME = "1h"
HTF_TIMEFRAME = "4h"

SCAN_TOP = int(os.getenv("SCAN_TOP", "200"))
OHLC_LIMIT = 300

MIN_CANDLES = 100
MIN_24H_TURNOVER = float(
    os.getenv("MIN_24H_TURNOVER_USDT", "100000")
)

MAX_PRICE_GAP_PCT = float(
    os.getenv("MAX_PRICE_GAP_PCT", "3")
)

MAX_ALERTS = int(os.getenv("MAX_ALERTS", "60"))
MAX_WORKERS = int(os.getenv("MAX_WORKERS", "8"))

PRODUCT_GROUP = os.getenv(
    "LBANK_PRODUCT_GROUP", "SwapU"
)

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
CHAT_ID = os.getenv("CHAT_ID", "")

STATE_FILE = "state.json"

LBANK_BASE = "https://lbkperp.lbank.com"
BINANCE_BASE = "https://fapi.binance.com"
OKX_BASE = "https://www.okx.com"

SESSION = requests.Session()
SESSION.headers.update({
    "User-Agent": "PumpHunter-LBank/4.0"
})

# ---------------- LOGGING ----------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

log = logging.getLogger("PUMP_HUNTER")

# =========================================================
# HTTP
# =========================================================

def http_get(url, params=None, timeout=20):
    response = SESSION.get(
        url,
        params=params,
        timeout=timeout
    )

    response.raise_for_status()

    return response.json()


# =========================================================
# GENERAL HELPERS
# =========================================================

def safe_float(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def normalize_base(value):
    value = str(value).upper().strip()

    for suffix in ["/USDT:USDT", "-USDT-SWAP", "USDT"]:
        if value.endswith(suffix):
            value = value[:-len(suffix)]

    return value.replace("/", "").replace("-", "")


def load_state():
    if not os.path.exists(STATE_FILE):
        return {}

    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_state(state):
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)


# =========================================================
# TELEGRAM
# =========================================================

def send_telegram(message):
    if not BOT_TOKEN or not CHAT_ID:
        log.warning("Telegram credentials not configured")
        return False

    url = (
        f"https://api.telegram.org/bot"
        f"{BOT_TOKEN}/sendMessage"
    )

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
            log.error("Telegram rejected message: %s", result)
            return False

        return True

    except Exception as exc:
        log.error("Telegram error: %s", exc)
        return False


# =========================================================
# LBANK CONTRACTS
# =========================================================

def extract_rows(data):
    if isinstance(data, list):
        return data

    if isinstance(data, dict):
        for key in ["data", "result", "list"]:
            value = data.get(key)

            if isinstance(value, list):
                return value

            if isinstance(value, dict):
                for subkey in ["list", "data", "rows"]:
                    subvalue = value.get(subkey)
                    if isinstance(subvalue, list):
                        return subvalue

    return []


def get_lbank_contracts():

    url = LBANK_BASE + "/cfd/openApi/v1/pub/instrument"

    data = http_get(
        url,
        params={"productGroup": PRODUCT_GROUP}
    )

    instruments = extract_rows(data)

    if not instruments:
        raise RuntimeError(
            "LBank instrument API returned no contracts. "
            f"Response: {str(data)[:500]}"
        )

    market_url = LBANK_BASE + "/cfd/openApi/v1/pub/marketData"

    market_data = http_get(
        market_url,
        params={"productGroup": PRODUCT_GROUP}
    )

    markets = extract_rows(market_data)

    market_map = {}

    for item in markets:
        symbol = str(item.get("symbol", "")).upper()

        market_map[symbol] = {
            "price": safe_float(item.get("lastPrice")),
            "turnover": safe_float(item.get("turnover"))
        }

    contracts = {}

    for item in instruments:

        base = str(
            item.get("baseCurrency", "")
        ).upper().strip()

        quote = str(
            item.get("clearCurrency", "")
        ).upper().strip()

        raw_symbol = str(
            item.get("symbol", "")
        ).upper().strip()

        if not base or quote != "USDT":
            continue

        market = market_map.get(raw_symbol, {})

        price = market.get("price", 0)
        turnover = market.get("turnover", 0)

        if price <= 0:
            continue

        if turnover < MIN_24H_TURNOVER:
            continue

        contracts[base] = {
            "base": base,
            "symbol": raw_symbol,
            "price": price,
            "turnover": turnover
        }

    log.info("LBank valid USDT contracts: %s", len(contracts))

    if not contracts:
        raise RuntimeError(
            "No LBank contracts passed filters. "
            "Check productGroup and turnover units."
        )

    return contracts


# =========================================================
# BINANCE FUTURES SYMBOLS
# =========================================================

def get_binance_symbols():

    url = BINANCE_BASE + "/fapi/v1/exchangeInfo"

    data = http_get(url)

    symbols = {}

    for item in data.get("symbols", []):

        if item.get("status") != "TRADING":
            continue

        if item.get("contractType") != "PERPETUAL":
            continue

        if item.get("quoteAsset") != "USDT":
            continue

        base = str(item.get("baseAsset", "")).upper()

        symbol = str(item.get("symbol", "")).upper()

        if base and symbol:
            symbols[base] = symbol

    log.info("Binance USDT perpetual symbols: %s", len(symbols))

    return symbols


# =========================================================
# OKX SWAP SYMBOLS
# =========================================================

def get_okx_symbols():

    url = OKX_BASE + "/api/v5/public/instruments"

    data = http_get(
        url,
        params={"instType": "SWAP"}
    )

    if str(data.get("code")) != "0":
        raise RuntimeError(f"OKX instruments error: {data}")

    symbols = {}

    for item in data.get("data", []):

        if item.get("state") != "live":
            continue

        if item.get("settleCcy") != "USDT":
            continue

        base = str(item.get("baseCcy", "")).upper()
        inst_id = str(item.get("instId", "")).upper()

        if base and inst_id.endswith("-USDT-SWAP"):
            symbols[base] = inst_id

    log.info("OKX USDT swap symbols: %s", len(symbols))

    return symbols


# =========================================================
# BINANCE OHLC
# =========================================================

def get_binance_ohlc(symbol, interval):

    url = BINANCE_BASE + "/fapi/v1/klines"

    data = http_get(
        url,
        params={
            "symbol": symbol,
            "interval": interval,
            "limit": OHLC_LIMIT
        }
    )

    if not isinstance(data, list):
        raise RuntimeError(
            f"Binance unexpected response: {str(data)[:300]}"
        )

    if not data:
        raise RuntimeError("Binance returned empty candles")

    df = pd.DataFrame(
        data,
        columns=[
            "time", "open", "high", "low", "close",
            "volume", "close_time", "quote_volume",
            "trades", "taker_base", "taker_quote", "ignore"
        ]
    )

    df = df[
        ["time", "open", "high", "low", "close", "volume"]
    ].copy()

    df["time"] = pd.to_datetime(
        df["time"], unit="ms", utc=True
    )

    for col in ["open", "high", "low", "close", "volume"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    now_ms = int(time.time() * 1000)

    close_times = [int(row[6]) for row in data]

    df["close_time_ms"] = close_times

    df = df[df["close_time_ms"] < now_ms]

    df = df.dropna().reset_index(drop=True)

    if len(df) < MIN_CANDLES:
        raise RuntimeError(
            f"Binance insufficient closed candles: {len(df)}"
        )

    return df.drop(columns=["close_time_ms"])


# =========================================================
# OKX OHLC
# =========================================================

def get_okx_ohlc(inst_id, interval):

    bar = "1H" if interval == "1h" else "4H"

    url = OKX_BASE + "/api/v5/market/candles"

    data = http_get(
        url,
        params={
            "instId": inst_id,
            "bar": bar,
            "limit": str(OHLC_LIMIT)
        }
    )

    if str(data.get("code")) != "0":
        raise RuntimeError(
            f"OKX candle error: {str(data)[:300]}"
        )

    rows = data.get("data", [])

    if not rows:
        raise RuntimeError("OKX returned empty candles")

    records = []

    for row in rows:

        if len(row) < 9:
            continue

        # OKX confirm: 1 = completed, 0 = incomplete
        if str(row[8]) != "1":
            continue

        records.append({
            "time": pd.to_datetime(
                int(row[0]), unit="ms", utc=True
            ),
            "open": safe_float(row[1]),
            "high": safe_float(row[2]),
            "low": safe_float(row[3]),
            "close": safe_float(row[4]),
            "volume": safe_float(row[5])
        })

    df = pd.DataFrame(records)

    if df.empty:
        raise RuntimeError("OKX has no confirmed candles")

    df = df.sort_values("time").reset_index(drop=True)

    if len(df) < MIN_CANDLES:
        raise RuntimeError(
            f"OKX insufficient closed candles: {len(df)}"
        )

    return df


# =========================================================
# DATA SOURCE FALLBACK
# =========================================================

def get_market_data(base, binance_symbols, okx_symbols):

    errors = []

    # Primary: Binance
    if base in binance_symbols:

        symbol = binance_symbols[base]

        try:
            df1 = get_binance_ohlc(symbol, "1h")
            df4 = get_binance_ohlc(symbol, "4h")

            return df1, df4, "BINANCE"

        except Exception as exc:
            errors.append(f"Binance: {exc}")

            log.warning(
                "%s Binance failed: %s",
                base, exc
            )

    else:
        errors.append("Binance: symbol not listed")

    # Fallback: OKX
    if base in okx_symbols:

        inst_id = okx_symbols[base]

        try:
            df1 = get_okx_ohlc(inst_id, "1h")
            df4 = get_okx_ohlc(inst_id, "4h")

            return df1, df4, "OKX"

        except Exception as exc:
            errors.append(f"OKX: {exc}")

            log.warning(
                "%s OKX failed: %s",
                base, exc
            )

    else:
        errors.append("OKX: symbol not listed")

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

    return 100 - (100 / (1 + rs))


def calculate_indicators(df):

    df = df.copy()

    df["ema20"] = df["close"].ewm(
        span=20, adjust=False
    ).mean()

    df["ema50"] = df["close"].ewm(
        span=50, adjust=False
    ).mean()

    df["ema200"] = df["close"].ewm(
        span=200, adjust=False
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

    plus_dm = df["high"].diff()
    minus_dm = -df["low"].diff()

    plus_dm = plus_dm.where(
        (plus_dm > minus_dm) & (plus_dm > 0), 0
    )

    minus_dm = minus_dm.where(
        (minus_dm > plus_dm) & (minus_dm > 0), 0
    )

    atr_safe = df["atr"].replace(0, np.nan)

    plus_di = 100 * (
        plus_dm.ewm(alpha=1/14, adjust=False).mean()
        / atr_safe
    )

    minus_di = 100 * (
        minus_dm.ewm(alpha=1/14, adjust=False).mean()
        / atr_safe
    )

    dx = 100 * (
        (plus_di - minus_di).abs()
        / (plus_di + minus_di).replace(0, np.nan)
    )

    df["adx"] = dx.ewm(
        alpha=1/14,
        adjust=False
    ).mean()

    df["rvol"] = (
        df["volume"]
        / df["volume"].rolling(20).mean().replace(0, np.nan)
    )

    df["support"] = df["low"].rolling(30).min()

    df["support_distance"] = (
        (df["close"] - df["support"])
        / df["close"].replace(0, np.nan)
    ) * 100

    df["body"] = (df["close"] - df["open"]).abs()

    candle_range = (
        df["high"] - df["low"]
    ).replace(0, np.nan)

    df["close_position"] = (
        (df["close"] - df["low"]) / candle_range
    )

    df["bullish"] = df["close"] > df["open"]

    # Bollinger compression
    middle = df["close"].rolling(20).mean()
    std = df["close"].rolling(20).std()

    df["bb_width"] = (
        (4 * std) / middle.replace(0, np.nan)
    )

    df["compression"] = (
        df["bb_width"]
        < df["bb_width"].rolling(50).quantile(0.25)
    )

    # Breakout of previous 20-bar high
    previous_high = (
        df["high"].rolling(20).max().shift(1)
    )

    df["breakout"] = (
        (df["close"] > previous_high)
        & (df["close"].shift(1) <= previous_high)
    )

    # Liquidity sweep: takes prior low and closes above it
    prior_low = df["low"].rolling(10).min().shift(1)

    df["sweep"] = (
        (df["low"] < prior_low)
        & (df["close"] > prior_low)
    )

    # BOS: close crosses previous local high
    structure_high = df["high"].rolling(10).max().shift(1)

    df["bos"] = (
        (df["close"] > structure_high)
        & (df["close"].shift(1) <= structure_high)
    )

    return df


# =========================================================
# SIGNAL ENGINE
# =========================================================

def analyze_symbol(df1, df4):

    df1 = calculate_indicators(df1)
    df4 = calculate_indicators(df4)

    if len(df1) < MIN_CANDLES or len(df4) < MIN_CANDLES:
        return None

    x = df1.iloc[-1]
    y = df4.iloc[-1]

    required = [
        x["rsi"], x["ema200"], x["rvol"],
        x["atr"], x["adx"], x["close"]
    ]

    if any(pd.isna(v) for v in required):
        return None

    price = float(x["close"])

    rsi = float(x["rsi"])
    rvol = float(x["rvol"])
    adx = float(x["adx"])

    above_ema200 = price > float(x["ema200"])

    rsi_valid = 45 <= rsi <= 75

    htf_bullish = (
        float(y["close"]) > float(y["ema200"])
        and float(y["ema20"]) > float(y["ema50"])
    )

    sweep_recent = bool(
        df1["sweep"].tail(5).any()
    )

    bos_recent = bool(
        df1["bos"].tail(5).any()
    )

    compression_recent = bool(
        df1["compression"].iloc[-15:-1].any()
    )

    bullish = bool(x["bullish"])

    close_position = safe_float(x["close_position"])

    score = 0

    if sweep_recent:
        score += 1

    if bos_recent:
        score += 1

    if rvol >= 1.2 and bullish and close_position >= 0.60:
        score += 1

    if compression_recent:
        score += 1

    signals = []

    if (
        score >= 2
        and rsi_valid
        and above_ema200
    ):
        signals.append("EARLY E")

    if (
        bos_recent
        and rsi_valid
        and above_ema200
        and (sweep_recent or htf_bullish)
    ):
        signals.append("BOS BUY")

    if (
        bos_recent
        and rsi_valid
        and above_ema200
        and rvol >= 1.3
        and htf_bullish
    ):
        signals.append("PUMP")

    if (
        (sweep_recent or compression_recent)
        and rsi_valid
        and rvol >= 1.0
        and bullish
        and close_position >= 0.60
        and above_ema200
    ):
        signals.append("EARLY WARNING")

    body_atr = (
        safe_float(x["body"]) / safe_float(x["atr"], 1)
    )

    rise_10 = (
        (price / safe_float(df1["close"].iloc[-11], price)) - 1
    ) * 100

    hunter = (
        compression_recent
        and safe_float(x["support_distance"]) <= 5
        and body_atr >= 1.5
        and close_position >= 0.70
        and rvol >= 2.5
        and (bos_recent or bool(x["breakout"]))
        and above_ema200
        and rise_10 <= 10
    )

    if hunter:
        signals.append("HUNTER")

    if bool(x["breakout"]) and rvol >= 1.5 and above_ema200:
        signals.append("BREAKOUT")

    if not signals:
        return None

    return {
        "price": price,
        "rsi": rsi,
        "rvol": rvol,
        "adx": adx,
        "support_distance": safe_float(x["support_distance"]),
        "htf_bullish": htf_bullish,
        "signals": signals,
        "ema20": safe_float(x["ema20"]),
        "ema50": safe_float(x["ema50"]),
        "ema200": safe_float(x["ema200"])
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
        key = f"{base}:{signal}"
        state[key] = now


# =========================================================
# MESSAGE
# =========================================================

def build_message(base, lbank, result, source, gap):

    signals_text = "\n".join(
        f"🔥 {signal}" for signal in result["signals"]
    )

    htf = "BULLISH 🟢" if result["htf_bullish"] else "BEARISH 🔴"

    return (
        "🎯 PUMP HUNTER LBANK PRO V4\n"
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
        f"🧭 4H Trend: {htf}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "⚠️ Confirm price and liquidity on LBank."
    )


# =========================================================
# SCAN ONE SYMBOL
# =========================================================

def scan_one(base, lbank, binance_symbols, okx_symbols):

    try:

        df1, df4, source = get_market_data(
            base,
            binance_symbols,
            okx_symbols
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

    log.info("=============== PUMP HUNTER V4 ===============")

    state = load_state()

    # 1. LBank contracts
    lbank_contracts = get_lbank_contracts()

    # 2. Binance symbols
    try:
        binance_symbols = get_binance_symbols()
    except Exception as exc:
        log.error("Binance symbol list failed: %s", exc)
        binance_symbols = {}

    # 3. OKX symbols
    try:
        okx_symbols = get_okx_symbols()
    except Exception as exc:
        log.error("OKX symbol list failed: %s", exc)
        okx_symbols = {}

    log.info(
        "Binance symbols: %d | OKX symbols: %d",
        len(binance_symbols),
        len(okx_symbols)
    )

    # 4. Sort LBank contracts by turnover
    selected = sorted(
        lbank_contracts.items(),
        key=lambda item: item[1]["turnover"],
        reverse=True
    )[:SCAN_TOP]

    log.info("Symbols selected: %d", len(selected))

    # 5. Source coverage
    binance_count = sum(
        1 for base, _ in selected
        if base in binance_symbols
    )

    okx_count = sum(
        1 for base, _ in selected
        if base in okx_symbols
    )

    both_count = sum(
        1 for base, _ in selected
        if base in binance_symbols and base in okx_symbols
    )

    log.info(
        "Coverage | Binance: %d | OKX: %d | Both: %d",
        binance_count,
        okx_count,
        both_count
    )

    # 6. Scan in parallel
    results = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:

        futures = {
            executor.submit(
                scan_one,
                base,
                lbank,
                binance_symbols,
                okx_symbols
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

    # 7. Statistics
    scanned = sum(
        1 for r in results
        if r["status"] in ["signal", "no_signal", "price_gap"]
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
        1 for r in results
        if r["status"] == "no_signal"
    )

    price_gap = sum(
        1 for r in results
        if r["status"] == "price_gap"
    )

    log.info("================ SCAN RESULTS ================")
    log.info("Selected: %d", len(selected))
    log.info("Scanned: %d", scanned)
    log.info("No signal: %d", no_signal)
    log.info("Price gap rejected: %d", price_gap)
    log.info("Errors: %d", len(errors))
    log.info("Signals found: %d", len(signals))

    for item in errors[:20]:
        log.warning(
            "DATA ERROR | %s | %s",
            item["base"],
            item.get("error", "unknown")
        )

    # 8. Telegram alerts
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

            update_signal_state(
                base,
                fresh,
                state
            )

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
