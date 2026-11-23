
import os
import json
import time
import logging
import requests
import pandas as pd
import numpy as np

from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================================================
# PUMP HUNTER LBANK PRO V5
# LONG ONLY | CLOSED 1H + 4H
# PRIMARY: OKX SWAP
# FALLBACK: BYBIT LINEAR
# TARGET: LBANK FUTURES
# =========================================================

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
    "User-Agent": "Mozilla/5.0 PumpHunter-LBank-V5"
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
    response = SESSION.get(
        url,
        params=params,
        timeout=timeout
    )
    response.raise_for_status()
    return response.json()


# =========================================================
# HELPERS
# =========================================================

def safe_float(value, default=0.0):
    try:
        return float(value)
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

    instrument_url = (
        LBANK_BASE + "/cfd/openApi/v1/pub/instrument"
    )

    instrument_response = http_get(
        instrument_url,
        {"productGroup": PRODUCT_GROUP}
    )

    instruments = extract_rows(instrument_response)

    if not instruments:
        raise RuntimeError(
            "LBank returned no instruments: "
            + str(instrument_response)[:500]
        )

    market_url = (
        LBANK_BASE + "/cfd/openApi/v1/pub/marketData"
    )

    market_response = http_get(
        market_url,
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

    log.info(
        "LBank valid USDT contracts: %d",
        len(contracts)
    )

    if not contracts:
        raise RuntimeError(
            "No LBank contracts passed filters. "
            "Check productGroup and turnover units."
        )

    return contracts


# =========================================================
# OKX SYMBOL LIST
# FIXED: PARSE instId DIRECTLY
# Example: BTC-USDT-SWAP -> BTC
# =========================================================

def get_okx_symbols():

    url = OKX_BASE + "/api/v5/public/instruments"

    response = http_get(
        url,
        {"instType": "SWAP"}
    )

    if str(response.get("code")) != "0":
        raise RuntimeError(
            "OKX instruments API: " + str(response)[:500]
        )

    symbols = {}

    for item in response.get("data", []):

        inst_id = str(
            item.get("instId", "")
        ).upper().strip()

        state = str(item.get("state", "")).lower()

        settle = str(
            item.get("settleCcy", "")
        ).upper()

        parts = inst_id.split("-")

        if len(parts) != 3:
            continue

        base, quote, contract_type = parts

        if quote != "USDT":
            continue

        if contract_type != "SWAP":
            continue

        if settle and settle != "USDT":
            continue

        if state != "live":
            continue

        symbols[base] = inst_id

    log.info("OKX USDT swap symbols: %d", len(symbols))

    if not symbols:
        raise RuntimeError(
            "OKX returned zero USDT swaps. "
            "Check API response and instrument fields."
        )

    return symbols


# =========================================================
# BYBIT SYMBOL LIST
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
            raise RuntimeError(
                "Bybit instruments API: " + str(response)[:500]
            )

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

            base = str(
                item.get("baseCoin", "")
            ).upper()

            symbol = str(
                item.get("symbol", "")
            ).upper()

            if base and symbol:
                symbols[base] = symbol

        cursor = result.get("nextPageCursor")

        if not cursor:
            break

    log.info("Bybit USDT perpetual symbols: %d", len(symbols))

    if not symbols:
        raise RuntimeError(
            "Bybit returned zero USDT perpetual symbols"
        )

    return symbols


# =========================================================
# OKX CLOSED CANDLES
# =========================================================

def get_okx_ohlc(inst_id, interval):

    bar = "1H" if interval == "1h" else "4H"

    url = OKX_BASE + "/api/v5/market/candles"

    response = http_get(
        url,
        {
            "instId": inst_id,
            "bar": bar,
            "limit": str(OHLC_LIMIT)
        }
    )

    if str(response.get("code")) != "0":
        raise RuntimeError(
            "OKX candle API: " + str(response)[:300]
        )

    rows = response.get("data", [])

    if not rows:
        raise RuntimeError("OKX returned empty candles")

    records = []

    for row in rows:

        if len(row) < 9:
            continue

        # Confirm = 1 means candle is closed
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

    df = (
        df.sort_values("time")
        .drop_duplicates(subset=["time"])
        .reset_index(drop=True)
    )

    if len(df) < MIN_CANDLES:
        raise RuntimeError(
            f"OKX insufficient closed candles: {len(df)}"
        )

    return df


# =========================================================
# BYBIT CLOSED CANDLES
# =========================================================

def get_bybit_ohlc(symbol, interval):

    interval_code = "60" if interval == "1h" else "240"

    url = BYBIT_BASE + "/v5/market/kline"

    response = http_get(
        url,
        {
            "category": "linear",
            "symbol": symbol,
            "interval": interval_code,
            "limit": OHLC_LIMIT
        }
    )

    if str(response.get("retCode")) != "0":
        raise RuntimeError(
            "Bybit candle API: " + str(response)[:300]
        )

    rows = response.get("result", {}).get("list", [])

    if not rows:
        raise RuntimeError("Bybit returned empty candles")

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

        # Exclude currently forming candle
        if close_time_ms >= now_ms:
            continue

        records.append({
            "time": pd.to_datetime(
                start_ms, unit="ms", utc=True
            ),
            "open": safe_float(row[1]),
            "high": safe_float(row[2]),
            "low": safe_float(row[3]),
            "close": safe_float(row[4]),
            "volume": safe_float(row[5])
        })

    df = pd.DataFrame(records)

    if df.empty:
        raise RuntimeError("Bybit has no closed candles")

    df = (
        df.sort_values("time")
        .drop_duplicates(subset=["time"])
        .reset_index(drop=True)
    )

    if len(df) < MIN_CANDLES:
        raise RuntimeError(
            f"Bybit insufficient closed candles: {len(df)}"
        )

    return df


# =========================================================
# DATA SOURCE ROUTER
# OKX FIRST -> BYBIT SECOND
# =========================================================

def get_market_data(base, okx_symbols, bybit_symbols):

    errors = []

    if base in okx_symbols:

        inst_id = okx_symbols[base]

        try:

            df1 = get_okx_ohlc(inst_id, "1h")
            df4 = get_okx_ohlc(inst_id, "4h")

            return df1, df4, "OKX"

        except Exception as exc:

            errors.append("OKX: " + str(exc))

            log.warning(
                "%s OKX failed: %s",
                base, exc
            )

    else:
        errors.append("OKX: symbol not listed")

    if base in bybit_symbols:

        symbol = bybit_symbols[base]

        try:

            df1 = get_bybit_ohlc(symbol, "1h")
            df4 = get_bybit_ohlc(symbol, "4h")

            return df1, df4, "BYBIT"

        except Exception as exc:

            errors.append("Bybit: " + str(exc))

            log.warning(
                "%s Bybit failed: %s",
                base, exc
            )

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

    middle = df["close"].rolling(20).mean()
    std = df["close"].rolling(20).std()

    df["bb_width"] = (
        (4 * std) / middle.replace(0, np.nan)
    )

    df["compression"] = (
        df["bb_width"]
        < df["bb_width"].rolling(50).quantile(0.25)
    )

    previous_high = (
        df["high"].rolling(20).max().shift(1)
    )

    df["breakout"] = (
        (df["close"] > previous_high)
        & (df["close"].shift(1) <= previous_high)
    )

    prior_low = df["low"].rolling(10).min().shift(1)

    df["sweep"] = (
        (df["low"] < prior_low)
        & (df["close"] > prior_low)
    )

    structure_high = df["high"].rolling(10).max().shift(1)

    df["bos"] = (
        (df["close"] > structure_high)
        & (df["close"].shift(1) <= structure_high)
    )

    return df


# =========================================================
# LONG SIGNAL ENGINE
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
        x["atr"], x["adx"], x["close"],
        y["ema200"], y["ema20"], y["ema50"]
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

    sweep_recent = bool(df1["sweep"].tail(5).any())
    bos_recent = bool(df1["bos"].tail(5).any())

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

    if score >= 2 and rsi_valid and above_ema200:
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
        safe_float(x["body"])
        / max(safe_float(x["atr"]), 1e-12)
    )

    previous_price = safe_float(
        df1["close"].iloc[-11],
        price
    )

    rise_10 = (
        (price / previous_price) - 1
    ) * 100 if previous_price > 0 else 0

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

    if (
        bool(x["breakout"])
        and rvol >= 1.5
        and above_ema200
    ):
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

    return (
        "🎯 PUMP HUNTER LBANK PRO V5\n"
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

    log.info("=============== PUMP HUNTER V5 ===============")

    state = load_state()

    # 1. LBank
    lbank_contracts = get_lbank_contracts()

    # 2. OKX
    try:
        okx_symbols = get_okx_symbols()
    except Exception as exc:
        log.error("OKX symbol list failed: %s", exc)
        okx_symbols = {}

    # 3. Bybit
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

    # 4. Select LBank contracts
    selected = sorted(
        lbank_contracts.items(),
        key=lambda item: item[1]["turnover"],
        reverse=True
    )[:SCAN_TOP]

    log.info("Symbols selected: %d", len(selected))

    # 5. Coverage
    okx_count = sum(
        1 for base, _ in selected
        if base in okx_symbols
    )

    bybit_count = sum(
        1 for base, _ in selected
        if base in bybit_symbols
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
        okx_count,
        bybit_count,
        both_count,
        neither_count
    )

    # 6. Scan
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

    # 7. Statistics
    scanned = sum(
        1 for r in results
        if r["status"] in [
            "signal",
            "no_signal",
            "price_gap"
        ]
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

    for item in errors[:30]:

        log.warning(
            "DATA ERROR | %s | %s",
            item["base"],
            item.get("error", "unknown")
        )

    # 8. Telegram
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
