
import os
import sys
import json
import time
import logging
import requests
import ccxt
import pandas as pd
import numpy as np

# =========================================================
# PUMP HUNTER LBANK FUTURES V4
# LONG ONLY | 1H CLOSED CANDLES | 4H CONFIRMATION
# NO BINANCE DEPENDENCY
# =========================================================

TIMEFRAME = "1h"
SCAN_TOP = int(os.getenv("SCAN_TOP", "200"))
OHLC_LIMIT = 600
DAILY_LIMIT = 800
HTF_LIMIT = 260
MIN_CANDLES = 260

FETCH_LIMIT = 300
MAX_PAGES = 20
MAX_ALERTS = int(os.getenv("MAX_ALERTS", "60"))
MIN_QUOTE_VOLUME = float(os.getenv("MIN_QUOTE_VOLUME", "0"))

STATE_FILE = "signal_state_lbank.json"

BOT_TOKEN = os.getenv("BOT_TOKEN")
CHAT_ID = os.getenv("CHAT_ID")

# Signal settings
SUPPORT_LENGTH = 30
PIVOT_LEN = 5
SWEEP_BARS = 10
VOL_EARLY = 1.2

EARLY_COOLDOWN = 8
WARNING_COOLDOWN = 8
BOS_COOLDOWN = 10
PUMP_COOLDOWN = 10
HUNTER_COOLDOWN = 12
BO_COOLDOWN = 10

HUNTER_VOL_MULT = 2.5
HUNTER_BODY_ATR = 1.5
HUNTER_MAX_DIST = 5.0
HUNTER_SQUEEZE_BARS = 10
HUNTER_RANGE_LEN = 10
HUNTER_MAX_RISE = 10.0
HUNTER_CLOSE_POS = 0.70
HUNTER_NEED_TREND = False

RSI_LEN = 14
ADX_LEN = 14
VOL_LOOKBACK = 20

# =========================================================
# LOGGING
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

log = logging.getLogger("PUMP_HUNTER_LBANK")

# =========================================================
# EXCHANGE
# =========================================================

exchange = ccxt.lbank({
    "enableRateLimit": True,
    "timeout": 30000,
    "options": {
        "defaultType": "swap"
    }
})


# =========================================================
# GENERAL
# =========================================================

def safe_float(value, default=np.nan):
    try:
        value = float(value)
        return value if np.isfinite(value) else default
    except (TypeError, ValueError):
        return default


def load_state():
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def save_state(state):
    if len(state) > 5000:
        state = dict(list(state.items())[-3000:])

    temp = STATE_FILE + ".tmp"

    with open(temp, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)

    os.replace(temp, STATE_FILE)


def send_telegram(message):
    if not BOT_TOKEN or not CHAT_ID:
        log.error("Telegram credentials are missing.")
        return False

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    try:
        response = requests.post(
            url,
            data={
                "chat_id": CHAT_ID,
                "text": message,
                "disable_web_page_preview": True
            },
            timeout=25
        )

        result = response.json()

        if response.status_code == 200 and result.get("ok"):
            return True

        log.error("Telegram error: %s", result)

    except Exception as e:
        log.exception("Telegram exception: %s", e)

    return False


# =========================================================
# INDICATORS
# =========================================================

def pine_rma(series, length):
    values = pd.Series(series, dtype="float64")
    result = pd.Series(np.nan, index=values.index)
    arr = values.to_numpy()

    valid = np.flatnonzero(np.isfinite(arr))

    if len(valid) < length:
        return result

    seed_pos = valid[length - 1]
    previous = np.mean(arr[valid[:length]])
    result.iloc[seed_pos] = previous

    alpha = 1.0 / length

    for i in range(seed_pos + 1, len(arr)):
        if np.isfinite(arr[i]):
            previous += alpha * (arr[i] - previous)
        result.iloc[i] = previous

    return result


def pine_ema(series, length):
    return pd.Series(series, dtype="float64").ewm(
        span=length,
        adjust=False,
        min_periods=1
    ).mean()


def sma(series, length):
    return pd.Series(series).rolling(
        length,
        min_periods=length
    ).mean()


def calculate_rsi(close, length=14):
    change = close.diff()

    gain = pine_rma(change.clip(lower=0), length)
    loss = pine_rma(-change.clip(upper=0), length)

    rs = gain / loss.replace(0, np.nan)
    rsi = 100 - 100 / (1 + rs)

    rsi = rsi.mask((loss == 0) & (gain > 0), 100)
    rsi = rsi.mask((gain == 0) & (loss > 0), 0)
    rsi = rsi.mask((gain == 0) & (loss == 0), 50)

    return rsi


def calculate_dmi(high, low, close, length=14):
    up = high.diff()
    down = -low.diff()

    plus_dm = pd.Series(
        np.where((up > down) & (up > 0), up, 0.0),
        index=high.index
    )

    minus_dm = pd.Series(
        np.where((down > up) & (down > 0), down, 0.0),
        index=high.index
    )

    previous_close = close.shift(1)

    tr = pd.concat(
        [
            high - low,
            (high - previous_close).abs(),
            (low - previous_close).abs()
        ],
        axis=1
    ).max(axis=1)

    atr = pine_rma(tr, length)

    plus_di = 100 * pine_rma(plus_dm, length) / atr.replace(0, np.nan)
    minus_di = 100 * pine_rma(minus_dm, length) / atr.replace(0, np.nan)

    dx = (
        100 * (plus_di - minus_di).abs()
        / (plus_di + minus_di).replace(0, np.nan)
    )

    adx = pine_rma(dx, length)

    return atr, plus_di, minus_di, adx


def add_indicators(df):
    df = df.copy()

    for col in ["open", "high", "low", "close", "volume"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df["ema20"] = pine_ema(df.close, 20)
    df["ema50"] = pine_ema(df.close, 50)
    df["ema200"] = pine_ema(df.close, 200)

    df["rsi"] = calculate_rsi(df.close, RSI_LEN)

    atr, pdi, mdi, adx = calculate_dmi(
        df.high, df.low, df.close, ADX_LEN
    )

    df["atr"] = atr
    df["plus_di"] = pdi
    df["minus_di"] = mdi
    df["adx"] = adx

    df["vol_ma"] = sma(df.volume, VOL_LOOKBACK)
    df["vol_ratio"] = df.volume / df.vol_ma.replace(0, np.nan)

    df["blue_line"] = df.low.rolling(
        SUPPORT_LENGTH,
        min_periods=SUPPORT_LENGTH
    ).min()

    df["dist_support"] = (
        (df.close - df.blue_line)
        / df.blue_line.replace(0, np.nan)
    ) * 100

    df["dist_ema200"] = (
        (df.close - df.ema200)
        / df.ema200.replace(0, np.nan)
    ) * 100

    candle_range = (df.high - df.low).replace(0, np.nan)

    df["bull"] = df.close > df.open
    df["close_pos"] = (df.close - df.low) / candle_range

    atr_average = sma(df.atr, 20)
    atr_compression = df.atr < atr_average * 0.95

    bb_basis = sma(df.close, 20)
    bb_dev = df.close.rolling(20, min_periods=20).std(ddof=0) * 2

    bb_width = (
        (bb_dev * 2) / bb_basis.replace(0, np.nan)
    )

    bb_width_average = sma(bb_width, 20)
    bb_compression = bb_width < bb_width_average * 0.85

    df["compression"] = (
        atr_compression.fillna(False)
        | bb_compression.fillna(False)
    )

    return df


# =========================================================
# OHLCV FETCHING
# =========================================================

def fetch_ohlcv_paginated(symbol, timeframe, wanted):
    duration = exchange.parse_timeframe(timeframe) * 1000
    now = exchange.milliseconds()

    since = max(0, now - (wanted + 10) * duration)

    rows = []
    seen = set()
    pagination_stalled = False

    for page in range(MAX_PAGES):
        try:
            batch = exchange.fetch_ohlcv(
                symbol,
                timeframe=timeframe,
                since=since,
                limit=FETCH_LIMIT
            )

        except ccxt.BadRequest as e:
            log.warning(
                "%s %s rejected since/limit: %s",
                symbol, timeframe, e
            )

            try:
                batch = exchange.fetch_ohlcv(
                    symbol,
                    timeframe=timeframe,
                    limit=FETCH_LIMIT
                )
            except Exception as retry_error:
                log.error(
                    "Retry failed %s %s: %s",
                    symbol, timeframe, retry_error
                )
                break

        except Exception as e:
            log.error(
                "OHLCV request failed %s %s: %s",
                symbol, timeframe, e
            )
            break

        if not batch:
            break

        batch = [
            row for row in batch
            if row and len(row) >= 6
        ]

        if not batch:
            break

        new_rows = [
            row for row in batch
            if int(row[0]) not in seen
        ]

        if not new_rows:
            pagination_stalled = True
            break

        for row in new_rows:
            seen.add(int(row[0]))
            rows.append(row)

        newest = max(int(row[0]) for row in batch)
        next_since = newest + duration

        if next_since <= since or next_since >= now:
            break

        since = next_since

        if len(seen) >= wanted:
            break

        time.sleep(0.12)

    if not rows:
        return None

    unique = {int(row[0]): row for row in rows}

    rows = [
        unique[key]
        for key in sorted(unique)
        if key < now
    ]

    rows = rows[-wanted:]

    if not rows:
        return None

    if pagination_stalled and len(rows) < wanted:
        log.warning(
            "%s %s: pagination stalled; only %s/%s candles available",
            symbol, timeframe, len(rows), wanted
        )

    df = pd.DataFrame(
        [row[:6] for row in rows],
        columns=[
            "timestamp", "open", "high",
            "low", "close", "volume"
        ]
    )

    df["timestamp"] = pd.to_datetime(
        df.timestamp,
        unit="ms",
        utc=True
    )

    df.set_index("timestamp", inplace=True)
    df = df[~df.index.duplicated(keep="last")]

    return df.sort_index()


def remove_open_candle(df, timeframe):
    if df is None or df.empty:
        return df

    duration = exchange.parse_timeframe(timeframe) * 1000
    now = exchange.milliseconds()

    last_open = int(df.index[-1].timestamp() * 1000)

    if last_open + duration > now:
        return df.iloc[:-1].copy()

    return df


def fetch_frame(symbol, timeframe, wanted, remove_incomplete=True):
    try:
        df = fetch_ohlcv_paginated(symbol, timeframe, wanted)

        if df is None or df.empty:
            return None

        if remove_incomplete:
            df = remove_open_candle(df, timeframe)

        if df.empty:
            return None

        return df

    except Exception as e:
        log.error("Frame error %s %s: %s", symbol, timeframe, e)
        return None


# =========================================================
# DAILY / WEEKLY / MONTHLY / YEARLY RESISTANCE
# =========================================================

def period_is_complete(group, period, kind):
    if group.empty:
        return False

    first = group.index.min()
    last = group.index.max()

    if kind == "W":
        return (
            first.date() <= period.start_time.date()
            and last.date() >= period.end_time.date()
            and len(group) >= 7
        )

    if kind == "M":
        return (
            first.date() <= period.start_time.date()
            and last.date() >= period.end_time.date()
            and len(group) >= period.days_in_month - 2
        )

    if kind == "Y":
        expected = 366 if period.is_leap_year else 365
        return (
            first.date() <= period.start_time.date()
            and last.date() >= period.end_time.date()
            and len(group) >= expected - 5
        )

    return True


def add_resistances(hourly, daily):
    result = hourly.copy()

    for key in ["day", "week", "month", "year"]:
        result["prev_" + key] = np.nan

    if daily is None or daily.empty:
        return result

    d = daily.copy().sort_index()
    d = d[~d.index.duplicated(keep="last")]
    d["high"] = pd.to_numeric(d.high, errors="coerce")
    d = d.dropna(subset=["high"])

    if d.empty:
        return result

    result["prev_day"] = (
        d.high.shift(1).reindex(result.index, method="ffill")
    )

    for kind, freq, column in [
        ("W", "W-SUN", "prev_week"),
        ("M", "M", "prev_month"),
        ("Y", "Y", "prev_year")
    ]:
        periods = d.index.to_period(freq)
        groups = {p: g for p, g in d.groupby(periods)}
        highs = {p: g.high.max() for p, g in groups.items()}

        for timestamp in result.index:
            current = timestamp.to_period(freq)
            previous = current - 1
            group = groups.get(previous)

            if group is not None and period_is_complete(
                group, previous, kind
            ):
                result.at[timestamp, column] = highs[previous]

    return result


# =========================================================
# 4H TREND
# =========================================================

def get_htf_status(symbol):
    htf = fetch_frame(
        symbol,
        timeframe="4h",
        wanted=HTF_LIMIT,
        remove_incomplete=True
    )

    if htf is None or len(htf) < 205:
        return "N/A"

    ema200 = pine_ema(htf.close, 200).iloc[-1]
    close = htf.close.iloc[-1]

    if not np.isfinite(ema200):
        return "N/A"

    return "BULLISH" if close > ema200 else "BEARISH"


# =========================================================
# SYMBOL SELECTION
# =========================================================

def ticker_quote_volume(ticker):
    quote = safe_float(ticker.get("quoteVolume"), 0)

    if quote > 0:
        return quote

    base = safe_float(ticker.get("baseVolume"), 0)
    last = safe_float(ticker.get("last") or ticker.get("close"), 0)

    if base > 0 and last > 0:
        return base * last

    info = ticker.get("info") or {}

    for key in [
        "turnover", "turnover24h", "amount",
        "quoteVolume", "volume"
    ]:
        value = safe_float(info.get(key), 0)
        if value > 0:
            return value

    return 0.0


def get_top_symbols():
    log.info("Loading LBank markets...")

    markets = exchange.load_markets()

    try:
        tickers = exchange.fetch_tickers()
    except Exception as e:
        log.warning("fetch_tickers failed: %s", e)
        tickers = {}

    candidates = []
    fallback = []

    for symbol, market in markets.items():
        if not market.get("swap"):
            continue

        if not market.get("active", True):
            continue

        if market.get("quote") != "USDT":
            continue

        settle = market.get("settle")

        if settle not in (None, "", "USDT"):
            continue

        fallback.append(symbol)

        ticker = tickers.get(symbol)

        if not ticker:
            continue

        quote_volume = ticker_quote_volume(ticker)

        if quote_volume >= MIN_QUOTE_VOLUME:
            candidates.append((symbol, quote_volume))

    if candidates:
        candidates.sort(key=lambda x: x[1], reverse=True)
        selected = [x[0] for x in candidates[:SCAN_TOP]]

        log.info(
            "Selected %s USDT swap symbols by volume",
            len(selected)
        )

        return selected

    log.warning(
        "No usable ticker volume. Falling back to market list."
    )

    return fallback[:SCAN_TOP]


# =========================================================
# SIGNAL ENGINE
# =========================================================

def calculate_signals(raw, daily):
    df = add_indicators(raw)
    df = add_resistances(df, daily)

    if len(df) < MIN_CANDLES:
        return []

    columns = [
        "open", "high", "low", "close", "volume",
        "atr", "rsi", "adx", "ema50", "ema200",
        "vol_ratio", "vol_ma", "close_pos",
        "dist_support", "dist_ema200", "blue_line",
        "bull", "compression",
        "prev_day", "prev_week", "prev_month", "prev_year"
    ]

    a = {col: df[col].to_numpy() for col in columns}

    signals = []

    last_high = np.nan
    last_low = np.nan
    previous_pivot_low = np.nan

    last_sweep_bar = None
    last_compression_bar = None

    last_ob_top = np.nan
    last_ob_bottom = np.nan

    last_bos_bar = -100000
    last_early_bar = -100000
    last_warning_bar = -100000
    last_pump_bar = -100000
    last_hunter_bar = -100000
    last_bo_bar = -100000

    for i in range(len(df)):
        o, h, l, c = (
            a["open"][i], a["high"][i],
            a["low"][i], a["close"][i]
        )

        volume = a["volume"][i]
        atr = a["atr"][i]
        rsi = a["rsi"][i]
        adx = a["adx"][i]
        ema50 = a["ema50"][i]
        ema200 = a["ema200"][i]
        vr = a["vol_ratio"][i]
        cp = a["close_pos"][i]
        dist = a["dist_support"][i]
        blue = a["blue_line"][i]

        bull = bool(a["bull"][i]) if pd.notna(a["bull"][i]) else False
        compression = bool(a["compression"][i])

        previous_last_low = last_low
        previous_close = a["close"][i - 1] if i > 0 else np.nan

        # Pivots confirmed after PIVOT_LEN candles
        pivot_index = i - PIVOT_LEN

        if pivot_index >= PIVOT_LEN:
            start = pivot_index - PIVOT_LEN
            end = pivot_index + PIVOT_LEN + 1

            ph = a["high"][pivot_index]
            pl = a["low"][pivot_index]

            highs = a["high"][start:end]
            lows = a["low"][start:end]

            if np.isfinite(ph) and ph >= np.nanmax(highs):
                last_high = ph

            if np.isfinite(pl) and pl <= np.nanmin(lows):
                previous_pivot_low = last_low
                last_low = pl

        bos = (
            np.isfinite(last_high)
            and np.isfinite(previous_close)
            and c > last_high
            and previous_close <= last_high
        )

        # Liquidity sweep
        prev_swing_low = (
            np.nanmin(a["low"][i - 20:i])
            if i >= 20 else np.nan
        )

        sweep = (
            np.isfinite(prev_swing_low)
            and l < prev_swing_low
            and c > prev_swing_low
            and c > o
        )

        if sweep:
            last_sweep_bar = i

        recent_sweep = (
            last_sweep_bar is not None
            and i - last_sweep_bar <= SWEEP_BARS
        )

        higher_low = (
            np.isfinite(last_low)
            and np.isfinite(previous_pivot_low)
            and last_low > previous_pivot_low
        )

        # Order block
        vol_ma = a["vol_ma"][i]

        ob_created = (
            bull
            and np.isfinite(atr)
            and np.isfinite(vr)
            and (c - o) >= atr * 0.5
            and np.isfinite(vol_ma)
            and volume >= vol_ma * 1.2
            and bos
        )

        if ob_created:
            for j in range(i - 1, max(-1, i - 11), -1):
                if a["close"][j] < a["open"][j]:
                    last_ob_top = a["open"][j]
                    last_ob_bottom = a["low"][j]
                    break

        ob_touch = (
            np.isfinite(last_ob_top)
            and np.isfinite(last_ob_bottom)
            and l <= last_ob_top
            and c >= last_ob_bottom
        )

        # Resistance levels
        levels = {
            "D": a["prev_day"][i],
            "W": a["prev_week"][i],
            "M": a["prev_month"][i],
            "Y": a["prev_year"][i]
        }

        resistance = ""

        for name in ["D", "W", "M", "Y"]:
            level = levels[name]

            if (
                np.isfinite(level)
                and h >= level * 0.999
                and l <= level * 1.001
            ):
                resistance = name

        # Weekly / monthly breakout
        bo_type = ""

        if (
            np.isfinite(levels["W"])
            and c > levels["W"]
            and np.isfinite(previous_close)
            and previous_close <= levels["W"]
        ):
            bo_type = "W"

        elif (
            np.isfinite(levels["M"])
            and c > levels["M"]
            and np.isfinite(previous_close)
            and previous_close <= levels["M"]
        ):
            bo_type = "M"

        bo_signal = (
            i - last_bo_bar >= BO_COOLDOWN
            and np.isfinite(vr)
            and vr > 1.5
            and bull
            and bool(bo_type)
        )

        # BOS BUY
        bos_buy = (
            (recent_sweep or higher_low)
            and bos
            and bull
            and i - last_bos_bar > BOS_COOLDOWN
        )

        # EARLY
        structure_score = int(recent_sweep or higher_low or bos)

        volume_score = int(
            np.isfinite(vr)
            and vr >= VOL_EARLY
            and bull
            and np.isfinite(cp)
            and cp >= 0.60
        )

        early_score = (
            structure_score
            + volume_score
            + int(compression)
        )

        early = (
            early_score >= 2
            and np.isfinite(rsi)
            and 40 <= rsi <= 78
            and np.isfinite(ema200)
            and c > ema200
            and np.isfinite(ema50)
            and c > ema50
            and i - last_early_bar >= EARLY_COOLDOWN
        )

        # PUMP (4H confirmation is applied in main)
        pump = (
            bos
            and np.isfinite(rsi)
            and 45 <= rsi <= 75
            and np.isfinite(vr)
            and vr >= 1.3
            and np.isfinite(ema200)
            and c > ema200
            and i - last_pump_bar >= PUMP_COOLDOWN
        )

        # EARLY WARNING
        warning = (
            (recent_sweep or higher_low or ob_touch)
            and np.isfinite(rsi)
            and 45 <= rsi <= 75
            and np.isfinite(vr)
            and vr >= 1.0
            and bull
            and np.isfinite(cp)
            and cp >= 0.60
            and np.isfinite(ema200)
            and c > ema200
            and i - last_warning_bar >= WARNING_COOLDOWN
        )

        # HUNTER
        squeeze_age = (
            i - (last_compression_bar + 1)
            if last_compression_bar is not None else None
        )

        squeeze_recent = (
            squeeze_age is not None
            and 0 <= squeeze_age < HUNTER_SQUEEZE_BARS
        )

        near_support = (
            np.isfinite(dist)
            and dist <= HUNTER_MAX_DIST
        )

        atr_previous = a["atr"][i - 1] if i > 0 else atr

        explosive = (
            np.isfinite(atr_previous)
            and (c - o) >= atr_previous * HUNTER_BODY_ATR
            and np.isfinite(cp)
            and cp >= HUNTER_CLOSE_POS
        )

        volume_spike = (
            np.isfinite(vr)
            and vr >= HUNTER_VOL_MULT
        )

        range_break = (
            i >= HUNTER_RANGE_LEN
            and c > np.nanmax(a["high"][i - HUNTER_RANGE_LEN:i])
        )

        struct_break = bos or range_break

        low_ref = (
            np.nanmin(a["low"][i - 24:i])
            if i >= 24 else np.nan
        )

        rise_before = (
            (previous_close - low_ref) / low_ref * 100
            if np.isfinite(low_ref) and low_ref > 0
            else 0.0
        )

        trend_ok = (
            not HUNTER_NEED_TREND
            or (np.isfinite(ema200) and c > ema200)
        )

        hunter = (
            squeeze_recent
            and near_support
            and explosive
            and volume_spike
            and struct_break
            and rise_before <= HUNTER_MAX_RISE
            and trend_ok
            and i - last_hunter_bar >= HUNTER_COOLDOWN
        )

        # Collect signals only on sufficiently warmed-up candles
        if i >= 220:
            current = []

            if bo_signal:
                current.append("📈 BO")

            if bos_buy:
                current.append("🔥 BOS BUY")

            if early:
                current.append("🟡 EARLY E")

            if pump:
                current.append("🚀 PUMP")

            if warning:
                current.append("⚡ EARLY WARNING")

            if hunter:
                current.append("🏹 HUNTER")

            if current:
                if bo_signal:
                    last_bo_bar = i
                if bos_buy:
                    last_bos_bar = i
                if early:
                    last_early_bar = i
                if pump:
                    last_pump_bar = i
                if warning:
                    last_warning_bar = i
                if hunter:
                    last_hunter_bar = i

                signals.append({
                    "time": df.index[i],
                    "signals": current,
                    "price": c,
                    "rsi": rsi,
                    "rvol": vr,
                    "adx": adx,
                    "dist_support": dist,
                    "dist_ema200": a["dist_ema200"][i],
                    "resistance": resistance,
                    "bo_type": bo_type,
                    "blue_line": blue,
                    "ema200": ema200,
                    "close_pos": cp,
                    "atr": atr,
                    "hunter_squeeze": squeeze_recent,
                    "hunter_near_support": near_support,
                    "hunter_explosive": explosive,
                    "hunter_volume": volume_spike,
                    "hunter_structure": struct_break,
                    "hunter_rise": rise_before
                })

        if compression:
            last_compression_bar = i

    return signals


# =========================================================
# TELEGRAM MESSAGE
# =========================================================

def fmt(value, digits=2):
    value = safe_float(value)
    return f"{value:.{digits}f}" if np.isfinite(value) else "N/A"


def build_message(symbol, item, htf_status):
    candle_time = item["time"].strftime("%Y-%m-%d %H:%M UTC")

    lines = [
        "🎯 PUMP HUNTER LBANK FUTURES V4",
        "━━━━━━━━━━━━━━━━━━",
        f"🪙 {symbol}",
        "⏱ TIMEFRAME: 1H",
        "🟢 LONG ONLY",
        f"💰 Price: {item['price']:.8g}",
        "━━━━━━━━━━━━━━━━━━",
        f"🔥 SIGNALS: {len(item['signals'])}",
        *item["signals"],
        "━━━━━━━━━━━━━━━━━━",
        f"📊 RSI: {fmt(item['rsi'])}",
        f"📈 RVOL: {fmt(item['rvol'])}x",
        f"ADX: {fmt(item['adx'])}",
        f"📍 Resistance: {item['resistance'] or 'NONE'}",
        f"🔵 Support Distance: {fmt(item['dist_support'])}%",
        f"📏 EMA200 Distance: {fmt(item['dist_ema200'])}%",
        f"🌐 HTF 4H: {htf_status}",
        "━━━━━━━━━━━━━━━━━━",
        f"🕯 Candle: {candle_time}"
    ]

    if "🏹 HUNTER" in item["signals"]:
        lines += [
            "━━━━━━━━━━━━━━━━━━",
            "🏹 HUNTER CHECK",
            f"Squeeze: {'YES' if item['hunter_squeeze'] else 'NO'}",
            f"Near Support: {'YES' if item['hunter_near_support'] else 'NO'}",
            f"Explosive Candle: {'YES' if item['hunter_explosive'] else 'NO'}",
            f"Volume Spike: {'YES' if item['hunter_volume'] else 'NO'}",
            f"Structure Break: {'YES' if item['hunter_structure'] else 'NO'}",
            f"Rise Before: {fmt(item['hunter_rise'])}%"
        ]

    return "\n".join(lines)


# =========================================================
# CONNECTION TEST
# =========================================================

def run_check():
    print("===== LBANK FUTURES CHECK =====")
    print("CCXT:", ccxt.__version__)
    print("Swap support:", exchange.has.get("swap"))
    print("OHLCV support:", exchange.has.get("fetchOHLCV"))
    print("Ticker support:", exchange.has.get("fetchTickers"))
    print("Timeframes:", list((exchange.timeframes or {}).keys()))

    symbols = get_top_symbols()

    print("Selected USDT swap symbols:", len(symbols))

    if not symbols:
        print("FAIL: No USDT swap symbols found.")
        return

    print("First symbols:", symbols[:10])

    symbol = symbols[0]

    for tf, wanted in [
        ("1h", OHLC_LIMIT),
        ("4h", HTF_LIMIT),
        ("1d", DAILY_LIMIT)
    ]:
        df = fetch_frame(
            symbol,
            tf,
            wanted,
            remove_incomplete=True
        )

        count = 0 if df is None else len(df)
        print(f"{symbol} {tf}: {count}/{wanted}")

    print("Connection check finished.")


# =========================================================
# MAIN
# =========================================================

def main():
    started = time.time()

    log.info("PUMP HUNTER LBANK FUTURES V4 STARTED")
    log.info("LONG ONLY | 1H CLOSED CANDLES | NO BINANCE")

    state = load_state()
    symbols = get_top_symbols()

    if not symbols:
        log.error("No LBank USDT perpetual symbols found.")
        return

    log.info("Symbols selected: %s", len(symbols))

    candidates = []
    scanned = 0
    errors = 0
    insufficient = 0

    for number, symbol in enumerate(symbols, 1):
        log.info("[%s/%s] Scanning %s", number, len(symbols), symbol)

        try:
            hourly = fetch_frame(
                symbol,
                "1h",
                OHLC_LIMIT,
                remove_incomplete=True
            )

            if hourly is None or len(hourly) < MIN_CANDLES:
                insufficient += 1
                log.warning(
                    "Insufficient 1H candles: %s (%s)",
                    symbol,
                    0 if hourly is None else len(hourly)
                )
                continue

            # Use only completed daily candles for resistance calculations.
            daily = fetch_frame(
                symbol,
                "1d",
                DAILY_LIMIT,
                remove_incomplete=True
            )

            if daily is not None and len(daily) < 30:
                daily = None

            scanned += 1

            signals = calculate_signals(hourly, daily)

            if not signals:
                continue

            latest_time = hourly.index[-1]

            latest_signals = [
                item for item in signals
                if item["time"] == latest_time
            ]

            if not latest_signals:
                continue

            item = latest_signals[-1]

            # 4H confirmation is checked for symbols with a new signal.
            htf_status = get_htf_status(symbol)

            # PUMP requires bullish 4H confirmation.
            if "🚀 PUMP" in item["signals"] and htf_status != "BULLISH":
                item["signals"].remove("🚀 PUMP")

            if not item["signals"]:
                continue

            state_key = f"{symbol}|{latest_time.isoformat()}"

            if state_key in state:
                continue

            candidates.append({
                "symbol": symbol,
                "item": item,
                "state_key": state_key,
                "htf": htf_status
            })

        except Exception as e:
            errors += 1
            log.exception("Scan error %s: %s", symbol, e)

    # Strongest signals first: number of signals, then RVOL.
    candidates.sort(
        key=lambda x: (
            len(x["item"]["signals"]),
            safe_float(x["item"]["rvol"], 0)
        ),
        reverse=True
    )

    sent = 0

    for candidate in candidates[:MAX_ALERTS]:
        symbol = candidate["symbol"]
        item = candidate["item"]
        state_key = candidate["state_key"]

        message = build_message(
            symbol,
            item,
            candidate["htf"]
        )

        log.info("Sending alert: %s", symbol)
        print("\n" + message + "\n")

        success = send_telegram(message)

        if success:
            state[state_key] = {
                "time": item["time"].isoformat(),
                "signals": item["signals"]
            }

            save_state(state)
            sent += 1
        else:
            log.error(
                "Alert not marked as sent; it can retry next run: %s",
                symbol
            )

        time.sleep(0.35)

    save_state(state)

    elapsed = time.time() - started

    log.info("================ SCAN COMPLETE ================")
    log.info("Symbols selected: %s", len(symbols))
    log.info("Scanned: %s", scanned)
    log.info("Insufficient data: %s", insufficient)
    log.info("Errors: %s", errors)
    log.info("Signals found: %s", len(candidates))
    log.info("Telegram sent: %s", sent)
    log.info("Elapsed: %.1f seconds", elapsed)
    log.info("================================================")


if __name__ == "__main__":
    if "--check" in sys.argv:
        run_check()
    else:
        main()
