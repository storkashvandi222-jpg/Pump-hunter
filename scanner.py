
import os
import json
import time
import requests
import ccxt
import pandas as pd
import numpy as np
from datetime import datetime, timezone

# =========================================================
# PUMP HUNTER - OKX PRO
# PINE PORT | LONG ONLY | NO ICHIMOKU
# =========================================================

TIMEFRAME = "1h"
SCAN_TOP = 200
OHLC_LIMIT = 600
MIN_CANDLES = 260
MAX_ALERTS = 60

STATE_FILE = "signal_state.json"

BOT_TOKEN = os.getenv("BOT_TOKEN")
CHAT_ID = os.getenv("CHAT_ID")

# -------------------------
# Pine inputs
# -------------------------

SUPPORT_LENGTH = 30

PIVOT_LEN = 5
SWEEP_BARS = 10

VOL_EARLY = 1.2

EARLY_COOLDOWN = 8
EARLY_WARNING_COOLDOWN = 8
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

ATR_LEN = 14
RSI_LEN = 14
ADX_LEN = 14
VOL_LOOKBACK = 20

# =========================================================
# EXCHANGE
# =========================================================

exchange = ccxt.okx({
    "enableRateLimit": True,
    "options": {
        "defaultType": "swap"
    }
})


# =========================================================
# GENERAL FUNCTIONS
# =========================================================

def safe_float(value, default=0.0):
    try:
        result = float(value)
        if np.isfinite(result):
            return result
    except Exception:
        pass
    return default


def load_state():
    if not os.path.exists(STATE_FILE):
        return {}

    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_state(state):
    try:
        if len(state) > 5000:
            keys = list(state.keys())[-3000:]
            state = {k: state[k] for k in keys}

        with open(STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, indent=2)

    except Exception as e:
        print("State save error:", e)


def send_telegram(message):
    if not BOT_TOKEN or not CHAT_ID:
        print("Telegram credentials missing.")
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
            timeout=20
        )

        if response.status_code == 200:
            result = response.json()
            return bool(result.get("ok"))

        print("Telegram error:", response.text)
        return False

    except Exception as e:
        print("Telegram exception:", e)
        return False


# =========================================================
# INDICATORS - PINE STYLE
# =========================================================

def pine_rma(series, length):
    """
    Wilder RMA with initial NaN values ignored.
    Used for ATR, RSI and ADX calculations.
    """

    values = pd.Series(series, dtype="float64")
    result = pd.Series(np.nan, index=values.index, dtype="float64")

    valid_positions = np.flatnonzero(values.notna().values)

    if len(valid_positions) < length:
        return result

    seed_positions = valid_positions[:length]
    seed_index = seed_positions[-1]

    seed = values.iloc[seed_positions].mean()
    result.iloc[seed_index] = seed

    alpha = 1.0 / length
    previous = seed

    for i in range(seed_index + 1, len(values)):
        current = values.iloc[i]

        if pd.isna(current):
            result.iloc[i] = previous
            continue

        previous = previous + alpha * (current - previous)
        result.iloc[i] = previous

    return result


def pine_ema(series, length):
    return pd.Series(series, dtype="float64").ewm(
        span=length,
        adjust=False,
        min_periods=1
    ).mean()


def sma(series, length):
    return pd.Series(series, dtype="float64").rolling(
        length,
        min_periods=length
    ).mean()


def calculate_rsi(close, length=14):
    change = close.diff()

    gain = change.clip(lower=0)
    loss = -change.clip(upper=0)

    avg_gain = pine_rma(gain, length)
    avg_loss = pine_rma(loss, length)

    rs = avg_gain / avg_loss.replace(0, np.nan)

    rsi = 100 - (100 / (1 + rs))

    rsi = rsi.mask(
        (avg_loss == 0) & (avg_gain > 0),
        100
    )

    rsi = rsi.mask(
        (avg_gain == 0) & (avg_loss > 0),
        0
    )

    rsi = rsi.mask(
        (avg_gain == 0) & (avg_loss == 0),
        50
    )

    return rsi


def calculate_dmi(high, low, close, length=14, adx_smoothing=14):

    up_move = high.diff()
    down_move = -low.diff()

    plus_dm = pd.Series(
        np.where(
            (up_move > down_move) & (up_move > 0),
            up_move,
            0.0
        ),
        index=high.index
    )

    minus_dm = pd.Series(
        np.where(
            (down_move > up_move) & (down_move > 0),
            down_move,
            0.0
        ),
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

    plus_di = (
        100 * pine_rma(plus_dm, length) /
        atr.replace(0, np.nan)
    )

    minus_di = (
        100 * pine_rma(minus_dm, length) /
        atr.replace(0, np.nan)
    )

    denominator = (plus_di + minus_di).replace(0, np.nan)

    dx = (
        100 *
        (plus_di - minus_di).abs() /
        denominator
    )

    adx = pine_rma(dx, adx_smoothing)

    return atr, plus_di, minus_di, adx


def add_indicators(df):

    df = df.copy()

    for col in ["open", "high", "low", "close", "volume"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # EMA
    df["ema20"] = pine_ema(df["close"], 20)
    df["ema50"] = pine_ema(df["close"], 50)
    df["ema200"] = pine_ema(df["close"], 200)

    # RSI
    df["rsi"] = calculate_rsi(df["close"], RSI_LEN)

    # ATR / DMI / ADX
    atr, plus_di, minus_di, adx = calculate_dmi(
        df["high"],
        df["low"],
        df["close"],
        ADX_LEN,
        ADX_LEN
    )

    df["atr"] = atr
    df["plus_di"] = plus_di
    df["minus_di"] = minus_di
    df["adx"] = adx

    # Volume
    df["vol_ma"] = sma(df["volume"], VOL_LOOKBACK)

    df["vol_ratio"] = (
        df["volume"] /
        df["vol_ma"].replace(0, np.nan)
    )

    # Blue support line
    df["blue_line"] = df["low"].rolling(
        SUPPORT_LENGTH,
        min_periods=SUPPORT_LENGTH
    ).min()

    df["dist_support"] = (
        (df["close"] - df["blue_line"]) /
        df["blue_line"].replace(0, np.nan)
    ) * 100

    df["dist_ema200"] = (
        (df["close"] - df["ema200"]) /
        df["ema200"].replace(0, np.nan)
    ) * 100

    # Candle direction
    df["bull"] = df["close"] > df["open"]

    candle_range = (df["high"] - df["low"]).replace(0, np.nan)

    df["close_pos"] = (
        (df["close"] - df["low"]) /
        candle_range
    )

    # Compression: ATR or Bollinger width
    atr_average = sma(df["atr"], 20)

    atr_compression = (
        df["atr"] < atr_average * 0.95
    )

    bb_basis = sma(df["close"], 20)

    # Pine ta.stdev uses biased population standard deviation
    bb_dev = df["close"].rolling(
        20,
        min_periods=20
    ).std(ddof=0) * 2

    bb_width = (
        (bb_dev * 2) /
        bb_basis.replace(0, np.nan)
    )

    bb_width_average = sma(bb_width, 20)

    bb_compression = (
        bb_width < bb_width_average * 0.85
    )

    df["compression"] = (
        atr_compression.fillna(False) |
        bb_compression.fillna(False)
    )

    return df


# =========================================================
# PREVIOUS DAY / WEEK / MONTH / YEAR RESISTANCE
# =========================================================

def add_resistances(df):

    df = df.copy()

    if not isinstance(df.index, pd.DatetimeIndex):
        df.index = pd.to_datetime(df.index, utc=True)

    high = df["high"]

    # Previous completed period high
    daily = high.resample("1D").max().shift(1)
    weekly = high.resample("W-MON").max().shift(1)
    monthly = high.resample("MS").max().shift(1)
    yearly = high.resample("YS").max().shift(1)

    df["prev_day"] = daily.reindex(
        df.index,
        method="ffill"
    )

    df["prev_week"] = weekly.reindex(
        df.index,
        method="ffill"
    )

    df["prev_month"] = monthly.reindex(
        df.index,
        method="ffill"
    )

    df["prev_year"] = yearly.reindex(
        df.index,
        method="ffill"
    )

    return df


# =========================================================
# SIGNAL CALCULATIONS
# =========================================================

def calculate_signals(raw):

    df = add_indicators(raw)
    df = add_resistances(df)

    signals_found = []

    last_high = np.nan
    last_low = np.nan

    last_sweep_bar = None
    last_compression_bar = None

    last_ob_top = np.nan
    last_ob_bottom = np.nan

    last_bos_buy_bar = -100000
    last_early_bar = -100000
    last_warning_bar = -100000
    last_pump_bar = -100000
    last_hunter_bar = -100000
    last_bo_bar = -100000

    for i in range(len(df)):

        row = df.iloc[i]

        # ---------------------------------------------
        # Historical values
        # ---------------------------------------------

        o = safe_float(row["open"], np.nan)
        h = safe_float(row["high"], np.nan)
        l = safe_float(row["low"], np.nan)
        c = safe_float(row["close"], np.nan)
        volume = safe_float(row["volume"], np.nan)

        atr = safe_float(row["atr"], np.nan)
        rsi = safe_float(row["rsi"], np.nan)
        adx = safe_float(row["adx"], np.nan)

        ema20 = safe_float(row["ema20"], np.nan)
        ema50 = safe_float(row["ema50"], np.nan)
        ema200 = safe_float(row["ema200"], np.nan)

        vol_ratio = safe_float(row["vol_ratio"], np.nan)
        close_pos = safe_float(row["close_pos"], np.nan)

        dist_support = safe_float(
            row["dist_support"],
            np.nan
        )

        blue_line = safe_float(
            row["blue_line"],
            np.nan
        )

        bull = bool(row["bull"]) if pd.notna(row["bull"]) else False
        compression = bool(row["compression"])

        # Capture lastLow[1] before possible pivot update
        previous_last_low = last_low

        # ---------------------------------------------
        # PIVOTS - ta.pivothigh/ta.pivotlow(5,5)
        # ---------------------------------------------

        pivot_index = i - PIVOT_LEN

        if pivot_index >= PIVOT_LEN:

            start = pivot_index - PIVOT_LEN
            end = pivot_index + PIVOT_LEN + 1

            window = df.iloc[start:end]

            pivot_high = safe_float(
                df.iloc[pivot_index]["high"],
                np.nan
            )

            pivot_low = safe_float(
                df.iloc[pivot_index]["low"],
                np.nan
            )

            if (
                np.isfinite(pivot_high) and
                pivot_high >= window["high"].max()
            ):
                last_high = pivot_high

            if (
                np.isfinite(pivot_low) and
                pivot_low <= window["low"].min()
            ):
                last_low = pivot_low

        # ---------------------------------------------
        # BOS
        # ---------------------------------------------

        previous_close = (
            safe_float(df.iloc[i - 1]["close"], np.nan)
            if i > 0 else np.nan
        )

        bos = (
            np.isfinite(last_high) and
            np.isfinite(previous_close) and
            c > last_high and
            previous_close <= last_high
        )

        # ---------------------------------------------
        # SWEEP
        # ---------------------------------------------

        prev_swing_low = np.nan

        if i >= 20:
            prev_swing_low = safe_float(
                df["low"].iloc[i - 20:i].min(),
                np.nan
            )

        sweep = (
            np.isfinite(prev_swing_low) and
            l < prev_swing_low and
            c > prev_swing_low and
            c > o
        )

        if sweep:
            last_sweep_bar = i

        recent_sweep = (
            last_sweep_bar is not None and
            i - last_sweep_bar <= SWEEP_BARS
        )

        # ---------------------------------------------
        # HIGHER LOW
        # ---------------------------------------------

        higher_low = (
            np.isfinite(last_low) and
            np.isfinite(previous_last_low) and
            last_low > previous_last_low
        )

        # ---------------------------------------------
        # ORDER BLOCK
        # ---------------------------------------------

        ob_created = (
            bull and
            np.isfinite(atr) and
            np.isfinite(vol_ratio) and
            (c - o) >= atr * 0.5 and
            volume >= safe_float(row["vol_ma"], 0) * 1.2 and
            bos
        )

        if ob_created:

            search_start = max(0, i - 10)

            for j in range(i - 1, search_start - 1, -1):

                previous = df.iloc[j]

                if previous["close"] < previous["open"]:
                    last_ob_top = safe_float(
                        previous["open"],
                        np.nan
                    )

                    last_ob_bottom = safe_float(
                        previous["low"],
                        np.nan
                    )
                    break

        ob_touch = (
            np.isfinite(last_ob_top) and
            np.isfinite(last_ob_bottom) and
            l <= last_ob_top and
            c >= last_ob_bottom
        )

        # ---------------------------------------------
        # RESISTANCE CONTACT
        # ---------------------------------------------

        levels = {
            "D": safe_float(row["prev_day"], np.nan),
            "W": safe_float(row["prev_week"], np.nan),
            "M": safe_float(row["prev_month"], np.nan),
            "Y": safe_float(row["prev_year"], np.nan)
        }

        near_resistance = {}

        for name, level in levels.items():

            near_resistance[name] = (
                np.isfinite(level) and
                h >= level * 0.999 and
                l <= level * 1.001
            )

        resistance_code = ""

        # Priority: Year > Month > Week > Day
        for name in ["D", "W", "M", "Y"]:
            if near_resistance[name]:
                resistance_code = name

        # ---------------------------------------------
        # BO - WEEKLY / MONTHLY BREAKOUT
        # ---------------------------------------------

        bo_level = np.nan
        bo_type = ""

        previous_week = levels["W"]
        previous_month = levels["M"]

        if (
            np.isfinite(previous_week) and
            c > previous_week and
            previous_close <= previous_week
        ):
            bo_level = previous_week
            bo_type = "W"

        elif (
            np.isfinite(previous_month) and
            c > previous_month and
            previous_close <= previous_month
        ):
            bo_level = previous_month
            bo_type = "M"

        bo_signal = (
            i - last_bo_bar >= BO_COOLDOWN and
            np.isfinite(vol_ratio) and
            vol_ratio > 1.5 and
            bull and
            bool(bo_type)
        )

        # ---------------------------------------------
        # BOS BUY
        # ---------------------------------------------

        bos_buy_signal = (
            (recent_sweep or higher_low) and
            bos and
            bull and
            (i - last_bos_buy_bar > BOS_COOLDOWN)
        )

        # ---------------------------------------------
        # EARLY E
        # ---------------------------------------------

        structure_score = (
            1 if (recent_sweep or higher_low or bos)
            else 0
        )

        volume_score = (
            1
            if (
                np.isfinite(vol_ratio) and
                vol_ratio >= VOL_EARLY and
                bull and
                np.isfinite(close_pos) and
                close_pos >= 0.60
            )
            else 0
        )

        compression_score = 1 if compression else 0

        early_score = (
            structure_score +
            volume_score +
            compression_score
        )

        early_signal = (
            early_score >= 2 and
            np.isfinite(rsi) and
            40 <= rsi <= 78 and
            np.isfinite(ema200) and
            c > ema200 and
            np.isfinite(ema50) and
            c > ema50 and
            (i - last_early_bar >= EARLY_COOLDOWN)
        )

        # ---------------------------------------------
        # PUMP
        # ---------------------------------------------

        pump_signal = (
            bos and
            np.isfinite(rsi) and
            45 <= rsi <= 75 and
            np.isfinite(vol_ratio) and
            vol_ratio >= 1.3 and
            np.isfinite(ema200) and
            c > ema200 and
            (i - last_pump_bar >= PUMP_COOLDOWN)
        )

        # ---------------------------------------------
        # EARLY WARNING
        # ---------------------------------------------

        warning_signal = (
            (recent_sweep or higher_low or ob_touch) and
            np.isfinite(rsi) and
            45 <= rsi <= 75 and
            np.isfinite(vol_ratio) and
            vol_ratio >= 1.0 and
            bull and
            np.isfinite(close_pos) and
            close_pos >= 0.60 and
            np.isfinite(ema200) and
            c > ema200 and
            (i - last_warning_bar >= EARLY_WARNING_COOLDOWN)
        )

        # ---------------------------------------------
        # HUNTER
        # ---------------------------------------------

        # Pine:
        # barsSinceSqueeze = ta.barssince(compressionOK[1])
        # At current candle, the relevant compression candle
        # is the previous candle or earlier.

        squeeze_age = None

        if last_compression_bar is not None:
            squeeze_age = i - (last_compression_bar + 1)

        squeeze_recent = (
            squeeze_age is not None and
            0 <= squeeze_age < HUNTER_SQUEEZE_BARS
        )

        near_support = (
            np.isfinite(dist_support) and
            dist_support <= HUNTER_MAX_DIST
        )

        atr_previous = (
            safe_float(df.iloc[i - 1]["atr"], atr)
            if i > 0 else atr
        )

        body_size = c - o

        explosive = (
            np.isfinite(atr_previous) and
            body_size >= atr_previous * HUNTER_BODY_ATR and
            np.isfinite(close_pos) and
            close_pos >= HUNTER_CLOSE_POS
        )

        volume_spike = (
            np.isfinite(vol_ratio) and
            vol_ratio >= HUNTER_VOL_MULT
        )

        range_break = False

        if i >= HUNTER_RANGE_LEN:

            previous_range_high = safe_float(
                df["high"].iloc[
                    i - HUNTER_RANGE_LEN:i
                ].max(),
                np.nan
            )

            range_break = (
                np.isfinite(previous_range_high) and
                c > previous_range_high
            )

        struct_break = bos or range_break

        low_ref = np.nan

        if i >= 24:
            low_ref = safe_float(
                df["low"].iloc[i - 24:i].min(),
                np.nan
            )

        if np.isfinite(low_ref) and low_ref > 0:
            rise_before = (
                (previous_close - low_ref) /
                low_ref
            ) * 100
        else:
            rise_before = 0.0

        not_pumped = rise_before <= HUNTER_MAX_RISE

        trend_ok = (
            not HUNTER_NEED_TREND or
            (np.isfinite(ema200) and c > ema200)
        )

        hunter_signal = (
            squeeze_recent and
            near_support and
            explosive and
            volume_spike and
            struct_break and
            not_pumped and
            trend_ok and
            (i - last_hunter_bar >= HUNTER_COOLDOWN)
        )

        # ---------------------------------------------
        # WARMUP
        # ---------------------------------------------

        # IMPORTANT:
        # All historical state above is calculated from bar 0.
        # Warmup only blocks signal emission.
        # It does NOT block pivots, sweep, OB or compression.

        if i >= 220:

            candle_time = df.index[i]

            current_signals = []

            if bo_signal:
                current_signals.append("📈 BO")

            if bos_buy_signal:
                current_signals.append("🔥 BOS BUY")

            if early_signal:
                current_signals.append("🟡 EARLY E")

            if pump_signal:
                current_signals.append("🚀 PUMP")

            if warning_signal:
                current_signals.append("⚡ EARLY WARNING")

            if hunter_signal:
                current_signals.append("🏹 HUNTER")

            if current_signals:

                # Record cooldowns only when the signal is emitted
                if bo_signal:
                    last_bo_bar = i

                if bos_buy_signal:
                    last_bos_buy_bar = i

                if early_signal:
                    last_early_bar = i

                if pump_signal:
                    last_pump_bar = i

                if warning_signal:
                    last_warning_bar = i

                if hunter_signal:
                    last_hunter_bar = i

                signals_found.append({
                    "time": candle_time,
                    "signals": current_signals,
                    "price": c,
                    "rsi": rsi,
                    "rvol": vol_ratio,
                    "adx": adx,
                    "dist_support": dist_support,
                    "dist_ema200": safe_float(
                        row["dist_ema200"],
                        np.nan
                    ),
                    "resistance": resistance_code,
                    "bo_type": bo_type,
                    "blue_line": blue_line,
                    "ema200": ema200,
                    "close_pos": close_pos,
                    "atr": atr,
                    "hunter_squeeze": squeeze_recent,
                    "hunter_near_support": near_support,
                    "hunter_explosive": explosive,
                    "hunter_volume": volume_spike,
                    "hunter_structure": struct_break,
                    "hunter_rise": rise_before
                })

        # Update compression AFTER Hunter calculation.
        # This matches compressionOK[1] behavior.
        if compression:
            last_compression_bar = i

    return signals_found


# =========================================================
# MARKET DATA
# =========================================================

def get_top_symbols():

    markets = exchange.load_markets()

    candidates = []

    try:
        tickers = exchange.fetch_tickers()
    except Exception as e:
        print("Ticker fetch error:", e)
        return []

    for symbol, market in markets.items():

        if not market.get("swap"):
            continue

        if not market.get("active", True):
            continue

        if market.get("quote") != "USDT":
            continue

        if market.get("settle") != "USDT":
            continue

        ticker = tickers.get(symbol)

        if not ticker:
            continue

        quote_volume = safe_float(
            ticker.get("quoteVolume"),
            0
        )

        if quote_volume <= 0:
            info = ticker.get("info", {})
            quote_volume = safe_float(
                info.get("volCcy24h"),
                0
            )

        if quote_volume <= 0:
            continue

        candidates.append((symbol, quote_volume))

    candidates.sort(
        key=lambda x: x[1],
        reverse=True
    )

    return [
        symbol
        for symbol, volume in candidates[:SCAN_TOP]
    ]


def fetch_frame(symbol):

    try:

        candles = exchange.fetch_ohlcv(
            symbol,
            timeframe=TIMEFRAME,
            limit=OHLC_LIMIT
        )

        if not candles:
            return None

        df = pd.DataFrame(
            candles,
            columns=[
                "timestamp",
                "open",
                "high",
                "low",
                "close",
                "volume"
            ]
        )

        df["timestamp"] = pd.to_datetime(
            df["timestamp"],
            unit="ms",
            utc=True
        )

        df.set_index("timestamp", inplace=True)

        # Remove unfinished 1H candle
        last_open_ms = int(
            df.index[-1].timestamp() * 1000
        )

        candle_duration = 60 * 60 * 1000

        if (
            last_open_ms + candle_duration >
            exchange.milliseconds()
        ):
            df = df.iloc[:-1]

        if len(df) < MIN_CANDLES:
            return None

        return df

    except Exception as e:
        print(f"OHLCV error {symbol}: {e}")
        return None


# =========================================================
# HTF INFORMATION - DISPLAY ONLY
# =========================================================

def get_htf_status(df):

    try:

        htf = df.resample("4h").agg({
            "open": "first",
            "high": "max",
            "low": "min",
            "close": "last",
            "volume": "sum"
        }).dropna()

        if len(htf) < 205:
            return "N/A"

        htf_ema200 = pine_ema(
            htf["close"],
            200
        ).iloc[-1]

        htf_close = htf["close"].iloc[-1]

        return (
            "BULLISH"
            if htf_close > htf_ema200
            else "BEARISH"
        )

    except Exception:
        return "N/A"


# =========================================================
# TELEGRAM MESSAGE
# =========================================================

def build_message(symbol, item, htf_status):

    signal_list = "\n".join(item["signals"])

    candle_time = item["time"].strftime(
        "%Y-%m-%d %H:%M UTC"
    )

    resistance = item["resistance"] or "NONE"

    message = (
        "🎯 PUMP HUNTER OKX PRO\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🪙 {symbol}\n"
        f"⏱ TIMEFRAME: {TIMEFRAME.upper()}\n"
        "🟢 LONG ONLY\n"
        f"💰 Price: {item['price']:.8g}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🔥 SIGNALS: {len(item['signals'])}\n"
        f"{signal_list}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"📊 RSI: {item['rsi']:.2f}\n"
        f"📈 RVOL: {item['rvol']:.2f}x\n"
        f"ADX: {item['adx']:.2f}\n"
        f"📍 Resistance: {resistance}\n"
        f"🔵 Support Distance: {item['dist_support']:.2f}%\n"
        f"📏 EMA200 Distance: {item['dist_ema200']:.2f}%\n"
        f"🌐 HTF 4H: {htf_status}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🕯 Candle: {candle_time}"
    )

    if "🏹 HUNTER" in item["signals"]:

        message += (
            "\n━━━━━━━━━━━━━━━━━━"
            "\n🏹 HUNTER CHECK"
            f"\nSqueeze: {'YES' if item['hunter_squeeze'] else 'NO'}"
            f"\nNear Support: {'YES' if item['hunter_near_support'] else 'NO'}"
            f"\nExplosive Candle: {'YES' if item['hunter_explosive'] else 'NO'}"
            f"\nVolume Spike: {'YES' if item['hunter_volume'] else 'NO'}"
            f"\nStructure Break: {'YES' if item['hunter_structure'] else 'NO'}"
            f"\nRise Before: {item['hunter_rise']:.2f}%"
        )

    return message


# =========================================================
# MAIN SCANNER
# =========================================================

def main():

    start_time = time.time()

    print("======================================")
    print(" PUMP HUNTER OKX PRO - LONG ONLY")
    print(" Signals: BO / BOS / EARLY / PUMP")
    print(" EARLY WARNING / HUNTER")
    print(" ICHIMOKU: DISABLED")
    print("======================================")

    state = load_state()

    symbols = get_top_symbols()

    if not symbols:
        print("No symbols found.")
        return

    print(f"Symbols selected: {len(symbols)}")

    alert_candidates = []

    scanned = 0
    errors = 0

    for number, symbol in enumerate(symbols, start=1):

        try:

            print(
                f"[{number}/{len(symbols)}] Scanning {symbol}"
            )

            df = fetch_frame(symbol)

            if df is None:
                continue

            scanned += 1

            signals = calculate_signals(df)

            if not signals:
                continue

            # Only latest fully closed candle
            latest_time = df.index[-1]

            latest_signals = [
                item
                for item in signals
                if item["time"] == latest_time
            ]

            if not latest_signals:
                continue

            item = latest_signals[-1]

            # One alert per symbol + candle.
            # All simultaneous signals are combined in one message.
            state_key = (
                f"{symbol}|{latest_time.isoformat()}"
            )

            if state_key in state:
                continue

            alert_candidates.append({
                "symbol": symbol,
                "item": item,
                "state_key": state_key
            })

        except Exception as e:

            errors += 1
            print(f"Scan error {symbol}: {e}")

    # Prioritize coins with more signals and stronger volume
    alert_candidates.sort(
        key=lambda x: (
            len(x["item"]["signals"]),
            safe_float(x["item"]["rvol"], 0)
        ),
        reverse=True
    )

    sent = 0

    for candidate in alert_candidates[:MAX_ALERTS]:

        symbol = candidate["symbol"]
        item = candidate["item"]
        state_key = candidate["state_key"]

        htf_status = get_htf_status(
            fetch_frame(symbol)
        ) if False else "N/A"

        message = build_message(
            symbol,
            item,
            htf_status
        )

        print("\n" + message + "\n")

        success = send_telegram(message)

        if success:

            state[state_key] = {
                "time": item["time"].isoformat(),
                "signals": item["signals"]
            }

            save_state(state)
            sent += 1

        time.sleep(0.25)

    elapsed = time.time() - start_time

    print("\n======================================")
    print("SCAN COMPLETE")
    print(f"Scanned: {scanned}")
    print(f"Errors: {errors}")
    print(f"Signals found: {len(alert_candidates)}")
    print(f"Telegram sent: {sent}")
    print(f"Time: {elapsed:.1f} seconds")
    print("======================================")


if __name__ == "__main__":
    main()
