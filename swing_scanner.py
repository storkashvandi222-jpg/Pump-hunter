import os
import time
import logging
import numpy as np
import pandas as pd

from concurrent.futures import ThreadPoolExecutor, as_completed

import scanner as main_scanner


# =========================================================
# SWING SCANNER V3.1 - OKX DAILY LONG
# Double Bottom + Descending Wedge + Bull Flag
# =========================================================

SWING_LOG_FILE = "swing_signals_log.csv"
SWING_TIMEFRAME = "1D"
SWING_OHLC_LIMIT = 200
SWING_MAX_WORKERS = 5

# Common risk management
MIN_RISK_ATR = 0.50
MAX_RISK_PCT = 8.0
TP1_R = 1.5
TP2_R = 3.0

# Common breakout confirmation
MIN_RVOL = 1.5
MIN_BODY_ATR = 0.50
MIN_CLOSE_POSITION = 0.70

# DOUBLE BOTTOM
DB_LOOKBACK = 100
DB_PIVOT_WINDOW = 5
DB_PRICE_TOLERANCE = 0.025
DB_MIN_BARS_BETWEEN = 15
DB_MAX_BARS_BETWEEN = 80
DB_MIN_DEPTH_ATR = 2.0
DB_MIN_NECKLINE_ATR = 1.0

# DESCENDING WEDGE
DW_LOOKBACK = 60
DW_PIVOT_WINDOW = 3
DW_MIN_PIVOTS = 3
DW_MIN_BARS_SPAN = 10
DW_MAX_BARS_SPAN = 60
DW_MAX_SQUEEZE_RATIO = 0.85
DW_MIN_WIDTH_ATR = 1.0

# FLAG BREAKOUT
FB_IMPULSE_BARS = 10
FB_FLAG_BARS = 10
FB_MIN_IMPULSE_ATR = 4.0
FB_MAX_FLAG_RANGE_ATR = 2.5
FB_MAX_RETRACEMENT = 0.50
FB_MIN_IMPULSE_RVOL = 1.3

# Signal quality
SIGNAL_COOLDOWN_DAYS = 30

LOG_COLUMNS = [
    "logged_at", "signal_id", "symbol", "signal",
    "entry", "sl", "tp1", "tp2", "status"
]


# =========================================================
# DATA VALIDATION
# =========================================================

def prepare_dataframe(df):

    if df is None or len(df) < 70:
        return None

    df = df.copy()

    required = ["open", "high", "low", "close", "volume"]

    for col in required:
        if col not in df.columns:
            return None

        df[col] = pd.to_numeric(df[col], errors="coerce")

    df = df.dropna(subset=required)

    if len(df) < 70:
        return None

    # Remove incomplete daily candle when timestamp is available.
    timestamp_col = next(
        (c for c in ["ts", "timestamp", "time", "datetime", "date"]
         if c in df.columns),
        None
    )

    if timestamp_col is not None:

        ts = pd.to_numeric(df[timestamp_col], errors="coerce")

        if ts.notna().all():

            unit = "ms" if ts.iloc[-1] > 10**11 else "s"

            candle_start = pd.to_datetime(
                ts.iloc[-1], unit=unit, utc=True
            )

            candle_end = candle_start + pd.Timedelta(days=1)

            if candle_end.timestamp() > time.time():
                df = df.iloc[:-1].copy()

        else:

            parsed = pd.to_datetime(
                df[timestamp_col], utc=True, errors="coerce"
            )

            if parsed.notna().all():

                candle_end = parsed.iloc[-1] + pd.Timedelta(days=1)

                if candle_end.timestamp() > time.time():
                    df = df.iloc[:-1].copy()

    elif isinstance(df.index, pd.DatetimeIndex):

        candle_end = df.index[-1] + pd.Timedelta(days=1)

        if candle_end.timestamp() > time.time():
            df = df.iloc[:-1].copy()

    else:
        # Without timestamps, do not assume the last candle is closed.
        df = df.iloc[:-1].copy()

    if len(df) < 70:
        return None

    # Validate OHLC
    invalid = (
        (df["high"] < df["low"]) |
        (df["high"] < df["open"]) |
        (df["high"] < df["close"]) |
        (df["low"] > df["open"]) |
        (df["low"] > df["close"]) |
        (df["volume"] < 0)
    )

    if invalid.any():
        return None

    df = main_scanner.add_indicators(df)

    for col in ["atr", "rvol"]:
        if col not in df.columns:
            return None

        df[col] = pd.to_numeric(df[col], errors="coerce")

    df = df.dropna(subset=["atr", "rvol"])

    if len(df) < 60:
        return None

    # ✅ FIX 1: Save real candle marker before reset_index
    if timestamp_col is not None:
        df["_candle_marker"] = df[timestamp_col].astype(str)
    elif isinstance(df.index, pd.DatetimeIndex):
        df["_candle_marker"] = df.index.astype(str)
    else:
        df["_candle_marker"] = pd.Timestamp.now(
            tz="UTC"
        ).strftime("%Y-%m-%d")

    return df.reset_index(drop=True)


# =========================================================
# PIVOT DETECTION
# =========================================================

def find_pivots(df, window=5):

    highs = []
    lows = []

    start = max(0, len(df) - DB_LOOKBACK)

    for i in range(start + window, len(df) - window):

        high_window = df["high"].iloc[
            i-window:i+window+1
        ].values

        low_window = df["low"].iloc[
            i-window:i+window+1
        ].values

        center_high = high_window[window]
        center_low = low_window[window]

        # Require unique pivot to avoid flat-top duplicates.
        if (
            center_high == np.max(high_window)
            and np.sum(high_window == center_high) == 1
        ):
            highs.append((i, float(center_high)))

        if (
            center_low == np.min(low_window)
            and np.sum(low_window == center_low) == 1
        ):
            lows.append((i, float(center_low)))

    return highs, lows


# =========================================================
# COMMON HELPERS
# =========================================================

def breakout_quality(df):

    current = df.iloc[-1]

    atr = float(current["atr"])

    if atr <= 0:
        return False

    body = float(current["close"] - current["open"])

    candle_range = float(current["high"] - current["low"])

    if body < atr * MIN_BODY_ATR:
        return False

    if candle_range <= 0:
        return False

    close_position = (
        current["close"] - current["low"]
    ) / candle_range

    if close_position < MIN_CLOSE_POSITION:
        return False

    if current["rvol"] < MIN_RVOL:
        return False

    return True


def build_signal(df, entry, structural_stop, target1, target2, detail):

    atr = float(df["atr"].iloc[-1])

    if atr <= 0:
        return None

    entry = float(entry)
    structural_stop = float(structural_stop)

    # Stop must be below entry.
    if structural_stop >= entry:
        return None

    # Enforce minimum stop distance.
    stop = min(
        structural_stop,
        entry - MIN_RISK_ATR * atr
    )

    risk = entry - stop

    risk_pct = risk / entry * 100

    # Reject excessively wide stops.
    if risk_pct > MAX_RISK_PCT:
        return None

    # Targets must satisfy minimum R multiples.
    tp1 = max(
        float(target1),
        entry + TP1_R * risk
    )

    tp2 = max(
        float(target2),
        entry + TP2_R * risk
    )

    if tp2 <= tp1:
        tp2 = entry + TP2_R * risk

    return {
        "entry": entry,
        "stop": stop,
        "tp1": tp1,
        "tp2": tp2,
        "risk_pct": risk_pct,
        "detail": detail
    }


def crossed_above(previous_close, current_close, level):

    return (
        previous_close <= level
        and current_close > level
    )


# =========================================================
# 1. DOUBLE BOTTOM
# =========================================================

def detect_double_bottom(df):

    highs, lows = find_pivots(df, DB_PIVOT_WINDOW)

    if len(lows) < 2:
        return None

    # Find the most recent valid pair.
    candidates = []

    for a in range(len(lows) - 1):

        for b in range(a + 1, len(lows)):

            l1_idx, l1_price = lows[a]
            l2_idx, l2_price = lows[b]

            distance = l2_idx - l1_idx

            if not (
                DB_MIN_BARS_BETWEEN
                <= distance
                <= DB_MAX_BARS_BETWEEN
            ):
                continue

            price_diff = (
                abs(l1_price - l2_price)
                / min(l1_price, l2_price)
            )

            if price_diff > DB_PRICE_TOLERANCE:
                continue

            middle_highs = [
                p for i, p in highs
                if l1_idx < i < l2_idx
            ]

            if not middle_highs:
                continue

            neckline = max(middle_highs)

            bottom = min(l1_price, l2_price)

            depth = neckline - bottom

            atr = float(df["atr"].iloc[-1])

            if depth < DB_MIN_DEPTH_ATR * atr:
                continue

            if depth < DB_MIN_NECKLINE_ATR * atr:
                continue

            candidates.append((
                l2_idx,
                l1_price,
                l2_price,
                neckline,
                bottom,
                depth
            ))

    if not candidates:
        return None

    # Most recent valid pattern.
    _, l1_price, l2_price, neckline, bottom, depth = candidates[-1]

    current = df.iloc[-1]
    previous = df.iloc[-2]

    # Fresh neckline breakout only.
    if not crossed_above(
        previous["close"],
        current["close"],
        neckline
    ):
        return None

    if not breakout_quality(df):
        return None

    structural_stop = bottom - 0.25 * current["atr"]

    tp1 = neckline + depth
    tp2 = neckline + 2 * depth

    return build_signal(
        df,
        current["close"],
        structural_stop,
        tp1,
        tp2,
        (
            f"Double Bottom | "
            f"Neckline: {main_scanner.format_price(neckline)} | "
            f"Bottom difference: "
            f"{abs(l1_price-l2_price)/bottom*100:.2f}%"
        )
    )


# =========================================================
# 2. DESCENDING WEDGE
# =========================================================

def detect_descending_wedge(df):

    highs, lows = find_pivots(df, DW_PIVOT_WINDOW)

    if len(highs) < DW_MIN_PIVOTS:
        return None

    if len(lows) < DW_MIN_PIVOTS:
        return None

    highs = highs[-DW_MIN_PIVOTS:]
    lows = lows[-DW_MIN_PIVOTS:]

    h_idx = np.array([x[0] for x in highs], dtype=float)
    h_price = np.array([x[1] for x in highs], dtype=float)

    l_idx = np.array([x[0] for x in lows], dtype=float)
    l_price = np.array([x[1] for x in lows], dtype=float)

    # Three descending highs.
    if not np.all(np.diff(h_price) < 0):
        return None

    # Three descending lows.
    if not np.all(np.diff(l_price) < 0):
        return None

    high_span = h_idx[-1] - h_idx[0]
    low_span = l_idx[-1] - l_idx[0]

    if not (
        DW_MIN_BARS_SPAN <= high_span <= DW_MAX_BARS_SPAN
    ):
        return None

    if not (
        DW_MIN_BARS_SPAN <= low_span <= DW_MAX_BARS_SPAN
    ):
        return None

    # Validate chronological alternation.
    events = sorted(
        [(i, "H") for i in h_idx] +
        [(i, "L") for i in l_idx]
    )

    event_types = [x[1] for x in events]

    if any(
        event_types[i] == event_types[i+1]
        for i in range(len(event_types)-1)
    ):
        return None

    # Fit trend lines.
    high_slope, high_intercept = np.polyfit(
        h_idx, h_price, 1
    )

    low_slope, low_intercept = np.polyfit(
        l_idx, l_price, 1
    )

    # Both boundaries must descend.
    if high_slope >= 0 or low_slope >= 0:
        return None

    # Upper boundary must descend faster.
    if high_slope >= low_slope:
        return None

    current_index = len(df) - 1
    previous_index = current_index - 1

    projected_high = (
        high_slope * current_index + high_intercept
    )

    previous_high = (
        high_slope * previous_index + high_intercept
    )

    projected_low = (
        low_slope * current_index + low_intercept
    )

    previous_low = (
        low_slope * previous_index + low_intercept
    )

    current = df.iloc[-1]
    previous = df.iloc[-2]

    # Wedge must remain open and converge.
    width_now = projected_high - projected_low
    width_previous = previous_high - previous_low

    if width_now <= 0 or width_previous <= 0:
        return None

    if width_now >= width_previous:
        return None

    if width_now > DW_MAX_SQUEEZE_RATIO * (
        h_price[0] - l_price[0]
    ):
        return None

    if width_now < DW_MIN_WIDTH_ATR * current["atr"]:
        return None

    # Fresh breakout of upper trendline.
    if not crossed_above(
        previous["close"],
        current["close"],
        projected_high
    ):
        return None

    if not breakout_quality(df):
        return None

    pattern_height = h_price[0] - l_price[-1]

    structural_stop = (
        min(l_price[-1], current["low"])
        - 0.25 * current["atr"]
    )

    tp1 = current["close"] + pattern_height
    tp2 = current["close"] + 2 * pattern_height

    return build_signal(
        df,
        current["close"],
        structural_stop,
        tp1,
        tp2,
        (
            f"Descending Wedge Breakout | "
            f"Upper slope: {high_slope:.5f} | "
            f"Lower slope: {low_slope:.5f}"
        )
    )


# =========================================================
# 3. BULL FLAG BREAKOUT
# =========================================================

def detect_flag_breakout(df):

    required = FB_IMPULSE_BARS + FB_FLAG_BARS + 2

    if len(df) < required:
        return None

    current = df.iloc[-1]
    previous = df.iloc[-2]

    atr = float(current["atr"])

    if atr <= 0:
        return None

    # The breakout candle must NOT be included
    # in the flag range.

    flag_start = len(df) - FB_FLAG_BARS - 1
    flag_end = len(df) - 1

    flag = df.iloc[flag_start:flag_end]

    if len(flag) != FB_FLAG_BARS:
        return None

    # Impulse must occur before flag.
    impulse_start = (
        flag_start - FB_IMPULSE_BARS
    )

    impulse = df.iloc[
        impulse_start:flag_start
    ]

    if len(impulse) != FB_IMPULSE_BARS:
        return None

    impulse_start_price = float(
        impulse["open"].iloc[0]
    )

    impulse_end_price = float(
        impulse["close"].iloc[-1]
    )

    impulse_high = float(
        impulse["high"].max()
    )

    impulse_low = float(
        impulse["low"].min()
    )

    impulse_size = impulse_high - impulse_low

    # Require upward impulse.
    if impulse_end_price <= impulse_start_price:
        return None

    if impulse_size < FB_MIN_IMPULSE_ATR * atr:
        return None

    if impulse["rvol"].max() < FB_MIN_IMPULSE_RVOL:
        return None

    flag_high = float(flag["high"].max())
    flag_low = float(flag["low"].min())

    flag_range = flag_high - flag_low

    if flag_range <= 0:
        return None

    if flag_range > FB_MAX_FLAG_RANGE_ATR * atr:
        return None

    # Flag must retrace only a limited part of impulse.
    retracement = (
        impulse_high - flag_low
    ) / impulse_size

    if retracement < 0 or retracement > FB_MAX_RETRACEMENT:
        return None

    # Flag should stay below impulse high.
    if flag_high >= impulse_high:
        return None

    # Fresh breakout.
    if not crossed_above(
        previous["close"],
        current["close"],
        flag_high
    ):
        return None

    if not breakout_quality(df):
        return None

    structural_stop = flag_low - 0.25 * atr

    tp1 = current["close"] + impulse_size
    tp2 = current["close"] + 2 * impulse_size

    return build_signal(
        df,
        current["close"],
        structural_stop,
        tp1,
        tp2,
        (
            f"Bull Flag Breakout | "
            f"Impulse: {impulse_size/atr:.2f} ATR | "
            f"Retracement: {retracement*100:.1f}%"
        )
    )


# =========================================================
# SIGNAL ID AND DUPLICATE PROTECTION
# =========================================================

# ✅ FIX 2: get_signal_id now uses the saved real candle marker
def get_signal_id(symbol, signal_type, df):

    candle_marker = str(
        df["_candle_marker"].iloc[-1]
    )

    return f"{symbol}|{signal_type}|{candle_marker}"


def already_logged(signal_id):

    if not os.path.exists(SWING_LOG_FILE):
        return False

    try:

        logs = pd.read_csv(
            SWING_LOG_FILE,
            usecols=["signal_id"]
        )

        return signal_id in set(
            logs["signal_id"].astype(str)
        )

    except Exception:
        return False


# =========================================================
# TELEGRAM
# =========================================================

def send_swing_telegram(
    signal_type,
    symbol,
    entry,
    sl,
    tp1,
    tp2,
    detail,
    risk_pct
):

    emoji_map = {
        "DOUBLE_BOTTOM": "📉📈",
        "DESCENDING_WEDGE": "📐",
        "FLAG_BREAKOUT": "🚩"
    }

    title_map = {
        "DOUBLE_BOTTOM": "DOUBLE BOTTOM",
        "DESCENDING_WEDGE": "DESCENDING WEDGE",
        "FLAG_BREAKOUT": "BULL FLAG BREAKOUT"
    }

    risk = entry - sl

    message = f"""
{emoji_map.get(signal_type, '💠')} <b>{title_map.get(signal_type, signal_type)}</b>
<b>SWING HUNTER V3 | 1D | LONG</b>

🔵 {main_scanner.symbol_link(symbol)}

🟢 Entry: <code>{main_scanner.format_price(entry)}</code>

📝 {detail}

🛑 SL: <code>{main_scanner.format_price(sl)}</code>

🎯 TP1: <code>{main_scanner.format_price(tp1)}</code>
🎯 TP2: <code>{main_scanner.format_price(tp2)}</code>

📊 Risk: {risk_pct:.2f}%
📐 TP1: {((tp1-entry)/risk):.2f}R
📐 TP2: {((tp2-entry)/risk):.2f}R

⏳ Timeframe: 1D
"""

    main_scanner.send_telegram(message)


# =========================================================
# SAVE SIGNAL
# =========================================================

def save_swing_log(
    signal_id,
    symbol,
    signal_type,
    entry,
    sl,
    tp1,
    tp2
):

    row = {
        "logged_at": time.strftime(
            "%Y-%m-%d %H:%M:%S",
            time.gmtime()
        ),
        "signal_id": signal_id,
        "symbol": symbol,
        "signal": signal_type,
        "entry": entry,
        "sl": sl,
        "tp1": tp1,
        "tp2": tp2,
        "status": "pending"
    }

    file_exists = os.path.exists(SWING_LOG_FILE)

    pd.DataFrame([row], columns=LOG_COLUMNS).to_csv(
        SWING_LOG_FILE,
        mode="a",
        header=not file_exists,
        index=False
    )


# =========================================================
# ANALYZE SYMBOL
# =========================================================

def analyze_swing_symbol(symbol):

    raw = main_scanner.fetch_okx_candles(
        symbol,
        SWING_TIMEFRAME,
        SWING_OHLC_LIMIT
    )

    df = prepare_dataframe(raw)

    if df is None:
        return None

    signals = []

    detectors = [
        ("DOUBLE_BOTTOM", detect_double_bottom),
        ("DESCENDING_WEDGE", detect_descending_wedge),
        ("FLAG_BREAKOUT", detect_flag_breakout)
    ]

    for signal_type, detector in detectors:

        try:

            result = detector(df)

            if result:

                signal_id = get_signal_id(
                    symbol,
                    signal_type,
                    df
                )

                if not already_logged(signal_id):

                    result["signal_id"] = signal_id

                    signals.append(
                        (signal_type, result)
                    )

        except Exception as e:

            main_scanner.logger.warning(
                "Detector error | %s | %s | %s",
                symbol,
                signal_type,
                e
            )

    return {
        "symbol": symbol,
        "signals": signals
    }


# =========================================================
# MAIN
# =========================================================

def main():

    logger = main_scanner.logger

    logger.info("=" * 60)
    logger.info("SWING HUNTER V3.1 STARTED | DAILY LONG")
    logger.info("=" * 60)

    symbols = main_scanner.get_okx_usdt_swaps()

    tickers = main_scanner.get_okx_tickers()

    selected = main_scanner.select_top_symbols(
        symbols,
        tickers
    )

    logger.info(
        "SCANNING %d SYMBOLS | TIMEFRAME 1D",
        len(selected)
    )

    results = []

    with ThreadPoolExecutor(
        max_workers=SWING_MAX_WORKERS
    ) as executor:

        futures = {
            executor.submit(
                analyze_swing_symbol,
                sym
            ): sym
            for sym in selected
        }

        for future in as_completed(futures):

            symbol = futures[future]

            try:

                result = future.result()

                if result and result["signals"]:
                    results.append(result)

            except Exception as e:

                logger.warning(
                    "Symbol error | %s | %s",
                    symbol,
                    e
                )

    total_signals = 0

    for item in results:

        symbol = item["symbol"]

        for signal_type, data in item["signals"]:

            signal_id = data["signal_id"]

            # Check again before sending.
            if already_logged(signal_id):
                continue

            logger.info(
                "SWING SIGNAL | %s | %s | ENTRY %.8f",
                symbol,
                signal_type,
                data["entry"]
            )

            try:

                send_swing_telegram(
                    signal_type,
                    symbol,
                    data["entry"],
                    data["stop"],
                    data["tp1"],
                    data["tp2"],
                    data["detail"],
                    data["risk_pct"]
                )

                # Save only after successful send.
                save_swing_log(
                    signal_id,
                    symbol,
                    signal_type,
                    data["entry"],
                    data["stop"],
                    data["tp1"],
                    data["tp2"]
                )

                total_signals += 1

                time.sleep(0.5)

            except Exception as e:

                logger.error(
                    "Signal delivery error | %s | %s",
                    symbol,
                    e
                )

    logger.info("=" * 60)

    logger.info(
        "SWING SCAN COMPLETED | TOTAL SIGNALS: %d",
        total_signals
    )

    logger.info("=" * 60)


if __name__ == "__main__":
    main()
