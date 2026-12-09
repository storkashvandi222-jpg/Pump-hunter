import os
import time
import logging
import numpy as np
import pandas as pd

from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

import scanner as main_scanner


# =========================================================
# SWING SCANNER V3.2 - OKX DAILY LONG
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
FB_MIN_NET_IMPULSE_ATR = 2.5
FB_MAX_FLAG_RANGE_ATR = 2.5
FB_MAX_RETRACEMENT = 0.50
FB_MIN_IMPULSE_RVOL = 1.3
FB_MAX_FLAG_UP_SLOPE_ATR = 0.15

# Signal quality
SIGNAL_COOLDOWN_DAYS = 30

LOG_COLUMNS = [
    "logged_at", "signal_id", "symbol", "signal",
    "entry", "sl", "tp1", "tp2", "status"
]


# =========================================================
# DATA VALIDATION
# =========================================================

def prepare_dataframe(raw_df):
    """
    scanner.fetch_okx_candles() already filters out unconfirmed
    candles (OKX confirm=1) and candles whose close time is in
    the future. Therefore, this function does NOT blindly remove
    the last row a second time.
    """

    if raw_df is None or len(raw_df) < 70:
        return None

    df = raw_df.copy()

    required = ["open", "high", "low", "close", "volume"]
    for col in required:
        if col not in df.columns:
            return None
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df = df.dropna(subset=required).copy()
    if len(df) < 70:
        return None

    # A stable candle timestamp is mandatory for duplicate protection.
    timestamp_col = next(
        (c for c in ["timestamp", "ts", "time", "datetime", "date"]
         if c in df.columns),
        None
    )

    if timestamp_col is None:
        if isinstance(df.index, pd.DatetimeIndex):
            df["_candle_marker"] = df.index.astype(str)
        else:
            logging.getLogger(__name__).error(
                "Missing candle timestamp; rejecting dataframe"
            )
            return None
    else:
        raw_ts = df[timestamp_col]

        numeric_ts = pd.to_numeric(raw_ts, errors="coerce")

        if numeric_ts.notna().all():
            unit = "ms" if float(numeric_ts.iloc[-1]) > 10**11 else "s"
            parsed_ts = pd.to_datetime(
                numeric_ts, unit=unit, utc=True, errors="coerce"
            )
        else:
            parsed_ts = pd.to_datetime(
                raw_ts, utc=True, errors="coerce"
            )

        if parsed_ts.isna().any():
            return None

        # Ensure ordered, unique candles.
        df["_parsed_timestamp"] = parsed_ts
        df = (
            df.sort_values("_parsed_timestamp")
              .drop_duplicates("_parsed_timestamp", keep="last")
              .copy()
        )

        # OKX fetcher is expected to return only closed 1D candles.
        # This is a validation check, not a row-removal rule.
        last_close_time = (
            df["_parsed_timestamp"].iloc[-1]
            + pd.Timedelta(days=1)
        )
        if last_close_time > pd.Timestamp.now(tz="UTC"):
            logging.getLogger(__name__).warning(
                "Last daily candle is not closed; rejecting symbol"
            )
            return None

        df["_candle_marker"] = (
            df["_parsed_timestamp"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        )

    # Validate OHLC relationships.
    invalid = (
        (df["high"] < df["low"]) |
        (df["high"] < df["open"]) |
        (df["high"] < df["close"]) |
        (df["low"] > df["open"]) |
        (df["low"] > df["close"]) |
        (df["volume"] < 0) |
        (df["open"] <= 0) |
        (df["close"] <= 0)
    )

    if invalid.any():
        return None

    # Preserve timestamp and marker through indicator calculation.
    df = main_scanner.add_indicators(df)

    for col in ["atr", "rvol"]:
        if col not in df.columns:
            return None
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df = df.replace([np.inf, -np.inf], np.nan)
    df = df.dropna(subset=["atr", "rvol"]).copy()

    if len(df) < 60:
        return None

    if "_candle_marker" not in df.columns:
        return None

    return df.reset_index(drop=True)


# =========================================================
# PIVOT DETECTION
# =========================================================

def find_pivots(df, window=5, lookback=None):
    highs = []
    lows = []

    if lookback is None:
        lookback = len(df)

    start = max(0, len(df) - int(lookback))

    # A pivot is only confirmed after 'window' candles to its right.
    for i in range(start + window, len(df) - window):
        high_window = df["high"].iloc[
            i - window:i + window + 1
        ].to_numpy(dtype=float)

        low_window = df["low"].iloc[
            i - window:i + window + 1
        ].to_numpy(dtype=float)

        center_high = high_window[window]
        center_low = low_window[window]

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
    if not np.isfinite(atr) or atr <= 0:
        return False

    body = float(current["close"] - current["open"])
    candle_range = float(current["high"] - current["low"])

    if body < atr * MIN_BODY_ATR:
        return False

    if candle_range <= 0:
        return False

    close_position = (
        float(current["close"]) - float(current["low"])
    ) / candle_range

    if close_position < MIN_CLOSE_POSITION:
        return False

    if float(current["rvol"]) < MIN_RVOL:
        return False

    return True


def build_signal(df, entry, structural_stop, target1, target2, detail):
    atr = float(df["atr"].iloc[-1])

    if not np.isfinite(atr) or atr <= 0:
        return None

    entry = float(entry)
    structural_stop = float(structural_stop)
    target1 = float(target1)
    target2 = float(target2)

    values = [entry, structural_stop, target1, target2]
    if not all(np.isfinite(v) for v in values):
        return None

    if entry <= 0 or structural_stop >= entry:
        return None

    # Never place the stop closer than 0.5 ATR.
    stop = min(
        structural_stop,
        entry - MIN_RISK_ATR * atr
    )

    risk = entry - stop
    if risk <= 0:
        return None

    risk_pct = risk / entry * 100.0

    # Reject excessively wide structural risk.
    if risk_pct > MAX_RISK_PCT:
        return None

    # Enforce both minimum R multiples and correct target ordering.
    tp1 = max(target1, entry + TP1_R * risk)
    tp2 = max(
        target2,
        entry + TP2_R * risk,
        tp1 + 0.01 * risk
    )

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
        float(previous_close) <= float(level)
        and float(current_close) > float(level)
    )


# =========================================================
# 1. DOUBLE BOTTOM
# =========================================================

def detect_double_bottom(df):
    highs, lows = find_pivots(
        df,
        window=DB_PIVOT_WINDOW,
        lookback=DB_LOOKBACK
    )

    if len(lows) < 2:
        return None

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
                price for idx, price in highs
                if l1_idx < idx < l2_idx
            ]

            if not middle_highs:
                continue

            neckline = max(middle_highs)
            bottom = min(l1_price, l2_price)
            depth = neckline - bottom

            atr = float(df["atr"].iloc[-1])
            if atr <= 0:
                continue

            if depth < DB_MIN_DEPTH_ATR * atr:
                continue

            if depth < DB_MIN_NECKLINE_ATR * atr:
                continue

            candidates.append((
                l2_idx,
                l1_idx,
                l1_price,
                l2_price,
                neckline,
                bottom,
                depth
            ))

    if not candidates:
        return None

    # Select the pair whose second bottom is most recent.
    candidates.sort(key=lambda item: (item[0], item[1]))

    (
        second_bottom_idx,
        _,
        l1_price,
        l2_price,
        neckline,
        bottom,
        depth
    ) = candidates[-1]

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

    structural_stop = bottom - 0.25 * float(current["atr"])
    tp1 = neckline + depth
    tp2 = neckline + 2.0 * depth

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
            f"{abs(l1_price - l2_price) / bottom * 100:.2f}% | "
            f"Second bottom age: {len(df) - 1 - second_bottom_idx} bars"
        )
    )


# =========================================================
# 2. DESCENDING WEDGE
# =========================================================

def detect_descending_wedge(df):
    highs, lows = find_pivots(
        df,
        window=DW_PIVOT_WINDOW,
        lookback=DW_LOOKBACK
    )

    if len(highs) < DW_MIN_PIVOTS or len(lows) < DW_MIN_PIVOTS:
        return None

    # Use the latest confirmed pivots on each boundary.
    highs = highs[-DW_MIN_PIVOTS:]
    lows = lows[-DW_MIN_PIVOTS:]

    h_idx = np.array([item[0] for item in highs], dtype=float)
    h_price = np.array([item[1] for item in highs], dtype=float)

    l_idx = np.array([item[0] for item in lows], dtype=float)
    l_price = np.array([item[1] for item in lows], dtype=float)

    # Both boundaries must form lower highs and lower lows.
    if not np.all(np.diff(h_price) < 0):
        return None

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

    # Fit upper and lower boundaries.
    high_slope, high_intercept = np.polyfit(
        h_idx, h_price, 1
    )
    low_slope, low_intercept = np.polyfit(
        l_idx, l_price, 1
    )

    # Both lines descend; upper line must descend faster.
    if high_slope >= 0 or low_slope >= 0:
        return None

    if high_slope >= low_slope:
        return None

    current_index = len(df) - 1
    previous_index = current_index - 1

    projected_high = high_slope * current_index + high_intercept
    previous_high = high_slope * previous_index + high_intercept

    projected_low = low_slope * current_index + low_intercept
    previous_low = low_slope * previous_index + low_intercept

    current = df.iloc[-1]
    previous = df.iloc[-2]

    width_now = projected_high - projected_low
    width_previous = previous_high - previous_low

    if width_now <= 0 or width_previous <= 0:
        return None

    if width_now >= width_previous:
        return None

    # Measure initial width at a common x-coordinate.
    common_start = max(int(h_idx[0]), int(l_idx[0]))

    upper_at_start = (
        high_slope * common_start + high_intercept
    )
    lower_at_start = (
        low_slope * common_start + low_intercept
    )

    width_start = upper_at_start - lower_at_start

    if width_start <= 0:
        return None

    squeeze_ratio = width_now / width_start

    if squeeze_ratio > DW_MAX_SQUEEZE_RATIO:
        return None

    atr = float(current["atr"])
    if atr <= 0 or width_now < DW_MIN_WIDTH_ATR * atr:
        return None

    # Require at least four alternating transitions in the combined
    # pivot sequence, but do not require all six selected pivots
    # to alternate perfectly (which was excessively restrictive).
    events = sorted(
        [(int(i), "H") for i in h_idx] +
        [(int(i), "L") for i in l_idx],
        key=lambda item: item[0]
    )

    transitions = sum(
        events[i][1] != events[i - 1][1]
        for i in range(1, len(events))
    )

    if transitions < 4:
        return None

    # Fresh close above the projected upper trendline.
    if not crossed_above(
        previous["close"],
        current["close"],
        projected_high
    ):
        return None

    if not breakout_quality(df):
        return None

    pattern_height = width_start

    latest_pivot_low = min(
        l_price[-1],
        float(current["low"])
    )
    structural_stop = latest_pivot_low - 0.25 * atr

    tp1 = float(current["close"]) + pattern_height
    tp2 = float(current["close"]) + 2.0 * pattern_height

    return build_signal(
        df,
        current["close"],
        structural_stop,
        tp1,
        tp2,
        (
            f"Descending Wedge Breakout | "
            f"Upper slope: {high_slope:.6f} | "
            f"Lower slope: {low_slope:.6f} | "
            f"Squeeze: {squeeze_ratio:.2f}"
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
    if not np.isfinite(atr) or atr <= 0:
        return None

    # The breakout candle is excluded from the flag range.
    flag_start = len(df) - FB_FLAG_BARS - 1
    flag_end = len(df) - 1

    flag = df.iloc[flag_start:flag_end]
    if len(flag) != FB_FLAG_BARS:
        return None

    # Impulse must occur before the flag.
    impulse_start = flag_start - FB_IMPULSE_BARS
    impulse = df.iloc[impulse_start:flag_start]

    if len(impulse) != FB_IMPULSE_BARS:
        return None

    impulse_start_price = float(impulse["open"].iloc[0])
    impulse_end_price = float(impulse["close"].iloc[-1])

    impulse_high = float(impulse["high"].max())
    impulse_low = float(impulse["low"].min())
    impulse_size = impulse_high - impulse_low

    net_impulse = impulse_end_price - impulse_start_price

    # Require both a broad upward impulse and a meaningful net rise.
    if net_impulse <= 0:
        return None

    if impulse_size < FB_MIN_IMPULSE_ATR * atr:
        return None

    if net_impulse < FB_MIN_NET_IMPULSE_ATR * atr:
        return None

    if float(impulse["rvol"].max()) < FB_MIN_IMPULSE_RVOL:
        return None

    flag_high = float(flag["high"].max())
    flag_low = float(flag["low"].min())
    flag_range = flag_high - flag_low

    if flag_range <= 0:
        return None

    if flag_range > FB_MAX_FLAG_RANGE_ATR * atr:
        return None

    # Retracement measured from impulse high to flag low.
    retracement = (impulse_high - flag_low) / impulse_size

    if retracement < 0 or retracement > FB_MAX_RETRACEMENT:
        return None

    # The flag should remain below the impulse high.
    if flag_high >= impulse_high:
        return None

    # Reject strongly rising consolidations that are not a flag.
    x = np.arange(len(flag), dtype=float)
    flag_closes = flag["close"].to_numpy(dtype=float)
    flag_slope = float(np.polyfit(x, flag_closes, 1)[0])

    if flag_slope > FB_MAX_FLAG_UP_SLOPE_ATR * atr:
        return None

    # Fresh breakout above the flag range.
    if not crossed_above(
        previous["close"],
        current["close"],
        flag_high
    ):
        return None

    if not breakout_quality(df):
        return None

    structural_stop = flag_low - 0.25 * atr
    tp1 = float(current["close"]) + impulse_size
    tp2 = float(current["close"]) + 2.0 * impulse_size

    return build_signal(
        df,
        current["close"],
        structural_stop,
        tp1,
        tp2,
        (
            f"Bull Flag Breakout | "
            f"Impulse: {impulse_size / atr:.2f} ATR | "
            f"Net rise: {net_impulse / atr:.2f} ATR | "
            f"Retracement: {retracement * 100:.1f}%"
        )
    )


# =========================================================
# SIGNAL ID, DUPLICATE PROTECTION AND COOLDOWN
# =========================================================

def get_signal_id(symbol, signal_type, df):
    candle_marker = str(df["_candle_marker"].iloc[-1])
    return f"{symbol}|{signal_type}|{candle_marker}"


def read_swing_log():
    if not os.path.exists(SWING_LOG_FILE):
        return pd.DataFrame(columns=LOG_COLUMNS)

    try:
        logs = pd.read_csv(SWING_LOG_FILE)
        for col in LOG_COLUMNS:
            if col not in logs.columns:
                logs[col] = np.nan
        return logs
    except Exception as exc:
        main_scanner.logger.error(
            "Cannot read swing log; duplicate checks are unsafe: %s",
            exc
        )
        # Fail-safe: return a marker that blocks sending.
        return None


def already_logged(signal_id):
    logs = read_swing_log()

    if logs is None:
        return True

    if logs.empty:
        return False

    return signal_id in set(
        logs["signal_id"].dropna().astype(str)
    )


def cooldown_active(symbol, signal_type):
    if SIGNAL_COOLDOWN_DAYS <= 0:
        return False

    logs = read_swing_log()

    if logs is None:
        return True

    if logs.empty:
        return False

    matching = logs[
        (logs["symbol"].astype(str) == str(symbol)) &
        (logs["signal"].astype(str) == str(signal_type))
    ]

    if matching.empty:
        return False

    logged_times = pd.to_datetime(
        matching["logged_at"],
        utc=True,
        errors="coerce"
    ).dropna()

    if logged_times.empty:
        return False

    latest = logged_times.max()
    cutoff = pd.Timestamp.now(tz="UTC") - pd.Timedelta(
        days=SIGNAL_COOLDOWN_DAYS
    )

    return latest >= cutoff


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
    if risk <= 0:
        return False

    message = f"""
{emoji_map.get(signal_type, '💠')} <b>{title_map.get(signal_type, signal_type)}</b>
<b>SWING HUNTER V3.2 | 1D | LONG</b>

🔵 {main_scanner.symbol_link(symbol)}

🟢 Entry: <code>{main_scanner.format_price(entry)}</code>

📝 {detail}

🛑 SL: <code>{main_scanner.format_price(sl)}</code>

🎯 TP1: <code>{main_scanner.format_price(tp1)}</code>
🎯 TP2: <code>{main_scanner.format_price(tp2)}</code>

📊 Risk: {risk_pct:.2f}%
📐 TP1: {((tp1 - entry) / risk):.2f}R
📐 TP2: {((tp2 - entry) / risk):.2f}R

⏳ Timeframe: 1D
"""

    # Return the actual True/False result from the main scanner.
    return bool(main_scanner.send_telegram(message))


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
        "logged_at": datetime.now(timezone.utc).strftime(
            "%Y-%m-%d %H:%M:%S"
        ),
        "signal_id": signal_id,
        "symbol": symbol,
        "signal": signal_type,
        "entry": entry,
        "sl": sl,
        "tp1": tp1,
        "tp2": tp2,
        "status": "sent"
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

            if not result:
                continue

            signal_id = get_signal_id(
                symbol,
                signal_type,
                df
            )

            if already_logged(signal_id):
                continue

            if cooldown_active(symbol, signal_type):
                continue

            result["signal_id"] = signal_id
            signals.append((signal_type, result))

        except Exception as exc:
            main_scanner.logger.warning(
                "Detector error | %s | %s | %s",
                symbol,
                signal_type,
                exc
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
    logger.info("SWING HUNTER V3.2 STARTED | DAILY LONG")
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
                symbol
            ): symbol
            for symbol in selected
        }

        for future in as_completed(futures):
            symbol = futures[future]

            try:
                result = future.result()
                if result and result["signals"]:
                    results.append(result)

            except Exception as exc:
                logger.warning(
                    "Symbol error | %s | %s",
                    symbol,
                    exc
                )

    total_signals = 0
    failed_deliveries = 0

    # Sort output for stable and readable processing.
    results.sort(key=lambda item: item["symbol"])

    for item in results:
        symbol = item["symbol"]

        for signal_type, data in item["signals"]:
            signal_id = data["signal_id"]

            # Recheck before delivery.
            if already_logged(signal_id):
                continue

            if cooldown_active(symbol, signal_type):
                continue

            logger.info(
                "SWING SIGNAL | %s | %s | ENTRY %.8f",
                symbol,
                signal_type,
                data["entry"]
            )

            try:
                sent = send_swing_telegram(
                    signal_type,
                    symbol,
                    data["entry"],
                    data["stop"],
                    data["tp1"],
                    data["tp2"],
                    data["detail"],
                    data["risk_pct"]
                )

                if not sent:
                    failed_deliveries += 1
                    logger.error(
                        "Telegram delivery failed | %s | %s",
                        symbol,
                        signal_type
                    )
                    continue

                # Save only after Telegram confirms successful delivery.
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

            except Exception as exc:
                failed_deliveries += 1
                logger.error(
                    "Signal delivery/save error | %s | %s | %s",
                    symbol,
                    signal_type,
                    exc
                )

    logger.info("=" * 60)
    logger.info(
        "SWING SCAN COMPLETED | SENT: %d | FAILED: %d",
        total_signals,
        failed_deliveries
    )
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
