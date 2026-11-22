
import os
import json
import time
import requests
import ccxt
import pandas as pd
import numpy as np
from datetime import datetime, timezone

# ==================================================
# SETTINGS
# ==================================================
TIMEFRAME = "1h"
SCAN_TOP = 200
OHLC_LIMIT = 600
MAX_ALERTS = 60
STATE_FILE = "signal_state.json"

BOT_TOKEN = os.getenv("BOT_TOKEN")
CHAT_ID = os.getenv("CHAT_ID")

SUPPORT_LENGTH = 30
PIVOT_LEN = 5

SWEEP_BARS = 10
VOL_EARLY = 1.2

EARLY_COOLDOWN = 8
EARLY2_COOLDOWN = 8
BOS_COOLDOWN = 10
PUMP_COOLDOWN = 10
HUNTER_COOLDOWN = 12
BO_COOLDOWN = 10

HUNTER_VOL = 2.5
HUNTER_BODY_ATR = 1.5
HUNTER_MAX_DIST = 5.0
HUNTER_SQUEEZE_BARS = 10
HUNTER_RANGE_LEN = 10
HUNTER_MAX_RISE = 10.0
HUNTER_CLOSE_POS = 0.70
HUNTER_NEED_TREND = False

# ==================================================
# EXCHANGE
# ==================================================
exchange = ccxt.okx({
    "enableRateLimit": True,
    "timeout": 30000,
    "options": {
        "defaultType": "swap"
    }
})

# ==================================================
# INDICATORS
# ==================================================
def rma(series, length):
    x = pd.Series(series, dtype=float)
    out = pd.Series(np.nan, index=x.index)

    if len(x) < length:
        return out

    first = x.iloc[:length].mean()
    out.iloc[length - 1] = first

    for i in range(length, len(x)):
        out.iloc[i] = (
            out.iloc[i - 1] * (length - 1) + x.iloc[i]
        ) / length

    return out


def ema(series, length):
    return pd.Series(series, dtype=float).ewm(
        span=length,
        adjust=False,
        min_periods=1
    ).mean()


def sma(series, length):
    return pd.Series(series, dtype=float).rolling(length).mean()


def rsi_calc(close, length=14):
    delta = close.diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = rma(gain, length)
    avg_loss = rma(loss, length)

    rs = avg_gain / avg_loss.replace(0, np.nan)

    result = 100 - (100 / (1 + rs))

    result = result.mask(
        (avg_loss == 0) & (avg_gain > 0), 100
    )

    result = result.mask(
        (avg_gain == 0) & (avg_loss > 0), 0
    )

    return result


def add_indicators(df):
    df = df.copy()

    high = df.high
    low = df.low
    close = df.close

    prev_close = close.shift(1)

    tr = pd.concat([
        high - low,
        (high - prev_close).abs(),
        (low - prev_close).abs()
    ], axis=1).max(axis=1)

    up = high.diff()
    down = -low.diff()

    plus_dm = pd.Series(
        np.where(
            (up > down) & (up > 0),
            up,
            0.0
        ),
        index=df.index
    )

    minus_dm = pd.Series(
        np.where(
            (down > up) & (down > 0),
            down,
            0.0
        ),
        index=df.index
    )

    atr = rma(tr, 14)

    plus_di = (
        100 * rma(plus_dm, 14) /
        atr.replace(0, np.nan)
    )

    minus_di = (
        100 * rma(minus_dm, 14) /
        atr.replace(0, np.nan)
    )

    dx = (
        100 * (plus_di - minus_di).abs() /
        (plus_di + minus_di).replace(0, np.nan)
    )

    df["atr"] = atr
    df["adx"] = rma(dx, 14)
    df["rsi"] = rsi_calc(close, 14)

    df["ema20"] = ema(close, 20)
    df["ema50"] = ema(close, 50)
    df["ema200"] = ema(close, 200)

    df["vol_ma"] = sma(df.volume, 20)

    df["vol_ratio"] = (
        df.volume /
        df.vol_ma.replace(0, np.nan)
    )

    df["blue"] = low.rolling(SUPPORT_LENGTH).min()

    candle_range = (high - low).replace(0, np.nan)

    df["close_pos"] = (
        (close - low) / candle_range
    )

    df["bull"] = close > df.open

    atr_average = sma(atr, 20)

    atr_compression = (
        atr < atr_average * 0.95
    )

    bb_basis = sma(close, 20)

    bb_dev = (
        close.rolling(20).std(ddof=0) * 2
    )

    bb_width = (
        bb_dev * 2 /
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

    df["dist_support"] = (
        (close - df.blue) /
        df.blue.replace(0, np.nan) * 100
    )

    df["dist_ema200"] = (
        (close - df.ema200) /
        df.ema200.replace(0, np.nan) * 100
    )

    return df


# ==================================================
# RESISTANCE
# ==================================================
def previous_period_high(df, rule):
    try:
        values = (
            df.high
            .resample(rule, label="left", closed="left")
            .max()
            .shift(1)
        )

        return values.reindex(
            df.index,
            method="ffill"
        )

    except Exception:
        return pd.Series(
            np.nan,
            index=df.index
        )


def add_resistance(df):
    df = df.copy()

    df["prev_day"] = previous_period_high(
        df, "1D"
    )

    df["prev_week"] = previous_period_high(
        df, "W-MON"
    )

    df["prev_month"] = previous_period_high(
        df, "MS"
    )

    df["prev_year"] = previous_period_high(
        df, "YS"
    )

    def near(level):
        return (
            level.notna() &
            (df.high >= level * 0.999) &
            (df.low <= level * 1.001)
        )

    df["near_day"] = near(df.prev_day)
    df["near_week"] = near(df.prev_week)
    df["near_month"] = near(df.prev_month)
    df["near_year"] = near(df.prev_year)

    df["res_code"] = ""

    df.loc[df.near_day, "res_code"] = "D"
    df.loc[df.near_week, "res_code"] = "W"
    df.loc[df.near_month, "res_code"] = "M"
    df.loc[df.near_year, "res_code"] = "Y"

    return df


# ==================================================
# SIGNAL ENGINE
# ==================================================
def calculate_signals(raw):

    df = add_indicators(raw)
    df = add_resistance(df)

    n = len(df)

    last_high = np.nan
    last_low = np.nan

    last_sweep_bar = None

    last_bos_buy = None
    last_early = None
    last_early2 = None
    last_pump = None
    last_hunter = None
    last_bo = None

    ob_top = np.nan
    ob_bottom = np.nan

    last_compression_bar = None

    results = []

    for i in range(n):

        if i < 220:
            continue

        row = df.iloc[i]

        # ------------------------------
        # PIVOTS
        # ------------------------------
        pivot_i = i - PIVOT_LEN

        ph = np.nan
        pl = np.nan

        if pivot_i >= PIVOT_LEN:

            start = pivot_i - PIVOT_LEN
            end = pivot_i + PIVOT_LEN + 1

            window = df.iloc[start:end]

            center_high = df.high.iloc[pivot_i]
            center_low = df.low.iloc[pivot_i]

            if center_high >= window.high.max():
                ph = center_high

            if center_low <= window.low.min():
                pl = center_low

        previous_last_low = last_low

        if not np.isnan(ph):
            last_high = ph

        if not np.isnan(pl):
            last_low = pl

        # ------------------------------
        # CURRENT VALUES
        # ------------------------------
        close = row.close
        open_ = row.open
        high = row.high
        low = row.low

        atr = row.atr
        rsi = row.rsi
        adx = row.adx
        vr = row.vol_ratio

        ema50 = row.ema50
        ema200 = row.ema200

        if any(pd.isna(x) for x in [
            atr, rsi, vr, ema50, ema200,
            row.blue, row.close_pos,
            row.dist_support
        ]):
            continue

        bull = close > open_
        htf_bull = close > ema200

        close_pos = row.close_pos
        dist_support = row.dist_support

        prev_close = df.close.iloc[i - 1]

        # ------------------------------
        # BOS
        # ------------------------------
        bos = (
            not np.isnan(last_high) and
            close > last_high and
            prev_close <= last_high
        )

        # ------------------------------
        # SWEEP
        # ------------------------------
        prev_swing_low = (
            df.low.iloc[max(0, i - 20):i].min()
        )

        sweep = (
            low < prev_swing_low and
            close > prev_swing_low and
            bull
        )

        if sweep:
            last_sweep_bar = i

        recent_sweep = (
            last_sweep_bar is not None and
            i - last_sweep_bar <= SWEEP_BARS
        )

        higher_low = (
            not np.isnan(last_low) and
            not np.isnan(previous_last_low) and
            last_low > previous_last_low
        )

        signals = []

        # ------------------------------
        # ORDER BLOCK
        # ------------------------------
        strong_bull = (
            bull and
            (close - open_) >= atr * 0.5
        )

        ob_vol_ok = (
            row.volume >= row.vol_ma * 1.2
        )

        if bos and strong_bull and ob_vol_ok:

            bear_offset = None

            for offset in range(1, 11):

                if i - offset < 0:
                    continue

                old = df.iloc[i - offset]

                if old.close < old.open:
                    bear_offset = offset
                    break

            if bear_offset is not None:

                old = df.iloc[i - bear_offset]

                ob_top = old.open
                ob_bottom = old.low

        ob_touch = (
            not np.isnan(ob_top) and
            not np.isnan(ob_bottom) and
            low <= ob_top and
            close >= ob_bottom
        )

        # ------------------------------
        # BO BREAKOUT
        # ------------------------------
        prev_week = row.prev_week
        prev_month = row.prev_month

        breakout_week = (
            not pd.isna(prev_week) and
            close > prev_week and
            prev_close <= prev_week
        )

        breakout_month = (
            not pd.isna(prev_month) and
            close > prev_month and
            prev_close <= prev_month
        )

        bo_cooldown = (
            last_bo is None or
            i - last_bo >= BO_COOLDOWN
        )

        if (
            (breakout_week or breakout_month) and
            vr > 1.5 and
            bull and
            bo_cooldown
        ):

            signals.append("📈 BO")

            last_bo = i

        # ------------------------------
        # BOS BUY
        # ------------------------------
        bos_cooldown = (
            last_bos_buy is None or
            i - last_bos_buy > BOS_COOLDOWN
        )

        bos_buy = (
            (recent_sweep or higher_low) and
            bos and
            bull and
            bos_cooldown
        )

        if bos_buy:

            signals.append("🔥 BOS BUY")

            last_bos_buy = i

        # ------------------------------
        # EARLY E
        # ------------------------------
        structure_score = int(
            recent_sweep or higher_low or bos
        )

        volume_ok = (
            vr >= VOL_EARLY and
            bull and
            close_pos >= 0.60
        )

        volume_score = int(volume_ok)

        compression_score = int(
            bool(row.compression)
        )

        early_score = (
            structure_score +
            volume_score +
            compression_score
        )

        early_cooldown = (
            last_early is None or
            i - last_early >= EARLY_COOLDOWN
        )

        early_signal = (
            early_score >= 2 and
            40 <= rsi <= 78 and
            htf_bull and
            close > ema50 and
            early_cooldown
        )

        if early_signal:

            signals.append("🟡 EARLY E")

            last_early = i

        # ------------------------------
        # PUMP
        # ------------------------------
        pump_cooldown = (
            last_pump is None or
            i - last_pump >= PUMP_COOLDOWN
        )

        pump_signal = (
            bos and
            45 <= rsi <= 75 and
            vr >= 1.3 and
            htf_bull and
            pump_cooldown
        )

        if pump_signal:

            signals.append("🚀 PUMP")

            last_pump = i

        # ------------------------------
        # EARLY WARNING
        # ------------------------------
        early2_setup = (
            (
                recent_sweep or
                higher_low or
                ob_touch
            ) and
            45 <= rsi <= 75 and
            vr >= 1.0 and
            bull and
            close_pos >= 0.60 and
            htf_bull
        )

        early2_cooldown = (
            last_early2 is None or
            i - last_early2 >= EARLY2_COOLDOWN
        )

        if early2_setup and early2_cooldown:

            signals.append("⚡ EARLY WARNING")

            last_early2 = i

        # ------------------------------
        # HUNTER
        # ------------------------------
        # Pine uses compressionOK[1]
        squeeze_recent = False

        if last_compression_bar is not None:

            age = i - (last_compression_bar + 1)

            squeeze_recent = (
                0 <= age < HUNTER_SQUEEZE_BARS
            )

        near_support = (
            dist_support <= HUNTER_MAX_DIST
        )

        atr_prev = df.atr.iloc[i - 1]

        if pd.isna(atr_prev) or atr_prev == 0:
            atr_prev = atr

        body_size = close - open_

        explosive = (
            body_size >= atr_prev * HUNTER_BODY_ATR and
            close_pos >= HUNTER_CLOSE_POS
        )

        vol_spike = vr >= HUNTER_VOL

        range_high = df.high.iloc[
            max(0, i - HUNTER_RANGE_LEN):i
        ].max()

        range_break = close > range_high

        struct_break = bos or range_break

        low_ref = df.low.iloc[
            max(0, i - 24):i
        ].min()

        close_prev = df.close.iloc[i - 1]

        rise_before = (
            ((close_prev - low_ref) / low_ref) * 100
            if low_ref > 0 else 0
        )

        not_pumped = (
            rise_before <= HUNTER_MAX_RISE
        )

        trend_ok = (
            not HUNTER_NEED_TREND or
            close > ema200
        )

        hunter_cooldown = (
            last_hunter is None or
            i - last_hunter >= HUNTER_COOLDOWN
        )

        hunter_signal = (
            squeeze_recent and
            near_support and
            explosive and
            vol_spike and
            struct_break and
            not_pumped and
            trend_ok and
            hunter_cooldown
        )

        if hunter_signal:

            signals.append("🏹 HUNTER")

            last_hunter = i

        # Update compression AFTER Hunter calculation
        if bool(row.compression):
            last_compression_bar = i

        # ------------------------------
        # ICHIMOKU LIGHTWEIGHT
        # ------------------------------
        tenkan_now = (
            df.close.iloc[i - 8:i + 1].mean()
        )

        kijun_now = (
            df.close.iloc[i - 25:i + 1].mean()
        )

        tenkan_prev = (
            df.close.iloc[i - 9:i].mean()
        )

        kijun_prev = (
            df.close.iloc[i - 26:i].mean()
        )

        if (
            tenkan_now > kijun_now and
            tenkan_prev <= kijun_prev
        ):

            signals.append("☁️ ICHI BULL")

        # ------------------------------
        # SAVE SIGNALS
        # ------------------------------
        if signals:

            resistance = (
                "Year" if row.near_year else
                "Month" if row.near_month else
                "Week" if row.near_week else
                "Day" if row.near_day else
                "NO"
            )

            results.append({
                "time": df.index[i],
                "price": close,
                "signals": signals,
                "count": len(signals),
                "rsi": rsi,
                "adx": adx,
                "vol": vr,
                "support": dist_support,
                "ema": row.dist_ema200,
                "htf": "BULL" if htf_bull else "BEAR",
                "resistance": resistance
            })

    return results


# ==================================================
# GET TOP 200 OKX USDT SWAPS
# ==================================================
def get_top_symbols():

    print("Loading OKX markets...")

    markets = exchange.load_markets()

    print("Fetching OKX tickers...")

    tickers = exchange.fetch_tickers()

    candidates = []

    for symbol, market in markets.items():

        try:

            if not market.get("swap"):
                continue

            if market.get("quote") != "USDT":
                continue

            # Only reject explicitly inactive markets
            if market.get("active") is False:
                continue

            ticker = tickers.get(symbol)

            if not ticker:
                continue

            last_price = ticker.get("last") or 0

            quote_volume = ticker.get("quoteVolume") or 0

            base_volume = ticker.get("baseVolume") or 0

            if not quote_volume and last_price and base_volume:

                quote_volume = (
                    float(last_price) *
                    float(base_volume)
                )

            # OKX raw ticker fallback
            if not quote_volume:

                info = ticker.get("info") or {}

                raw_volume = (
                    info.get("volCcy24h") or
                    info.get("vol24h") or
                    0
                )

                try:

                    raw_volume = float(raw_volume)

                    if last_price:
                        quote_volume = (
                            raw_volume *
                            float(last_price)
                        )

                except (ValueError, TypeError):
                    quote_volume = 0

            if float(quote_volume) > 0:

                candidates.append((
                    symbol,
                    float(quote_volume)
                ))

        except Exception as exc:

            print(
                "Market error:",
                symbol,
                str(exc)[:100]
            )

    candidates.sort(
        key=lambda x: x[1],
        reverse=True
    )

    print("Total markets:", len(markets))
    print("Tickers received:", len(tickers))
    print("Valid USDT swaps:", len(candidates))

    return [
        item[0]
        for item in candidates[:SCAN_TOP]
    ]


# ==================================================
# FETCH OHLCV
# ==================================================
def fetch_frame(symbol):

    candles = exchange.fetch_ohlcv(
        symbol,
        timeframe=TIMEFRAME,
        limit=OHLC_LIMIT
    )

    if not candles or len(candles) < 260:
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
        df.timestamp,
        unit="ms",
        utc=True
    )

    df.set_index(
        "timestamp",
        inplace=True
    )

    # Remove unfinished 1H candle
    now_ms = exchange.milliseconds()

    if len(df):

        last_open_ms = int(
            df.index[-1].timestamp() * 1000
        )

        if last_open_ms + 3600000 > now_ms:

            df = df.iloc[:-1]

    if len(df) < 260:
        return None

    return df


# ==================================================
# STATE
# ==================================================
def load_state():

    try:

        with open(
            STATE_FILE,
            "r",
            encoding="utf-8"
        ) as f:

            return json.load(f)

    except (FileNotFoundError, json.JSONDecodeError):

        return {}


def save_state(state):

    if len(state) > 5000:

        state = dict(
            list(state.items())[-3000:]
        )

    with open(
        STATE_FILE,
        "w",
        encoding="utf-8"
    ) as f:

        json.dump(
            state,
            f,
            ensure_ascii=False,
            indent=2
        )


# ==================================================
# TELEGRAM
# ==================================================
def send_telegram(message):

    if not BOT_TOKEN or not CHAT_ID:

        print("ERROR: Telegram credentials missing")

        return False

    url = (
        f"https://api.telegram.org/"
        f"bot{BOT_TOKEN}/sendMessage"
    )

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

        response.raise_for_status()

        return response.json().get("ok", False)

    except Exception as exc:

        print("Telegram error:", exc)

        return False


def format_alert(symbol, item):

    signal_text = "\n".join(
        item["signals"]
    )

    return (
        f"🎯 INDICATOR SIGNAL SCANNER\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🪙 {symbol}\n"
        f"⏱ TIMEFRAME: 1H\n"
        f"🟢 LONG ONLY\n"
        f"💰 Price: {item['price']:.8g}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🔥 SIGNALS: {item['count']}\n"
        f"{signal_text}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"📊 RSI: {item['rsi']:.2f}\n"
        f"📈 RVOL: {item['vol']:.2f}x\n"
        f"ADX: {item['adx']:.2f}\n"
        f"📍 Resistance: {item['resistance']}\n"
        f"Support distance: {item['support']:.2f}%\n"
        f"EMA200 distance: {item['ema']:.2f}%\n"
        f"HTF: {item['htf']}\n"
        f"🕒 Candle: {item['time']}\n"
        f"━━━━━━━━━━━━━━━━━━"
    )


# ==================================================
# MAIN
# ==================================================
def main():

    started = time.time()

    state = load_state()

    symbols = get_top_symbols()

    print(
        f"Scanning {len(symbols)} OKX USDT swaps..."
    )

    if not symbols:

        print("ERROR: No valid OKX USDT swaps found.")

        print(
            "Check exchange access, market filters and ticker response."
        )

        return

    found = []

    errors = 0

    for number, symbol in enumerate(
        symbols,
        1
    ):

        try:

            df = fetch_frame(symbol)

            if df is None:

                print(
                    f"[{number}/{len(symbols)}] "
                    f"{symbol} - Not enough candles"
                )

                continue

            signals = calculate_signals(df)

            if signals:

                latest_time = df.index[-1]

                latest_signals = [
                    item for item in signals
                    if item["time"] == latest_time
                ]

                for item in latest_signals:

                    key = (
                        f"{symbol}|"
                        f"{item['time'].isoformat()}"
                    )

                    if key not in state:

                        found.append((
                            symbol,
                            key,
                            item
                        ))

            print(
                f"[{number}/{len(symbols)}] "
                f"{symbol} OK"
            )

        except Exception as exc:

            errors += 1

            print(
                f"[{number}/{len(symbols)}] "
                f"{symbol} ERROR: {str(exc)[:150]}"
            )

    # Strongest signal combinations first
    found.sort(
        key=lambda x: (
            x[2]["count"],
            x[2]["vol"]
        ),
        reverse=True
    )

    sent = 0

    for symbol, key, item in found[:MAX_ALERTS]:

        message = format_alert(
            symbol,
            item
        )

        if send_telegram(message):

            state[key] = (
                datetime.now(timezone.utc).isoformat()
            )

            sent += 1

            time.sleep(0.4)

    save_state(state)

    elapsed = time.time() - started

    print("━━━━━━━━━━━━━━━━━━")
    print("SCAN COMPLETE")
    print("Symbols:", len(symbols))
    print("New signals:", len(found))
    print("Telegram sent:", sent)
    print("Errors:", errors)
    print("Time:", round(elapsed, 1), "seconds")


if __name__ == "__main__":

    main()
