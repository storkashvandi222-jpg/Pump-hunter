import numpy as np
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed

import scanner as main_scanner
import swing_scanner_v4 as v4


BACKTEST_OHLC_LIMIT = 600       # تعداد کندل‌های تاریخی برای هر ارز
MIN_WARMUP_BARS = 140           # حداقل کندل قبل از شروع اسکن
MAX_HOLD_BARS = 45              # حداکثر مدت نگهداری معامله (کندل)
FEE_AND_SLIPPAGE_PCT = 0.15     # کارمزد رفت‌وبرگشت + اسلیپیج (درصد)
MAX_WORKERS = 5
OUTPUT_CSV = "backtest_results.csv"


def prepare_full_history(raw_df):
    if raw_df is None or len(raw_df) < MIN_WARMUP_BARS + 20:
        return None

    df = raw_df.copy()
    required = ["open", "high", "low", "close", "volume"]
    for col in required:
        if col not in df.columns:
            return None
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df = df.dropna(subset=required).copy()
    if len(df) < MIN_WARMUP_BARS + 20:
        return None

    timestamp_col = next(
        (c for c in ["timestamp", "ts", "time", "datetime", "date"] if c in df.columns),
        None
    )
    if timestamp_col is not None:
        raw_ts = df[timestamp_col]
        numeric_ts = pd.to_numeric(raw_ts, errors="coerce")
        if numeric_ts.notna().all():
            unit = "ms" if float(numeric_ts.iloc[-1]) > 10**11 else "s"
            df["_ts"] = pd.to_datetime(numeric_ts, unit=unit, utc=True, errors="coerce")
        else:
            df["_ts"] = pd.to_datetime(raw_ts, utc=True, errors="coerce")
        df = df.dropna(subset=["_ts"]).sort_values("_ts").drop_duplicates("_ts", keep="last")
        df["signal_date"] = df["_ts"].dt.strftime("%Y-%m-%d")
    else:
        df["signal_date"] = df.index.astype(str)

    df = main_scanner.add_indicators(df)
    df = df.replace([np.inf, -np.inf], np.nan).dropna(subset=["atr", "rvol"]).copy()
    return df.reset_index(drop=True)


def simulate_trade(df, signal_idx, entry, stop, tp1, tp2):
    risk = entry - stop
    if risk <= 0:
        return None

    # اعمال هزینه کارمزد و اسلیپیج روی نقطه ورود واقعی
    effective_entry = entry * (1.0 + FEE_AND_SLIPPAGE_PCT / 100.0)
    effective_risk = effective_entry - stop
    if effective_risk <= 0:
        return None

    hit_tp1 = False
    hit_tp2 = False
    exit_price = None
    outcome = "TIMEOUT"
    bars_held = 0

    end_idx = min(len(df), signal_idx + 1 + MAX_HOLD_BARS)

    for j in range(signal_idx + 1, end_idx):
        bars_held += 1
        bar_high = float(df["high"].iloc[j])
        bar_low = float(df["low"].iloc[j])

        # فرض بدبینانه: اگر در یک کندل هم حد ضرر و هم تارگت تاچ شد، اول حد ضرر حساب می‌شود
        if bar_low <= stop:
            exit_price = stop
            outcome = "TP1_THEN_BE" if hit_tp1 else "SL"
            break

        if not hit_tp1 and bar_high >= tp1:
            hit_tp1 = True

        if bar_high >= tp2:
            hit_tp2 = True
            exit_price = tp2
            outcome = "TP2"
            break

    if exit_price is None:
        last_idx = end_idx - 1
        if last_idx <= signal_idx:
            return None
        exit_price = float(df["close"].iloc[last_idx])
        outcome = "TP1_THEN_TIMEOUT" if hit_tp1 else "TIMEOUT"

    # محاسبه R خالص (فرض: بستن 50% در TP1 و 50% در TP2 یا خروج نهایی)
    tp1_r = (tp1 - effective_entry) / effective_risk
    final_r = (exit_price - effective_entry) / effective_risk

    if hit_tp2:
        net_r = 0.5 * tp1_r + 0.5 * final_r
    elif hit_tp1:
        net_r = 0.5 * tp1_r + 0.5 * final_r
    else:
        net_r = final_r

    return {
        "outcome": outcome,
        "hit_tp1": hit_tp1,
        "hit_tp2": hit_tp2,
        "bars_held": bars_held,
        "net_r": round(net_r, 3),
        "pnl_pct": round((exit_price - effective_entry) / effective_entry * 100.0, 2),
    }


def backtest_symbol(symbol):
    raw = main_scanner.fetch_okx_candles(symbol, v4.SWING_TIMEFRAME, BACKTEST_OHLC_LIMIT)
    df = prepare_full_history(raw)
    if df is None or len(df) < MIN_WARMUP_BARS + 10:
        return []

    detectors = [
        ("DOUBLE_BOTTOM", v4.detect_double_bottom),
        ("DESCENDING_WEDGE", v4.detect_descending_wedge),
        ("FLAG_BREAKOUT", v4.detect_flag_breakout),
        ("BASE_BREAKOUT", v4.detect_base_breakout),
    ]

    last_signal_bar = {}
    trades = []

    # فقط روی کندل‌هایی تست می‌کنیم که حداقل چند کندل آینده برای ارزیابی نتیجه داشته باشند
    for i in range(MIN_WARMUP_BARS, len(df) - 3):
        slice_df = df.iloc[:i + 1].reset_index(drop=True)

        for signal_type, detector in detectors:
            prev_bar = last_signal_bar.get(signal_type, -999)
            if i - prev_bar < v4.SIGNAL_COOLDOWN_DAYS:
                continue

            try:
                res = detector(slice_df)
            except Exception:
                res = None

            if not res:
                continue

            sim = simulate_trade(
                df,
                signal_idx=i,
                entry=res["entry"],
                stop=res["stop"],
                tp1=res["tp1"],
                tp2=res["tp2"],
            )
            if sim is None:
                continue

            last_signal_bar[signal_type] = i
            trades.append({
                "symbol": symbol,
                "date": df["signal_date"].iloc[i],
                "signal": signal_type,
                "entry": res["entry"],
                "stop": res["stop"],
                "tp1": res["tp1"],
                "tp2": res["tp2"],
                "risk_pct": round(res["risk_pct"], 2),
                **sim,
            })

    return trades


def main():
    symbols = main_scanner.get_okx_usdt_swaps()
    tickers = main_scanner.get_okx_tickers()
    selected = main_scanner.select_top_symbols(symbols, tickers)

    print(f"Running backtest on {len(selected)} symbols ({v4.SWING_TIMEFRAME})...")
    all_trades = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(backtest_symbol, sym): sym for sym in selected}
        for future in as_completed(futures):
            try:
                all_trades.extend(future.result())
            except Exception as exc:
                print(f"Error on {futures[future]}: {exc}")

    if not all_trades:
        print("No trades triggered in backtest.")
        return

    res_df = pd.DataFrame(all_trades)
    res_df.to_csv(OUTPUT_CSV, index=False)
    print(f"\nSaved {len(res_df)} trades to {OUTPUT_CSV}\n")

    # گزارش خلاصه به تفکیک هر الگو
    for sig, group in res_df.groupby("signal"):
        wins = (group["net_r"] > 0).sum()
        total = len(group)
        win_rate = (wins / total) * 100.0
        avg_r = group["net_r"].mean()
        total_r = group["net_r"].sum()
        print(
            f"{sig:18s} | Trades: {total:3d} | WinRate: {win_rate:5.1f}% | "
            f"Avg R: {avg_r:+.2f}R | Total R: {total_r:+.2f}R"
        )


if __name__ == "__main__":
    main()
