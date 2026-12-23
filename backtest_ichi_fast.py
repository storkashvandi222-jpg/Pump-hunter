import argparse
import os
import time
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import requests

OKX_BASE = "https://www.okx.com"

EXCLUDE_SYMBOLS = {
    "AAPL-USDT-SWAP",
    "AMZN-USDT-SWAP",
    "GOOGL-USDT-SWAP",
    "META-USDT-SWAP",
    "MSFT-USDT-SWAP",
    "NVDA-USDT-SWAP",
    "TSLA-USDT-SWAP",
}


def fetch_top_symbols_long(
    limit: int = 100,
    min_vol_quote: float = 0.0,
    exclude_non_crypto: bool = True,
) -> List[str]:
    """انتخاب نمادهای فعال USDT-SWAP بر اساس حجم دلاری 24 ساعته با پاک‌سازی پایه."""
    inst_resp = requests.get(
        f"{OKX_BASE}/api/v5/public/instruments",
        params={"instType": "SWAP"},
        timeout=25,
    )
    inst_resp.raise_for_status()
    inst_payload = inst_resp.json()
    if str(inst_payload.get("code", "0")) != "0":
        raise RuntimeError(f"OKX instruments error: {inst_payload}")

    live_linear = {
        str(d["instId"])
        for d in inst_payload.get("data", [])
        if d.get("state") == "live"
        and str(d.get("instId", "")).endswith("-USDT-SWAP")
        and d.get("ctType") == "linear"
    }

    tick_resp = requests.get(
        f"{OKX_BASE}/api/v5/market/tickers",
        params={"instType": "SWAP"},
        timeout=25,
    )
    tick_resp.raise_for_status()
    tick_payload = tick_resp.json()
    if str(tick_payload.get("code", "0")) != "0":
        raise RuntimeError(f"OKX tickers error: {tick_payload}")

    ranked: List[Tuple[str, float]] = []
    for item in tick_payload.get("data", []):
        inst_id = str(item.get("instId", ""))
        if inst_id not in live_linear:
            continue
        if exclude_non_crypto and inst_id in EXCLUDE_SYMBOLS:
            continue
        raw_vol = item.get("volCcy24h")
        try:
            vol_quote = float(raw_vol) if raw_vol not in (None, "") else 0.0
        except ValueError:
            vol_quote = 0.0
        if vol_quote >= min_vol_quote:
            ranked.append((inst_id, vol_quote))

    ranked.sort(key=lambda x: x[1], reverse=True)
    selected = ranked[:limit] if limit > 0 else ranked
    if selected:
        preview = [(s, round(v / 1e6, 2)) for s, v in selected[:5]]
        print(f"[INFO] Top USDT-SWAP preview (volCcy24h / 1e6): {preview}")
    return [inst_id for inst_id, _ in selected]


def fetch_candles_1h(inst_id: str, bars: int = 2400, sleep_sec: float = 0.12) -> pd.DataFrame:
    """دریافت کندل‌های 1H از OKX با صفحه‌بندی به عقب و بدون lookahead."""
    all_rows: List[List[str]] = []
    after: Optional[str] = None
    remaining = bars
    seen_after: set[str] = set()

    while remaining > 0:
        fetch_limit = min(300, remaining)
        params = {"instId": inst_id, "bar": "1H", "limit": str(fetch_limit)}
        if after:
            params["after"] = after

        last_err: Optional[Exception] = None
        rows: List[List[str]] = []
        for attempt in range(3):
            try:
                r = requests.get(f"{OKX_BASE}/api/v5/market/candles", params=params, timeout=25)
                if r.status_code == 429:
                    time.sleep(1.5 * (attempt + 1))
                    continue
                r.raise_for_status()
                payload = r.json()
                if str(payload.get("code", "0")) != "0":
                    raise RuntimeError(f"OKX candles error ({inst_id}): {payload}")
                rows = payload.get("data", [])
                last_err = None
                break
            except Exception as exc:
                last_err = exc
                time.sleep(0.8 * (attempt + 1))

        if last_err is not None:
            raise last_err
        if not rows:
            break

        all_rows.extend(rows)
        next_after = str(rows[-1][0])
        if next_after in seen_after:
            break
        seen_after.add(next_after)
        after = next_after
        remaining -= len(rows)
        if len(rows) < fetch_limit:
            break
        time.sleep(sleep_sec)

    if not all_rows:
        return pd.DataFrame()

    cols = ["ts", "o", "h", "l", "c", "vol", "volCcy", "volCcyQuote", "confirm"]
    df = pd.DataFrame(all_rows, columns=cols[: len(all_rows[0])])
    df["ts_ms"] = pd.to_numeric(df["ts"], errors="coerce")
    for col in ["o", "h", "l", "c", "vol"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["confirm"] = pd.to_numeric(df["confirm"], errors="coerce").fillna(1)

    df = df.dropna(subset=["ts_ms", "o", "h", "l", "c"]).drop_duplicates(subset=["ts_ms"])
    df = df.sort_values("ts_ms").reset_index(drop=True)
    df = df[df["confirm"] == 1].reset_index(drop=True)
    df["dt"] = pd.to_datetime(df["ts_ms"], unit="ms", utc=True)
    return df


def compute_atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    prev_c = df["c"].shift(1)
    tr = pd.concat(
        [
            (df["h"] - df["l"]).abs(),
            (df["h"] - prev_c).abs(),
            (df["l"] - prev_c).abs(),
        ],
        axis=1,
    ).max(axis=1)
    return tr.rolling(period, min_periods=period).mean()


def super_ichi_avg(df: pd.DataFrame, length: int, mult: float) -> np.ndarray:
    """معادل تابع avg() در BITPROFIT بدون نگاه به آینده."""
    n = len(df)
    if n == 0:
        return np.array([])

    h = df["h"].to_numpy(dtype=float)
    l = df["l"].to_numpy(dtype=float)
    c = df["c"].to_numpy(dtype=float)
    hl2 = (h + l) / 2.0
    atr = compute_atr(df, length).bfill().to_numpy(dtype=float)

    upper = np.zeros(n, dtype=float)
    lower = np.zeros(n, dtype=float)
    os_arr = np.zeros(n, dtype=int)
    max_val = np.zeros(n, dtype=float)
    min_val = np.zeros(n, dtype=float)
    avg_out = np.zeros(n, dtype=float)

    for i in range(n):
        up = hl2[i] + atr[i] * mult
        dn = hl2[i] - atr[i] * mult

        if i == 0:
            upper[i] = up
            lower[i] = dn
            os_arr[i] = 1 if c[i] > upper[i] else 0
            spt = lower[i] if os_arr[i] == 1 else upper[i]
            max_val[i] = c[i] if os_arr[i] == 1 else spt
            min_val[i] = c[i] if os_arr[i] == 0 else spt
            avg_out[i] = 0.5 * (max_val[i] + min_val[i])
            continue

        upper[i] = min(up, upper[i - 1]) if c[i - 1] < upper[i - 1] else up
        lower[i] = max(dn, lower[i - 1]) if c[i - 1] > lower[i - 1] else dn

        if c[i] > upper[i]:
            os_arr[i] = 1
        elif c[i] < lower[i]:
            os_arr[i] = 0
        else:
            os_arr[i] = os_arr[i - 1]

        spt = lower[i] if os_arr[i] == 1 else upper[i]
        crossed = (c[i - 1] < spt and c[i] >= spt) or (c[i - 1] > spt and c[i] <= spt)

        if crossed:
            max_val[i] = max(c[i], max_val[i - 1])
            min_val[i] = min(c[i], min_val[i - 1])
        else:
            max_val[i] = max(c[i], max_val[i - 1]) if os_arr[i] == 1 else spt
            min_val[i] = min(c[i], min_val[i - 1]) if os_arr[i] == 0 else spt

        avg_out[i] = 0.5 * (max_val[i] + min_val[i])

    return avg_out


def build_btc_regime_map(bars: int = 2400, sleep_sec: float = 0.12) -> Dict[int, int]:
    btc = fetch_candles_1h("BTC-USDT-SWAP", bars=bars, sleep_sec=sleep_sec)
    if btc.empty:
        print("[WARN] BTC-USDT-SWAP returned empty candles.")
        return {}
    ema20 = btc["c"].ewm(span=20, adjust=False).mean()
    ema50 = btc["c"].ewm(span=50, adjust=False).mean()
    ret4 = btc["c"].pct_change(4).fillna(0.0)
    regime: Dict[int, int] = {}
    for i in range(len(btc)):
        score = 0
        if btc["c"].iloc[i] > ema20.iloc[i]:
            score += 1
        if ema20.iloc[i] > ema50.iloc[i] and ret4.iloc[i] > 0:
            score += 1
        regime[int(btc["ts_ms"].iloc[i])] = score
    print(f"[INFO] BTC regime map built: {len(regime)} bars")
    return regime


def simulate_long_variants_24h(
    df: pd.DataFrame,
    idx: int,
    atr_val: float,
    sl_atr: float = 1.5,
    tp1_atr: float = 2.0,
    tp2_atr: float = 4.0,
    swing_lookback: int = 5,
    horizon: int = 24,
) -> Dict[str, object]:
    entry = float(df["c"].iloc[idx])
    if atr_val <= 0 or np.isnan(atr_val):
        return {
            "outcome_24h": "none",
            "outcome_be": "none",
            "outcome_swing": "none",
            "r1h": 0.0,
            "r4h": 0.0,
            "r24h": 0.0,
            "mfe": 0.0,
            "mae": 0.0,
            "bars_to_hit": 0,
        }

    end_idx = min(len(df) - 1, idx + horizon)
    highs = df["h"].iloc[idx + 1 : end_idx + 1].to_numpy(dtype=float)
    lows = df["l"].iloc[idx + 1 : end_idx + 1].to_numpy(dtype=float)
    if len(highs) == 0:
        return {
            "outcome_24h": "none",
            "outcome_be": "none",
            "outcome_swing": "none",
            "r1h": np.nan,
            "r4h": np.nan,
            "r24h": np.nan,
            "mfe": 0.0,
            "mae": 0.0,
            "bars_to_hit": 0,
        }

    tp1 = entry + tp1_atr * atr_val
    tp2 = entry + tp2_atr * atr_val

    # 1) Base (1.5 ATR SL, no BE)
    sl_base = entry - sl_atr * atr_val
    hit_tp1 = False
    outcome_base = "none"
    bars_to_hit = 0
    for step, (hi, lo) in enumerate(zip(highs, lows), start=1):
        if lo <= sl_base:
            outcome_base = "TP1>SL" if hit_tp1 else "SL"
            bars_to_hit = step
            break
        if hi >= tp2:
            hit_tp1 = True
            outcome_base = "TP2"
            bars_to_hit = step
            break
        if hi >= tp1:
            hit_tp1 = True
            outcome_base = "TP1"
            bars_to_hit = step

    # 2) Break-even after TP1
    sl_be = sl_base
    armed_be = False
    outcome_be = "none"
    for hi, lo in zip(highs, lows):
        if lo <= sl_be:
            outcome_be = "BE" if armed_be else "SL"
            break
        if hi >= tp2:
            outcome_be = "TP2"
            break
        if hi >= tp1:
            armed_be = True
            sl_be = entry
            outcome_be = "TP1"

    # 3) Swing low SL (capped at 2.5 ATR to avoid runaway stops)
    start_sw = max(0, idx - swing_lookback)
    swing_low = float(df["l"].iloc[start_sw:idx].min()) if idx > start_sw else sl_base
    sl_swing = max(min(sl_base, swing_low), entry - 2.5 * atr_val)
    hit_tp1_sw = False
    outcome_swing = "none"
    for hi, lo in zip(highs, lows):
        if lo <= sl_swing:
            outcome_swing = "TP1>SL" if hit_tp1_sw else "SL"
            break
        if hi >= tp2:
            hit_tp1_sw = True
            outcome_swing = "TP2"
            break
        if hi >= tp1:
            hit_tp1_sw = True
            outcome_swing = "TP1"

    def ret_at(k: int) -> float:
        target = idx + k
        if target >= len(df):
            return np.nan
        return (float(df["c"].iloc[target]) - entry) / entry * 100.0

    return {
        "outcome_24h": outcome_base,
        "outcome_be": outcome_be,
        "outcome_swing": outcome_swing,
        "r1h": ret_at(1),
        "r4h": ret_at(4),
        "r24h": ret_at(24),
        "mfe": float((highs.max() - entry) / entry * 100.0),
        "mae": float((lows.min() - entry) / entry * 100.0),
        "bars_to_hit": bars_to_hit,
    }


def backtest_symbol_long(
    inst_id: str,
    bars: int,
    btc_regime: Dict[int, int],
    body_atr_min: float,
    rvol_min: float,
    min_dist_atr: float,
    require_trend: bool,
    sleep_sec: float,
    diag: Dict[str, int],
) -> List[Dict]:
    df = fetch_candles_1h(inst_id, bars=bars, sleep_sec=sleep_sec)
    diag["symbols_with_data"] += 1 if not df.empty else 0
    if len(df) < 220:
        return []

    diag["total_bars"] += len(df)
    atr = compute_atr(df, 14)
    vol_sma = df["vol"].rolling(20, min_periods=10).mean()
    body = (df["c"] - df["o"]).abs()
    body_atr = body / atr.replace(0, np.nan)
    rvol = df["vol"] / vol_sma.replace(0, np.nan)

    ema50 = df["c"].ewm(span=50, adjust=False).mean()
    ema200 = df["c"].ewm(span=200, adjust=False).mean()

    tenkan = super_ichi_avg(df, length=3, mult=1.0)
    kijun = super_ichi_avg(df, length=5, mult=2.0)
    recent_high_14 = df["h"].shift(1).rolling(14, min_periods=14).max()
    recent_low_14 = df["l"].shift(1).rolling(14, min_periods=14).min()

    results: List[Dict] = []
    for i in range(205, len(df) - 24):
        atr_val = float(atr.iloc[i])
        if np.isnan(atr_val) or atr_val <= 0:
            continue

        cross_up = tenkan[i - 1] <= kijun[i - 1] and tenkan[i] > kijun[i]
        if not cross_up:
            continue
        diag["pass_cross"] += 1

        b_atr = float(body_atr.iloc[i]) if not np.isnan(body_atr.iloc[i]) else 0.0
        if b_atr < body_atr_min:
            continue
        diag["pass_body"] += 1

        rv = float(rvol.iloc[i]) if not np.isnan(rvol.iloc[i]) else 0.0
        if rv < rvol_min:
            continue
        diag["pass_rvol"] += 1

        prev_move_atr = abs(float(df["c"].iloc[i - 1]) - float(df["o"].iloc[i - 1])) / atr_val
        if prev_move_atr >= 3.0:
            continue
        diag["pass_ext"] += 1

        close_i = float(df["c"].iloc[i])
        res_dist_atr = (
            (float(recent_high_14.iloc[i]) - close_i) / atr_val
            if not np.isnan(recent_high_14.iloc[i])
            else 99.0
        )
        sup_dist_atr = (
            (close_i - float(recent_low_14.iloc[i])) / atr_val
            if not np.isnan(recent_low_14.iloc[i])
            else 99.0
        )

        if not (res_dist_atr >= min_dist_atr and close_i > float(df["o"].iloc[i])):
            continue
        diag["pass_dist"] += 1

        ema200_slope_ok = bool(ema200.iloc[i] >= ema200.iloc[i - 6])
        trend_ok = bool(
            close_i > float(ema200.iloc[i])
            and ema50.iloc[i] >= ema200.iloc[i]
            and ema200_slope_ok
        )
        if trend_ok:
            diag["pass_trend"] += 1
        if require_trend and not trend_ok:
            continue

        ts_ms = int(df["ts_ms"].iloc[i])
        sim = simulate_long_variants_24h(df, i, atr_val)
        outcome_base = str(sim["outcome_24h"])

        results.append(
            {
                "symbol": inst_id,
                "candle_time": df["dt"].iloc[i].strftime("%Y-%m-%d %H:%M"),
                "ts_ms": ts_ms,
                "setup_name": "ICHI_FAST_LONG_1H",
                "direction": "LONG",
                "btc_score_proxy": btc_regime.get(ts_ms, -1),
                "trend_ok": int(trend_ok),
                "ema200_slope_ok": int(ema200_slope_ok),
                "entry": round(close_i, 6),
                "body_atr": round(b_atr, 2),
                "rvol": round(rv, 2),
                "res_dist_atr": round(res_dist_atr, 2),
                "sup_dist_atr": round(sup_dist_atr, 2),
                "outcome_24h": outcome_base,
                "outcome_be": str(sim["outcome_be"]),
                "outcome_swing": str(sim["outcome_swing"]),
                "tp1_gave_back": int(outcome_base == "TP1>SL"),
                "r1h": round(float(sim["r1h"]), 2) if not np.isnan(float(sim["r1h"])) else np.nan,
                "r4h": round(float(sim["r4h"]), 2) if not np.isnan(float(sim["r4h"])) else np.nan,
                "r24h": round(float(sim["r24h"]), 2) if not np.isnan(float(sim["r24h"])) else np.nan,
                "mfe": round(float(sim["mfe"]), 2),
                "mae": round(float(sim["mae"]), 2),
                "bars_to_hit": int(sim["bars_to_hit"]),
            }
        )

    return results


def _variant_metrics(series: pd.Series, label: str) -> Dict[str, object]:
    n = len(series)
    if n == 0:
        return {"variant": label, "n": 0, "win_pct": 0.0, "be_pct": 0.0, "sl_pct": 0.0}
    win_pct = round(float(series.isin(["TP1", "TP2"]).mean() * 100.0), 1)
    be_pct = round(float((series == "BE").mean() * 100.0), 1)
    sl_pct = round(float((series == "SL").mean() * 100.0), 1)
    return {"variant": label, "n": n, "win_pct": win_pct, "be_pct": be_pct, "sl_pct": sl_pct}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols-limit", type=int, default=100)
    parser.add_argument("--min-vol-quote", type=float, default=0.0)
    parser.add_argument("--bars", type=int, default=2400)
    parser.add_argument("--body-atr-min", type=float, default=1.2)
    parser.add_argument("--rvol-min", type=float, default=1.5)
    parser.add_argument("--min-dist-atr", type=float, default=0.8)
    parser.add_argument("--require-trend", action="store_true")
    parser.add_argument("--sleep-ms", type=int, default=120)
    parser.add_argument("--out-csv", type=str, default="backtest_ichi_fast_results.csv")
    args = parser.parse_args()

    require_trend = args.require_trend or (os.environ.get("ICHI_REQUIRE_TREND", "0").strip() == "1")
    sleep_sec = max(0.02, args.sleep_ms / 1000.0)
    btc_regime = build_btc_regime_map(bars=args.bars, sleep_sec=sleep_sec)
    symbols = fetch_top_symbols_long(
        limit=args.symbols_limit,
        min_vol_quote=args.min_vol_quote,
        exclude_non_crypto=True,
    )
    print(f"[INFO] Loaded {len(symbols)} symbols | sample={symbols[:3]} | require_trend={require_trend}")

    diag: Dict[str, int] = {
        "symbols_with_data": 0,
        "errors": 0,
        "total_bars": 0,
        "pass_cross": 0,
        "pass_body": 0,
        "pass_rvol": 0,
        "pass_ext": 0,
        "pass_dist": 0,
        "pass_trend": 0,
    }

    all_rows: List[Dict] = []
    for idx, sym in enumerate(symbols, start=1):
        try:
            rows = backtest_symbol_long(
                sym,
                bars=args.bars,
                btc_regime=btc_regime,
                body_atr_min=args.body_atr_min,
                rvol_min=args.rvol_min,
                min_dist_atr=args.min_dist_atr,
                require_trend=require_trend,
                sleep_sec=sleep_sec,
                diag=diag,
            )
            all_rows.extend(rows)
        except Exception as exc:
            diag["errors"] += 1
            print(f"[WARN] {sym}: {exc}")
        if idx % 20 == 0 or idx == len(symbols):
            print(f"Processed {idx}/{len(symbols)} | signals={len(all_rows)} | diag={diag}")

    out_df = pd.DataFrame(all_rows)
    out_df.to_csv(args.out_csv, index=False)

    summary_lines = [
        "## ICHI FAST LONG Exit Variants Backtest",
        f"- Symbols requested: `{len(symbols)}` | With data: `{diag['symbols_with_data']}` | Errors: `{diag['errors']}`",
        f"- Diagnostics: `bars={diag['total_bars']}`, `cross={diag['pass_cross']}`, `body>={args.body_atr_min}:{diag['pass_body']}`, `rvol>={args.rvol_min}:{diag['pass_rvol']}`, `no_ext:{diag['pass_ext']}`, `dist:{diag['pass_dist']}`, `trend_ok:{diag['pass_trend']}`",
        "",
    ]

    if out_df.empty:
        summary_lines.append("No LONG signals matched the filters.")
    else:
        comp = pd.DataFrame(
            [
                _variant_metrics(out_df["outcome_24h"], "base_1.5atr"),
                _variant_metrics(out_df["outcome_be"], "be_after_tp1"),
                _variant_metrics(out_df["outcome_swing"], "swing_sl"),
            ]
        )
        summary_lines.append(comp.to_markdown(index=False))

    summary_text = "\n".join(summary_lines)
    print("\n" + summary_text)

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as f:
            f.write(summary_text + "\n")


if __name__ == "__main__":
    main()
