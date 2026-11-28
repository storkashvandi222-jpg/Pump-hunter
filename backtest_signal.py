#!/usr/bin/env python3
"""
Backtest of the indicator signals (EARLY, EARLY_2, PUMP, BOS BUY, HUNTER) vs a baseline,
LONG only, OKX 1H candles (SWAP and SPOT).  Read-only: does not touch scanner.py / logs.
Needs backtest_hunter.py in the same folder (it reuses its data/simulation helpers).

Run:  python backtest_signals.py [--top 100] [--candles 1500] [--inst BOTH|SWAP|SPOT]
Out:  backtest_signals.md, signal_events.csv

Notes / approximations:
 * EARLY_2 omits the "order block" clause of the indicator (only sweep / higher-low).
 * BO (weekly/monthly breakout) and the scanner's own RANGE BREAK are not tested.
 * SL = 1.5 ATR, TP = 3 ATR (R:R 2) within 24 bars; SL assumed first when both hit in one bar.
"""
import sys
import numpy as np
import pandas as pd
import backtest_hunter as bh


def rsi_wilder(c, n=14):
    s = pd.Series(c)
    d = s.diff()
    up = d.clip(lower=0).ewm(alpha=1 / n, adjust=False).mean()
    dn = (-d.clip(upper=0)).ewm(alpha=1 / n, adjust=False).mean()
    return (100 - 100 / (1 + up / dn.replace(0, np.nan))).to_numpy()


def all_signals(df):
    o, h, l, c, v = (df[k].to_numpy() for k in ["o", "h", "l", "c", "vol"])
    n = len(df)
    s = pd.Series
    atr = bh.rma_atr(h, l, c)
    atr_avg = s(atr).rolling(20).mean().to_numpy()
    basis = s(c).rolling(20).mean().to_numpy()
    sd = s(c).rolling(20).std(ddof=0).to_numpy()
    bbw = np.where(basis != 0, (sd * 4) / basis, 0.0)
    bbw_avg = s(bbw).rolling(20).mean().to_numpy()
    comp = np.nan_to_num(((atr < atr_avg * 0.95) | (bbw < bbw_avg * 0.85)).astype(float)).astype(bool)
    vma = s(v).rolling(20).mean().to_numpy()
    vr = np.where(vma > 0, v / vma, 0.0)
    ema50, ema200 = bh.ema(c, 50), bh.ema(c, 200)
    rsi = rsi_wilder(c)
    rng = np.maximum(h - l, 1e-12)
    cpos = (c - l) / rng
    prev_low20 = s(l).rolling(20).min().shift(1).to_numpy()

    # pivots (5/5)
    last_high = np.full(n, np.nan)
    last_low = np.full(n, np.nan)
    ch = cl = np.nan
    for t in range(n):
        p = t - 5
        if p >= 5:
            if h[p] > h[p - 5:p].max() and h[p] >= h[p + 1:p + 6].max():
                ch = h[p]
            if l[p] < l[p - 5:p].min() and l[p] <= l[p + 1:p + 6].min():
                cl = l[p]
        last_high[t], last_low[t] = ch, cl
    bos = np.zeros(n, bool)
    hl = np.zeros(n, bool)
    for t in range(1, n):
        if not np.isnan(last_high[t]):
            bos[t] = c[t] > last_high[t] and c[t - 1] <= last_high[t]
        if not np.isnan(last_low[t]) and not np.isnan(last_low[t - 1]):
            hl[t] = last_low[t] > last_low[t - 1]

    out = {}   # t -> list of signals
    last_sweep = -10**9
    lb = le = lp = le2 = -10**9
    for t in range(60, n - 1):
        if np.isnan(prev_low20[t]) or np.isnan(atr[t]) or np.isnan(rsi[t]):
            continue
        if l[t] < prev_low20[t] and c[t] > prev_low20[t] and c[t] > o[t]:
            last_sweep = t
        recent_sweep = (t - last_sweep) <= 10
        bull = c[t] > o[t]
        htf = c[t] > ema200[t]
        sigs = []

        if (recent_sweep or hl[t]) and bos[t] and bull and (t - lb) > 10:
            lb = t
            sigs.append("BOS BUY")

        struct = 1 if (recent_sweep or hl[t] or bos[t]) else 0
        volscore = 1 if (vr[t] >= 1.2 and bull and cpos[t] >= 0.60) else 0
        comp_s = 1 if comp[t] else 0
        if (struct + volscore + comp_s) >= 2 and 40 <= rsi[t] <= 78 and htf and c[t] > ema50[t] and (t - le) >= 8:
            le = t
            sigs.append("EARLY")

        if bos[t] and 45 <= rsi[t] <= 75 and vr[t] >= 1.3 and htf and (t - lp) >= 10:
            lp = t
            sigs.append("PUMP")

        if (recent_sweep or hl[t]) and 45 <= rsi[t] <= 75 and vr[t] >= 1.0 and bull \
                and c[t] >= l[t] + (h[t] - l[t]) * 0.6 and htf and (t - le2) >= 8:
            le2 = t
            sigs.append("EARLY_2")
        if sigs:
            out[t] = sigs

    hunters, _, _, _, _ = bh.find_signals(df)
    for t in hunters:
        out.setdefault(t, []).append("HUNTER")
    return out, atr, vr, rsi


def collect(inst_type, top, ncan):
    syms = bh.top_symbols(inst_type, top)
    print(f"{inst_type}: {len(syms)} symbols", flush=True)
    ev, base = [], []
    for k, name in enumerate(syms, 1):
        df = bh.candles(name, ncan)
        if df is None or len(df) < 250:
            continue
        sigs, atr, vr, rsi = all_signals(df)
        for t, sl in sigs.items():
            r = bh.sim(df, t, atr[t])
            r.update(inst=name, type=inst_type, ts=df.ts[t], t=t, signals="+".join(sl),
                     rvol=vr[t], rsi=rsi[t], price=df.c[t])
            ev.append(r)
        for t in range(60, len(df) - 25, 6):
            a = atr[t] if not np.isnan(atr[t]) else df.c[t] * 0.01
            r = bh.sim(df, t, a)
            r.update(inst=name, type=inst_type)
            base.append(r)
        if k % 10 == 0:
            print(f"  {k}/{len(syms)}", flush=True)
    return pd.DataFrame(ev), pd.DataFrame(base)


def main():
    top = bh.arg("--top", 100)
    ncan = bh.arg("--candles", 1500)
    which = bh.arg("--inst", "BOTH").upper()
    types = ["SWAP", "SPOT"] if which == "BOTH" else [which]
    E, B = [], []
    for t in types:
        e, b = collect(t, top, ncan)
        E.append(e)
        B.append(b)
    E = pd.concat(E, ignore_index=True)
    B = pd.concat(B, ignore_index=True)
    if E.empty:
        print("no events")
        return

    E = E.sort_values(["inst", "t"]).reset_index(drop=True)
    gap = E.groupby("inst")["t"].diff()
    E["seq"] = np.where(gap.isna() | (gap > 24), "first_in_24h", "repeat")
    E["hq"] = (E.rvol >= 2.0) & (E.rsi > 0) & (E.rsi <= 75)
    E["weekend"] = np.where(E.ts.dt.day_of_week >= 5, "weekend", "weekday")
    E["rvol_bin"] = pd.cut(E.rvol, [0, 1, 1.5, 2, 3, 1e9], labels=["<1x", "1-1.5x", "1.5-2x", "2-3x", ">=3x"]).astype(str)
    E["rsi_bin"] = pd.cut(E.rsi, [0, 50, 60, 70, 75, 100], labels=["<=50", "50-60", "60-70", "70-75", ">75"]).astype(str)
    E["n_sig"] = E.signals.str.count(r"\+") + 1
    E["n_sig_bin"] = np.where(E.n_sig >= 3, "3+", E.n_sig.astype(str))
    SIGS = ["EARLY", "EARLY_2", "PUMP", "BOS BUY", "HUNTER"]

    def has(df, s):
        return df.signals.str.split("+").apply(lambda x: s in x)

    tabs = []
    rows = [dict(group="BASELINE all", **bh.summ(B))]
    for t in types:
        rows.append(dict(group=f"BASELINE {t}", **bh.summ(B[B.type == t])))
    tabs.append(bh.md(rows, "Baseline"))

    rows = []
    for t in types:
        for sg in SIGS:
            g = E[(E.type == t) & has(E, sg)]
            if len(g) >= 20:
                rows.append(dict(group=f"{t} / {sg}", **bh.summ(g)))
    tabs.append(bh.md(rows, "Each signal (a candle counts in every signal it contains)"))

    rows = []
    for t in types:
        g = E[E.type == t]
        for sg in ["ANY"] + SIGS:
            gg = g if sg == "ANY" else g[has(g, sg)]
            for flag, name in ((gg.hq, "HQ (rvol>=2 & RSI<=75)"), (~gg.hq, "not HQ")):
                x = gg[flag]
                if len(x) >= 20:
                    rows.append(dict(group=f"{t} / {sg} / {name}", **bh.summ(x)))
    tabs.append(bh.md(rows, "HQ tag"))

    for col, title in (("seq", "First vs repeat (per symbol, rolling 24 bars)"),
                       ("rvol_bin", "By RVOL"), ("rsi_bin", "By RSI"),
                       ("n_sig_bin", "By number of signals on the candle"),
                       ("weekend", "Weekday vs weekend (UTC)")):
        rows = []
        for (t, v), g in E.groupby(["type", col]):
            if len(g) >= 20:
                rows.append(dict(group=f"{t} / {v}", **bh.summ(g)))
        tabs.append(bh.md(rows, title))

    head = (f"# Signals backtest (LONG, 1H)\n\nCandle-events: {len(E)} | symbols: {E.inst.nunique()} | "
            f"{E.ts.min()} to {E.ts.max()}\n\n"
            "TP/SL sim: SL = 1.5 ATR, TP = 3 ATR, 24 bars, SL first when both hit. avgR in R units. "
            "Compare every row with Baseline. Events are correlated (same symbol/time). EARLY_2 omits the OB clause.\n")
    text = head + "\n" + "\n".join(tabs)
    open("backtest_signals.md", "w", encoding="utf-8").write(text)
    E.assign(ts_tehran=E.ts.dt.tz_convert("Asia/Tehran")).drop(columns=["ts"]).to_csv("signal_events.csv", index=False)
    print(text)


if __name__ == "__main__":
    main()
