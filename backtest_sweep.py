#!/usr/bin/env python3
"""
Backtest: "Sweep + reclaim" (liquidity sweep of a recent low, then close back above it), LONG only.
Data: OKX USDT perpetual swaps, 1H candles. Does NOT touch scanner.py or signals_log.csv.

Run:  python backtest_sweep.py [--top 80] [--candles 1000]
Out:  backtest_sweep.md (also printed)
"""
import sys, time
import numpy as np
import pandas as pd
import requests

BASE = "https://www.okx.com"
S = requests.Session()


def get(path, params, tries=4):
    for i in range(tries):
        try:
            r = S.get(BASE + path, params=params, timeout=15)
            if r.status_code == 200:
                j = r.json()
                if j.get("code") == "0":
                    return j["data"]
            time.sleep(1 + i)
        except Exception:
            time.sleep(1 + i)
    return []


def arg(name, default):
    if name in sys.argv:
        return type(default)(sys.argv[sys.argv.index(name) + 1])
    return default


def top_symbols(n):
    d = get("/api/v5/market/tickers", {"instType": "SWAP"})
    rows = [(x["instId"], float(x.get("volCcy24h") or 0) * float(x.get("last") or 0))
            for x in d if x["instId"].endswith("-USDT-SWAP")]
    rows.sort(key=lambda t: -t[1])
    return [r[0] for r in rows[:n]]


def candles(inst, total):
    out, after = [], None
    while len(out) < total:
        p = {"instId": inst, "bar": "1H", "limit": "100"}
        if after:
            p["after"] = after
        d = get("/api/v5/market/history-candles", p)
        if not d:
            break
        out += d
        after = d[-1][0]
        time.sleep(0.12)
    if not out:
        return None
    df = pd.DataFrame(out).iloc[:, :9]
    df.columns = ["ts", "o", "h", "l", "c", "vol", "volCcy", "volQuote", "confirm"]
    df = df[df["confirm"] == "1"].copy()
    for c in ["o", "h", "l", "c", "vol"]:
        df[c] = df[c].astype(float)
    df["ts"] = pd.to_datetime(df["ts"].astype(np.int64), unit="ms", utc=True)
    return df.sort_values("ts").reset_index(drop=True)


def rsi(c, n=14):
    d = c.diff()
    up = d.clip(lower=0).ewm(alpha=1 / n, adjust=False).mean()
    dn = (-d.clip(upper=0)).ewm(alpha=1 / n, adjust=False).mean()
    return 100 - 100 / (1 + up / dn.replace(0, np.nan))


def outcomes(df, i, entry):
    res = {}
    n = len(df)
    for h in (1, 4, 24):
        j = i + h
        res[f"r{h}"] = (df.c[j] / entry - 1) * 100 if j < n else np.nan
    if i + 4 < n:
        w = df.iloc[i + 1:i + 5]
        res["mfe4"] = (w.h.max() / entry - 1) * 100
        res["mae4"] = (w.l.min() / entry - 1) * 100
    else:
        res["mfe4"] = res["mae4"] = np.nan
    return res


def analyze(inst, df, lookback=24):
    df = df.copy()
    df["rsi"] = rsi(df.c)
    df["vma"] = df.vol.rolling(24).mean().shift(1)
    df["rvol"] = df.vol / df.vma
    rows = []
    n = len(df)
    for i in range(lookback + 30, n - 1):
        prev_low = df.l.iloc[i - lookback:i].min()      # swing low of previous 24 candles
        swept = df.l[i] < prev_low
        base = {"inst": inst, "ts": df.ts[i], "rsi": df.rsi[i], "rvol": df.rvol[i]}
        rng = df.h[i] - df.l[i]
        wick = (min(df.o[i], df.c[i]) - df.l[i]) / rng if rng > 0 else 0
        # A: sweep and close back above the swept level on the same candle
        if swept and df.c[i] > prev_low:
            r = dict(base, kind="A_same_candle_reclaim", wick=wick)
            r.update(outcomes(df, i, df.c[i]))
            rows.append(r)
        # B: sweep in one of previous 3 candles, this candle closes back above the level
        for k in (1, 2, 3):
            if i - k < lookback + 30:
                break
            pl = df.l.iloc[i - k - lookback:i - k].min()
            if df.l[i - k] < pl and df.c[i] > pl and not (df.l[i - k + 1:i + 1] < df.l[i - k]).any():
                if not (df.c.iloc[i - k:i] > pl).all():   # it had not reclaimed before
                    r = dict(base, kind="B_reclaim_within_3", wick=wick)
                    r.update(outcomes(df, i, df.c[i]))
                    rows.append(r)
                break
        # baseline: every candle
        r = dict(base, kind="BASELINE_all_candles", wick=wick)
        r.update(outcomes(df, i, df.c[i]))
        rows.append(r)
    return rows


def summ(g):
    d = {"n": len(g)}
    for h in ("r1", "r4", "r24"):
        x = g[h].dropna()
        d[f"win{h[1:]}h%"] = 100 * (x > 0).mean() if len(x) else np.nan
        d[f"avg{h[1:]}h"] = x.mean() if len(x) else np.nan
        d[f"med{h[1:]}h"] = x.median() if len(x) else np.nan
    d["MFE4_med"] = g.mfe4.median()
    d["MAE4_med"] = g.mae4.median()
    d["MAE4<-3%"] = 100 * (g.mae4.dropna() < -3).mean() if g.mae4.notna().any() else np.nan
    return d


def md(df, title):
    df = df.round(2)
    cols = ["group"] + [c for c in df.columns if c != "group"]
    out = [f"### {title}", "", "| " + " | ".join(cols) + " |", "|" + "|".join("---" for _ in cols) + "|"]
    for _, r in df.iterrows():
        out.append("| " + " | ".join(str(r[c]) for c in cols) + " |")
    return "\n".join(out) + "\n"


def main():
    top = arg("--top", 80)
    ncan = arg("--candles", 1000)
    syms = top_symbols(top)
    print(f"symbols: {len(syms)}")
    rows = []
    for k, s in enumerate(syms, 1):
        df = candles(s, ncan)
        if df is None or len(df) < 100:
            continue
        rows += analyze(s, df)
        if k % 10 == 0:
            print(f"{k}/{len(syms)} done", flush=True)
    R = pd.DataFrame(rows)
    if R.empty:
        print("no data (network blocked?)")
        return

    tabs = []
    t = pd.DataFrame([dict(group=k, **summ(g)) for k, g in R.groupby("kind")])
    tabs.append(md(t, "Sweep-reclaim vs baseline (all candles)"))

    A = R[R.kind != "BASELINE_all_candles"].copy()
    A["has_vol"] = np.where(A.rvol >= 1.5, "rvol>=1.5", "rvol<1.5")
    A["rsi_zone"] = np.where(A.rsi < 40, "rsi<40", np.where(A.rsi < 55, "rsi40-55", "rsi>=55"))
    A["wick_zone"] = np.where(A.wick >= 0.5, "long lower wick", "short wick")
    for col, title in (("has_vol", "By volume"), ("rsi_zone", "By RSI"), ("wick_zone", "By lower wick")):
        rows2 = []
        for (kind, v), g in A.groupby(["kind", col]):
            rows2.append(dict(group=f"{kind} / {v}", **summ(g)))
        tabs.append(md(pd.DataFrame(rows2), title))

    # unique entries (de-dup consecutive hours per symbol) to reduce correlation
    A2 = A.sort_values(["inst", "ts"])
    keep = A2.groupby(["inst", "kind"])["ts"].diff().dt.total_seconds().fillna(1e9) > 6 * 3600
    t3 = pd.DataFrame([dict(group=k, **summ(g)) for k, g in A2[keep].groupby("kind")])
    tabs.append(md(t3, "De-duplicated (min 6h between signals per symbol)"))

    head = (f"# Sweep + reclaim backtest (LONG)\n\nSymbols: {R.inst.nunique()} | "
            f"period: {R.ts.min()} to {R.ts.max()}\n\n"
            "Returns in %, measured from the signal candle close. win = return > 0. "
            "Compare every row against BASELINE (all candles) because the market drift "
            "over the sample is part of any result. Overlapping signals are correlated.\n")
    text = head + "\n" + "\n".join(tabs)
    open("backtest_sweep.md", "w", encoding="utf-8").write(text)
    print(text)


if __name__ == "__main__":
    main()
