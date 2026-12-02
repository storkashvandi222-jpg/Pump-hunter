#!/usr/bin/env python3
"""
HUNTER backtest split by "liquidity sweep before the signal" (from the price-action notebook idea).
Same HUNTER rules as backtest_hunter.py; each event is tagged with whether a sweep + reclaim of a
recent low happened in the 1..5 or 6..10 bars before the signal. Also reports 72h (3-day) returns,
because HUNTER is meant as a multi-day signal. Read-only: does NOT touch scanner.py or signals_log.csv.

Run:  python backtest_hunter_sweep.py [--top 150] [--candles 1500] [--inst SWAP|SPOT|BOTH]
Out:  backtest_hunter_sweep.md, hunter_sweep_events.csv
"""
import sys, time
import numpy as np
import pandas as pd
import requests

BASE = "https://www.okx.com"
S = requests.Session()

# ---- HUNTER parameters (same defaults as the indicator) ----
SUPPORT_LEN = 30
VOL_MULT = 2.5
BODY_ATR = 1.5
MAX_DIST = 5.0
SQZ_BARS = 10
RANGE_LEN = 10
MAX_RISE = 10.0
CLOSE_POS = 0.70
COOLDOWN = 12
SL_MULT = 1.5
RR = 2.0
HORIZON = 24          # bars for TP/SL simulation


def arg(name, default):
    if name in sys.argv:
        return type(default)(sys.argv[sys.argv.index(name) + 1])
    return default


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


def top_symbols(inst_type, n):
    d = get("/api/v5/market/tickers", {"instType": inst_type})
    rows = []
    for x in d:
        iid = x["instId"]
        if not iid.endswith("-USDT-SWAP" if inst_type == "SWAP" else "-USDT"):
            continue
        try:
            if inst_type == "SWAP":
                usd = float(x.get("volCcy24h") or 0) * float(x.get("last") or 0)
            else:
                usd = float(x.get("volCcy24h") or 0)   # quote (USDT) volume on spot
        except Exception:
            usd = 0
        rows.append((iid, usd))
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
    return df.sort_values("ts").drop_duplicates("ts").reset_index(drop=True)


def rma_atr(h, l, c, n=14):
    pc = np.r_[np.nan, c[:-1]]
    tr = np.maximum.reduce([h - l, np.abs(h - pc), np.abs(l - pc)])
    tr[0] = h[0] - l[0]
    atr = np.full(len(c), np.nan)
    if len(c) >= n:
        atr[n - 1] = tr[:n].mean()
        for i in range(n, len(c)):
            atr[i] = (atr[i - 1] * (n - 1) + tr[i]) / n
    return atr


def ema(x, n):
    return pd.Series(x).ewm(span=n, adjust=False).mean().to_numpy()


def find_signals(df):
    o, h, l, c, v = (df[k].to_numpy() for k in ["o", "h", "l", "c", "vol"])
    n = len(df)
    atr = rma_atr(h, l, c)
    s = pd.Series
    atr_avg = s(atr).rolling(20).mean().to_numpy()
    basis = s(c).rolling(20).mean().to_numpy()
    sd = s(c).rolling(20).std(ddof=0).to_numpy()
    bbw = np.where(basis != 0, (sd * 2 * 2) / basis, 0.0)
    bbw_avg = s(bbw).rolling(20).mean().to_numpy()
    comp = (atr < atr_avg * 0.95) | (bbw < bbw_avg * 0.85)
    comp = np.nan_to_num(comp.astype(float)).astype(bool)

    vol_ma = s(v).rolling(20).mean().to_numpy()
    vol_ratio = np.where(vol_ma > 0, v / vol_ma, 0.0)
    blue = s(l).rolling(SUPPORT_LEN).min().to_numpy()
    dist = (c - blue) / blue * 100
    ema200 = ema(c, 200)
    hh_prev = s(h).rolling(RANGE_LEN).max().shift(1).to_numpy()
    low24_prev = s(l).rolling(24).min().shift(1).to_numpy()
    rng = np.maximum(h - l, 1e-12)
    cpos = (c - l) / rng

    # BOS from confirmed pivot highs (5 left / 5 right)
    last_high = np.full(n, np.nan)
    cur = np.nan
    for t in range(n):
        p = t - 5
        if p >= 5:
            if h[p] > h[p - 5:p].max() and h[p] >= h[p + 1:p + 6].max():
                cur = h[p]
        last_high[t] = cur
    bos = np.zeros(n, bool)
    for t in range(1, n):
        if not np.isnan(last_high[t]):
            bos[t] = c[t] > last_high[t] and c[t - 1] <= last_high[t]

    # bars since compression (compression of the PREVIOUS bar counts as 0)
    bsq = np.full(n, np.nan)
    last_c = None
    for t in range(n):
        if t >= 1 and comp[t - 1]:
            last_c = t - 1
        if last_c is not None:
            bsq[t] = t - 1 - last_c
    # liquidity sweep + reclaim: a bar whose low broke the lowest low of the prior 20 bars
    # (excluding the 3 bars before it) and whose close came back above that level
    ref_low = s(l).rolling(20).min().shift(4).to_numpy()
    swept = np.zeros(n, bool)
    for j in range(25, n):
        if not np.isnan(ref_low[j]):
            swept[j] = (l[j] < ref_low[j]) and (c[j] > ref_low[j])
    sweep_age = np.full(n, 999)
    last_sw = None
    for t in range(n):
        if t >= 1 and swept[t - 1]:
            last_sw = t - 1
        if last_sw is not None:
            sweep_age[t] = t - last_sw      # 1 = sweep happened on the bar right before the signal
    sig = []
    last_sig = -10**9
    for t in range(60, n - 1):
        if t - last_sig < COOLDOWN:
            continue
        if np.isnan(atr[t - 1]) or np.isnan(blue[t]) or np.isnan(low24_prev[t]) or np.isnan(hh_prev[t]):
            continue
        sq_ok = (not np.isnan(bsq[t])) and bsq[t] < SQZ_BARS
        near = dist[t] <= MAX_DIST
        expl = (c[t] - o[t]) >= atr[t - 1] * BODY_ATR and cpos[t] >= CLOSE_POS
        volok = vol_ratio[t] >= VOL_MULT
        struct = bos[t] or (c[t] > hh_prev[t])
        rise = ((c[t - 1] - low24_prev[t]) / low24_prev[t] * 100) if low24_prev[t] > 0 else 0
        if sq_ok and near and expl and volok and struct and rise <= MAX_RISE:
            last_sig = t
            sig.append(t)
    return sig, atr, ema200, vol_ratio, dist, sweep_age


def sim(df, t, atr_t):
    """Forward results from the close of bar t."""
    h, l, c = df.h.to_numpy(), df.l.to_numpy(), df.c.to_numpy()
    n = len(df)
    e = c[t]
    risk = atr_t * SL_MULT
    sl, tp = e - risk, e + risk * RR
    res = {}
    for k in (1, 4, 24, 72):
        res[f"r{k}"] = (c[t + k] / e - 1) * 100 if t + k < n else np.nan
    end = min(n - 1, t + HORIZON)
    outcome = "open"
    r_mult = np.nan
    if t + HORIZON <= n - 1:
        outcome = "timeout"
        r_mult = (c[end] - e) / risk
        for j in range(t + 1, end + 1):
            hit_sl = l[j] <= sl
            hit_tp = h[j] >= tp
            if hit_sl:                    # conservative: SL first if both in the same bar
                outcome, r_mult = "SL", -1.0
                break
            if hit_tp:
                outcome, r_mult = "TP", RR
                break
    res["outcome"], res["R"] = outcome, r_mult
    if t + 4 < n:
        res["mfe4"] = (h[t + 1:t + 5].max() / e - 1) * 100
        res["mae4"] = (l[t + 1:t + 5].min() / e - 1) * 100
    else:
        res["mfe4"] = res["mae4"] = np.nan
    return res


def summ(g):
    d = {"n": len(g), "symbols": g["inst"].nunique() if "inst" in g else np.nan}
    for k in ("r1", "r4", "r24", "r72"):
        x = g[k].dropna()
        d[f"win{k[1:]}h%"] = 100 * (x > 0).mean() if len(x) else np.nan
        d[f"avg{k[1:]}h"] = x.mean() if len(x) else np.nan
        d[f"med{k[1:]}h"] = x.median() if len(x) else np.nan
    if "outcome" in g:
        done = g[g.outcome.isin(["TP", "SL", "timeout"])]
        d["nTPSL"] = len(done)
        d["TP%"] = 100 * (done.outcome == "TP").mean() if len(done) else np.nan
        d["SL%"] = 100 * (done.outcome == "SL").mean() if len(done) else np.nan
        d["avgR"] = done.R.mean() if len(done) else np.nan
    d["MAE4_med"] = g.mae4.median()
    d["MAE4<-3%"] = 100 * (g.mae4.dropna() < -3).mean() if g.mae4.notna().any() else np.nan
    return d


def md(rows, title):
    d = pd.DataFrame(rows).round(2)
    cols = list(d.columns)
    out = [f"### {title}", "", "| " + " | ".join(cols) + " |", "|" + "|".join("---" for _ in cols) + "|"]
    for _, r in d.iterrows():
        out.append("| " + " | ".join("" if (isinstance(v, float) and np.isnan(v)) else str(v) for v in r.values) + " |")
    return "\n".join(out) + "\n"


def run(inst_type, top, ncan):
    syms = top_symbols(inst_type, top)
    print(f"{inst_type}: {len(syms)} symbols", flush=True)
    events, base = [], []
    for k, s_ in enumerate(syms, 1):
        df = candles(s_, ncan)
        if df is None or len(df) < 200:
            continue
        sig, atr, ema200, vr, dist, swa = find_signals(df)
        for t in sig:
            r = sim(df, t, atr[t])
            r.update(inst=s_, type=inst_type, ts=df.ts[t], price=df.c[t], rvol=vr[t],
                     dist=dist[t], htf_bull=bool(df.c[t] > ema200[t]), sweep_age=int(swa[t]))
            events.append(r)
        # baseline sample: every 6th candle
        for t in range(60, len(df) - 25, 6):
            r = sim(df, t, atr[t] if not np.isnan(atr[t]) else df.c[t] * 0.01)
            r.update(inst=s_, type=inst_type)
            base.append(r)
        if k % 10 == 0:
            print(f"  {k}/{len(syms)}", flush=True)
    return pd.DataFrame(events), pd.DataFrame(base)


def main():
    top = arg("--top", 150)
    ncan = arg("--candles", 1500)
    which = arg("--inst", "SWAP").upper()
    types = ["SWAP", "SPOT"] if which == "BOTH" else [which]
    E, B = [], []
    for t in types:
        e, b = run(t, top, ncan)
        E.append(e)
        B.append(b)
    E = pd.concat(E, ignore_index=True)
    B = pd.concat(B, ignore_index=True)
    if E.empty:
        print("no events / no data")
        return
    E["weekend_utc"] = np.where(E.ts.dt.weekday >= 5, "weekend", "weekday")
    E["rvol_bin"] = pd.cut(E.rvol, [0, 5, 10, 1e9], labels=["2.5-5x", "5-10x", ">=10x"]).astype(str)
    E["htf"] = np.where(E.htf_bull, "HTF bull (close>EMA200)", "HTF bear")
    E["sweep"] = np.select([E.sweep_age <= 5, E.sweep_age <= 10],
                           ["sweep 1-5 bars before", "sweep 6-10 bars before"], "no sweep in last 10")

    tabs = []
    rows = [dict(group="BASELINE (all candles sample)", **summ(B))]
    for t in types:
        rows.append(dict(group=f"BASELINE {t}", **summ(B[B.type == t])))
        rows.append(dict(group=f"HUNTER {t}", **summ(E[E.type == t])))
    rows.append(dict(group="HUNTER all", **summ(E)))
    tabs.append(md(rows, "HUNTER vs baseline"))
    for col, title in (("sweep", "By liquidity sweep before signal"), ("htf", "By HTF"), ("rvol_bin", "By volume spike"), ("weekend_utc", "Weekday vs weekend (UTC)")):
        rows = []
        for (t, v), g in E.groupby(["type", col]):
            rows.append(dict(group=f"{t} / {v}", **summ(g)))
        tabs.append(md(rows, title))

    head = (f"# HUNTER x liquidity sweep backtest (LONG, 1H)\n\nEvents: {len(E)} | symbols: {E.inst.nunique()} | "
            f"{E.ts.min()} to {E.ts.max()}\n\n"
            f"TP/SL simulation: SL = entry - {SL_MULT} ATR, TP = entry + {SL_MULT * RR} ATR (R:R {RR}), "
            f"{HORIZON} bars, SL assumed first if both touched in one bar. avgR in R units. "
            "Compare every row with BASELINE; events are correlated.\n")
    text = head + "\n" + "\n".join(tabs)
    open("backtest_hunter_sweep.md", "w", encoding="utf-8").write(text)
    E.assign(ts_tehran=E.ts.dt.tz_convert("Asia/Tehran")).drop(columns=["ts"]).sort_values(
        "ts_tehran").to_csv("hunter_sweep_events.csv", index=False)
    print(text)
    print("\nLast 25 events (Tehran time, candle OPEN time + 1h = close):")
    last = E.sort_values("ts").tail(25)
    for _, r in last.iterrows():
        print(r.type, r.inst, r.ts.tz_convert("Asia/Tehran").strftime("%m-%d %H:%M"),
              f"price={r.price:.6g}", f"rvol={r.rvol:.1f}", f"r4h={r.r4}")


if __name__ == "__main__":
    main()
