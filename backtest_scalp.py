"""Backtest of the SHORT signal and the LONG events, using the functions of short_scalp_dir.py itself.

Reads public OKX data only. Sends nothing to Telegram and never touches the live logs.
Output: bt_long.csv.gz, bt_short.csv.gz, bt_summary.txt
"""
import os
os.environ["SCALP_STOCKS"] = "0"
os.environ.setdefault("OMP_NUM_THREADS", "1")

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from multiprocessing import Pool

import numpy as np
import pandas as pd

import short_scalp_dir as m

DAYS = int(os.getenv("BT_DAYS", "60"))
TOP_N = int(os.getenv("BT_TOP_N", "0"))  # 0 = all coins
H1, M15 = m.H1, m.M15
WINDOW = 299      # closed 1H candles the live scanner sees (limit 300, one still forming)
BOX_HISTORY = 1440
FEE = 0.1         # percent, round trip (used in the summary only)

log = logging.getLogger("bt")
_lock, _next = threading.Lock(), [0.0]


def throttled_get(path, params):
    """Stay under the OKX public limit of the history endpoint (20 requests / 2 s)."""
    with _lock:
        wait = _next[0] - time.time()
        if wait > 0:
            time.sleep(wait)
        _next[0] = time.time() + 0.12
    return m.get(path, params)


def to_frame(rows):
    rows = [r for r in rows if len(r) >= 9 and r[8] == "1"]
    if not rows:
        return None
    df = pd.DataFrame([[int(r[0]), *map(float, r[1:6]), float(r[7])] for r in rows],
                      columns=["ts", "open", "high", "low", "close", "vol", "quote"])
    return df.sort_values("ts").drop_duplicates("ts").reset_index(drop=True)


def history(symbol, need):
    """Newest `need` closed 1H candles."""
    rows, after = [], None
    while len(rows) < need:
        params = {"instId": symbol, "bar": "1H", "limit": "300"}
        if after:
            params["after"] = after
        page = throttled_get("/api/v5/market/history-candles", params)
        if not page:
            break
        rows += page
        after = page[-1][0]
    return to_frame(rows)


def outcomes(d, i, side):
    """Results in percent of the signal price. side=+1 long, -1 short (r values stay raw price change)."""
    price, out = float(d["close"].iat[i]), {}
    for name, n in (("1h", 1), ("4h", 4), ("24h", 24)):
        if i + n >= len(d):
            continue
        win = d.iloc[i + 1:i + n + 1]
        out["r" + name] = round((win["close"].iat[-1] / price - 1) * 100, 3)
        if name != "1h":
            up = (win["high"].max() / price - 1) * 100
            down = (1 - win["low"].min() / price) * 100
            out["mfe_" + name] = round(max(0.0, up if side > 0 else down), 3)  # best move for the trade
            out["mae_" + name] = round(max(0.0, down if side > 0 else up), 3)  # worst move against it
    return out


DATA, START = {}, 0


def run_coin(sym):
    """All signals and events of one coin. Every calculation sees only candles up to that hour."""
    d = DATA[sym]
    longs, shorts, breadth = [], [], []
    turnover = d["quote"].rolling(24, min_periods=1).sum().to_numpy()
    ts = d["ts"].to_numpy()
    base = d[["ts", "open", "high", "low", "close", "vol"]]
    for i in range(int(np.searchsorted(ts, START)), len(d)):
        window = base.iloc[max(0, i - WINDOW + 1):i + 1].reset_index(drop=True)
        if len(window) < 30:
            continue
        candle_ts = int(ts[i])
        breadth.append((candle_ts, int(window["close"].iat[-1] > window["open"].iat[-1])))
        full = base.iloc[max(0, i - BOX_HISTORY + 1):i + 1]
        m.long_history = lambda s, pages=5: full.reset_index(drop=True)  # past candles only
        try:
            m.LONG_EVENTS.clear()
            m.long_check(sym, window, float(turnover[i]))
            for ev in m.LONG_EVENTS:
                row = m.long_features(ev)
                row.update(candle_ts=candle_ts, **outcomes(d, i, +1))
                longs.append(row)
            sig = m.short_scalp_signal(window)
            if sig:
                price = float(window["close"].iat[-1])
                ev = {"symbol": sym, "d": window, "turnover": float(turnover[i]),
                      "ichi_bull": 0, "arrow_w3": 0, "arrow_w4": 0}
                feats = m.long_features(ev)  # same coin features as the long side
                row = {k: feats.get(k, "") for k in (
                    "symbol", "signal_price", "turnover_24h", "higher_low", "range48_pos", "atr_pct", "rvol",
                    "rsi", "chg_4h", "chg_24h", "chg_7d", "ema50_1h_pct", "ema200_1h_pct", "trend4h_up",
                    "listing_age_days")}
                bear, bull = m.structure_boxes(full.reset_index(drop=True))
                res, sup = m.nearest_zone(bear, price, True), m.nearest_zone(bull, price, False)
                row.update(candle_ts=candle_ts, body_atr=round(sig["body_atr"], 3),
                           close_pos=round(sig["close_pos"], 3), prev_body_atr=round(sig["prev_body_atr"], 3),
                           arrow_w4=int(m.red_arrow(window, mult=4.0)),
                           res_dist_pct=m.pct_to(res[0], price) if res else "",
                           sup_dist_pct=m.pct_to(sup[1], price) if sup else "",
                           **outcomes(d, i, -1))
                shorts.append(row)
        except Exception as exc:
            log.warning("%s %s: %s", sym, candle_ts, exc)
    return longs, shorts, breadth


def add_15m(row):
    """r15m and the 15-minute path of the first 4 hours of a short (needed for exit / stop tests)."""
    entry = int(row["candle_ts"]) + H1
    page = throttled_get("/api/v5/market/history-candles",
                         {"instId": row["symbol"], "bar": "15m", "after": str(entry + 4 * H1), "limit": "16"})
    d = to_frame(page)
    if d is None:
        return
    d = d[d["ts"] >= entry]
    if not len(d) or int(d["ts"].iat[0]) != entry:
        return
    price = float(row["signal_price"])
    pct = lambda v: round((float(v) / price - 1) * 100, 3)
    row["r15m"] = pct(d["close"].iat[0])
    row["path_4h"] = "|".join(f"{pct(b.high)}/{pct(b.low)}/{pct(b.close)}" for b in d.itertuples())


def table(df, side, name):
    v = df.dropna(subset=["r4h"]) if "r4h" in df else df.iloc[0:0]
    if v.empty:
        return f"{name:28s} n=0"
    pnl = side * v["r4h"] - FEE
    return f"{name:28s} n={len(v):6d}  win={(pnl > 0).mean() * 100:5.1f}%  mean={pnl.mean():6.2f}%  median={pnl.median():6.2f}%"


def summary(lg, sh):
    lines = [f"BACKTEST {DAYS} days | 4h result after {FEE}% fee"]
    for side, df, title in ((-1, sh, "SHORT"), (1, lg, "LONG")):
        if df.empty:
            lines.append(f"\n== {title}: nothing found")
            continue
        month = pd.to_datetime(df["candle_ts"], unit="ms").dt.strftime("%Y-%m")
        groups = {"all": df.index == df.index}
        if title == "LONG":
            arrow = (df["ichi_bull"] == 0) & ((df["arrow_w3"] == 1) | (df["arrow_w4"] == 1))
            num = lambda c: pd.to_numeric(df[c], errors="coerce")
            groups.update({
                "A ichi+big body+volume": (df["ichi_bull"] == 1) & (num("body_atr") >= 1) & (num("rvol") >= 2),
                "B arrow+higher low": arrow & (df["higher_low"] == 1),
                "C good": df["good"] == 1,
                "D arrow+close near low": arrow & (num("close_pos") <= 0.12),
            })
        for gname, mask in groups.items():
            lines.append(f"\n== {title} {gname}")
            lines.append(table(df[mask], side, "total"))
            for mm in sorted(month.unique()):
                lines.append(table(df[mask & (month == mm)], side, mm))
    return "\n".join(lines)


def main():
    global START
    now = int(time.time() * 1000)
    START = now // H1 * H1 - DAYS * 24 * H1
    m.STOCKS_ENABLED = False
    coins = m.universe()
    coins = coins[:TOP_N or None]
    log.info("coins=%s days=%s", len(coins), DAYS)
    need = DAYS * 24 + BOX_HISTORY

    def load(item):
        return item[0], history(item[0], need)

    with ThreadPoolExecutor(max_workers=8) as pool:
        for n, (sym, d) in enumerate(pool.map(load, coins), 1):
            if d is not None:
                DATA[sym] = d
            if n % 25 == 0:
                log.info("downloaded %s/%s", n, len(coins))

    longs, shorts, breadth = [], [], []
    with Pool(os.cpu_count()) as pool:  # fork: workers inherit DATA
        for n, (a, b, c) in enumerate(pool.imap_unordered(run_coin, list(DATA)), 1):
            longs += a
            shorts += b
            breadth += c
            if n % 10 == 0:
                log.info("tested %s/%s | long=%s short=%s", n, len(DATA), len(longs), len(shorts))

    log.info("15m candles for %s shorts", len(shorts))
    with ThreadPoolExecutor(max_workers=5) as pool:
        list(pool.map(add_15m, shorts))

    # market context of each hour
    context = pd.DataFrame(breadth, columns=["candle_ts", "up"]).groupby("candle_ts")["up"].mean().mul(100).round(1)
    context = context.rename("market_up_pct").to_frame()
    btc = DATA.get("BTC-USDT-SWAP")
    if btc is None:
        btc = history("BTC-USDT-SWAP", need)
    if btc is not None:
        c = btc.set_index("ts")["close"]
        context = context.join(((c / c.shift(4) - 1) * 100).round(3).rename("btc_chg_4h"))
        context = context.join(((c / c.shift(24) - 1) * 100).round(3).rename("btc_chg_24h"))

    out = {}
    for name, rows in (("long", longs), ("short", shorts)):
        df = pd.DataFrame(rows)
        if not df.empty:
            df = df.join(context, on="candle_ts").sort_values(["candle_ts", "symbol"]).reset_index(drop=True)
            df.insert(0, "time_utc", pd.to_datetime(df["candle_ts"] + H1, unit="ms").dt.strftime("%Y-%m-%d %H:%M"))
        df.to_csv(f"bt_{name}.csv.gz", index=False)
        out[name] = df
    text = summary(out["long"], out["short"])
    with open("bt_summary.txt", "w") as fh:
        fh.write(text + "\n")
    print(text)
    if out["long"].empty and out["short"].empty:
        raise SystemExit("no data: check the log above")


if __name__ == "__main__":
    main()
