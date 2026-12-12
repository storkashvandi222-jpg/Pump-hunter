#!/usr/bin/env python3
"""
OKX HUNTER + FAKE BREAKOUT - BACKTEST (research only, separate from the live scanner)

It replays the SAME scanner.py (all detectors, plans, research columns) hour by hour over OKX history and
simulates each signal's outcome with the SAME analytics code (12h / 24h horizons, entry models, SL/TP variants).
It never sends Telegram, never touches signals_log.csv / signal_analytics.csv and writes only into its own folders.

Usage (GitHub Actions runs these three steps, see backtest.yml):
  python backtest.py prepare --top 100 --days 90 --plan bt_plan.json
  python backtest.py shard   --plan bt_plan.json --index 0 --of 8 --out bt_shards
  python backtest.py merge   --shards bt_shards --out backtest_out

Known differences from live (documented in the output):
  * BTC regime is computed from indicators over the full BTC history (point-in-time, EMAs are causal) - tiny numeric differences.
  * No derivatives / spot / money-flow context (open interest, funding, spot_rvol, money_flow_status stay empty).
  * 24h turnover / change are rebuilt from the last 24 hourly candles.
  * The coin list is today's top-volume list (survivorship bias): coins that died during the period are missing.
  * No execution lag, slippage or fees.
"""
import os, sys, json, time, argparse, logging

os.environ.setdefault("TELEGRAM_BOT_TOKEN", "")
os.environ.setdefault("TELEGRAM_CHAT_ID", "")
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.getcwd())

import numpy as np
import pandas as pd
import scanner as S


def fast_rma(series, length):
    """Same result as scanner.rma (Wilder smoothing) but on numpy arrays; used only by the backtest."""
    source = pd.Series(series, index=series.index, dtype=float)
    out = np.full(len(source), np.nan)
    seed = source.rolling(length, min_periods=length).mean().to_numpy()
    valid = np.flatnonzero(~np.isnan(seed))
    if len(valid) == 0: return pd.Series(out, index=source.index, dtype=float)
    first = int(valid[0]); out[first] = seed[first]
    src = source.to_numpy(dtype=float); prev = out[first]
    for i in range(first + 1, len(src)):
        cur = src[i]
        if not np.isfinite(prev): continue
        prev = prev if not np.isfinite(cur) else prev + (cur - prev) / length
        out[i] = prev
    return pd.Series(out, index=source.index, dtype=float)


S.rma = fast_rma                       # identical result, ~10x faster (backtest only)
logger = logging.getLogger("BACKTEST")
H1, H4, D1 = S.TF_MS["1H"], S.TF_MS["4H"], S.TF_MS["1D"]
SYNTH = os.getenv("BT_SYNTH", "0") == "1"      # offline test mode: synthetic candles, no network

HISTORY_URL = f"{S.OKX_BASE}/api/v5/market/history-candles"
WARM_1H, WARM_4H, WARM_1D = 300, 300, 130
FORWARD_H = S.ANALYTICS_TRACK_H                # bars needed after a signal to finish its 24h tracking


# ---------------------------------------------------------------- data
def _parse(rows):
    out = []
    for row in rows:
        if len(row) < 9 or str(row[8]) != "1": continue
        ts = int(S.safe_float(row[0]))
        if ts <= 0: continue
        out.append({"timestamp": ts, "open": S.safe_float(row[1]), "high": S.safe_float(row[2]), "low": S.safe_float(row[3]),
                    "close": S.safe_float(row[4]), "volume": S.safe_float(row[5])})
    return out


def fetch_history(inst_id, tf, need_bars, end_ms):
    """Closed candles of `tf` ending at or before end_ms, newest `need_bars` of them (paged backwards)."""
    if SYNTH: return _synth(inst_id, tf, need_bars, end_ms)
    dur = S.TF_MS[tf]; bar = S.OKX_BAR.get(tf, tf)
    got, after = {}, str(end_ms + 1)
    for _ in range(400):
        data = S.get_json(HISTORY_URL, {"instId": inst_id, "bar": bar, "limit": "100", "after": after})
        rows = S.rows_from_response(data) if data else []
        if not rows: break
        for c in _parse(rows):
            if c["timestamp"] + dur <= end_ms + 1: got[c["timestamp"]] = c
        after = str(min(int(S.safe_float(r[0])) for r in rows))
        if len(got) >= need_bars: break
        time.sleep(0.11)
    if not got: return None
    df = pd.DataFrame(sorted(got.values(), key=lambda c: c["timestamp"])).tail(need_bars).reset_index(drop=True)
    return df


def _synth(inst_id, tf, need_bars, end_ms):
    dur = S.TF_MS[tf]; seed = (abs(hash(inst_id)) % 10_000) + {"1H": 1, "4H": 2, "1D": 3}[tf]
    r = np.random.RandomState(seed); n = int(need_bars)
    base = 100.0
    if tf == "1H":
        ret = r.normal(0, 0.007, n)
        for k in r.choice(np.arange(250, n - 30), size=max(3, n // 120), replace=False):   # squeezes followed by pushes
            ret[k - 12:k] *= 0.15; ret[k] = abs(ret[k]) + 0.045
    else:
        ret = r.normal(0, 0.012 if tf == "4H" else 0.03, n)
    c = base * np.exp(np.cumsum(ret)); o = np.r_[base, c[:-1]]
    vol = r.uniform(500, 1500, n)
    if tf == "1H": vol[np.abs(ret) > 0.03] *= 4
    ts = end_ms - dur * np.arange(n, 0, -1)
    return pd.DataFrame({"timestamp": ts.astype(np.int64), "open": o, "high": np.maximum(o, c) * (1 + r.uniform(0, 0.004, n)),
                         "low": np.minimum(o, c) * (1 - r.uniform(0, 0.004, n)), "close": c, "volume": vol})


def end_of_last_closed_hour():
    return (S.utc_now_ms() // H1) * H1


def need_bars(days):
    return (days * 24 + FORWARD_H + WARM_1H, days * 6 + FORWARD_H // 4 + WARM_4H, days + 3 + WARM_1D)


# ---------------------------------------------------------------- BTC point-in-time context
class BtcTimeline:
    def __init__(self, end_ms, days):
        n1, n4, nd = need_bars(days)
        a, b, c = fetch_history("BTC-USDT-SWAP", "1H", n1, end_ms), fetch_history("BTC-USDT-SWAP", "4H", n4, end_ms), fetch_history("BTC-USDT-SWAP", "1D", nd, end_ms)
        if a is None or b is None or c is None: raise RuntimeError("BTC history unavailable")
        self.a, self.b, self.c = S.add_indicators(a), S.add_indicators(b), S.add_indicators(c)
        self.ts1 = self.a["timestamp"].to_numpy(); self.close_series = pd.Series(self.a["close"].to_numpy(), index=self.ts1)
        self.bull1 = (self.a["close"] > self.a["ema50"]).to_numpy()
        self.close4 = self.b["timestamp"].to_numpy() + H4; self.bull4 = (self.b["close"] > self.b["ema50"]).to_numpy()
        self.closed = self.c["timestamp"].to_numpy() + D1; self.bull1d = (self.c["close"] > self.c["ema50"]).to_numpy()

    def at(self, candle_ts):
        close_t = candle_ts + H1
        k1 = np.searchsorted(self.ts1, candle_ts, side="right") - 1
        k4 = np.searchsorted(self.close4, close_t, side="right") - 1
        kd = np.searchsorted(self.closed, close_t, side="right") - 1
        if k1 < 205 or k4 < 205 or kd < 55: return S.unavailable_btc_context()
        b1, b4, bd = bool(self.bull1[k1]), bool(self.bull4[k4]), bool(self.bull1d[kd])
        score = int(b1) + int(b4) + int(bd)
        regime = {3: "BULLISH", 2: "MIXED-BULLISH", 1: "WEAK", 0: "BEARISH"}[score]
        return {"score": score, "regime": regime, "bull_1h": b1, "bull_4h": b4, "bull_1d": bd, "close_series": self.close_series.iloc[:k1 + 1]}


# ---------------------------------------------------------------- shard
def run_symbol(symbol, btc_tl, end_ms, days, breadth_rows):
    n1, n4, nd = need_bars(days)
    d1, d4, dd = fetch_history(symbol, "1H", n1, end_ms), fetch_history(symbol, "4H", n4, end_ms), fetch_history(symbol, "1D", nd, end_ms)
    if d1 is None or d4 is None or dd is None or len(d1) < 260:
        logger.warning("NO DATA | %s", symbol); return 0, 0
    ts1 = d1["timestamp"].to_numpy(); close4 = d4["timestamp"].to_numpy() + H4; closed = dd["timestamp"].to_numpy() + D1
    first_signal_ts = int(ts1[-1]) - (days * 24 + FORWARD_H) * H1            # replay window: last `days` days, minus bars still needed for 24h tracking
    last_i = len(d1) - 1 - FORWARD_H
    analyzed = signals = 0
    for i in range(220, last_i + 1):
        ts = int(ts1[i])
        if ts < first_signal_ts: continue
        s1 = d1.iloc[max(0, i - S.OHLC_LIMIT + 1): i + 1].reset_index(drop=True)
        k4 = int(np.searchsorted(close4, ts + H1, side="right")); kd = int(np.searchsorted(closed, ts + H1, side="right"))
        s4 = d4.iloc[max(0, k4 - S.OHLC_LIMIT): k4].reset_index(drop=True); sd = dd.iloc[max(0, kd - S.DAILY_LIMIT): kd].reset_index(drop=True)
        if len(s4) < 205 or len(sd) < S.MIN_AGE_DAYS: continue
        btc = btc_tl.at(ts)
        try: result = S.analyze_signal(s1, s4, sd, btc)
        except Exception as exc:
            logger.warning("ANALYZE ERROR | %s | %s | %s", symbol, ts, exc); continue
        if result is None: continue
        analyzed += 1
        breadth_rows.append((symbol, ts, int(bool(result.get("above_ema20_1h", False)))))
        if not result["signals"]: continue
        last24 = s1.iloc[-24:]
        result["change_24h"] = float((s1["close"].iloc[-1] / s1["close"].iloc[-24] - 1) * 100) if len(s1) >= 24 else 0.0
        result["volume_24h"] = float((last24["volume"] * last24["close"]).sum())
        result["candle_close_ms"] = int(result["candle_ts"]) + H1
        result["money_flow_status"] = ""
        for sname in result["signals"]:
            plan = result["plans"][sname]
            r = dict(result); r["signals"] = [sname]
            r["stop_loss"], r["target_1"], r["target_2"] = plan["stop"], plan["tp1"], plan["tp2"]
            r["new_setups"] = {k: v for k, v in (result.get("new_setups") or {}).items() if k == sname}
            r["strength"] = S.calculate_signal_strength(r)
            S.analytics_record(symbol, r, sname); signals += 1
    return analyzed, signals, d1


def cmd_shard(args):
    plan = json.load(open(args.plan)); end_ms = int(plan["end_ms"]); days = int(plan["days"])
    mine = plan["symbols"][args.index::args.of]
    os.makedirs(args.out, exist_ok=True)
    S.ANALYTICS_FILE = os.path.join(args.out, f"_unused_{args.index}.csv")        # never read: the history base must stay empty
    S.ANALYTICS_QUEUE.clear()
    btc_tl = BtcTimeline(end_ms, days)
    breadth_rows, candles = [], {}
    t0 = time.time()
    for n, sym in enumerate(mine, 1):
        res = run_symbol(sym, btc_tl, end_ms, days, breadth_rows)
        if len(res) == 3: candles[sym] = res[2]
        logger.info("SYMBOL %s/%s | %s | analyzed=%s signals=%s | %.0fs", n, len(mine), sym, res[0], res[1], time.time() - t0)
    queue = list(S.ANALYTICS_QUEUE)
    frame = pd.DataFrame(queue, columns=S.ANALYTICS_COLUMNS).astype(object) if queue else pd.DataFrame(columns=S.ANALYTICS_COLUMNS, dtype=object)
    ref_now = end_ms
    for idx, row in frame.iterrows():
        try: S._analytics_update_row(frame, idx, row, candles[str(row["symbol"])], ref_now)
        except Exception as exc: logger.warning("OUTCOME ERROR | %s | %s", row["signal_id"], exc)
    frame.to_csv(os.path.join(args.out, f"shard_{args.index}.csv"), index=False)
    pd.DataFrame(breadth_rows, columns=["symbol", "candle_ts", "above_ema20_1h"]).to_csv(os.path.join(args.out, f"breadth_{args.index}.csv"), index=False)
    logger.info("SHARD %s DONE | symbols=%s | signals=%s | complete=%s | %.0fs", args.index, len(mine), len(frame),
                int(frame["status"].astype(str).str.startswith("COMPLETE").sum()) if len(frame) else 0, time.time() - t0)


# ---------------------------------------------------------------- prepare / merge
def cmd_prepare(args):
    end_ms = end_of_last_closed_hour()
    if SYNTH:
        symbols = [f"SYN{i:03d}-USDT-SWAP" for i in range(args.top)]
    else:
        symbols = S.select_top_symbols(S.get_okx_usdt_swaps(), S.get_okx_tickers())
        symbols = symbols[:args.top]
    json.dump({"symbols": symbols, "end_ms": end_ms, "days": args.days, "created_utc": pd.Timestamp.now(tz="UTC").isoformat()}, open(args.plan, "w"))
    logger.info("PLAN | %s symbols | end=%s | days=%s", len(symbols), pd.Timestamp(end_ms, unit="ms", tz="UTC"), args.days)


def cmd_merge(args):
    import glob
    os.makedirs(args.out, exist_ok=True)
    parts = [pd.read_csv(f, low_memory=False, dtype={"signal_id": str}) for f in sorted(glob.glob(os.path.join(args.shards, "**", "shard_*.csv"), recursive=True))]
    parts = [p for p in parts if len(p)]
    if not parts: logger.error("NO SIGNALS IN ANY SHARD"); return
    frame = pd.concat(parts, ignore_index=True).sort_values(["candle_ts", "symbol", "setup"]).reset_index(drop=True)
    br = pd.concat([pd.read_csv(f) for f in sorted(glob.glob(os.path.join(args.shards, "**", "breadth_*.csv"), recursive=True))], ignore_index=True)
    breadth = br.groupby("candle_ts")["above_ema20_1h"].agg(["sum", "count"]); breadth["pct"] = (breadth["sum"] / breadth["count"] * 100).round(1)
    nsig = frame.groupby("candle_ts")["symbol"].nunique()
    frame["n_signals_hour"] = frame["candle_ts"].map(nsig); frame["breadth_pct"] = frame["candle_ts"].map(breadth["pct"])
    key = {(str(s), int(c), str(t)): ("" if pd.isna(o) else str(o)) for s, c, t, o in zip(frame["symbol"], frame["candle_ts"], frame["setup"], frame["outcome"])}
    last_out = []
    for s, c, h, t, cur in zip(frame["symbol"], frame["candle_ts"], frame["sig_24h_hours_since_last"], frame["sig_24h_last_setup"], frame["sig_24h_last_outcome"]):
        if pd.isna(h) or pd.isna(t) or str(t) == "": last_out.append(cur); continue
        last_out.append(key.get((str(s), int(c) - int(round(float(h) * H1)), str(t)), ""))
    frame["sig_24h_last_outcome"] = last_out
    frame["source"] = "backtest"
    frame.to_csv(os.path.join(args.out, "backtest_analytics.csv"), index=False)
    cwd = os.getcwd(); os.chdir(args.out)                     # the report writers use relative file names -> keep them inside the backtest folder
    try: S._analytics_reports(frame)
    except Exception as exc: logger.warning("REPORT ERROR: %s", exc)
    finally: os.chdir(cwd)
    done = frame[frame["status"].astype(str).str.startswith("COMPLETE")]
    lines = ["BACKTEST SUMMARY (all signals, closed 12h/24h outcomes, R = realized R)", f"rows={len(frame)} complete={len(done)} symbols={frame['symbol'].nunique()}", ""]
    for h in (12, 24):
        c = f"realized_R_{h}h"
        if c not in done: continue
        g = done[pd.to_numeric(done[c], errors="coerce").notna()].copy(); g[c] = pd.to_numeric(g[c])
        t = g.groupby("setup")[c].agg(["count", "mean"]).round(2).sort_values("count", ascending=False)
        lines += [f"--- {h}h ---", t.to_string(), ""]
    open(os.path.join(args.out, "backtest_summary.txt"), "w").write("\n".join(lines))
    print("\n".join(lines))


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    logging.getLogger("OKX_HUNTER_FB").setLevel(logging.WARNING)
    ap = argparse.ArgumentParser(); sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prepare"); p.add_argument("--top", type=int, default=100); p.add_argument("--days", type=int, default=90); p.add_argument("--plan", default="bt_plan.json")
    p = sub.add_parser("shard"); p.add_argument("--plan", default="bt_plan.json"); p.add_argument("--index", type=int, required=True); p.add_argument("--of", type=int, required=True); p.add_argument("--out", default="bt_shards")
    p = sub.add_parser("merge"); p.add_argument("--shards", default="bt_shards"); p.add_argument("--out", default="backtest_out")
    a = ap.parse_args()
    {"prepare": cmd_prepare, "shard": cmd_shard, "merge": cmd_merge}[a.cmd](a)


if __name__ == "__main__":
    main()
