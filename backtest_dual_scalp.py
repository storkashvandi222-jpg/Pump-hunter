import os
import time
from concurrent.futures import ThreadPoolExecutor
import numpy as np
import pandas as pd
import requests

OKX = "https://www.okx.com"
H1 = 3_600_000
M15 = 900_000
DAYS = int(os.getenv("BT_DAYS", "90"))
TOP_N = int(os.getenv("BT_TOP_N", "40"))          # 0 = all
WORKERS = max(1, int(os.getenv("BT_WORKERS", "2")))
OUT_CSV = os.getenv("BT_OUT", "backtest_90d.csv")

EXCLUDED = set("""WTI BRENT OIL CRUDE USOIL UKOIL XTI XBR NATGAS NG GAS LNG AAPL TSLA NVDA MSFT AMZN META
GOOGL GOOG NFLX COIN MSTR AMD INTC ORCL IBM CRM AVGO QCOM MU ADBE CSCO PYPL SHOP UBER ABNB DIS NKE BA JPM
BAC WFC C GS MS V MA XOM CVX PFE MRNA JNJ LLY UNH COST WMT KO PEP MCD SBUX T VZ F GM CAT GE PLTR SNOW PANW
CRWD ARM SMCI DELL SPX SP500 NDX NASDAQ DJI DJIA US30 US500 US100 DAX FTSE NIKKEI HSI""".split())

session = requests.Session()


def get_candles_range(symbol, bar, start_ms, end_ms):
    """Fetch historical candles from OKX using pagination with 429 retry/backoff."""
    rows = []
    after = end_ms + 1
    while True:
        data = []
        for attempt in range(6):
            try:
                r = session.get(
                    OKX + "/api/v5/market/history-candles",
                    params={"instId": symbol, "bar": bar, "after": str(after), "limit": "100"},
                    timeout=20,
                )
            except requests.RequestException:
                time.sleep(min(15.0, 2.0 * (attempt + 1)))
                continue

            if r.status_code == 429:
                retry_after = r.headers.get("Retry-After")
                try:
                    wait = float(retry_after) if retry_after else min(15.0, 2.5 * (attempt + 1))
                except ValueError:
                    wait = min(15.0, 2.5 * (attempt + 1))
                time.sleep(max(1.0, wait))
                continue

            if r.status_code >= 500:
                time.sleep(min(15.0, 2.0 * (attempt + 1)))
                continue

            r.raise_for_status()
            body = r.json()
            data = body.get("data", []) if body.get("code") == "0" else []
            break
        else:
            print(f"[WARN] 429 persisted for {symbol} {bar}, skipping remaining pages.")
            break

        if not data:
            break
        batch = [x for x in data if len(x) >= 9 and x[8] == "1"]
        if not batch:
            break
        rows.extend(batch)
        oldest = min(int(x[0]) for x in batch)
        if oldest <= start_ms or oldest >= after:
            break
        after = oldest
        time.sleep(0.35)

    if not rows:
        return pd.DataFrame(columns=["ts", "open", "high", "low", "close", "vol"])
    df = pd.DataFrame(
        [[int(x[0]), *map(float, x[1:6])] for x in rows],
        columns=["ts", "open", "high", "low", "close", "vol"],
    )
    df = df[(df["ts"] >= start_ms) & (df["ts"] <= end_ms)]
    return df.sort_values("ts").drop_duplicates("ts").reset_index(drop=True)


def smoother_band(closes, h_smooth=8.0, mult=3.0):
    src = np.asarray(closes, dtype=float)[-500:][::-1]
    n = len(src)
    idx = np.arange(n, dtype=float)
    k = np.exp(-((idx[:, None] - idx[None, :]) ** 2) / (2.0 * h_smooth * h_smooth))
    y = (k @ src) / k.sum(axis=1)
    sae = float(np.abs(src - y).sum()) / (n - 1) * mult
    return src, y, sae


def eval_symbol(sym, start_ms, end_ms):
    warmup_ms = start_ms - 600 * H1
    h1 = get_candles_range(sym, "1H", warmup_ms, end_ms)
    if len(h1) < 550:
        return []

    m15 = get_candles_range(sym, "15m", start_ms, end_ms + 24 * H1)
    if m15.empty:
        return []
    m15_ts = m15["ts"].to_numpy()

    o = h1["open"].to_numpy()
    h = h1["high"].to_numpy()
    l = h1["low"].to_numpy()
    c = h1["close"].to_numpy()
    ts = h1["ts"].to_numpy()

    prev_c = np.roll(c, 1)
    prev_c[0] = c[0]
    tr = np.maximum.reduce([h - l, np.abs(h - prev_c), np.abs(l - prev_c)])
    atr = pd.Series(tr).ewm(alpha=1 / 14, adjust=False).mean().to_numpy()

    signals = []
    for i in range(260, len(h1) - 1):
        t = int(ts[i])
        if t < start_ms or t > end_ms:
            continue
        rng = h[i] - l[i]
        if atr[i] <= 0 or rng <= 0:
            continue
        body_atr = abs(c[i] - o[i]) / atr[i]
        close_pos = (c[i] - l[i]) / rng
        prev_body_atr = abs(c[i - 1] - o[i - 1]) / atr[i]
        if not (body_atr >= 1.0 and prev_body_atr <= 0.9):
            continue

        src, y, sae = smoother_band(c[: i + 1])
        sides = []
        if close_pos >= 0.8 and (src[0] > y[0] + sae and src[1] < y[0] + sae):
            sides.append(("SHORT", "SHORT_SCALP_DIR"))
        if close_pos >= 0.75 and (src[0] < y[0] - sae and src[1] > y[0] - sae):
            sides.append(("LONG", "LONG_SCALP_DIR"))
        if not sides:
            continue

        entry = t + H1
        base = c[i]
        row_base = {
            "candle_ts": t,
            "symbol": sym,
            "signal_price": base,
            "body_atr": round(body_atr, 3),
            "close_pos": round(close_pos, 3),
        }
        for name, n_bars in (("15m", 1), ("1h", 4), ("4h", 16), ("24h", 96)):
            mask = (m15_ts >= entry) & (m15_ts < entry + n_bars * M15)
            win = m15.loc[mask]
            if len(win) < n_bars:
                row_base[f"r{name}"] = np.nan
                if name in ("4h", "24h"):
                    row_base[f"mfe_{name}"] = np.nan
                    row_base[f"mae_{name}"] = np.nan
                continue
            r_val = (win["close"].iloc[-1] / base - 1) * 100
            row_base[f"r{name}"] = round(r_val, 3)
            if name in ("4h", "24h"):
                hi = (win["high"].max() / base - 1) * 100
                lo = (win["low"].min() / base - 1) * 100
                for side, _ in sides:
                    mfe = max(0.0, -lo) if side == "SHORT" else max(0.0, hi)
                    mae = max(0.0, hi) if side == "SHORT" else max(0.0, -lo)
                    row_base[f"mfe_{name}_{side}"] = round(mfe, 3)
                    row_base[f"mae_{name}_{side}"] = round(mae, 3)

        for side, logic in sides:
            rec = dict(row_base, side=side, logic=logic)
            for h_tag in ("4h", "24h"):
                rec[f"mfe_{h_tag}"] = rec.get(f"mfe_{h_tag}_{side}", np.nan)
                rec[f"mae_{h_tag}"] = rec.get(f"mae_{h_tag}_{side}", np.nan)
            signals.append(rec)
    return signals


def safe_eval(sym, start_ms, end_ms):
    try:
        return eval_symbol(sym, start_ms, end_ms)
    except Exception as exc:
        print(f"[WARN] {sym} failed: {exc}")
        return []


def main():
    end_ms = (int(time.time() * 1000) // H1) * H1 - H1
    start_ms = end_ms - DAYS * 86_400_000

    tickers = session.get(OKX + "/api/v5/market/tickers", params={"instType": "SWAP"}, timeout=20).json().get("data", [])
    ranked = sorted(
        [
            (t["instId"], float(t.get("last") or 0) * float(t.get("volCcy24h") or 0))
            for t in tickers
            if t.get("instId", "").endswith("-USDT-SWAP") and t.get("instId", "").split("-")[0] not in EXCLUDED
        ],
        key=lambda x: x[1],
        reverse=True,
    )
    syms = [s for s, _ in ranked[: TOP_N or None]]
    print(f"Evaluating {len(syms)} symbols for {DAYS}d with workers={WORKERS}...")

    all_rows = []
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for res in pool.map(lambda s: safe_eval(s, start_ms, end_ms), syms):
            all_rows.extend(res)

    df = pd.DataFrame(all_rows)
    df.to_csv(OUT_CSV, index=False)
    if df.empty:
        print("No signals found.")
        return

    for side in ("SHORT", "LONG"):
        sub = df[df["side"] == side]
        if sub.empty:
            continue
        win_1h = (sub["r1h"] < 0) if side == "SHORT" else (sub["r1h"] > 0)
        win_4h = (sub["r4h"] < 0) if side == "SHORT" else (sub["r4h"] > 0)
        print(
            f"{side}: n={len(sub)} | "
            f"win1h={win_1h.mean()*100:.1f}% avg_r1h={sub['r1h'].mean():+.3f}% | "
            f"win4h={win_4h.dropna().mean()*100 if win_4h.notna().any() else 0:.1f}% "
            f"mfe4h={sub['mfe_4h'].mean():.2f} mae4h={sub['mae_4h'].mean():.2f}"
        )


if __name__ == "__main__":
    main()
