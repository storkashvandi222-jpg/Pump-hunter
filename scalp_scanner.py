"""Standalone 1H SCALP SHORT scanner (experimental). Independent from scanner.py.

Two independent rules, checked on the last closed 1H candle (each sends its own message):
  1) BTC rose less than 0.09% in that hour AND coin ATR(14) is at least 1.35% of its price
  2) live red arrow (same as scanner_updated.py) AND body >= 1 ATR AND close in the top 20% of the
     candle AND previous body <= 0.9 ATR
Idea for exit: 1 hour later. No stop is defined yet; high/low of that hour are logged to study one.
"""
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor
from html import escape

import numpy as np
import pandas as pd
import requests

OKX = "https://www.okx.com"
H1 = 3_600_000
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
LOG_FILE = os.getenv("SCALP_LOG", "scalp_log.csv")

BTC_MAX_RET_1H = float(os.getenv("SCALP_BTC_MAX_RET_1H", "0.09"))   # percent
MIN_ATR_PCT = float(os.getenv("SCALP_MIN_ATR_PCT", "1.35"))         # percent
UNIVERSE = int(os.getenv("SCALP_UNIVERSE", "0"))                    # 0 = all coins
MAX_PER_SCAN = int(os.getenv("SCALP_MAX_PER_SCAN", "0"))            # 0 = no limit
SQUEEZE_4H = float(os.getenv("SCALP_SQUEEZE_4H", "1.5"))            # BTC 4h rise, percent
RETENTION_DAYS = int(os.getenv("SCALP_RETENTION_DAYS", "90"))

# stock / commodity tokens (same idea as the main scanner)
EXCLUDED = set("""WTI BRENT OIL CRUDE USOIL UKOIL XTI XBR NATGAS NG GAS LNG AAPL TSLA NVDA MSFT AMZN META
GOOGL GOOG NFLX COIN MSTR AMD INTC ORCL IBM CRM AVGO QCOM MU ADBE CSCO PYPL SHOP UBER ABNB DIS NKE BA JPM
BAC WFC C GS MS V MA XOM CVX PFE MRNA JNJ LLY UNH COST WMT KO PEP MCD SBUX T VZ F GM CAT GE PLTR SNOW PANW
CRWD ARM SMCI DELL SPX SP500 NDX NASDAQ DJI DJIA US30 US500 US100 DAX FTSE NIKKEI HSI""".split())

COLUMNS = ["time_utc", "candle_ts", "symbol", "signal_price", "price_at_send", "btc_state", "btc_ret_1h",
           "atr_pct", "turnover_24h", "delivery", "r1h", "high_1h", "low_1h", "status", "logic"]

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("scalp")
session = requests.Session()


def get(path, params):
    for attempt in range(4):
        try:
            r = session.get(OKX + path, params=params, timeout=15)
            if r.status_code != 429:
                r.raise_for_status()
                body = r.json()
                if body.get("code") == "0":
                    return body.get("data", [])
        except Exception as exc:
            log.warning("GET %s failed: %s", path, exc)
        time.sleep(1.5 * (attempt + 1))
    return []


def candles(symbol, bar="1H", limit=100):
    """Closed candles only, oldest first."""
    rows = [r for r in get("/api/v5/market/candles", {"instId": symbol, "bar": bar, "limit": str(limit)})
            if len(r) >= 9 and r[8] == "1"]
    if not rows:
        return None
    df = pd.DataFrame([[int(r[0]), *map(float, r[1:5])] for r in rows], columns=["ts", "open", "high", "low", "close"])
    return df.sort_values("ts").drop_duplicates("ts").reset_index(drop=True)


def atr_pct(df, length=14):
    prev = df["close"].shift(1)
    tr = pd.concat([df["high"] - df["low"], (df["high"] - prev).abs(), (df["low"] - prev).abs()], axis=1).max(axis=1)
    return float(tr.ewm(alpha=1 / length, adjust=False).mean().iloc[-1] / df["close"].iloc[-1] * 100)


def universe():
    live = {i["instId"] for i in get("/api/v5/public/instruments", {"instType": "SWAP"})
            if i.get("settleCcy") == "USDT" and i.get("state") == "live"
            and str(i.get("instCategory", "") or "") not in ("3", "4", "5", "6")}
    out = []
    for t in get("/api/v5/market/tickers", {"instType": "SWAP"}):
        sym = t.get("instId", "")
        if sym not in live or not sym.endswith("-USDT-SWAP") or sym.split("-")[0] in EXCLUDED:
            continue
        price, vol = float(t.get("last") or 0), float(t.get("volCcy24h") or 0)
        if price > 0:
            out.append((sym, price, price * vol))
    return sorted(out, key=lambda x: x[2], reverse=True)[:UNIVERSE or None]


def btc_context(candle_ts):
    """(1h return of the signal candle, state text) or None if BTC data is not ready."""
    h1 = candles("BTC-USDT-SWAP", "1H", 100)
    if h1 is None or len(h1) < 6 or int(h1["ts"].iloc[-1]) != candle_ts:
        return None
    c = h1["close"]
    ret1 = (c.iloc[-1] / c.iloc[-2] - 1) * 100
    ret4 = (c.iloc[-1] / c.iloc[-5] - 1) * 100
    strong = []
    for bar in ("4H", "1Dutc"):
        d = candles("BTC-USDT-SWAP", bar, 100)
        strong.append(d is not None and d["close"].iloc[-1] > d["close"].ewm(span=50, adjust=False).mean().iloc[-1])
    if ret4 >= SQUEEZE_4H:  # price-only estimate, not real liquidation data
        state = "احتمال شورت اسکوییز"
    else:
        state = "قوی" if all(strong) else "ضعیف"
    return float(ret1), state


def red_arrow(df, h_smooth=8.0, mult=3.0):
    """ARROW_SHORT of detect_live_arrow() for the last closed candle."""
    src = df["close"].to_numpy(dtype=float)[-500:][::-1]  # newest first
    n = len(src)
    idx = np.arange(n, dtype=float)
    k = np.exp(-((idx[:, None] - idx[None, :]) ** 2) / (2.0 * h_smooth * h_smooth))
    y = (k @ src) / k.sum(axis=1)
    sae = float(np.abs(src - y).sum()) / (n - 1) * mult
    return bool(src[0] > y[0] + sae and src[1] < y[0] + sae)


def logic2(df):
    if len(df) < 252:
        return False
    last, prev = df.iloc[-1], df.iloc[-2]
    prev_close = df["close"].shift(1)
    tr = pd.concat([df["high"] - df["low"], (df["high"] - prev_close).abs(), (df["low"] - prev_close).abs()], axis=1).max(axis=1)
    atr = float(tr.ewm(alpha=1 / 14, adjust=False).mean().iloc[-1])
    rng = last["high"] - last["low"]
    if not (atr > 0 and rng > 0):
        return False
    if not (abs(last["close"] - last["open"]) / atr >= 1.0 and (last["close"] - last["low"]) / rng >= 0.8
            and abs(prev["close"] - prev["open"]) / atr <= 0.9):
        return False
    return red_arrow(df)  # checked last: it is the slow part


def load_log():
    if not os.path.exists(LOG_FILE):
        return pd.DataFrame(columns=COLUMNS)
    df = pd.read_csv(LOG_FILE)  # a broken file must stop the run, never be overwritten
    for col in COLUMNS:
        if col not in df.columns:
            df[col] = np.nan
    return df[COLUMNS].astype(object)


def save_log(df):
    if not df.empty:
        cutoff = (time.time() - RETENTION_DAYS * 86400) * 1000
        df = df[pd.to_numeric(df["candle_ts"], errors="coerce") >= cutoff]
    os.makedirs(os.path.dirname(LOG_FILE) or ".", exist_ok=True)
    df.to_csv(LOG_FILE + ".tmp", index=False)
    os.replace(LOG_FILE + ".tmp", LOG_FILE)


def update_results(df, now_ms):
    """Fill the move of the hour after each signal (percent of signal price; a short wins when r1h < 0)."""
    cache = {}
    for idx, row in df[df["status"] == "pending"].iterrows():
        nxt = int(row["candle_ts"]) + H1
        if now_ms < nxt + H1:
            continue
        sym = row["symbol"]
        if sym not in cache:
            cache[sym] = candles(sym, "1H", 100)
            time.sleep(0.1)
        data = cache[sym]
        hit = data[data["ts"] == nxt] if data is not None else None
        if hit is not None and len(hit):
            base = float(row["signal_price"])
            for col, field in (("r1h", "close"), ("high_1h", "high"), ("low_1h", "low")):
                df.at[idx, col] = round((float(hit[field].iloc[0]) / base - 1) * 100, 3)
            df.at[idx, "status"] = "done"
        elif now_ms > nxt + 90 * H1:
            df.at[idx, "status"] = "expired"
    return df


def send(text):
    if not TOKEN or not CHAT_ID:
        log.warning("TELEGRAM NOT CONFIGURED")
        return False
    for attempt in range(3):
        try:
            r = session.post(f"https://api.telegram.org/bot{TOKEN}/sendMessage",
                             json={"chat_id": CHAT_ID, "text": text, "parse_mode": "HTML"}, timeout=15)
            if r.ok and r.json().get("ok"):
                return True
            log.warning("TELEGRAM HTTP %s", r.status_code)
            if r.status_code == 429:  # too many messages: wait as long as Telegram asks
                time.sleep(float(r.json().get("parameters", {}).get("retry_after", 5)))
        except Exception as exc:  # the message of this exception contains the token: log the type only
            log.warning("TELEGRAM FAILED: %s", type(exc).__name__)
        time.sleep(2 * (attempt + 1))
    return False


def fmt(price):
    return np.format_float_positional(float(f"{price:.6g}"), trim="-")


def main():
    now_ms = int(time.time() * 1000)
    if now_ms % H1 < 40_000:  # started right at the hour: give OKX time to close the candle
        time.sleep((40_000 - now_ms % H1) / 1000)
        now_ms = int(time.time() * 1000)
    candle_ts = now_ms // H1 * H1 - H1

    df = update_results(load_log(), now_ms)
    save_log(df)

    if (pd.to_numeric(df["candle_ts"], errors="coerce") == candle_ts).any():
        log.info("SCALP SHORT | this candle was already reported")
        return

    btc = btc_context(candle_ts)
    if btc is None:
        log.warning("BTC DATA NOT READY, nothing scanned")
        return
    btc_ret, state = btc
    log.info("BTC 1h %.2f%% | %s", btc_ret, state)
    use1 = btc_ret < BTC_MAX_RET_1H
    if not use1:
        log.info("SCALP SHORT | BTC rose: logic 1 off this hour, logic 2 still checked")

    coins = universe()

    def check(item):
        sym, price, turnover = item
        try:
            d = candles(sym, "1H", 300)
            if d is None or len(d) < 30 or int(d["ts"].iloc[-1]) != candle_ts:
                return []
            vol = atr_pct(d)
            logics = [n for n, hit in ((1, use1 and vol >= MIN_ATR_PCT), (2, logic2(d))) if hit]
            return [{"symbol": sym, "signal_price": float(d["close"].iloc[-1]), "atr_pct": round(vol, 3),
                     "turnover_24h": round(turnover), "price_at_send": price, "logic": n} for n in logics]
        except Exception as exc:
            log.warning("CHECK %s: %s", sym, exc)
            return []

    with ThreadPoolExecutor(max_workers=5) as pool:
        found = [x for hits in pool.map(check, coins) for x in hits]

    found = sorted(found, key=lambda x: (-x["logic"], x["turnover_24h"]), reverse=True)[:MAX_PER_SCAN or None]
    log.info("SCALP SHORT | checked=%s | listed=%s", len(coins), len(found))
    if not found:
        return

    last = {t.get("instId"): float(t.get("last") or 0) for t in get("/api/v5/market/tickers", {"instType": "SWAP"})}
    for x in found:  # price at the moment the message goes out
        x["price_at_send"] = last.get(x["symbol"]) or x["price_at_send"]
    for x in found:  # one message per coin
        name = escape(x["symbol"].replace("-USDT-SWAP", ""))
        ok = send(f"📉 <b>اسکالپ شورت {x['logic']}</b>\n<code>{name}</code>\nقیمت: {fmt(x['price_at_send'])}\nبیت‌کوین: <b>{state}</b>")
        x["delivery"] = "sent" if ok else "failed"
        time.sleep(1.1)  # Telegram allows about one message per second in a chat

    utc = time.strftime("%Y-%m-%d %H:%M", time.gmtime((candle_ts + H1) / 1000))
    rows = [dict(x, time_utc=utc, candle_ts=candle_ts, btc_state=state, btc_ret_1h=round(btc_ret, 3),
                 status="pending") for x in found]
    new = pd.DataFrame(rows, columns=COLUMNS).astype(object)
    save_log(new if df.empty else pd.concat([df, new], ignore_index=True))


if __name__ == "__main__":
    main()
