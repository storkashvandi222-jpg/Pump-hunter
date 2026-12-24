"""1H SCALP SHORT (experimental), same population as the test on signals_log.csv.

Needs scanner.py next to it: its detectors are used silently (no messages, its log is not touched).
A coin is reported when, on the last closed 1H candle:
  * at least one scanner.py setup fired on it
  * BTC rose less than 0.09% in that hour
  * coin ATR is at least 1.35% of its price
"""
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor
from html import escape

import numpy as np
import pandas as pd
import requests

import scanner

OKX = "https://www.okx.com"
H1 = 3_600_000
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
LOG_FILE = os.getenv("SCALP_LOG", "scalp_log.csv")

BTC_MAX_RET_1H = float(os.getenv("SCALP_BTC_MAX_RET_1H", "0.09"))   # percent
MIN_ATR_PCT = float(os.getenv("SCALP_MIN_ATR_PCT", "1.35"))         # percent
SQUEEZE_4H = float(os.getenv("SCALP_SQUEEZE_4H", "1.5"))            # BTC 4h rise, percent
RETENTION_DAYS = int(os.getenv("SCALP_RETENTION_DAYS", "90"))

COLUMNS = ["time_utc", "candle_ts", "symbol", "signal_price", "price_at_send", "btc_state", "btc_ret_1h",
           "atr_pct", "turnover_24h", "delivery", "r1h", "high_1h", "low_1h", "status"]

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
        except Exception as exc:  # the message of this exception contains the token: log the type only
            log.warning("TELEGRAM FAILED: %s", type(exc).__name__)
        time.sleep(2 * (attempt + 1))
    return False


def fmt(price):
    return np.format_float_positional(float(f"{price:.6g}"), trim="-")


def btc_state(btc):
    cs = btc["close_series"]
    if (cs.iloc[-1] / cs.iloc[-5] - 1) * 100 >= SQUEEZE_4H:  # price-only estimate
        return "احتمال شورت اسکوییز"
    return "قوی" if btc.get("bull_4h") and btc.get("bull_1d") else "ضعیف"


def main():
    scanner.SCAN_REF_MS = scanner.wait_for_candle_close()
    scanner.SCAN_LAG_SEC = (time.time() * 1000 - scanner.SCAN_REF_MS) / 1000.0
    now_ms = int(time.time() * 1000)
    candle_ts = scanner.SCAN_REF_MS // H1 * H1 - H1

    df = update_results(load_log(), now_ms)
    save_log(df)
    if (pd.to_numeric(df["candle_ts"], errors="coerce") == candle_ts).any():
        log.info("SCALP SHORT | this candle was already reported")
        return

    btc = scanner.calculate_btc_regime()
    cs = btc["close_series"]
    btc_ret = float(cs.iloc[-1] / cs.iloc[-2] - 1) * 100
    state = btc_state(btc)
    log.info("BTC 1h %.2f%% | %s", btc_ret, state)
    if btc_ret >= BTC_MAX_RET_1H:
        log.info("SCALP SHORT | BTC rose, no signals this hour")
        return

    symbols, tickers = scanner.get_okx_usdt_swaps(), scanner.get_okx_tickers()
    selected = scanner.select_top_symbols(symbols, tickers)

    def check(symbol):
        item = scanner.analyze_symbol(symbol, tickers[symbol], btc)
        if not item:
            return None
        r = item["result"]
        if not (r["signals"] or r.get("_ichi_raw")):
            return None
        price, atr = float(r["price"]), float(r["atr"])
        if int(r["candle_ts"]) != candle_ts or not (price > 0 and atr / price * 100 >= MIN_ATR_PCT):
            return None
        return {"symbol": symbol, "signal_price": price, "atr_pct": round(atr / price * 100, 3),
                "turnover_24h": round(tickers[symbol]["volume_24h"]), "price_at_send": tickers[symbol]["price"]}

    with ThreadPoolExecutor(max_workers=scanner.MAX_WORKERS) as pool:
        found = [x for x in pool.map(check, selected) if x]
    log.info("SCALP SHORT | checked=%s | listed=%s", len(selected), len(found))
    if not found:
        return

    found.sort(key=lambda x: x["turnover_24h"], reverse=True)
    last = {sym: t["price"] for sym, t in scanner.get_okx_tickers().items()}
    for x in found:  # one message per coin, price at the moment it goes out
        x["price_at_send"] = last.get(x["symbol"]) or x["price_at_send"]
        name = escape(x["symbol"].replace("-USDT-SWAP", ""))
        ok = send(f"📉 <b>اسکالپ شورت</b>\n<code>{name}</code>\nقیمت: {fmt(x['price_at_send'])}\nبیت‌کوین: <b>{state}</b>")
        x["delivery"] = "sent" if ok else "failed"
        time.sleep(1.1)  # Telegram allows about one message per second in a chat

    utc = time.strftime("%Y-%m-%d %H:%M", time.gmtime((candle_ts + H1) / 1000))
    rows = [dict(x, time_utc=utc, candle_ts=candle_ts, btc_state=state, btc_ret_1h=round(btc_ret, 3),
                 status="pending") for x in found]
    new = pd.DataFrame(rows, columns=COLUMNS).astype(object)
    save_log(new if df.empty else pd.concat([df, new], ignore_index=True))


if __name__ == "__main__":
    main()
