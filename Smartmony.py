import os
import time
import threading
import logging
import requests
import numpy as np
import pandas as pd

from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================================================
# SMC HUNTER V1.0 (LIQUIDITY SWEEP + CHOCH + CANDLE CONFIRMATION)
# INDEPENDENT OKX LONG SCANNER
# =========================================================

VERSION = "SMC HUNTER V1.0"
OKX_BASE = "https://www.okx.com"

# =========================================================
# CONFIGURATION
# =========================================================

SCAN_TOP = int(os.getenv("SCAN_TOP", "200"))
MIN_VOLUME_24H = float(os.getenv("MIN_VOLUME_24H", "3000000"))

MAX_WORKERS = 4
REQUEST_TIMEOUT = 15
CANDLE_LIMIT = 300

TELEGRAM_RETRIES = 3

# =========================================================
# SMC STRATEGY SETTINGS
# =========================================================

# 1. Liquidity Sweep
SWEEP_LOOKBACK = 20          # بررسی 20 کندل اخیر برای پیدا کردن کف
SWEEP_BARS = 5               # حداکثر فاصله زمانی بین شکست کف و سیگنال

# 2. Candle Confirmation
MIN_BODY_ATR = 0.5           # بدنه کندل باید حداقل 0.5 برابر ATR باشد
MIN_CLOSE_POS = 0.60         # کندل باید در 60% بالایی بسته شود

# 3. Volume & Trend
MIN_RVOL = 1.5               # حجم نسبی باید حداقل 1.5 برابر میانگین باشد
REQUIRE_4H_BULL = True       # هم‌جهتی با تایم‌فریم 4 ساعته

# 4. Risk Management
SL_ATR_MULT = 1.5
MAX_SL_PCT = 0.08
TP1_R = 1.5
TP2_R = 3.0

# =========================================================
# FILE SETTINGS (DEDICATED TO SMC HUNTER)
# =========================================================

LOG_FILE = "smc_hunter_signals.csv"
STATE_FILE = "smc_hunter_state.json"

LOG_COLUMNS = [
    "logged_at", "symbol", "candle_ts", "signal_type", "price",
    "sweep_level", "rvol", "rsi", "adx", "htf_score",
    "stop", "tp1", "tp2", "status", "delivery", "reasons"
]

# =========================================================
# LOGGING
# =========================================================

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("SMC_HUNTER")

# =========================================================
# TELEGRAM
# =========================================================

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

# =========================================================
# HTTP SESSION
# =========================================================

SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "SMCHunter/1.0", "Accept": "application/json"})

TF_MS = {"1H": 3_600_000, "4H": 14_400_000, "1D": 86_400_000}

# =========================================================
# HELPERS
# =========================================================

def get_json(url, params=None, timeout=REQUEST_TIMEOUT, retries=3):
    for attempt in range(retries):
        try:
            response = SESSION.get(url, params=params, timeout=timeout)
            if response.status_code == 429:
                time.sleep(1.5 * (attempt + 1))
                continue
            response.raise_for_status()
            data = response.json()
            if not isinstance(data, dict):
                return None
            if str(data.get("code", "0")) != "0":
                logger.warning("API ERROR | %s", data.get("msg", "Unknown"))
                return None
            return data
        except Exception as exc:
            if attempt == retries - 1:
                logger.warning("REQUEST ERROR | %s | %s", url, exc)
            else:
                time.sleep(0.5 * (attempt + 1))
    return None

def rows_from_response(data):
    return data.get("data", []) if data else []

def safe_float(value, default=0.0):
    try:
        result = float(value)
        return result if np.isfinite(result) else default
    except Exception:
        return default

def utc_now_ms():
    return int(time.time() * 1000)

# =========================================================
# OKX MARKET DATA
# =========================================================

EXCLUDED_NON_CRYPTO_BASES = {
    "WTI", "BRENT", "OIL", "CRUDE", "USOIL", "UKOIL", "XTI", "XBR",
    "NATGAS", "NG", "GAS", "LNG",
    "AAPL", "TSLA", "NVDA", "MSFT", "AMZN", "META", "GOOGL", "GOOG", "NFLX", "COIN",
    "MSTR", "AMD", "INTC", "ORCL", "IBM", "CRM", "AVGO", "QCOM", "MU", "ADBE",
    "CSCO", "PYPL", "SHOP", "UBER", "ABNB", "DIS", "NKE", "BA", "JPM", "BAC",
    "WFC", "C", "GS", "MS", "V", "MA", "XOM", "CVX", "PFE", "MRNA", "JNJ",
    "LLY", "UNH", "COST", "WMT", "KO", "PEP", "MCD", "SBUX", "T", "VZ",
    "F", "GM", "CAT", "GE", "PLTR", "SNOW", "PANW", "CRWD", "ARM", "SMCI",
    "DELL", "SPX", "SP500", "NDX", "NASDAQ", "DJI", "DJIA", "US30", "US500",
    "US100", "DAX", "FTSE", "NIKKEI", "HSI"
}

def is_allowed_crypto_swap(inst_id):
    if not isinstance(inst_id, str): return False
    parts = inst_id.upper().split("-")
    if len(parts) != 3: return False
    base, quote, contract_type = parts
    if quote != "USDT" or contract_type != "SWAP": return False
    if base in EXCLUDED_NON_CRYPTO_BASES: return False
    return True

def get_okx_usdt_swaps():
    data = get_json(f"{OKX_BASE}/api/v5/public/instruments", {"instType": "SWAP"})
    symbols = []
    for item in rows_from_response(data):
        inst_id = item.get("instId", "")
        if (inst_id.endswith("-USDT-SWAP") and item.get("settleCcy") == "USDT" and item.get("state") == "live" and is_allowed_crypto_swap(inst_id)):
            symbols.append(inst_id)
    logger.info("ACTIVE CRYPTO SWAPS: %s", len(symbols))
    return symbols

def get_okx_tickers():
    data = get_json(f"{OKX_BASE}/api/v5/market/tickers", {"instType": "SWAP"})
    result = {}
    for item in rows_from_response(data):
        inst_id = item.get("instId", "")
        if not is_allowed_crypto_swap(inst_id): continue
        price = safe_float(item.get("last"))
        volume_base = safe_float(item.get("volCcy24h"))
        if price <= 0: continue
        result[inst_id] = {"price": price, "volume_24h": volume_base * price}
    return result

def select_symbols(symbols, tickers):
    candidates = []
    for symbol in symbols:
        ticker = tickers.get(symbol)
        if not ticker: continue
        if ticker["volume_24h"] < MIN_VOLUME_24H: continue
        candidates.append((symbol, ticker["volume_24h"]))
    candidates.sort(key=lambda x: x[1], reverse=True)
    return [x[0] for x in candidates[:SCAN_TOP]]

def fetch_candles(inst_id, timeframe, limit=CANDLE_LIMIT):
    data = get_json(f"{OKX_BASE}/api/v5/market/candles", {"instId": inst_id, "bar": timeframe, "limit": str(limit)})
    rows = rows_from_response(data)
    if not rows: return None
    now = utc_now_ms()
    duration = TF_MS.get(timeframe, 3_600_000)
    parsed = []
    for row in rows:
        if len(row) < 9: continue
        timestamp = safe_float(row[0])
        if timestamp <= 0: continue
        if str(row[8]) != "1": continue
        if timestamp + duration > now: continue
        parsed.append({"timestamp": int(timestamp), "open": safe_float(row[1]), "high": safe_float(row[2]), "low": safe_float(row[3]), "close": safe_float(row[4]), "volume": safe_float(row[5])})
    if len(parsed) < 50: return None
    return pd.DataFrame(parsed).sort_values("timestamp").reset_index(drop=True)

# =========================================================
# INDICATORS
# =========================================================

def ema(series, length):
    return series.ewm(span=length, adjust=False).mean()

def calculate_rsi(series, length=14):
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1/length, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1/length, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    return (100 - 100 / (1 + rs)).fillna(50)

def calculate_atr(df, length=14):
    prev_close = df["close"].shift(1)
    tr = pd.concat([df["high"] - df["low"], (df["high"] - prev_close).abs(), (df["low"] - prev_close).abs()], axis=1).max(axis=1)
    return tr.ewm(alpha=1/length, adjust=False).mean()

def add_indicators(df):
    d = df.copy()
    d["ema20"] = ema(d["close"], 20)
    d["ema50"] = ema(d["close"], 50)
    d["ema200"] = ema(d["close"], 200)
    d["rsi"] = calculate_rsi(d["close"], 14)
    d["atr"] = calculate_atr(d, 14)
    d["vol_ma20"] = d["volume"].rolling(20).mean()
    d["rvol"] = (d["volume"] / d["vol_ma20"].replace(0, np.nan)).fillna(0)
    candle_range = (d["high"] - d["low"]).replace(0, np.nan)
    d["close_position"] = ((d["close"] - d["low"]) / candle_range).fillna(0.5)
    d["body"] = (d["close"] - d["open"]).abs()
    return d.replace([np.inf, -np.inf], np.nan)

# =========================================================
# SMC HUNTER STRATEGY
# =========================================================

def detect_liquidity_sweep(df_1h):
    """تشخیص شکار نقدینگی: شکست کف 20 کندل اخیر و برگشت سریع"""
    if len(df_1h) < 25: return None

    last = df_1h.iloc[-1]
    prev = df_1h.iloc[-2]

    # پیدا کردن کف 20 کندل اخیر (بدون 3 کندل آخر)
    ref_low = safe_float(df_1h["low"].iloc[-23:-3].min())
    if ref_low <= 0: return None

    # شرط 1: قیمت کف قبلی را شکسته
    if last["low"] >= ref_low: return None

    # شرط 2: قیمت بالای کف بسته شده (Rejection)
    if last["close"] <= ref_low: return None

    # شرط 3: کندل صعودی
    if last["close"] <= last["open"]: return None

    # محاسبه عمق شکار
    sweep_depth = ((ref_low - last["low"]) / ref_low) * 100.0

    return {"active": True, "ref_low": ref_low, "depth_pct": sweep_depth}

def detect_choch(df_1h):
    """تشخیص تغییر ساختار (CHoCH): شکست سقف 10 کندل اخیر"""
    if len(df_1h) < 15: return False

    last = df_1h.iloc[-1]
    prev = df_1h.iloc[-2]

    ref_high = safe_float(df_1h["high"].iloc[-12:-2].max())
    if ref_high <= 0: return False

    # شرط: قیمت بالای سقف قبلی بسته شده
    return bool(prev["close"] <= ref_high and last["close"] > ref_high)

def detect_candle_confirmation(df_1h):
    """تشخیص کندل تاییدیه"""
    last = df_1h.iloc[-1]
    
    body = safe_float(last["body"])
    atr = safe_float(last["atr"])
    close_pos = safe_float(last["close_position"])
    
    if atr <= 0: return False
    
    # بدنه کندل باید حداقل 0.5 ATR باشد
    body_ok = body >= atr * MIN_BODY_ATR
    
    # کندل باید در بالای خود بسته شده باشد
    close_ok = close_pos >= MIN_CLOSE_POS
    
    return bool(body_ok and close_ok)

def analyze_symbol(symbol, ticker):
    """تحلیل یک سکه"""
    try:
        df_1h = fetch_candles(symbol, "1H")
        df_4h = fetch_candles(symbol, "4H")

        if df_1h is None or df_4h is None:
            return None

        df_1h = add_indicators(df_1h)
        df_4h = add_indicators(df_4h)

        last = df_1h.iloc[-1]
        price = safe_float(last["close"])
        rvol = safe_float(last["rvol"])
        rsi = safe_float(last["rsi"])

        if price <= 0: return None

        # فیلتر 1: حجم باید بالای حداقل باشد
        if rvol < MIN_RVOL: return None

        # فیلتر 2: RSI باید در محدوده سالم باشد
        if rsi > 78 or rsi < 30: return None

        # فیلتر 3: هم‌جهتی با 4H (اگر فعال باشد)
        bull_4h = bool(safe_float(df_4h["close"].iloc[-1]) > safe_float(df_4h["ema50"].iloc[-1]))
        if REQUIRE_4H_BULL and not bull_4h: return None

        # فیلتر 4: شکار نقدینگی
        sweep = detect_liquidity_sweep(df_1h)
        if not sweep: return None

        # فیلتر 5: تغییر ساختار (CHoCH)
        choch = detect_choch(df_1h)
        if not choch: return None

        # فیلتر 6: کندل تاییدیه
        candle_confirm = detect_candle_confirmation(df_1h)
        if not candle_confirm: return None

        # محاسبه ریسک و پاداش
        atr = safe_float(last["atr"])
        risk = min(atr * SL_ATR_MULT, price * MAX_SL_PCT) if atr > 0 else price * MAX_SL_PCT
        
        stop = price - risk
        tp1 = price + risk * TP1_R
        tp2 = price + risk * TP2_R

        # ساخت دلایل سیگنال
        reasons = [
            f"Liquidity Sweep (عمق {sweep['depth_pct']:.1f}%)",
            "CHoCH (شکست ساختار)",
            f"Candle Confirm (Body/ATR: {safe_float(last['body'])/atr:.2f})",
            f"RVOL: {rvol:.2f}x",
            f"RSI: {rsi:.1f}"
        ]

        return {
            "symbol": symbol,
            "price": price,
            "candle_ts": int(last["timestamp"]),
            "signal_type": "SMC_HUNTER",
            "rvol": rvol,
            "rsi": rsi,
            "stop": stop,
            "tp1": tp1,
            "tp2": tp2,
            "sweep_level": sweep["ref_low"],
            "reasons": reasons
        }

    except Exception as exc:
        logger.warning("ANALYZE ERROR | %s | %s", symbol, exc)
        return None

# =========================================================
# TELEGRAM
# =========================================================

def format_price(value):
    value = safe_float(value)
    if value <= 0: return "N/A"
    if value >= 1000: return f"{value:,.2f}"
    if value >= 1: return f"{value:.5f}".rstrip("0").rstrip(".")
    return f"{value:.10f}".rstrip("0").rstrip(".")

def build_message(result):
    reasons = "\n".join([f"• {r}" for r in result["reasons"]])
    return (
        f"🏹 <b>SMC HUNTER | {result['symbol'].replace('-USDT-SWAP', '')}</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"💰 قیمت: <code>{format_price(result['price'])}</code>\n"
        f"📊 RSI: <b>{result['rsi']:.1f}</b> | RVOL: <b>{result['rvol']:.2f}x</b>\n"
        f"🎯 نقدینگی شکسته شده در: <code>{format_price(result['sweep_level'])}</code>\n"
        "\n"
        f"🛑 SL: <code>{format_price(result['stop'])}</code>\n"
        f"🎯 TP1: <code>{format_price(result['tp1'])}</code>\n"
        f"🚀 TP2: <code>{format_price(result['tp2'])}</code>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"<b>دلایل:</b>\n{reasons}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"<i>{VERSION}</i>"
    )

def send_telegram(message):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID: return False
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    for attempt in range(TELEGRAM_RETRIES):
        try:
            response = SESSION.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": message, "parse_mode": "HTML", "disable_web_page_preview": True}, timeout=REQUEST_TIMEOUT)
            if response.status_code == 429:
                time.sleep(2)
                continue
            response.raise_for_status()
            if response.json().get("ok"): return True
        except Exception:
            time.sleep(1.5)
    return False

# =========================================================
# LOGGING
# =========================================================

def save_signal(result, delivery):
    row = pd.DataFrame([{
        "logged_at": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()),
        "symbol": result["symbol"],
        "candle_ts": result["candle_ts"],
        "signal_type": result["signal_type"],
        "price": result["price"],
        "sweep_level": result["sweep_level"],
        "rvol": round(result["rvol"], 2),
        "rsi": round(result["rsi"], 1),
        "adx": 0, # فعلاً محاسبه نمی‌شود
        "htf_score": 0,
        "stop": result["stop"],
        "tp1": result["tp1"],
        "tp2": result["tp2"],
        "status": "pending",
        "delivery": "sent" if delivery else "failed",
        "reasons": " | ".join(result["reasons"])
    }], columns=LOG_COLUMNS)
    
    header = not os.path.exists(LOG_FILE)
    row.to_csv(LOG_FILE, mode="a", header=header, index=False, encoding="utf-8-sig")

# =========================================================
# MAIN
# =========================================================

def main():
    started = time.time()
    logger.info("=" * 60)
    logger.info("%s STARTED", VERSION)
    logger.info("=" * 60)

    # دریافت لیست سکه‌ها
    symbols = get_okx_usdt_swaps()
    tickers = get_okx_tickers()
    
    if not symbols or not tickers:
        logger.error("NO SYMBOLS OR TICKERS")
        return

    selected = select_symbols(symbols, tickers)
    logger.info("SELECTED: %d symbols", len(selected))

    found_signals = []

    # اسکن نمادها
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(analyze_symbol, sym, tickers[sym]): sym for sym in selected}
        for future in as_completed(futures):
            try:
                result = future.result()
                if result:
                    found_signals.append(result)
            except Exception as exc:
                logger.warning("FUTURE ERROR: %s", exc)

    logger.info("CANDIDATES FOUND: %d", len(found_signals))

    # ارسال سیگنال‌ها
    sent = 0
    for result in found_signals:
        message = build_message(result)
        delivery = send_telegram(message)
        save_signal(result, delivery)
        if delivery:
            sent += 1
        time.sleep(0.2)

    elapsed = time.time() - started
    logger.info("=" * 60)
    logger.info("SCAN COMPLETED | Candidates: %d | Sent: %d | Time: %.1fs", len(found_signals), sent, elapsed)
    logger.info("=" * 60)

if __name__ == "__main__":
    main()
