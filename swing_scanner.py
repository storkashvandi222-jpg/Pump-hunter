import os
import time
import logging
import numpy as np
import pandas as pd
from collections import Counter

# ایمپورت کردن توابع ضروری از اسکنر اصلی (فرض بر این است که در همان پوشه است)
import scanner as main_scanner

# =========================================================
# SWING SCANNER (V2) - DAILY TIMEFRAME - STRICT FILTERS
# اسکنر شکار الگوهای بزرگ در تایم‌فریم روزانه با فیلترهای سخت‌گیرانه
# =========================================================

SWING_LOG_FILE = "swing_signals_log.csv"
SWING_TIMEFRAME = "1D"
SWING_OHLC_LIMIT = 200
SWING_MAX_WORKERS = 5

# --- تنظیمات DOUBLE_BOTTOM ---
DB_LOOKBACK = 100
DB_PIVOT_WINDOW = 5
DB_PRICE_TOLERANCE = 0.01   # اختلاف مجاز بین دو کف (۱٪) - بسیار سخت‌گیرانه
DB_MIN_BARS_BETWEEN = 15    # حداقل ۱۵ کندل فاصله بین دو کف
DB_MIN_RVOL = 2.0           # حجم حداقل ۲ برابر
DB_MIN_BODY_ATR = 1.0       # بدنه کندل شکست حداقل ۱ برابر ATR

# --- تنظیمات DESCENDING_WEDGE ---
DW_LOOKBACK = 60
DW_PIVOT_WINDOW = 3
DW_MIN_PIVOTS = 3           # نیاز به ۳ سقف پایین‌تر و ۳ کف پایین‌تر
DW_MIN_BARS_SPAN = 10       # حداقل فاصله زمانی بین اولین و آخرین سقف
DW_MAX_BARS_SPAN = 60       # حداکثر فاصله زمانی
DW_MAX_SQUEEZE_RATIO = 0.8  # فشردگی: ارتفاع آخر باید حداکثر ۸۰٪ ارتفاع اول باشد
DW_MIN_RVOL = 2.0           # حجم حداقل ۲ برابر
DW_MIN_BODY_ATR = 1.0       # بدنه کندل شکست حداقل ۱ برابر ATR

# --- تنظیمات FLAG_BREAKOUT ---
FB_IMPULSE_BARS = 10
FB_FLAG_BARS = 10
FB_MIN_IMPULSE_ATR = 4.0    # حرکت اولیه حداقل ۴ برابر ATR (سخت‌گیرانه)
FB_MAX_FLAG_RANGE_ATR = 1.5 # حداکثر عرض پرچم ۱.۵ برابر ATR
FB_MIN_RVOL = 2.0           # حجم حداقل ۲ برابر

# =========================================================
# HELPER FUNCTIONS
# =========================================================

def find_pivots(df, window=5):
    """پیدا کردن سقف‌ها و کف‌های تایید شده (Pivot Highs/Lows)"""
    highs, lows = [], []
    for i in range(window, len(df) - window):
        # Pivot High
        if df['high'].iloc[i] == df['high'].iloc[i-window:i+window+1].max():
            highs.append((i, df['high'].iloc[i]))
        # Pivot Low
        if df['low'].iloc[i] == df['low'].iloc[i-window:i+window+1].min():
            lows.append((i, df['low'].iloc[i]))
    return highs, lows

def send_swing_telegram(signal_type, symbol, entry, sl, tp1, tp2, detail):
    """ارسال پیام تلگرام با فرمت مخصوص اسکنر Swing"""
    emoji_map = {"DOUBLE_BOTTOM": "📉📈", "DESCENDING_WEDGE": "📐", "FLAG_BREAKOUT": "🚩"}
    title_map = {"DOUBLE_BOTTOM": "DOUBLE BOTTOM", "DESCENDING_WEDGE": "DESCENDING WEDGE", "FLAG_BREAKOUT": "FLAG BREAKOUT"}
    
    message = f"""{emoji_map.get(signal_type, '💠')} <b>{title_map.get(signal_type, signal_type)}</b> | 1D | LONG
🔵 {main_scanner.symbol_link(symbol)}

🟢 Entry: <code>{main_scanner.format_price(entry)}</code>
📝 {detail}

🛑 SL: <code>{main_scanner.format_price(sl)}</code>
🎯 TP1: <code>{main_scanner.format_price(tp1)}</code>
🎯 TP2: <code>{main_scanner.format_price(tp2)}</code>

⏳ Timeframe: Daily (1D)
"""
    main_scanner.send_telegram(message)

# =========================================================
# DETECTORS (منطق سه استراتژی با فیلترهای سخت‌گیرانه)
# =========================================================

def detect_double_bottom(df):
    highs, lows = find_pivots(df, DB_PIVOT_WINDOW)
    if len(lows) < 2: return None
    
    # بررسی دو کف آخر
    l1_idx, l1_price = lows[-2]
    l2_idx, l2_price = lows[-1]
    
    # فاصله زمانی
    if (l2_idx - l1_idx) < DB_MIN_BARS_BETWEEN: return None
    
    # اختلاف قیمت (بسیار کم - ۱٪)
    price_diff = abs(l1_price - l2_price) / l1_price
    if price_diff > DB_PRICE_TOLERANCE: return None
    
    # خط گردن (سقف بین دو کف)
    neckline = df['high'].iloc[l1_idx:l2_idx].max()
    
    # آیا قیمت فعلی خط گردن را شکسته؟
    current_price = df['close'].iloc[-1]
    if current_price <= neckline: return None
    
    # حجم قوی
    if df['rvol'].iloc[-1] < DB_MIN_RVOL: return None
    
    # بدنه کندل شکست قوی
    body = df['close'].iloc[-1] - df['open'].iloc[-1]
    if body < df['atr'].iloc[-1] * DB_MIN_BODY_ATR: return None
    
    stop = min(l1_price, l2_price) * 0.99
    height = neckline - min(l1_price, l2_price)
    tp1 = neckline + height
    tp2 = neckline + (height * 2)
    
    return {"entry": current_price, "stop": stop, "tp1": tp1, "tp2": tp2,
            "detail": f"Double bottom formed | Neckline broken at {main_scanner.format_price(neckline)}"}

def detect_descending_wedge(df):
    highs, lows = find_pivots(df, DW_PIVOT_WINDOW)
    
    # نیاز به ۳ سقف و ۳ کف
    if len(highs) < DW_MIN_PIVOTS or len(lows) < DW_MIN_PIVOTS: return None
    
    # ۳ سقف پایین‌تر (Lower Highs)
    h1_idx, h1_price = highs[-3]
    h2_idx, h2_price = highs[-2]
    h3_idx, h3_price = highs[-1]
    if not (h3_price < h2_price < h1_price): return None
    
    # ۳ کف پایین‌تر (Lower Lows)
    lo1_idx, lo1_price = lows[-3]
    lo2_idx, lo2_price = lows[-2]
    lo3_idx, lo3_price = lows[-1]
    if not (lo3_price < lo2_price < lo1_price): return None
    
    # فاصله زمانی منطقی
    if (h3_idx - h1_idx) < DW_MIN_BARS_SPAN or (h3_idx - h1_idx) > DW_MAX_BARS_SPAN: return None
    if (lo3_idx - lo1_idx) < DW_MIN_BARS_SPAN or (lo3_idx - lo1_idx) > DW_MAX_BARS_SPAN: return None
    
    # فشردگی: ارتفاع آخر باید کمتر از ارتفاع اول باشد
    height_1 = h1_price - lo1_price
    height_3 = h3_price - lo3_price
    if height_3 >= height_1 * DW_MAX_SQUEEZE_RATIO: return None
    
    # خط بالایی گُوه
    slope_highs = (h3_price - h1_price) / (h3_idx - h1_idx)
    projected_high = h3_price + slope_highs * (len(df) - 1 - h3_idx)
    
    # آیا قیمت فعلی خط بالایی را شکسته؟
    current_price = df['close'].iloc[-1]
    if current_price <= projected_high: return None
    
    # حجم قوی
    if df['rvol'].iloc[-1] < DW_MIN_RVOL: return None
    
    # بدنه کندل شکست قوی
    body = df['close'].iloc[-1] - df['open'].iloc[-1]
    if body < df['atr'].iloc[-1] * DW_MIN_BODY_ATR: return None
    
    stop = lo3_price * 0.99
    height = h1_price - lo3_price
    tp1 = current_price + height
    tp2 = current_price + (height * 2)
    
    return {"entry": current_price, "stop": stop, "tp1": tp1, "tp2": tp2,
            "detail": f"Descending wedge breakout | 3 lower highs + 3 lower lows"}

def detect_flag_breakout(df):
    if len(df) < FB_IMPULSE_BARS + FB_FLAG_BARS + 5: return None
    
    # حرکت اولیه (Impulse)
    impulse_start = len(df) - FB_FLAG_BARS - FB_IMPULSE_BARS
    impulse_end = len(df) - FB_FLAG_BARS
    
    impulse_high = df['high'].iloc[impulse_start:impulse_end].max()
    impulse_low = df['low'].iloc[impulse_start:impulse_end].min()
    impulse_size = impulse_high - impulse_low
    atr = df['atr'].iloc[-1]
    
    if impulse_size < FB_MIN_IMPULSE_ATR * atr: return None
    
    # فشردگی (Flag)
    flag_high = df['high'].iloc[-FB_FLAG_BARS:].max()
    flag_low = df['low'].iloc[-FB_FLAG_BARS:].min()
    flag_range = flag_high - flag_low
    
    if flag_range > FB_MAX_FLAG_RANGE_ATR * atr: return None
    
    # آیا قیمت فعلی سقف پرچم را شکسته؟
    current_price = df['close'].iloc[-1]
    if current_price <= flag_high: return None
    
    # حجم قوی
    if df['rvol'].iloc[-1] < FB_MIN_RVOL: return None
    
    stop = flag_low * 0.99
    tp1 = current_price + impulse_size
    tp2 = current_price + (impulse_size * 2)
    
    return {"entry": current_price, "stop": stop, "tp1": tp1, "tp2": tp2,
            "detail": f"Flag breakout after {FB_IMPULSE_BARS}-bar impulse"}

# =========================================================
# MAIN LOGIC
# =========================================================

def analyze_swing_symbol(symbol):
    df = main_scanner.fetch_okx_candles(symbol, SWING_TIMEFRAME, SWING_OHLC_LIMIT)
    if df is None: return None
    
    df = main_scanner.add_indicators(df)
    if len(df) < 50: return None
    
    signals = []
    
    # بررسی هر سه استراتژی
    res = detect_double_bottom(df)
    if res: signals.append(("DOUBLE_BOTTOM", res))
    
    res = detect_descending_wedge(df)
    if res: signals.append(("DESCENDING_WEDGE", res))
    
    res = detect_flag_breakout(df)
    if res: signals.append(("FLAG_BREAKOUT", res))
    
    return {"symbol": symbol, "signals": signals}

def save_swing_log(symbol, signal_type, entry, sl, tp1, tp2):
    row = {
        "logged_at": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()),
        "symbol": symbol, "signal": signal_type,
        "entry": entry, "sl": sl, "tp1": tp1, "tp2": tp2,
        "status": "pending"
    }
    df = pd.DataFrame([row])
    if os.path.exists(SWING_LOG_FILE):
        df.to_csv(SWING_LOG_FILE, mode='a', header=False, index=False)
    else:
        df.to_csv(SWING_LOG_FILE, index=False)

def main():
    logger = main_scanner.logger
    logger.info("=" * 60)
    logger.info("STARTING SWING SCANNER (DAILY TIMEFRAME) - STRICT MODE")
    logger.info("=" * 60)
    
    # دریافت لیست ارزها
    symbols = main_scanner.get_okx_usdt_swaps()
    tickers = main_scanner.get_okx_tickers()
    selected = main_scanner.select_top_symbols(symbols, tickers)
    
    logger.info("SCANNING %d SYMBOLS in 1D timeframe", len(selected))
    
    from concurrent.futures import ThreadPoolExecutor, as_completed
    results = []
    with ThreadPoolExecutor(max_workers=SWING_MAX_WORKERS) as executor:
        futures = {executor.submit(analyze_swing_symbol, sym): sym for sym in selected}
        for future in as_completed(futures):
            sym = futures[future]
            try:
                res = future.result()
                if res and res["signals"]:
                    results.append(res)
            except Exception as e:
                logger.warning(f"Error analyzing {sym}: {e}")
    
    # پردازش سیگنال‌ها
    total_signals = 0
    for item in results:
        symbol = item["symbol"]
        for sig_type, sig_data in item["signals"]:
            logger.info(f"SIGNAL | {symbol} | {sig_type} | Entry: {sig_data['entry']}")
            send_swing_telegram(sig_type, symbol, sig_data["entry"], sig_data["stop"], sig_data["tp1"], sig_data["tp2"], sig_data["detail"])
            save_swing_log(symbol, sig_type, sig_data["entry"], sig_data["stop"], sig_data["tp1"], sig_data["tp2"])
            total_signals += 1
            time.sleep(0.5)
    
    logger.info("=" * 60)
    logger.info("SWING SCAN COMPLETED. Total signals: %d", total_signals)
    logger.info("=" * 60)

if __name__ == "__main__":
    main()
