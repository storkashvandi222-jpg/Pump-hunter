import os, time, json, logging
from datetime import datetime, timezone
from html import escape
from collections import Counter

import requests
import numpy as np
import pandas as pd

# TEST DUAL SCANNER V3.2 — LONG + SHORT + DAILY EXHAUSTION RADAR
# Signal filters retained from V3.1. Data handling/reporting fixes applied.

OKX = "https://www.okx.com"
BTC = "BTC-USDT-SWAP"
VERSION = "TEST_DUAL_SCANNER_V3_2"
SCAN_TOP = int(os.getenv("SCAN_TOP", "400"))
MIN_VOL = float(os.getenv("MIN_VOLUME_24H_USDT", "1000000"))
MIN_BODY_ATR = float(os.getenv("MIN_BODY_ATR", "0.5"))
MIN_RVOL = float(os.getenv("MIN_RVOL", "1.5"))
STOP_ATR = float(os.getenv("STOP_ATR", "0.2"))
MAX_SL_PCT = 0.08
TL_RSI_MIN = float(os.getenv("TL_RSI_MIN", "45"))
TL_MAX_DIST_EMA200 = float(os.getenv("TL_MAX_DIST_EMA200", "3.0"))
TS_RSI_MAX = float(os.getenv("TS_RSI_MAX", "55"))
TS_MAX_DIST_EMA200 = float(os.getenv("TS_MAX_DIST_EMA200", "3.0"))
TP1_R, TP2_R = 1.5, 3.0
HORIZONS = (1, 4, 24)
RADAR_HOUR = int(os.getenv("EXHAUSTION_REPORT_HOUR_UTC", "0"))
RADAR_MIN_SCORE = int(os.getenv("EXHAUSTION_MIN_SCORE", "50"))
RADAR_MAX_COINS = int(os.getenv("EXHAUSTION_MAX_COINS", "20"))
RADAR_STATE = os.getenv("EXHAUSTION_STATE_FILE", "exhaustion_report_state.json")
LOG_FILE = os.getenv("TEST_DUAL_LOG", "test_dual_signals.csv")
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

TF_MS = {"1H": 3600000, "4H": 14400000, "1D": 86400000}
BARS = {"1H": "1H", "4H": "4H", "1D": "1Dutc"}
SCAN_REF_MS = None

COLUMNS = """signal_id version logged_at symbol direction candle_ts candle_time_utc
signal_close entry_close next_open pullback_025_atr pullback_050_atr pullback_100_atr
price stop tp1 tp2 risk_pct rvol rsi atr body_atr body_pct upper_wick_pct lower_wick_pct
range_atr close_position vol_ma20 volume ema50_1h ema200_1h dist_ema50_1h_pct
dist_ema200_pct ema50_slope_1h_pct ema50_4h ema200_4h dist_ema50_4h_pct
ema50_slope_4h_pct ema50_1d ema200_1d dist_ema50_1d_pct ema50_slope_1d_pct
rsi_4h rsi_1d atr_pct btc_regime btc_score btc_close_1h btc_close_4h btc_close_1d
btc_ema50_1h btc_ema50_4h btc_ema50_1d trend_1d trend_4h session_utc hour_utc
structure_type entry_model out_1h out_4h out_24h r_1h r_4h r_24h
mfe_1h mae_1h mfe_4h mae_4h mfe_24h mae_24h mfe mae first_touch_24h
first_touch_bar_24h ambiguous_1h ambiguous_4h ambiguous_24h bars_to_tp1
bars_to_tp2 bars_to_sl data_complete_1h data_complete_4h data_complete_24h
status data_quality telegram_status""".split()

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("DUAL")
S = requests.Session()
S.headers.update({"User-Agent": "TestDualScanner/3.2", "Accept": "application/json"})


def f(x, default=0.0):
    try:
        x = float(x)
        return x if np.isfinite(x) else default
    except (TypeError, ValueError):
        return default


def api(path, params=None, retries=4):
    for n in range(retries):
        try:
            r = S.get(OKX + path, params=params, timeout=20)
            if r.status_code == 429:
                time.sleep(2 * (n + 1)); continue
            r.raise_for_status()
            j = r.json()
            if str(j.get("code", "0")) != "0":
                log.warning("OKX error %s: %s", path, j.get("msg")); return []
            return j.get("data", [])
        except Exception as e:
            if n == retries - 1: log.warning("API failed %s: %s", path, e)
            time.sleep(.6 * (n + 1))
    return []


def candles(inst, tf, limit=300, enforce=True):
    raw = api("/api/v5/market/candles", {"instId": inst, "bar": BARS[tf], "limit": str(min(limit, 300))})
    now = SCAN_REF_MS or int(time.time() * 1000)
    out = []
    for x in raw:
        if len(x) < 9 or str(x[8]) != "1": continue
        ts = int(f(x[0]))
        if ts <= 0 or ts + TF_MS[tf] > now: continue
        out.append([ts, f(x[1]), f(x[2]), f(x[3]), f(x[4]), f(x[5])])
    if not out: return None
    d = pd.DataFrame(out, columns=["timestamp", "open", "high", "low", "close", "volume"])
    d = d.sort_values("timestamp").drop_duplicates("timestamp").reset_index(drop=True)
    need = {"1H": 220, "4H": 220, "1D": 60}[tf]
    if len(d) < 30 or (enforce and len(d) < need): return None
    return d


def ema(s, n): return s.ewm(span=n, adjust=False).mean()


def rma(s, n):
    s = pd.Series(s, index=s.index, dtype=float)
    out = pd.Series(np.nan, index=s.index)
    seed = s.rolling(n, min_periods=n).mean()
    ix = np.flatnonzero(seed.notna().to_numpy())
    if not len(ix): return out
    k = int(ix[0]); out.iloc[k] = seed.iloc[k]
    for i in range(k + 1, len(s)):
        if np.isfinite(out.iloc[i-1]):
            out.iloc[i] = out.iloc[i-1] + (s.iloc[i] - out.iloc[i-1]) / n if np.isfinite(s.iloc[i]) else out.iloc[i-1]
    return out


def rsi(s, n=14):
    d = s.diff(); ag = rma(d.clip(lower=0), n); al = rma(-d.clip(upper=0), n)
    rs = ag / al.replace(0, np.nan)
    z = pd.Series(50.0, index=s.index)
    m = (ag > 0) & (al > 0); z.loc[m] = 100 - 100/(1 + rs.loc[m])
    z.loc[(ag > 0) & (al == 0)] = 100; z.loc[(ag == 0) & (al > 0)] = 0
    return z.fillna(50)


def indicators(d):
    d = d.copy()
    d["ema20"], d["ema50"], d["ema200"] = ema(d.close,20), ema(d.close,50), ema(d.close,200)
    d["rsi"], d["atr"] = rsi(d.close), rma(pd.concat([
        d.high-d.low, (d.high-d.close.shift()).abs(), (d.low-d.close.shift()).abs()
    ], axis=1).max(axis=1), 14)
    d["vol_ma20"] = d.volume.rolling(20, min_periods=20).mean()
    d["rvol"] = (d.volume / d.vol_ma20.replace(0, np.nan)).replace([np.inf,-np.inf],np.nan).fillna(0)
    d["ema50_slope_pct"] = (d.ema50 / d.ema50.shift(5)-1)*100
    d["atr_pct"] = d.atr / d.close * 100
    d["bullish"] = d.close > d.open
    return d.replace([np.inf,-np.inf], np.nan)


def pct(price, ref):
    return (price/ref-1)*100 if ref and np.isfinite(ref) else np.nan


def universe():
    swaps = [x["instId"] for x in api("/api/v5/public/instruments", {"instType":"SWAP"})
             if x.get("instId","").endswith("-USDT-SWAP") and x.get("settleCcy")=="USDT" and x.get("state")=="live"]
    ticks = {x["instId"]: f(x.get("volCcy24h"))*f(x.get("last")) for x in api("/api/v5/market/tickers", {"instType":"SWAP"})
             if x.get("instId","").endswith("-USDT-SWAP") and f(x.get("last"))>0}
    ranked = sorted([(s,ticks[s]) for s in swaps if ticks.get(s,0)>=MIN_VOL], key=lambda x:x[1], reverse=True)
    return [x[0] for x in ranked[:SCAN_TOP]] if SCAN_TOP>0 else [x[0] for x in ranked]


def btc_regime():
    ds = {tf:candles(BTC,tf,230 if tf!="1D" else 70,False) for tf in ("1H","4H","1D")}
    if any(v is None for v in ds.values()): return {"score":-1,"regime":"UNAVAILABLE"}
    ds = {k:indicators(v) for k,v in ds.items()}
    score = sum(bool(d.close.iloc[-1] > d.ema50.iloc[-1]) for d in ds.values())
    result = {"score":score,"regime":{3:"BULLISH",2:"MIXED-BULLISH",1:"WEAK",0:"BEARISH"}[score]}
    for tf,d in ds.items():
        key=tf.lower(); result["close_"+key]=f(d.close.iloc[-1]); result["ema50_"+key]=f(d.ema50.iloc[-1])
    return result


def session(ts):
    h = int(((ts+TF_MS["1H"])//TF_MS["1H"])%24)
    return ("ASIA" if h<7 else "LONDON" if h<13 else "NEW_YORK" if h<21 else "LATE"),h


def signal_data(last, d1h, d4h, d1d, btc, direction, stop, body):
    price=f(last.close); atrv=f(last.atr); risk=abs(price-stop); sess,hour=session(int(last.timestamp))
    tel={}
    op,hi,lo,cl=map(f,(last.open,last.high,last.low,last.close)); cr=max(hi-lo,0)
    tel.update(body_pct=abs(cl-op)/op*100 if op else np.nan,
      upper_wick_pct=max(hi-max(op,cl),0)/cr*100 if cr else np.nan,
      lower_wick_pct=max(min(op,cl)-lo,0)/cr*100 if cr else np.nan,
      range_atr=cr/atrv if atrv else np.nan, close_position=(cl-lo)/cr if cr else np.nan,
      signal_close=price, volume=f(last.volume), vol_ma20=f(last.vol_ma20),
      ema50_1h=f(last.ema50), ema200_1h=f(last.ema200),
      dist_ema50_1h_pct=pct(price,f(last.ema50)), ema50_slope_1h_pct=f(last.ema50_slope_pct,np.nan),
      ema50_4h=f(d4h.ema50.iloc[-1]), ema200_4h=f(d4h.ema200.iloc[-1]),
      dist_ema50_4h_pct=pct(f(d4h.close.iloc[-1]),f(d4h.ema50.iloc[-1])),
      ema50_slope_4h_pct=f(d4h.ema50_slope_pct.iloc[-1],np.nan),
      ema50_1d=f(d1d.ema50.iloc[-1]), ema200_1d=f(d1d.ema200.iloc[-1]),
      dist_ema50_1d_pct=pct(f(d1d.close.iloc[-1]),f(d1d.ema50.iloc[-1])),
      ema50_slope_1d_pct=f(d1d.ema50_slope_pct.iloc[-1],np.nan),
      rsi_4h=f(d4h.rsi.iloc[-1]), rsi_1d=f(d1d.rsi.iloc[-1]), atr_pct=f(last.atr_pct))
    return dict(price=price,candle_ts=int(last.timestamp),atr=atrv,rsi=f(last.rsi),rvol=f(last.rvol),
      body_atr=body/atrv,stop=stop,tp1=price+(risk*TP1_R if direction=="LONG" else -risk*TP1_R),
      tp2=price+(risk*TP2_R if direction=="LONG" else -risk*TP2_R),btc_regime=btc["regime"],
      btc_score=btc["score"],btc=btc,trend_1d="BULL" if d1d.close.iloc[-1]>d1d.ema50.iloc[-1] else "BEAR",
      trend_4h="BULL" if d4h.close.iloc[-1]>d4h.ema50.iloc[-1] else "BEAR",
      session=sess,hour_utc=hour,dist_ema200_pct=pct(price,f(last.ema200,np.nan)),
      structure_type="BULL_ENGULF" if direction=="LONG" else "BEAR_ENGULF",telemetry=tel)


def detect(d1h,d4h,d1d,btc,direction):
    last,prev=d1h.iloc[-1],d1h.iloc[-2]; price=f(last.close); av=f(last.atr)
    if price<=0 or av<=0: return None
    if direction=="LONG":
        body=price-f(last.open); prevbody=f(prev.close)-f(prev.open)
        if not(body>0 and prevbody<0 and price>f(prev.open) and f(last.open)<f(prev.close)): return None
        if f(last.rsi)<TL_RSI_MIN: return None
        if not(f(d1d.close.iloc[-1])>f(d1d.ema50.iloc[-1]) and f(d4h.close.iloc[-1])>f(d4h.ema50.iloc[-1])): return None
        stop=min(f(last.low),f(prev.low))-STOP_ATR*av
        if not(price>stop>0) or (price-stop)/price>MAX_SL_PCT: return None
        if np.isfinite(pct(price,f(last.ema200,np.nan))) and pct(price,f(last.ema200,np.nan))>TL_MAX_DIST_EMA200: return None
    else:
        body=f(last.open)-price; prevbody=f(prev.close)-f(prev.open)
        if not(body>0 and prevbody>0 and price<f(prev.open) and f(last.open)>f(prev.close)): return None
        if f(last.rsi)>TS_RSI_MAX: return None
        if not(f(d1d.close.iloc[-1])<f(d1d.ema50.iloc[-1]) and f(d4h.close.iloc[-1])<f(d4h.ema50.iloc[-1])): return None
        stop=max(f(last.high),f(prev.high))+STOP_ATR*av
        if not(stop>price>0) or (stop-price)/price>MAX_SL_PCT: return None
        if np.isfinite(pct(price,f(last.ema200,np.nan))) and pct(price,f(last.ema200,np.nan)) < -TS_MAX_DIST_EMA200: return None
    avg=float(np.nanmean(d1h.atr.to_numpy()[-50:]))
    if not(np.isfinite(avg) and av>avg and body>=MIN_BODY_ATR*av and f(last.rvol)>=MIN_RVOL): return None
    return signal_data(last,d1h,d4h,d1d,btc,direction,stop,body)


# ---------- Exhaustion radar: informational only; never emits trade signals ----------

def pivots(arr,left=3,right=3,low=True):
    out=[]
    for i in range(left,len(arr)-right):
        w=arr[i-left:i+right+1]
        if (arr[i]==np.min(w) if low else arr[i]==np.max(w)) and np.sum(w==arr[i])==1: out.append(i)
    return out


def exhaustion_score(d):
    if d is None or len(d)<60: return 0,[]
    score,reasons=0,[]
    tail=d.tail(60).reset_index(drop=True)
    p=pivots(tail.low.to_numpy())
    if len(p)>=2:
        a,b=p[-2],p[-1]
        if tail.low.iloc[b]<tail.low.iloc[a] and tail.rsi.iloc[b]>tail.rsi.iloc[a]:
            score+=30; reasons.append("bullish_divergence")
    ph=pivots(d.high.to_numpy(),low=False)
    if ph:
        level=f(d.high.iloc[ph[-1]])
        if f(d.close.iloc[-1])>level and f(d.close.iloc[-2])<=level:
            score+=25; reasons.append("BOS")
    recent=d.tail(5)
    if ((recent.rvol>2.0)&(recent.bullish)).any():
        score+=20; reasons.append("bullish_volume_climax")
    e7,e24=ema(d.close,7),ema(d.close,24)
    if any(e7.iloc[-i]>e24.iloc[-i] and e7.iloc[-i-1]<=e24.iloc[-i-1] for i in (1,2,3)):
        score+=25; reasons.append("EMA7_24_cross")
    return score,reasons


def radar_state():
    try:
        with open(RADAR_STATE,encoding="utf-8") as fobj: return json.load(fobj)
    except (OSError,ValueError): return {}


def send_telegram(msg):
    if not TOKEN or not CHAT_ID:
        log.warning("Telegram credentials missing"); return False
    for n in range(3):
        try:
            r=S.post(f"https://api.telegram.org/bot{TOKEN}/sendMessage",
              json={"chat_id":CHAT_ID,"text":msg,"parse_mode":"HTML","disable_web_page_preview":True},timeout=20)
            if r.status_code==429: time.sleep(2*(n+1)); continue
            r.raise_for_status()
            if r.json().get("ok"): return True
            log.warning("Telegram response not OK: %s",r.text[:250])
        except Exception as e: log.warning("Telegram attempt %s failed: %s",n+1,e)
        time.sleep(1.5*(n+1))
    return False


def daily_radar(symbols,btc,day):
    state=radar_state()
    if state.get("last_report_date")==day:
        log.info("Radar already sent for %s",day); return
    found=[]
    for n,symbol in enumerate(symbols,1):
        try:
            d=candles(symbol,"1H",300,False)
            if d is not None:
                score,reasons=exhaustion_score(indicators(d))
                if score>=RADAR_MIN_SCORE: found.append((symbol,score,reasons))
        except Exception as e: log.warning("Radar %s: %s",symbol,e)
        if n%25==0: log.info("Radar progress %s/%s",n,len(symbols))
    found.sort(key=lambda x:x[1],reverse=True)
    lines=["🌅 <b>DAILY BEARISH EXHAUSTION RADAR</b>",
      f"₿ BTC: <b>{escape(btc['regime'])}</b> ({btc['score']}/3)",
      f"⏰ {datetime.now(timezone.utc):%Y-%m-%d %H:%M UTC}",""]
    if found:
        lines.append(f"🟡 <b>{len(found)} ارز با نشانه‌های احتمالی تضعیف روند نزولی:</b>")
        for sym,score,why in found[:RADAR_MAX_COINS]:
            lines.append(f"⭐ <b>{escape(sym.replace('-USDT-SWAP',''))}</b> | {score}/100 | {', '.join(why)}")
        if len(found)>RADAR_MAX_COINS: lines.append(f"... و {len(found)-RADAR_MAX_COINS} ارز دیگر")
    else: lines.append("✅ امروز ارزی با امتیاز کافی پیدا نشد.")
    lines += ["","⚠️ این رادار فقط اطلاع‌رسانی است؛ سیگنال خرید یا LONG نیست."]
    if send_telegram("\n".join(lines)):
        state.update(last_report_date=day,last_report_sent_at_utc=datetime.now(timezone.utc).isoformat())
        tmp=RADAR_STATE+".tmp"
        with open(tmp,"w",encoding="utf-8") as fo: json.dump(state,fo,ensure_ascii=False,indent=2)
        os.replace(tmp,RADAR_STATE)
        log.info("Daily radar sent: %s candidates",len(found))


# ---------- Logging and outcome tracking ----------

def load_log():
    if not os.path.exists(LOG_FILE): return pd.DataFrame(columns=COLUMNS)
    d=pd.read_csv(LOG_FILE)
    for c in COLUMNS:
        if c not in d: d[c]=""
    return d[COLUMNS]


def save_log(d):
    tmp=LOG_FILE+".tmp"; d.reindex(columns=COLUMNS).to_csv(tmp,index=False); os.replace(tmp,LOG_FILE)


def sid(symbol,ts,direction): return f"{symbol}|{direction}|{int(ts)}"


def log_signal(frame,symbol,sig,direction,sent):
    ts=int(sig["candle_ts"]); price=f(sig["price"]); av=f(sig["atr"]); btc=sig["btc"]
    row={c:"" for c in COLUMNS}
    row.update(signal_id=sid(symbol,ts,direction),version=VERSION,
      logged_at=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),symbol=symbol,direction=direction,
      candle_ts=ts,candle_time_utc=pd.Timestamp(ts+TF_MS["1H"],unit="ms",tz="UTC").strftime("%Y-%m-%d %H:%M"),
      signal_close=price,entry_close=price,next_open=np.nan,price=price,stop=sig["stop"],tp1=sig["tp1"],tp2=sig["tp2"],
      risk_pct=abs(price-sig["stop"])/price*100,rvol=sig["rvol"],rsi=sig["rsi"],atr=av,body_atr=sig["body_atr"],
      dist_ema200_pct=sig["dist_ema200_pct"],btc_regime=sig["btc_regime"],btc_score=sig["btc_score"],
      trend_1d=sig["trend_1d"],trend_4h=sig["trend_4h"],session_utc=sig["session"],hour_utc=sig["hour_utc"],
      structure_type=sig["structure_type"],entry_model="SIGNAL_CLOSE",status="pending",data_quality="WAITING",
      telegram_status="SENT" if sent else "FAILED",data_complete_1h=0,data_complete_4h=0,data_complete_24h=0)
    row.update(pullback_025_atr=price+(-1 if direction=="LONG" else 1)*.25*av,
      pullback_050_atr=price+(-1 if direction=="LONG" else 1)*.50*av,
      pullback_100_atr=price+(-1 if direction=="LONG" else 1)*1.00*av)
    row.update(sig["telemetry"])
    for tf in ("1h","4h","1d"):
        row["btc_close_"+tf]=btc.get("close_"+tf,""); row["btc_ema50_"+tf]=btc.get("ema50_"+tf,"")
    return pd.concat([frame,pd.DataFrame([row])],ignore_index=True)


def directional_return(direction,entry,close):
    if entry<=0 or close<=0: return np.nan
    return (close/entry-1)*100 if direction=="LONG" else (entry/close-1)*100


def excursion(direction,entry,w):
    if w.empty or entry<=0: return np.nan,np.nan
    if direction=="LONG": return round((w.high.max()/entry-1)*100,4),round((w.low.min()/entry-1)*100,4)
    return round((entry/w.low.min()-1)*100,4),round((entry/w.high.max()-1)*100,4)


def classify(direction,stop,tp1,tp2,w):
    bt={"SL":"","TP1":"","TP2":""}
    for k,c in enumerate(w.itertuples(index=False),1):
        hi,lo=float(c.high),float(c.low)
        sl,tp1hit,tp2hit=(lo<=stop,hi>=tp1,hi>=tp2) if direction=="LONG" else (hi>=stop,lo<=tp1,lo<=tp2)
        for key,hit in (("SL",sl),("TP1",tp1hit),("TP2",tp2hit)):
            if hit and bt[key]=="": bt[key]=k
        if sl and (tp1hit or tp2hit): return "AMBIGUOUS",1,k,bt
        if sl: return "SL",0,k,bt
        if tp1hit: return "TP1",0,k,bt
        if tp2hit: return "TP2",0,k,bt
    return "NONE",0,"",bt


def update_outcomes():
    d=load_log()
    if d.empty: return
    d["candle_ts"]=pd.to_numeric(d.candle_ts,errors="coerce")
    now=int(time.time()*1000); cache={}; changed=False
    for ix,row in d.iterrows():
        if str(row.status)=="done" or pd.isna(row.candle_ts): continue
        ts=int(row.candle_ts); sym=str(row.symbol); direction=str(row.direction).upper()
        entry,stop,tp1,tp2=map(f,(row.price,row.stop,row.tp1,row.tp2))
        if min(entry,stop,tp1,tp2)<=0:
            d.at[ix,"data_quality"]="INVALID_LEVELS"; changed=True; continue
        if sym not in cache:
            cache[sym]=candles(sym,"1H",300,False); time.sleep(.08)
        c=cache[sym]
        if c is None: d.at[ix,"data_quality"]="NO_CANDLE_DATA"; changed=True; continue
        after=c[c.timestamp>=ts+TF_MS["1H"]].sort_values("timestamp").reset_index(drop=True)
        for h in HORIZONS:
            if now<ts+(h+1)*TF_MS["1H"]: continue
            w=after[after.timestamp<=ts+h*TF_MS["1H"]].head(h)
            complete=(len(w)==h and int(w.timestamp.iloc[0])==ts+TF_MS["1H"] and
                      bool(np.all(np.diff(w.timestamp.to_numpy())==TF_MS["1H"])))
            d.at[ix,f"data_complete_{h}h"]=int(complete)
            if not complete:
                d.at[ix,"data_quality"]="INCOMPLETE_CANDLES"; continue
            d.at[ix,f"r_{h}h"]=round(directional_return(direction,entry,f(w.close.iloc[-1])),4)
            mfe,mae=excursion(direction,entry,w)
            d.at[ix,f"mfe_{h}h"],d.at[ix,f"mae_{h}h"]=mfe,mae
            outcome,amb,first,bt=classify(direction,stop,tp1,tp2,w)
            d.at[ix,f"out_{h}h"],d.at[ix,f"ambiguous_{h}h"]=outcome,amb
            if h==24:
                d.at[ix,"first_touch_24h"],d.at[ix,"first_touch_bar_24h"]=outcome,first
                d.at[ix,"bars_to_sl"],d.at[ix,"bars_to_tp1"],d.at[ix,"bars_to_tp2"]=bt["SL"],bt["TP1"],bt["TP2"]
                d.at[ix,"mfe"],d.at[ix,"mae"]=mfe,mae
        if str(d.at[ix,"data_complete_24h"])=="1":
            d.at[ix,"status"]="done"; d.at[ix,"data_quality"]="OK"
        else: d.at[ix,"status"]="pending"
        changed=True
    if changed: save_log(d); log.info("Outcomes updated")


# ---------- Candle synchronization and main ----------

def wait_close(max_wait=180):
    now=int(time.time()*1000); hour=TF_MS["1H"]
    next_boundary=(now//hour+1)*hour
    expected=next_boundary if next_boundary-now<=180000 else (now//hour)*hour
    expected_open=expected-hour
    deadline=time.time()+max_wait+max(0,(expected-now)/1000)
    while time.time()<deadline:
        raw=api("/api/v5/market/candles",{"instId":BTC,"bar":"1H","limit":"3"},2)
        if any(len(x)>=9 and str(x[8])=="1" and int(f(x[0]))==expected_open for x in raw): return expected
        time.sleep(3)
    log.warning("Candle sync timeout; using expected completed boundary")
    return expected


def fmt(x):
    x=f(x)
    if x<=0:return "N/A"
    if x>=1000:return f"{x:,.1f}"
    if x>=1:return f"{x:.4f}".rstrip("0").rstrip(".")
    return f"{x:.4g}"


def message(symbol,sig,direction):
    base=escape(symbol.replace("-USDT-SWAP",""))
    risk=abs(sig["price"]-sig["stop"])
    pct=lambda x:(x/sig["price"]-1)*100
    rr=lambda x:abs(x-sig["price"])/risk if risk else 0
    em="🟢" if direction=="LONG" else "🔴"
    return "\n".join([f"{em} <b>TEST {direction}</b> | 1H",
      f'🔵 <a href="https://www.okx.com/trade-swap/{escape(symbol.lower())}">{base}</a>',"",
      f"📍 Entry: <code>{fmt(sig['price'])}</code>",
      f"🛑 SL: <code>{fmt(sig['stop'])}</code> ({pct(sig['stop']):+.2f}%)",
      f"🎯 TP1: <code>{fmt(sig['tp1'])}</code> ({pct(sig['tp1']):+.2f}%) | {rr(sig['tp1']):.2f}R",
      f"🎯 TP2: <code>{fmt(sig['tp2'])}</code> ({pct(sig['tp2']):+.2f}%) | {rr(sig['tp2']):.2f}R","",
      f"📊 RVOL {sig['rvol']:.2f}x | RSI {sig['rsi']:.1f} | Body {sig['body_atr']:.2f} ATR",
      f"📅 4H + 1D aligned | {sig['session']} ({sig['hour_utc']:02d}:00 UTC)",
      f"₿ BTC: {sig['btc_regime']} ({sig['btc_score']}/3)"])



def retry_failed_telegram(frame):
    """Retry delivery for logged signals whose first Telegram send failed."""
    if frame.empty or "telegram_status" not in frame.columns:
        return frame
    failed = frame.index[frame["telegram_status"].astype(str) == "FAILED"].tolist()
    changed = False
    for ix in failed:
        row = frame.loc[ix]
        sig = {
            "price": f(row["price"]), "stop": f(row["stop"]),
            "tp1": f(row["tp1"]), "tp2": f(row["tp2"]),
            "rvol": f(row["rvol"]), "rsi": f(row["rsi"]),
            "body_atr": f(row["body_atr"]), "session": str(row["session_utc"]),
            "hour_utc": int(f(row["hour_utc"])),
            "btc_regime": str(row["btc_regime"]), "btc_score": int(f(row["btc_score"]))
        }
        if send_telegram(message(str(row["symbol"]), sig, str(row["direction"]))):
            frame.at[ix, "telegram_status"] = "SENT"
            changed = True
    if changed:
        save_log(frame)
    return frame


def scan():
    global SCAN_REF_MS
    SCAN_REF_MS=wait_close()
    log.info("SCAN REF %s",pd.Timestamp(SCAN_REF_MS,unit="ms",tz="UTC"))
    btc=btc_regime(); symbols=universe()
    log.info("BTC %s (%s/3) | Universe %s",btc["regime"],btc["score"],len(symbols))
    d=load_log()
    d=retry_failed_telegram(d)
    known=set(d.signal_id.astype(str)) if not d.empty else set()
    new=[]; stats=Counter()
    for n,sym in enumerate(symbols,1):
        try:
            a,b,c=(candles(sym,tf) for tf in ("1H","4H","1D"))
            if any(x is None for x in (a,b,c)): stats["no_data"]+=1; continue
            a,b,c=indicators(a),indicators(b),indicators(c)
            for direction in ("LONG","SHORT"):
                sig=detect(a,b,c,btc,direction)
                if sig:
                    key=sid(sym,sig["candle_ts"],direction)
                    if key not in known: new.append((sym,sig,direction)); known.add(key)
                    else: stats["duplicate"]+=1
            if not any(detect(a,b,c,btc,x) for x in ("LONG","SHORT")): stats["no_signal"]+=1
        except Exception as e: stats["errors"]+=1; log.warning("%s: %s",sym,e)
        if n%25==0: log.info("Progress %s/%s; new=%s",n,len(symbols),len(new))
    log.info("Scan stats: %s",dict(stats))
    for sym,sig,direction in new:
        sent=send_telegram(message(sym,sig,direction))
        d=log_signal(d,sym,sig,direction,sent)
        log.info("%s %s %s", "SENT" if sent else "SEND FAILED",direction,sym)
    if new: save_log(d)


def main():
    log.info("===== %s =====",VERSION)
    try: update_outcomes()
    except Exception: log.exception("Outcome update failed")
    now=datetime.now(timezone.utc)
    if now.hour==RADAR_HOUR:
        try:
            symbols=universe(); btc=btc_regime()
            daily_radar(symbols,btc,now.strftime("%Y-%m-%d"))
        except Exception: log.exception("Daily radar failed")
    scan()
    log.info("DONE")


if __name__=="__main__":
    main()
