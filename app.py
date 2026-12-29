import os, re, gc, json, time, math, hashlib, threading
from collections import deque, defaultdict
from datetime import datetime, timedelta, timezone
import numpy as np
import requests
from flask import Flask, request, redirect, jsonify, render_template_string, session, send_file

try:
    from fyers_apiv3.FyersWebsocket import data_ws
except Exception:
    data_ws = None

try:
    from sklearn.ensemble import HistGradientBoostingClassifier, ExtraTreesClassifier
    from sklearn.mixture import GaussianMixture
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
except Exception:
    HistGradientBoostingClassifier = ExtraTreesClassifier = GaussianMixture = LogisticRegression = StandardScaler = None

app = Flask(__name__)
APP_PASSWORD = os.environ.get("APP_PASSWORD", "").strip()
app.secret_key = hashlib.sha256((APP_PASSWORD + "quantflow_v95_secret").encode()).hexdigest()

CONFIG_FILE = "fyers_config.json"
SHARE_FILE = "share_state.json"
TRENDING_OI_FILE = "trending_oi_log.json"
API_USAGE_FILE = "api_usage.json"
MONTHLY_MAP_FILE = "monthly_map.json"
IST = timezone(timedelta(hours=5, minutes=30))
BASE = "https://api-t1.fyers.in"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"

NSE_HOLIDAYS = {
    "2026-12-25", "2027-01-26", "2027-03-04", "2027-03-26",
    "2027-04-14", "2027-05-01", "2027-08-15", "2027-10-02"
}

INDEX = {
    "NIFTY": "NSE:NIFTY50-INDEX",
    "BANKNIFTY": "NSE:NIFTYBANK-INDEX",
    "FINNIFTY": "NSE:FINNIFTY-INDEX",
    "SENSEX": "BSE:SENSEX-INDEX"
}

# Dynamic OI threshold multiplier relative to Nifty 50 contract quantities
OI_SCALE = {
    "NIFTY": 1.0,
    "BANKNIFTY": 0.35,
    "FINNIFTY": 0.25,
    "SENSEX": 0.20
}

HEAVYWEIGHTS = {
    "NIFTY": ["HDFCBANK", "RELIANCE", "ICICIBANK", "INFY", "TCS", "BHARTIARTL"],
    "BANKNIFTY": ["HDFCBANK", "ICICIBANK", "SBIN", "KOTAKBANK", "AXISBANK", "INDUSINDBK"],
    "FINNIFTY": ["HDFCBANK", "ICICIBANK", "BAJFINANCE", "SBIN", "KOTAKBANK", "AXISBANK"],
    "SENSEX": ["HDFCBANK", "RELIANCE", "ICICIBANK", "INFY", "BHARTIARTL", "LT"]
}

SECTOR = {s: k for k, v in {
    "BANK": "HDFCBANK ICICIBANK SBIN KOTAKBANK AXISBANK INDUSINDBK BANKBARODA PNB CANBK AUBANK FEDERALBNK IDFCFIRSTB BANDHANBNK UNIONBANK INDIANB RBLBANK YESBANK",
    "IT": "TCS INFY HCLTECH WIPRO TECHM LTIM PERSISTENT COFORGE MPHASIS OFSS KPITTECH TATAELXSI LTTS CYIENT BSOFT",
    "AUTO": "TATAMOTORS M&M MARUTI BAJAJ-AUTO EICHERMOT HEROMOTOCO TVSMOTOR ASHOKLEY BHARATFORG MOTHERSON BOSCHLTD EXIDEIND SONACOMS TIINDIA BALKRISIND MRF",
    "PHARMA": "SUNPHARMA DRREDDY CIPLA DIVISLAB LUPIN AUROPHARMA BIOCON ALKEM TORNTPHARM ZYDUSLIFE GLENMARK LAURUSLABS APOLLOHOSP MAXHEALTH",
    "METAL": "TATASTEEL JSWSTEEL HINDALCO VEDL JINDALSTEL NMDC SAIL NATIONALUM HINDCOPPER APLAPOLLO JSL",
    "ENERGY": "RELIANCE ONGC NTPC POWERGRID COALINDIA BPCL IOC GAIL TATAPOWER ADANIGREEN JSWENERGY NHPC OIL TORNTPOWER IREDA",
    "FMCG": "ITC HINDUNILVR NESTLEIND BRITANNIA TATACONSUM DABUR GODREJCP MARICO COLPAL VBL UNITDSPR TITAN TRENT DMART",
    "REALTY": "DLF GODREJPROP OBEROIRLTY LODHA PRESTIGE PHOENIXLTD BRIGADE",
    "FINANCE": "BAJFINANCE BAJAJFINSV CHOLAFIN SHRIRAMFIN MUTHOOTFIN SBILIFE HDFCLIFE JIOFIN LICHSGFIN PFC RECLTD SBICARD LTF BSE CDSL MCX ANGELONE",
    "INFRA": "LT ULTRACEMCO GRASIM AMBUJACEM ADANIPORTS ADANIENT INDIGO IRCTC RVNL HAL BEL BHEL SIEMENS ABB CUMMINSIND"
}.items() for s in v.split()}

WEIGHT = {"Buying": 0.5, "Writing": -1, "Covering": 1, "Exit": -0.5}

S = {"rows": [], "sectors": [], "err": "", "at": "", "fno": {}, "idx_fut": {}, "fno_date": "", "nifty": 0.0}
STRUCT = {"running": False, "msg": "Auto-runs at 3:35 PM IST (or click Scan Weekly + 3H)", "rows": [], "at": ""}
REV = {
    "running": False, "monthly_running": False,
    "msg": "APEX M+W+D Reversal Engine (1–5D Option Swing • Calibrated 3-Model ML + 3-Layer OI Buildup)",
    "mode": "IDLE", "at": "", "bull": [], "bear": [],
    "bull_hr": "", "bear_hr": "", "monthly_status": ""
}
REV_MODEL = {
    "date": "", "bull_fn": None, "bear_fn": None,
    "bull_fast_fn": None, "bear_fast_fn": None,
    "bull_hr": "", "bear_hr": "", "bull_edge": False, "bear_edge": False,
    "bull_base": 0.35, "bear_base": 0.35
}
MONTHLY_MAP = {}
NIFTY_DAILY_CACHE = {"date": "", "bars": []}
OI_DETAIL_CACHE = {}
FUT_5D_CACHE = {}
H1_SNIPER = {
    "running": False, "at": "", "mode": "IDLE",
    "msg": "D / 1H Swing Sniper (Weekly/Daily Zone + 1H Sweep + Futures OI + 1:2 Meta-ML)",
    "bull": [], "bear": [], "bull_hr": "", "bear_hr": "", "scanned_syms": 0
}
H1_MODEL = {"date": "", "bull_fn": None, "bear_fn": None, "bull_name": "", "bear_name": "", "bull_hr": "", "bear_hr": ""}
REGIME = {
    "running": False, "at": "",
    "msg": "GMM Regime ML + 3-Model Ensemble Squeeze ML: Click 'Scan Regime & Squeeze' (auto-runs 3:35 PM IST).",
    "regime": None, "squeezes": [], "sq_hr": ""
}
AI_PULSE = {
    "running": False, "text": "", "at": "", "ts": 0.0, "source": "",
    "bias": "NEUTRAL", "msg": "Auto-generating live market briefing..."
}

SHARE_STATE = {"on": False}
LIVE_OHLC = {}
DAILY_CACHE = {}
H1_CACHE = {}
WEEKLY_MAP = {}
M15_CACHE = {}
DESK_CACHE = {}
HW_SPARK_CACHE = {}
API_USAGE = {'date': '', 'count': 0, 'limit_hit_until': 0.0, 'last_err': ''}
API_USAGE_LOCK = threading.Lock()
TRENDING_OI = {"session_date": "", "series": {}}
TRENDING_LOCK = threading.Lock()
EOD_DONE = {"date": ""}
PRELOAD_DONE = {"date": "", "running": False}
LAST_RUN = {"desk": 0.0, "sector": 0.0, "pulse": 0.0, "rev": 0.0, "h1": 0.0, "h3": 0.0}
LOCK, LAST, REQ_WINDOW = threading.Lock(), [0.0], deque()
HEAVY_SCAN_LOCK = threading.Lock()
POLLER_LOCK = threading.Lock()
POLLER_STARTED = [False]
FREEZE_BG_UNTIL = [0.0]

# ---------- WEBSOCKET LIVE TICK ENGINE (SPOT ONLY, LITEMODE=FALSE) ----------
LIVE_TICKS = {}
LIVE_QUOTE_CACHE = {}
WS_STATE = {"client": None, "connected": False, "token": "", "subs": set()}
WS_LOCK = threading.Lock()

now = lambda: datetime.now(IST)
today = lambda: now().strftime("%Y-%m-%d")
clamp = lambda x, a=-1.0, b=1.0: max(a, min(b, x))

def fmt_lakh(val):
    if val is None:
        return "–"
    lakh = float(val) / 100000.0
    sign = "+" if lakh > 0 else ""
    return f"{sign}{lakh:.2f} L"

# ---------- SHARE ON/OFF + ADMIN LOCK ----------
def atomic_json_write(path, data):
    tmp = path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f)
        os.replace(tmp, path)
    except Exception:
        pass


def purge_heavy_ram(freeze_sec=1800):
    """Free all heavy caches & sklearn models so Render 512MB stays safe during 9:30 Train / 3Y Map."""
    FREEZE_BG_UNTIL[0] = max(FREEZE_BG_UNTIL[0], time.time() + freeze_sec)
    PRELOAD_DONE["date"] = today()
    for store in (DAILY_CACHE, H1_CACHE, M15_CACHE, DESK_CACHE, HW_SPARK_CACHE, OI_DETAIL_CACHE, FUT_5D_CACHE, WEEKLY_MAP, LIVE_QUOTE_CACHE):
        store.clear()
    NIFTY_DAILY_CACHE["bars"] = []
    REV_MODEL.update(date="", bull_fn=None, bear_fn=None, bull_fast_fn=None, bear_fast_fn=None)
    H1_MODEL.update(date="", bull_fn=None, bear_fn=None)
    REGIME["squeezes"] = []
    gc.collect()
    gc.collect()

def prune_old_caches():
    """Keep Render RAM lean by dropping stale previous-day cache entries."""
    td = today()
    for store in (DAILY_CACHE, H1_CACHE, DESK_CACHE, HW_SPARK_CACHE, OI_DETAIL_CACHE, FUT_5D_CACHE):
        for k in [k for k in list(store.keys()) if isinstance(k, tuple) and k and k[0] != td]:
            store.pop(k, None)

def load_share_state():
    if os.path.exists(SHARE_FILE):
        try:
            with open(SHARE_FILE, "r") as f:
                SHARE_STATE["on"] = bool(json.load(f).get("on", False))
        except Exception:
            pass

def save_share_state():
    atomic_json_write(SHARE_FILE, SHARE_STATE)

load_share_state()

def pwd_hash():
    return hashlib.sha256(APP_PASSWORD.encode()).hexdigest()

def is_admin():
    if not APP_PASSWORD:
        return True
    return session.get("auth_hash") == pwd_hash()

@app.before_request
def require_access():
    ensure_poller_running()
    p_low = (request.path or "").lower()
    if p_low.startswith("/o930") and ("train" in p_low or request.args.get("job") == "train"):
        purge_heavy_ram(2100)
    if not APP_PASSWORD:
        return
    if request.path in ("/health", "/login", "/logout", "/callback"):
        return
    if is_admin():
        return
    if request.path in ("/save_keys", "/api/toggle_share"):
        return jsonify(error="Admin only."), 403
    if SHARE_STATE["on"]:
        return
    if request.path.startswith("/api/") or request.path in ("/pro/data", "/o930/data"):
        return jsonify(error="Dashboard is currently private."), 401
    return redirect("/login")


@app.after_request
def patch_o930_safety(resp):
    try:
        if request.path == "/o930" and resp.content_type and "text/html" in resp.content_type:
            body = resp.get_data(as_text=True)
            guard_js = """
<script>
(function(){
  const _origRun = window.run;
  if(typeof _origRun === 'function'){
    window.run = async function(j){
      if(j === 'train'){
        const loaded = (document.getElementById('modTag') && /Loaded/i.test(document.getElementById('modTag').textContent || ''));
        const msg = loaded
          ? '9:30 Model is ALREADY loaded! Retraining uses ~880 FYERS API calls (~6-7 min). Still retrain?'
          : 'Start 9:30 Radar Model Training? Uses ~880 FYERS API calls (~6-7 min). Best run after 3:35 PM or with fresh quota.';
        if(!confirm(msg)) return;
        try { await fetch('/api/free_ram', {method:'POST'}); } catch(e){}
      }
      return _origRun(j);
    };
  }
})();
</script></body>"""
            if "</body>" in body and "_origRun" not in body:
                body = body.replace("Home (v9.5)", "Home (v9.9)").replace("</body>", guard_js, 1)
                resp.set_data(body)
        elif request.path == "/o930/data" and resp.content_type and "application/json" in resp.content_type:
            raw = resp.get_data(as_text=True)
            d = json.loads(raw)
            rem = int(max(0, API_USAGE.get("limit_hit_until", 0) - time.time()))
            if rem > 0 and API_USAGE.get("count", 0) < 3600 and "Need ~900 API calls" in str(d.get("msg", "")):
                mins = max(1, (rem + 59) // 60)
                err_txt = API_USAGE.get("last_err") or "FYERS quota/rate pause"
                d["msg"] = f"FYERS cooldown active ({mins}m left • {err_txt}). Wait or click Fyers Login to clear."
                resp.set_data(json.dumps(d))
    except Exception:
        pass
    return resp

LOGIN_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>QuantFlow Login</title>
<style>
  *{box-sizing:border-box;font-family:system-ui,-apple-system,sans-serif}
  body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;background:#0f172a;color:#f8fafc;padding:16px}
  .box{width:100%;max-width:340px;background:#1e293b;border:1px solid #334155;border-radius:14px;padding:22px;box-shadow:0 10px 25px rgba(0,0,0,.35)}
  h2{margin:0 0 6px;font-size:20px} h2 span{color:#38bdf8}
  p{margin:0 0 16px;font-size:12.5px;color:#94a3b8}
  input{width:100%;padding:10px 12px;border:1px solid #475569;border-radius:8px;background:#0f172a;color:#fff;font-size:14px;margin-bottom:12px}
  button{width:100%;padding:10px;border:none;border-radius:8px;background:#0284c7;color:#fff;font-weight:700;font-size:14px;cursor:pointer}
  .err{color:#f87171;font-size:12px;margin-bottom:10px;font-weight:600}
</style>
</head>
<body>
  <div class="box">
    <h2>Quant<span>Flow</span> &#128274;</h2>
    <p>Private Trading Terminal (Sharing is OFF). Admin password required.</p>
    {% if err %}<div class="err">{{ err }}</div>{% endif %}
    <form method="POST">
      <input type="password" name="password" placeholder="Enter Admin Password" autofocus required>
      <button type="submit">Unlock Dashboard</button>
    </form>
  </div>
</body>
</html>"""

@app.route("/login", methods=["GET", "POST"])
def login():
    if not APP_PASSWORD:
        return redirect("/")
    err = ""
    if request.method == "POST":
        if request.form.get("password", "").strip() == APP_PASSWORD:
            session["auth_hash"] = pwd_hash()
            session.permanent = True
            return redirect("/")
        err = "Wrong password. Try again."
    return render_template_string(LOGIN_PAGE, err=err)

@app.route("/logout")
def logout():
    session.clear()
    return redirect("/login")

@app.route("/api/toggle_share", methods=["POST"])
def api_toggle_share():
    if not is_admin():
        return jsonify(error="Admin only"), 403
    SHARE_STATE["on"] = not SHARE_STATE["on"]
    save_share_state()
    return jsonify(on=SHARE_STATE["on"])

def is_trading_day(dt):
    return dt.weekday() < 5 and dt.strftime("%Y-%m-%d") not in NSE_HOLIDAYS

# ---------- TRENDING OI PERSISTENCE ----------
def load_trending_oi():
    if os.path.exists(TRENDING_OI_FILE):
        try:
            with open(TRENDING_OI_FILE, "r") as f:
                data = json.load(f)
                if isinstance(data, dict) and "series" in data:
                    TRENDING_OI["session_date"] = data.get("session_date", "")
                    TRENDING_OI["series"] = data.get("series", {})
        except Exception:
            pass

def save_trending_oi():
    atomic_json_write(TRENDING_OI_FILE, TRENDING_OI)

def maybe_reset_trending_oi():
    t = now()
    td = t.strftime("%Y-%m-%d")
    hm = t.strftime("%H:%M")
    with TRENDING_LOCK:
        if is_trading_day(t) and hm >= "09:15" and TRENDING_OI.get("session_date") != td:
            TRENDING_OI["session_date"] = td
            TRENDING_OI["series"] = {}
            save_trending_oi()

load_trending_oi()

def load_api_usage():
    if os.path.exists(API_USAGE_FILE):
        try:
            with open(API_USAGE_FILE, "r") as f:
                d = json.load(f)
                if d.get("date") == today():
                    API_USAGE["date"] = d["date"]
                    API_USAGE["count"] = int(d.get("count", 0))
        except Exception:
            pass

def bump_api_usage(limit_hit=False, err_msg=""):
    td = today()
    with API_USAGE_LOCK:
        if API_USAGE["date"] != td:
            API_USAGE["date"] = td
            API_USAGE["count"] = 0
            API_USAGE["limit_hit_until"] = 0.0
            API_USAGE["last_err"] = ""
        API_USAGE["count"] += 1
        if limit_hit:
            API_USAGE["limit_hit_until"] = time.time() + 900
            if err_msg:
                API_USAGE["last_err"] = err_msg[:120]
        elif not err_msg:
            API_USAGE["last_err"] = ""
        if limit_hit or API_USAGE["count"] % 5 == 0:
            atomic_json_write(API_USAGE_FILE, {"date": API_USAGE["date"], "count": API_USAGE["count"]})

def api_status_meta():
    rem = int(max(0, API_USAGE.get("limit_hit_until", 0) - time.time()))
    return {
        "api_count": API_USAGE.get("count", 0),
        "api_cooldown_min": ((rem + 59) // 60) if rem > 0 else 0,
        "api_err": API_USAGE.get("last_err", "") if rem > 0 else ""
    }

load_api_usage()

# ---------- FYERS CONFIG & API ----------
def load_config():
    cfg = {
        "app_id": os.environ.get("FYERS_APP_ID", ""),
        "secret_id": os.environ.get("FYERS_SECRET_ID", ""),
        "access_token": "",
        "token_date": ""
    }
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, "r") as f:
                saved = json.load(f)
                for k, v in saved.items():
                    if v:
                        cfg[k] = v
        except Exception:
            pass
    return cfg

def save_config(cfg):
    atomic_json_write(CONFIG_FILE, cfg)

def connected():
    cfg = load_config()
    return bool(cfg.get("access_token") and cfg.get("token_date") == today())

def ensure_ws(symbols):
    if data_ws is None or not connected():
        return
    clean_syms = [s for s in symbols if s]
    if not clean_syms:
        return
    cfg = load_config()
    tok = f"{cfg['app_id']}:{cfg['access_token']}"
    with WS_LOCK:
        need_start = (WS_STATE["client"] is None) or (WS_STATE["token"] != tok)
        if need_start:
            WS_STATE["subs"] = set(clean_syms)
            WS_STATE["token"] = tok
            WS_STATE["connected"] = False

            def on_msg(msg):
                if isinstance(msg, dict) and msg.get("symbol") and msg.get("ltp") is not None:
                    try:
                        LIVE_TICKS[msg["symbol"]] = float(msg["ltp"])
                    except Exception:
                        pass

            def on_open():
                WS_STATE["connected"] = True
                try:
                    if WS_STATE["subs"]:
                        WS_STATE["client"].subscribe(symbols=list(WS_STATE["subs"]), data_type="SymbolUpdate")
                except Exception:
                    pass

            def on_close(msg):
                WS_STATE["connected"] = False

            def on_err(msg):
                WS_STATE["connected"] = False

            try:
                client = data_ws.FyersDataSocket(
                    access_token=tok, log_path="", litemode=False, write_to_file=False,
                    reconnect=True, on_connect=on_open, on_close=on_close, on_error=on_err, on_message=on_msg
                )
                WS_STATE["client"] = client
                threading.Thread(target=client.connect, daemon=True).start()
            except Exception:
                WS_STATE["client"] = None
        else:
            new_syms = [s for s in clean_syms if s not in WS_STATE["subs"]]
            if new_syms:
                WS_STATE["subs"].update(new_syms)
                if WS_STATE["connected"] and WS_STATE["client"]:
                    try:
                        WS_STATE["client"].subscribe(symbols=new_syms, data_type="SymbolUpdate")
                    except Exception:
                        pass

def get_redirect_uri():
    host = request.host
    scheme = "http" if ("127.0.0.1" in host or "localhost" in host or host.startswith("192.168.")) else "https"
    return f"{scheme}://{host}/callback"

def api(path, **params):
    rem = int(API_USAGE.get("limit_hit_until", 0) - time.time())
    if rem > 0:
        mins = max(1, (rem + 59) // 60)
        reason = API_USAGE.get("last_err") or "FYERS daily quota pause"
        raise Exception(f"FYERS paused ({mins}m left): {reason}")
    cfg = load_config()
    hdrs = {"Authorization": f"{cfg['app_id']}:{cfg['access_token']}", "User-Agent": UA}
    for attempt in range(4):
        with LOCK:
            t_now = time.time()
            while REQ_WINDOW and (t_now - REQ_WINDOW[0] >= 61.5):
                REQ_WINDOW.popleft()
            # Strict FYERS Standard plan guard: max 44 calls per rolling 61.5s window (safely under 50 req/min!)
            if len(REQ_WINDOW) >= 44:
                wait_win = 61.8 - (t_now - REQ_WINDOW[0])
                if wait_win > 0:
                    time.sleep(wait_win)
                t_now = time.time()
                while REQ_WINDOW and (t_now - REQ_WINDOW[0] >= 61.5):
                    REQ_WINDOW.popleft()
            gap = 0.35 - (time.time() - LAST[0])
            if gap > 0:
                time.sleep(gap)
            now_ts = time.time()
            LAST[0] = now_ts
            REQ_WINDOW.append(now_ts)

        resp = requests.get(BASE + path, params=params, timeout=14, headers=hdrs)
        if resp.status_code == 429 and attempt < 3:
            time.sleep(62.0)
            with LOCK:
                REQ_WINDOW.clear()
            continue
        try:
            r = resp.json()
        except Exception:
            if attempt < 3:
                time.sleep(2.5)
                continue
            raise Exception(f"FYERS HTTP {resp.status_code}")
        if r.get("s") != "ok":
            msg = str(r.get("message") or r)[:160]
            low = msg.lower()
            is_daily_cap = (
                ("5,000" in msg) or ("5000" in msg)
                or ("requests/day" in low) or ("daily limit" in low)
                or ("day limit" in low) or ("per day" in low)
            )
            is_min_cap = (
                ("requests/minute" in low) or ("50 requests" in low)
                or ("per minute" in low) or ("minute" in low and "limit" in low)
                or ("plan limit" in low and not is_daily_cap)
            )
            is_sec_cap = ("per second" in low) or ("rate limit" in low) or ("too many" in low)
            if is_min_cap and attempt < 3:
                # Wait out FYERS 1-minute window cleanly so Train Model / 3Y Map NEVER aborts!
                time.sleep(62.0)
                with LOCK:
                    REQ_WINDOW.clear()
                continue
            if is_sec_cap and attempt < 3:
                time.sleep(3.5 * (attempt + 1))
                continue
            bump_api_usage(limit_hit=is_daily_cap, err_msg=msg)
            raise Exception(msg)
        bump_api_usage(limit_hit=False)
        if time.time() < FREEZE_BG_UNTIL[0] and (API_USAGE.get("count", 0) % 15 == 0):
            gc.collect()
        return r
    raise Exception("FYERS rate limit retries exhausted — wait 60s and retry.")

def fno():
    if S["fno_date"] != today() or not S["fno"]:
        txt = requests.get("https://public.fyers.in/sym_details/NSE_FO.csv", headers={"User-Agent": UA}, timeout=20).text
        best, idx_best = {}, {}
        mon = "JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split()
        for full, base, yy, mm in re.findall(r"(NSE:([A-Z0-9&-]+?)(\d\d)([A-Z]{3})FUT)", txt):
            if mm not in mon:
                continue
            key = (int(yy), mon.index(mm))
            if base in ("NIFTY", "BANKNIFTY", "FINNIFTY"):
                if base not in idx_best or key < idx_best[base][0]:
                    idx_best[base] = (key, full)
            elif "NIFTY" not in base:
                if base not in best or key < best[base][0]:
                    best[base] = (key, full)
        S["fno"] = {k: v[1] for k, v in best.items()}
        S["idx_fut"] = {k: v[1] for k, v in idx_best.items()}
        S["fno_date"] = today()
    return S["fno"]

def candles(sym, days, oi=False, res="D"):
    d = now()
    return api(
        "/data/history", symbol=sym, resolution=res, date_format="1",
        range_from=(d - timedelta(days=days)).strftime("%Y-%m-%d"),
        range_to=d.strftime("%Y-%m-%d"), cont_flag="0" if oi else "1",
        oi_flag="1" if oi else "0"
    ).get("candles", [])

def get_daily_cached(sym):
    key = (today(), sym)
    if key in DAILY_CACHE:
        return DAILY_CACHE[key]
    c = candles(f"NSE:{sym}-EQ", 365)
    if c:
        DAILY_CACHE[key] = c
    return c

def get_h1_cached(sym, ttl_sec=1800):
    key = (today(), sym)
    cached = H1_CACHE.get(key)
    t = now()
    is_live = is_trading_day(t) and ("09:15" <= t.strftime("%H:%M") <= "15:30")
    if cached and (not is_live or (time.time() - cached["ts"] < ttl_sec)):
        return cached["bars"]
    c = candles(f"NSE:{sym}-EQ", 95, res="60")
    if c:
        H1_CACHE[key] = {"ts": time.time(), "bars": c}
    return c or (cached["bars"] if cached else [])

def act(o):
    add, up = o.get("oich", 0) > 0, o.get("ltpch", 0) > 0
    return ("Buying" if up else "Writing") if add else ("Covering" if up else "Exit")

def fut_oi(s):
    d = next(iter(api("/data/depth", symbol=fno()[s], ohlcv_flag=1)["d"].values()))
    oi, prev = float(d.get("oi") or 0), float(d.get("pdoi") or 0)
    return ((oi / prev - 1) * 100 if prev else 0), None

# ---------- 1. LIGHTWEIGHT SECTOR MATRIX & MARKET QUOTE SCAN ----------
def scan_sectors():
    try:
        _scan_sectors_inner()
    except Exception as e:
        S["err"] = str(e)[:140]

def _scan_sectors_inner():
    syms = sorted(fno())
    names = ["NSE:NIFTY50-INDEX"] + [f"NSE:{s}-EQ" for s in syms]
    q = {}
    for i in range(0, len(names), 50):
        for it in api("/data/quotes", symbols=",".join(names[i:i+50]))["d"]:
            q[it["n"]] = it.get("v", {})
    nifty = float(q.get("NSE:NIFTY50-INDEX", {}).get("chp", 0) or 0)
    S["nifty"] = round(nifty, 2)
    out = []
    for s in syms:
        v = q.get(f"NSE:{s}-EQ", {})
        lp = float(v.get("lp", 0) or 0)
        if lp <= 0:
            continue
        op, hi, lo, atp = [float(v.get(k) or lp) for k in ("open_price", "high_price", "low_price", "atp")]
        vol, chg = float(v.get("volume", 0) or 0), float(v.get("chp", 0) or 0)
        LIVE_OHLC[s] = (op, hi, lo, lp, vol, chg)
        rng = max(hi - lo, lp * 0.001)
        eff = (lp - op) / rng
        rs = chg - nifty
        raw = 25 * clamp((lp / atp - 1) / 0.008) + 20 * clamp(eff) + 30 * clamp(rs / 2.0)
        score = round(clamp(50 + raw * 50 / 75, 1, 99))
        out.append({
            "sym": s, "sector": SECTOR.get(s, "OTHER"),
            "ltp": round(lp, 2), "chg": round(chg, 2),
            "rs": round(rs, 2), "score": score
        })
    S["rows"] = out
    S["sectors"] = build_sectors(out)
    S["at"] = now().strftime("%H:%M:%S IST")
    S["err"] = ""

def build_sectors(rows):
    sec_map = defaultdict(list)
    for r in rows:
        if r.get("sector") and r["sector"] != "OTHER":
            sec_map[r["sector"]].append(r)
    sectors = []
    for k, arr in sec_map.items():
        adv = sum(1 for x in arr if x["chg"] > 0)
        dec = sum(1 for x in arr if x["chg"] < 0)
        avg_score = round(sum(x["score"] for x in arr) / len(arr), 1)
        avg_chg = round(sum(x["chg"] for x in arr) / len(arr), 2)
        arr_sorted = sorted(arr, key=lambda x: x["chg"], reverse=True)
        sectors.append({
            "name": k, "count": len(arr), "avg": avg_score, "avg_chg": avg_chg,
            "adv": adv, "dec": dec,
            "top_up": f"{arr_sorted[0]['sym']} ({arr_sorted[0]['chg']:+.2f}%)",
            "top_dn": f"{arr_sorted[-1]['sym']} ({arr_sorted[-1]['chg']:+.2f}%)",
            "stocks": [{"sym": x["sym"], "ltp": x["ltp"], "chg": x["chg"], "score": x["score"]} for x in arr_sorted]
        })
    sectors.sort(key=lambda x: x["avg_chg"], reverse=True)
    return sectors

# ---------- 2. OPTION DESK (LAKH OI JUMPS + TRENDING OI + LIVE TURN/TRAP DETECTOR) ----------
def get_heavyweights(u):
    hw_list = HEAVYWEIGHTS.get(u)
    if not hw_list:
        return []
    td = today()
    now_ts = time.time()
    for sym in hw_list:
        sc = HW_SPARK_CACHE.get((td, sym))
        if not sc or (now_ts - sc["ts"] >= 900):
            try:
                c = api("/data/history", symbol=f"NSE:{sym}-EQ", resolution="15", date_format="1", range_from=td, range_to=td, cont_flag="1").get("candles", [])
                HW_SPARK_CACHE[(td, sym)] = {"ts": now_ts, "pts": [round(float(x[4]), 2) for x in c] if c else []}
            except Exception:
                if not sc:
                    HW_SPARK_CACHE[(td, sym)] = {"ts": now_ts, "pts": []}

    missing = [s for s in hw_list if s not in LIVE_OHLC or LIVE_OHLC[s][3] <= 0]
    qmap = {}
    if missing:
        try:
            qr = api("/data/quotes", symbols=",".join(f"NSE:{s}-EQ" for s in missing)).get("d", [])
            qmap = {it["n"].replace("NSE:", "").replace("-EQ", ""): it.get("v", {}) for it in qr}
        except Exception:
            pass

    out = []
    for sym in hw_list:
        if sym in LIVE_OHLC and LIVE_OHLC[sym][3] > 0:
            op, _, _, lp, _, chp = LIVE_OHLC[sym]
            chp = round(float(chp), 2)
        else:
            v = qmap.get(sym, {})
            lp = float(v.get("lp", 0) or 0)
            op = float(v.get("open_price", lp) or lp)
            chp = round(float(v.get("chp", 0) or 0), 2)
        op_chg = round(((lp - op) / max(op, 1)) * 100, 2) if op > 0 else 0.0
        pts = list((HW_SPARK_CACHE.get((td, sym)) or {}).get("pts", []))
        if lp > 0:
            if not pts:
                pts = [round(op, 2), round(lp, 2)]
            else:
                pts.append(round(lp, 2))
        out.append({"sym": sym, "chp": chp, "op_chg": op_chg, "pts": pts})
    return out

def record_trending_snapshot(u, exp, strikes_n, spot, cch, pch, pcr):
    maybe_reset_trending_oi()
    t = now()
    ts_int = int(time.time())
    t_lbl = t.strftime("%I:%M %p").lstrip("0").lower()
    skey = f"{u}|{exp or 'NEAR'}|{strikes_n}"
    diff = int(round(pch - cch))
    hm = t.strftime("%H:%M")
    with TRENDING_LOCK:
        arr = TRENDING_OI["series"].setdefault(skey, [])
        if is_trading_day(t) and hm >= "09:15" and (cch != 0 or pch != 0):
            arr[:] = [x for x in arr if not (x.get("cch") == 0 and x.get("pch") == 0)]
        if arr and (ts_int - arr[-1]["ts"] < 145):
            arr[-1] = {
                "ts": ts_int, "t": t_lbl, "spot": round(float(spot), 2),
                "cch": int(round(cch)), "pch": int(round(pch)),
                "diff": diff, "pcr": round(float(pcr), 2)
            }
        else:
            arr.append({
                "ts": ts_int, "t": t_lbl, "spot": round(float(spot), 2),
                "cch": int(round(cch)), "pch": int(round(pch)),
                "diff": diff, "pcr": round(float(pcr), 2)
            })
            if len(arr) > 160:
                del arr[:-160]
        TRENDING_OI["session_date"] = TRENDING_OI.get("session_date") or today()
        save_trending_oi()
        return list(arr)

def build_trending_rows(snaps, interval_min=5, sym="NIFTY"):
    if not snaps:
        return []
    scale = OI_SCALE.get(sym, 0.15)
    thr_since = 150000 * scale
    thr_diff = 500000 * scale
    thr_big = 2500000 * scale

    sec_gap = max(interval_min * 60 - 35, 120)
    sampled = [snaps[0]]
    for item in snaps[1:]:
        if item["ts"] - sampled[-1]["ts"] >= sec_gap:
            sampled.append(item)
    if snaps[-1]["ts"] != sampled[-1]["ts"]:
        if len(sampled) >= 2 and (snaps[-1]["ts"] - sampled[-1]["ts"] < sec_gap * 0.5):
            sampled[-1] = snaps[-1]
        else:
            sampled.append(snaps[-1])

    rows = []
    for idx_i, item in enumerate(sampled):
        prev = sampled[idx_i - 1] if idx_i > 0 else None
        since_last = (item["diff"] - prev["diff"]) if prev else 0
        if since_last <= -thr_since or (since_last < 0 and item["diff"] < -thr_diff):
            tag, tag_cls = "Call", "t-fall"
        elif since_last >= thr_since or (since_last > 0 and item["diff"] > thr_diff):
            tag, tag_cls = "Put", "t-up"
        else:
            if item["diff"] <= -thr_big and since_last <= 0:
                tag, tag_cls = "Call", "t-fall"
            elif item["diff"] >= thr_big and since_last >= 0:
                tag, tag_cls = "Put", "t-up"
            else:
                tag, tag_cls = "Mixed", "t-mid"
        rows.append({
            "t": item["t"], "spot": item["spot"],
            "cch": item["cch"], "pch": item["pch"],
            "diff": item["diff"], "since": since_last if prev else None,
            "pcr": item["pcr"], "tag": tag, "tag_cls": tag_cls
        })
    rows.reverse()  # Newest first
    return rows[:60]

def detect_oi_turn(sym, spot, cw, pw, t_rows, heavy=None):
    """Rule-based 5m/15m Live Turn & Trap Detector using Call/Put Walls,
    2-bar `Since Last` OI flips, Price-vs-OI sweep traps & Heavyweight divergence."""
    spot = float(spot or 0)
    cw = float(cw or 0)
    pw = float(pw or 0)
    scale = OI_SCALE.get(sym, 0.15)
    min_flip = 80000 * scale

    if spot <= 0:
        return {"state": "NONE", "tier": "WAIT", "cls": "t-mid", "title": "Waiting for live spot", "reason": "", "action": "", "clues": []}

    dist_pw_pct = ((spot - pw) / spot * 100.0) if pw > 0 else 99.0
    dist_cw_pct = ((cw - spot) / spot * 100.0) if cw > 0 else 99.0
    near_pw = pw > 0 and dist_pw_pct <= 0.35 and dist_pw_pct >= -0.25
    near_cw = cw > 0 and dist_cw_pct <= 0.35 and dist_cw_pct >= -0.25

    day_hi = max((x["spot"] for x in t_rows), default=spot) if t_rows else spot
    day_lo = min((x["spot"] for x in t_rows), default=spot) if t_rows else spot
    near_lo = len(t_rows) >= 4 and ((spot - day_lo) / spot * 100.0) <= 0.20
    near_hi = len(t_rows) >= 4 and ((day_hi - spot) / spot * 100.0) <= 0.20

    # Heavyweight divergence check (from session Open)
    hw_list = heavy or []
    hw_up = sum(1 for h in hw_list if float(h.get("op_chg") or 0) > 0.05)
    hw_dn = sum(1 for h in hw_list if float(h.get("op_chg") or 0) < -0.05)
    hw_tot = len(hw_list)
    hw_bull_div = hw_tot >= 4 and hw_up >= 4 and (near_pw or near_lo)
    hw_bear_div = hw_tot >= 4 and hw_dn >= 4 and (near_cw or near_hi)

    if len(t_rows) < 2 or t_rows[0].get("since") is None:
        loc_note = f"Put Wall {int(pw)} ({dist_pw_pct:+.2f}%) | Call Wall {int(cw)} ({dist_cw_pct:+.2f}%)" if (pw and cw) else "Collecting OI snapshots"
        return {
            "state": "COLLECTING", "tier": "WAIT", "cls": "t-mid",
            "title": "Collecting Trending OI Bars for Auto Turn Detection",
            "reason": f"Need ≥ 2 completed interval snapshots • {loc_note}",
            "action": "Keep Option Desk running during live market (9:15 AM–3:30 PM).",
            "clues": []
        }

    r0, r1 = t_rows[0], t_rows[1]
    r2 = t_rows[2] if len(t_rows) >= 3 else None
    s0 = float(r0.get("since") or 0)
    s1 = float(r1.get("since") or 0) if r1.get("since") is not None else None
    s2 = float(r2.get("since") or 0) if (r2 and r2.get("since") is not None) else None

    cch_delta = r0["cch"] - r1["cch"]
    pch_delta = r0["pch"] - r1["pch"]
    spot_delta = r0["spot"] - r1["spot"]

    # Mechanism labels
    bull_mech = (
        "Put Writing + Call Covering" if (pch_delta > 0 and cch_delta < 0)
        else ("Fresh Put Writing" if pch_delta > 0 else ("Call Covering" if cch_delta < 0 else "Put−Call Flip ↑"))
    )
    bear_mech = (
        "Call Writing + Put Unwinding" if (cch_delta > 0 and pch_delta < 0)
        else ("Fresh Call Writing" if cch_delta > 0 else ("Put Unwinding" if pch_delta < 0 else "Put−Call Flip ↓"))
    )

    trap_bull = (spot_delta < 0 and pch_delta > min_flip * 0.5)
    trap_bear = (spot_delta > 0 and cch_delta > min_flip * 0.5)

    # 1) Confirmed 2-Bar Bottom Turn (CE)
    if s1 is not None and s0 > min_flip * 0.4 and s1 > 0 and (near_pw or near_lo or r0["diff"] < 0 or (s2 is not None and s2 < 0) or hw_bull_div):
        clues = [f"2-Bar Flip ({fmt_lakh(s1)} → {fmt_lakh(s0)})", bull_mech]
        if near_pw: clues.append(f"At Put Wall {int(pw)}")
        elif near_lo: clues.append(f"Near Day Low {day_lo:.0f}")
        if trap_bull: clues.append("Dip Absorbed by Put Writers")
        if hw_bull_div: clues.append(f"HW Bull Div ({hw_up}/{hw_tot} green)")
        a_plus = (near_pw or near_lo) and ((pch_delta > 0 and cch_delta < 0) or hw_bull_div or trap_bull)
        return {
            "state": "BOTTOM_TURN",
            "tier": "A+ TURN" if a_plus else "ACTIVE",
            "cls": "t-up",
            "title": f"⚡ BOTTOM TURN ALERT — {bull_mech}",
            "reason": " • ".join(clues),
            "action": f"Watch 5m reclaim/CHoCH above {r0['spot']:.0f} for CE; SL below sweep low / Put Wall {int(pw)}.",
            "clues": clues
        }

    # 2) Confirmed 2-Bar Top Trap (PE)
    if s1 is not None and s0 < -min_flip * 0.4 and s1 < 0 and (near_cw or near_hi or r0["diff"] > 0 or (s2 is not None and s2 > 0) or hw_bear_div):
        clues = [f"2-Bar Flip ({fmt_lakh(s1)} → {fmt_lakh(s0)})", bear_mech]
        if near_cw: clues.append(f"At Call Wall {int(cw)}")
        elif near_hi: clues.append(f"Near Day High {day_hi:.0f}")
        if trap_bear: clues.append("Rally Absorbed by Call Writers")
        if hw_bear_div: clues.append(f"HW Bear Div ({hw_dn}/{hw_tot} red)")
        a_plus = (near_cw or near_hi) and ((cch_delta > 0 and pch_delta < 0) or hw_bear_div or trap_bear)
        return {
            "state": "TOP_TRAP",
            "tier": "A+ TRAP" if a_plus else "ACTIVE",
            "cls": "t-fall",
            "title": f"⚡ TOP TRAP ALERT — {bear_mech}",
            "reason": " • ".join(clues),
            "action": f"Watch 5m rejection/CHoCH below {r0['spot']:.0f} for PE; SL above sweep high / Call Wall {int(cw)}.",
            "clues": clues
        }

    # 3) 1-Bar Early Watch near Walls / Extremes
    if (near_pw or near_lo) and (s0 >= min_flip or trap_bull or hw_bull_div):
        clues = [f"1-Bar Shift {fmt_lakh(s0)}"]
        if near_pw: clues.append(f"Put Wall {int(pw)} ({dist_pw_pct:+.2f}%)")
        if trap_bull: clues.append("Put Writers Defending Dip")
        if hw_bull_div: clues.append(f"HW {hw_up}/{hw_tot} green")
        return {
            "state": "WATCH_BOTTOM", "tier": "EARLY WATCH", "cls": "t-warn",
            "title": "⏳ EARLY BOTTOM WATCH (Near Support)",
            "reason": " • ".join(clues),
            "action": "Wait 1 more green `Since Last` bar + 5m close back inside support before CE.",
            "clues": clues
        }

    if (near_cw or near_hi) and (s0 <= -min_flip or trap_bear or hw_bear_div):
        clues = [f"1-Bar Shift {fmt_lakh(s0)}"]
        if near_cw: clues.append(f"Call Wall {int(cw)} ({dist_cw_pct:+.2f}%)")
        if trap_bear: clues.append("Call Writers Defending High")
        if hw_bear_div: clues.append(f"HW {hw_dn}/{hw_tot} red")
        return {
            "state": "WATCH_TOP", "tier": "EARLY WATCH", "cls": "t-warn",
            "title": "⏳ EARLY TOP WATCH (Near Resistance)",
            "reason": " • ".join(clues),
            "action": "Wait 1 more red `Since Last` bar + 5m rejection close before PE.",
            "clues": clues
        }

    return {
        "state": "NONE", "tier": "NO TURN", "cls": "t-mid",
        "title": "No Wall Turn / Trap Setup Right Now",
        "reason": f"Spot {spot:.0f} • Put Wall {int(pw)} ({dist_pw_pct:+.2f}% away) • Call Wall {int(cw)} ({dist_cw_pct:+.2f}% away) • Latest Since Last: {fmt_lakh(s0)}",
        "action": "Avoid mid-range entries. Wait for price near Call/Put Wall + 2-bar OI flip.",
        "clues": []
    }

def desk(u, exp, strikes_n=11, interval_min=5, include_heavy=True):
    sym = INDEX.get(u, f"NSE:{u}-EQ")
    req_half = max(6, (strikes_n // 2) + 2)
    d = api("/data/options-chain-v3", symbol=sym, strikecount=req_half, timestamp=exp)["data"]
    under, ch = {}, defaultdict(dict)
    for o in d["optionsChain"]:
        if o.get("option_type") in ("CE", "PE"):
            ch[o["strike_price"]][o["option_type"]] = o
        else:
            under = o
    ks = sorted(k for k in ch if len(ch[k]) == 2)
    spot = float(under.get("ltp") or 0)
    spot_chp = round(float(under.get("ltpchp") or 0), 2)
    i = min(range(len(ks)), key=lambda n: abs(ks[n] - spot))
    atm = ks[i]

    half = strikes_n // 2
    sel_ks = ks[max(0, i - half):min(len(ks), i + half + 1)]
    tot_sel = lambda side, f: sum(float(ch[k][side].get(f, 0) or 0) for k in sel_ks)
    tot_all = lambda side, f: sum(float(ch[k][side].get(f, 0) or 0) for k in ks)

    ce_all, pe_all = tot_all("CE", "oi"), tot_all("PE", "oi")
    cch, pch = tot_sel("CE", "oich"), tot_sel("PE", "oich")
    diff = pch - cch
    total_pcr = round(pe_all / max(ce_all, 1), 2)
    change_pcr = round(pch / cch, 2) if (cch > 0 and pch > 0) else None

    num = den = 0.0
    strike_rows = []
    for k in sel_ks:
        c, p = ch[k]["CE"], ch[k]["PE"]
        coi_ch = float(c.get("oich", 0) or 0)
        poi_ch = float(p.get("oich", 0) or 0)
        num += WEIGHT[act(c)] * abs(coi_ch) - WEIGHT[act(p)] * abs(poi_ch)
        den += abs(coi_ch) + abs(poi_ch)
        strike_rows.append([k, coi_ch, act(c), poi_ch - coi_ch, act(p), poi_ch])

    score = (0.6 * num / max(den, 1) + 0.25 * clamp(diff / max(abs(cch) + abs(pch), 1))
             + 0.15 * clamp(spot_chp / 0.6))

    snaps = record_trending_snapshot(u, exp, len(sel_ks), spot, cch, pch, total_pcr)
    t_rows = build_trending_rows(snaps, interval_min=interval_min, sym=u)
    heavy = get_heavyweights(u) if include_heavy else []

    ensure_ws([sym])

    cw = max(ks, key=lambda k: ch[k]["CE"].get("oi", 0))
    pw = max(ks, key=lambda k: ch[k]["PE"].get("oi", 0))
    pain = min(ks, key=lambda x: sum(ch[k]["CE"]["oi"] * max(0, x-k) + ch[k]["PE"]["oi"] * max(0, k-x) for k in ks))
    turn_alert = detect_oi_turn(u, spot, cw, pw, t_rows, heavy=heavy)

    bias_sub = "Calls adding faster (Bearish)" if diff < 0 else ("Puts adding faster (Bullish)" if diff > 0 else "Balanced OI flow")
    payload = {
        "sym": u, "spot_sym": sym, "expiries": d.get("expiryData", [])[:6],
        "atm": atm, "strikes_used": len(sel_ks), "interval": interval_min,
        "spot": round(spot, 2), "spot_chp": spot_chp,
        "future": under.get("fp"), "vix": d.get("indiavixData", {}).get("ltp"),
        "cch": int(round(cch)), "pch": int(round(pch)), "diff": int(round(diff)),
        "bias_sub": bias_sub, "total_pcr": total_pcr, "change_pcr": change_pcr,
        "cw": cw, "pw": pw, "pain": pain,
        "verdict": "Bullish pressure" if score > 0.25 else ("Bearish pressure" if score < -0.25 else "Range / Mixed"),
        "score": round(score * 100),
        "turn_alert": turn_alert,
        "trending": t_rows, "rows": strike_rows,
        "heavy": heavy,
        "session_label": now().strftime("%d %b"),
        "at": now().strftime("%H:%M:%S IST"),
        "plan": f"Above {cw}: call writers under stress (up move can speed up). Below {pw}: fall can speed up. Between them: expect chop toward {pain}."
    }
    DESK_CACHE[(today(), u, exp, strikes_n)] = {"ts": time.time(), "data": payload}
    return payload

def record_all_indices():
    for idx_name in ("NIFTY", "BANKNIFTY"):
        try:
            desk(idx_name, "", strikes_n=11, interval_min=3, include_heavy=False)
        except Exception:
            pass

# ---------- 3. D / 1H STOCK TOP-BOTTOM SWING SNIPER (3-4 DAY OPTION HOLDING + PURGED META-ML) ----------
def h1_features_from_bars(bars, with_labels=True):
    """Causal 1H feature extractor for liquidity sweeps & absorption at HTF zones.
    Labels use exact 1:2 RR pure Target-vs-SL race across next 35 1H bars (~5 sessions).
    """
    a = np.array(bars, float)
    if len(a) < 58:
        return []
    ts, o, h, l, cl, v = a[:, :6].T
    tr = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - cl[:-1]), np.abs(l[1:] - cl[:-1])))
    out = []
    start_i = 50 if with_labels else len(cl) - 1
    end_i = len(cl) - 1 if with_labels else len(cl)

    for i in range(start_i, end_i):
        atr = float(tr[i-14:i].mean()) or max(cl[i] * 0.005, 0.5)
        atr28 = float(tr[i-28:i].mean()) or atr
        rng = float(h[i] - l[i]) or 0.05
        clv = (cl[i] - l[i]) / rng
        avg_v = float(v[i-20:i].mean()) + 1.0
        rvol = float(v[i] + 1.0) / avg_v
        sma20 = float(cl[i-20:i].mean())
        sma50 = float(cl[i-50:i].mean())

        lo10, hi10 = float(l[i-10:i].min()), float(h[i-10:i].max())
        lo20, hi20 = float(l[i-20:i].min()), float(h[i-20:i].max())
        lo40, hi40 = float(l[i-40:i].min()), float(h[i-40:i].max())
        eq20 = (hi20 + lo20) * 0.5
        eq40 = (hi40 + lo40) * 0.5

        lw_ratio = (min(o[i], cl[i]) - l[i]) / rng
        uw_ratio = (h[i] - max(o[i], cl[i])) / rng
        bull_sw10 = float(l[i] < lo10 and cl[i] > lo10)
        bull_sw20 = float(l[i] < lo20 and cl[i] > lo20)
        bear_sw10 = float(h[i] > hi10 and cl[i] < hi10)
        bear_sw20 = float(h[i] > hi20 and cl[i] < hi20)
        stretch20 = (cl[i] - sma20) / atr
        pos40 = (cl[i] - lo40) / max(hi40 - lo40, 0.05)

        bull_gate = (clv >= 0.55) and (
            bull_sw10 > 0 or bull_sw20 > 0
            or (lw_ratio >= 0.42 and cl[i] <= eq20)
            or (stretch20 <= -1.1 and cl[i] > o[i])
        )
        bear_gate = (clv <= 0.45) and (
            bear_sw10 > 0 or bear_sw20 > 0
            or (uw_ratio >= 0.42 and cl[i] >= eq20)
            or (stretch20 >= 1.1 and cl[i] < o[i])
        )

        path7 = float(np.sum(np.abs(np.diff(cl[i-7:i+1])))) or 0.05
        er7 = abs(cl[i] - cl[i-7]) / path7
        log_rvol = math.log(max(rvol, 0.05))

        f = [
            stretch20, (cl[i] - sma50) / atr, (cl[i] - eq20) / atr, (cl[i] - eq40) / atr,
            (cl[i] - cl[i-3]) / atr, (cl[i] - cl[i-7]) / atr, (cl[i] - cl[i-21]) / atr,
            (sma20 - sma50) / atr, pos40, clv, log_rvol, clv * log_rvol,
            lw_ratio, uw_ratio, rng / atr, atr / atr28, er7,
            bull_sw10, bull_sw20, bear_sw10, bear_sw20, float(cl[i] > o[i])
        ]

        yb = ys = None
        bbars = sbars = None
        sl_b = float(max(0.6 * atr, min(1.8 * atr, (cl[i] - l[i]) + 0.15 * atr)))
        sl_s = float(max(0.6 * atr, min(1.8 * atr, (h[i] - cl[i]) + 0.15 * atr)))

        if with_labels:
            max_k = min(35, len(cl) - 1 - i)
            if max_k >= 1:
                b_tgt, b_sl = cl[i] + 2.0 * sl_b, cl[i] - sl_b
                for k in range(1, max_k + 1):
                    hit_sl = l[i+k] <= b_sl
                    hit_tg = h[i+k] >= b_tgt
                    if hit_sl and hit_tg:
                        yb, bbars = 0, k; break
                    if hit_sl:
                        yb, bbars = 0, k; break
                    if hit_tg:
                        yb, bbars = 1, k; break
                s_tgt, s_sl = cl[i] - 2.0 * sl_s, cl[i] + sl_s
                for k in range(1, max_k + 1):
                    hit_sl = h[i+k] >= s_sl
                    hit_tg = l[i+k] <= s_tgt
                    if hit_sl and hit_tg:
                        ys, sbars = 0, k; break
                    if hit_sl:
                        ys, sbars = 0, k; break
                    if hit_tg:
                        ys, sbars = 1, k; break

        meta = {
            "ts": int(ts[i]),
            "bar_dt": datetime.fromtimestamp(int(ts[i]), IST).strftime("%d %b %H:%M"),
            "close": round(float(cl[i]), 2), "high": round(float(h[i]), 2), "low": round(float(l[i]), 2),
            "atr": round(atr, 2), "sl_b": round(sl_b, 2), "sl_s": round(sl_s, 2),
            "clv": round(clv * 100), "rvol": round(rvol, 2),
            "stretch": round(stretch20, 2), "lw": round(lw_ratio * 100), "uw": round(uw_ratio * 100),
            "bull_sw": bool(bull_sw10 or bull_sw20), "bear_sw": bool(bear_sw10 or bear_sw20),
            "abs_bull": bool(clv >= 0.58 and rvol >= 1.1),
            "abs_bear": bool(clv <= 0.42 and rvol >= 1.1),
            "bull_gate": bull_gate, "bear_gate": bear_gate,
            "bbars": bbars, "sbars": sbars
        }
        out.append((int(ts[i]), f, yb, ys, meta))
    return out

def _pick_h1_zone_candidates(limit_total=32):
    """Select top stocks in valid Weekly/Daily Discount (Bull) or Premium (Bear) zones."""
    syms = sorted(fno())
    bull_pool, bear_pool = [], []
    for s in syms:
        w = WEEKLY_MAP.get(s)
        c_d = DAILY_CACHE.get((today(), s))
        if not w and c_d and len(c_d) >= 60:
            try:
                analyze_weekly(s, c_d)
                w = WEEKLY_MAP.get(s)
            except Exception:
                pass
        if not w:
            continue
        ltp = float(LIVE_OHLC[s][3]) if (s in LIVE_OHLC and LIVE_OHLC[s][3] > 0) else float(w["ltp"])
        eq = float(w["eq50"] or ltp)
        dist_eq = (ltp - eq) / max(eq, 1.0) * 100.0
        if w["trend"] == "BULLISH" and ltp <= eq * 1.015:
            prio = (0 if w["wave"] == "PULLBACK" else 1, abs(dist_eq + 2.0))
            bull_pool.append((prio, s, w))
        elif w["trend"] == "BEARISH" and ltp >= eq * 0.985:
            prio = (0 if w["wave"] == "PULLBACK" else 1, abs(dist_eq - 2.0))
            bear_pool.append((prio, s, w))

    if not bull_pool and not bear_pool:
        sample_syms = [s for s in syms if s in SECTOR][:30] or syms[:30]
        for n, s in enumerate(sample_syms):
            H1_SNIPER["msg"] = f"1H Sniper: Preparing Daily/Weekly zones {n+1}/{len(sample_syms)} ({s})"
            try:
                c = get_daily_cached(s)
                if len(c) >= 60:
                    analyze_weekly(s, c)
                    w = WEEKLY_MAP.get(s)
                    if w:
                        ltp = float(w["ltp"])
                        eq = float(w["eq50"] or ltp)
                        dist_eq = (ltp - eq) / max(eq, 1.0) * 100.0
                        if w["trend"] == "BULLISH" and ltp <= eq * 1.02:
                            bull_pool.append(((0 if w["wave"] == "PULLBACK" else 1, abs(dist_eq + 2.0)), s, w))
                        elif w["trend"] == "BEARISH" and ltp >= eq * 0.98:
                            bear_pool.append(((0 if w["wave"] == "PULLBACK" else 1, abs(dist_eq - 2.0)), s, w))
            except Exception:
                pass

    bull_pool.sort(key=lambda x: x[0])
    bear_pool.sort(key=lambda x: x[0])
    half = limit_total // 2
    picked = [(s, w, "BULL") for _, s, w in bull_pool[:half]] + [(s, w, "BEAR") for _, s, w in bear_pool[:half]]
    if len(picked) < limit_total:
        used = {s for s, _, _ in picked}
        for _, s, w in bull_pool[half:]:
            if len(picked) >= limit_total: break
            if s not in used: picked.append((s, w, "BULL")); used.add(s)
        for _, s, w in bear_pool[half:]:
            if len(picked) >= limit_total: break
            if s not in used: picked.append((s, w, "BEAR")); used.add(s)
    return picked

def _fit_h1_meta_side(rows, side_label):
    """Purged chronological 1:2 Meta-ML judge on 1H candidate sweep/absorption events."""
    if len(rows) < 120 or HistGradientBoostingClassifier is None:
        return None, "RuleOnly", f"Calibrating ({len(rows)} 1H events)"
    rows = sorted(rows, key=lambda r: r[0])
    uniq_ts = sorted({r[0] for r in rows})
    if len(uniq_ts) < 60:
        return None, "RuleOnly", f"Calibrating ({len(uniq_ts)} 1H bars)"
    split_ts = uniq_ts[int(len(uniq_ts) * 0.72)]
    purge_sec = 5 * 86400
    tr = [r for r in rows if r[0] < split_ts - purge_sec]
    te = [r for r in rows if r[0] >= split_ts]
    if len(tr) < 80 or len(te) < 25:
        return None, "RuleOnly", "Calibrating split"

    X_tr = np.array([r[1] for r in tr], float)
    y_tr = np.array([r[2] for r in tr], int)
    X_te = np.array([r[1] for r in te], float)
    y_te = np.array([r[2] for r in te], int)
    d_te = np.array([r[3] for r in te], float)
    if len(set(y_tr)) < 2:
        return None, "RuleOnly", "Single class in train"

    cands = []
    if LogisticRegression is not None and StandardScaler is not None:
        sc = StandardScaler().fit(X_tr)
        lr = LogisticRegression(C=0.25, max_iter=300).fit(sc.transform(X_tr), y_tr)
        cands.append(("Logistic", lambda M, m=lr, s=sc: m.predict_proba(s.transform(M))[:, 1]))
    gb = HistGradientBoostingClassifier(
        max_iter=55, max_depth=3, learning_rate=0.05,
        min_samples_leaf=22, l2_regularization=2.0, random_state=42
    ).fit(X_tr, y_tr)
    cands.append(("GBoost", lambda M, m=gb: m.predict_proba(M)[:, 1]))

    if len(X_tr) >= 500 and ExtraTreesClassifier is not None:
        et = ExtraTreesClassifier(n_estimators=55, max_depth=5, min_samples_leaf=18, random_state=42, n_jobs=1).fit(X_tr, y_tr)
        cands.append(("ExtraTrees", lambda M, m=et: m.predict_proba(M)[:, 1]))

    if len(cands) >= 2:
        fns = [c[1] for c in cands]
        cands.append(("Ensemble", lambda M, fs=fns: np.mean([f(M) for f in fs], axis=0)))

    best = None
    for nm, fn in cands:
        p = fn(X_te)
        k_top = max(10, int(len(p) * 0.25))
        idx = np.argsort(p)[-k_top:]
        hr = float(np.mean(y_te[idx]))
        avg_days = float(np.mean(d_te[idx])) / 7.0
        if best is None or hr > best[1]:
            best = (nm, hr, avg_days, len(idx), fn)

    nm, hr, avg_d, cnt, _ = best
    X_all = np.array([r[1] for r in rows], float)
    y_all = np.array([r[2] for r in rows], int)
    if nm == "Logistic":
        sc_f = StandardScaler().fit(X_all)
        lr_f = LogisticRegression(C=0.25, max_iter=300).fit(sc_f.transform(X_all), y_all)
        final_fn = lambda M, m=lr_f, s=sc_f: m.predict_proba(s.transform(M))[:, 1]
    elif nm == "GBoost":
        gb_f = HistGradientBoostingClassifier(max_iter=55, max_depth=3, learning_rate=0.05, min_samples_leaf=22, l2_regularization=2.0, random_state=42).fit(X_all, y_all)
        final_fn = lambda M, m=gb_f: m.predict_proba(M)[:, 1]
    elif nm == "ExtraTrees":
        et_f = ExtraTreesClassifier(n_estimators=55, max_depth=5, min_samples_leaf=18, random_state=42, n_jobs=1).fit(X_all, y_all)
        final_fn = lambda M, m=et_f: m.predict_proba(M)[:, 1]
    else:
        fs = []
        if LogisticRegression is not None and StandardScaler is not None:
            sc_f = StandardScaler().fit(X_all)
            lr_f = LogisticRegression(C=0.25, max_iter=300).fit(sc_f.transform(X_all), y_all)
            fs.append(lambda M, m=lr_f, s=sc_f: m.predict_proba(s.transform(M))[:, 1])
        gb_f = HistGradientBoostingClassifier(max_iter=55, max_depth=3, learning_rate=0.05, min_samples_leaf=22, l2_regularization=2.0, random_state=42).fit(X_all, y_all)
        fs.append(lambda M, m=gb_f: m.predict_proba(M)[:, 1])
        if len(X_all) >= 500 and ExtraTreesClassifier is not None:
            et_f = ExtraTreesClassifier(n_estimators=55, max_depth=5, min_samples_leaf=18, random_state=42, n_jobs=1).fit(X_all, y_all)
            fs.append(lambda M, m=et_f: m.predict_proba(M)[:, 1])
        final_fn = lambda M, fns=fs: np.mean([f(M) for f in fns], axis=0)

    ev = hr * 2.0 - (1.0 - hr)
    badge = "✅ ACTIVE EDGE" if hr >= 0.38 else "⚠️ LOW EDGE"
    hr_txt = f"[{nm} • Cash 1H 1:2] {badge} • Holdout Hit: {100*hr:.0f}% ({cnt} top setups) • EV: {ev:+.2f}R • Avg {avg_d:.1f}D"
    return final_fn, nm, hr_txt

def h1_sniper_job(force_retrain=False):
    try:
        t = now()
        hm = t.strftime("%H:%M")
        is_live = is_trading_day(t) and ("09:15" <= hm < "15:30")
        picked = _pick_h1_zone_candidates(limit_total=32)
        if not picked:
            H1_SNIPER["msg"] = "No Weekly Discount/Premium stocks ready yet — click Scan Weekly + 3H first."
            return

        bull_events, bear_events = [], []
        live_bars_map = {}
        for idx_i, (s, w, pref_side) in enumerate(picked):
            H1_SNIPER["msg"] = f"1H Sniper: Fetching 95D 1H history {idx_i+1}/{len(picked)} ({s})"
            try:
                bars = get_h1_cached(s, ttl_sec=1200)
                if len(bars) < 60:
                    continue
                live_bars_map[s] = (bars, w, pref_side)
                if force_retrain or H1_MODEL["date"] != today() or H1_MODEL["bull_fn"] is None:
                    for ts_b, f, yb, ys, m in h1_features_from_bars(bars, with_labels=True):
                        if m["bull_gate"] and yb is not None:
                            bull_events.append((ts_b, f, yb, m["bbars"]))
                        if m["bear_gate"] and ys is not None:
                            bear_events.append((ts_b, f, ys, m["sbars"]))
            except Exception:
                pass

        if force_retrain or H1_MODEL["date"] != today() or H1_MODEL["bull_fn"] is None:
            H1_SNIPER["msg"] = f"Training Purged 1H Meta-ML Judge ({len(bull_events)} Bull / {len(bear_events)} Bear events)..."
            b_fn, b_nm, b_hr = _fit_h1_meta_side(bull_events, "BULL")
            s_fn, s_nm, s_hr = _fit_h1_meta_side(bear_events, "BEAR")
            H1_MODEL.update(date=today(), bull_fn=b_fn, bear_fn=s_fn, bull_name=b_nm, bear_name=s_nm, bull_hr=b_hr, bear_hr=s_hr)

        bull_cands, bear_cands = [], []
        nifty_chg = float(S.get("nifty") or 0)
        for s, (bars, w, pref_side) in live_bars_map.items():
            feat_rows = h1_features_from_bars(bars, with_labels=False)
            if not feat_rows:
                continue
            _, f, _, _, m = feat_rows[-1]
            if not m["bull_gate"] and not m["bear_gate"] and len(bars) >= 62:
                prev_rows = h1_features_from_bars(bars[:-1], with_labels=False)
                if prev_rows:
                    _, pf, _, _, pm = prev_rows[-1]
                    if pm["bull_gate"] or pm["bear_gate"]:
                        f, m = pf, pm

            rs = round(float(LIVE_OHLC[s][5]) - nifty_chg, 2) if s in LIVE_OHLC else 0.0
            w_tag = f"W-{w['trend'][:4]} {w['wave']}"

            if m["bull_gate"] and w["trend"] == "BULLISH":
                prob = round(float(H1_MODEL["bull_fn"](np.array([f], float))[0]) * 100, 1) if H1_MODEL["bull_fn"] else None
                tags = []
                if m["bull_sw"]: tags.append("1H Liq Sweep")
                if m["abs_bull"]: tags.append("Absorption")
                if m["lw"] >= 42: tags.append(f"LW {m['lw']}%")
                if m["stretch"] <= -1.0: tags.append("Stretched")
                if rs >= 0.3: tags.append(f"RS {rs:+.1f}%")
                entry = round(m["high"], 2)
                sl = round(entry - m["sl_b"], 2)
                tgt = round(entry + 2.0 * m["sl_b"], 2)
                rank = ((prob / 100.0) if prob is not None else 0.35) + (0.06 if m["bull_sw"] else 0) + (0.04 if m["abs_bull"] else 0) + (0.03 if w["wave"] == "PULLBACK" else 0)
                bull_cands.append({
                    "sym": s, "sector": SECTOR.get(s, "OTHER"), "prob": prob,
                    "w_tag": w_tag, "zone": w["zone"], "bar_dt": m["bar_dt"],
                    "ltp": m["close"], "entry": entry, "sl": sl, "tgt": tgt,
                    "rvol": m["rvol"], "clv": m["clv"], "rs": rs,
                    "tags": ", ".join(tags) or "1H Reclaim",
                    "oi": None, "oi_tag": "–", "rank": rank
                })

            if m["bear_gate"] and w["trend"] == "BEARISH":
                prob = round(float(H1_MODEL["bear_fn"](np.array([f], float))[0]) * 100, 1) if H1_MODEL["bear_fn"] else None
                tags = []
                if m["bear_sw"]: tags.append("1H Liq Sweep")
                if m["abs_bear"]: tags.append("Distribution")
                if m["uw"] >= 42: tags.append(f"UW {m['uw']}%")
                if m["stretch"] >= 1.0: tags.append("Stretched")
                if rs <= -0.3: tags.append(f"RS {rs:+.1f}%")
                entry = round(m["low"], 2)
                sl = round(entry + m["sl_s"], 2)
                tgt = round(entry - 2.0 * m["sl_s"], 2)
                rank = ((prob / 100.0) if prob is not None else 0.35) + (0.06 if m["bear_sw"] else 0) + (0.04 if m["abs_bear"] else 0) + (0.03 if w["wave"] == "PULLBACK" else 0)
                bear_cands.append({
                    "sym": s, "sector": SECTOR.get(s, "OTHER"), "prob": prob,
                    "w_tag": w_tag, "zone": w["zone"], "bar_dt": m["bar_dt"],
                    "ltp": m["close"], "entry": entry, "sl": sl, "tgt": tgt,
                    "rvol": m["rvol"], "clv": m["clv"], "rs": rs,
                    "tags": ", ".join(tags) or "1H Reject",
                    "oi": None, "oi_tag": "–", "rank": rank
                })

        bull_top = sorted(bull_cands, key=lambda x: x["rank"], reverse=True)[:6]
        bear_top = sorted(bear_cands, key=lambda x: x["rank"], reverse=True)[:6]

        for side_lbl, arr in (("BULL", bull_top), ("BEAR", bear_top)):
            for item in arr:
                try:
                    oi_val, _ = fut_oi(item["sym"])
                    if abs(oi_val) <= 25.0:
                        item["oi"] = round(oi_val, 2)
                        if side_lbl == "BULL":
                            item["oi_tag"] = "SHORT COVERING" if oi_val <= -0.5 else ("FRESH LONGS" if oi_val >= 0.5 else "NEUTRAL")
                        else:
                            item["oi_tag"] = "LONG UNWINDING" if oi_val <= -0.5 else ("FRESH SHORTS" if oi_val >= 0.5 else "NEUTRAL")
                except Exception:
                    pass

        H1_SNIPER.update(
            bull=bull_top, bear=bear_top,
            bull_hr=H1_MODEL["bull_hr"], bear_hr=H1_MODEL["bear_hr"],
            scanned_syms=len(live_bars_map),
            mode="LIVE" if is_live else "LOCKED",
            at=now().strftime("%H:%M:%S IST"),
            msg=f"Done • {len(live_bars_map)} Weekly-Zone stocks scanned on 1H • {len(bull_top)} Bottom / {len(bear_top)} Top turns ({now().strftime('%H:%M IST')})"
        )
    except Exception as e:
        H1_SNIPER["msg"] = f"1H Sniper Failed: {str(e)[:120]}"
    finally:
        H1_SNIPER["running"] = False
        gc.collect()

# ---------- 4. APEX M+W+D OPTION REVERSAL ENGINE (1–5D HOLDING • CALIBRATED 3-MODEL ML + 3-LAYER OI BUILDUP) ----------
def load_monthly_map():
    if os.path.exists(MONTHLY_MAP_FILE):
        try:
            with open(MONTHLY_MAP_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    MONTHLY_MAP.update(data)
        except Exception:
            pass

def save_monthly_map():
    tmp = MONTHLY_MAP_FILE + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(MONTHLY_MAP, f)
        os.replace(tmp, MONTHLY_MAP_FILE)
    except Exception:
        pass

load_monthly_map()

def resample_monthly(daily):
    months = {}
    for ts, o, h, l, cl, v in daily:
        dt = datetime.fromtimestamp(ts, IST)
        mk = (dt.year, dt.month)
        if mk not in months:
            months[mk] = [int(ts), float(o), float(h), float(l), float(cl), float(v)]
        else:
            m = months[mk]
            m[2] = max(m[2], float(h))
            m[3] = min(m[3], float(l))
            m[4] = float(cl)
            m[5] += float(v)
    return [months[k] for k in sorted(months.keys())]

def analyze_monthly_from_daily(sym, daily, source="1Y"):
    m_bars = resample_monthly(daily)
    if len(m_bars) < 4:
        return None
    res = run_weekly_pine(m_bars, use_close=True)
    if not res:
        return None
    ltp = round(float(daily[-1][4]), 2)
    trend = "BULLISH" if res["w_trend"] == 1 else "BEARISH"
    wave = "RUN" if res["w_dir"] == res["w_trend"] else "PULLBACK"
    eq50 = round(float(res["eq50"]), 2)
    zone = ("DISCOUNT" if ltp <= eq50 else "PREMIUM") if trend == "BULLISH" else ("PREMIUM" if ltp >= eq50 else "DISCOUNT")
    return {
        "trend": trend, "wave": wave, "eq50": eq50, "zone": zone,
        "bars": len(m_bars), "src": source, "updated": today()
    }

def get_monthly_info(sym, daily_1y):
    cur = MONTHLY_MAP.get(sym)
    ltp = round(float(daily_1y[-1][4]), 2) if daily_1y else 0.0
    if cur and cur.get("src") == "3Y" and cur.get("eq50"):
        eq50 = float(cur["eq50"])
        tr = cur["trend"]
        zone = ("DISCOUNT" if ltp <= eq50 else "PREMIUM") if tr == "BULLISH" else ("PREMIUM" if ltp >= eq50 else "DISCOUNT")
        out = dict(cur)
        out["zone"] = zone
        return out
    info = analyze_monthly_from_daily(sym, daily_1y, source="1Y")
    if info:
        MONTHLY_MAP[sym] = info
    return info

def build_monthly_map_3y_job():
    """Fetch 3Y daily candles (3 chunks/stock) ONCE per month to map deep Monthly BOS/CHoCH & 50% EQ."""
    try:
        syms = sorted(fno())
        now_dt = now()
        done_cnt = 0
        for n, s in enumerate(syms):
            if time.time() < API_USAGE.get("limit_hit_until", 0) or API_USAGE.get("count", 0) >= 4300:
                REV["msg"] = f"3Y Monthly Map paused at {n}/{len(syms)} to protect FYERS daily quota (saved {done_cnt})."
                break
            REV["msg"] = f"Building 3Y Monthly Structure Map: {n+1}/{len(syms)} ({s})"
            rows = {}
            for chunk_i in range(3):
                end_dt = now_dt - timedelta(days=chunk_i * 360)
                beg_dt = end_dt - timedelta(days=359)
                try:
                    c = api(
                        "/data/history", symbol=f"NSE:{s}-EQ", resolution="D", date_format="1",
                        range_from=beg_dt.strftime("%Y-%m-%d"), range_to=end_dt.strftime("%Y-%m-%d"),
                        cont_flag="1", oi_flag="0"
                    ).get("candles", [])
                    for r in c:
                        rows[int(r[0])] = r
                except Exception as ex:
                    if "limit" in str(ex).lower() or "5,000" in str(ex):
                        raise
            full_daily = [rows[k] for k in sorted(rows)]
            if len(full_daily) >= 120:
                info = analyze_monthly_from_daily(s, full_daily, source="3Y")
                if info:
                    MONTHLY_MAP[s] = info
                    done_cnt += 1
        save_monthly_map()
        c3y = sum(1 for v in MONTHLY_MAP.values() if v.get("src") == "3Y")
        REV["monthly_status"] = f"3Y Monthly Map Ready ({c3y} stocks • Download & commit monthly_map.json to GitHub)"
        REV["msg"] = f"3Y Monthly Structure built for {done_cnt} stocks! Click 'Scan M+W+D + OI' to rescore."
    except Exception as e:
        save_monthly_map()
        REV["msg"] = f"Monthly Map note: {str(e)[:110]}"
    finally:
        REV["monthly_running"] = False

def get_nifty_daily_cached():
    if NIFTY_DAILY_CACHE["date"] == today() and len(NIFTY_DAILY_CACHE["bars"]) >= 60:
        return NIFTY_DAILY_CACHE["bars"]
    try:
        c = candles("NSE:NIFTY50-INDEX", 365)
        if len(c) >= 60:
            NIFTY_DAILY_CACHE.update(date=today(), bars=c)
            return c
    except Exception:
        pass
    return NIFTY_DAILY_CACHE.get("bars", [])

def causal_weekly_series(daily):
    """Strictly causal bar-by-bar Weekly state machine over daily bars (ZERO look-ahead leakage)."""
    n = len(daily)
    out = [None] * n
    w_trend = w_dir = 0
    w_bos = False
    w_ext = w_ref = w_last_piv = w_prev_h = w_prev_l = None
    w_ext_blk = -1
    run_start_p = run_end_p = None
    run_dir = 0
    blk = 0

    cur_yk = None
    wk_o = wk_h = wk_l = wk_c = None

    def close_week(o, h, l, c, b_idx):
        nonlocal w_trend, w_dir, w_bos, w_ext, w_ref, w_last_piv, w_prev_h, w_prev_l, w_ext_blk
        nonlocal run_start_p, run_end_p, run_dir
        if w_dir == 0:
            w_trend = 1 if c >= o else -1
            w_dir = w_trend
            w_bos = True
            w_last_piv = l if w_dir == 1 else h
            w_prev_l, w_prev_h = l, h
            w_ext = h if w_dir == 1 else l
            w_ext_blk = b_idx
            w_ref = l if w_dir == 1 else h
            run_start_p, run_end_p, run_dir = w_last_piv, w_ext, w_dir
        elif w_dir == 1:
            if h > w_ext:
                w_ext, w_ext_blk, w_ref = h, b_idx, l
            if w_prev_h is not None and c > w_prev_h:
                if w_trend == -1:
                    w_trend = 1
                w_bos = True
            bear_choch = (w_trend == 1 and not w_bos and c < w_last_piv)
            bear_pb = (c < w_ref)
            if ((w_trend == -1 and bear_pb) or (w_trend == 1 and w_bos and bear_pb) or bear_choch) and b_idx > w_ext_blk:
                if w_trend == 1 and not bear_choch:
                    run_start_p, run_end_p, run_dir = w_last_piv, w_ext, 1
                w_prev_h, w_last_piv = w_ext, w_ext
                if bear_choch:
                    w_trend, w_bos = -1, True
                else:
                    w_bos = False
                w_dir, w_ext, w_ext_blk, w_ref = -1, l, b_idx, h
                if w_dir == w_trend:
                    run_start_p, run_end_p, run_dir = w_last_piv, w_ext, -1
        elif w_dir == -1:
            if l < w_ext:
                w_ext, w_ext_blk, w_ref = l, b_idx, h
            if w_prev_l is not None and c < w_prev_l:
                if w_trend == 1:
                    w_trend = -1
                w_bos = True
            bull_choch = (w_trend == -1 and not w_bos and c > w_last_piv)
            bull_pb = (c > w_ref)
            if ((w_trend == 1 and bull_pb) or (w_trend == -1 and w_bos and bull_pb) or bull_choch) and b_idx > w_ext_blk:
                if w_trend == -1 and not bull_choch:
                    run_start_p, run_end_p, run_dir = w_last_piv, w_ext, -1
                w_prev_l, w_last_piv = w_ext, w_ext
                if bull_choch:
                    w_trend, w_bos = 1, True
                else:
                    w_bos = False
                w_dir, w_ext, w_ext_blk, w_ref = 1, h, b_idx, l
                if w_dir == w_trend:
                    run_start_p, run_end_p, run_dir = w_last_piv, w_ext, 1

    for i, bar in enumerate(daily):
        ts, o, h, l, c = int(bar[0]), float(bar[1]), float(bar[2]), float(bar[3]), float(bar[4])
        yk = datetime.fromtimestamp(ts, IST).isocalendar()[:2]
        if cur_yk is None:
            cur_yk, wk_o, wk_h, wk_l, wk_c = yk, o, h, l, c
        elif yk != cur_yk:
            close_week(wk_o, wk_h, wk_l, wk_c, blk)
            blk += 1
            cur_yk, wk_o, wk_h, wk_l, wk_c = yk, o, h, l, c
        else:
            wk_h, wk_l, wk_c = max(wk_h, h), min(wk_l, l), c

        if w_dir != 0 and w_last_piv is not None and w_ext is not None:
            if w_dir == 1:
                lh = max(w_ext, wk_h)
                ll = w_last_piv
            else:
                lh = w_last_piv
                ll = min(w_ext, wk_l)
            run_h = lh if w_dir == w_trend else (run_end_p if run_dir == 1 else run_start_p)
            run_l = ll if w_dir == w_trend else (run_end_p if run_dir == -1 else run_start_p)
            if run_h is not None and run_l is not None and run_h > run_l:
                eq50 = 0.5 * (run_h + run_l)
                leg_rng = max(run_h - run_l, 1e-6)
                pb_depth = (run_h - c) / leg_rng if w_trend == 1 else (c - run_l) / leg_rng
            else:
                eq50, pb_depth = c, 0.5
            out[i] = (
                w_trend,
                1.0 if (w_dir != w_trend) else 0.0,
                eq50,
                max(-0.5, min(1.5, pb_depth))
            )
    return out

def compute_cross_sectional_maps(daily_by_sym, nifty_bars):
    """Strictly causal per-day Nifty 1D/5D returns and Sector peer median 1D returns + breadth."""
    nf_ret1, nf_ret5 = {}, {}
    if nifty_bars and len(nifty_bars) >= 6:
        na = np.array(nifty_bars, float)
        for i in range(5, len(na)):
            dstr = datetime.fromtimestamp(int(na[i, 0]), IST).strftime("%Y-%m-%d")
            nf_ret1[dstr] = (na[i, 4] / max(na[i - 1, 4], 1e-6) - 1.0) * 100.0
            nf_ret5[dstr] = (na[i, 4] / max(na[i - 5, 4], 1e-6) - 1.0) * 100.0

    sec_day_rets = defaultdict(list)
    for sym, bars in daily_by_sym.items():
        sec = SECTOR.get(sym)
        if not sec or len(bars) < 6:
            continue
        for i in range(1, len(bars)):
            dstr = datetime.fromtimestamp(int(bars[i][0]), IST).strftime("%Y-%m-%d")
            r1 = (float(bars[i][4]) / max(float(bars[i - 1][4]), 1e-6) - 1.0) * 100.0
            sec_day_rets[(sec, dstr)].append(r1)

    sec_med = {}
    sec_breadth = {}
    for k, vals in sec_day_rets.items():
        if len(vals) >= 3:
            sec_med[k] = float(np.median(vals))
            sec_breadth[k] = sum(1 for x in vals if x > 0) / float(len(vals))
    return nf_ret1, nf_ret5, sec_med, sec_breadth

def apex_features_from_bars(sym, bars, cs_maps, with_labels=True):
    """33-Feature Pure Non-Lagging M+W+D Feature Extractor (ZERO SMA/EMA/RSI)."""
    a = np.array(bars, float)
    if len(a) < 65:
        return []
    ts, o, h, l, cl, v = a[:, :6].T
    tr = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - cl[:-1]), np.abs(l[1:] - cl[:-1])))
    w_seq = causal_weekly_series(bars)
    nf_ret1, nf_ret5, sec_med, sec_breadth = cs_maps
    sec = SECTOR.get(sym)

    out = []
    start_i = 55 if with_labels else len(cl) - 1
    end_i = len(cl) - 1 if with_labels else len(cl)

    for i in range(start_i, end_i):
        wi = w_seq[i]
        if wi is None:
            continue
        w_tr, w_pb, w_eq50, w_pb_depth = wi
        atr = float(tr[i - 14:i].mean()) or max(cl[i] * 0.01, 0.5)
        atr5 = float(tr[i - 5:i].mean()) or atr
        atr20 = float(tr[i - 20:i].mean()) or atr
        atr_pct = max(atr / max(cl[i], 1e-6) * 100.0, 0.25)

        rng = float(h[i] - l[i]) or 0.05
        clv = (cl[i] - l[i]) / rng
        prev_rng = float(h[i - 1] - l[i - 1]) or 0.05
        prev_clv = (cl[i - 1] - l[i - 1]) / prev_rng
        body_ratio = (cl[i] - o[i]) / rng
        lw_ratio = (min(o[i], cl[i]) - l[i]) / rng
        uw_ratio = (h[i] - max(o[i], cl[i])) / rng

        avg_v20 = float(v[i - 20:i].mean()) + 1.0
        avg_v3 = float(v[i - 3:i].mean()) + 1.0
        rvol = float(v[i] + 1.0) / avg_v20
        log_rvol = math.log(max(rvol, 0.05))
        vol_climax = math.log(max((v[i] + 1.0) / avg_v3, 0.05))
        rng_atr = rng / atr
        effort_vs_spread = log_rvol - math.log(max(rng_atr, 0.25))

        lo5, hi5 = float(l[i - 5:i].min()), float(h[i - 5:i].max())
        lo10, hi10 = float(l[i - 10:i].min()), float(h[i - 10:i].max())
        lo20, hi20 = float(l[i - 20:i].min()), float(h[i - 20:i].max())
        eq20 = 0.5 * (hi20 + lo20)
        pos20 = (cl[i] - lo20) / max(hi20 - lo20, 0.05)

        sw5_b = float(l[i] < lo5 and cl[i] > lo5)
        sw10_b = float(l[i] < lo10 and cl[i] > lo10)
        sw20_b = float(l[i] < lo20 and cl[i] > lo20)
        sw5_s = float(h[i] > hi5 and cl[i] < hi5)
        sw10_s = float(h[i] > hi10 and cl[i] < hi10)
        sw20_s = float(h[i] > hi20 and cl[i] < hi20)

        ret3 = (cl[i] - cl[i - 3]) / atr
        ret5 = (cl[i] - cl[i - 5]) / atr
        path5 = float(np.sum(np.abs(np.diff(cl[i - 5:i + 1])))) or 0.05
        path10 = float(np.sum(np.abs(np.diff(cl[i - 10:i + 1])))) or 0.05
        er5 = abs(cl[i] - cl[i - 5]) / path5
        er10 = abs(cl[i] - cl[i - 10]) / path10
        comp = atr5 / atr20
        rngs5 = h[i - 4:i + 1] - l[i - 4:i + 1]
        nr5 = float(rng <= float(rngs5.min()) * 1.03)

        w_eq_dist = (cl[i] - w_eq50) / atr
        w_in_disc = (cl[i] <= w_eq50)
        w_in_prem = (cl[i] >= w_eq50)

        dstr = datetime.fromtimestamp(int(ts[i]), IST).strftime("%Y-%m-%d")
        st_r1 = (cl[i] / max(cl[i - 1], 1e-6) - 1.0) * 100.0
        st_r5 = (cl[i] / max(cl[i - 5], 1e-6) - 1.0) * 100.0
        rs_nf1 = (st_r1 - nf_ret1.get(dstr, 0.0)) / atr_pct
        rs_nf5 = (st_r5 - nf_ret5.get(dstr, 0.0)) / atr_pct
        rs_sec1 = (st_r1 - sec_med.get((sec, dstr), st_r1)) / atr_pct if sec else 0.0
        sb1 = sec_breadth.get((sec, dstr), 0.5) if sec else 0.5

        bull_sw = (sw5_b > 0 or sw10_b > 0 or sw20_b > 0)
        bear_sw = (sw5_s > 0 or sw10_s > 0 or sw20_s > 0)
        bull_gate = (clv >= 0.56) and (
            bull_sw
            or (lw_ratio >= 0.40 and pos20 <= 0.55)
            or (w_in_disc and pos20 <= 0.35 and body_ratio > 0)
            or (ret5 <= -1.2 and clv >= 0.65)
        )
        bear_gate = (clv <= 0.44) and (
            bear_sw
            or (uw_ratio >= 0.40 and pos20 >= 0.45)
            or (w_in_prem and pos20 >= 0.65 and body_ratio < 0)
            or (ret5 >= 1.2 and clv <= 0.35)
        )

        f = [
            float(w_tr), w_pb, w_eq_dist, w_pb_depth,
            sw5_b, sw10_b, sw20_b, sw5_s, sw10_s, sw20_s,
            lw_ratio, uw_ratio, body_ratio, clv, prev_clv,
            log_rvol, clv * log_rvol, (1.0 - clv) * log_rvol, effort_vs_spread, vol_climax,
            er5, er10, comp, nr5, pos20, (cl[i] - eq20) / atr,
            ret3, ret5, rng_atr, rs_nf1, rs_nf5, rs_sec1, sb1
        ]

        yb = ys = yb_fast = ys_fast = None
        bdays = sdays = None
        br_out = sr_out = None
        if with_labels:
            max_k = min(5, len(cl) - 1 - i)
            if max_k >= 5:
                # 1–5D Option-Swing Barrier: +1.5x ATR Target vs -1.0x ATR SL + Honest 5-Day Mark-to-Market Exit
                b_tgt, b_sl = cl[i] + 1.5 * atr, cl[i] - 1.0 * atr
                b_hit, bdays, br_out = False, 5, None
                for k in range(1, 6):
                    if l[i + k] <= b_sl:
                        b_hit, bdays, br_out = True, k, -1.0; break
                    if h[i + k] >= b_tgt:
                        b_hit, bdays, br_out = True, k, 1.5; break
                if not b_hit:
                    br_out = clamp((cl[i + 5] - cl[i]) / atr, -1.0, 1.5)
                yb = 1 if br_out >= 0.5 else 0

                s_tgt, s_sl = cl[i] - 1.5 * atr, cl[i] + 1.0 * atr
                s_hit, sdays, sr_out = False, 5, None
                for k in range(1, 6):
                    if h[i + k] >= s_sl:
                        s_hit, sdays, sr_out = True, k, -1.0; break
                    if l[i + k] <= s_tgt:
                        s_hit, sdays, sr_out = True, k, 1.5; break
                if not s_hit:
                    sr_out = clamp((cl[i] - cl[i + 5]) / atr, -1.0, 1.5)
                ys = 1 if sr_out >= 0.5 else 0

                # Fast-Ignition Head: +1.0x ATR impulse within 1..3 trading days
                b_fast_tgt = cl[i] + 1.0 * atr
                yb_fast = 0
                for k in range(1, 4):
                    if l[i + k] <= b_sl:
                        yb_fast = 0; break
                    if h[i + k] >= b_fast_tgt:
                        yb_fast = 1; break

                s_fast_tgt = cl[i] - 1.0 * atr
                ys_fast = 0
                for k in range(1, 4):
                    if h[i + k] >= s_sl:
                        ys_fast = 0; break
                    if l[i + k] <= s_fast_tgt:
                        ys_fast = 1; break

        meta = {
            "atr": round(atr, 2), "clv": round(clv * 100), "rvol": round(rvol, 2),
            "lw": round(lw_ratio * 100), "uw": round(uw_ratio * 100),
            "er5": round(er5, 2), "comp": round(comp, 2), "nr5": bool(nr5),
            "effort": round(effort_vs_spread, 2),
            "rs_nf1": round(st_r1 - nf_ret1.get(dstr, 0.0), 2),
            "rs_sec1": round(st_r1 - sec_med.get((sec, dstr), st_r1), 2) if sec else 0.0,
            "bull_sw": bull_sw, "bear_sw": bear_sw,
            "bull_sw20": bool(sw20_b > 0 or sw10_b > 0), "bear_sw20": bool(sw20_s > 0 or sw10_s > 0),
            "abs_bull": bool(clv >= 0.62 and (rvol >= 1.15 or effort_vs_spread >= 0.25)),
            "abs_bear": bool(clv <= 0.38 and (rvol >= 1.15 or effort_vs_spread >= 0.25)),
            "bull_gate": bull_gate, "bear_gate": bear_gate,
            "bdays": bdays, "sdays": sdays, "br_out": br_out, "sr_out": sr_out,
            "close": round(float(cl[i]), 2), "high": round(float(h[i]), 2), "low": round(float(l[i]), 2),
            "w_tr": w_tr, "w_pb": bool(w_pb > 0.5), "w_in_disc": w_in_disc, "w_in_prem": w_in_prem,
            "w_pb_depth": round(w_pb_depth * 100)
        }
        out.append((int(ts[i]), f, yb, ys, yb_fast, ys_fast, meta))
    return out

def _fit_calibrated_ensemble(by_day_rows, all_days, side_name):
    """Chronological Purged 3-Way Split (Train -> 7D Purge -> Platt Calibration -> 7D Purge -> 40D Holdout).
    Reports HONEST realized 5-day Mark-to-Market Expectancy (EV in R), Profit Factor, and Win Rate!
    """
    if HistGradientBoostingClassifier is None or len(all_days) < 85:
        return None, None, "Calibrating (need ≥85 days)", False, 0.35

    purge = 7
    test_days = all_days[-40:]
    cal_days = all_days[-(40 + purge + 25):-(40 + purge)]
    train_days = all_days[:-(40 + purge + 25 + purge)]
    if len(train_days) < 35:
        train_days = all_days[:-(40 + purge)]
        cal_days = []

    def stack_xy(dlist):
        rows = [r for d in dlist for r in (by_day_rows.get(d) or [])]
        if not rows:
            return None, None, None
        X = np.array([r[0] for r in rows], float)
        y1 = np.array([r[1] for r in rows], int)
        y2 = np.array([r[2] for r in rows], int)
        return X, y1, y2

    X_tr, y_tr, yf_tr = stack_xy(train_days)
    if X_tr is None or len(X_tr) < 120 or len(set(y_tr)) < 2:
        return None, None, f"Insufficient {side_name} events ({0 if X_tr is None else len(X_tr)})", False, 0.35

    base_rate = float(np.mean(y_tr))

    def build_raw_ens(X, y):
        gb = HistGradientBoostingClassifier(
            max_iter=75, max_depth=3, learning_rate=0.04,
            min_samples_leaf=30, l2_regularization=2.5, random_state=42
        ).fit(X, y)
        fns = [lambda M, m=gb: m.predict_proba(M)[:, 1]]
        if ExtraTreesClassifier is not None:
            et = ExtraTreesClassifier(
                n_estimators=70, max_depth=6, min_samples_leaf=20, random_state=42, n_jobs=1
            ).fit(X, y)
            fns.append(lambda M, m=et: m.predict_proba(M)[:, 1])
        if LogisticRegression is not None and StandardScaler is not None:
            sc = StandardScaler().fit(X)
            lr = LogisticRegression(C=0.25, max_iter=400).fit(sc.transform(X), y)
            fns.append(lambda M, m=lr, s=sc: m.predict_proba(s.transform(M))[:, 1])
        return lambda M, fs=fns: np.mean([f(M) for f in fs], axis=0)

    raw_main = build_raw_ens(X_tr, y_tr)
    raw_fast = build_raw_ens(X_tr, yf_tr) if len(set(yf_tr)) >= 2 else (lambda M: np.full(len(M), 0.35))

    def make_calibrator(raw_fn, dlist, y_idx):
        if not dlist or LogisticRegression is None:
            return raw_fn
        rows = [r for d in dlist for r in (by_day_rows.get(d) or [])]
        if len(rows) < 40:
            return raw_fn
        Xc = np.array([r[0] for r in rows], float)
        yc = np.array([r[y_idx] for r in rows], int)
        if len(set(yc)) < 2:
            return raw_fn
        pc = np.clip(raw_fn(Xc), 1e-4, 1.0 - 1e-4)
        logit = np.log(pc / (1.0 - pc)).reshape(-1, 1)
        platt = LogisticRegression(C=1.0, max_iter=200).fit(logit, yc)
        def cal_fn(M, rf=raw_fn, pl=platt):
            p = np.clip(rf(M), 1e-4, 1.0 - 1e-4)
            lg = np.log(p / (1.0 - p)).reshape(-1, 1)
            return pl.predict_proba(lg)[:, 1]
        return cal_fn

    cal_main = make_calibrator(raw_main, cal_days, 1)
    cal_fast = make_calibrator(raw_fast, cal_days, 2)

    r_outs, wins, ds = [], [], []
    for d in test_days:
        rows_d = by_day_rows.get(d)
        if not rows_d:
            continue
        Xt = np.array([r[0] for r in rows_d], float)
        p = cal_main(Xt)
        for j in np.argsort(p)[-2:]:
            if p[j] >= max(0.32, base_rate * 1.05):
                ro = float(rows_d[j][4])
                r_outs.append(ro)
                wins.append(1 if ro > 0 else 0)
                ds.append(rows_d[j][3])
    if len(r_outs) < 12:
        r_outs, wins, ds = [], [], []
        for d in test_days:
            rows_d = by_day_rows.get(d)
            if not rows_d:
                continue
            Xt = np.array([r[0] for r in rows_d], float)
            p = cal_main(Xt)
            for j in np.argsort(p)[-2:]:
                ro = float(rows_d[j][4])
                r_outs.append(ro)
                wins.append(1 if ro > 0 else 0)
                ds.append(rows_d[j][3])

    if r_outs:
        hr = float(np.mean(wins))
        ev = float(np.mean(r_outs))
        pos_r = sum(x for x in r_outs if x > 0)
        neg_r = abs(sum(x for x in r_outs if x < 0))
        pf = pos_r / max(neg_r, 0.25)
        avg_d = float(np.mean(ds))
        active_edge = (ev >= 0.08 and pf >= 1.15)
        badge = "✅ ACTIVE EDGE" if active_edge else ("⚖️ NEUTRAL" if ev >= -0.05 else "⚠️ WEAK EDGE")
        hr_txt = (
            f"40D Purged 1–5D Backtest (1.5x/1.0x + 5D MTM): {100*hr:.0f}% Win ({len(r_outs)} setups) • "
            f"EV: {ev:+.2f}R • PF: {pf:.2f} • Avg {avg_d:.1f}D • {badge}"
        )
    else:
        active_edge = False
        hr_txt = "40D Purged 1–5D Backtest: calibrating"

    all_tr_days = all_days[:-25 - purge] if len(all_days) > 70 else all_days
    final_cal_days = all_days[-25:] if len(all_days) > 70 else []
    Xf, yf1, yf2 = stack_xy(all_tr_days)
    if Xf is not None and len(set(yf1)) >= 2:
        base_rate = float(np.mean(yf1))
        fin_raw_main = build_raw_ens(Xf, yf1)
        fin_raw_fast = build_raw_ens(Xf, yf2) if len(set(yf2)) >= 2 else (lambda M: np.full(len(M), 0.35))
        fin_main = make_calibrator(fin_raw_main, final_cal_days, 1)
        fin_fast = make_calibrator(fin_raw_fast, final_cal_days, 2)
    else:
        fin_main, fin_fast = cal_main, cal_fast
    return fin_main, fin_fast, hr_txt, active_edge, base_rate

def enrich_oi_buildup(sym, side_lbl, ltp, chg_pct):
    """3-Layer OI Buildup Confirmation Engine (quota-safe with 10-min cache):
      1. Live Futures OI Buildup (4-Quadrant: Long Buildup / Short Covering / Short Buildup / Long Unwinding)
      2. 5-Day Multi-Session Futures OI Trend (institutional accumulation/unwinding)
      3. Live Stock Option-Chain OI Buildup (ATM ±5 strikes PE vs CE OI change + nearest Call/Put Wall)
    """
    ckey = (today(), sym, side_lbl)
    cached = OI_DETAIL_CACHE.get(ckey)
    if cached and (time.time() - cached["ts"] < 600):
        return dict(cached["data"])

    res = {
        "oi": None, "oi_quad": "–", "oi_5d": None,
        "opt_bias": "–", "opt_net_l": None, "cw": None, "pw": None,
        "oi_badge": "⚖️ OI MIXED", "oi_cls": "t-mid", "oi_score": 0.0
    }
    futs = fno()
    fut_sym = futs.get(sym)
    fut_support = 0
    opt_support = 0

    if fut_sym and API_USAGE.get("count", 0) < 4400:
        try:
            d = next(iter(api("/data/depth", symbol=fut_sym, ohlcv_flag=1)["d"].values()))
            oi_v, pdoi = float(d.get("oi") or 0), float(d.get("pdoi") or 0)
            if pdoi > 0:
                oi_pct = round((oi_v / pdoi - 1.0) * 100.0, 2)
                if abs(oi_pct) <= 25.0:
                    res["oi"] = oi_pct
                    px_up = (chg_pct >= 0)
                    if px_up and oi_pct >= 0.5:
                        res["oi_quad"] = "LONG BUILDUP"
                        fut_support = 1 if side_lbl == "BULL" else -1
                    elif px_up and oi_pct <= -0.5:
                        res["oi_quad"] = "SHORT COVERING"
                        fut_support = 2 if side_lbl == "BULL" else -1
                    elif (not px_up) and oi_pct >= 0.5:
                        res["oi_quad"] = "SHORT BUILDUP"
                        fut_support = 1 if side_lbl == "BEAR" else -1
                    elif (not px_up) and oi_pct <= -0.5:
                        res["oi_quad"] = "LONG UNWINDING"
                        fut_support = 2 if side_lbl == "BEAR" else -1
                    else:
                        res["oi_quad"] = "FLAT OI"
        except Exception:
            pass

    if fut_sym and API_USAGE.get("count", 0) < 4400:
        f5c = FUT_5D_CACHE.get((today(), sym))
        if f5c and (time.time() - f5c["ts"] < 1200):
            res["oi_5d"] = f5c["val"]
        else:
            try:
                fc = candles(fut_sym, 12, oi=True, res="D")
                ois = [float(b[6]) for b in fc if len(b) > 6 and float(b[6] or 0) > 0]
                if len(ois) >= 4:
                    oi_5d = round((ois[-1] / ois[-4] - 1.0) * 100.0, 1)
                    if abs(oi_5d) <= 40.0:
                        res["oi_5d"] = oi_5d
                        FUT_5D_CACHE[(today(), sym)] = {"ts": time.time(), "val": oi_5d}
            except Exception:
                pass

    if API_USAGE.get("count", 0) < 4400:
        try:
            chain = api(
                "/data/options-chain-v3", symbol=f"NSE:{sym}-EQ", strikecount=5, timestamp=""
            ).get("data", {}).get("optionsChain", [])
            ce_ch = pe_ch = 0.0
            best_ce = (0.0, None)
            best_pe = (0.0, None)
            for o in chain:
                ot = o.get("option_type")
                oich = float(o.get("oich") or 0)
                oi_tot = float(o.get("oi") or 0)
                st = o.get("strike_price")
                if ot == "CE":
                    ce_ch += oich
                    if oi_tot > best_ce[0]:
                        best_ce = (oi_tot, st)
                elif ot == "PE":
                    pe_ch += oich
                    if oi_tot > best_pe[0]:
                        best_pe = (oi_tot, st)
            if best_ce[1] is not None:
                res["cw"] = int(best_ce[1]) if float(best_ce[1]).is_integer() else best_ce[1]
            if best_pe[1] is not None:
                res["pw"] = int(best_pe[1]) if float(best_pe[1]).is_integer() else best_pe[1]
            denom = max(abs(ce_ch) + abs(pe_ch), 1.0)
            net_diff = pe_ch - ce_ch
            res["opt_net_l"] = round(net_diff / 100000.0, 2)
            dir_sign = 1 if side_lbl == "BULL" else -1
            bias_ratio = dir_sign * net_diff / denom
            if side_lbl == "BULL":
                if pe_ch > 0 and ce_ch < 0:
                    res["opt_bias"] = "Put Write + Call Cover"
                    opt_support = 2
                elif bias_ratio > 0.15:
                    res["opt_bias"] = "Put Writers Support"
                    opt_support = 1
                elif bias_ratio < -0.20:
                    res["opt_bias"] = "Call Writers Heavy"
                    opt_support = -1
                else:
                    res["opt_bias"] = "Balanced Chain"
            else:
                if ce_ch > 0 and pe_ch < 0:
                    res["opt_bias"] = "Call Write + Put Unwind"
                    opt_support = 2
                elif bias_ratio > 0.15:
                    res["opt_bias"] = "Call Writers Resistance"
                    opt_support = 1
                elif bias_ratio < -0.20:
                    res["opt_bias"] = "Put Writers Heavy"
                    opt_support = -1
                else:
                    res["opt_bias"] = "Balanced Chain"
        except Exception:
            pass

    total_sup = fut_support + opt_support
    if total_sup >= 3:
        res.update(oi_badge="🔥 A+ OI FUEL", oi_cls="t-aplus", oi_score=0.07)
    elif total_sup >= 1:
        res.update(oi_badge="✅ OI CONFIRMS", oi_cls="t-up" if side_lbl == "BULL" else "t-fall", oi_score=0.04)
    elif total_sup <= -1:
        res.update(oi_badge="⚠️ OI AGAINST", oi_cls="t-warn", oi_score=-0.05)
    else:
        res.update(oi_badge="⚖️ OI MIXED", oi_cls="t-mid", oi_score=0.0)

    OI_DETAIL_CACHE[ckey] = {"ts": time.time(), "data": res}
    return res

def train_reversal_model():
    if HistGradientBoostingClassifier is None:
        raise Exception("scikit-learn not installed yet")
    syms = sorted(fno())
    daily_by_sym = {}
    for n, s in enumerate(syms):
        if n % 25 == 0:
            REV["msg"] = f"APEX M+W+D: Loading 1Y Daily History {n+1}/{len(syms)} ({s})"
        try:
            c = get_daily_cached(s)
            if len(c) >= 65:
                daily_by_sym[s] = c
        except Exception:
            pass

    nifty_bars = get_nifty_daily_cached()
    cs_maps = compute_cross_sectional_maps(daily_by_sym, nifty_bars)

    by_day_bull, by_day_bear = defaultdict(list), defaultdict(list)
    for n, (s, c) in enumerate(daily_by_sym.items()):
        if n % 40 == 0:
            REV["msg"] = f"Extracting Causal W+D SMC/Absorption/Alpha Features ({n+1}/{len(daily_by_sym)})..."
        for ts, f, yb, ys, ybf, ysf, m in apex_features_from_bars(s, c, cs_maps, with_labels=True):
            if m["bull_gate"] and yb is not None and ybf is not None and m["br_out"] is not None:
                by_day_bull[ts].append((f, yb, ybf, m["bdays"], m["br_out"]))
            if m["bear_gate"] and ys is not None and ysf is not None and m["sr_out"] is not None:
                by_day_bear[ts].append((f, ys, ysf, m["sdays"], m["sr_out"]))

    all_days = sorted(set(by_day_bull.keys()) | set(by_day_bear.keys()))
    if len(all_days) < 85:
        raise Exception(f"Not enough historical days ({len(all_days)}) for Purged M+W+D Training")

    if len(daily_by_sym) < 120:
        raise Exception(f"Only {len(daily_by_sym)} stocks loaded (FYERS pause/incomplete cache) — will auto-retry when full cache ready.")

    REV["msg"] = "Training Dual-Head Calibrated 3-Model Ensemble (1–5D 1.5x/1.0x MTM + 1–3D Fast Ignition)..."
    b_fn, bf_fn, b_hr, b_edge, b_base = _fit_calibrated_ensemble(by_day_bull, all_days, "BULL")
    s_fn, sf_fn, s_hr, s_edge, s_base = _fit_calibrated_ensemble(by_day_bear, all_days, "BEAR")

    REV_MODEL.update(
        date=today(), bull_fn=b_fn, bear_fn=s_fn,
        bull_fast_fn=bf_fn, bear_fast_fn=sf_fn,
        bull_hr=b_hr, bear_hr=s_hr, bull_edge=b_edge, bear_edge=s_edge,
        bull_base=b_base, bear_base=s_base
    )

def rev_scan_job(force_retrain=False, lock_eod=False):
    try:
        if force_retrain or REV_MODEL["date"] != today() or REV_MODEL["bull_fn"] is None:
            train_reversal_model()

        t = now()
        hm = t.strftime("%H:%M")
        is_live = is_trading_day(t) and ("09:15" <= hm < "15:30") and (not lock_eod)
        mode_lbl = "LIVE" if is_live else "LOCKED"

        syms = sorted(fno())
        daily_by_sym = {}
        for s in syms:
            c = DAILY_CACHE.get((today(), s))
            if not c or len(c) < 65:
                continue
            bars = list(c)
            if is_live and s in LIVE_OHLC and LIVE_OHLC[s][3] > 0:
                op, hi, lo, lp, vol, _ = LIVE_OHLC[s]
                last_dt = datetime.fromtimestamp(bars[-1][0], IST).strftime("%Y-%m-%d")
                live_bar = [int(time.time()), op, hi, lo, lp, vol]
                if last_dt == today():
                    bars[-1] = live_bar
                else:
                    bars.append(live_bar)
            daily_by_sym[s] = bars

        nifty_bars = get_nifty_daily_cached()
        cs_maps = compute_cross_sectional_maps(daily_by_sym, nifty_bars)

        bull_cands, bear_cands = [], []
        Xb_list, mb_list, Xs_list, ms_list = [], [], [], []
        for s, bars in daily_by_sym.items():
            feat_rows = apex_features_from_bars(s, bars, cs_maps, with_labels=False)
            if not feat_rows:
                continue
            ts_sig, f, _, _, _, _, meta = feat_rows[-1]
            meta["sig_date"] = datetime.fromtimestamp(ts_sig, IST).strftime("%d %b")
            chg_pct = float(LIVE_OHLC[s][5]) if s in LIVE_OHLC else round((float(bars[-1][4]) / max(float(bars[-2][4]), 1e-6) - 1.0) * 100.0, 2)
            meta["chg"] = round(chg_pct, 2)

            w_info = WEEKLY_MAP.get(s) or analyze_weekly(s, bars)
            m_info = get_monthly_info(s, bars)
            meta["w_tag"] = f"W-{w_info['trend'][:4]} {w_info['wave']} ({w_info['zone'][:4]})" if w_info else "W-N/A"
            meta["m_tag"] = f"M-{m_info['trend'][:4]} {m_info['zone'][:4]} ({m_info.get('src','1Y')})" if m_info else "M-N/A"

            meta["mw_bull"] = bool(
                w_info and w_info["trend"] == "BULLISH" and w_info["zone"] == "DISCOUNT"
                and (not m_info or m_info["trend"] == "BULLISH" or m_info["zone"] == "DISCOUNT")
            )
            meta["mw_bear"] = bool(
                w_info and w_info["trend"] == "BEARISH" and w_info["zone"] == "PREMIUM"
                and (not m_info or m_info["trend"] == "BEARISH" or m_info["zone"] == "PREMIUM")
            )
            meta["w_bull_ok"] = bool(w_info and w_info["trend"] == "BULLISH")
            meta["w_bear_ok"] = bool(w_info and w_info["trend"] == "BEARISH")

            if meta["bull_gate"]:
                Xb_list.append(f); mb_list.append((s, meta))
            if meta["bear_gate"]:
                Xs_list.append(f); ms_list.append((s, meta))

        rr_mult = 1.5
        b_base = float(REV_MODEL.get("bull_base") or 0.35)
        s_base = float(REV_MODEL.get("bear_base") or 0.35)

        if Xb_list and REV_MODEL["bull_fn"] is not None:
            Xb = np.array(Xb_list, float)
            pb = REV_MODEL["bull_fn"](Xb)
            pbf = REV_MODEL["bull_fast_fn"](Xb) if REV_MODEL["bull_fast_fn"] else np.full(len(Xb), 0.35)
            for i, (s, m) in enumerate(mb_list):
                pr, pr_f = float(pb[i]), float(pbf[i])
                tags = []
                if m["bull_sw20"]: tags.append("10/20D Sweep")
                elif m["bull_sw"]: tags.append("5D Sweep")
                if m["abs_bull"]: tags.append("Wyckoff Absorb")
                if m["lw"] >= 42: tags.append(f"LW {m['lw']}%")
                if m["nr5"] or m["comp"] <= 0.78: tags.append("Coil")
                if m["rs_sec1"] >= 0.5: tags.append(f"Sec α +{m['rs_sec1']:.1f}%")
                if m["mw_bull"]: tags.append("M+W Discount")
                sl_dist = max(0.9 * m["atr"], min(1.3 * m["atr"], (m["close"] - m["low"]) + 0.15 * m["atr"]))
                bull_cands.append({
                    "sym": s, "sector": SECTOR.get(s, "OTHER"),
                    "prob": round(pr * 100, 1), "fast_prob": round(pr_f * 100, 1),
                    "ev": round(pr * rr_mult - (1.0 - pr), 2),
                    "lift": round(pr / max(b_base, 0.10), 2),
                    "m_tag": m["m_tag"], "w_tag": m["w_tag"], "mw_aligned": m["mw_bull"],
                    "sig_date": m["sig_date"], "ltp": m["close"], "chg": m["chg"],
                    "tgt": round(m["close"] + 1.5 * m["atr"], 2),
                    "sl": round(m["close"] - sl_dist, 2),
                    "rvol": m["rvol"], "clv": m["clv"], "er5": m["er5"],
                    "tags": ", ".join(tags) or "Bottom Reclaim",
                    "rank": pr + 0.25 * pr_f + (0.06 if m["mw_bull"] else (0.02 if m["w_bull_ok"] else 0.0)) + (0.02 if m["bull_sw20"] else 0.0)
                })

        if Xs_list and REV_MODEL["bear_fn"] is not None:
            Xs = np.array(Xs_list, float)
            ps = REV_MODEL["bear_fn"](Xs)
            psf = REV_MODEL["bear_fast_fn"](Xs) if REV_MODEL["bear_fast_fn"] else np.full(len(Xs), 0.35)
            for i, (s, m) in enumerate(ms_list):
                pr, pr_f = float(ps[i]), float(psf[i])
                tags = []
                if m["bear_sw20"]: tags.append("10/20D Sweep")
                elif m["bear_sw"]: tags.append("5D Sweep")
                if m["abs_bear"]: tags.append("Wyckoff Distrib")
                if m["uw"] >= 42: tags.append(f"UW {m['uw']}%")
                if m["nr5"] or m["comp"] <= 0.78: tags.append("Coil")
                if m["rs_sec1"] <= -0.5: tags.append(f"Sec α {m['rs_sec1']:.1f}%")
                if m["mw_bear"]: tags.append("M+W Premium")
                sl_dist = max(0.9 * m["atr"], min(1.3 * m["atr"], (m["high"] - m["close"]) + 0.15 * m["atr"]))
                bear_cands.append({
                    "sym": s, "sector": SECTOR.get(s, "OTHER"),
                    "prob": round(pr * 100, 1), "fast_prob": round(pr_f * 100, 1),
                    "ev": round(pr * rr_mult - (1.0 - pr), 2),
                    "lift": round(pr / max(s_base, 0.10), 2),
                    "m_tag": m["m_tag"], "w_tag": m["w_tag"], "mw_aligned": m["mw_bear"],
                    "sig_date": m["sig_date"], "ltp": m["close"], "chg": m["chg"],
                    "tgt": round(m["close"] - 1.5 * m["atr"], 2),
                    "sl": round(m["close"] + sl_dist, 2),
                    "rvol": m["rvol"], "clv": m["clv"], "er5": m["er5"],
                    "tags": ", ".join(tags) or "Top Rejection",
                    "rank": pr + 0.25 * pr_f + (0.06 if m["mw_bear"] else (0.02 if m["w_bear_ok"] else 0.0)) + (0.02 if m["bear_sw20"] else 0.0)
                })

        bull_top = sorted(bull_cands, key=lambda x: x["rank"], reverse=True)[:6]
        bear_top = sorted(bear_cands, key=lambda x: x["rank"], reverse=True)[:6]

        REV["msg"] = "Checking 3-Layer OI Buildup (Futures 4-Quad + 5D OI + Stock Option Chain)..."
        for side_lbl, arr in (("BULL", bull_top), ("BEAR", bear_top)):
            for item in arr:
                oi_info = enrich_oi_buildup(item["sym"], side_lbl, item["ltp"], item["chg"])
                item.update(oi_info)
                item["rank"] += oi_info["oi_score"]
                oi_ok = oi_info["oi_score"] > 0
                if item["mw_aligned"] and item["prob"] >= 38.0 and item["fast_prob"] >= 38.0 and oi_ok:
                    item["tier"] = "A+ APEX"
                elif (item["prob"] >= 33.0 or item["lift"] >= 1.10) and (item["mw_aligned"] or oi_ok):
                    item["tier"] = "STRONG"
                else:
                    item["tier"] = "WATCH"
            arr.sort(key=lambda x: (x["tier"] == "A+ APEX", x["tier"] == "STRONG", x["rank"]), reverse=True)

        c3y = sum(1 for v in MONTHLY_MAP.values() if v.get("src") == "3Y")
        REV["monthly_status"] = (
            f"3Y Monthly Map Active ({c3y} stocks)" if c3y >= 50
            else "Using 1Y Monthly Structure (0 extra API • click 'Build 3Y Monthly Map' 1x/month for deep M-BOS)"
        )
        REV["bull"] = bull_top
        REV["bear"] = bear_top
        REV["bull_hr"] = REV_MODEL["bull_hr"]
        REV["bear_hr"] = REV_MODEL["bear_hr"]
        REV["mode"] = mode_lbl
        REV["at"] = now().strftime("%H:%M:%S IST")
        golden = " • 🔥 GOLDEN 3:10–3:25 PM POSITIONAL WINDOW" if (is_live and "15:10" <= hm <= "15:28") else ""
        REV["msg"] = f"{'⚡ LIVE 1D Forming Preview' if is_live else '🔒 EOD 1D Close LOCKED'}{golden} • M+W+D + 3-Layer OI • Updated {REV['at']}"
    except Exception as e:
        REV["msg"] = f"APEX Scan Failed: {str(e)[:120]}"
    finally:
        REV["running"] = False
        gc.collect()

# ---------- 5. MARKET STRUCTURE (WEEKLY + AUTO 3H BOS/CHoCH + LIVE 15M BLINKING CMP) ----------
def resample_weekly(daily):
    weeks = {}
    for ts, o, h, l, cl, v in daily:
        dt = datetime.fromtimestamp(ts, IST)
        yk = dt.isocalendar()[:2]
        if yk not in weeks:
            weeks[yk] = [int(ts), float(o), float(h), float(l), float(cl), float(v)]
        else:
            w = weeks[yk]
            w[2] = max(w[2], float(h))
            w[3] = min(w[3], float(l))
            w[4] = float(cl)
            w[5] += float(v)
    return [weeks[k] for k in sorted(weeks.keys())]

def run_weekly_pine(w_bars, use_close=True):
    if len(w_bars) < 4:
        return None
    w_trend = w_dir = 0
    w_bos = False
    w_ext = w_ref = w_last_piv = w_prev_h = w_prev_l = None
    w_ext_ts = w_ext_blk = w_last_piv_ts = None
    run_start_p = run_end_p = None
    run_dir = 0
    pivots = []

    for blk, (ts, o, h, l, c, _) in enumerate(w_bars[:-1]):
        if w_dir == 0:
            w_trend = 1 if c >= o else -1
            w_dir = w_trend
            w_bos = True
            w_last_piv = l if w_dir == 1 else h
            w_last_piv_ts = ts
            w_prev_l, w_prev_h = l, h
            w_ext = h if w_dir == 1 else l
            w_ext_ts, w_ext_blk = ts, blk
            w_ref = l if w_dir == 1 else h
            run_start_p, run_end_p, run_dir = w_last_piv, w_ext, w_dir
            pivots.append({"ts": w_last_piv_ts, "p": round(w_last_piv, 2), "t": "L" if w_dir == 1 else "H"})
        elif w_dir == 1:
            if h > w_ext:
                w_ext, w_ext_ts, w_ext_blk, w_ref = h, ts, blk, l
            if w_prev_h is not None and c > w_prev_h:
                if w_trend == -1:
                    w_trend = 1
                w_bos = True
            bear_choch = (w_trend == 1 and not w_bos and c < w_last_piv)
            bear_pb = (c < w_ref) if use_close else (l < w_ref)
            can_lock_h = (w_trend == -1 and bear_pb) or (w_trend == 1 and w_bos and bear_pb) or bear_choch
            if can_lock_h and blk > w_ext_blk:
                pivots.append({"ts": w_ext_ts, "p": round(w_ext, 2), "t": "H"})
                if w_trend == 1 and not bear_choch:
                    run_start_p, run_end_p, run_dir = w_last_piv, w_ext, 1
                w_prev_h, w_last_piv, w_last_piv_ts = w_ext, w_ext, w_ext_ts
                if bear_choch:
                    w_trend, w_bos = -1, True
                else:
                    w_bos = False
                w_dir, w_ext, w_ext_ts, w_ext_blk, w_ref = -1, l, ts, blk, h
                if w_dir == w_trend:
                    run_start_p, run_end_p, run_dir = w_last_piv, w_ext, -1
        elif w_dir == -1:
            if l < w_ext:
                w_ext, w_ext_ts, w_ext_blk, w_ref = l, ts, blk, h
            if w_prev_l is not None and c < w_prev_l:
                if w_trend == 1:
                    w_trend = -1
                w_bos = True
            bull_choch = (w_trend == -1 and not w_bos and c > w_last_piv)
            bull_pb = (c > w_ref) if use_close else (h > w_ref)
            can_lock_l = (w_trend == 1 and bull_pb) or (w_trend == -1 and w_bos and bull_pb) or bull_choch
            if can_lock_l and blk > w_ext_blk:
                pivots.append({"ts": w_ext_ts, "p": round(w_ext, 2), "t": "L"})
                if w_trend == -1 and not bull_choch:
                    run_start_p, run_end_p, run_dir = w_last_piv, w_ext, -1
                w_prev_l, w_last_piv, w_last_piv_ts = w_ext, w_ext, w_ext_ts
                if bull_choch:
                    w_trend, w_bos = 1, True
                else:
                    w_bos = False
                w_dir, w_ext, w_ext_ts, w_ext_blk, w_ref = 1, h, ts, blk, l
                if w_dir == w_trend:
                    run_start_p, run_end_p, run_dir = w_last_piv, w_ext, 1

    if w_dir == 0 or not pivots:
        return None

    lts, lo, lh, ll, lc, _ = w_bars[-1]
    if w_dir == 1:
        live_p = max(w_ext, lh)
        live_ts = lts if lh >= w_ext else w_ext_ts
        live_h, live_l = live_p, w_last_piv
    else:
        live_p = min(w_ext, ll)
        live_ts = lts if ll <= w_ext else w_ext_ts
        live_h, live_l = w_last_piv, live_p

    pivots.append({"ts": int(live_ts), "p": round(live_p, 2), "t": "H" if w_dir == 1 else "L"})

    live_run_h = live_h if w_dir == w_trend else (run_end_p if run_dir == 1 else run_start_p)
    live_run_l = live_l if w_dir == w_trend else (run_end_p if run_dir == -1 else run_start_p)
    eq50 = round((live_run_h + live_run_l) * 0.5, 2) if (live_run_h and live_run_l) else round(lc, 2)

    return {
        "w_trend": w_trend, "w_dir": w_dir, "w_bos": w_bos,
        "eq50": eq50, "pivots": pivots, "leg_start_ts": w_last_piv_ts
    }

def run_3h_pine(bars_3h, w_dir, w_bos, use_close=True):
    if len(bars_3h) < 4:
        return [], "Developing", 0, ""
    lock_bull = (w_dir == 1 and not w_bos)
    lock_bear = (w_dir == -1 and not w_bos)

    h_t = h_d = 0
    h_b = False
    h_e = h_et = h_r = h_lp = h_lpt = h_ap = h_apt = h_ph = h_pl = None
    last_evt = ""
    pivots = []

    for ts, o, h, l, c, _ in bars_3h[:-1]:
        ts = int(ts)
        if h_d == 0:
            h_t = w_dir if w_dir != 0 else (1 if c >= o else -1)
            h_d, h_b = h_t, True
            h_lp = l if h_d == 1 else h
            h_lpt = h_apt = h_et = ts
            h_ap, h_pl, h_ph = h_lp, l, h
            h_e = h if h_d == 1 else l
            h_r = l if h_d == 1 else h
            pivots.append({"ts": h_lpt, "p": round(h_lp, 2), "t": "L" if h_d == 1 else "H"})
        elif h_d == 1:
            if h > h_e:
                h_e, h_et, h_r = h, ts, l
            if h_ph is not None and c > h_ph:
                if h_t == -1 and not lock_bear:
                    h_t = 1
                    last_evt = "3H CHoCH ↑"
                else:
                    last_evt = "3H BOS ↑"
                h_b = True
            bc = (h_t == 1 and not h_b and c < h_lp)
            bp = (c < h_r) if use_close else (l < h_r)
            if bc and lock_bull and h_apt is not None:
                if len(pivots) > 1:
                    pivots.pop()
                h_lp, h_lpt = h_ap, h_apt
                h_d, h_b, h_e, h_et, h_r = -1, False, l, ts, h
            elif ((h_t == -1 and bp) or (h_t == 1 and h_b and bp) or (bc and not lock_bull)) and ts > h_et:
                pivots.append({"ts": h_et, "p": round(h_e, 2), "t": "H"})
                h_ap, h_apt = h_lp, h_lpt
                h_ph, h_lp, h_lpt = h_e, h_e, h_et
                if bc and not lock_bull:
                    h_t, h_b = -1, True
                    last_evt = "3H CHoCH ↓"
                else:
                    h_b = False
                h_d, h_e, h_et, h_r = -1, l, ts, h
        elif h_d == -1:
            if l < h_e:
                h_e, h_et, h_r = l, ts, h
            if h_pl is not None and c < h_pl:
                if h_t == 1 and not lock_bull:
                    h_t = -1
                    last_evt = "3H CHoCH ↓"
                else:
                    last_evt = "3H BOS ↓"
                h_b = True
            bc = (h_t == -1 and not h_b and c > h_lp)
            bp = (c > h_r) if use_close else (h > h_r)
            if bc and lock_bear and h_apt is not None:
                if len(pivots) > 1:
                    pivots.pop()
                h_lp, h_lpt = h_ap, h_apt
                h_d, h_b, h_e, h_et, h_r = 1, False, h, ts, l
            elif ((h_t == 1 and bp) or (h_t == -1 and h_b and bp) or (bc and not lock_bear)) and ts > h_et:
                pivots.append({"ts": h_et, "p": round(h_e, 2), "t": "L"})
                h_ap, h_apt = h_lp, h_lpt
                h_pl, h_lp, h_lpt = h_e, h_e, h_et
                if bc and not lock_bear:
                    h_t, h_b = 1, True
                    last_evt = "3H CHoCH ↑"
                else:
                    h_b = False
                h_d, h_e, h_et, h_r = 1, h, ts, l

    lts, _, lh, ll, _, _ = bars_3h[-1]
    if h_d == 1:
        lp = max(h_e, lh)
        lt = int(lts) if lh >= h_e else h_et
    else:
        lp = min(h_e, ll)
        lt = int(lts) if ll <= h_e else h_et
    if h_d != 0:
        pivots.append({"ts": lt, "p": round(lp, 2), "t": "H" if h_d == 1 else "L"})

    st3 = "3H HH-HL (BULL)" if h_t == 1 else ("3H LH-LL (BEAR)" if h_t == -1 else "INIT")
    if h_t != 0 and h_d != h_t:
        st3 += " • 3H PB"
    return pivots, st3, h_t, last_evt

def run_15m_trend(bars_15m):
    if len(bars_15m) < 4:
        return 1, "15m HH-HL (BULL)", None, None
    t_dir = d_dir = 0
    bos = False
    ext = ref = lpiv = prev_h = prev_l = None
    for _, o, h, l, c, _ in bars_15m:
        if d_dir == 0:
            t_dir = 1 if c >= o else -1
            d_dir, bos = t_dir, True
            lpiv = l if d_dir == 1 else h
            prev_l, prev_h = l, h
            ext = h if d_dir == 1 else l
            ref = l if d_dir == 1 else h
        elif d_dir == 1:
            if h > ext:
                ext, ref = h, l
            if prev_h is not None and c > prev_h:
                t_dir, bos = 1, True
            bear_ch = (t_dir == 1 and not bos and c < lpiv)
            if (t_dir == -1 and c < ref) or (t_dir == 1 and bos and c < ref) or bear_ch:
                prev_h, lpiv = ext, ext
                if bear_ch:
                    t_dir, bos = -1, True
                else:
                    bos = False
                d_dir, ext, ref = -1, l, h
        elif d_dir == -1:
            if l < ext:
                ext, ref = l, h
            if prev_l is not None and c < prev_l:
                t_dir, bos = -1, True
            bull_ch = (t_dir == -1 and not bos and c > lpiv)
            if (t_dir == 1 and c > ref) or (t_dir == -1 and bos and c > ref) or bull_ch:
                prev_l, lpiv = ext, ext
                if bull_ch:
                    t_dir, bos = 1, True
                else:
                    bos = False
                d_dir, ext, ref = 1, h, l
    lbl = "15m HH-HL (BULL)" if t_dir == 1 else "15m LH-LL (BEAR)"
    return (1 if t_dir >= 0 else -1), lbl, prev_h, prev_l

def get_15m_status(sym, live_ltp=None, force=False):
    cached = M15_CACHE.get(sym)
    if force or not cached or (time.time() - cached["ts"] > 300):
        try:
            bars = candles(f"NSE:{sym}-EQ", 7, res="15")
            tr, lbl, ph, pl = run_15m_trend(bars)
            cached = {"ts": time.time(), "trend": tr, "label": lbl, "ph": ph, "pl": pl}
            M15_CACHE[sym] = cached
        except Exception:
            if not cached:
                cached = {"ts": time.time(), "trend": 1, "label": "15m HH-HL (BULL)", "ph": None, "pl": None}
    tr, lbl = cached["trend"], cached["label"]
    if live_ltp is not None:
        if cached["ph"] is not None and live_ltp > cached["ph"]:
            tr, lbl = 1, "15m HH-HL (BULL)"
        elif cached["pl"] is not None and live_ltp < cached["pl"]:
            tr, lbl = -1, "15m LH-LL (BEAR)"
    return tr, lbl

def compute_h3_badge(w_trend_str, w_wave, w_zone, h_t, h_evt):
    if h_t == 0:
        return "–", False
    if w_trend_str == "BULLISH" and h_t == 1:
        if w_wave == "PULLBACK" and w_zone == "DISCOUNT":
            return f"⚡ W-BULL DISC + 3H TURN ({h_evt or 'HH-HL'})", True
        return f"✅ 3H BULL ({h_evt or 'HH-HL'})", True
    if w_trend_str == "BEARISH" and h_t == -1:
        if w_wave == "PULLBACK" and w_zone == "PREMIUM":
            return f"⚡ W-BEAR PREM + 3H TURN ({h_evt or 'LH-LL'})", True
        return f"✅ 3H BEAR ({h_evt or 'LH-LL'})", True
    return f"3H {'BULL' if h_t == 1 else 'BEAR'} (Counter)", False

def analyze_weekly(sym, daily):
    w_bars = resample_weekly(daily)
    res = run_weekly_pine(w_bars, use_close=True)
    if not res or len(res["pivots"]) < 2:
        return None
    ltp = round(float(daily[-1][4]), 2)
    trend = "BULLISH" if res["w_trend"] == 1 else "BEARISH"
    wave = "RUN" if res["w_dir"] == res["w_trend"] else "PULLBACK"
    eq50 = res["eq50"]
    zone = ("DISCOUNT" if ltp <= eq50 else "PREMIUM") if trend == "BULLISH" else ("PREMIUM" if ltp >= eq50 else "DISCOUNT")
    show_pivs = res["pivots"][-7:]
    leg_start_ts = res["leg_start_ts"]
    prev = WEEKLY_MAP.get(sym, {})
    info = {
        "sym": sym, "sector": SECTOR.get(sym, "OTHER"), "ltp": ltp,
        "trend": trend, "wave": wave, "eq50": eq50, "zone": zone,
        "leg_start": datetime.fromtimestamp(leg_start_ts, IST).strftime("%d %b"),
        "w_pivots": show_pivs, "leg_start_ts": leg_start_ts,
        "w_dir": res["w_dir"], "w_bos": res["w_bos"],
        "h3_badge": prev.get("h3_badge", "Click to scan"),
        "h3_turn": prev.get("h3_turn", False),
        "h3_pivots": prev.get("h3_pivots"),
        "h3_st": prev.get("h3_st"),
        "h3_ts": prev.get("h3_ts", 0)
    }
    WEEKLY_MAP[sym] = info
    return {k: info[k] for k in ("sym", "sector", "ltp", "trend", "wave", "eq50", "zone", "leg_start", "h3_badge", "h3_turn")}

def structure_job():
    try:
        syms = sorted(fno())
        rows = []
        for n, s in enumerate(syms):
            STRUCT["msg"] = f"Mapping Weekly Structure: {n+1}/{len(syms)} ({s})"
            try:
                c = get_daily_cached(s)
                if len(c) >= 60:
                    res = analyze_weekly(s, c)
                    if res:
                        rows.append(res)
            except Exception:
                pass

        rows.sort(key=lambda x: (
            x["wave"] != "PULLBACK",
            x["zone"] != ("DISCOUNT" if x["trend"] == "BULLISH" else "PREMIUM"),
            x["sym"]
        ))

        top_cands = [r for r in rows if (r["trend"] == "BULLISH" and r["zone"] == "DISCOUNT") or (r["trend"] == "BEARISH" and r["zone"] == "PREMIUM")][:30]
        if len(top_cands) < 25:
            seen = {r["sym"] for r in top_cands}
            for r in rows:
                if r["sym"] not in seen:
                    top_cands.append(r); seen.add(r["sym"])
                if len(top_cands) >= 28:
                    break

        for idx_i, r in enumerate(top_cands):
            s = r["sym"]
            STRUCT["msg"] = f"Scanning 3H BOS/CHoCH Alignment: {idx_i+1}/{len(top_cands)} ({s})"
            w = WEEKLY_MAP.get(s)
            if not w:
                continue
            try:
                days_back = min(90, max(25, int((time.time() - w["leg_start_ts"]) / 86400) + 10))
                c3h = candles(f"NSE:{s}-EQ", days_back, res="180")
                sub3h = [x for x in c3h if int(x[0]) >= w["leg_start_ts"] - 86400]
                p3h, st3, h_t, h_evt = run_3h_pine(sub3h, w["w_dir"], w["w_bos"], use_close=True)
                badge, aligned = compute_h3_badge(w["trend"], w["wave"], w["zone"], h_t, h_evt)
                w["h3_badge"], w["h3_turn"] = badge, aligned
                w["h3_pivots"], w["h3_st"], w["h3_ts"] = p3h, st3, time.time()
                r["h3_badge"], r["h3_turn"] = badge, aligned
            except Exception:
                pass

        rows.sort(key=lambda x: (
            not x["h3_turn"],
            x["wave"] != "PULLBACK",
            x["zone"] != ("DISCOUNT" if x["trend"] == "BULLISH" else "PREMIUM"),
            x["sym"]
        ))
        STRUCT["rows"] = rows
        STRUCT["at"] = now().strftime("%H:%M IST")
        turns_cnt = sum(1 for r in rows if r["h3_turn"])
        STRUCT["msg"] = f"Done: {len(rows)} Weekly mapped • {turns_cnt} stocks 3H Aligned/Turn ({STRUCT['at']})"
    except Exception as e:
        STRUCT["msg"] = f"Failed: {str(e)[:120]}"
    finally:
        STRUCT["running"] = False

def get_live_eq_ltp(sym, fallback_ltp):
    fsym = f"NSE:{sym}-EQ"
    ref = float(fallback_ltp or 0)
    if sym in LIVE_OHLC and LIVE_OHLC[sym][3] > 0:
        if ref <= 0 or (0.75 * ref <= LIVE_OHLC[sym][3] <= 1.25 * ref):
            ref = float(LIVE_OHLC[sym][3])
    ensure_ws([fsym])
    ws_lp = LIVE_TICKS.get(fsym)
    if ws_lp and ws_lp > 0 and (ref <= 0 or (0.75 * ref <= ws_lp <= 1.25 * ref)):
        return round(float(ws_lp), 2), True
    cached = LIVE_QUOTE_CACHE.get(sym)
    if cached and (time.time() - cached["ts"] < 15.0):
        return cached["ltp"], True
    try:
        q = api("/data/quotes", symbols=fsym).get("d", [])
        for it in q:
            if it.get("n") == fsym:
                lp = float(it.get("v", {}).get("lp") or 0)
                if lp > 0 and (ref <= 0 or (0.75 * ref <= lp <= 1.25 * ref)):
                    lp = round(lp, 2)
                    LIVE_QUOTE_CACHE[sym] = {"ts": time.time(), "ltp": lp}
                    return lp, True
    except Exception:
        pass
    if cached:
        return cached["ltp"], False
    return round(ref, 2), False

def get_structure_detail(sym):
    w = WEEKLY_MAP.get(sym)
    if not w:
        c = get_daily_cached(sym)
        if not c or len(c) < 60:
            return {"error": f"Insufficient data for {sym}"}
        analyze_weekly(sym, c)
        w = WEEKLY_MAP.get(sym)
    if not w:
        return {"error": f"Unable to map weekly zigzag for {sym}"}

    if w.get("h3_pivots") and (time.time() - w.get("h3_ts", 0) < 300):
        p3h, st3 = w["h3_pivots"], w["h3_st"]
    else:
        days_back = min(90, max(25, int((time.time() - w["leg_start_ts"]) / 86400) + 10))
        c3h = candles(f"NSE:{sym}-EQ", days_back, res="180")
        sub3h = [x for x in c3h if int(x[0]) >= w["leg_start_ts"] - 86400]
        p3h, st3, h_t, h_evt = run_3h_pine(sub3h, w["w_dir"], w["w_bos"], use_close=True)
        badge, aligned = compute_h3_badge(w["trend"], w["wave"], w["zone"], h_t, h_evt)
        w["h3_badge"], w["h3_turn"] = badge, aligned
        w["h3_pivots"], w["h3_st"], w["h3_ts"] = p3h, st3, time.time()
        for row in STRUCT["rows"]:
            if row["sym"] == sym:
                row["h3_badge"], row["h3_turn"] = badge, aligned

    live_ltp, is_ws = get_live_eq_ltp(sym, w["ltp"])
    m15_trend, m15_label = get_15m_status(sym, live_ltp=live_ltp, force=False)

    return {
        "sym": sym, "ltp": live_ltp, "ws": is_ws, "at": now().strftime("%H:%M:%S IST"),
        "trend": w["trend"], "wave": w["wave"],
        "eq50": w["eq50"], "zone": w["zone"], "st3": st3,
        "h3_badge": w.get("h3_badge", ""),
        "m15_trend": m15_trend, "m15_label": m15_label,
        "w_pivots": [{"ts": p["ts"], "p": p["p"], "t": p["t"], "d": datetime.fromtimestamp(p["ts"], IST).strftime("%d %b")} for p in w["w_pivots"]],
        "h3_pivots": p3h
    }

# ---------- 6. GMM REGIME ML + 3-MODEL ENSEMBLE SQUEEZE ML ----------
def squeeze_features(bars, with_labels=True):
    a = np.array(bars, float)
    if len(a) < 56:
        return []
    ts, o, h, l, cl, v = a[:, :6].T
    tr = np.maximum(h[1:], cl[:-1]) - np.minimum(l[1:], cl[:-1])
    out = []
    end_i = len(cl) - 4 if with_labels else len(cl)
    start_i = 50 if with_labels else len(cl) - 1
    for i in range(start_i, end_i):
        atr5 = float(tr[i-5:i].mean()) or 0.5
        atr20 = float(tr[i-20:i].mean()) or 1.0
        comp = atr5 / atr20
        rngs = h[i-6:i+1] - l[i-6:i+1]
        nr7 = bool(rngs[-1] <= rngs.min() * 1.02)
        if comp > 0.85 and not nr7:
            continue
        rng = float(h[i] - l[i]) or 0.05
        clv = (cl[i] - l[i]) / rng
        v_dry = float(v[i-4:i+1].mean()) / max(float(v[i-20:i].mean()), 1.0)
        sma20 = float(cl[i-20:i].mean())
        sma50 = float(cl[i-50:i].mean())
        sd20 = float(cl[i-20:i].std()) or 0.5
        bb_ratio = sd20 / atr20
        lo20, hi20 = float(l[i-20:i].min()), float(h[i-20:i].max())
        pos20 = (cl[i] - lo20) / max(hi20 - lo20, 0.05)
        mom5 = (cl[i] - cl[i-5]) / atr20

        f = [
            comp, float(nr7), math.log(max(v_dry, 0.05)), bb_ratio, clv,
            (cl[i] - sma20) / atr20, (cl[i] - sma50) / atr20, pos20, mom5, rng / atr20
        ]
        y_exp = y_dir = None
        if with_labels:
            up_mv = float(h[i+1:i+5].max() - cl[i])
            dn_mv = float(cl[i] - l[i+1:i+5].min())
            y_exp = 1 if max(up_mv, dn_mv) >= 1.5 * atr20 else 0
            y_dir = 1 if up_mv >= dn_mv else 0
        meta = {
            "comp": round(comp, 2), "nr7": nr7, "v_dry": round(v_dry, 2),
            "ltp": round(float(cl[i]), 2),
            "up_trig": round(float(h[i-4:i+1].max()), 2),
            "dn_trig": round(float(l[i-4:i+1].min()), 2)
        }
        out.append((int(ts[i]), f, y_exp, y_dir, meta))
    return out

def regime_squeeze_job():
    try:
        if GaussianMixture is None or HistGradientBoostingClassifier is None:
            raise Exception("scikit-learn not installed")

        REGIME["msg"] = "Training 3-State GMM Regime ML on Nifty 50 (1Y)..."
        nc = get_nifty_daily_cached()
        if len(nc) < 80:
            raise Exception("Insufficient Nifty history for GMM")
        na = np.array(nc, float)
        nh, nl, ncl = na[:, 2], na[:, 3], na[:, 4]
        ntr = np.maximum(nh[1:], ncl[:-1]) - np.minimum(nl[1:], ncl[:-1])
        nf = []
        for i in range(20, len(ncl)):
            a5 = float(ntr[i-5:i].mean()) or 1.0
            a20 = float(ntr[i-20:i].mean()) or 1.0
            p10 = float(np.sum(np.abs(np.diff(ncl[i-10:i+1])))) or 1.0
            er10 = abs(ncl[i] - ncl[i-10]) / p10
            rng_r = (nh[i] - nl[i]) / a20
            mom5 = abs(ncl[i] - ncl[i-5]) / a20
            nf.append([a5 / a20, er10, rng_r, mom5])
        nf = np.array(nf, float)
        sc_gmm = StandardScaler()
        nf_z = sc_gmm.fit_transform(nf)
        gmm = GaussianMixture(n_components=3, covariance_type="full", random_state=42, n_init=3)
        gmm.fit(nf_z)

        cents = sc_gmm.inverse_transform(gmm.means_)
        idx_trend = int(np.argmax(cents[:, 1]))
        rem = [k for k in range(3) if k != idx_trend]
        idx_chop = rem[0] if cents[rem[0], 0] <= cents[rem[1], 0] else rem[1]
        idx_vol = [k for k in rem if k != idx_chop][0]

        probs = gmm.predict_proba(nf_z[-1:])[0]
        p_trend = round(float(probs[idx_trend]) * 100)
        p_chop = round(float(probs[idx_chop]) * 100)
        p_vol = round(float(probs[idx_vol]) * 100)

        trend_dir = "BULLISH" if ncl[-1] > float(ncl[-20:].mean()) else "BEARISH"
        cur_vr, cur_er = round(float(nf[-1, 0]), 2), round(float(nf[-1, 1]), 2)

        td = today()
        dc = DESK_CACHE.get((td, "NIFTY", "", 11))
        vix = dc["data"].get("vix") if (dc and dc.get("data")) else None
        oi_bias_lbl = dc["data"].get("verdict") if (dc and dc.get("data")) else "N/A"
        all_rows = S["rows"] or []
        adv = sum(1 for x in all_rows if x.get("chg", 0) > 0)
        breadth = round(100 * adv / max(len(all_rows), 1), 1)

        if p_trend >= p_chop and p_trend >= p_vol:
            label = f"TRENDING ({trend_dir}) • {p_trend}%"
            cls = "t-up" if trend_dir == "BULLISH" else "t-fall"
            plan = "GMM favors directional follow-through. Align 3H Structure Turns & Option Buying with trend."
        elif p_chop >= p_vol:
            label = f"CHOP / SELLER • {p_chop}%"
            cls = "t-warn"
            plan = "GMM detects low-efficiency compression. Avoid chasing breakouts; focus on Reversals or stay light."
        else:
            label = f"VOLATILE / REVERSAL • {p_vol}%"
            cls = "t-ml"
            plan = "GMM detects expanded two-sided volatility. Trade Wall rejections & 1:2 Reversal sweeps."

        REGIME["regime"] = {
            "label": label, "cls": cls, "plan": plan,
            "p_trend": p_trend, "p_chop": p_chop, "p_vol": p_vol,
            "er10": cur_er, "vol_ratio": cur_vr, "vix": vix,
            "breadth": f"{breadth}% Adv", "oi_bias": oi_bias_lbl
        }

        syms = sorted(fno())
        by_day = defaultdict(list)
        live_cands = []
        for n, s in enumerate(syms):
            if n % 20 == 0:
                REGIME["msg"] = f"Squeeze Ensemble ML: Reading {n+1}/{len(syms)} ({s})"
            try:
                c = get_daily_cached(s)
                if len(c) < 60:
                    continue
                for ts_b, f, ye, yd, _ in squeeze_features(c, with_labels=True):
                    by_day[ts_b].append((f, ye, yd))
                cur_rows = squeeze_features(c, with_labels=False)
                if cur_rows:
                    _, cf, _, _, cmeta = cur_rows[-1]
                    live_cands.append((s, cf, cmeta))
            except Exception:
                pass

        all_days = sorted(by_day.keys())
        if len(all_days) < 55:
            raise Exception("Insufficient squeeze history for Ensemble ML")
        tr_days, te_days = all_days[:-40], all_days[-40:]

        X_tr = np.array([r[0] for d in tr_days for r in by_day[d]], float)
        ye_tr = np.array([r[1] for d in tr_days for r in by_day[d]], int)
        yd_tr = np.array([r[2] for d in tr_days for r in by_day[d]], int)

        REGIME["msg"] = "Training 3-Model Ensemble (HistGBoost + ExtraTrees + Logistic)..."
        sc_sq = StandardScaler()
        X_tr_z = sc_sq.fit_transform(X_tr)

        m_gb = HistGradientBoostingClassifier(max_iter=60, max_depth=4, learning_rate=0.06, min_samples_leaf=25, random_state=42).fit(X_tr, ye_tr)
        m_et = ExtraTreesClassifier(n_estimators=60, max_depth=6, min_samples_leaf=15, random_state=42, n_jobs=1).fit(X_tr, ye_tr)
        m_lr = LogisticRegression(C=0.5, max_iter=300).fit(X_tr_z, ye_tr)

        def ens_exp(M):
            return (m_gb.predict_proba(M)[:, 1] + m_et.predict_proba(M)[:, 1] + m_lr.predict_proba(sc_sq.transform(M))[:, 1]) / 3.0

        exp_mask = (ye_tr == 1)
        if exp_mask.sum() >= 40:
            d_gb = HistGradientBoostingClassifier(max_iter=50, max_depth=3, learning_rate=0.06, min_samples_leaf=15, random_state=42).fit(X_tr[exp_mask], yd_tr[exp_mask])
            d_lr = LogisticRegression(C=0.5, max_iter=300).fit(X_tr_z[exp_mask], yd_tr[exp_mask])
            ens_dir = lambda M: (d_gb.predict_proba(M)[:, 1] + d_lr.predict_proba(sc_sq.transform(M))[:, 1]) / 2.0
        else:
            ens_dir = lambda M: np.full(len(M), 0.5)

        hits = []
        for d in te_days:
            Xt = np.array([r[0] for r in by_day[d]], float)
            yt = np.array([r[1] for r in by_day[d]], int)
            pe = ens_exp(Xt)
            for j in np.argsort(pe)[-3:]:
                if pe[j] >= 0.50:
                    hits.append(yt[j])
        if not hits:
            for d in te_days:
                Xt = np.array([r[0] for r in by_day[d]], float)
                yt = np.array([r[1] for r in by_day[d]], int)
                pe = ens_exp(Xt)
                for j in np.argsort(pe)[-3:]:
                    hits.append(yt[j])
        REGIME["sq_hr"] = f"40D Backtest (≥1.5x ATR in 4D): {100*np.mean(hits):.0f}% Hit Rate ({len(hits)} top picks)" if hits else "40D Backtest: calibrating"

        squeezes = []
        if live_cands:
            Xl = np.array([x[1] for x in live_cands], float)
            pe_l = ens_exp(Xl)
            pd_l = ens_dir(Xl)
            reg_dir = "BULL" if trend_dir == "BULLISH" else "BEAR"
            for i, (s, _, m) in enumerate(live_cands):
                ep = round(float(pe_l[i]) * 100, 1)
                dp = float(pd_l[i])
                bias = "BULL" if dp >= 0.5 else "BEAR"
                b_conf = round((dp if dp >= 0.5 else 1.0 - dp) * 100)
                w = WEEKLY_MAP.get(s)
                w_aligned = bool(w and ((bias == "BULL" and w["trend"] == "BULLISH") or (bias == "BEAR" and w["trend"] == "BEARISH")))
                reg_aligned = (bias == reg_dir)
                squeezes.append({
                    "sym": s, "sector": SECTOR.get(s, "OTHER"),
                    "exp_prob": ep, "bias": bias, "b_conf": b_conf,
                    "comp": m["comp"], "nr7": m["nr7"], "v_dry": m["v_dry"],
                    "w_tag": f"W-{w['trend'][:4]} {w['wave']}" if w else "–",
                    "aligned": bool(w_aligned and reg_aligned),
                    "reg_aligned": reg_aligned,
                    "ltp": m["ltp"], "up_trig": m["up_trig"], "dn_trig": m["dn_trig"]
                })
        squeezes.sort(key=lambda x: (x["aligned"], x["exp_prob"]), reverse=True)
        REGIME["squeezes"] = squeezes[:25]
        REGIME["at"] = now().strftime("%H:%M:%S IST")
        REGIME["msg"] = f"Done • GMM: {label} • {len(squeezes)} squeeze setups scored ({REGIME['at']})"
    except Exception as e:
        REGIME["msg"] = f"Regime ML Failed: {str(e)[:120]}"
    finally:
        REGIME["running"] = False
        gc.collect()

# ---------- 7. LIVE AUTOMATIC SHORT AI MARKET BRIEFING (ON OPTION DESK PAGE) ----------
def build_pulse_context():
    td = today()
    desk_ctx = {}
    for idx_name in ("NIFTY", "BANKNIFTY", "SENSEX"):
        dc = DESK_CACHE.get((td, idx_name, "", 11))
        if dc and dc.get("data"):
            dd = dc["data"]
            t_rows = dd.get("trending") or []
            recent_since = t_rows[0]["since"] if (t_rows and t_rows[0].get("since") is not None) else 0
            ta = dd.get("turn_alert") or {}
            desk_ctx[idx_name] = {
                "spot": dd.get("spot"), "chg_pct": dd.get("spot_chp"),
                "call_oi_added": fmt_lakh(dd.get("cch")),
                "put_oi_added": fmt_lakh(dd.get("pch")),
                "put_minus_call": fmt_lakh(dd.get("diff")),
                "since_last": fmt_lakh(recent_since),
                "total_pcr": dd.get("total_pcr"), "change_pcr": dd.get("change_pcr"),
                "call_wall": dd.get("cw"), "put_wall": dd.get("pw"), "max_pain": dd.get("pain"),
                "vix": dd.get("vix"), "verdict": dd.get("verdict"), "score": dd.get("score"),
                "turn_alert": ta.get("title") if ta.get("state") not in (None, "NONE", "COLLECTING") else None
            }

    sectors = S.get("sectors") or []
    all_rows = S.get("rows") or []
    adv = sum(1 for x in all_rows if x.get("chg", 0) > 0)
    dec = sum(1 for x in all_rows if x.get("chg", 0) < 0)
    st_rows = STRUCT.get("rows") or []
    h3_turns = [f"{x['sym']} ({x['trend'][:4]})" for x in st_rows if x.get("h3_turn")][:4]

    return {
        "time_ist": now().strftime("%d %b %H:%M IST"),
        "nifty_chg_pct": S.get("nifty"),
        "breadth": f"{adv} Adv / {dec} Dec",
        "indices_oi": desk_ctx,
        "strong_sectors": [f"{x['name']} ({x['avg_chg']:+.2f}%)" for x in sectors[:2]],
        "weak_sectors": [f"{x['name']} ({x['avg_chg']:+.2f}%)" for x in sectors[-2:]],
        "gmm_regime": (REGIME.get("regime") or {}).get("label"),
        "h3_structure_turns": h3_turns,
        "h1_bottom_snipers": [x["sym"] for x in (H1_SNIPER.get("bull") or [])[:2]],
        "h1_top_snipers": [x["sym"] for x in (H1_SNIPER.get("bear") or [])[:2]],
        "apex_bottom_ce": [f"{x['sym']} ({x.get('tier','')}, {x.get('oi_quad','')})" for x in (REV.get("bull") or [])[:3]],
        "apex_top_pe": [f"{x['sym']} ({x.get('tier','')}, {x.get('oi_quad','')})" for x in (REV.get("bear") or [])[:3]]
    }

def build_quant_fallback_brief(ctx):
    idx = ctx.get("indices_oi") or {}
    nf = idx.get("NIFTY") or {}
    bn = idx.get("BANKNIFTY") or {}
    score = nf.get("score") or 0
    bias = "BEARISH" if score < -20 or (nf.get("chg_pct") or 0) <= -0.4 else ("BULLISH" if score > 20 or (nf.get("chg_pct") or 0) >= 0.4 else "SIDEWAYS / MIXED")
    lines = []
    if nf:
        lines.append(
            f"**Bias ({bias}):** Nifty {nf.get('spot')} ({nf.get('chg_pct'):+.2f}%) • Call OI {nf.get('call_oi_added')} vs Put OI {nf.get('put_oi_added')} "
            f"(Put−Call {nf.get('put_minus_call')}, PCR {nf.get('total_pcr')})."
        )
        if nf.get("turn_alert"):
            lines.append(f"**Turn Alert:** {nf.get('turn_alert')}.")
        lines.append(
            f"**Key Levels:** Resistance (Call Wall) {nf.get('call_wall')} | Support (Put Wall) {nf.get('put_wall')} | Max Pain {nf.get('max_pain')} | VIX {nf.get('vix')}."
        )
    if bn:
        lines.append(
            f"**BankNifty:** {bn.get('spot')} ({bn.get('chg_pct'):+.2f}%) • Put−Call {bn.get('put_minus_call')} • {bn.get('verdict')}."
        )
    lead = ", ".join(ctx.get("strong_sectors") or ["–"])
    lag = ", ".join(ctx.get("weak_sectors") or ["–"])
    lines.append(f"**Breadth & Sectors:** {ctx.get('breadth')} • Leading: {lead} | Lagging: {lag}.")
    if ctx.get("h3_structure_turns"):
        lines.append(f"**Structure Watch:** 3H Aligned — {', '.join(ctx['h3_structure_turns'])}.")
    return bias, "\n".join(lines)

def discover_gemini_models(api_key):
    candidates = ["gemini-2.5-flash", "gemini-2.0-flash", "gemini-flash-latest"]
    try:
        r = requests.get(f"https://generativelanguage.googleapis.com/v1beta/models?key={api_key}", timeout=10)
        if r.status_code == 200:
            found = []
            for m in r.json().get("models", []):
                name = m.get("name", "").replace("models/", "")
                methods = m.get("supportedGenerationMethods", [])
                if "generateContent" in methods and "gemini" in name and not any(k in name for k in ("embedding", "aqa", "imagen", "image", "veo", "tts", "audio", "robotics", "computer")):
                    found.append(name)
            found.sort(key=lambda x: ("flash" not in x, "2.5" not in x, "2.0" not in x))
            for fn in found[:5]:
                if fn not in candidates:
                    candidates.append(fn)
    except Exception:
        pass
    return candidates

def ai_pulse_job(use_llm=True):
    try:
        ctx = build_pulse_context()
        q_bias, q_text = build_quant_fallback_brief(ctx)

        api_key = os.environ.get("GEMINI_API_KEY", "").strip()
        if use_llm and api_key and ctx.get("indices_oi"):
            prompt = (
                "You are a concise NSE Index Options & F&O Desk Analyst. "
                "Using ONLY the live Indian market OI and breadth snapshot below, write an ultra-crisp, at-a-glance LIVE market briefing "
                "(strictly under 95 words, 3-4 short bullet lines with bold labels: **Bias:**, **OI Story:**, **Key Levels:**, **Sector Focus:**). "
                "Highlight any active turn_alert if present. State clearly which side has control right now (Calls/Bears vs Puts/Bulls vs Chop) and exact Call/Put Wall levels. No disclaimers or fluff.\n\n"
                f"LIVE DATA:\n{json.dumps(ctx)}"
            )
            body = {"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"temperature": 0.3}}
            for model_name in discover_gemini_models(api_key):
                try:
                    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={api_key}"
                    r = requests.post(url, json=body, timeout=25)
                    if r.status_code == 200:
                        parts = r.json().get("candidates", [{}])[0].get("content", {}).get("parts", [])
                        txt = "\n".join(p.get("text", "") for p in parts if p.get("text") and not p.get("thought")).strip()
                        if txt:
                            AI_PULSE.update(
                                text=txt, bias=q_bias, at=now().strftime("%H:%M IST"),
                                ts=time.time(), source=f"AI ({model_name})",
                                msg=f"Live AI • Updated {now().strftime('%H:%M IST')}"
                            )
                            return
                except Exception:
                    continue

        AI_PULSE.update(
            text=q_text, bias=q_bias, at=now().strftime("%H:%M IST"),
            ts=time.time(), source="Live Quant Engine",
            msg=f"Live Quant Brief • Updated {now().strftime('%H:%M IST')}"
        )
    except Exception as e:
        AI_PULSE["msg"] = f"Brief note: {str(e)[:90]}"
    finally:
        AI_PULSE["running"] = False

# ---------- 8. MASTER AUTO-RECORDER (AUTO-PRELOAD ALL TABS + EXACT 3m/5m/6m CADENCE) ----------
def preload_heavy_tabs(is_eod=False):
    if PRELOAD_DONE["running"] or time.time() < FREEZE_BG_UNTIL[0]:
        return
    PRELOAD_DONE["running"] = True
    try:
        with HEAVY_SCAN_LOCK:
            prune_old_caches()
            if is_eod:
                td = today()
                for k in [k for k in list(DAILY_CACHE.keys()) if k[0] == td]:
                    DAILY_CACHE.pop(k, None)
            lbl = "Auto EOD" if is_eod else "Auto Preload"
            if not STRUCT["running"]:
                STRUCT.update(running=True, msg=f"{lbl}: Mapping Weekly + 3H Structure (~90s)...")
                structure_job()
            if len(STRUCT.get("rows") or []) < 50:
                S["err"] = "Preload paused (incomplete data) — will auto-retry once FYERS is free."
                return
            if time.time() < FREEZE_BG_UNTIL[0]:
                return
            if not REGIME["running"]:
                REGIME.update(running=True, msg=f"{lbl}: Running GMM Regime & Squeeze ML...")
                regime_squeeze_job()
            if time.time() < FREEZE_BG_UNTIL[0]:
                return
            if not REV["running"]:
                REV.update(running=True, msg=f"{lbl}: Training APEX M+W+D Reversal + 3-Layer OI Engine...")
                rev_scan_job(force_retrain=False, lock_eod=is_eod)
            if time.time() < FREEZE_BG_UNTIL[0]:
                return
            if not H1_SNIPER["running"]:
                H1_SNIPER.update(running=True, msg=f"{lbl}: Scanning D/1H Swing Sniper...")
                h1_sniper_job(force_retrain=False)
            LAST_RUN["h1"] = time.time()
            LAST_RUN["h3"] = time.time()
            PRELOAD_DONE["date"] = today()
    except Exception as e:
        S["err"] = str(e)[:120]
    finally:
        PRELOAD_DONE["running"] = False
        gc.collect()

def refresh_3h_only():
    """Fast intraday 3H BOS/CHoCH refresh on top 30 Weekly-Zone stocks (~13s, skips 218 daily fetch)."""
    if STRUCT["running"] or not STRUCT["rows"]:
        return
    STRUCT["running"] = True
    try:
        rows = list(STRUCT["rows"])
        top_cands = [r for r in rows if (r["trend"] == "BULLISH" and r["zone"] == "DISCOUNT") or (r["trend"] == "BEARISH" and r["zone"] == "PREMIUM")][:30]
        for idx_i, r in enumerate(top_cands):
            s = r["sym"]
            w = WEEKLY_MAP.get(s)
            if not w:
                continue
            STRUCT["msg"] = f"Auto 3H Refresh: {idx_i+1}/{len(top_cands)} ({s})"
            try:
                days_back = min(90, max(25, int((time.time() - w["leg_start_ts"]) / 86400) + 10))
                c3h = candles(f"NSE:{s}-EQ", days_back, res="180")
                sub3h = [x for x in c3h if int(x[0]) >= w["leg_start_ts"] - 86400]
                p3h, st3, h_t, h_evt = run_3h_pine(sub3h, w["w_dir"], w["w_bos"], use_close=True)
                badge, aligned = compute_h3_badge(w["trend"], w["wave"], w["zone"], h_t, h_evt)
                w["h3_badge"], w["h3_turn"] = badge, aligned
                w["h3_pivots"], w["h3_st"], w["h3_ts"] = p3h, st3, time.time()
                r["h3_badge"], r["h3_turn"] = badge, aligned
            except Exception:
                pass
        rows.sort(key=lambda x: (
            not x["h3_turn"],
            x["wave"] != "PULLBACK",
            x["zone"] != ("DISCOUNT" if x["trend"] == "BULLISH" else "PREMIUM"),
            x["sym"]
        ))
        STRUCT["rows"] = rows
        STRUCT["at"] = now().strftime("%H:%M IST")
        turns_cnt = sum(1 for r in rows if r["h3_turn"])
        STRUCT["msg"] = f"Done: {len(rows)} Weekly mapped • {turns_cnt} stocks 3H Aligned/Turn ({STRUCT['at']})"
    except Exception:
        pass
    finally:
        STRUCT["running"] = False

def master_poller():
    while True:
        try:
            maybe_reset_trending_oi()
            prune_old_caches()
            t = now()
            ts_now = time.time()
            hm = t.strftime("%H:%M")
            is_td = is_trading_day(t)
            live = is_td and "09:15" <= hm <= "15:35"
            under_cap = (ts_now >= API_USAGE.get("limit_hit_until", 0)) and (API_USAGE.get("count", 0) < 4300)

            if connected() and under_cap and (ts_now >= FREEZE_BG_UNTIL[0]):
                if (live and ts_now - LAST_RUN["desk"] >= 175) or (today(), "NIFTY", "", 11) not in DESK_CACHE:
                    LAST_RUN["desk"] = ts_now
                    record_all_indices()
                if (live and ts_now - LAST_RUN["sector"] >= 355) or not S["rows"]:
                    LAST_RUN["sector"] = ts_now
                    scan_sectors()
                if not AI_PULSE["running"] and (not AI_PULSE["text"] or (live and ts_now - LAST_RUN["pulse"] >= 295)):
                    LAST_RUN["pulse"] = ts_now
                    AI_PULSE["running"] = True
                    threading.Thread(target=ai_pulse_job, args=(True,), daemon=True).start()
                if PRELOAD_DONE["date"] != today() and not PRELOAD_DONE["running"] and API_USAGE.get("count", 0) < 3800:
                    threading.Thread(target=preload_heavy_tabs, args=(False,), daemon=True).start()
                if live and REV_MODEL["date"] == today() and not REV["running"] and ts_now - LAST_RUN["rev"] >= 895:
                    LAST_RUN["rev"] = ts_now
                    REV["running"] = True
                    threading.Thread(target=rev_scan_job, args=(False, False), daemon=True).start()
                if live and PRELOAD_DONE["date"] == today() and not H1_SNIPER["running"] and ts_now - LAST_RUN["h1"] >= 3595:
                    LAST_RUN["h1"] = ts_now
                    H1_SNIPER["running"] = True
                    threading.Thread(target=h1_sniper_job, args=(False,), daemon=True).start()
                if live and PRELOAD_DONE["date"] == today() and not STRUCT["running"] and ts_now - LAST_RUN["h3"] >= 10795:
                    LAST_RUN["h3"] = ts_now
                    threading.Thread(target=refresh_3h_only, daemon=True).start()
                if is_td and hm >= "15:35" and EOD_DONE["date"] != today() and not PRELOAD_DONE["running"] and API_USAGE.get("count", 0) < 3800:
                    EOD_DONE["date"] = today()
                    threading.Thread(target=preload_heavy_tabs, args=(True,), daemon=True).start()
        except Exception as e:
            S["err"] = str(e)[:120]
        time.sleep(30)

def ensure_poller_running():
    if POLLER_STARTED[0]:
        return
    with POLLER_LOCK:
        if not POLLER_STARTED[0]:
            POLLER_STARTED[0] = True
            threading.Thread(target=master_poller, daemon=True).start()

# ---------- ROUTES ----------
@app.route("/health")
def health():
    ensure_poller_running()
    return "ok"

@app.route("/api/free_ram", methods=["POST"])
def api_free_ram():
    if not is_admin():
        return jsonify(error="Admin only"), 403
    purge_heavy_ram(2100)
    return jsonify(ok=True, msg="Heavy caches cleared & background preload paused for 35 min.")

@app.route("/")
def home():
    cfg = load_config()
    return render_template_string(
        HTML_PAGE,
        app_id=cfg.get("app_id", ""), secret_id=cfg.get("secret_id", ""),
        connected=connected(), has_lock=bool(APP_PASSWORD),
        admin=is_admin(), share_on=SHARE_STATE["on"]
    )

@app.route("/save_keys", methods=["POST"])
def save_keys():
    cfg = load_config()
    cfg["app_id"] = request.form.get("app_id", "").strip()
    cfg["secret_id"] = request.form.get("secret_id", "").strip()
    save_config(cfg)
    return redirect(
        f"{BASE}/api/v3/generate-authcode?client_id={cfg['app_id']}"
        f"&redirect_uri={get_redirect_uri()}&response_type=code&state=quantflow"
    )

@app.route("/callback")
def callback():
    code = request.args.get("auth_code")
    if not code:
        return "<h3>Login cancelled. <a href='/'>Go Back</a></h3>"
    cfg = load_config()
    app_hash = hashlib.sha256(f"{cfg['app_id']}:{cfg['secret_id']}".encode()).hexdigest()
    res = requests.post(
        f"{BASE}/api/v3/validate-authcode", timeout=15, headers={"User-Agent": UA},
        json={"grant_type": "authorization_code", "appIdHash": app_hash, "code": code}
    ).json()
    if res.get("s") == "ok" and res.get("access_token"):
        cfg["access_token"] = res["access_token"]
        cfg["token_date"] = today()
        save_config(cfg)
        with API_USAGE_LOCK:
            API_USAGE["limit_hit_until"] = 0.0
            API_USAGE["last_err"] = ""
        ensure_poller_running()
        def boot_init():
            LAST_RUN["desk"] = time.time()
            record_all_indices()
            LAST_RUN["sector"] = time.time()
            scan_sectors()
            if not AI_PULSE["running"]:
                LAST_RUN["pulse"] = time.time()
                AI_PULSE["running"] = True
                ai_pulse_job(use_llm=True)
            if not os.path.exists("model930.joblib"):
                time.sleep(30)
            if time.time() >= FREEZE_BG_UNTIL[0] and PRELOAD_DONE["date"] != today() and not PRELOAD_DONE["running"]:
                preload_heavy_tabs(is_eod=False)
        threading.Thread(target=boot_init, daemon=True).start()
        return redirect("/")
    return f"<h3>Fyers Token Error: {res}</h3><a href='/'>Go Back</a>"

@app.route("/api/desk")
def api_desk():
    if not connected():
        return jsonify(error="Fyers Login required")
    u = request.args.get("u", "NIFTY").strip().upper()
    exp = request.args.get("exp", "")
    strikes_n = max(5, min(25, int(request.args.get("strikes", 11) or 11)))
    interval_min = max(3, min(30, int(request.args.get("interval", 3) or 3)))
    force = request.args.get("force") == "1"
    ckey = (today(), u, exp, strikes_n)
    cached = DESK_CACHE.get(ckey)
    if not force and cached and time.time() - cached["ts"] < 165:
        d = dict(cached["data"])
        if not d.get("heavy") and u in HEAVYWEIGHTS:
            d["heavy"] = get_heavyweights(u)
            cached["data"]["heavy"] = d["heavy"]
        skey = f"{u}|{exp or 'NEAR'}|{d.get('strikes_used', strikes_n)}"
        with TRENDING_LOCK:
            snaps = list(TRENDING_OI["series"].get(skey, []))
        t_rows = build_trending_rows(snaps, interval_min=interval_min, sym=u)
        d["trending"] = t_rows
        d["interval"] = interval_min
        d["turn_alert"] = detect_oi_turn(u, d.get("spot"), d.get("cw"), d.get("pw"), t_rows, heavy=d.get("heavy"))
        d.update(api_status_meta())
        ensure_ws([d.get("spot_sym")])
        return jsonify(d)
    try:
        data = desk(u, exp, strikes_n=strikes_n, interval_min=interval_min, include_heavy=True)
        data.update(api_status_meta())
        if not AI_PULSE["text"] and not AI_PULSE["running"]:
            AI_PULSE["running"] = True
            threading.Thread(target=ai_pulse_job, args=(True,), daemon=True).start()
        return jsonify(data)
    except Exception as e:
        if cached:
            d = dict(cached["data"])
            d.update(api_status_meta())
            return jsonify(d)
        return jsonify(error=str(e)[:160], **api_status_meta())

@app.route("/api/desk_ticks")
def api_desk_ticks():
    if not connected():
        return jsonify(ok=False)
    u = request.args.get("u", "NIFTY").strip().upper()
    exp = request.args.get("exp", "")
    strikes_n = max(5, min(25, int(request.args.get("strikes", 11) or 11)))
    cached = DESK_CACHE.get((today(), u, exp, strikes_n))
    if not cached:
        return jsonify(ok=False)
    d = cached["data"]
    spot_sym = d.get("spot_sym")
    ensure_ws([spot_sym])
    ref_spot = float(d.get("spot") or 0)
    ws_spot = LIVE_TICKS.get(spot_sym)
    spot = ws_spot if (ws_spot and (ref_spot <= 0 or 0.85 * ref_spot <= ws_spot <= 1.15 * ref_spot)) else ref_spot
    return jsonify(ok=True, ws=WS_STATE["connected"], spot=round(spot, 2) if spot else None, at=now().strftime("%H:%M:%S IST"), **api_status_meta())

@app.route("/api/ai_pulse", methods=["GET", "POST"])
def api_ai_pulse():
    if request.method == "POST":
        if connected() and not AI_PULSE["running"]:
            AI_PULSE.update(running=True, msg="Refreshing live AI market pulse...")
            threading.Thread(target=ai_pulse_job, args=(True,), daemon=True).start()
    elif connected() and not AI_PULSE["text"] and not AI_PULSE["running"]:
        AI_PULSE["running"] = True
        threading.Thread(target=ai_pulse_job, args=(True,), daemon=True).start()
    return jsonify(AI_PULSE)

def _run_serialized(fn, *args):
    with HEAVY_SCAN_LOCK:
        fn(*args)

@app.route("/api/h1_sniper", methods=["GET", "POST"])
def api_h1_sniper():
    if request.method == "POST" and connected() and not H1_SNIPER["running"]:
        retrain = request.args.get("retrain") == "1"
        H1_SNIPER.update(running=True, msg="Queued/Starting D / 1H Top-Bottom Swing Sniper + Meta-ML...")
        threading.Thread(target=_run_serialized, args=(h1_sniper_job, retrain), daemon=True).start()
    out = dict(H1_SNIPER)
    out.update(api_status_meta())
    return jsonify(out)

@app.route("/api/regime", methods=["GET", "POST"])
def api_regime():
    if request.method == "POST" and connected() and not REGIME["running"]:
        REGIME.update(running=True, msg="Queued/Starting GMM Regime + 3-Model Squeeze Ensemble ML...")
        threading.Thread(target=_run_serialized, args=(regime_squeeze_job,), daemon=True).start()
    out = dict(REGIME)
    out.update(api_status_meta())
    return jsonify(out)

@app.route("/api/sectors")
def api_sectors():
    if request.args.get("now") == "1" and connected():
        threading.Thread(target=scan_sectors, daemon=True).start()
    out = dict(ok=connected(), sectors=S["sectors"], nifty=S["nifty"], at=S["at"], err=S["err"])
    out.update(api_status_meta())
    return jsonify(out)

@app.route("/api/reversals", methods=["GET", "POST"])
def api_reversals():
    if request.method == "POST" and connected() and not REV["running"]:
        retrain = request.args.get("retrain") == "1"
        REV.update(running=True, msg="Queued/Starting APEX M+W+D Reversal + 3-Layer OI Buildup Scan...")
        threading.Thread(target=_run_serialized, args=(rev_scan_job, retrain, False), daemon=True).start()
    out = dict(REV)
    out["has_monthly_file"] = os.path.exists(MONTHLY_MAP_FILE)
    out.update(api_status_meta())
    return jsonify(out)

@app.route("/api/reversals/build_monthly", methods=["POST"])
def api_build_monthly():
    if not is_admin():
        return jsonify(error="Admin only"), 403
    if connected() and not REV["monthly_running"]:
        purge_heavy_ram(1500)
        REV.update(monthly_running=True, msg="RAM freed • Starting 3Y Monthly Structure Map build (~650 API calls, 1x/month)...")
        threading.Thread(target=build_monthly_map_3y_job, daemon=True).start()
    return jsonify(ok=True)

@app.route("/api/monthly_map")
def api_download_monthly():
    if not is_admin() or not os.path.exists(MONTHLY_MAP_FILE):
        return "Not built yet", 404
    return send_file(os.path.abspath(MONTHLY_MAP_FILE), as_attachment=True)

@app.route("/api/structure", methods=["GET", "POST"])
def api_structure():
    if request.method == "POST" and connected() and not STRUCT["running"]:
        STRUCT.update(running=True, msg="Starting Weekly + 3H BOS/CHoCH Structure Scan...")
        threading.Thread(target=structure_job, daemon=True).start()
    return jsonify(STRUCT)

@app.route("/api/structure_detail")
def api_structure_detail():
    if not connected():
        return jsonify(error="Fyers Login required")
    sym = request.args.get("sym", "").strip().upper()
    if not sym:
        return jsonify(error="Symbol required")
    try:
        return jsonify(get_structure_detail(sym))
    except Exception as e:
        return jsonify(error=str(e)[:120])

@app.route("/api/structure_live")
def api_structure_live():
    if not connected():
        return jsonify(ok=False)
    sym = request.args.get("sym", "").strip().upper()
    if not sym:
        return jsonify(ok=False)
    w = WEEKLY_MAP.get(sym)
    fallback = w["ltp"] if w else 0
    ltp, is_ws = get_live_eq_ltp(sym, fallback)
    m15_trend, m15_label = get_15m_status(sym, live_ltp=ltp, force=False)
    return jsonify(
        ok=True, sym=sym, ltp=ltp, ws=is_ws,
        m15_trend=m15_trend, m15_label=m15_label,
        at=now().strftime("%H:%M:%S IST")
    )

ensure_poller_running()

HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>QuantFlow v9.9</title>
<style>
  *{box-sizing:border-box;font-family:system-ui,-apple-system,sans-serif}
  body{margin:0;background:#f4f6f9;color:#111827}
  header{background:#0f172a;color:#fff;padding:10px 14px;display:flex;justify-content:space-between;align-items:center;position:sticky;top:0;z-index:20;gap:8px;flex-wrap:wrap}
  .brand{font-weight:800;font-size:17px}.brand span{color:#38bdf8}
  .badge{font-size:11px;padding:4px 9px;border-radius:99px;font-weight:700}
  .ok{background:#16a34a;color:#fff}.off{background:#dc2626;color:#fff}
  nav{background:#fff;border-bottom:1px solid #e2e8f0;display:flex;gap:6px;padding:8px 10px;position:sticky;top:44px;z-index:15;overflow-x:auto;justify-content:flex-start}
  @media(min-width:960px){nav{justify-content:center}}
  .tab-btn{border:none;background:#f1f5f9;color:#334155;padding:8px 12px;border-radius:8px;font-weight:700;font-size:12px;cursor:pointer;white-space:nowrap}
  .tab-btn.active{background:#0284c7;color:#fff}
  .wrap{max-width:1120px;margin:0 auto;padding:12px}
  .card{background:#fff;border-radius:12px;padding:14px;box-shadow:0 1px 4px rgba(0,0,0,.07);margin-bottom:12px}
  .view{display:none}.view.active{display:block}
  .controls{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:10px}
  .btn{border:none;padding:7px 11px;border-radius:8px;font-weight:700;font-size:12px;cursor:pointer;background:#e2e8f0;color:#1e293b}
  .btn.active{background:#0f172a;color:#fff}
  .btn.bull.active{background:#16a34a;color:#fff}.btn.bear.active{background:#dc2626;color:#fff}
  .btn.turn.active{background:#7c3aed;color:#fff}
  input[type=text],input[type=password],select{padding:7px 10px;border:1px solid #cbd5e1;border-radius:8px;font-size:13px;background:#fff}
  table{width:100%;border-collapse:collapse;font-size:12.5px}
  th{text-align:left;padding:8px 7px;background:#f8fafc;color:#475569;font-size:11px;text-transform:uppercase;border-bottom:1px solid #e2e8f0;white-space:nowrap}
  td{padding:8px 7px;border-bottom:1px solid #f1f5f9;white-space:nowrap}
  tr:hover{background:#f8fafc}
  .score-box{display:inline-block;min-width:30px;text-align:center;padding:3px 6px;border-radius:6px;font-weight:800;color:#fff}
  .s-fall{background:#dc2626}.s-weak{background:#f97316}.s-mid{background:#64748b}.s-strong{background:#22c55e}.s-up{background:#15803d}
  .tag{font-size:10.5px;font-weight:800;padding:3px 8px;border-radius:99px;display:inline-block}
  .t-fall{background:#fee2e2;color:#b91c1c}.t-up{background:#dcfce7;color:#15803d}.t-mid{background:#f1f5f9;color:#475569}.t-warn{background:#fef3c7;color:#92400e}.t-ml{background:#dbeafe;color:#1d4ed8}.t-aplus{background:#7c3aed;color:#fff}
  .blink{animation:pulse 1.4s infinite}
  @keyframes pulse{0%{opacity:1}50%{opacity:.45}100%{opacity:1}}
  @keyframes cmpBlink{0%{opacity:1;transform:scale(1)}50%{opacity:0.25;transform:scale(1.55)}100%{opacity:1;transform:scale(1)}}
  .cmp-halo{animation:cmpBlink 1.1s ease-in-out infinite;transform-box:fill-box;transform-origin:center}
  .pos{color:#15803d;font-weight:700}.neg{color:#dc2626;font-weight:700}
  .call-col{color:#dc2626;font-weight:800}.put-col{color:#15803d;font-weight:800}
  .sym-link{color:#0f172a;text-decoration:none;font-weight:800}.sym-link:hover{color:#0284c7;text-decoration:underline}
  .oi-grid{display:grid;grid-template-columns:repeat(2,1fr);gap:10px;margin-bottom:12px}
  @media(min-width:740px){.oi-grid{grid-template-columns:repeat(5,1fr)}}
  .oi-box{background:#ffffff;border:1px solid #e2e8f0;border-radius:12px;padding:12px;box-shadow:0 1px 2px rgba(0,0,0,.04)}
  .oi-lbl{font-size:10.5px;color:#64748b;font-weight:700;text-transform:uppercase;letter-spacing:.3px}
  .oi-val{font-size:21px;font-weight:800;margin-top:4px;line-height:1.15}
  .oi-sub{font-size:11px;color:#64748b;margin-top:4px}
  .turn-banner{border-radius:10px;padding:10px 12px;margin-bottom:12px;border:1px solid #e2e8f0;background:#f8fafc}
  .turn-banner.t-up{background:#f0fdf4;border-color:#86efac;color:#14532d}
  .turn-banner.t-fall{background:#fef2f2;border-color:#fca5a5;color:#7f1d1d}
  .turn-banner.t-warn{background:#fffbeb;border-color:#fcd34d;color:#78350f}
  .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:8px;margin-bottom:12px}
  .stat-box{background:#f8fafc;border:1px solid #e2e8f0;border-radius:10px;padding:10px}
  .stat-lbl{font-size:10.5px;color:#64748b;font-weight:700;text-transform:uppercase}.stat-val{font-size:16px;font-weight:800;margin-top:3px}
  .atm-row{background:#fef9c3 !important;font-weight:800}
  .hw-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(145px,1fr));gap:8px;margin-bottom:12px}
  .hw-card{background:#fff;border:1px solid #e2e8f0;border-radius:10px;padding:8px 10px;display:flex;justify-content:space-between;align-items:center;gap:6px}
  .pulse-card{background:linear-gradient(135deg,#0f172a 0%,#1e293b 100%);color:#f8fafc;border-radius:12px;padding:12px 14px;margin-bottom:12px;border-left:4px solid #38bdf8}
  .pulse-body{font-size:12.5px;line-height:1.55;margin-top:8px;white-space:pre-wrap;color:#e2e8f0}
  .pulse-body strong{color:#38bdf8}
  .int-pill{border:1px solid #cbd5e1;background:#fff;color:#334155;padding:5px 10px;border-radius:8px;font-size:11.5px;font-weight:700;cursor:pointer}
  .int-pill.active{background:#0f172a;color:#fff;border-color:#0f172a}
</style>
</head>
<body>
<header>
  <div class="brand">Quant<span>Flow</span> v9.9</div>
  <div style="display:flex;gap:6px;align-items:center;flex-wrap:wrap">
    <span id="apiUsageBadge" class="badge" style="background:#334155;color:#e2e8f0" title="Today's FYERS REST API calls (Standard limit: 5,000/day)">API: 0/5k</span>
    <span class="badge {{ 'ok' if connected else 'off' }}">{{ 'FYERS LIVE' if connected else 'NOT CONNECTED' }}</span>
    {% if admin %}
      {% if has_lock %}
      <button id="shareBtn" class="btn" style="padding:5px 10px;background:{{ '#16a34a' if share_on else '#475569' }};color:#fff" onclick="toggleShare()">
        {{ '🔓 Share: ON' if share_on else '🔒 Share: OFF' }}
      </button>
      {% endif %}
      <button class="btn" style="padding:5px 9px" onclick="document.getElementById('loginBox').style.display='block'">Fyers Login</button>
      {% if has_lock %}<a href="/logout" class="btn" style="padding:5px 9px;background:#334155;color:#fff;text-decoration:none" title="Admin Logout">&#128274;</a>{% endif %}
    {% else %}
      <a href="/login" class="btn" style="padding:5px 9px;background:#334155;color:#fff;text-decoration:none">Admin</a>
    {% endif %}
  </div>
</header>

<nav>
  <button class="tab-btn active" data-tab="desk" onclick="switchTab('desk',this)">📊 Option Desk</button>
  <button class="tab-btn" data-tab="h1" onclick="switchTab('h1',this)">🎯 1H Sniper</button>
  <button class="tab-btn" data-tab="regime" onclick="switchTab('regime',this)">🧠 Regime &amp; Squeeze ML</button>
  <button class="tab-btn" data-tab="rev" onclick="switchTab('rev',this)">🔄 Reversal Radar</button>
  <button class="tab-btn" data-tab="sector" onclick="switchTab('sector',this)">🧭 Sector Matrix</button>
  <button class="tab-btn" data-tab="struct" onclick="switchTab('struct',this)">📐 Structure</button>
  <a class="tab-btn" href="/pro" style="text-decoration:none">⚡ Trade Desk</a>
  <a class="tab-btn" href="/o930" style="text-decoration:none">⏰ 9:30 Radar</a>
</nav>

<div class="wrap">
  {% if admin %}
  <div id="loginBox" class="card" style="display:{{ 'none' if connected else 'block' }}">
    <h3 style="margin:0 0 8px;font-size:15px">Connect Fyers API</h3>
    <form action="/save_keys" method="POST" style="display:flex;flex-wrap:wrap;gap:8px">
      <input type="text" name="app_id" placeholder="App ID" value="{{ app_id }}" required style="flex:1;min-width:180px">
      <input type="password" name="secret_id" placeholder="Secret ID" value="{{ secret_id }}" required style="flex:1;min-width:180px">
      <button type="submit" class="btn active" style="background:#0284c7">Save &amp; Login with Fyers</button>
    </form>
  </div>
  {% endif %}

  <!-- TAB 1: OPTION DESK (LIVE AI PULSE + AUTO TURN/TRAP DETECTOR + LAKH OI JUMPS + TRENDING OI) -->
  <div id="view-desk" class="view active">
    <div id="aiPulseBox" class="pulse-card">
      <div style="display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:6px">
        <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
          <strong style="font-size:13.5px;color:#fff">&#9889; Live Market Pulse (Auto AI Brief)</strong>
          <span id="aiPulseBias" class="tag t-mid">LOADING</span>
        </div>
        <div style="display:flex;align-items:center;gap:8px">
          <span id="aiPulseMeta" style="font-size:11px;color:#94a3b8">Auto-updating...</span>
          <button class="btn" style="padding:4px 8px;font-size:11px;background:#334155;color:#fff" onclick="refreshAiPulse()">&#8635;</button>
        </div>
      </div>
      <div id="aiPulseBody" class="pulse-body">Fetching live Nifty, BankNifty OI flow &amp; sector breadth...</div>
    </div>

    <div class="card">
      <div class="controls" style="margin-bottom:8px">
        <button class="btn idx-btn active" onclick="pickIdx('NIFTY',this)">NIFTY</button>
        <button class="btn idx-btn" onclick="pickIdx('BANKNIFTY',this)">BANKNIFTY</button>
        <button class="btn idx-btn" onclick="pickIdx('FINNIFTY',this)">FINNIFTY</button>
        <button class="btn idx-btn" onclick="pickIdx('SENSEX',this)">SENSEX</button>
        <input id="deskSym" type="text" value="NIFTY" style="width:120px;font-weight:700" placeholder="Any F&O stock" onkeydown="if(event.key==='Enter')fetchDesk(false,true)">
        <select id="deskExp" onchange="fetchDesk(true,false)"><option value="">Nearest Expiry</option></select>
        <select id="deskStrikes" onchange="fetchDesk(true,false)">
          <option value="11" selected>11 nearest</option>
          <option value="7">7 nearest</option>
          <option value="15">15 nearest</option>
          <option value="21">21 nearest</option>
        </select>
        <button class="btn" style="background:#0284c7;color:#fff" onclick="fetchDesk(false,true)">&#8635; Refresh</button>
      </div>
      <div id="deskOut" style="color:#64748b;font-size:13px">Loading live Option Desk &amp; Trending OI...</div>
    </div>
  </div>

  <!-- TAB 2: D / 1H TOP-BOTTOM SWING SNIPER (3-4 DAY OPTION HOLDING + PURGED 1:2 META-ML) -->
  <div id="view-h1" class="view">
    <div class="card">
      <div class="controls" style="margin-bottom:4px">
        <strong style="font-size:15px">🎯 D / 1H Swing Sniper (3–4D Option • 1:2 Meta-ML + Live Fut OI)</strong>
        <button class="btn" style="background:#0284c7;color:#fff;margin-left:auto" onclick="runH1(false)">&#9889; Scan 1H Turns</button>
        <button class="btn" style="background:#7c3aed;color:#fff" onclick="runH1(true)">&#129504; Retrain 1H ML</button>
      </div>
      <div id="h1Msg" style="font-size:12px;color:#0284c7;font-weight:700">Scans top 32 Weekly Discount/Premium stocks for 1H Liquidity Sweeps + Absorption (Cash 1H Meta-ML + Live Futures OI filter).</div>
    </div>
    <div id="h1Out"></div>
  </div>

  <!-- TAB 3: GMM REGIME ML + 3-MODEL ENSEMBLE SQUEEZE ML -->
  <div id="view-regime" class="view">
    <div class="card">
      <div class="controls" style="margin-bottom:4px">
        <strong style="font-size:15px">🧠 GMM Regime ML + 3-Model Ensemble Squeeze ML</strong>
        <button class="btn" style="background:#0284c7;color:#fff;margin-left:auto" onclick="runRegime()">&#9889; Scan Regime &amp; Squeeze</button>
      </div>
      <div id="regimeMsg" style="font-size:12px;color:#0284c7;font-weight:700">Auto-runs at 3:35 PM IST (or click Scan Regime &amp; Squeeze).</div>
    </div>
    <div id="regimeOut"></div>
  </div>

  <!-- TAB 4: APEX M+W+D REVERSAL RADAR (1–5D OPTION SWING + 3-LAYER OI BUILDUP) -->
  <div id="view-rev" class="view">
    <div class="card">
      <div class="controls" style="margin-bottom:6px">
        <strong style="font-size:15px">🔄 APEX Reversal Radar (M+W+D True Structure • Calibrated 3-Model ML • 3-Layer OI Buildup)</strong>
        <button class="btn" style="background:#0284c7;color:#fff;margin-left:auto" onclick="runRev(false)">&#9889; Scan M+W+D + OI</button>
        <button class="btn" style="background:#7c3aed;color:#fff" onclick="runRev(true)">&#129504; Retrain ML</button>
      </div>
      <div id="revMsg" style="font-size:12px;color:#0284c7;font-weight:700;margin-bottom:6px">1–5D Option Swing Engine (1.5x / 1.0x ATR + 5D Mark-to-Market EV + 1–3D Impulse + Futures &amp; Option Chain OI Buildup). Golden entry: 3:10–3:25 PM IST.</div>
      <div class="controls" style="margin-bottom:0">
        <button class="btn rev-fbtn active" data-f="ALL" onclick="setRevFilter('ALL')">All Picks</button>
        <button class="btn turn rev-fbtn" data-f="APEX" onclick="setRevFilter('APEX')">🔥 A+ APEX Only</button>
        <button class="btn bull rev-fbtn" data-f="MW" onclick="setRevFilter('MW')">✅ M+W Aligned</button>
        <button class="btn rev-fbtn" data-f="OI" onclick="setRevFilter('OI')">📊 OI Confirmed</button>
        <button class="btn" style="margin-left:auto;background:#f1f5f9" onclick="buildMonthly3Y()" title="Fetches 3Y daily candles once per month (~650 API calls) for deep Monthly BOS/EQ">📅 Build 3Y Monthly Map (1x/mo)</button>
        <a id="dlMonthlyBtn" class="btn" href="/api/monthly_map" style="display:none;text-decoration:none">⬇ monthly_map.json</a>
      </div>
      <div id="revMonthlyInfo" style="font-size:11px;color:#64748b;margin-top:6px"></div>
    </div>
    <div id="revOut"></div>
  </div>

  <!-- TAB 5: SECTOR MATRIX -->
  <div id="view-sector" class="view">
    <div class="card">
      <div style="display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:8px;margin-bottom:10px">
        <div>
          <strong style="font-size:14.5px">🧭 NSE F&O Sector Strength Matrix</strong>
          <div id="secMeta" style="font-size:11px;color:#64748b;margin-top:2px">Click any sector row to view its stocks</div>
        </div>
        <button class="btn" style="background:#0284c7;color:#fff" onclick="fetchSectors(true)">&#8635; Refresh</button>
      </div>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Sector</th><th>Avg Score</th><th>Avg % Chg</th><th>Adv / Dec</th><th>Top Gainer</th><th>Top Loser</th></tr></thead>
          <tbody id="secBody"><tr><td colspan="6" style="text-align:center;padding:20px;color:#64748b">Loading sectors...</td></tr></tbody>
        </table>
      </div>
    </div>
    <div id="secDetailCard" class="card" style="display:none">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px">
        <strong id="secDetailTitle" style="font-size:14px">Sector Stocks</strong>
        <button class="btn" onclick="document.getElementById('secDetailCard').style.display='none'">Close</button>
      </div>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Stock (TV)</th><th>Score</th><th>LTP</th><th>Day %</th><th>Structure</th></tr></thead>
          <tbody id="secDetailBody"></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- TAB 6: MARKET STRUCTURE (WEEKLY + AUTO 3H BOS/CHoCH + LIVE 15M BLINKING CMP) -->
  <div id="view-struct" class="view">
    <div class="card">
      <div class="controls" style="margin-bottom:6px">
        <strong style="font-size:15px">📐 Market Structure (Weekly + Auto 3H BOS/CHoCH + Live 15m CMP)</strong>
        <button class="btn" style="background:#0284c7;color:#fff;margin-left:auto" onclick="runStruct()">Scan Weekly + 3H</button>
      </div>
      <div id="structMsg" style="font-size:11.5px;color:#0284c7;font-weight:700;margin-bottom:10px">Auto-runs at 3:35 PM IST (scans Weekly + top Discount/Premium 3H BOS/CHoCH).</div>
      <div class="controls">
        <button class="btn bull active" onclick="setStructTrend('BULLISH',this)">🟢 Bullish (Weekly)</button>
        <button class="btn bear" onclick="setStructTrend('BEARISH',this)">🔴 Bearish (Weekly)</button>
        <button class="btn" onclick="setStructTrend('ALL',this)">All</button>
        <button id="btnH3Turn" class="btn turn" onclick="toggleH3Turn(this)">⚡ 3H Turn / Aligned Only</button>
        <select id="structWave" onchange="renderStruct()">
          <option value="ALL">All Waves (RUN + Pullback)</option>
          <option value="PULLBACK">Pullback Only</option>
          <option value="RUN">RUN Only</option>
        </select>
        <input type="text" id="structSearch" placeholder="Search stock..." oninput="renderStruct()" style="width:130px;margin-left:auto">
      </div>
    </div>

    <div id="structChartCard" class="card" style="display:none">
      <div style="display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:6px;margin-bottom:8px">
        <strong id="structChartTitle" style="font-size:14px">Weekly + 3H Structure Diagram</strong>
        <button class="btn" onclick="closeStructDetail()">Close</button>
      </div>
      <div id="structChartBody"></div>
    </div>

    <div class="card">
      <div style="font-size:11px;color:#64748b;margin-bottom:8px">Click any stock row to open its live <strong>Weekly (Black) + 3H (Red) Zigzag</strong> with <strong>Live Blinking CMP</strong> (🟢 15m HH-HL / 🔴 15m LH-LL).</div>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Stock</th><th>Weekly Trend</th><th>Wave State</th><th>3H Turn / BOS-CHoCH</th><th>W-RUN 50% EQ</th><th>Zone</th><th>Leg Start</th><th>LTP</th></tr></thead>
          <tbody id="structBody"><tr><td colspan="8" style="text-align:center;padding:20px;color:#64748b">Click "Scan Weekly + 3H" above to load stocks...</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>
</div>

<script>
let SECTORS = [], STRUCT_ROWS = [], SQUEEZE_ROWS = [], SQ_FILTER = 'ALL', REV_DATA = null, REV_FILTER = 'ALL', DESK_SUB = 'trending', DESK_INTERVAL = 3, STRUCT_TREND = 'BULLISH', H3_TURN_ONLY = false, ACTIVE_TAB = 'desk';
let OPEN_STRUCT = null, STRUCT_LIVE_TIMER = null, STRUCT_SVG_META = null;

const fmt = n => n == null ? '–' : Number(n).toLocaleString('en-IN');
function updateApiBadge(cnt, coolMin, errTxt){
  if(cnt == null) return;
  const el = document.getElementById('apiUsageBadge');
  if(!el) return;
  if(coolMin && coolMin > 0){
    el.innerText = `API: ${cnt}/5k (⏸ ${coolMin}m)`;
    el.style.background = '#dc2626';
    el.title = errTxt || 'FYERS cooldown active — click Fyers Login to clear or wait.';
  } else {
    el.innerText = `API: ${cnt}/5k`;
    el.style.background = cnt >= 4500 ? '#dc2626' : (cnt >= 3500 ? '#d97706' : '#334155');
    el.title = "Today's FYERS REST API calls (Standard limit: 5,000/day)";
  }
}
const fmtLakh = n => {
  if(n == null) return '–';
  const v = Number(n) / 100000;
  return `${v > 0 ? '+' : ''}${v.toFixed(2)} L`;
};
const scCls = s => s<=22?'s-fall':s<=38?'s-weak':s>=78?'s-up':s>=62?'s-strong':'s-mid';

async function toggleShare(){
  const r = await fetch('/api/toggle_share', {method:'POST'});
  const d = await r.json();
  if(d.error) return;
  const btn = document.getElementById('shareBtn');
  if(btn){
    btn.style.background = d.on ? '#16a34a' : '#475569';
    btn.innerText = d.on ? '🔓 Share: ON' : '🔒 Share: OFF';
  }
}

function switchTab(t, btn){
  ACTIVE_TAB = t;
  document.querySelectorAll('.tab-btn').forEach(b=>b.classList.remove('active'));
  if(btn) btn.classList.add('active');
  document.querySelectorAll('.view').forEach(v=>v.classList.remove('active'));
  document.getElementById('view-'+t).classList.add('active');
  if(t === 'desk'){ fetchDesk(false, false); pollAiPulse(); }
  if(t === 'h1') pollH1();
  if(t === 'regime') pollRegime();
  if(t === 'rev') pollRev();
  if(t === 'sector') fetchSectors(false);
  if(t === 'struct') pollStruct();
}

// ---------- LIVE AUTOMATIC AI PULSE ----------
async function refreshAiPulse(){
  document.getElementById('aiPulseMeta').innerText = 'Updating...';
  await fetch('/api/ai_pulse', {method:'POST'});
  setTimeout(pollAiPulse, 1500);
}

async function pollAiPulse(){
  try{
    const r = await fetch('/api/ai_pulse');
    if(r.status === 401){ location.href = '/login'; return; }
    const d = await r.json();
    document.getElementById('aiPulseMeta').innerText = d.msg || '';
    const bEl = document.getElementById('aiPulseBias');
    if(bEl && d.bias){
      bEl.innerText = d.bias;
      bEl.className = 'tag ' + (/BULL/.test(d.bias)?'t-up':/BEAR/.test(d.bias)?'t-fall':'t-warn');
    }
    if(d.text){
      const safe = d.text.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/\*\*(.*?)\*\*/g,'<strong>$1</strong>');
      document.getElementById('aiPulseBody').innerHTML = safe;
    }
    if(d.running) setTimeout(pollAiPulse, 3000);
  }catch(e){}
}

// ---------- OPTION DESK (LAKH OI + TRENDING OI + TURN/TRAP DETECTOR) ----------
function pickIdx(sym, btn){
  document.querySelectorAll('.idx-btn').forEach(b=>b.classList.remove('active'));
  if(btn) btn.classList.add('active');
  document.getElementById('deskSym').value = sym;
  fetchDesk(false, false);
}

function setDeskSub(sub){
  DESK_SUB = sub;
  const trBox = document.getElementById('deskTrendBox');
  const stBox = document.getElementById('deskStrikeBox');
  const trBtn = document.getElementById('deskSubTrend');
  const stBtn = document.getElementById('deskSubStrike');
  if(!trBox || !stBox) return;
  trBox.style.display = sub === 'trending' ? 'block' : 'none';
  stBox.style.display = sub === 'strike' ? 'block' : 'none';
  trBtn.classList.toggle('active', sub === 'trending');
  stBtn.classList.toggle('active', sub === 'strike');
}

function setDeskInterval(mins){
  DESK_INTERVAL = mins;
  fetchDesk(true, false);
}

function miniSparkSVG(pts, opChg){
  if(!pts || pts.length < 2) return '';
  const W = 54, H = 24, P = 2;
  const mn = Math.min(...pts), mx = Math.max(...pts);
  const rng = Math.max(mx - mn, 0.01);
  const coords = pts.map((v, i) => {
    const x = P + (i / (pts.length - 1)) * (W - 2*P);
    const y = H - P - ((v - mn) / rng) * (H - 2*P);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  }).join(' ');
  const col = opChg >= 0 ? '#16a34a' : '#dc2626';
  return `<svg width="${W}" height="${H}" viewBox="0 0 ${W} ${H}"><polyline fill="none" stroke="${col}" stroke-width="1.8" points="${coords}"/></svg>`;
}

async function fetchDesk(userExp, force){
  const u = document.getElementById('deskSym').value.trim().toUpperCase() || 'NIFTY';
  const expSel = document.getElementById('deskExp');
  const exp = userExp ? expSel.value : '';
  const strikes = document.getElementById('deskStrikes').value || '11';
  const r = await fetch(`/api/desk?u=${encodeURIComponent(u)}&exp=${encodeURIComponent(exp)}&strikes=${strikes}&interval=${DESK_INTERVAL}${force?'&force=1':''}`);
  if(r.status === 401){ location.href = '/login'; return; }
  const d = await r.json();
  if(d.api_count != null) updateApiBadge(d.api_count, d.api_cooldown_min, d.api_err);
  if(d.error){ document.getElementById('deskOut').innerText = d.error; return; }
  if(!userExp && d.expiries){
    expSel.innerHTML = '<option value="">Nearest Expiry</option>' + d.expiries.map(e => `<option value="${e.expiry}">${e.date}</option>`).join('');
  }

  const diffCls = d.diff >= 0 ? 'pos' : 'neg';
  const chpCls = d.spot_chp >= 0 ? 'pos' : 'neg';
  const vCls = d.score > 25 ? 't-up' : (d.score < -25 ? 't-fall' : 't-mid');
  const ta = d.turn_alert || {state:'NONE', tier:'NO TURN', cls:'t-mid', title:'No turn alert', reason:'', action:''};
  const isHotTurn = ta.state === 'BOTTOM_TURN' || ta.state === 'TOP_TRAP';

  const turnHtml = `
    <div class="turn-banner ${ta.cls}">
      <div style="display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin-bottom:3px">
        <span class="tag ${ta.cls} ${isHotTurn?'blink':''}" style="${ta.tier==='A+ TURN'||ta.tier==='A+ TRAP'?'background:#7c3aed;color:#fff':''}">${ta.tier}</span>
        <strong style="font-size:13px">${ta.title}</strong>
        <span style="font-size:10.5px;opacity:.75;margin-left:auto">Interval: ${d.interval}m Rule Engine</span>
      </div>
      <div style="font-size:12px;margin-bottom:2px">${ta.reason}</div>
      ${ta.action ? `<div style="font-size:11.5px;font-weight:700;opacity:.92">&#10148; ${ta.action}</div>` : ''}
    </div>`;

  const hwHtml = (d.heavy && d.heavy.length) ? `<div class="hw-grid">` + d.heavy.map(h => `
    <div class="hw-card">
      <div>
        <div style="font-weight:800;font-size:11.5px">${h.sym}</div>
        <div style="font-size:10.5px"><span class="${h.chp>=0?'pos':'neg'}">${h.chp>0?'+':''}${h.chp}%</span> <span style="color:#94a3b8">|</span> <span class="${h.op_chg>=0?'pos':'neg'}" title="From Open">Op ${h.op_chg>0?'+':''}${h.op_chg}%</span></div>
      </div>
      ${miniSparkSVG(h.pts, h.op_chg)}
    </div>`).join('') + `</div>` : '';

  const trendRows = (d.trending || []).map(x => `
    <tr>
      <td style="color:#334155;font-weight:600">${x.t}</td>
      <td><strong>${fmt(x.spot)}</strong></td>
      <td class="call-col">${fmtLakh(x.cch)}</td>
      <td class="put-col">${fmtLakh(x.pch)}</td>
      <td class="${x.diff>=0?'pos':'neg'}">${fmtLakh(x.diff)}</td>
      <td class="${(x.since||0)>=0?'pos':'neg'}">${x.since != null ? fmtLakh(x.since) : '–'}</td>
      <td>${x.pcr}</td>
      <td><span class="tag ${x.tag_cls}">${x.tag}</span></td>
    </tr>`).join('');

  const strikeRows = (d.rows || []).map(r => `
    <tr class="${r[0]==d.atm?'atm-row':''}">
      <td>${r[0]}${r[0]==d.atm?' ATM':''}</td>
      <td class="call-col">${fmtLakh(r[1])}</td>
      <td>${r[2]}</td>
      <td class="${r[3]>=0?'pos':'neg'}">${fmtLakh(r[3])}</td>
      <td>${r[4]}</td>
      <td class="put-col">${fmtLakh(r[5])}</td>
    </tr>`).join('');

  document.getElementById('deskOut').innerHTML = `
    <div style="display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin-bottom:10px">
      <strong style="font-size:15px">OI Jumps of the Day (${d.sym})</strong>
      <span class="tag ${vCls}">${d.verdict} (${d.score})</span>
      <span id="wsBadge" class="tag t-mid" style="margin-left:auto">Updated ${d.at}</span>
    </div>

    ${turnHtml}

    <div class="oi-grid">
      <div class="oi-box">
        <div class="oi-lbl">CALL OI ADDED</div>
        <div class="oi-val call-col">${fmtLakh(d.cch)}</div>
        <div class="oi-sub">${d.strikes_used} strikes around ${fmt(d.atm)}</div>
      </div>
      <div class="oi-box">
        <div class="oi-lbl">PUT OI ADDED</div>
        <div class="oi-val put-col">${fmtLakh(d.pch)}</div>
        <div class="oi-sub">since the last close</div>
      </div>
      <div class="oi-box">
        <div class="oi-lbl">PUT &minus; CALL</div>
        <div class="oi-val ${diffCls}">${fmtLakh(d.diff)}</div>
        <div class="oi-sub">${d.bias_sub}</div>
      </div>
      <div class="oi-box">
        <div class="oi-lbl">CHANGE PCR</div>
        <div class="oi-val">${d.change_pcr != null ? d.change_pcr : '–'}</div>
        <div class="oi-sub">Total PCR: <b>${d.total_pcr}</b></div>
      </div>
      <div class="oi-box">
        <div class="oi-lbl">${d.sym} NOW</div>
        <div class="oi-val" id="statSpot">${fmt(d.spot)}</div>
        <div class="oi-sub"><span class="${chpCls}">${d.spot_chp>0?'+':''}${d.spot_chp}% today</span></div>
      </div>
    </div>

    <div class="grid" style="margin-bottom:10px">
      <div class="stat-box"><div class="stat-lbl">Call Wall (Res)</div><div class="stat-val neg">${fmt(d.cw)}</div></div>
      <div class="stat-box"><div class="stat-lbl">Put Wall (Sup)</div><div class="stat-val pos">${fmt(d.pw)}</div></div>
      <div class="stat-box"><div class="stat-lbl">Max Pain</div><div class="stat-val">${fmt(d.pain)}</div></div>
      <div class="stat-box"><div class="stat-lbl">India VIX</div><div class="stat-val">${fmt(d.vix)}</div></div>
      <div class="stat-box"><div class="stat-lbl">Future</div><div class="stat-val">${fmt(d.future)}</div></div>
    </div>

    <p style="font-size:12px;color:#475569;margin:0 0 10px">${d.plan}</p>
    ${hwHtml}

    <div class="controls" style="border-top:1px solid #f1f5f9;padding-top:10px;margin-bottom:8px">
      <button id="deskSubTrend" class="btn ${DESK_SUB==='trending'?'active':''}" onclick="setDeskSub('trending')">&#128200; Trending OI</button>
      <button id="deskSubStrike" class="btn ${DESK_SUB==='strike'?'active':''}" onclick="setDeskSub('strike')">&#128203; Strike-wise OI</button>
      <div style="display:flex;gap:5px;margin-left:auto;align-items:center">
        <button class="int-pill ${DESK_INTERVAL===3?'active':''}" onclick="setDeskInterval(3)">3 min</button>
        <button class="int-pill ${DESK_INTERVAL===5?'active':''}" onclick="setDeskInterval(5)">5 min</button>
        <button class="int-pill ${DESK_INTERVAL===15?'active':''}" onclick="setDeskInterval(15)">15 min</button>
      </div>
    </div>

    <div id="deskTrendBox" style="display:${DESK_SUB==='trending'?'block':'none'}">
      <div style="font-size:11px;color:#64748b;margin-bottom:6px">Newest first • Added since previous close (All OI changes in <strong>Lakh</strong>) • Session of ${d.session_label}</div>
      <div style="overflow-x:auto"><table>
        <thead><tr><th>Time</th><th>${d.sym}</th><th>Call OI Added</th><th>Put OI Added</th><th>Put &minus; Call</th><th>Since Last</th><th>PCR</th><th>Bias</th></tr></thead>
        <tbody>${trendRows || '<tr><td colspan="8" style="text-align:center;padding:16px;color:#64748b">Recording live OI snapshots...</td></tr>'}</tbody>
      </table></div>
    </div>

    <div id="deskStrikeBox" style="overflow-x:auto;display:${DESK_SUB==='strike'?'block':'none'}"><table>
      <thead><tr><th>Strike</th><th>Call OI Chg (L)</th><th>Call Side</th><th>Put &minus; Call (L)</th><th>Put Side</th><th>Put OI Chg (L)</th></tr></thead>
      <tbody>${strikeRows}</tbody>
    </table></div>`;
}

async function pollDeskTicks(){
  if(document.hidden || ACTIVE_TAB !== 'desk') return;
  const spotEl = document.getElementById('statSpot');
  if(!spotEl) return;
  const u = document.getElementById('deskSym').value.trim().toUpperCase() || 'NIFTY';
  const exp = document.getElementById('deskExp').value || '';
  const strikes = document.getElementById('deskStrikes').value || '11';
  try{
    const r = await fetch(`/api/desk_ticks?u=${encodeURIComponent(u)}&exp=${encodeURIComponent(exp)}&strikes=${strikes}`);
    const d = await r.json();
    if(!d.ok) return;
    if(d.api_count != null) updateApiBadge(d.api_count, d.api_cooldown_min, d.api_err);
    if(d.spot != null) spotEl.innerText = fmt(d.spot);
    const wsEl = document.getElementById('wsBadge');
    if(wsEl){
      wsEl.className = 'tag ' + (d.ws ? 't-up' : 't-mid');
      wsEl.innerText = d.ws ? `⚡ WS LIVE • ${d.at}` : `Auto: ${d.at}`;
    }
  }catch(e){}
}

// ---------- D / 1H TOP-BOTTOM SWING SNIPER ----------
async function runH1(retrain){
  await fetch('/api/h1_sniper' + (retrain ? '?retrain=1' : ''), {method:'POST'});
  pollH1();
}

async function pollH1(){
  const r = await fetch('/api/h1_sniper');
  const d = await r.json();
  document.getElementById('h1Msg').innerText = d.msg;
  if(d.mode !== 'IDLE'){
    const badge = d.mode === 'LIVE'
      ? `<span class="tag t-warn blink">&#9889; LIVE 1H</span>`
      : `<span class="tag t-up">&#128274; EOD LOCKED</span>`;
    document.getElementById('h1Out').innerHTML = [
      ['bull', '🟢 1H Bottom Turns (Weekly Discount → 3–4D CE)', d.bull_hr, d.bull || []],
      ['bear', '🔴 1H Top Turns (Weekly Premium → 3–4D PE)', d.bear_hr, d.bear || []]
    ].map(([k, title, hr, arr]) => `
      <div class="card">
        <div style="display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:6px;margin-bottom:4px">
          <h3 class="${k=='bull'?'pos':'neg'}" style="margin:0">${title}</h3>
          ${badge}
        </div>
        <div style="font-size:11.5px;color:#64748b;margin-bottom:10px">${hr || ''}</div>
        <div style="overflow-x:auto"><table>
          <thead><tr><th>Stock (TV)</th><th>1:2 ML %</th><th>Weekly / Bar</th><th>Signals</th><th>Live Fut OI</th><th>RVOL / CLV</th><th>Entry Trigger</th><th>Tgt (2R) / SL (1R)</th></tr></thead>
          <tbody>${arr.length ? arr.map(x => `
            <tr>
              <td>
                <a class="sym-link" href="https://in.tradingview.com/chart/?symbol=NSE%3A${encodeURIComponent(x.sym)}" target="_blank">${x.sym}</a>
                <div style="font-size:10px;color:#64748b">${x.sector} • <button class="btn" style="padding:1px 5px;font-size:9.5px" onclick="jumpToStruct('${x.sym}')">📐</button></div>
              </td>
              <td>${x.prob != null ? `<span class="score-box ${x.prob>=45?(k=='bull'?'s-up':'s-fall'):(x.prob>=38?(k=='bull'?'s-strong':'s-weak'):'s-mid')}">${x.prob}%</span>` : '<span class="tag t-mid">Rule</span>'}</td>
              <td><span class="tag ${/BULL/.test(x.w_tag)?'t-up':'t-fall'}">${x.w_tag}</span><div style="font-size:9.5px;color:#64748b;margin-top:2px">${x.bar_dt}</div></td>
              <td style="font-size:11px;font-weight:600">${x.tags}</td>
              <td><span class="tag ${/COVERING|UNWIND/.test(x.oi_tag)?'t-warn':/FRESH/.test(x.oi_tag)?'t-up':'t-mid'}">${x.oi_tag}</span> <span style="font-size:10.5px;color:#64748b">${x.oi!=null?(x.oi>0?'+':'')+x.oi+'%':''}</span></td>
              <td>${x.rvol}x | ${x.clv}%</td>
              <td class="${k=='bull'?'pos':'neg'}"><strong>${k=='bull'?'&gt; ':'&lt; '}&#8377;${x.entry}</strong></td>
              <td style="font-size:11.5px"><span class="pos">&#8377;${x.tgt}</span> / <span class="neg">&#8377;${x.sl}</span></td>
            </tr>`).join('') : `<tr><td colspan="8" style="text-align:center;padding:14px;color:#64748b">No 1H sweep/absorption setups in valid Weekly Discount/Premium zones right now.</td></tr>`}
          </tbody>
        </table></div>
      </div>`).join('');
  }
  if(d.running) setTimeout(pollH1, 4000);
}

// ---------- SECTOR MATRIX ----------
async function fetchSectors(force){
  const r = await fetch('/api/sectors' + (force ? '?now=1' : ''));
  if(r.status === 401){ location.href = '/login'; return; }
  const d = await r.json();
  if(d.api_count != null) updateApiBadge(d.api_count, d.api_cooldown_min, d.api_err);
  SECTORS = d.sectors || [];
  const secErr = d.err ? ` • ⚠️ ${d.err}` : (d.api_cooldown_min ? ` • ⏸ FYERS paused (${d.api_cooldown_min}m): ${d.api_err || ''}` : '');
  document.getElementById('secMeta').innerText = d.ok
    ? `Nifty ${d.nifty>0?'+':''}${d.nifty}% • Updated ${d.at || '...'} • Click any sector to inspect stocks${secErr}`
    : 'Connect Fyers first';
  const tb = document.getElementById('secBody');
  if(!SECTORS.length){
    tb.innerHTML = '<tr><td colspan="6" style="text-align:center;padding:20px;color:#64748b">Waiting for market quote scan...</td></tr>';
    return;
  }
  tb.innerHTML = SECTORS.map((sec, idx) => `
    <tr style="cursor:pointer" onclick="openSectorDetail(${idx})">
      <td><strong>${sec.name}</strong> <span style="font-size:10px;color:#64748b">(${sec.count})</span></td>
      <td><span class="score-box ${scCls(sec.avg)}">${sec.avg}</span></td>
      <td class="${sec.avg_chg>=0?'pos':'neg'}">${sec.avg_chg>0?'+':''}${sec.avg_chg}%</td>
      <td><span class="pos">${sec.adv}</span> / <span class="neg">${sec.dec}</span></td>
      <td class="pos" style="font-size:12px">${sec.top_up}</td>
      <td class="neg" style="font-size:12px">${sec.top_dn}</td>
    </tr>`).join('');
}

function openSectorDetail(idx){
  const sec = SECTORS[idx];
  if(!sec) return;
  document.getElementById('secDetailTitle').innerText = `${sec.name} Stocks (${sec.adv} Adv / ${sec.dec} Dec)`;
  document.getElementById('secDetailBody').innerHTML = (sec.stocks || []).map(x => `
    <tr>
      <td><a class="sym-link" href="https://in.tradingview.com/chart/?symbol=NSE%3A${encodeURIComponent(x.sym)}" target="_blank">${x.sym}</a></td>
      <td><span class="score-box ${scCls(x.score)}">${x.score}</span></td>
      <td><strong>&#8377;${x.ltp}</strong></td>
      <td class="${x.chg>=0?'pos':'neg'}">${x.chg>0?'+':''}${x.chg}%</td>
      <td><button class="btn" style="padding:4px 8px;font-size:11px" onclick="jumpToStruct('${x.sym}')">📐 View</button></td>
    </tr>`).join('');
  const card = document.getElementById('secDetailCard');
  card.style.display = 'block';
  card.scrollIntoView({behavior:'smooth'});
}

function jumpToStruct(sym){
  switchTab('struct', document.querySelector(".tab-btn[data-tab='struct']"));
  openStructDetail(sym);
}

// ---------- REGIME & SQUEEZE ML ----------
async function runRegime(){
  await fetch('/api/regime', {method:'POST'});
  pollRegime();
}

function setSqFilter(f){
  SQ_FILTER = f;
  renderSqueezeRows();
}

function sqProbCls(x){
  if(x.exp_prob < 50) return 's-mid';
  if(x.bias === 'BULL') return x.exp_prob >= 60 ? 's-up' : 's-strong';
  return x.exp_prob >= 60 ? 's-fall' : 's-weak';
}

function renderSqueezeRows(){
  const tb = document.getElementById('sqBody');
  if(!tb) return;
  document.querySelectorAll('.sq-fbtn').forEach(b => b.classList.toggle('active', b.dataset.f === SQ_FILTER));
  const list = SQUEEZE_ROWS.filter(x => {
    if(SQ_FILTER === 'BULL') return x.bias === 'BULL' && x.exp_prob >= 50;
    if(SQ_FILTER === 'BEAR') return x.bias === 'BEAR' && x.exp_prob >= 50;
    if(SQ_FILTER === 'ALIGNED') return x.aligned && x.exp_prob >= 50;
    return true;
  });
  if(!list.length){
    tb.innerHTML = '<tr><td colspan="8" style="text-align:center;padding:16px;color:#64748b">No high-conviction (≥50%) squeeze setups for this filter right now.</td></tr>';
    return;
  }
  tb.innerHTML = list.map(x => {
    const trigHtml = x.bias === 'BULL'
      ? `<span class="pos"><b>&gt; &#8377;${x.up_trig}</b></span> <span style="color:#94a3b8">/ &lt; &#8377;${x.dn_trig}</span>`
      : `<span class="neg"><b>&lt; &#8377;${x.dn_trig}</b></span> <span style="color:#94a3b8">/ &gt; &#8377;${x.up_trig}</span>`;
    return `
      <tr>
        <td>
          <a class="sym-link" href="https://in.tradingview.com/chart/?symbol=NSE%3A${encodeURIComponent(x.sym)}" target="_blank">${x.sym}</a>
          ${x.aligned ? '<span class="tag t-aplus" style="margin-left:3px;padding:1px 5px;font-size:9px">ALIGNED</span>' : ''}
          <div style="font-size:10px;color:#64748b">${x.sector}</div>
        </td>
        <td><span class="score-box ${sqProbCls(x)}">${x.exp_prob}%</span></td>
        <td><span class="tag ${x.bias==='BULL'?'t-up':'t-fall'}">${x.bias} ${x.b_conf}%</span></td>
        <td>${x.comp}x</td>
        <td>${x.nr7 ? '<span class="tag t-warn">NR7</span>' : '–'}</td>
        <td style="font-size:10.5px;color:#475569">${x.w_tag}</td>
        <td><strong>&#8377;${x.ltp}</strong></td>
        <td style="font-size:11.5px">${trigHtml}</td>
      </tr>`;
  }).join('');
}

async function pollRegime(){
  const r = await fetch('/api/regime');
  const d = await r.json();
  document.getElementById('regimeMsg').innerText = d.msg;
  if(d.regime){
    const reg = d.regime;
    SQUEEZE_ROWS = d.squeezes || [];
    document.getElementById('regimeOut').innerHTML = `
      <div class="card">
        <div style="display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin-bottom:8px">
          <span class="tag ${reg.cls}" style="font-size:13px;padding:5px 12px">${reg.label}</span>
          <span class="tag t-up">Trending: ${reg.p_trend}%</span>
          <span class="tag t-warn">Chop/Seller: ${reg.p_chop}%</span>
          <span class="tag t-ml">Volatile: ${reg.p_vol}%</span>
          <span style="font-size:11px;color:#64748b;margin-left:auto">Updated ${d.at}</span>
        </div>
        <p style="margin:0 0 12px;font-size:13px;color:#334155;font-weight:600">${reg.plan}</p>
        <div class="grid">
          <div class="stat-box"><div class="stat-lbl">10D Efficiency (ER)</div><div class="stat-val">${reg.er10}</div></div>
          <div class="stat-box"><div class="stat-lbl">ATR5 / ATR20</div><div class="stat-val">${reg.vol_ratio}x</div></div>
          <div class="stat-box"><div class="stat-lbl">India VIX</div><div class="stat-val">${fmt(reg.vix)}</div></div>
          <div class="stat-box"><div class="stat-lbl">Market Breadth</div><div class="stat-val">${reg.breadth}</div></div>
          <div class="stat-box"><div class="stat-lbl">Nifty OI Bias</div><div class="stat-val" style="font-size:13px">${reg.oi_bias}</div></div>
        </div>
      </div>
      <div class="card">
        <div style="display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:6px;margin-bottom:8px">
          <h3 style="margin:0;font-size:14.5px">🔥 3-Model Ensemble Squeeze ML (1.5x ATR in 4D • Green Bull / Red Bear)</h3>
          <span style="font-size:11.5px;color:#64748b;font-weight:600">${d.sq_hr || ''}</span>
        </div>
        <div class="controls" style="margin-bottom:8px">
          <button class="btn sq-fbtn active" data-f="ALL" onclick="setSqFilter('ALL')">All</button>
          <button class="btn bull sq-fbtn" data-f="BULL" onclick="setSqFilter('BULL')">🟢 Green Bull (≥50%)</button>
          <button class="btn bear sq-fbtn" data-f="BEAR" onclick="setSqFilter('BEAR')">🔴 Red Bear (≥50%)</button>
          <button class="btn turn sq-fbtn" data-f="ALIGNED" onclick="setSqFilter('ALIGNED')">⚡ Regime + W Aligned</button>
        </div>
        <div style="overflow-x:auto"><table>
          <thead><tr><th>Stock (TV)</th><th>Explode Prob %</th><th>Dir Bias</th><th>ATR Ratio</th><th>NR7</th><th>Weekly</th><th>LTP</th><th>Primary Trigger / Alt</th></tr></thead>
          <tbody id="sqBody"></tbody>
        </table></div>
      </div>`;
    renderSqueezeRows();
  }
  if(d.running) setTimeout(pollRegime, 4000);
}

// ---------- APEX M+W+D REVERSAL RADAR + 3-LAYER OI BUILDUP ----------
async function runRev(retrain){
  await fetch('/api/reversals' + (retrain ? '?retrain=1' : ''), {method:'POST'});
  pollRev();
}

async function buildMonthly3Y(){
  if(!confirm('Build 3-Year Monthly Structure Map? Uses ~650 FYERS API calls once per month.')) return;
  await fetch('/api/reversals/build_monthly', {method:'POST'});
  pollRev();
}

function setRevFilter(f){
  REV_FILTER = f;
  document.querySelectorAll('.rev-fbtn').forEach(b => b.classList.toggle('active', b.dataset.f === f));
  renderRev();
}

function renderRev(){
  const d = REV_DATA;
  if(!d || d.mode === 'IDLE') return;
  const statusBadge = d.mode === 'LIVE'
    ? `<span class="tag t-warn blink">&#9889; LIVE (Forming 1D)</span>`
    : `<span class="tag t-up">&#128274; LOCKED (1D Close)</span>`;
  const filt = arr => (arr || []).filter(x => {
    if(REV_FILTER === 'APEX') return x.tier === 'A+ APEX';
    if(REV_FILTER === 'MW') return !!x.mw_aligned;
    if(REV_FILTER === 'OI') return (x.oi_score || 0) > 0;
    return true;
  });
  const tierBadge = t => t === 'A+ APEX'
    ? '<span class="tag t-aplus">🔥 A+ APEX</span>'
    : (t === 'STRONG' ? '<span class="tag t-ml">STRONG</span>' : '<span class="tag t-mid">WATCH</span>');

  document.getElementById('revOut').innerHTML = [
    ['bull', '🟢 Bottom Reversal — 1–5D CE Sniper (M+W Discount + 3-Layer OI)', d.bull_hr, filt(d.bull)],
    ['bear', '🔴 Top Reversal — 1–5D PE Sniper (M+W Premium + 3-Layer OI)', d.bear_hr, filt(d.bear)]
  ].map(([k, title, hr, arr]) => `
    <div class="card">
      <div style="display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:6px;margin-bottom:4px">
        <h3 class="${k=='bull'?'pos':'neg'}" style="margin:0;font-size:14.5px">${title}</h3>
        ${statusBadge}
      </div>
      <div style="font-size:11.5px;color:#475569;font-weight:600;margin-bottom:10px">${hr || ''}</div>
      <div style="overflow-x:auto"><table>
        <thead><tr>
          <th>Stock (TV)</th>
          <th>Tier</th>
          <th>1–5D ML / 1–3D Fast</th>
          <th>M + W Structure</th>
          <th>D Confirmation (No Lag)</th>
          <th>3-Layer OI Buildup (Fut + 5D + Opt Chain)</th>
          <th>LTP / RVOL / CLV</th>
          <th>Target (1.5x) / SL (1.0x)</th>
        </tr></thead>
        <tbody>${arr.length ? arr.map(x => `
          <tr>
            <td>
              <a class="sym-link" href="https://in.tradingview.com/chart/?symbol=NSE%3A${encodeURIComponent(x.sym)}" target="_blank">${x.sym}</a>
              <div style="font-size:10px;color:#64748b">${x.sector} • <b style="color:#0284c7">${x.sig_date || ''}</b> • <button class="btn" style="padding:1px 5px;font-size:9.5px" onclick="jumpToStruct('${x.sym}')" title="Open Weekly+3H Structure">📐</button></div>
            </td>
            <td>${tierBadge(x.tier)}</td>
            <td>
              <span class="score-box ${x.prob>=42?(k=='bull'?'s-up':'s-fall'):(x.prob>=35?(k=='bull'?'s-strong':'s-weak'):'s-mid')}">${x.prob}%</span>
              <span class="tag t-mid" title="1–3 Day Fast Impulse Probability">⚡${x.fast_prob}%</span>
              <div style="font-size:10px;color:#64748b;margin-top:2px">EV: <b>${x.ev>0?'+':''}${x.ev}R</b></div>
            </td>
            <td style="font-size:10.5px">
              <div><span class="tag ${/BULL/.test(x.m_tag)?'t-up':'t-fall'}" style="padding:1px 6px;font-size:9.5px">${x.m_tag || 'M-N/A'}</span></div>
              <div style="margin-top:3px"><span class="tag ${/BULL/.test(x.w_tag)?'t-up':'t-fall'}" style="padding:1px 6px;font-size:9.5px">${x.w_tag || 'W-N/A'}</span></div>
            </td>
            <td style="font-size:11px;font-weight:600;white-space:normal;min-width:130px">${x.tags}</td>
            <td style="font-size:10.5px">
              <div><span class="tag ${x.oi_cls || 't-mid'}" style="padding:2px 6px;font-size:10px">${x.oi_badge || '–'}</span></div>
              <div style="margin-top:2px;color:#334155"><b>${x.oi_quad || '–'}</b> ${x.oi!=null?(x.oi>0?'+':'')+x.oi+'%':''}${x.oi_5d!=null?` • 5D: <b>${x.oi_5d>0?'+':''}${x.oi_5d}%</b>`:''}</div>
              <div style="color:#64748b">${x.opt_bias || '–'}${x.cw&&x.pw?` • W:${x.pw}/${x.cw}`:''}</div>
            </td>
            <td>
              <strong>&#8377;${x.ltp}</strong> <span class="${x.chg>=0?'pos':'neg'}" style="font-size:10.5px">${x.chg>0?'+':''}${x.chg}%</span>
              <div style="font-size:10px;color:#64748b">${x.rvol}x | CLV ${x.clv}%</div>
            </td>
            <td style="font-size:11.5px"><span class="pos">&#8377;${x.tgt}</span> / <span class="neg">&#8377;${x.sl}</span></td>
          </tr>`).join('') : `<tr><td colspan="8" style="text-align:center;padding:16px;color:#64748b">No setups match this filter right now.</td></tr>`}
        </tbody>
      </table></div>
    </div>`).join('');
}

async function pollRev(){
  const r = await fetch('/api/reversals');
  if(r.status === 401){ location.href = '/login'; return; }
  const d = await r.json();
  if(d.api_count != null) updateApiBadge(d.api_count, d.api_cooldown_min, d.api_err);
  REV_DATA = d;
  document.getElementById('revMsg').innerText = d.msg || '';
  document.getElementById('revMonthlyInfo').innerText = d.monthly_status || '';
  const dlBtn = document.getElementById('dlMonthlyBtn');
  if(dlBtn) dlBtn.style.display = d.has_monthly_file ? 'inline-block' : 'none';
  renderRev();
  if(d.running || d.monthly_running) setTimeout(pollRev, 4000);
}

// ---------- MARKET STRUCTURE (WEEKLY + 3H + LIVE 15M BLINKING CMP) ----------
function setStructTrend(tr, btn){
  STRUCT_TREND = tr;
  document.querySelectorAll('#view-struct .controls:last-child .btn:not(.turn)').forEach(b=>b.classList.remove('active'));
  btn.classList.add('active');
  renderStruct();
}

function toggleH3Turn(btn){
  H3_TURN_ONLY = !H3_TURN_ONLY;
  btn.classList.toggle('active', H3_TURN_ONLY);
  renderStruct();
}

function closeStructDetail(){
  document.getElementById('structChartCard').style.display = 'none';
  OPEN_STRUCT = null;
  if(STRUCT_LIVE_TIMER){ clearInterval(STRUCT_LIVE_TIMER); STRUCT_LIVE_TIMER = null; }
}

async function runStruct(){
  await fetch('/api/structure', {method:'POST'});
  pollStruct();
}

async function pollStruct(){
  const r = await fetch('/api/structure');
  const d = await r.json();
  document.getElementById('structMsg').innerText = d.msg;
  STRUCT_ROWS = d.rows || [];
  renderStruct();
  if(d.running) setTimeout(pollStruct, 4000);
}

function renderStruct(){
  const wv = document.getElementById('structWave').value;
  const q = document.getElementById('structSearch').value.trim().toUpperCase();
  const list = STRUCT_ROWS.filter(x =>
    (STRUCT_TREND === 'ALL' || x.trend === STRUCT_TREND) &&
    (!H3_TURN_ONLY || x.h3_turn) &&
    (wv === 'ALL' || x.wave === wv) &&
    (!q || x.sym.includes(q))
  );
  const tb = document.getElementById('structBody');
  if(!list.length){
    tb.innerHTML = `<tr><td colspan="8" style="text-align:center;padding:20px;color:#64748b">No stocks match this filter (or click "Scan Weekly + 3H" above).</td></tr>`;
    return;
  }
  tb.innerHTML = list.map(x => {
    const h3Cls = /TURN/.test(x.h3_badge||'') ? 't-aplus' : (x.h3_turn ? (x.trend==='BULLISH'?'t-up':'t-fall') : 't-mid');
    return `
    <tr style="cursor:pointer" onclick="openStructDetail('${x.sym}')">
      <td><strong>${x.sym}</strong><div style="font-size:10px;color:#64748b">${x.sector}</div></td>
      <td><span class="tag ${x.trend==='BULLISH'?'t-up':'t-fall'}">${x.trend}</span></td>
      <td><span class="tag ${x.wave==='PULLBACK'?'t-warn':'t-mid'}">${x.wave}</span></td>
      <td><span class="tag ${h3Cls}">${x.h3_badge || 'Click to scan'}</span></td>
      <td><strong>&#8377;${x.eq50}</strong></td>
      <td><span class="tag ${x.zone==='DISCOUNT'?'t-up':'t-fall'}">${x.zone}</span></td>
      <td style="color:#64748b">${x.leg_start}</td>
      <td><strong>&#8377;${x.ltp}</strong></td>
    </tr>`;
  }).join('');
}

async function openStructDetail(sym){
  const card = document.getElementById('structChartCard');
  card.style.display = 'block';
  document.getElementById('structChartTitle').innerText = `Loading ${sym} Weekly + 3H + Live 15m CMP...`;
  document.getElementById('structChartBody').innerHTML = '';
  card.scrollIntoView({behavior:'smooth'});
  const r = await fetch(`/api/structure_detail?sym=${encodeURIComponent(sym)}`);
  const d = await r.json();
  if(d.error){ document.getElementById('structChartTitle').innerText = d.error; return; }
  OPEN_STRUCT = d;
  renderStructDetail(d);
  pollStruct();
  if(STRUCT_LIVE_TIMER) clearInterval(STRUCT_LIVE_TIMER);
  STRUCT_LIVE_TIMER = setInterval(pollStructLive, 5000);
}

function renderStructDetail(d){
  const m15Cls = d.m15_trend === 1 ? 't-up' : 't-fall';
  const m15Dot = d.m15_trend === 1 ? '🟢' : '🔴';
  document.getElementById('structChartTitle').innerHTML = `
    <a class="sym-link" href="https://in.tradingview.com/chart/?symbol=NSE%3A${encodeURIComponent(d.sym)}" target="_blank">${d.sym} (TV)</a>
    &nbsp;<span class="tag ${d.trend==='BULLISH'?'t-up':'t-fall'}">W: ${d.trend} (${d.wave})</span>
    &nbsp;<span class="tag t-warn">${d.st3}</span>
    &nbsp;<span id="m15LiveBadge" class="tag ${m15Cls}">${m15Dot} ${d.m15_label}</span>
    &nbsp;<span class="tag ${d.zone==='DISCOUNT'?'t-up':'t-fall'}">${d.zone} | EQ &#8377;${d.eq50}</span>`;
  document.getElementById('structChartBody').innerHTML = drawStructureSVG(d);
}

function updateStructCmpInPlace(d){
  if(!STRUCT_SVG_META || STRUCT_SVG_META.sym !== d.sym) { renderStructDetail(d); return; }
  const {minP, maxP, H, PT, PB} = STRUCT_SVG_META;
  if(d.ltp < minP || d.ltp > maxP){ renderStructDetail(d); return; }
  const cmpY = (H - PB - ((d.ltp - minP) / Math.max(maxP - minP, 0.5)) * (H - PT - PB)).toFixed(1);
  const cmpCol = d.m15_trend === 1 ? '#16a34a' : '#dc2626';
  const m15Cls = d.m15_trend === 1 ? 't-up' : 't-fall';
  const m15Dot = d.m15_trend === 1 ? '🟢' : '🔴';

  const badge = document.getElementById('m15LiveBadge');
  if(badge){ badge.className = `tag ${m15Cls}`; badge.innerText = `${m15Dot} ${d.m15_label}`; }
  const leg = document.getElementById('cmpLegendText');
  if(leg){ leg.style.color = cmpCol; leg.innerHTML = `&#9679; LIVE CMP: &#8377;${d.ltp} (${d.m15_label})`; }
  const tm = document.getElementById('cmpTimeText');
  if(tm){ tm.innerText = `${d.ws ? '⚡ Live Quote' : 'Cached'} • ${d.at || ''}`; }

  const hLine = document.getElementById('cmpHLine');
  if(hLine){ hLine.setAttribute('y1', cmpY); hLine.setAttribute('y2', cmpY); hLine.setAttribute('stroke', cmpCol); }
  const conn = document.getElementById('cmpConnLine');
  if(conn){ conn.setAttribute('y2', cmpY); conn.setAttribute('stroke', cmpCol); }
  const halo = document.getElementById('cmpHalo');
  if(halo){ halo.setAttribute('cy', cmpY); halo.setAttribute('fill', cmpCol); }
  const dot = document.getElementById('cmpDot');
  if(dot){ dot.setAttribute('cy', cmpY); dot.setAttribute('fill', cmpCol); }
  const rect = document.getElementById('cmpRect');
  if(rect){ rect.setAttribute('y', (Number(cmpY)-9).toFixed(1)); rect.setAttribute('fill', cmpCol); }
  const txt = document.getElementById('cmpText');
  if(txt){ txt.setAttribute('y', (Number(cmpY)+3.5).toFixed(1)); txt.textContent = `CMP ₹${d.ltp}`; }
}

async function pollStructLive(){
  if(document.hidden || ACTIVE_TAB !== 'struct' || !OPEN_STRUCT) return;
  const card = document.getElementById('structChartCard');
  if(!card || card.style.display === 'none') return;
  try{
    const r = await fetch(`/api/structure_live?sym=${encodeURIComponent(OPEN_STRUCT.sym)}`);
    const live = await r.json();
    if(!live.ok || !live.ltp) return;
    OPEN_STRUCT.ltp = live.ltp;
    OPEN_STRUCT.m15_trend = live.m15_trend;
    OPEN_STRUCT.m15_label = live.m15_label;
    OPEN_STRUCT.ws = live.ws;
    OPEN_STRUCT.at = live.at;
    updateStructCmpInPlace(OPEN_STRUCT);
  }catch(e){}
}

function drawStructureSVG(d){
  const wp = d.w_pivots || [], hp = d.h3_pivots || [];
  if(wp.length < 2) return '<p style="color:#64748b">Not enough pivot data.</p>';
  const W = 680, H = 270, PL = 42, PR = 114, PT = 34, PB = 34;
  const allTs = [...wp.map(x=>x.ts), ...hp.map(x=>x.ts)];
  const minT = Math.min(...allTs);
  const rawMaxT = Math.max(...allTs, minT + 86400);
  const cmpTs = rawMaxT + Math.max((rawMaxT - minT) * 0.04, 43200);

  const allP = [...wp.map(x=>x.p), ...hp.map(x=>x.p), d.eq50, d.ltp];
  const minP = Math.min(...allP) * 0.985, maxP = Math.max(...allP) * 1.015;
  STRUCT_SVG_META = {sym: d.sym, minP, maxP, H, PT, PB};
  const X = ts => PL + ((ts - minT) / Math.max(cmpTs - minT, 1)) * (W - PL - PR);
  const Y = p => H - PB - ((p - minP) / Math.max(maxP - minP, 0.5)) * (H - PT - PB);

  const wLine = wp.map(x => `${X(x.ts).toFixed(1)},${Y(x.p).toFixed(1)}`).join(' ');
  const hLine = hp.map(x => `${X(x.ts).toFixed(1)},${Y(x.p).toFixed(1)}`).join(' ');
  const eqY = Y(d.eq50).toFixed(1);
  const cmpX = X(cmpTs).toFixed(1);
  const cmpY = Y(d.ltp).toFixed(1);
  const cmpCol = d.m15_trend === 1 ? '#16a34a' : '#dc2626';

  const lastRef = hp.length ? hp[hp.length - 1] : wp[wp.length - 1];
  const connLine = `<line id="cmpConnLine" x1="${X(lastRef.ts).toFixed(1)}" y1="${Y(lastRef.p).toFixed(1)}" x2="${cmpX}" y2="${cmpY}" stroke="${cmpCol}" stroke-width="1.5" stroke-dasharray="3,3"/>`;

  const wLabels = wp.map(x => `
    <circle cx="${X(x.ts).toFixed(1)}" cy="${Y(x.p).toFixed(1)}" r="3.2" fill="#0f172a"/>
    <text x="${X(x.ts).toFixed(1)}" y="${(Y(x.p) + (x.t==='H'?-7:13)).toFixed(1)}" text-anchor="middle" font-size="9.5" font-weight="700" fill="#0f172a">${x.p}</text>
  `).join('');

  return `
    <div style="display:flex;flex-wrap:wrap;gap:10px;align-items:center;font-size:11px;color:#475569;margin-bottom:6px">
      <span><b style="color:#0f172a">&#8213; Weekly Zigzag</b></span>
      <span><b style="color:#dc2626">&#8213; 3H Zigzag (Latest W Leg)</b></span>
      <span><b style="color:#0284c7">- - W-RUN 50% EQ (&#8377;${d.eq50})</b></span>
      <span id="cmpLegendText" style="color:${cmpCol};font-weight:800">&#9679; LIVE CMP: &#8377;${d.ltp} (${d.m15_label})</span>
      <span id="cmpTimeText" style="margin-left:auto;color:#64748b">${d.ws ? '⚡ Live Quote' : 'Cached'} • ${d.at || ''}</span>
    </div>
    <svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;background:#ffffff;border:1px solid #e2e8f0;border-radius:10px">
      <line x1="${PL}" y1="${eqY}" x2="${W-PR}" y2="${eqY}" stroke="#0284c7" stroke-width="1.8" stroke-dasharray="6,4"/>
      <text x="${W-PR+6}" y="${Number(eqY)+3}" font-size="9.5" font-weight="700" fill="#0284c7">EQ ${d.eq50}</text>
      <line id="cmpHLine" x1="${PL}" y1="${cmpY}" x2="${cmpX}" y2="${cmpY}" stroke="${cmpCol}" stroke-width="1" stroke-dasharray="2,3" opacity="0.65"/>
      <polyline fill="none" stroke="#0f172a" stroke-width="2" points="${wLine}"/>
      ${hp.length >= 2 ? `<polyline fill="none" stroke="#dc2626" stroke-width="1.6" points="${hLine}"/>` : ''}
      ${connLine}
      ${wLabels}
      <circle id="cmpHalo" class="cmp-halo" cx="${cmpX}" cy="${cmpY}" r="9" fill="${cmpCol}" fill-opacity="0.28"/>
      <circle id="cmpDot" cx="${cmpX}" cy="${cmpY}" r="4.5" fill="${cmpCol}" stroke="#ffffff" stroke-width="1.5"/>
      <rect id="cmpRect" x="${Number(cmpX)+8}" y="${Number(cmpY)-9}" width="96" height="18" rx="4" fill="${cmpCol}"/>
      <text id="cmpText" x="${Number(cmpX)+56}" y="${Number(cmpY)+3.5}" text-anchor="middle" font-size="9.5" font-weight="800" fill="#ffffff">CMP &#8377;${d.ltp}</text>
      <text x="${PL}" y="${H-10}" font-size="10" fill="#64748b">${wp[0].d}</text>
      <text x="${W-PR-24}" y="${H-10}" font-size="10" fill="#64748b">NOW</text>
    </svg>`;
}

// Boot on Option Desk + Full Auto-Refresh Across All Tabs
fetchDesk(false, false);
pollAiPulse();
setInterval(() => { if(!document.hidden && ACTIVE_TAB === 'desk') fetchDesk(false, false); }, 90000);
setInterval(() => { if(!document.hidden && ACTIVE_TAB === 'desk') pollAiPulse(); }, 150000);
setInterval(pollDeskTicks, 3000);
setInterval(() => {
  if(document.hidden) return;
  if(ACTIVE_TAB === 'sector') fetchSectors(false);
  else if(ACTIVE_TAB === 'h1') pollH1();
  else if(ACTIVE_TAB === 'rev') pollRev();
  else if(ACTIVE_TAB === 'regime') pollRegime();
  else if(ACTIVE_TAB === 'struct') pollStruct();
}, 180000);
</script>
</body>
</html>"""

# ---------- OPTIONAL MODULES: /pro (TRADE DESK) & /o930 (9:30 RADAR) ----------
try:
    import pro as _pro_mod
    app.register_blueprint(_pro_mod.init({
        "api": api, "fno": fno, "INDEX": INDEX, "S": S, "LIVE_OHLC": LIVE_OHLC,
        "WEEKLY_MAP": WEEKLY_MAP, "DESK_CACHE": DESK_CACHE, "API_USAGE": API_USAGE,
        "REGIME": REGIME, "desk": desk, "get_daily_cached": get_daily_cached,
        "connected": connected, "is_admin": is_admin, "is_trading_day": is_trading_day,
        "discover_gemini_models": discover_gemini_models,
    }))
except Exception as _pro_err:
    print("pro blueprint skipped:", _pro_err)

try:
    import open930 as _o930_mod
    app.register_blueprint(_o930_mod.init(
        api=api, fno=fno, sector=SECTOR, connected=connected,
        admin=is_admin, api_usage=API_USAGE, is_trading_day=is_trading_day
    ))
except Exception as _o930_err:
    print("open930 blueprint skipped:", _o930_err)
try:
    import auto_pilot as _ap_mod
    _ap_mod.init(app, globals())
except Exception as _ap_err:
    print("auto_pilot skipped:", _ap_err)
if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
