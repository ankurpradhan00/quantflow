import os, re, json, time, math, hashlib, threading
from collections import deque, defaultdict
from datetime import datetime, timedelta, timezone
import numpy as np
import requests
from flask import Flask, request, redirect, jsonify, render_template_string, session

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
app.secret_key = hashlib.sha256((APP_PASSWORD + "quantflow_v85_secret").encode()).hexdigest()

CONFIG_FILE = "fyers_config.json"
FLOW_LOG_FILE = "flow_signals_log.json"
SHARE_FILE = "share_state.json"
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

S = {"flow": [], "err": "", "at": "", "fno": {}, "idx_fut": {}, "fno_date": "", "nifty": 0.0}
RADAR = {"running": False, "msg": "Triple-Barrier ML Radar: Auto-runs at 3:35 PM IST (or click Run ML Radar)", "data": None}
STRUCT = {"running": False, "msg": "Auto-runs at 3:35 PM IST (or click Scan Weekly + 3H Structure)", "rows": [], "at": ""}
REV = {
    "running": False, "msg": "2-Day Option Reversal Sniper (Meta-ML + Absorption + Weekly Context)",
    "mode": "IDLE", "at": "", "bull": [], "bear": [], "bull_hr": "", "bear_hr": ""
}
REV_MODEL = {"date": "", "bull_clf": None, "bear_clf": None, "bull_hr": "", "bear_hr": ""}
INTRA_ML = {
    "running": False, "date": "", "up_clf": None, "dn_clf": None,
    "msg": "9:30-10:00 ML Sniper: Click 'Train 9:30 ML' (auto-trains 08:45 AM / EOD)",
    "up_hr": "", "dn_hr": "", "prev_ctx": {}
}
REGIME = {
    "running": False, "at": "",
    "msg": "GMM Regime ML + 3-Model Ensemble Squeeze ML: Click 'Scan Regime & Squeeze' (auto-runs 3:35 PM IST).",
    "regime": None, "squeezes": [], "sq_hr": ""
}
AI_BRIEF = {
    "running": False, "text": "", "at": "", "model": "",
    "msg": "Click 'Run Deep Analysis' for 7-tab confluence + live news brief."
}
OF_STATE = {
    "sym": "", "fyers_sym": "", "ticks": deque(maxlen=90), "alerts": deque(maxlen=25),
    "net_delta": 0, "iceberg_cnt": 0, "abs_cnt": 0, "last_vol": None, "last_ltp": None,
    "level_exec": defaultdict(float), "last_ice_ts": defaultdict(float)
}
FLOW_LOG = {"session_date": "", "items": {}}
FLOW_LOG_LOCK = threading.Lock()
SHARE_STATE = {"on": False}
LIVE_OHLC = {}
DAILY_CACHE = {}
WEEKLY_MAP = {}
M15_CACHE = {}
DESK_CACHE = {}
EOD_DONE = {"date": ""}
TICKS = defaultdict(lambda: deque(maxlen=25))
OR, DESK, STRADDLE_CACHE, HW_CACHE = {}, defaultdict(lambda: deque(maxlen=200)), {}, {}
PATH, CONF, HOT, SINCE, BASE15 = {}, {}, {}, {}, {}
OIH = defaultdict(lambda: deque(maxlen=40))
ROT = [0]
LOCK, LAST = threading.Lock(), [0.0]

# ---------- WEBSOCKET LIVE TICK ENGINE ----------
LIVE_TICKS = {}
WS_STATE = {"client": None, "connected": False, "token": "", "subs": set()}
WS_LOCK = threading.Lock()

now = lambda: datetime.now(IST)
today = lambda: now().strftime("%Y-%m-%d")
clamp = lambda x, a=-1.0, b=1.0: max(a, min(b, x))

# ---------- SHARE ON/OFF + ADMIN LOCK ----------
def load_share_state():
    if os.path.exists(SHARE_FILE):
        try:
            with open(SHARE_FILE, "r") as f:
                SHARE_STATE["on"] = bool(json.load(f).get("on", False))
        except Exception:
            pass

def save_share_state():
    try:
        with open(SHARE_FILE, "w") as f:
            json.dump(SHARE_STATE, f)
    except Exception:
        pass

load_share_state()

def pwd_hash():
    return hashlib.sha256(APP_PASSWORD.encode()).hexdigest()

def is_admin():
    if not APP_PASSWORD:
        return True
    return session.get("auth_hash") == pwd_hash()

@app.before_request
def require_access():
    if not APP_PASSWORD:
        return
    if request.path in ("/health", "/login", "/logout", "/callback"):
        return
    if is_admin():
        return
    if request.path in ("/save_keys", "/api/toggle_share", "/api/train_intra_ml"):
        return jsonify(error="Admin only."), 403
    if request.path == "/api/ai_brief" and request.method == "POST":
        return jsonify(error="Admin only."), 403
    if SHARE_STATE["on"]:
        return
    if request.path.startswith("/api/"):
        return jsonify(error="Dashboard is currently private."), 401
    return redirect("/login")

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

def load_flow_log():
    if os.path.exists(FLOW_LOG_FILE):
        try:
            with open(FLOW_LOG_FILE, "r") as f:
                data = json.load(f)
                if isinstance(data, dict) and "items" in data:
                    FLOW_LOG["session_date"] = data.get("session_date", "")
                    FLOW_LOG["items"] = data.get("items", {})
        except Exception:
            pass

def save_flow_log():
    try:
        with open(FLOW_LOG_FILE, "w") as f:
            json.dump(FLOW_LOG, f)
    except Exception:
        pass

def maybe_reset_flow_log():
    t = now()
    td = t.strftime("%Y-%m-%d")
    with FLOW_LOG_LOCK:
        if is_trading_day(t) and t.strftime("%H:%M") >= "08:00" and FLOW_LOG.get("session_date") != td:
            FLOW_LOG["session_date"] = td
            FLOW_LOG["items"] = {}
            SINCE.clear()
            CONF.clear()
            save_flow_log()

def record_flow_signal(sym, sig, ltp, row_snap=None):
    if not sig:
        return
    maybe_reset_flow_log()
    with FLOW_LOG_LOCK:
        items = FLOW_LOG["items"]
        if sym not in items:
            items[sym] = {
                "sig": sig,
                "sig_at": now().strftime("%H:%M"),
                "sig_ltp": round(float(ltp), 2),
                "snap": row_snap or {}
            }
        else:
            items[sym]["sig"] = sig
            if row_snap:
                items[sym]["snap"] = row_snap
        save_flow_log()

load_flow_log()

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
    with open(CONFIG_FILE, "w") as f:
        json.dump(cfg, f, indent=2)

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
                    access_token=tok, log_path="", litemode=True, write_to_file=False,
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
    cfg = load_config()
    with LOCK:
        time.sleep(max(0, 1.25 - (time.time() - LAST[0])))
        LAST[0] = time.time()
    r = requests.get(
        BASE + path, params=params, timeout=14,
        headers={"Authorization": f"{cfg['app_id']}:{cfg['access_token']}", "User-Agent": UA}
    ).json()
    if r.get("s") != "ok":
        raise Exception(str(r.get("message") or r)[:150])
    return r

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

def act(o):
    add, up = o.get("oich", 0) > 0, o.get("ltpch", 0) > 0
    return ("Buying" if up else "Writing") if add else ("Covering" if up else "Exit")

# ---------- 1A. 9:30-10:00 AM INTRADAY ML SNIPER (UNTOUCHED) ----------
def train_intraday_ml():
    try:
        if HistGradientBoostingClassifier is None:
            raise Exception("scikit-learn not installed")
        syms = sorted(fno())
        by_day = defaultdict(list)
        prev_ctx = {}
        td = today()
        for n, s in enumerate(syms):
            INTRA_ML["msg"] = f"9:30 ML: Reading 35D 15m history {n+1}/{len(syms)} ({s})"
            try:
                raw = candles(f"NSE:{s}-EQ", 35, res="15")
                if len(raw) < 120:
                    continue
                days_map = defaultdict(list)
                for bar in raw:
                    d_str = datetime.fromtimestamp(bar[0], IST).strftime("%Y-%m-%d")
                    days_map[d_str].append(bar)
                d_keys = sorted(days_map.keys())
                comp_days = [d for d in d_keys if d != td and len(days_map[d]) >= 4]
                if len(comp_days) >= 6:
                    last_d = days_map[comp_days[-1]]
                    pdh = max(x[2] for x in last_d)
                    pdl = min(x[3] for x in last_d)
                    pdc = float(last_d[-1][4])
                    prev_rng = max(pdh - pdl, pdc * 0.002)
                    rngs = [max(x[2] for x in days_map[dk]) - min(x[3] for x in days_map[dk]) for dk in comp_days[-10:]]
                    v30s = [sum(x[5] for x in days_map[dk][:2]) for dk in comp_days[-10:]]
                    prev_ctx[s] = {
                        "pdh": pdh, "pdl": pdl, "pdc": pdc, "prev_rng": prev_rng,
                        "avg_rng": max(float(np.mean(rngs)), pdc * 0.002),
                        "avg_v30": max(float(np.mean(v30s)), 1.0)
                    }
                for idx_d in range(10, len(comp_days)):
                    dk = comp_days[idx_d]
                    bars = days_map[dk]
                    if len(bars) < 6:
                        continue
                    prev_bars = days_map[comp_days[idx_d - 1]]
                    pdh = max(x[2] for x in prev_bars)
                    pdl = min(x[3] for x in prev_bars)
                    pdc = float(prev_bars[-1][4])
                    prev_rng = max(pdh - pdl, pdc * 0.002)
                    avg_rng = max(float(np.mean([
                        max(x[2] for x in days_map[comp_days[j]]) - min(x[3] for x in days_map[comp_days[j]])
                        for j in range(idx_d - 10, idx_d)
                    ])), pdc * 0.002)
                    avg_v30 = max(float(np.mean([
                        sum(x[5] for x in days_map[comp_days[j]][:2])
                        for j in range(idx_d - 10, idx_d)
                    ])), 1.0)

                    b30 = bars[:2]
                    op = float(b30[0][1])
                    hi30 = max(x[2] for x in b30)
                    lo30 = min(x[3] for x in b30)
                    cl30 = float(b30[-1][4])
                    v30 = float(sum(x[5] for x in b30))
                    rng30 = max(hi30 - lo30, op * 0.001)
                    vwap30 = sum(((x[2]+x[3]+x[4])/3.0)*max(x[5],1) for x in b30) / max(sum(max(x[5],1) for x in b30), 1)

                    f = [
                        (op - pdc) / max(pdc, 1.0),
                        (cl30 - op) / max(op, 1.0),
                        (cl30 - lo30) / rng30,
                        abs(cl30 - op) / rng30,
                        float(cl30 > pdh),
                        float(cl30 < pdl),
                        (cl30 - pdh) / prev_rng,
                        (cl30 - pdl) / prev_rng,
                        math.log((v30 + 1.0) / (avg_v30 + 1.0)),
                        prev_rng / avg_rng,
                        (cl30 - vwap30) / rng30
                    ]
                    rest = bars[2:]
                    up_tgt, up_sl = cl30 * 1.015, min(lo30, vwap30)
                    dn_tgt, dn_sl = cl30 * 0.985, max(hi30, vwap30)
                    y_up = 0
                    for rb in rest:
                        if rb[3] <= up_sl:
                            y_up = 0; break
                        if rb[2] >= up_tgt:
                            y_up = 1; break
                    y_dn = 0
                    for rb in rest:
                        if rb[2] >= dn_sl:
                            y_dn = 0; break
                        if rb[3] <= dn_tgt:
                            y_dn = 1; break
                    by_day[dk].append((f, y_up, y_dn))
            except Exception:
                pass

        d_sorted = sorted(by_day.keys())
        if len(d_sorted) < 12:
            raise Exception("Insufficient 15m history for 9:30 ML")
        tr_days, te_days = d_sorted[:-8], d_sorted[-8:]
        X_tr = np.array([r[0] for d in tr_days for r in by_day[d]], float)
        yu_tr = np.array([r[1] for d in tr_days for r in by_day[d]], int)
        yd_tr = np.array([r[2] for d in tr_days for r in by_day[d]], int)

        INTRA_ML["msg"] = "Training 9:30-10:00 Gradient Boosted Sniper..."
        up_clf = HistGradientBoostingClassifier(max_iter=60, max_depth=4, learning_rate=0.07, min_samples_leaf=20, random_state=42)
        dn_clf = HistGradientBoostingClassifier(max_iter=60, max_depth=4, learning_rate=0.07, min_samples_leaf=20, random_state=42)
        up_clf.fit(X_tr, yu_tr)
        dn_clf.fit(X_tr, yd_tr)

        u_hits, d_hits = [], []
        for d in te_days:
            Xt = np.array([r[0] for r in by_day[d]], float)
            yut = np.array([r[1] for r in by_day[d]], int)
            ydt = np.array([r[2] for r in by_day[d]], int)
            pu = up_clf.predict_proba(Xt)[:, 1]
            pd_ = dn_clf.predict_proba(Xt)[:, 1]
            for j in np.argsort(pu)[-3:]:
                if pu[j] >= 0.45: u_hits.append(yut[j])
            for j in np.argsort(pd_)[-3:]:
                if pd_[j] >= 0.45: d_hits.append(ydt[j])

        INTRA_ML["up_clf"] = up_clf
        INTRA_ML["dn_clf"] = dn_clf
        INTRA_ML["prev_ctx"] = prev_ctx
        INTRA_ML["date"] = today()
        INTRA_ML["up_hr"] = f"Up {100*np.mean(u_hits):.0f}% ({len(u_hits)})" if u_hits else "Up calibrating"
        INTRA_ML["dn_hr"] = f"Fall {100*np.mean(d_hits):.0f}% ({len(d_hits)})" if d_hits else "Fall calibrating"
        INTRA_ML["msg"] = f"9:30 ML Ready ({len(prev_ctx)} stocks) • 8D Backtest (+1.5%): {INTRA_ML['up_hr']} | {INTRA_ML['dn_hr']}"
    except Exception as e:
        INTRA_ML["msg"] = f"9:30 ML Error: {str(e)[:110]}"
    finally:
        INTRA_ML["running"] = False

def score_intraday_ml(sym, op, hi, lo, lp, vol, atp, mins):
    if INTRA_ML["up_clf"] is None or sym not in INTRA_ML["prev_ctx"]:
        return None, None
    ctx = INTRA_ML["prev_ctx"][sym]
    rng = max(hi - lo, op * 0.001)
    vol_30_est = vol * (30.0 / max(min(mins, 30), 1)) if mins < 30 else vol * (30.0 / max(mins, 30))
    f = np.array([[
        (op - ctx["pdc"]) / max(ctx["pdc"], 1.0),
        (lp - op) / max(op, 1.0),
        (lp - lo) / rng,
        abs(lp - op) / rng,
        float(lp > ctx["pdh"]),
        float(lp < ctx["pdl"]),
        (lp - ctx["pdh"]) / ctx["prev_rng"],
        (lp - ctx["pdl"]) / ctx["prev_rng"],
        math.log((vol_30_est + 1.0) / (ctx["avg_v30"] + 1.0)),
        ctx["prev_rng"] / ctx["avg_rng"],
        (lp - atp) / rng
    ]], float)
    pu = float(INTRA_ML["up_clf"].predict_proba(f)[0, 1])
    pd_ = float(INTRA_ML["dn_clf"].predict_proba(f)[0, 1])
    return round(pu * 100, 1), round(pd_ * 100, 1)

# ---------- 1B. INTRADAY 10-POINT FLOW (UNTOUCHED) ----------
def path_stats(s, h, above):
    n, a = PATH.get((today(), s), (0, 0))
    n, a = n + 1, a + above
    PATH[(today(), s)] = (n, a)
    px = [x[1] for x in h]
    path = sum(abs(y - x) for x, y in zip(px, px[1:]))
    return {"vwap_frac": a / n, "er": (px[-1] - px[0]) / path if len(px) >= 6 and path else 0}

def is_weekly_aligned(sym, d):
    w = WEEKLY_MAP.get(sym)
    if not w:
        return False
    if d == 1:
        return w["trend"] == "BULLISH" and (w["zone"] == "DISCOUNT" or w["wave"] == "RUN")
    return w["trend"] == "BEARISH" and (w["zone"] == "PREMIUM" or w["wave"] == "RUN")

def merged(r):
    res = dict(r)
    c = CONF.get(r["sym"])
    if c and time.time() - c["ts"] <= 360:
        v = dict(c["view"])
        d = res.get("ml_dir") or (1 if res["score"] >= 50 else -1)
        if res.get("ml_prob") and res["ml_prob"] >= 55 and (v.get("checks") or 0) >= 6:
            if is_weekly_aligned(res["sym"], d):
                v["sig"] = "⭐ A+ SNIPER " + ("UP" if d == 1 else "FALL")
            else:
                v["sig"] = "ML + FLOW SNIPER " + ("UP" if d == 1 else "FALL")
        else:
            v["sig"] = v["sig"] or res["sig"]
        res.update(v)
    logged = FLOW_LOG["items"].get(r["sym"])
    if logged:
        res["sig"] = res["sig"] or logged["sig"]
        res["sig_at"] = logged["sig_at"]
        res["sig_ltp"] = logged["sig_ltp"]
        if logged["sig_ltp"] > 0 and res.get("ltp"):
            res["sig_move"] = round(((res["ltp"] - logged["sig_ltp"]) / logged["sig_ltp"]) * 100, 2)
    return res

def fut_oi(s):
    d = next(iter(api("/data/depth", symbol=fno()[s], ohlcv_flag=1)["d"].values()))
    oi, prev = float(d.get("oi") or 0), float(d.get("pdoi") or 0)
    h, ts = OIH[(today(), s)], time.time()
    if h and h[-1][1] and abs(oi / h[-1][1] - 1) >= 0.01:
        HOT[s] = ts
    h.append((ts, oi))
    old = [x for x in h if ts - 1500 <= x[0] <= ts - 840 and x[1]]
    return ((oi / prev - 1) * 100 if prev else 0), ((oi / old[-1][1] - 1) * 100 if old else None)

def opt_bias(s):
    d = api("/data/options-chain-v3", symbol=f"NSE:{s}-EQ", strikecount=5, timestamp="")["data"]
    num = den = 0
    for o in d["optionsChain"]:
        if o.get("option_type") in ("CE", "PE"):
            size = abs(o.get("oich", 0))
            num += WEIGHT[act(o)] * size * (1 if o["option_type"] == "CE" else -1)
            den += size
    return num / den if den else 0

def base15(s):
    t = now()
    c = BASE15.get((today(), s))
    if not c or (c[0] is None and t.strftime("%H:%M") > "09:30"):
        raw = api(
            "/data/history", symbol=f"NSE:{s}-EQ", resolution="15", date_format="1", cont_flag="1",
            range_from=(t - timedelta(days=20)).strftime("%Y-%m-%d"), range_to=today()
        ).get("candles", [])
        orng, days = None, defaultdict(list)
        for ts, o, h, l, cl, v in raw:
            d = datetime.fromtimestamp(ts, IST)
            m = d.hour * 60 + d.minute - 555
            if d.strftime("%Y-%m-%d") != today():
                days[d.date()].append((m, v))
            elif m == 0 and t.strftime("%H:%M") > "09:30":
                orng = (h, l)
        c = BASE15[(today(), s)] = (orng, list(days.values())[-10:])
    mins = clamp(t.hour * 60 + t.minute - 555, 1, 375)
    vols = [sum(v * clamp((mins - m) / 15, 0, 1) for m, v in day) for day in c[1]]
    return c[0], (sum(vols) / len(vols) if vols else 0)

def evaluate(r, rows):
    s, lp = r["sym"], r["ltp"]
    d = 1 if r["score"] >= 50 else -1
    word = "RISE" if d == 1 else "FALL"
    oi, oi15 = fut_oi(s)
    bias = opt_bias(s)
    orng, avg = base15(s)
    rvol = r["vol"] / avg if avg else 0
    peers = [d * x["chg"] > 0 for x in rows if x["sym"] != s and s in SECTOR and SECTOR.get(x["sym"]) == SECTOR[s]]
    held = d * (lp - r["atp"]) > 0 and (r["vwap_frac"] >= 0.85 if d == 1 else r["vwap_frac"] <= 0.15)
    checks = {
        "VWAP": held,
        "ORB": bool(orng) and (lp > orng[0] if d == 1 else lp < orng[1]),
        "Straight": d * r["er"] >= 0.4,
        "Drive": d * r["eff"] >= 0.55,
        "vs Nifty": d * r["rs"] >= 0.5,
        "Volume": rvol >= 1.3,
        "Sector": len(peers) >= 3 and sum(peers) / len(peers) >= 0.7,
        "Fresh OI": d * r["chg"] > 0 and 0.5 <= oi <= 25.0,
        "OI 15m": oi15 is not None and oi15 >= 0.3,
        "Options": d * bias >= 0.15,
    }
    n, sig = sum(checks.values()), r["sig"]
    if r.get("ml_prob") and r["ml_prob"] >= 55 and n >= 6:
        if is_weekly_aligned(s, d):
            sig = "⭐ A+ SNIPER " + ("UP" if r.get("ml_dir") == 1 else "FALL")
        else:
            sig = "ML + FLOW SNIPER " + ("UP" if r.get("ml_dir") == 1 else "FALL")
        SINCE.setdefault((today(), s, d), now().strftime("%H:%M"))
    elif all(checks[k] for k in ("VWAP", "ORB", "Fresh OI", "Options")) and n >= 7:
        sig = "ONE-WAY " + ("UP" if d == 1 else "FALL")
        SINCE.setdefault((today(), s, d), now().strftime("%H:%M"))
    elif d * r["chg"] > 0 and -25.0 <= oi <= -0.5 and n >= 4:
        sig = "SHORT COVERING RISE" if d == 1 else "LONG UNWINDING FALL"
    elif not sig and held and n >= 5:
        sig = "BUILDING " + word
    for side in (1, -1):
        if (today(), s, side) in SINCE and side * (lp - r["atp"]) < 0:
            sig = "ONE-WAY BROKEN"
    view = {
        "sig": sig, "checks": n, "oi": round(oi, 2),
        "oi15": None if oi15 is None else round(oi15, 2),
        "opt": round(bias * 100), "rvol": round(rvol, 1),
        "since": SINCE.get((today(), s, d), ""),
        "why": ", ".join(k for k, ok in checks.items() if ok)
    }
    CONF[s] = {"ts": time.time(), "view": view}
    if sig:
        record_flow_signal(s, sig, lp, {**r, **view})

def confirm(rows):
    def rank(r):
        s = r["sym"]
        flagged = (today(), s, 1) in SINCE or (today(), s, -1) in SINCE
        ml_hot = (r.get("ml_prob") or 0) >= 55
        return (flagged, ml_hot, time.time() - HOT.get(s, 0) < 900, bool(r["sig"]), abs(r["score"] - 50))
    picks = []
    for side in (True, False):
        picks += sorted((r for r in rows if (r["score"] >= 50) == side), key=rank, reverse=True)[:5]
    for r in picks:
        try:
            evaluate(r, rows)
            S["flow"] = [merged(x) for x in rows]
        except Exception as e:
            S["err"] = f"{r['sym']}: {e}"
    done = {r["sym"] for r in picks}
    rest = sorted(r["sym"] for r in rows if r["sym"] not in done)
    for k in range(min(6, len(rest))):
        try:
            fut_oi(rest[(ROT[0] + k) % len(rest)])
        except Exception:
            pass
    ROT[0] += 6

def scan():
    maybe_reset_flow_log()
    syms = sorted(fno())
    names = ["NSE:NIFTY50-INDEX"] + [f"NSE:{s}-EQ" for s in syms]
    q = {}
    for i in range(0, len(names), 50):
        for it in api("/data/quotes", symbols=",".join(names[i:i+50]))["d"]:
            q[it["n"]] = it.get("v", {})
    nifty = float(q.get("NSE:NIFTY50-INDEX", {}).get("chp", 0) or 0)
    S["nifty"] = round(nifty, 2)
    t, ts = now(), time.time()
    mins = clamp((t.hour * 60 + t.minute) - 555, 1, 375)
    out = []
    for s in syms:
        v = q.get(f"NSE:{s}-EQ", {})
        lp = float(v.get("lp", 0) or 0)
        if lp <= 0:
            continue
        op, hi, lo, atp = [float(v.get(k) or lp) for k in ("open_price", "high_price", "low_price", "atp")]
        vol, chg = float(v.get("volume", 0) or 0), float(v.get("chp", 0) or 0)
        LIVE_OHLC[s] = (op, hi, lo, lp, vol, chg)
        h = TICKS[s]
        if h and time.strftime("%j", time.localtime(h[-1][0])) != time.strftime("%j"):
            h.clear()
        if not h or ts - h[-1][0] >= 40:
            h.append((ts, lp, vol, lp > atp))
        if t.strftime("%H:%M") <= "09:30":
            OR[(today(), s)] = (hi, lo)
        orng = OR.get((today(), s))
        old = next((x for x in h if x[0] >= ts - 330), None)
        v5 = surge = 0.0
        if old and ts - old[0] >= 170:
            v5 = (lp / old[1] - 1) * 100
            surge = ((vol - old[2]) / ((ts - old[0]) / 60)) / max(vol / mins, 1)
        rng = max(hi - lo, lp * 0.001)
        eff, rs = (lp - op) / rng, chg - nifty
        orb = 0 if not orng or t.strftime("%H:%M") <= "09:30" else (1 if lp > orng[0] else -1 if lp < orng[1] else 0)
        raw = (15 * clamp((lp / atp - 1) / 0.006) + 10 * ((lp - lo) / rng - 0.5) * 2 + 10 * clamp(eff)
               + 10 * clamp(rs / 2) + 15 * clamp(v5 / 0.5) + 5 * orb
               + 10 * math.copysign(clamp((surge - 1) / 2, 0, 1), v5))
        score = round(clamp(50 + raw * 50 / 75, 1, 99))
        hold = sum(x[3] for x in h) / max(len(h), 1)

        ml_up, ml_dn = score_intraday_ml(s, op, hi, lo, lp, vol, atp, mins)
        ml_prob, ml_dir = None, 0
        if ml_up is not None and ml_dn is not None:
            if ml_up >= ml_dn:
                ml_prob, ml_dir = ml_up, 1
            else:
                ml_prob, ml_dir = ml_dn, -1

        sig = ""
        if ml_prob is not None and ml_prob >= 55 and (ml_dir * rs >= -0.2):
            sig = "ML EARLY UP" if ml_dir == 1 else "ML EARLY FALL"
        elif score >= 78 and eff > 0.55 and hold >= 0.85:
            sig = "EARLY RISE"
        elif score <= 22 and eff < -0.55 and hold <= 0.15:
            sig = "EARLY FALL"
        elif v5 >= 0.3 and surge >= 1.8 and lp > atp and rs > 0.2 and abs(chg) < 3:
            sig = "EARLY RISE"
        elif v5 <= -0.3 and surge >= 1.8 and lp < atp and rs < -0.2 and abs(chg) < 3:
            sig = "EARLY FALL"

        row_obj = {
            "sym": s, "sector": SECTOR.get(s, "OTHER"), "score": score, "sig": sig,
            "ml_prob": ml_prob, "ml_dir": ml_dir,
            "ltp": round(lp, 2), "chg": round(chg, 2), "v5": round(v5, 2), "surge": round(surge, 1),
            "atp": atp, "vol": vol, "eff": eff, "rs": round(rs, 2), **path_stats(s, h, lp > atp)
        }
        if sig:
            record_flow_signal(s, sig, lp, row_obj)
        out.append(row_obj)
    S["flow"], S["at"], S["err"] = [merged(r) for r in out], t.strftime("%H:%M:%S"), ""
    confirm(out)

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
        arr_sorted = sorted(arr, key=lambda x: x["score"], reverse=True)
        sectors.append({
            "name": k, "count": len(arr), "avg": avg_score, "avg_chg": avg_chg,
            "adv": adv, "dec": dec,
            "top_up": f"{arr_sorted[0]['sym']} ({arr_sorted[0]['score']})",
            "top_dn": f"{arr_sorted[-1]['sym']} ({arr_sorted[-1]['score']})"
        })
    sectors.sort(key=lambda x: x["avg"], reverse=True)
    return sectors

# ---------- 2. OPTION PRESSURE DESK + STRADDLE VWAP + INDEX HEAVYWEIGHTS ----------
def get_heavyweights(u):
    hw_list = HEAVYWEIGHTS.get(u)
    if not hw_list:
        return []
    ckey = (today(), u)
    cached = HW_CACHE.get(ckey)
    sparks = cached["sparks"] if (cached and time.time() - cached["ts"] < 300) else {}
    if not sparks:
        td = today()
        for sym in hw_list:
            try:
                c = api("/data/history", symbol=f"NSE:{sym}-EQ", resolution="15", date_format="1", range_from=td, range_to=td, cont_flag="1").get("candles", [])
                sparks[sym] = [round(float(x[4]), 2) for x in c] if c else []
            except Exception:
                sparks[sym] = []
        HW_CACHE[ckey] = {"ts": time.time(), "sparks": sparks}

    out = []
    try:
        q_syms = ",".join([f"NSE:{s}-EQ" for s in hw_list])
        qr = api("/data/quotes", symbols=q_syms).get("d", [])
        qmap = {it["n"].replace("NSE:", "").replace("-EQ", ""): it.get("v", {}) for it in qr}
        for sym in hw_list:
            v = qmap.get(sym, {})
            lp = float(v.get("lp", 0) or 0)
            op = float(v.get("open_price", lp) or lp)
            chp = round(float(v.get("chp", 0) or 0), 2)
            op_chg = round(((lp - op) / max(op, 1)) * 100, 2) if op > 0 else 0.0
            pts = list(sparks.get(sym, []))
            if lp > 0:
                if not pts:
                    pts = [round(op, 2), round(lp, 2)]
                else:
                    pts.append(round(lp, 2))
            out.append({"sym": sym, "chp": chp, "op_chg": op_chg, "pts": pts})
    except Exception:
        pass
    return out

def get_straddle_series(u, exp, atm, ce_sym, pe_sym, cur_straddle):
    ckey = (today(), u, exp, atm)
    cached = STRADDLE_CACHE.get(ckey)
    if cached and time.time() - cached["ts"] < 180 and cached["pts"]:
        pts = list(cached["pts"])
        if cur_straddle > 0 and pts:
            pts[-1] = {**pts[-1], "p": round(cur_straddle, 2)}
        return pts

    pts = []
    if ce_sym and pe_sym:
        try:
            td = today()
            c_ce = api("/data/history", symbol=ce_sym, resolution="5", date_format="1", range_from=td, range_to=td, cont_flag="1").get("candles", [])
            c_pe = api("/data/history", symbol=pe_sym, resolution="5", date_format="1", range_from=td, range_to=td, cont_flag="1").get("candles", [])
            pe_map = {int(x[0]): x for x in c_pe}
            cum_pv = cum_v = 0.0
            for x in c_ce:
                ts = int(x[0])
                if ts not in pe_map:
                    continue
                y = pe_map[ts]
                p = round(float(x[4]) + float(y[4]), 2)
                tp = ((float(x[2]) + float(x[3]) + float(x[4])) + (float(y[2]) + float(y[3]) + float(y[4]))) / 3.0
                vol = max(float(x[5]) + float(y[5]), 1.0)
                cum_pv += tp * vol
                cum_v += vol
                t_lbl = datetime.fromtimestamp(ts, IST).strftime("%H:%M")
                pts.append({"t": t_lbl, "p": p, "v": round(cum_pv / cum_v, 2)})
        except Exception:
            pts = []

    if len(pts) >= 2:
        STRADDLE_CACHE[ckey] = {"ts": time.time(), "pts": pts}
        return pts

    h = DESK[(today(), u, exp)]
    cum_p = 0.0
    fb = []
    for idx_i, item in enumerate(h):
        cum_p += item[2]
        fb.append({
            "t": datetime.fromtimestamp(item[0], IST).strftime("%H:%M"),
            "p": round(item[2], 2),
            "v": round(cum_p / (idx_i + 1), 2)
        })
    return fb

def desk(u, exp):
    sym = INDEX.get(u, f"NSE:{u}-EQ")
    d = api("/data/options-chain-v3", symbol=sym, strikecount=12, timestamp=exp)["data"]
    under, ch = {}, defaultdict(dict)
    for o in d["optionsChain"]:
        if o.get("option_type") in ("CE", "PE"):
            ch[o["strike_price"]][o["option_type"]] = o
        else:
            under = o
    ks = sorted(k for k in ch if len(ch[k]) == 2)
    spot = under["ltp"]
    i = min(range(len(ks)), key=lambda n: abs(ks[n] - spot))
    atm = ks[i]
    tot = lambda side, f: sum(ch[k][side].get(f, 0) for k in ks)
    ce, pe, cch, pch = tot("CE", "oi"), tot("PE", "oi"), tot("CE", "oich"), tot("PE", "oich")
    num = den = 0
    rows = []
    for k in ks[max(0, i-5):i+6]:
        c, p = ch[k]["CE"], ch[k]["PE"]
        num += WEIGHT[act(c)] * abs(c.get("oich", 0)) - WEIGHT[act(p)] * abs(p.get("oich", 0))
        den += abs(c.get("oich", 0)) + abs(p.get("oich", 0))
        rows.append([k, c.get("oich", 0), act(c), p.get("oich", 0) - c.get("oich", 0), act(p), p.get("oich", 0)])
    diff = pch - cch
    score = (0.6 * num / max(den, 1) + 0.25 * clamp(diff / max(abs(cch) + abs(pch), 1))
             + 0.15 * clamp(under.get("ltpchp", 0) / 0.6))
    straddle = round(ch[atm]["CE"]["ltp"] + ch[atm]["PE"]["ltp"], 2)
    h = DESK[(today(), u, exp)]
    if not h or time.time() - h[-1][0] >= 30:
        h.append((time.time(), diff, straddle))
    def delta(mins, n, cur):
        old = [x for x in h if x[0] <= time.time() - mins * 60]
        return round(cur - old[-1][n], 1) if old else None

    ce_sym = ch[atm]["CE"].get("symbol", "")
    pe_sym = ch[atm]["PE"].get("symbol", "")
    ensure_ws([sym, ce_sym, pe_sym])

    s_pts = get_straddle_series(u, exp, atm, ce_sym, pe_sym, straddle)
    s_vwap = s_pts[-1]["v"] if s_pts else straddle
    s_diff = round(((straddle - s_vwap) / max(s_vwap, 1)) * 100, 2)
    s_state = "BREAKOUT > VWAP" if s_diff >= 1.5 else ("MELTING < VWAP" if s_diff <= -1.5 else "NEAR VWAP")

    cw = max(ks, key=lambda k: ch[k]["CE"].get("oi", 0))
    pw = max(ks, key=lambda k: ch[k]["PE"].get("oi", 0))
    pain = min(ks, key=lambda x: sum(ch[k]["CE"]["oi"] * max(0, x-k) + ch[k]["PE"]["oi"] * max(0, k-x) for k in ks))
    payload = {
        "expiries": d.get("expiryData", [])[:6], "rows": rows, "atm": atm,
        "spot_sym": sym, "ce_sym": ce_sym, "pe_sym": pe_sym,
        "heavy": get_heavyweights(u), "at": now().strftime("%H:%M:%S IST"),
        "verdict": "Bullish pressure" if score > 0.25 else "Bearish pressure" if score < -0.25 else "Range / no edge",
        "score": round(score * 100),
        "straddle_chart": s_pts, "straddle_vwap": s_vwap, "straddle_diff": s_diff, "straddle_state": s_state,
        "stats": {
            "Spot": spot, "Future": under.get("fp"), "VIX": d.get("indiavixData", {}).get("ltp"),
            "PCR": round(pe / max(ce, 1), 2), "CE OI chg": cch, "PE OI chg": pch,
            "PE-CE diff": diff, "Diff 5m": delta(5, 1, diff), "Diff 15m": delta(15, 1, diff),
            "Straddle": straddle, "Straddle VWAP": s_vwap,
            "Call wall": cw, "Put wall": pw, "Max pain": pain
        },
        "plan": f"Above {cw}: call writers under stress (up move can speed up). Below {pw}: fall can speed up. Between them: expect chop toward {pain}."
    }
    DESK_CACHE[(today(), u, exp)] = {"ts": time.time(), "data": payload}
    return payload

def record_all_indices():
    for idx_name in ("NIFTY", "BANKNIFTY", "FINNIFTY", "SENSEX"):
        try:
            desk(idx_name, "")
        except Exception:
            pass

# ---------- 3. ML NEXT DAY RADAR (1:2 PURE TARGET-VS-SL + META-GATE + 3-MODEL ENSEMBLE) ----------
def features(c):
    a = np.array(c, float)
    if len(a) < 65:
        return []
    ts, o, h, l, cl, v = a[:, :6].T
    tr = np.maximum(h[1:], cl[:-1]) - np.minimum(l[1:], cl[:-1])
    ema = [cl[0]]
    for x in cl[1:]:
        ema.append(ema[-1] + (x - ema[-1]) * 2 / 21)
    out = []
    for i in range(60, len(cl)):
        atr = float(tr[i-14:i].mean()) or 1.0
        atr5 = float(tr[i-5:i].mean()) or atr
        atr20 = float(tr[i-20:i].mean()) or atr
        r = float(h[i] - l[i]) or 0.05
        clv = (2.0 * cl[i] - h[i] - l[i]) / r
        rv = math.log((v[i] + 1.0) / (float(v[i-20:i].mean()) + 1.0))
        sma50 = float(cl[i-50:i].mean())
        lo5, hi5 = float(l[i-5:i].min()), float(h[i-5:i].max())
        lo20, hi20 = float(l[i-20:i].min()), float(h[i-20:i].max())
        lo60, hi60 = float(l[i-60:i].min()), float(h[i-60:i].max())
        pos60 = (cl[i] - lo60) / max(hi60 - lo60, 0.05)

        bull_ok = (cl[i] >= ema[i] or (cl[i] > cl[i-5] and clv > 0.15)) and (clv > -0.15)
        bear_ok = (cl[i] <= ema[i] or (cl[i] < cl[i-5] and clv < -0.15)) and (clv < 0.15)
        above_ema = float(cl[i] > ema[i])

        f = [
            (cl[i] - cl[i-1]) / atr, (cl[i] - cl[i-5]) / atr, (cl[i] - cl[i-20]) / atr,
            clv, rv, r / atr, float(r <= (h[i-6:i+1] - l[i-6:i+1]).min()),
            (cl[i] - hi20) / atr, (cl[i] - lo20) / atr,
            (cl[i] - ema[i]) / atr, (cl[i] - sma50) / atr, (ema[i] - sma50) / atr,
            atr5 / max(atr20, 0.05), pos60,
            float(l[i] < lo5 < cl[i]), float(h[i] > hi5 > cl[i]), clv * rv
        ]

        y_ret = cl[i+1] / cl[i] - 1.0 if i + 1 < len(cl) else np.nan
        tb_up = tb_dn = np.nan
        u_days = d_days = np.nan
        max_k = min(25, len(cl) - 1 - i)
        if max_k >= 1:
            u_tgt, u_sl = cl[i] + 2.0 * atr, cl[i] - 1.0 * atr
            d_tgt, d_sl = cl[i] - 2.0 * atr, cl[i] + 1.0 * atr
            for k in range(1, max_k + 1):
                if l[i+k] <= u_sl:
                    tb_up, u_days = 0.0, float(k); break
                if h[i+k] >= u_tgt:
                    tb_up, u_days = 1.0, float(k); break
            for k in range(1, max_k + 1):
                if h[i+k] >= d_sl:
                    tb_dn, d_days = 0.0, float(k); break
                if l[i+k] <= d_tgt:
                    tb_dn, d_days = 1.0, float(k); break

        out.append((int(ts[i]), f, y_ret, tb_up, tb_dn, u_days, d_days, bull_ok, bear_ok, above_ema, h[i], l[i], cl[i], atr))
    return out

def radar_job():
    try:
        fut, days, cut = fno(), defaultdict(list), now().strftime("%H:%M") < "15:30"
        for n, s in enumerate(sorted(fut)):
            RADAR["msg"] = f"Reading 365D history: {n+1}/{len(fut)} ({s})"
            try:
                c = get_daily_cached(s)
                if cut and c and datetime.fromtimestamp(c[-1][0], IST).strftime("%Y-%m-%d") == today():
                    c = c[:-1]
                if len(c) >= 65:
                    for row in features(c):
                        days[row[0]].append((s,) + row[1:])
            except Exception:
                pass
        RADAR["msg"] = "1:2 Pure Target-vs-SL ML: Building RS + Breadth Features..."
        data = {}
        for d in sorted(days):
            if len(days[d]) < 50:
                continue
            raw_rows = days[d]
            X = np.array([r[1] for r in raw_rows], float)
            X[:, :3] -= np.median(X[:, :3], axis=0)
            breadth = float(np.mean([r[9] for r in raw_rows]))
            X = np.c_[X, np.full(len(X), breadth)]
            yr = np.array([r[2] for r in raw_rows], float)
            med_yr = float(np.nanmedian(yr)) if not np.isnan(yr).all() else 0.0
            tbu = np.array([r[3] for r in raw_rows], float)
            tbd = np.array([r[4] for r in raw_rows], float)
            udays = np.array([r[5] for r in raw_rows], float)
            ddays = np.array([r[6] for r in raw_rows], float)
            bok = np.array([r[7] for r in raw_rows], bool)
            sok = np.array([r[8] for r in raw_rows], bool)
            data[d] = (X, yr - med_yr, tbu, tbd, udays, ddays, bok, sok, raw_rows)

        keys = sorted(data)
        lab = [d for d in keys[:-1] if np.sum(~np.isnan(data[d][2])) >= 25 and np.sum(~np.isnan(data[d][3])) >= 25]
        if len(lab) < 55:
            raise Exception("Insufficient resolved 1:2 history for Next Day ML")
        test_n = min(40, max(20, len(lab) // 3))
        purge = 10 if len(lab) > test_n + 25 else 3
        train, test = lab[:-(test_n + purge)], lab[-test_n:]

        def gather(d_list, lbl_i, gate_i):
            Xs, Ys = [], []
            for d in d_list:
                X, _, tbu, tbd, _, _, bok, sok, _ = data[d]
                y = tbu if lbl_i == 2 else tbd
                g = bok if gate_i == 6 else sok
                m = g & (~np.isnan(y))
                if m.any():
                    Xs.append(X[m]); Ys.append(y[m].astype(int))
            return np.vstack(Xs), np.concatenate(Ys)

        Xu_tr, Yu_tr = gather(train, 2, 6)
        Xd_tr, Yd_tr = gather(train, 3, 7)

        def eval_side(fn, lbl_i, day_i, gate_i, sgn):
            hits, edges, d_list = [], [], []
            for d in test:
                X, yret, tbu, tbd, ud, dd, bok, sok, _ = data[d]
                y = tbu if lbl_i == 2 else tbd
                ds = ud if day_i == 4 else dd
                g = bok if gate_i == 6 else sok
                valid = np.where(g & (~np.isnan(y)))[0]
                if len(valid) == 0:
                    continue
                p = fn(X[valid])
                top_local = np.argsort(p)[-min(5, len(valid)):]
                top_idx = valid[top_local]
                hits += list(y[top_idx] == 1.0)
                edges += [sgn * yret[k] for k in top_idx if not np.isnan(yret[k])]
                d_list += [ds[k] for k in top_idx if not np.isnan(ds[k])]
            hr = float(np.mean(hits)) if hits else 0.0
            ed = float(np.mean(edges)) if edges else 0.0
            avg_d = float(np.mean(d_list)) if d_list else 0.0
            return hr, ed, avg_d, len(hits)

        def fit_fallback_lr(X, Y):
            mu, sd = X.mean(0), X.std(0) + 1e-9
            Z = np.c_[np.ones(len(X)), np.clip((X - mu) / sd, -4, 4)]
            w = np.zeros(Z.shape[1])
            for _ in range(400):
                p = 1 / (1 + np.exp(-Z @ w))
                w -= 0.25 * (Z.T @ (p - Y) / len(Y) + 0.02 * w)
            return lambda M: 1 / (1 + np.exp(-np.c_[np.ones(len(M)), np.clip((M - mu) / sd, -4, 4)] @ w))

        def train_champion(X_tr, Y_tr, lbl_i, day_i, gate_i, sgn):
            cands = []
            if LogisticRegression is not None and StandardScaler is not None:
                sc = StandardScaler()
                Xz = sc.fit_transform(X_tr)
                lr = LogisticRegression(C=0.35, max_iter=300).fit(Xz, Y_tr)
                cands.append(("Logistic", lambda M, m=lr, s=sc: m.predict_proba(s.transform(M))[:, 1]))
            else:
                cands.append(("Logistic", fit_fallback_lr(X_tr, Y_tr)))
            if HistGradientBoostingClassifier is not None:
                gb = HistGradientBoostingClassifier(max_iter=70, max_depth=3, learning_rate=0.05, min_samples_leaf=30, l2_regularization=1.0, random_state=42).fit(X_tr, Y_tr)
                cands.append(("GBoost", lambda M, m=gb: m.predict_proba(M)[:, 1]))
            if ExtraTreesClassifier is not None:
                et = ExtraTreesClassifier(n_estimators=70, max_depth=6, min_samples_leaf=20, random_state=42, n_jobs=1).fit(X_tr, Y_tr)
                cands.append(("ExtraTrees", lambda M, m=et: m.predict_proba(M)[:, 1]))
            if len(cands) >= 3:
                fns = [c[1] for c in cands]
                cands.append(("Ensemble3", lambda M, fs=fns: np.mean([f(M) for f in fs], axis=0)))

            best = None
            for nm, fn in cands:
                hr, ed, ad, cnt = eval_side(fn, lbl_i, day_i, gate_i, sgn)
                if best is None or hr > best[1]:
                    best = (nm, hr, ed, ad, cnt, fn)
            return best

        RADAR["msg"] = "1:2 ML: Benchmarking Logistic vs GBoost vs ExtraTrees vs Ensemble..."
        name_u, hr_u, ed_u, ad_u, cnt_u, fn_u = train_champion(Xu_tr, Yu_tr, 2, 4, 6, 1)
        name_d, hr_d, ed_d, ad_d, cnt_d, fn_d = train_champion(Xd_tr, Yd_tr, 3, 5, 7, -1)

        Xl, _, _, _, _, _, bok_l, sok_l, rows = data[keys[-1]]
        Pu, Pd = fn_u(Xl), fn_d(Xl)
        res = {}
        for name, side, P, P_opp, gate, hr, ed, ad, cnt, cname in (
            ("bull", 1, Pu, Pd, bok_l, hr_u, ed_u, ad_u, cnt_u, name_u),
            ("bear", -1, Pd, Pu, sok_l, hr_d, ed_d, ad_d, cnt_d, name_d)
        ):
            cand_idx = [j for j in range(len(rows)) if gate[j] and P[j] >= P_opp[j]]
            if len(cand_idx) < 5:
                cand_idx = [j for j in range(len(rows)) if gate[j]]
            cand_idx.sort(key=lambda j: P[j], reverse=True)
            picks = []
            for j in cand_idx[:12]:
                s = rows[j][0]
                hi, lo, cl, atr = rows[j][10], rows[j][11], rows[j][12], rows[j][13]
                x = Xl[j]
                RADAR["msg"] = f"Checking Rollover-Safe Futures OI: {s}"
                votes = []
                if side * x[9] > 0 and side * x[10] > 0: votes.append("HTF Trend")
                if side * x[2] > 0.4: votes.append("20D RS")
                if (side == 1 and x[7] > -0.5) or (side == -1 and x[8] < 0.5): votes.append("Breakout")
                if x[6] or x[12] < 0.85: votes.append("Squeeze")
                if x[4] > 0 and side * x[3] > 0.4: votes.append("Volume")
                if x[14 if side == 1 else 15]: votes.append("Sweep")
                oi = None
                try:
                    c = candles(fut[s], 12, oi=True)
                    if len(c) >= 2 and c[-2][6]:
                        raw_oi = round((c[-1][6] / c[-2][6] - 1) * 100, 2)
                        if abs(raw_oi) <= 25.0:
                            oi = raw_oi
                            if oi > 0.5 and side * (c[-1][4] - c[-2][4]) > 0:
                                votes.append("OI Buildup")
                except Exception:
                    pass
                pr = float(P[j])
                tgt = round(cl + 2.0 * atr, 2) if side == 1 else round(cl - 2.0 * atr, 2)
                sl = round(cl - 1.0 * atr, 2) if side == 1 else round(cl + 1.0 * atr, 2)
                picks.append({
                    "sym": s, "prob": round(pr * 100, 1), "votes": ", ".join(votes),
                    "oi": oi, "trigger": round(hi if side == 1 else lo, 2),
                    "tgt": tgt, "sl": sl, "close": round(cl, 2),
                    "rank": pr + 0.012 * len(votes)
                })
            res[name] = sorted(picks, key=lambda r: r["rank"], reverse=True)[:5]
            ev = hr * 2.0 - (1.0 - hr) * 1.0
            badge = "✅ ACTIVE EDGE" if hr >= 0.38 else "⚠️ LOW EDGE (Caution)"
            res[name + "_test"] = (
                f"[{cname} • Pure 1:2 Tgt/SL] {badge} • 40D Hit: {100*hr:.0f}% ({cnt} resolved) • EV: {ev:+.2f}R • Avg {ad:.1f}D"
            )
        res["date"] = datetime.fromtimestamp(keys[-1], IST).strftime("%d %b %Y")
        RADAR["data"], RADAR["msg"] = res, f"Done • Pure 1:2 ML Radar ({now().strftime('%H:%M IST')})"
    except Exception as e:
        RADAR["msg"] = f"Failed: {str(e)[:120]}"
    finally:
        RADAR["running"] = False

# ---------- 4. OPTION REVERSAL SNIPER (PURE 1:2 TARGET-VS-SL META-ML) ----------
def rev_features_from_bars(bars, with_labels=True):
    a = np.array(bars, float)
    if len(a) < 65:
        return []
    ts, o, h, l, cl, v = a[:, :6].T
    tr = np.maximum(h[1:], cl[:-1]) - np.minimum(l[1:], cl[:-1])
    out = []
    end_i = len(cl) - 1 if with_labels else len(cl)
    start_i = 60 if with_labels else len(cl) - 1
    for i in range(start_i, end_i):
        atr = float(tr[i-14:i].mean()) or 1.0
        rng = float(h[i] - l[i]) or 0.05
        clv = (cl[i] - l[i]) / rng
        avg_v = float(v[i-20:i].mean()) + 1.0
        rvol = float(v[i] + 1.0) / avg_v
        sma20 = float(cl[i-20:i].mean())
        sma50 = float(cl[i-50:i].mean())
        lo5, hi5 = float(l[i-5:i].min()), float(h[i-5:i].max())
        lo10, hi10 = float(l[i-10:i].min()), float(h[i-10:i].max())
        lo20, hi20 = float(l[i-20:i].min()), float(h[i-20:i].max())
        lo60, hi60 = float(l[i-60:i].min()), float(h[i-60:i].max())
        eq20 = (hi20 + lo20) * 0.5
        eq60 = (hi60 + lo60) * 0.5
        lw_ratio = (min(o[i], cl[i]) - l[i]) / rng
        uw_ratio = (h[i] - max(o[i], cl[i])) / rng
        bull_sw5 = float(l[i] < lo5 and cl[i] > lo5)
        bull_sw10 = float(l[i] < lo10 and cl[i] > lo10)
        bear_sw5 = float(h[i] > hi5 and cl[i] < hi5)
        bear_sw10 = float(h[i] > hi10 and cl[i] < hi10)
        stretch20 = (cl[i] - sma20) / atr

        w_mom = (cl[i] - cl[i-20]) / atr
        w_trend_soft = (sma20 - sma50) / atr
        w_eq_dist = (cl[i] - eq60) / atr
        w_pos60 = (cl[i] - lo60) / max(hi60 - lo60, 0.05)

        bull_gate = (clv >= 0.55) and (bull_sw5 > 0 or bull_sw10 > 0 or stretch20 <= -0.6 or cl[i] <= eq20)
        bear_gate = (clv <= 0.45) and (bear_sw5 > 0 or bear_sw10 > 0 or stretch20 >= 0.6 or cl[i] >= eq20)

        f = [
            stretch20, (cl[i] - sma50) / atr, (cl[i] - eq20) / atr,
            (cl[i] - cl[i-3]) / atr, (cl[i] - cl[i-5]) / atr, clv,
            math.log(max(rvol, 0.05)), clv * math.log(max(rvol, 0.05)),
            lw_ratio, uw_ratio, rng / atr, bull_sw5, bull_sw10, bear_sw5, bear_sw10,
            float(cl[i] > o[i]), w_mom, w_trend_soft, w_eq_dist, w_pos60
        ]
        yb = ys = None
        bdays = sdays = None
        if with_labels:
            b_tgt, b_sl = cl[i] + 1.6 * atr, cl[i] - 0.8 * atr
            s_tgt, s_sl = cl[i] - 1.6 * atr, cl[i] + 0.8 * atr
            max_k = min(20, len(cl) - 1 - i)
            for k in range(1, max_k + 1):
                if l[i+k] <= b_sl:
                    yb, bdays = 0, k; break
                if h[i+k] >= b_tgt:
                    yb, bdays = 1, k; break
            for k in range(1, max_k + 1):
                if h[i+k] >= s_sl:
                    ys, sdays = 0, k; break
                if l[i+k] <= s_tgt:
                    ys, sdays = 1, k; break
        meta = {
            "atr": round(atr, 2), "clv": round(clv * 100), "rvol": round(rvol, 2),
            "stretch": round(stretch20, 2),
            "bull_sw": bool(bull_sw5 or bull_sw10), "bear_sw": bool(bear_sw5 or bear_sw10),
            "in_disc": cl[i] <= eq20, "in_prem": cl[i] >= eq20,
            "bull_gate": bull_gate, "bear_gate": bear_gate,
            "bdays": bdays, "sdays": sdays,
            "close": round(float(cl[i]), 2), "high": round(float(h[i]), 2), "low": round(float(l[i]), 2)
        }
        out.append((int(ts[i]), f, yb, ys, meta))
    return out

def train_reversal_model():
    if HistGradientBoostingClassifier is None:
        raise Exception("scikit-learn not installed yet")
    syms = sorted(fno())
    by_day_bull, by_day_bear = defaultdict(list), defaultdict(list)
    for n, s in enumerate(syms):
        REV["msg"] = f"Meta-ML Loading 1D history: {n+1}/{len(syms)} ({s})"
        try:
            c = get_daily_cached(s)
            if len(c) >= 70:
                for ts, f, yb, ys, m in rev_features_from_bars(c, with_labels=True):
                    if m["bull_gate"] and yb is not None:
                        by_day_bull[ts].append((f, yb, m["bdays"]))
                    if m["bear_gate"] and ys is not None:
                        by_day_bear[ts].append((f, ys, m["sdays"]))
        except Exception:
            pass

    all_days = sorted(set(by_day_bull.keys()) | set(by_day_bear.keys()))
    if len(all_days) < 60:
        raise Exception("Not enough historical days to train Meta-ML")
    purge = 8 if len(all_days) > 65 else 2
    train_days, test_days = all_days[:-(40 + purge)], all_days[-40:]

    Xb_tr = np.array([r[0] for d in train_days for r in by_day_bull[d]], float)
    yb_tr = np.array([r[1] for d in train_days for r in by_day_bull[d]], int)
    Xs_tr = np.array([r[0] for d in train_days for r in by_day_bear[d]], float)
    ys_tr = np.array([r[1] for d in train_days for r in by_day_bear[d]], int)

    REV["msg"] = "Training Option Reversal Meta-ML (Pure 1:2 Target-vs-SL)..."
    bull_clf = HistGradientBoostingClassifier(max_iter=70, max_depth=4, learning_rate=0.05, min_samples_leaf=25, l2_regularization=1.0, random_state=42)
    bear_clf = HistGradientBoostingClassifier(max_iter=70, max_depth=4, learning_rate=0.05, min_samples_leaf=25, l2_regularization=1.0, random_state=42)
    bull_clf.fit(Xb_tr, yb_tr)
    bear_clf.fit(Xs_tr, ys_tr)

    b_hits, b_ds, s_hits, s_ds = [], [], [], []
    for d in test_days:
        if by_day_bull[d]:
            Xt = np.array([r[0] for r in by_day_bull[d]], float)
            yt = np.array([r[1] for r in by_day_bull[d]], int)
            dt = [r[2] for r in by_day_bull[d]]
            pb = bull_clf.predict_proba(Xt)[:, 1]
            for j in np.argsort(pb)[-2:]:
                if pb[j] >= 0.36:
                    b_hits.append(yt[j]); b_ds.append(dt[j])
        if by_day_bear[d]:
            Xt = np.array([r[0] for r in by_day_bear[d]], float)
            yt = np.array([r[1] for r in by_day_bear[d]], int)
            dt = [r[2] for r in by_day_bear[d]]
            ps = bear_clf.predict_proba(Xt)[:, 1]
            for j in np.argsort(ps)[-2:]:
                if ps[j] >= 0.36:
                    s_hits.append(yt[j]); s_ds.append(dt[j])

    REV_MODEL["date"] = today()
    REV_MODEL["bull_clf"] = bull_clf
    REV_MODEL["bear_clf"] = bear_clf
    if b_hits:
        bhr = float(np.mean(b_hits)); bev = bhr * 2.0 - (1.0 - bhr)
        REV_MODEL["bull_hr"] = f"40D Pure 1:2 Backtest: {100*bhr:.0f}% Hit ({len(b_hits)} resolved) • EV: {bev:+.2f}R • Avg {np.mean(b_ds):.1f}D"
    else:
        REV_MODEL["bull_hr"] = "40D Pure 1:2 Backtest: calibrating"
    if s_hits:
        shr = float(np.mean(s_hits)); sev = shr * 2.0 - (1.0 - shr)
        REV_MODEL["bear_hr"] = f"40D Pure 1:2 Backtest: {100*shr:.0f}% Hit ({len(s_hits)} resolved) • EV: {sev:+.2f}R • Avg {np.mean(s_ds):.1f}D"
    else:
        REV_MODEL["bear_hr"] = "40D Pure 1:2 Backtest: calibrating"

def rev_scan_job(force_retrain=False, lock_eod=False):
    try:
        if force_retrain or REV_MODEL["date"] != today() or REV_MODEL["bull_clf"] is None:
            train_reversal_model()

        t = now()
        hm = t.strftime("%H:%M")
        is_live = is_trading_day(t) and ("09:15" <= hm < "15:30") and (not lock_eod)
        mode_lbl = "LIVE" if is_live else "LOCKED"

        syms = sorted(fno())
        bull_cands, bear_cands = [], []
        Xb_list, mb_list, Xs_list, ms_list = [], [], [], []
        for s in syms:
            c = DAILY_CACHE.get((today(), s))
            if not c or len(c) < 65:
                continue
            bars = list(c)
            if is_live and s in LIVE_OHLC:
                op, hi, lo, lp, vol, _ = LIVE_OHLC[s]
                last_dt = datetime.fromtimestamp(bars[-1][0], IST).strftime("%Y-%m-%d")
                live_bar = [int(time.time()), op, hi, lo, lp, vol]
                if last_dt == today():
                    bars[-1] = live_bar
                else:
                    bars.append(live_bar)
            feat_rows = rev_features_from_bars(bars, with_labels=False)
            if not feat_rows:
                continue
            ts_sig, f, _, _, meta = feat_rows[-1]
            meta["sig_date"] = datetime.fromtimestamp(ts_sig, IST).strftime("%d %b")

            w_info = WEEKLY_MAP.get(s) or analyze_weekly(s, bars)
            w_tag = f"W-{w_info['trend'][:4]} {w_info['wave']}" if w_info else "W-N/A"
            w_dir = (1 if w_info["trend"] == "BULLISH" else -1) * (1 if w_info["wave"] == "RUN" else -1) if w_info else 0
            meta["w_tag"] = w_tag
            meta["w_dir"] = w_dir

            if meta["bull_gate"]:
                Xb_list.append(f); mb_list.append((s, meta))
            if meta["bear_gate"]:
                Xs_list.append(f); ms_list.append((s, meta))

        if Xb_list:
            pb = REV_MODEL["bull_clf"].predict_proba(np.array(Xb_list, float))[:, 1]
            for i, (s, m) in enumerate(mb_list):
                pr = float(pb[i])
                if pr >= 0.34:
                    tags = []
                    if m["bull_sw"]: tags.append("Liq Sweep")
                    if m["clv"] >= 65 and m["rvol"] >= 1.1: tags.append("Absorption")
                    if m["stretch"] <= -1.0: tags.append("Oversold")
                    if m["w_dir"] == 1: tags.append("W-Aligned")
                    bull_cands.append({
                        "sym": s, "sector": SECTOR.get(s, "OTHER"), "prob": round(pr * 100, 1),
                        "w_tag": m["w_tag"], "sig_date": m["sig_date"], "ltp": m["close"],
                        "tgt": round(m["close"] + 1.6 * m["atr"], 2),
                        "sl": round(m["close"] - 0.8 * m["atr"], 2),
                        "rvol": m["rvol"], "clv": m["clv"], "tags": ", ".join(tags) or "Absorption",
                        "oi": None, "oi_tag": "–", "rank": pr + (0.04 if m["w_dir"] == 1 else 0) + 0.02 * len(tags)
                    })

        if Xs_list:
            ps = REV_MODEL["bear_clf"].predict_proba(np.array(Xs_list, float))[:, 1]
            for i, (s, m) in enumerate(ms_list):
                pr = float(ps[i])
                if pr >= 0.34:
                    tags = []
                    if m["bear_sw"]: tags.append("Liq Sweep")
                    if m["clv"] <= 35 and m["rvol"] >= 1.1: tags.append("Distribution")
                    if m["stretch"] >= 1.0: tags.append("Overbought")
                    if m["w_dir"] == -1: tags.append("W-Aligned")
                    bear_cands.append({
                        "sym": s, "sector": SECTOR.get(s, "OTHER"), "prob": round(pr * 100, 1),
                        "w_tag": m["w_tag"], "sig_date": m["sig_date"], "ltp": m["close"],
                        "tgt": round(m["close"] - 1.6 * m["atr"], 2),
                        "sl": round(m["close"] + 0.8 * m["atr"], 2),
                        "rvol": m["rvol"], "clv": m["clv"], "tags": ", ".join(tags) or "Distribution",
                        "oi": None, "oi_tag": "–", "rank": pr + (0.04 if m["w_dir"] == -1 else 0) + 0.02 * len(tags)
                    })

        bull_top = sorted(bull_cands, key=lambda x: x["rank"], reverse=True)[:4]
        bear_top = sorted(bear_cands, key=lambda x: x["rank"], reverse=True)[:4]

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

        REV["bull"] = bull_top
        REV["bear"] = bear_top
        REV["bull_hr"] = REV_MODEL["bull_hr"]
        REV["bear_hr"] = REV_MODEL["bear_hr"]
        REV["mode"] = mode_lbl
        REV["at"] = now().strftime("%H:%M:%S IST")
        REV["msg"] = f"{'⚡ LIVE 1D Forming Candle (Blinking)' if is_live else '🔒 EOD 1D Close LOCKED'} • Pure 1:2 • Updated {REV['at']}"
    except Exception as e:
        REV["msg"] = f"Failed: {str(e)[:120]}"
    finally:
        REV["running"] = False

# ---------- 5. MARKET STRUCTURE (v8.4: AUTO 3H BOS/CHoCH TABLE SCAN + LIVE 15M BLINKING CMP) ----------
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
    if force or not cached or (time.time() - cached["ts"] > 120):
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

        # Prioritize Weekly Discount (Bullish) / Premium (Bearish) Pullbacks for automatic 3H BOS/CHoCH scan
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
    ensure_ws([fsym])
    if fsym in LIVE_TICKS:
        return round(float(LIVE_TICKS[fsym]), 2), True
    if sym in LIVE_OHLC and LIVE_OHLC[sym][3] > 0:
        return round(float(LIVE_OHLC[sym][3]), 2), False
    try:
        q = api("/data/quotes", symbols=fsym).get("d", [])
        if q:
            lp = float(q[0].get("v", {}).get("lp") or 0)
            if lp > 0:
                return round(lp, 2), False
    except Exception:
        pass
    return round(float(fallback_ltp), 2), False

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

# ---------- 6. TAB 4: GMM REGIME ML + 3-MODEL ENSEMBLE SQUEEZE ML ----------
def squeeze_features(bars, with_labels=True):
    a = np.array(bars, float)
    if len(a) < 55:
        return []
    ts, o, h, l, cl, v = a[:, :6].T
    tr = np.maximum(h[1:], cl[:-1]) - np.minimum(l[1:], cl[:-1])
    out = []
    end_i = len(cl) - 3 if with_labels else len(cl)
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
            up_mv = float(h[i+1:i+4].max() - cl[i])
            dn_mv = float(cl[i] - l[i+1:i+4].min())
            y_exp = 1 if max(up_mv, dn_mv) >= 2.0 * atr20 else 0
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
        nc = candles("NSE:NIFTY50-INDEX", 365)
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
        dc = DESK_CACHE.get((td, "NIFTY", ""))
        vix = dc["data"]["stats"].get("VIX") if (dc and dc.get("data")) else None
        s_state = dc["data"].get("straddle_state") if (dc and dc.get("data")) else "N/A"
        flow_rows = S["flow"] or []
        adv = sum(1 for x in flow_rows if x.get("chg", 0) > 0)
        breadth = round(100 * adv / max(len(flow_rows), 1), 1)

        if p_trend >= p_chop and p_trend >= p_vol:
            label = f"TRENDING ({trend_dir}) • {p_trend}%"
            cls = "t-up" if trend_dir == "BULLISH" else "t-fall"
            plan = "GMM favors directional follow-through. Prioritize 9:30 ML Sniper, ORB & Option Buying with trend."
        elif p_chop >= p_vol:
            label = f"CHOP / SELLER • {p_chop}%"
            cls = "t-warn"
            plan = "GMM detects low-efficiency compression. Avoid chasing breakouts; focus on Reversals or stay light."
        else:
            label = f"VOLATILE / REVERSAL • {p_vol}%"
            cls = "t-ml"
            plan = "GMM detects expanded two-sided volatility. Trade Wall rejections & 2-Day Reversal sweeps."

        REGIME["regime"] = {
            "label": label, "cls": cls, "plan": plan,
            "p_trend": p_trend, "p_chop": p_chop, "p_vol": p_vol,
            "er10": cur_er, "vol_ratio": cur_vr, "vix": vix,
            "breadth": f"{breadth}% Adv", "straddle": s_state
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
                if pe[j] >= 0.45:
                    hits.append(yt[j])
        REGIME["sq_hr"] = f"40D Out-of-Sample (≥2x ATR in 3D): {100*np.mean(hits):.0f}% Hit Rate ({len(hits)} top picks)" if hits else "40D Backtest: calibrating"

        squeezes = []
        if live_cands:
            Xl = np.array([x[1] for x in live_cands], float)
            pe_l = ens_exp(Xl)
            pd_l = ens_dir(Xl)
            for i, (s, _, m) in enumerate(live_cands):
                ep = round(float(pe_l[i]) * 100, 1)
                dp = float(pd_l[i])
                bias = "BULL" if dp >= 0.5 else "BEAR"
                b_conf = round((dp if dp >= 0.5 else 1.0 - dp) * 100)
                w = WEEKLY_MAP.get(s)
                squeezes.append({
                    "sym": s, "sector": SECTOR.get(s, "OTHER"),
                    "exp_prob": ep, "bias": bias, "b_conf": b_conf,
                    "comp": m["comp"], "nr7": m["nr7"], "v_dry": m["v_dry"],
                    "w_tag": f"W-{w['trend'][:4]} {w['wave']}" if w else "–",
                    "ltp": m["ltp"], "up_trig": m["up_trig"], "dn_trig": m["dn_trig"]
                })
        squeezes.sort(key=lambda x: x["exp_prob"], reverse=True)
        REGIME["squeezes"] = squeezes[:20]
        REGIME["at"] = now().strftime("%H:%M:%S IST")
        REGIME["msg"] = f"Done • GMM: {label} • {len(squeezes)} squeeze setups scored ({REGIME['at']})"
    except Exception as e:
        REGIME["msg"] = f"Regime ML Failed: {str(e)[:120]}"
    finally:
        REGIME["running"] = False

# ---------- 7. TAB 3: LIVE ORDER FLOW, CONTROL SUMMARY, DIVERGENCE & ICEBERG ----------
def resolve_of_symbol(u):
    fno()
    u = u.strip().upper().replace(" FUT", "")
    if u in S["idx_fut"]:
        return S["idx_fut"][u]
    if u in S["fno"]:
        return S["fno"][u]
    if ":" in u:
        return u
    return f"NSE:{u}-EQ"

def poll_orderflow(u):
    fsym = resolve_of_symbol(u)
    if OF_STATE["fyers_sym"] != fsym:
        OF_STATE.update(
            sym=u, fyers_sym=fsym, net_delta=0, iceberg_cnt=0, abs_cnt=0,
            last_vol=None, last_ltp=None
        )
        OF_STATE["ticks"].clear()
        OF_STATE["alerts"].clear()
        OF_STATE["level_exec"].clear()
        OF_STATE["last_ice_ts"].clear()

    d = next(iter(api("/data/depth", symbol=fsym, ohlcv_flag=1)["d"].values()))
    ltp = round(float(d.get("ltp") or 0), 2)
    vol = int(d.get("v") or 0)
    tbq = int(d.get("totalbuyqty") or 0)
    tsq = int(d.get("totalsellqty") or 0)
    bids = d.get("bids") or []
    asks = d.get("ask") or []

    avg_b = sum(int(x.get("volume", 0)) for x in bids) / max(len(bids), 1)
    avg_a = sum(int(x.get("volume", 0)) for x in asks) / max(len(asks), 1)
    avg_lvl = max((avg_b + avg_a) * 0.5, 50.0)

    bid_rows = [{
        "p": round(float(x.get("price", 0)), 2),
        "v": int(x.get("volume", 0)),
        "o": int(x.get("ord", 0)),
        "wall": int(x.get("volume", 0)) >= avg_b * 1.8 and int(x.get("volume", 0)) >= 200
    } for x in bids[:5]]

    ask_rows = [{
        "p": round(float(x.get("price", 0)), 2),
        "v": int(x.get("volume", 0)),
        "o": int(x.get("ord", 0)),
        "wall": int(x.get("volume", 0)) >= avg_a * 1.8 and int(x.get("volume", 0)) >= 200
    } for x in asks[:5]]

    best_bid = bid_rows[0]["p"] if bid_rows else ltp
    best_ask = ask_rows[0]["p"] if ask_rows else ltp
    spread = round(max(0.0, best_ask - best_bid), 2)
    imb = round(((tbq - tsq) / max(tbq + tsq, 1)) * 100, 1)

    d_vol = 0
    tick_delta = 0
    evt = None
    ts_str = now().strftime("%H:%M:%S")

    if OF_STATE["last_vol"] is not None and vol >= OF_STATE["last_vol"]:
        d_vol = vol - OF_STATE["last_vol"]
        if d_vol > 0:
            if ltp >= best_ask:
                tick_delta = d_vol
            elif ltp <= best_bid:
                tick_delta = -d_vol
            else:
                tick_delta = d_vol if (OF_STATE["last_ltp"] is None or ltp >= OF_STATE["last_ltp"]) else -d_vol
            OF_STATE["net_delta"] += tick_delta

            p_key = round(ltp, 2)
            OF_STATE["level_exec"][p_key] += d_vol
            vis_qty = 0
            for r in bid_rows + ask_rows:
                if abs(r["p"] - p_key) <= 0.1:
                    vis_qty = max(vis_qty, r["v"])
            vis_qty = max(vis_qty, int(avg_lvl * 0.5))

            price_stalled = OF_STATE["last_ltp"] is not None and abs(ltp - OF_STATE["last_ltp"]) <= max(0.15, ltp * 0.0001)
            now_ts = time.time()

            if OF_STATE["level_exec"][p_key] >= max(vis_qty * 2.5, 400) and (now_ts - OF_STATE["last_ice_ts"][p_key] > 20):
                OF_STATE["iceberg_cnt"] += 1
                OF_STATE["last_ice_ts"][p_key] = now_ts
                side_lbl = "Hidden Bid" if tick_delta < 0 else "Hidden Ask"
                evt = {"type": "ICEBERG", "side": "BULL" if tick_delta < 0 else "BEAR", "qty": int(OF_STATE["level_exec"][p_key])}
                OF_STATE["alerts"].appendleft(f"{ts_str} • 💎 ICEBERG @ ₹{p_key} • {int(OF_STATE['level_exec'][p_key]):,} ({side_lbl})")
                OF_STATE["level_exec"][p_key] = 0
            elif price_stalled and d_vol >= max(avg_lvl * 0.9, 250):
                OF_STATE["abs_cnt"] += 1
                side_lbl = "Passive Bids" if tick_delta < 0 else "Passive Asks"
                evt = {"type": "ABS", "side": "BULL" if tick_delta < 0 else "BEAR", "qty": d_vol}
                OF_STATE["alerts"].appendleft(f"{ts_str} • 🟢 ABSORPTION @ ₹{p_key} • {d_vol:,} ({side_lbl})")

    OF_STATE["last_vol"] = vol
    OF_STATE["last_ltp"] = ltp
    OF_STATE["ticks"].append({"t": ts_str, "p": ltp, "d": tick_delta, "cvd": OF_STATE["net_delta"], "evt": evt})

    tks = list(OF_STATE["ticks"])
    ctrl = {"label": "BALANCED / WAITING", "cls": "t-mid", "reason": "Collecting live ticks to measure buyer/seller aggression..."}
    div_msg = ""
    if len(tks) >= 6:
        win = tks[-15:]
        p_chg = win[-1]["p"] - win[0]["p"]
        d_chg = win[-1]["cvd"] - win[0]["cvd"]
        if p_chg > 0 and d_chg > 0 and imb >= -5:
            ctrl = {"label": "🟢 BUYERS IN CONTROL (Initiative)", "cls": "t-up", "reason": "Aggressive buying lifting offers with positive delta & price follow-through."}
        elif p_chg < 0 and d_chg < 0 and imb <= 5:
            ctrl = {"label": "🔴 SELLERS IN CONTROL (Initiative)", "cls": "t-fall", "reason": "Aggressive selling hitting bids with negative delta & downward push."}
        elif p_chg >= 0 and d_chg < -max(avg_lvl, 200):
            ctrl = {"label": "⚡ SELLERS TRAPPED (Bull Absorption)", "cls": "t-up", "reason": "Heavy selling delta failed to push price down — passive buyers absorbing."}
        elif p_chg <= 0 and d_chg > max(avg_lvl, 200):
            ctrl = {"label": "⚠️ BUYERS TRAPPED (Bear Absorption)", "cls": "t-fall", "reason": "Heavy buying delta failed to lift price — passive sellers absorbing."}
        else:
            ctrl = {"label": "⚖️ TWO-SIDED / CHOP", "cls": "t-warn", "reason": "Mixed delta and order-book flow — wait for wall break or absorption."}

        w20 = tks[-20:]
        max_p, min_p = max(x["p"] for x in w20), min(x["p"] for x in w20)
        max_c, min_c = max(x["cvd"] for x in w20), min(x["cvd"] for x in w20)
        c_span = max(max_c - min_c, 1)
        if ltp >= max_p and (max_c - OF_STATE["net_delta"]) > 0.35 * c_span:
            div_msg = "⚠️ BEARISH DELTA DIVERGENCE (Price at High, CVD Lagging — Fake Breakout Risk)"
        elif ltp <= min_p and (OF_STATE["net_delta"] - min_c) > 0.35 * c_span:
            div_msg = "⚡ BULLISH DELTA DIVERGENCE (Price at Low, CVD Rising — Reversal Watch)"

    return {
        "sym": u, "fyers_sym": fsym, "ltp": ltp, "spread": spread, "at": ts_str,
        "net_delta": OF_STATE["net_delta"], "imbalance": imb,
        "tbq": tbq, "tsq": tsq, "control": ctrl, "divergence": div_msg,
        "iceberg_cnt": OF_STATE["iceberg_cnt"], "abs_cnt": OF_STATE["abs_cnt"],
        "bids": bid_rows, "asks": list(reversed(ask_rows)),
        "ticks": tks, "alerts": list(OF_STATE["alerts"])
    }

# ---------- 8. DEEP-THINKING AI MARKET BRIEF (AUTO-DISCOVERY + SAFE FALLBACK) ----------
def build_ai_context():
    td = today()
    flow_rows = [merged(r) for r in S["flow"]] if S["flow"] else []
    sigs = [x for x in flow_rows if x.get("sig")]
    sigs.sort(key=lambda x: (x.get("ml_prob") or 0, abs(x["score"] - 50)), reverse=True)
    top_flow = [{
        "sym": x["sym"], "sec": x["sector"], "score": x["score"], "ml": x.get("ml_prob"),
        "sig": x["sig"], "checks": x.get("checks"), "oi": x.get("oi"), "chg": x["chg"]
    } for x in sigs[:8]]

    sectors = build_sectors(flow_rows)
    sec_ctx = {
        "strong": [{"name": x["name"], "avg": x["avg"], "chg": x["avg_chg"], "adv_dec": f"{x['adv']}/{x['dec']}"} for x in sectors[:3]],
        "weak": [{"name": x["name"], "avg": x["avg"], "chg": x["avg_chg"], "adv_dec": f"{x['adv']}/{x['dec']}"} for x in sectors[-3:]]
    }

    desk_ctx = {}
    for idx_name in ("NIFTY", "BANKNIFTY"):
        dc = DESK_CACHE.get((td, idx_name, ""))
        if dc and dc.get("data"):
            dd = dc["data"]
            st = dd.get("stats", {})
            desk_ctx[idx_name] = {
                "verdict": dd.get("verdict"), "score": dd.get("score"),
                "spot": st.get("Spot"), "pcr": st.get("PCR"), "vix": st.get("VIX"),
                "call_wall": st.get("Call wall"), "put_wall": st.get("Put wall"),
                "max_pain": st.get("Max pain"), "straddle_state": dd.get("straddle_state"),
                "straddle_diff": dd.get("straddle_diff")
            }

    rev_ctx = {
        "mode": REV.get("mode"),
        "bull": [{"sym": x["sym"], "prob": x["prob"], "w": x["w_tag"], "oi": x["oi_tag"]} for x in (REV.get("bull") or [])[:3]],
        "bear": [{"sym": x["sym"], "prob": x["prob"], "w": x["w_tag"], "oi": x["oi_tag"]} for x in (REV.get("bear") or [])[:3]]
    }

    rd = RADAR.get("data") or {}
    radar_ctx = {
        "bull": [{"sym": x["sym"], "prob": x["prob"], "votes": x["votes"]} for x in (rd.get("bull") or [])[:3]],
        "bear": [{"sym": x["sym"], "prob": x["prob"], "votes": x["votes"]} for x in (rd.get("bear") or [])[:3]]
    }

    st_rows = STRUCT.get("rows") or []
    struct_ctx = {
        "h3_turns": [{"sym": x["sym"], "trend": x["trend"], "h3": x["h3_badge"]} for x in st_rows if x.get("h3_turn")][:6],
        "bull_pb_discount": [x["sym"] for x in st_rows if x["trend"] == "BULLISH" and x["wave"] == "PULLBACK" and x["zone"] == "DISCOUNT"][:5],
        "bear_pb_premium": [x["sym"] for x in st_rows if x["trend"] == "BEARISH" and x["wave"] == "PULLBACK" and x["zone"] == "PREMIUM"][:5]
    }

    reg_ctx = {
        "gmm_regime": REGIME.get("regime"),
        "top_squeezes": [{"sym": x["sym"], "exp_prob": x["exp_prob"], "bias": x["bias"]} for x in (REGIME.get("squeezes") or [])[:4]]
    }

    return {
        "timestamp_ist": now().strftime("%d %b %Y %H:%M IST"),
        "nifty_chg_pct": S.get("nifty"),
        "regime_and_squeeze_ml": reg_ctx,
        "option_desk": desk_ctx,
        "sectors": sec_ctx,
        "intraday_ml_flow": top_flow,
        "reversal_radar_2d": rev_ctx,
        "next_day_radar": radar_ctx,
        "weekly_structure": struct_ctx
    }

def discover_gemini_models(api_key):
    candidates = ["gemini-3-flash-preview", "gemini-2.0-flash", "gemini-flash-latest"]
    try:
        r = requests.get(f"https://generativelanguage.googleapis.com/v1beta/models?key={api_key}", timeout=12)
        if r.status_code == 200:
            found = []
            for m in r.json().get("models", []):
                name = m.get("name", "").replace("models/", "")
                methods = m.get("supportedGenerationMethods", [])
                if "generateContent" in methods and "gemini" in name and not any(k in name for k in ("embedding", "aqa", "imagen", "image", "veo", "tts", "audio", "robotics", "computer")):
                    found.append(name)
            found.sort(key=lambda x: ("flash" not in x, "pro" not in x, "3" not in x, "2.5" not in x, "2.0" not in x))
            for fn in found[:6]:
                if fn not in candidates:
                    candidates.append(fn)
    except Exception:
        pass
    return candidates

def ai_brief_job():
    try:
        api_key = os.environ.get("GEMINI_API_KEY", "").strip()
        if not api_key:
            AI_BRIEF["msg"] = "Set GEMINI_API_KEY in Render Environment Variables first!"
            return
        ctx = build_ai_context()
        prompt = (
            "You are an institutional NSE F&O & Index Options Quant Desk Strategist. "
            "First, use Google Search (if available) to check today's latest Indian stock market cues (Gift Nifty, US/Asian cues, RBI/macro/sector catalysts, FII/DII flows). "
            "Then deeply cross-analyze the live 7-tab QuantFlow data below—explicitly spotting CONFLUENCE and CONTRADICTIONS "
            "(e.g., PCR bullish vs Straddle melting below VWAP, or GMM Chop vs Breakout picks).\n\n"
            f"LIVE 7-TAB DATA:\n{json.dumps(ctx)}\n\n"
            "Write a sharp, actionable, no-fluff market brief in clear Indian English with these exact 5 bold headings:\n"
            "**1. Global & News Impact:** (Today's real good/bad catalysts)\n"
            "**2. Nifty & BankNifty Regime & Mood:** (GMM Regime % + exact Call/Put Wall & Straddle VWAP levels)\n"
            "**3. Sector Rotation:** (Strongest vs Weakest sectors & why)\n"
            "**4. Top 2-3 High-Conviction Stocks:** (Best confluence across A+ Sniper, Squeeze ML, Reversal & Weekly/3H Structure)\n"
            "**5. Trap / Risk Warning:** (Specific contradictions or traps to avoid today)\n"
            "Keep it crisp (under 240 words). No disclaimers or generic gyaan."
        )

        body_search = {
            "contents": [{"parts": [{"text": prompt}]}],
            "tools": [{"google_search": {}}],
            "generationConfig": {"temperature": 0.4}
        }
        body_plain = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"temperature": 0.4}
        }

        models_to_try = discover_gemini_models(api_key)
        last_err = ""
        for model_name in models_to_try:
            AI_BRIEF["msg"] = f"Analyzing ({model_name}) across 7 tabs + live news..."
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={api_key}"
            r = requests.post(url, json=body_search, timeout=55)
            mode_lbl = "Live Search"
            if r.status_code in (400, 429):
                r = requests.post(url, json=body_plain, timeout=55)
                mode_lbl = "7-Tab Analysis"
            if r.status_code == 200:
                j = r.json()
                parts = j.get("candidates", [{}])[0].get("content", {}).get("parts", [])
                txt = "\n".join(p.get("text", "") for p in parts if p.get("text") and not p.get("thought")).strip()
                if txt:
                    AI_BRIEF["text"] = txt
                    AI_BRIEF["model"] = model_name
                    AI_BRIEF["at"] = now().strftime("%H:%M:%S IST")
                    AI_BRIEF["msg"] = f"Done • {model_name} ({mode_lbl}) • {AI_BRIEF['at']}"
                    return
            else:
                last_err = f"{model_name}: {r.status_code} {r.text[:100]}"
        AI_BRIEF["msg"] = f"AI Brief Failed: {last_err}"
    except Exception as e:
        AI_BRIEF["msg"] = f"AI Brief Error: {str(e)[:120]}"
    finally:
        AI_BRIEF["running"] = False

# ---------- 9. MASTER AUTO-RECORDER ----------
def master_poller():
    while True:
        try:
            maybe_reset_flow_log()
            t = now()
            hm = t.strftime("%H:%M")
            is_td = is_trading_day(t)
            live = is_td and "09:15" <= hm <= "15:30"

            if connected():
                if is_td and "08:45" <= hm < "09:15" and INTRA_ML["date"] != today() and not INTRA_ML["running"]:
                    INTRA_ML["running"] = True
                    train_intraday_ml()
                if live or (today(), "NIFTY", "") not in DESK_CACHE:
                    record_all_indices()
                if live or not S["flow"]:
                    scan()
                if live and REV_MODEL["date"] == today() and not REV["running"]:
                    REV["running"] = True
                    rev_scan_job(force_retrain=False, lock_eod=False)
                if is_td and hm >= "15:35" and EOD_DONE["date"] != today():
                    EOD_DONE["date"] = today()
                    if not RADAR["running"]:
                        RADAR.update(running=True, msg="Auto EOD: Running Triple-Barrier ML Radar...")
                        radar_job()
                    if not STRUCT["running"]:
                        STRUCT.update(running=True, msg="Auto EOD: Mapping Weekly + 3H Structure...")
                        structure_job()
                    if not REGIME["running"]:
                        REGIME.update(running=True, msg="Auto EOD: Running GMM Regime & Squeeze Ensemble ML...")
                        regime_squeeze_job()
                    if not REV["running"]:
                        REV.update(running=True, msg="Auto EOD: Locking 1D Reversal Signals...")
                        rev_scan_job(force_retrain=False, lock_eod=True)
                    if not INTRA_ML["running"]:
                        INTRA_ML.update(running=True, msg="Auto EOD: Training 9:30 ML for tomorrow...")
                        train_intraday_ml()
        except Exception as e:
            S["err"] = str(e)[:120]
        time.sleep(180)

# ---------- ROUTES ----------
@app.route("/health")
def health():
    return "ok"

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
        threading.Thread(target=record_all_indices, daemon=True).start()
        threading.Thread(target=scan, daemon=True).start()
        return redirect("/")
    return f"<h3>Fyers Token Error: {res}</h3><a href='/'>Go Back</a>"

@app.route("/api/orderflow")
def api_orderflow():
    if not connected():
        return jsonify(error="Fyers Login required")
    u = request.args.get("sym", "NIFTY").strip().upper()
    try:
        return jsonify(poll_orderflow(u))
    except Exception as e:
        return jsonify(error=str(e)[:120])

@app.route("/api/ai_brief", methods=["GET", "POST"])
def api_ai_brief():
    if request.method == "POST":
        if not is_admin():
            return jsonify(error="Admin only"), 403
        if not AI_BRIEF["running"]:
            AI_BRIEF.update(running=True, msg="Starting Deep Analysis across 7 tabs + live news...")
            threading.Thread(target=ai_brief_job, daemon=True).start()
    return jsonify(AI_BRIEF)

@app.route("/api/regime", methods=["GET", "POST"])
def api_regime():
    if request.method == "POST" and connected() and not REGIME["running"]:
        REGIME.update(running=True, msg="Starting GMM Regime + 3-Model Squeeze Ensemble ML...")
        threading.Thread(target=regime_squeeze_job, daemon=True).start()
    return jsonify(REGIME)

@app.route("/api/flow")
def api_flow():
    maybe_reset_flow_log()
    if request.args.get("now") == "1" and connected():
        threading.Thread(target=scan, daemon=True).start()
    rows = [merged(r) for r in S["flow"]] if S["flow"] else []
    if not rows and FLOW_LOG["items"]:
        for sym, info in FLOW_LOG["items"].items():
            snap = dict(info.get("snap") or {})
            snap.setdefault("sym", sym)
            snap.setdefault("sector", SECTOR.get(sym, "OTHER"))
            snap.setdefault("score", 50)
            snap.setdefault("ltp", info.get("sig_ltp", 0))
            snap.setdefault("chg", 0)
            snap.setdefault("v5", 0)
            snap["sig"] = info["sig"]
            snap["sig_at"] = info["sig_at"]
            snap["sig_ltp"] = info["sig_ltp"]
            rows.append(snap)
    return jsonify(
        ok=connected(), rows=rows, sectors=build_sectors(rows),
        at=S["at"], session_date=FLOW_LOG.get("session_date", ""),
        nifty=S["nifty"], err=S["err"],
        ml_msg=INTRA_ML["msg"], ml_running=INTRA_ML["running"]
    )

@app.route("/api/train_intra_ml", methods=["POST"])
def api_train_intra_ml():
    if connected() and not INTRA_ML["running"]:
        INTRA_ML.update(running=True, msg="Starting 9:30-10:00 Intraday ML Training...")
        threading.Thread(target=train_intraday_ml, daemon=True).start()
    return jsonify(running=INTRA_ML["running"], msg=INTRA_ML["msg"])

@app.route("/api/desk")
def api_desk():
    if not connected():
        return jsonify(error="Fyers Login required")
    u = request.args.get("u", "NIFTY").strip().upper()
    exp = request.args.get("exp", "")
    force = request.args.get("force") == "1"
    ckey = (today(), u, exp)
    cached = DESK_CACHE.get(ckey)
    if not force and cached and time.time() - cached["ts"] < 150:
        d = cached["data"]
        ensure_ws([d.get("spot_sym"), d.get("ce_sym"), d.get("pe_sym")])
        return jsonify(d)
    try:
        return jsonify(desk(u, exp))
    except Exception as e:
        if cached:
            return jsonify(cached["data"])
        return jsonify(error=str(e)[:120])

@app.route("/api/desk_ticks")
def api_desk_ticks():
    if not connected():
        return jsonify(ok=False)
    u = request.args.get("u", "NIFTY").strip().upper()
    exp = request.args.get("exp", "")
    cached = DESK_CACHE.get((today(), u, exp))
    if not cached:
        return jsonify(ok=False)
    d = cached["data"]
    spot_sym, ce_sym, pe_sym = d.get("spot_sym"), d.get("ce_sym"), d.get("pe_sym")
    ensure_ws([spot_sym, ce_sym, pe_sym])

    spot = LIVE_TICKS.get(spot_sym, d["stats"].get("Spot"))
    ce_p = LIVE_TICKS.get(ce_sym)
    pe_p = LIVE_TICKS.get(pe_sym)
    straddle = round(ce_p + pe_p, 2) if (ce_p is not None and pe_p is not None) else d["stats"].get("Straddle")
    s_vwap = d.get("straddle_vwap") or straddle or 1
    s_diff = round(((straddle - s_vwap) / max(s_vwap, 1)) * 100, 2) if straddle else 0.0
    s_state = "BREAKOUT > VWAP" if s_diff >= 1.5 else ("MELTING < VWAP" if s_diff <= -1.5 else "NEAR VWAP")
    return jsonify(
        ok=True, ws=WS_STATE["connected"], spot=round(spot, 2) if spot else None,
        straddle=straddle, straddle_vwap=s_vwap, straddle_diff=s_diff, straddle_state=s_state,
        at=now().strftime("%H:%M:%S IST")
    )

@app.route("/api/radar", methods=["GET", "POST"])
def api_radar():
    if request.method == "POST" and connected() and not RADAR["running"]:
        RADAR.update(running=True, msg="Starting Triple-Barrier ML Radar...")
        threading.Thread(target=radar_job, daemon=True).start()
    return jsonify(RADAR)

@app.route("/api/reversals", methods=["GET", "POST"])
def api_reversals():
    if request.method == "POST" and connected() and not REV["running"]:
        retrain = request.args.get("retrain") == "1"
        REV.update(running=True, msg="Starting 2-Day Option Meta-ML Reversal Sniper...")
        threading.Thread(target=rev_scan_job, args=(retrain, False), daemon=True).start()
    return jsonify(REV)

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

threading.Thread(target=master_poller, daemon=True).start()

HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>QuantFlow Master v8.5</title>
<style>
  *{box-sizing:border-box;font-family:system-ui,-apple-system,sans-serif}
  body{margin:0;background:#f4f6f9;color:#111827}
  header{background:#0f172a;color:#fff;padding:10px 14px;display:flex;justify-content:space-between;align-items:center;position:sticky;top:0;z-index:20;gap:8px;flex-wrap:wrap}
  .brand{font-weight:800;font-size:17px}.brand span{color:#38bdf8}
  .badge{font-size:11px;padding:4px 9px;border-radius:99px;font-weight:700}
  .ok{background:#16a34a;color:#fff}.off{background:#dc2626;color:#fff}
  nav{background:#fff;border-bottom:1px solid #e2e8f0;display:flex;gap:6px;padding:8px 10px;position:sticky;top:44px;z-index:15;overflow-x:auto;justify-content:flex-start}
  @media(min-width:1120px){nav{justify-content:center}}
  .tab-btn{border:none;background:#f1f5f9;color:#334155;padding:8px 11px;border-radius:8px;font-weight:700;font-size:12px;cursor:pointer;white-space:nowrap}
  .tab-btn.active{background:#0284c7;color:#fff}
  .wrap{max-width:1180px;margin:0 auto;padding:12px}
  .card{background:#fff;border-radius:12px;padding:14px;box-shadow:0 1px 4px rgba(0,0,0,.07);margin-bottom:12px}
  .view{display:none}.view.active{display:block}
  .controls{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:10px}
  .btn{border:none;padding:7px 11px;border-radius:8px;font-weight:700;font-size:12px;cursor:pointer;background:#e2e8f0;color:#1e293b}
  .btn.active{background:#0f172a;color:#fff}
  .btn.bull.active{background:#16a34a;color:#fff}.btn.bear.active{background:#dc2626;color:#fff}
  .btn.turn.active{background:#7c3aed;color:#fff}
  input[type=text],input[type=password],select{padding:7px 10px;border:1px solid #cbd5e1;border-radius:8px;font-size:13px;background:#fff}
  table{width:100%;border-collapse:collapse;font-size:12px}
  th{text-align:left;padding:8px 7px;background:#f8fafc;color:#475569;font-size:11px;text-transform:uppercase;border-bottom:1px solid #e2e8f0;white-space:nowrap}
  td{padding:8px 7px;border-bottom:1px solid #f1f5f9;white-space:nowrap}
  tr:hover{background:#f8fafc}
  .score-box{display:inline-block;min-width:30px;text-align:center;padding:3px 6px;border-radius:6px;font-weight:800;color:#fff}
  .s-fall{background:#dc2626}.s-weak{background:#f97316}.s-mid{background:#64748b}.s-strong{background:#22c55e}.s-up{background:#15803d}
  .tag{font-size:10px;font-weight:800;padding:3px 7px;border-radius:99px;display:inline-block}
  .t-fall{background:#fee2e2;color:#b91c1c}.t-up{background:#dcfce7;color:#15803d}.t-mid{background:#f1f5f9;color:#475569}.t-warn{background:#fef3c7;color:#92400e}.t-ml{background:#dbeafe;color:#1d4ed8}.t-aplus{background:#7c3aed;color:#fff}
  .blink{animation:pulse 1.4s infinite}
  @keyframes pulse{0%{opacity:1}50%{opacity:.45}100%{opacity:1}}
  @keyframes cmpBlink{0%{opacity:1;transform:scale(1)}50%{opacity:0.25;transform:scale(1.55)}100%{opacity:1;transform:scale(1)}}
  .cmp-halo{animation:cmpBlink 1.1s ease-in-out infinite;transform-box:fill-box;transform-origin:center}
  .pos{color:#15803d;font-weight:700}.neg{color:#dc2626;font-weight:700}
  .sym-link{color:#0f172a;text-decoration:none;font-weight:800}.sym-link:hover{color:#0284c7;text-decoration:underline}
  .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:8px;margin-bottom:12px}
  .stat-box{background:#f8fafc;border:1px solid #e2e8f0;border-radius:10px;padding:10px}
  .stat-lbl{font-size:10.5px;color:#64748b;font-weight:700;text-transform:uppercase}.stat-val{font-size:16px;font-weight:800;margin-top:3px}
  .atm-row{background:#fef9c3 !important;font-weight:800}
  .hw-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(145px,1fr));gap:8px;margin-bottom:12px}
  .hw-card{background:#fff;border:1px solid #e2e8f0;border-radius:10px;padding:8px 10px;display:flex;justify-content:space-between;align-items:center;gap:6px}
  .ai-card{background:linear-gradient(135deg,#0f172a 0%,#1e1b4b 100%);color:#f8fafc;border-radius:12px;padding:14px;margin-bottom:12px;display:none}
  .ai-body{font-size:13px;line-height:1.55;margin-top:10px;white-space:pre-wrap;color:#e2e8f0}
  .ai-body strong{color:#38bdf8}
  .of-split{display:grid;grid-template-columns:1.6fr 1fr;gap:12px}
  @media(max-width:860px){.of-split{grid-template-columns:1fr}}
  .dom-bar{height:14px;border-radius:4px;display:inline-block;vertical-align:middle}
</style>
</head>
<body>
<header>
  <div class="brand">Quant<span>Flow</span> v8.5</div>
  <div style="display:flex;gap:6px;align-items:center;flex-wrap:wrap">
    <button class="btn" style="background:#7c3aed;color:#fff;padding:5px 10px" onclick="toggleAiBrief()">&#129302; AI Brief</button>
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
  <button class="tab-btn active" onclick="switchTab('flow',this)">🔥 Intraday Flow</button>
  <button class="tab-btn" onclick="switchTab('desk',this)">📊 Option Desk</button>
  <button class="tab-btn" onclick="switchTab('of',this)">🌊 Order Flow</button>
  <button class="tab-btn" onclick="switchTab('regime',this)">🧠 Regime &amp; Squeeze ML</button>
  <button class="tab-btn" onclick="switchTab('rev',this)">🔄 Reversal Radar</button>
  <button class="tab-btn" onclick="switchTab('radar',this)">🔮 Next Day ML</button>
  <button class="tab-btn" onclick="switchTab('sector',this)">🧭 Sector Matrix</button>
  <button class="tab-btn" onclick="switchTab('struct',this)">📐 Structure</button>
</nav>

<div class="wrap">
  <!-- DEEP-THINKING AI MARKET BRIEF PANEL -->
  <div id="aiBriefBox" class="ai-card">
    <div style="display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:8px">
      <div>
        <strong style="font-size:15px;color:#fff">&#129504; Deep-Thinking AI Market Brief (7-Tab Confluence + Live News)</strong>
        <div id="aiBriefMsg" style="font-size:11.5px;color:#93c5fd;margin-top:2px">Click 'Run Deep Analysis' to synthesize all tabs + today's news.</div>
      </div>
      <div style="display:flex;gap:6px">
        {% if admin %}<button class="btn" style="background:#0284c7;color:#fff" onclick="runAiBrief()">&#9889; Run Deep Analysis</button>{% endif %}
        <button class="btn" style="background:#334155;color:#fff" onclick="document.getElementById('aiBriefBox').style.display='none'">Close</button>
      </div>
    </div>
    <div id="aiBriefBody" class="ai-body"></div>
  </div>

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

  <!-- TAB 1: INTRADAY 10-POINT FLOW (UNTOUCHED) -->
  <div id="view-flow" class="view active">
    <div class="card">
      <div class="controls">
        <select id="flowFilter" onchange="renderFlow()">
          <option value="sig">Confirmed &amp; Early Signals (All Day Log)</option>
          <option value="ml">⚡ 9:30-10:00 ML Sniper (Top Prob)</option>
          <option value="up">Strongest Up (Score &darr;)</option>
          <option value="dn">Strongest Fall (Score &uarr;)</option>
        </select>
        <select id="flowSec" onchange="renderFlow()"><option value="ALL">All Sectors</option></select>
        <input type="text" id="flowSearch" placeholder="Search stock..." oninput="renderFlow()" style="width:125px">
        <button class="btn" style="background:#0284c7;color:#fff" onclick="fetchFlow(true)">&#8635; Scan Now</button>
        {% if admin %}<button class="btn" style="background:#7c3aed;color:#fff" onclick="trainIntraML()">&#129504; Train 9:30 ML</button>{% endif %}
        <span id="flowMeta" style="font-size:11px;color:#64748b;margin-left:auto">Loading...</span>
      </div>
      <div id="intraMlMsg" style="font-size:11.5px;color:#7c3aed;font-weight:700;margin-bottom:8px">9:30-10:00 ML Sniper: Initializing...</div>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Stock (TV)</th><th>Score</th><th>ML %</th><th>Signal &amp; Trigger Time</th><th>Checks</th><th>Fut OI %</th><th>Opt Bias</th><th>RVOL</th><th>5m %</th><th>LTP / Day%</th></tr></thead>
          <tbody id="flowBody"><tr><td colspan="10" style="text-align:center;padding:20px;color:#64748b">Waiting for live scan...</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- TAB 2: OPTION PRESSURE DESK -->
  <div id="view-desk" class="view">
    <div class="card">
      <div class="controls">
        <button class="btn idx-btn active" onclick="pickIdx('NIFTY',this)">NIFTY</button>
        <button class="btn idx-btn" onclick="pickIdx('BANKNIFTY',this)">BANKNIFTY</button>
        <button class="btn idx-btn" onclick="pickIdx('FINNIFTY',this)">FINNIFTY</button>
        <button class="btn idx-btn" onclick="pickIdx('SENSEX',this)">SENSEX</button>
        <input id="deskSym" type="text" value="NIFTY" style="width:110px;font-weight:700" placeholder="Stock/Index">
        <select id="deskExp" onchange="fetchDesk(true,false)"><option value="">Nearest Expiry</option></select>
        <button class="btn" style="background:#0284c7;color:#fff" onclick="fetchDesk(false,true)">&#8635; Refresh</button>
      </div>
      <div id="deskOut" style="color:#64748b;font-size:13px">Loading auto-recorded Option Pressure Desk...</div>
    </div>
  </div>

  <!-- TAB 3: LIVE ORDER FLOW, CONTROL SUMMARY, DIVERGENCE & ICEBERG -->
  <div id="view-of" class="view">
    <div class="card">
      <div class="controls" style="margin-bottom:4px">
        <button class="btn of-btn active" onclick="pickOf('NIFTY',this)">NIFTY FUT</button>
        <button class="btn of-btn" onclick="pickOf('BANKNIFTY',this)">BANKNIFTY FUT</button>
        <button class="btn of-btn" onclick="pickOf('RELIANCE',this)">RELIANCE</button>
        <button class="btn of-btn" onclick="pickOf('HDFCBANK',this)">HDFCBANK</button>
        <input id="ofSym" type="text" value="NIFTY" style="width:110px;font-weight:700" placeholder="F&O Symbol">
        <button id="ofToggleBtn" class="btn" style="background:#16a34a;color:#fff" onclick="toggleOfLive()">&#9654; Start Live</button>
        <span id="ofMeta" style="font-size:11.5px;color:#64748b;margin-left:auto">Select instrument &amp; click Start Live (Fyers 5-Depth)</span>
      </div>
    </div>
    <div id="ofOut"></div>
  </div>

  <!-- TAB 4: GMM REGIME ML + 3-MODEL ENSEMBLE SQUEEZE ML -->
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

  <!-- TAB 5: 2-DAY OPTION REVERSAL SNIPER -->
  <div id="view-rev" class="view">
    <div class="card">
      <div class="controls" style="margin-bottom:4px">
        <strong style="font-size:15px">🔄 Reversal Radar (Pure 1:2 Target-vs-SL Meta-ML • Hard Absorption)</strong>
        <button class="btn" style="background:#0284c7;color:#fff;margin-left:auto" onclick="runRev(false)">&#9889; Scan 1D Reversals</button>
      </div>
      <div id="revMsg" style="font-size:12px;color:#0284c7;font-weight:700">Live market-e forming 1D candle blink korbe; 3:35 PM close-e LOCK hoye jabe.</div>
    </div>
    <div id="revOut"></div>
  </div>

  <!-- TAB 6: ML NEXT DAY RADAR (TRIPLE-BARRIER) -->
  <div id="view-radar" class="view">
    <div class="card">
      <div class="controls" style="margin-bottom:4px">
        <strong style="font-size:15px">🔮 ML Next Day Radar (Pure 1:2 Target-vs-SL • 3-Model Ensemble)</strong>
        <button class="btn" style="background:#0284c7;color:#fff;margin-left:auto" onclick="runRadar()">Run ML Radar</button>
      </div>
      <div id="radarMsg" style="font-size:12px;color:#0284c7;font-weight:700">Auto-runs at 3:35 PM IST.</div>
    </div>
    <div id="radarOut"></div>
  </div>

  <!-- TAB 7: SECTOR MATRIX -->
  <div id="view-sector" class="view">
    <div class="card">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px">
        <strong style="font-size:14px">🧭 NSE F&O Sector Strength Matrix</strong>
        <span style="font-size:11px;color:#64748b">Click any sector row to filter stocks</span>
      </div>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Sector</th><th>Avg Score</th><th>Avg % Chg</th><th>Adv / Dec</th><th>Strongest Stock</th><th>Weakest Stock</th></tr></thead>
          <tbody id="secBody"><tr><td colspan="6" style="text-align:center;padding:20px;color:#64748b">Loading sectors...</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- TAB 8: MARKET STRUCTURE (v8.4: AUTO 3H BOS/CHoCH FILTER + LIVE 15M BLINKING CMP) -->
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
let FLOW_ROWS = [], SECTORS = [], STRUCT_ROWS = [], DESK_SUB = 'table', STRUCT_TREND = 'BULLISH', H3_TURN_ONLY = false, ACTIVE_TAB = 'flow';
let OF_LIVE = false, OF_TIMER = null;
let OPEN_STRUCT = null, STRUCT_LIVE_TIMER = null;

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

function toggleAiBrief(){
  const box = document.getElementById('aiBriefBox');
  const show = box.style.display !== 'block';
  box.style.display = show ? 'block' : 'none';
  if(show) pollAiBrief();
}

async function runAiBrief(){
  document.getElementById('aiBriefBox').style.display = 'block';
  const r = await fetch('/api/ai_brief', {method:'POST'});
  if(r.status === 403){ document.getElementById('aiBriefMsg').innerText = 'Admin login required to run new AI brief.'; return; }
  pollAiBrief();
}

async function pollAiBrief(){
  const r = await fetch('/api/ai_brief');
  const d = await r.json();
  document.getElementById('aiBriefMsg').innerText = d.msg || '';
  if(d.text){
    const safe = d.text.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/\*\*(.*?)\*\*/g,'<strong>$1</strong>');
    document.getElementById('aiBriefBody').innerHTML = safe;
  }
  if(d.running) setTimeout(pollAiBrief, 3000);
}

function switchTab(t, btn){
  ACTIVE_TAB = t;
  document.querySelectorAll('.tab-btn').forEach(b=>b.classList.remove('active'));
  btn.classList.add('active');
  document.querySelectorAll('.view').forEach(v=>v.classList.remove('active'));
  document.getElementById('view-'+t).classList.add('active');
  if(t === 'desk') fetchDesk(false, false);
  if(t === 'of') fetchOrderFlow();
  if(t === 'regime') pollRegime();
  if(t === 'rev') pollRev();
  if(t === 'radar') pollRadar();
  if(t === 'struct') pollStruct();
}

function pickIdx(sym, btn){
  document.querySelectorAll('.idx-btn').forEach(b=>b.classList.remove('active'));
  if(btn) btn.classList.add('active');
  document.getElementById('deskSym').value = sym;
  fetchDesk(false, false);
}

function pickOf(sym, btn){
  document.querySelectorAll('.of-btn').forEach(b=>b.classList.remove('active'));
  if(btn) btn.classList.add('active');
  document.getElementById('ofSym').value = sym;
  fetchOrderFlow();
}

function toggleOfLive(){
  OF_LIVE = !OF_LIVE;
  const btn = document.getElementById('ofToggleBtn');
  btn.style.background = OF_LIVE ? '#dc2626' : '#16a34a';
  btn.innerText = OF_LIVE ? '⏹ Stop Live' : '▶ Start Live';
  if(OF_LIVE){
    fetchOrderFlow();
    OF_TIMER = setInterval(() => { if(ACTIVE_TAB === 'of' && OF_LIVE) fetchOrderFlow(); }, 2000);
  } else if(OF_TIMER){
    clearInterval(OF_TIMER); OF_TIMER = null;
  }
}

async function fetchOrderFlow(){
  const sym = document.getElementById('ofSym').value.trim().toUpperCase() || 'NIFTY';
  try{
    const r = await fetch(`/api/orderflow?sym=${encodeURIComponent(sym)}`);
    const d = await r.json();
    if(d.error){ document.getElementById('ofMeta').innerText = d.error; return; }
    document.getElementById('ofMeta').innerText = `${d.fyers_sym} • Updated ${d.at} IST`;
    renderOrderFlow(d);
  }catch(e){}
}

function renderOrderFlow(d){
  const maxQ = Math.max(1, ...d.bids.map(x=>x.v), ...d.asks.map(x=>x.v));
  const askHtml = d.asks.map(x => `
    <tr>
      <td class="neg"><strong>${x.p}</strong></td>
      <td>${fmt(x.v)}</td>
      <td style="width:45%"><span class="dom-bar" style="width:${Math.max(6, Math.round(x.v/maxQ*100))}%;background:#ef4444"></span> ${x.wall?'<span class="tag t-fall">WALL</span>':''}</td>
      <td style="color:#64748b">${x.o}</td>
    </tr>`).join('');
  const bidHtml = d.bids.map(x => `
    <tr>
      <td class="pos"><strong>${x.p}</strong></td>
      <td>${fmt(x.v)}</td>
      <td style="width:45%"><span class="dom-bar" style="width:${Math.max(6, Math.round(x.v/maxQ*100))}%;background:#22c55e"></span> ${x.wall?'<span class="tag t-up">WALL</span>':''}</td>
      <td style="color:#64748b">${x.o}</td>
    </tr>`).join('');

  const ticks = d.ticks || [];
  const W = 600, H = 280, P = 38, DH = 44;
  const chartH = H - DH;
  const wallPs = [...d.bids.filter(x=>x.wall).map(x=>x.p), ...d.asks.filter(x=>x.wall).map(x=>x.p)];
  const allP = [...ticks.map(x=>x.p), ...wallPs, d.ltp];
  const mn = Math.min(...allP) - 1, mx = Math.max(...allP) + 1;
  const rng = Math.max(mx - mn, 0.5);
  const X = i => P + (ticks.length > 1 ? (i / (ticks.length - 1)) * (W - 2*P) : (W - 2*P)/2);
  const Y = p => chartH - P - ((p - mn) / rng) * (chartH - 2*P);

  const wallBands = [
    ...d.asks.filter(x=>x.wall).map(x => `<rect x="${P}" y="${(Y(x.p)-5).toFixed(1)}" width="${W-2*P}" height="10" fill="rgba(239,68,68,0.16)"/><text x="${P+4}" y="${(Y(x.p)+3).toFixed(1)}" font-size="9" font-weight="700" fill="#b91c1c">HEAVY ASK WALL: ${fmt(x.v)}</text>`),
    ...d.bids.filter(x=>x.wall).map(x => `<rect x="${P}" y="${(Y(x.p)-5).toFixed(1)}" width="${W-2*P}" height="10" fill="rgba(34,197,94,0.16)"/><text x="${P+4}" y="${(Y(x.p)+3).toFixed(1)}" font-size="9" font-weight="700" fill="#15803d">HEAVY BID WALL: ${fmt(x.v)}</text>`)
  ].join('');

  const pLine = ticks.map((t,i) => `${X(i).toFixed(1)},${Y(t.p).toFixed(1)}`).join(' ');
  const markers = ticks.map((t,i) => {
    if(!t.evt) return '';
    const cx = X(i).toFixed(1), cy = Y(t.p).toFixed(1);
    if(t.evt.type === 'ICEBERG'){
      return `<polygon points="${cx},${cy-7} ${Number(cx)+6},${cy} ${cx},${Number(cy)+7} ${Number(cx)-6},${cy}" fill="#7c3aed"/><text x="${cx}" y="${cy-10}" text-anchor="middle" font-size="9" font-weight="800" fill="#7c3aed">ICEBERG</text>`;
    }
    const col = t.evt.side === 'BULL' ? '#16a34a' : '#dc2626';
    return `<circle cx="${cx}" cy="${cy}" r="6" fill="${col}" fill-opacity="0.35" stroke="${col}" stroke-width="2"/><text x="${cx}" y="${cy-9}" text-anchor="middle" font-size="8.5" font-weight="800" fill="${col}">ABS</text>`;
  }).join('');

  const maxD = Math.max(1, ...ticks.map(t => Math.abs(t.d || 0)));
  const midY = chartH + DH / 2;
  const barW = Math.max(3, Math.floor((W - 2*P) / Math.max(ticks.length, 20)) - 1);
  const deltaBars = ticks.map((t,i) => {
    if(!t.d) return '';
    const bh = Math.max(2, (Math.abs(t.d) / maxD) * (DH/2 - 4));
    const y = t.d > 0 ? midY - bh : midY;
    const col = t.d > 0 ? '#16a34a' : '#dc2626';
    return `<rect x="${(X(i) - barW/2).toFixed(1)}" y="${y.toFixed(1)}" width="${barW}" height="${bh.toFixed(1)}" fill="${col}" rx="1"/>`;
  }).join('');

  const alertsHtml = (d.alerts && d.alerts.length)
    ? d.alerts.map(a => `<div style="font-size:11.5px;padding:4px 0;border-bottom:1px solid #f1f5f9">${a}</div>`).join('')
    : '<div style="font-size:11.5px;color:#64748b">Listening for live Absorption &amp; Iceberg orders...</div>';

  const ctrl = d.control || {label:'WAITING', cls:'t-mid', reason:''};
  const divHtml = d.divergence ? `<div style="margin-top:6px;font-size:12px;font-weight:800;color:#b91c1c;background:#fee2e2;padding:6px 10px;border-radius:8px">${d.divergence}</div>` : '';

  document.getElementById('ofOut').innerHTML = `
    <div class="card" style="padding:11px 14px;border-left:4px solid #0284c7">
      <div style="display:flex;flex-wrap:wrap;align-items:center;gap:8px">
        <span class="tag ${ctrl.cls}" style="font-size:12px;padding:4px 10px">${ctrl.label}</span>
        <span style="font-size:12.5px;color:#334155;font-weight:600">${ctrl.reason}</span>
      </div>
      ${divHtml}
    </div>
    <div class="grid">
      <div class="stat-box"><div class="stat-lbl">LTP (${d.sym})</div><div class="stat-val">&#8377;${fmt(d.ltp)}</div></div>
      <div class="stat-box"><div class="stat-lbl">Net Delta</div><div class="stat-val ${d.net_delta>=0?'pos':'neg'}">${d.net_delta>0?'+':''}${fmt(d.net_delta)}</div></div>
      <div class="stat-box"><div class="stat-lbl">B/A Imbalance</div><div class="stat-val ${d.imbalance>=0?'pos':'neg'}">${d.imbalance>0?'+':''}${d.imbalance}%</div></div>
      <div class="stat-box"><div class="stat-lbl">Icebergs</div><div class="stat-val" style="color:#7c3aed">${d.iceberg_cnt}</div></div>
      <div class="stat-box"><div class="stat-lbl">Absorptions</div><div class="stat-val" style="color:#0284c7">${d.abs_cnt}</div></div>
    </div>
    <div class="of-split">
      <div class="card">
        <div style="font-size:12px;font-weight:700;margin-bottom:6px">LIVE ORDER FLOW, LIQUIDITY WALLS &amp; DELTA BARS</div>
        <svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;background:#ffffff;border:1px solid #e2e8f0;border-radius:10px">
          ${wallBands}
          ${ticks.length >= 2 ? `<polyline fill="none" stroke="#0f172a" stroke-width="2" points="${pLine}"/>` : ''}
          ${markers}
          <line x1="${P}" y1="${chartH}" x2="${W-P}" y2="${chartH}" stroke="#e2e8f0"/>
          <line x1="${P}" y1="${midY}" x2="${W-P}" y2="${midY}" stroke="#cbd5e1" stroke-dasharray="2,2"/>
          ${deltaBars}
          <text x="4" y="${P+4}" font-size="9.5" fill="#64748b">${mx.toFixed(1)}</text>
          <text x="4" y="${chartH-P+4}" font-size="9.5" fill="#64748b">${mn.toFixed(1)}</text>
          <text x="4" y="${midY+3}" font-size="8.5" fill="#64748b">DELTA</text>
        </svg>
      </div>
      <div>
        <div class="card">
          <div style="font-size:12px;font-weight:700;margin-bottom:6px">DEPTH OF MARKET (5-LEVEL DOM)</div>
          <table>
            <thead><tr><th>Price</th><th>Qty</th><th>Liquidity Bar</th><th>Ord</th></tr></thead>
            <tbody>
              ${askHtml}
              <tr style="background:#0f172a;color:#fff;font-weight:800"><td colspan="2">LTP: &#8377;${d.ltp}</td><td colspan="2">Spread: ${d.spread}</td></tr>
              ${bidHtml}
            </tbody>
          </table>
        </div>
        <div class="card">
          <div style="font-size:12px;font-weight:700;margin-bottom:6px">LIVE DETECTED ALERTS</div>
          <div style="max-height:140px;overflow-y:auto">${alertsHtml}</div>
        </div>
      </div>
    </div>`;
}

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

function setDeskSub(sub){
  DESK_SUB = sub;
  const tBox = document.getElementById('deskTableBox');
  const cBox = document.getElementById('deskChartBox');
  const tBtn = document.getElementById('deskSubTbl');
  const cBtn = document.getElementById('deskSubChrt');
  if(!tBox || !cBox) return;
  tBox.style.display = sub === 'table' ? 'block' : 'none';
  cBox.style.display = sub === 'chart' ? 'block' : 'none';
  tBtn.classList.toggle('active', sub === 'table');
  cBtn.classList.toggle('active', sub === 'chart');
}

function jumpSector(sec){
  document.getElementById('flowSec').value = sec;
  document.getElementById('flowFilter').value = 'up';
  switchTab('flow', document.querySelectorAll('.tab-btn')[0]);
  renderFlow();
}

const fmt = n => n == null ? '–' : n.toLocaleString('en-IN');
const scCls = s => s<=22?'s-fall':s<=38?'s-weak':s>=78?'s-up':s>=62?'s-strong':'s-mid';
const sigCls = s => !s?'t-mid':/A\+/.test(s)?'t-aplus':/SNIPER/.test(s)?'t-ml':/BROKEN|COVERING|UNWIND/.test(s)?'t-warn':/UP|RISE/.test(s)?'t-up':'t-fall';

async function runRegime(){
  await fetch('/api/regime', {method:'POST'});
  pollRegime();
}

async function pollRegime(){
  const r = await fetch('/api/regime');
  const d = await r.json();
  document.getElementById('regimeMsg').innerText = d.msg;
  if(d.regime){
    const reg = d.regime;
    const sq = d.squeezes || [];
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
          <div class="stat-box"><div class="stat-lbl">ATM Straddle</div><div class="stat-val" style="font-size:13px">${reg.straddle}</div></div>
        </div>
      </div>
      <div class="card">
        <div style="display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:6px;margin-bottom:8px">
          <h3 style="margin:0;font-size:14.5px">🔥 3-Model Ensemble Squeeze ML (HistGBoost + ExtraTrees + Logistic)</h3>
          <span style="font-size:11.5px;color:#64748b;font-weight:600">${d.sq_hr || ''}</span>
        </div>
        <div style="overflow-x:auto"><table>
          <thead><tr><th>Stock (TV)</th><th>Explode Prob %</th><th>Dir Bias</th><th>ATR Ratio</th><th>NR7</th><th>Weekly</th><th>LTP</th><th>Breakout Up / Down</th></tr></thead>
          <tbody>${sq.length ? sq.map(x => `
            <tr>
              <td><a class="sym-link" href="https://in.tradingview.com/chart/?symbol=NSE%3A${encodeURIComponent(x.sym)}" target="_blank">${x.sym}</a><div style="font-size:10px;color:#64748b">${x.sector}</div></td>
              <td><span class="score-box ${x.exp_prob>=55?'s-up':x.exp_prob>=45?'s-strong':'s-mid'}">${x.exp_prob}%</span></td>
              <td><span class="tag ${x.bias==='BULL'?'t-up':'t-fall'}">${x.bias} ${x.b_conf}%</span></td>
              <td>${x.comp}x</td>
              <td>${x.nr7 ? '<span class="tag t-warn">NR7</span>' : '–'}</td>
              <td style="font-size:10.5px;color:#475569">${x.w_tag}</td>
              <td><strong>&#8377;${x.ltp}</strong></td>
              <td style="font-size:11.5px"><span class="pos">&gt; &#8377;${x.up_trig}</span> / <span class="neg">&lt; &#8377;${x.dn_trig}</span></td>
            </tr>`).join('') : `<tr><td colspan="8" style="text-align:center;padding:16px;color:#64748b">No tight volatility squeezes detected right now.</td></tr>`}
          </tbody>
        </table></div>
      </div>`;
  }
  if(d.running) setTimeout(pollRegime, 4000);
}

async function trainIntraML(){
  const r = await fetch('/api/train_intra_ml', {method:'POST'});
  const d = await r.json();
  document.getElementById('intraMlMsg').innerText = d.msg || d.error || '';
  if(d.running) setTimeout(() => fetchFlow(false), 5000);
}

async function fetchFlow(force){
  const r = await fetch('/api/flow' + (force ? '?now=1' : ''));
  if(r.status === 401){ location.href = '/login'; return; }
  const d = await r.json();
  FLOW_ROWS = d.rows || [];
  SECTORS = d.sectors || [];
  document.getElementById('flowMeta').innerText = d.ok
    ? (d.err ? 'Note: ' + d.err : `Nifty ${d.nifty>0?'+':''}${d.nifty}% • Session ${d.session_date || ''} • Auto ${d.at || '...'} IST`)
    : 'Connect Fyers first';
  if(d.ml_msg) document.getElementById('intraMlMsg').innerText = d.ml_msg;
  if(d.ml_running) setTimeout(() => fetchFlow(false), 5000);
  const sel = document.getElementById('flowSec');
  if(sel.options.length <= 1 && SECTORS.length){
    SECTORS.forEach(s => { const o = document.createElement('option'); o.value = s.name; o.text = s.name; sel.add(o); });
  }
  renderFlow();
  renderSectors();
}

function renderFlow(){
  const f = document.getElementById('flowFilter').value;
  const sec = document.getElementById('flowSec').value;
  const q = document.getElementById('flowSearch').value.trim().toUpperCase();
  let list = FLOW_ROWS.filter(x => (sec === 'ALL' || x.sector === sec) && (!q || x.sym.includes(q)));
  if(f === 'sig'){
    list = list.filter(x => x.sig);
    list.sort((a,b) => (/A\+/.test(b.sig)?1:0) - (/A\+/.test(a.sig)?1:0) || (b.sig_at || '').localeCompare(a.sig_at || '') || (b.ml_prob || 0) - (a.ml_prob || 0));
  } else if(f === 'ml'){
    list = list.filter(x => x.ml_prob != null);
    list.sort((a,b) => (b.ml_prob || 0) - (a.ml_prob || 0));
  } else {
    list.sort((a,b) => f === 'dn' ? a.score - b.score : b.score - a.score);
  }
  const tb = document.getElementById('flowBody');
  if(!list.length){
    tb.innerHTML = `<tr><td colspan="10" style="text-align:center;padding:20px;color:#64748b">No signals yet for this filter (click 'Train 9:30 ML' for ML probabilities).</td></tr>`;
    return;
  }
  tb.innerHTML = list.slice(0, 60).map(x => {
    const moveHtml = (x.sig_move != null && x.sig_move !== 0)
      ? ` <span class="${x.sig_move>=0?'pos':'neg'}">(${x.sig_move>0?'+':''}${x.sig_move}%)</span>` : '';
    const trigHtml = x.sig_at
      ? `<div style="font-size:10px;color:#475569;margin-top:2px">@ <b>${x.sig_at}</b> • &#8377;${x.sig_ltp}${moveHtml}</div>` : '';
    const mlHtml = x.ml_prob != null
      ? `<span class="tag ${x.ml_prob>=55?(x.ml_dir==1?'t-up':'t-fall'):'t-mid'}">${x.ml_dir==1?'&#9650;':'&#9660;'} ${x.ml_prob}%</span>` : '–';
    return `
    <tr>
      <td>
        <a class="sym-link" href="https://in.tradingview.com/chart/?symbol=NSE%3A${encodeURIComponent(x.sym)}" target="_blank">${x.sym}</a>
        <div style="font-size:10px;color:#64748b">${x.sector}</div>
      </td>
      <td><span class="score-box ${scCls(x.score)}">${x.score}</span></td>
      <td>${mlHtml}</td>
      <td>${x.sig ? `<span class="tag ${sigCls(x.sig)}" title="${x.why||''}">${x.sig}</span>${trigHtml}` : '–'}</td>
      <td style="font-weight:700" title="${x.why||''}">${x.checks != null ? x.checks+'/10' : '–'}</td>
      <td class="${(x.oi||0)>=0?'pos':'neg'}">${x.oi != null ? (x.oi>0?'+':'')+x.oi+'%' : '–'}</td>
      <td class="${(x.opt||0)>=0?'pos':'neg'}">${x.opt != null ? x.opt : '–'}</td>
      <td>${x.rvol != null ? x.rvol+'x' : '–'}</td>
      <td class="${x.v5>=0?'pos':'neg'}">${x.v5>0?'+':''}${x.v5}%</td>
      <td><strong>&#8377;${x.ltp}</strong> <span class="${x.chg>=0?'pos':'neg'}" style="font-size:11px">(${x.chg>0?'+':''}${x.chg}%)</span></td>
    </tr>`;
  }).join('');
}

function renderSectors(){
  const tb = document.getElementById('secBody');
  if(!SECTORS.length) return;
  tb.innerHTML = SECTORS.map(sec => `
    <tr style="cursor:pointer" onclick="jumpSector('${sec.name}')">
      <td><strong>${sec.name}</strong> <span style="font-size:10px;color:#64748b">(${sec.count})</span></td>
      <td><span class="score-box ${scCls(sec.avg)}">${sec.avg}</span></td>
      <td class="${sec.avg_chg>=0?'pos':'neg'}">${sec.avg_chg>0?'+':''}${sec.avg_chg}%</td>
      <td><span class="pos">${sec.adv}</span> / <span class="neg">${sec.dec}</span></td>
      <td class="pos" style="font-size:12px">${sec.top_up}</td>
      <td class="neg" style="font-size:12px">${sec.top_dn}</td>
    </tr>`).join('');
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

function buildStraddleSVG(pts, atm, state, diff){
  if(!pts || pts.length < 2){
    return '<div style="text-align:center;padding:24px;color:#64748b;font-size:12px">Live market-e 5-min intraday data aslei ATM Straddle vs VWAP chart ekhane draw hobe...</div>';
  }
  const W = 580, H = 220, P = 40;
  const vals = pts.flatMap(x => [x.p, x.v]);
  const mn = Math.min(...vals) * 0.997, mx = Math.max(...vals) * 1.003;
  const rng = Math.max(mx - mn, 0.5);
  const X = i => P + (i / (pts.length - 1)) * (W - 2*P);
  const Y = v => H - P - ((v - mn) / rng) * (H - 2*P);
  const pLine = pts.map((x,i) => `${X(i).toFixed(1)},${Y(x.p).toFixed(1)}`).join(' ');
  const vLine = pts.map((x,i) => `${X(i).toFixed(1)},${Y(x.v).toFixed(1)}`).join(' ');
  const last = pts[pts.length - 1];
  const isMelt = last.p < last.v;
  const mid = pts[Math.floor(pts.length / 2)].t;
  return `
    <div style="display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:6px;font-size:12px;margin-bottom:8px">
      <span><strong>ATM ${atm}</strong> &nbsp; <b style="color:#0284c7">&#8213; Straddle: &#8377;<span id="liveChartStraddle">${last.p}</span></b> &nbsp; <b style="color:#f97316">- - VWAP: &#8377;${last.v}</b> (<span id="liveChartDiff">${diff>0?'+':''}${diff}%</span>)</span>
      <span class="tag ${isMelt?'t-fall':'t-up'}">${isMelt ? 'MELTING BELOW VWAP (Avoid Buying)' : 'ABOVE VWAP (Momentum Zone)'}</span>
    </div>
    <svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;background:#f8fafc;border:1px solid #e2e8f0;border-radius:10px">
      <line x1="${P}" y1="${P}" x2="${W-P}" y2="${P}" stroke="#e2e8f0" stroke-dasharray="3,3"/>
      <line x1="${P}" y1="${H/2}" x2="${W-P}" y2="${H/2}" stroke="#e2e8f0" stroke-dasharray="3,3"/>
      <line x1="${P}" y1="${H-P}" x2="${W-P}" y2="${H-P}" stroke="#e2e8f0"/>
      <polyline fill="none" stroke="#f97316" stroke-width="2.2" stroke-dasharray="6,4" points="${vLine}"/>
      <polyline fill="none" stroke="#0284c7" stroke-width="2.6" points="${pLine}"/>
      <circle cx="${X(pts.length-1).toFixed(1)}" cy="${Y(last.p).toFixed(1)}" r="4" fill="#0284c7"/>
      <text x="5" y="${P+4}" font-size="10" fill="#64748b">&#8377;${mx.toFixed(0)}</text>
      <text x="5" y="${H/2+4}" font-size="10" fill="#64748b">&#8377;${((mx+mn)/2).toFixed(0)}</text>
      <text x="5" y="${H-P+4}" font-size="10" fill="#64748b">&#8377;${mn.toFixed(0)}</text>
      <text x="${P}" y="${H-10}" font-size="10" fill="#64748b">${pts[0].t}</text>
      <text x="${W/2-14}" y="${H-10}" font-size="10" fill="#64748b">${mid}</text>
      <text x="${W-P-30}" y="${H-10}" font-size="10" fill="#64748b">${last.t}</text>
    </svg>`;
}

async function fetchDesk(userExp, force){
  const u = document.getElementById('deskSym').value.trim().toUpperCase() || 'NIFTY';
  const expSel = document.getElementById('deskExp');
  const exp = userExp ? expSel.value : '';
  document.getElementById('deskOut').innerText = `Loading ${u} Option Pressure Desk...`;
  const r = await fetch(`/api/desk?u=${encodeURIComponent(u)}&exp=${encodeURIComponent(exp)}${force?'&force=1':''}`);
  const d = await r.json();
  if(d.error){ document.getElementById('deskOut').innerText = d.error; return; }
  if(!userExp && d.expiries){
    expSel.innerHTML = '<option value="">Nearest Expiry</option>' + d.expiries.map(e => `<option value="${e.expiry}">${e.date}</option>`).join('');
  }
  const vCls = d.score > 25 ? 'pos' : (d.score < -25 ? 'neg' : '');
  const sBadgeCls = d.straddle_diff <= -1.5 ? 't-fall' : (d.straddle_diff >= 1.5 ? 't-up' : 't-mid');
  const hwHtml = (d.heavy && d.heavy.length) ? `<div class="hw-grid">` + d.heavy.map(h => `
    <div class="hw-card">
      <div>
        <div style="font-weight:800;font-size:11.5px">${h.sym}</div>
        <div style="font-size:10.5px"><span class="${h.chp>=0?'pos':'neg'}">${h.chp>0?'+':''}${h.chp}%</span> <span style="color:#94a3b8">|</span> <span class="${h.op_chg>=0?'pos':'neg'}" title="From Open">Op ${h.op_chg>0?'+':''}${h.op_chg}%</span></div>
      </div>
      ${miniSparkSVG(h.pts, h.op_chg)}
    </div>`).join('') + `</div>` : '';

  const statsHtml = Object.entries(d.stats).map(([k,v]) => {
    const idAttr = k === 'Spot' ? 'id="statSpot"' : (k === 'Straddle' ? 'id="statStraddle"' : '');
    return `<div class="stat-box"><div class="stat-lbl">${k}</div><div class="stat-val" ${idAttr}>${fmt(v)}</div></div>`;
  }).join('');
  const rowsHtml = d.rows.map(r => `
    <tr class="${r[0]==d.atm?'atm-row':''}">
      <td>${r[0]}${r[0]==d.atm?' ATM':''}</td>
      <td class="${r[1]>=0?'neg':'pos'}">${fmt(r[1])}</td>
      <td>${r[2]}</td>
      <td class="${r[3]>=0?'pos':'neg'}">${fmt(r[3])}</td>
      <td>${r[4]}</td>
      <td class="${r[5]>=0?'pos':'neg'}">${fmt(r[5])}</td>
    </tr>`).join('');
  const chartHtml = buildStraddleSVG(d.straddle_chart, d.atm, d.straddle_state, d.straddle_diff);

  document.getElementById('deskOut').innerHTML = `
    <div style="display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin-bottom:4px">
      <h3 class="${vCls}" style="margin:0">${d.verdict} (Score: ${d.score})</h3>
      <span id="liveStraddleBadge" class="tag ${sBadgeCls}">Straddle: ${d.straddle_state} (${d.straddle_diff>0?'+':''}${d.straddle_diff}%)</span>
      <span id="wsBadge" class="tag t-mid" style="margin-left:auto">Auto: ${d.at || ''}</span>
    </div>
    <p style="font-size:12.5px;color:#334155;margin:0 0 10px">${d.plan}</p>
    ${hwHtml}
    <div class="grid">${statsHtml}</div>
    <div class="controls" style="border-top:1px solid #f1f5f9;padding-top:10px;margin-bottom:8px">
      <button id="deskSubTbl" class="btn ${DESK_SUB==='table'?'active':''}" onclick="setDeskSub('table')">Strike-wise Pressure</button>
      <button id="deskSubChrt" class="btn ${DESK_SUB==='chart'?'active':''}" onclick="setDeskSub('chart')">&#128200; Straddle vs VWAP Chart</button>
    </div>
    <div id="deskTableBox" style="overflow-x:auto;display:${DESK_SUB==='table'?'block':'none'}"><table>
      <thead><tr><th>Strike</th><th>CE &Delta; OI</th><th>Call Side</th><th>PE &minus; CE</th><th>Put Side</th><th>PE &Delta; OI</th></tr></thead>
      <tbody>${rowsHtml}</tbody>
    </table></div>
    <div id="deskChartBox" style="display:${DESK_SUB==='chart'?'block':'none'}">${chartHtml}</div>`;
}

async function pollDeskTicks(){
  if(ACTIVE_TAB !== 'desk') return;
  const spotEl = document.getElementById('statSpot');
  if(!spotEl) return;
  const u = document.getElementById('deskSym').value.trim().toUpperCase() || 'NIFTY';
  const exp = document.getElementById('deskExp').value || '';
  try{
    const r = await fetch(`/api/desk_ticks?u=${encodeURIComponent(u)}&exp=${encodeURIComponent(exp)}`);
    const d = await r.json();
    if(!d.ok) return;
    if(d.spot != null) spotEl.innerText = fmt(d.spot);
    const stEl = document.getElementById('statStraddle');
    if(stEl && d.straddle != null) stEl.innerText = fmt(d.straddle);
    const csEl = document.getElementById('liveChartStraddle');
    if(csEl && d.straddle != null) csEl.innerText = d.straddle;
    const cdEl = document.getElementById('liveChartDiff');
    if(cdEl && d.straddle_diff != null) cdEl.innerText = `${d.straddle_diff>0?'+':''}${d.straddle_diff}%`;
    const bEl = document.getElementById('liveStraddleBadge');
    if(bEl && d.straddle_state){
      bEl.className = 'tag ' + (d.straddle_diff <= -1.5 ? 't-fall' : (d.straddle_diff >= 1.5 ? 't-up' : 't-mid'));
      bEl.innerText = `Straddle: ${d.straddle_state} (${d.straddle_diff>0?'+':''}${d.straddle_diff}%)`;
    }
    const wsEl = document.getElementById('wsBadge');
    if(wsEl){
      wsEl.className = 'tag ' + (d.ws ? 't-up' : 't-mid');
      wsEl.innerText = d.ws ? `⚡ WS LIVE • ${d.at}` : `Auto: ${d.at}`;
    }
  }catch(e){}
}

async function runRev(retrain){
  await fetch('/api/reversals' + (retrain ? '?retrain=1' : ''), {method:'POST'});
  pollRev();
}

async function pollRev(){
  const r = await fetch('/api/reversals');
  const d = await r.json();
  document.getElementById('revMsg').innerText = d.msg;
  if(d.mode !== 'IDLE'){
    const statusBadge = d.mode === 'LIVE'
      ? `<span class="tag t-warn blink">&#9889; LIVE (Forming 1D)</span>`
      : `<span class="tag t-up">&#128274; LOCKED (1D Close)</span>`;
    document.getElementById('revOut').innerHTML = [
      ['bull', '🟢 Bottom Reversal (2-Day CE Sniper)', d.bull_hr, d.bull || []],
      ['bear', '🔴 Top Reversal (2-Day PE Sniper)', d.bear_hr, d.bear || []]
    ].map(([k, title, hr, arr]) => `
      <div class="card">
        <div style="display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:6px;margin-bottom:4px">
          <h3 class="${k=='bull'?'pos':'neg'}" style="margin:0">${title}</h3>
          ${statusBadge}
        </div>
        <div style="font-size:11.5px;color:#64748b;margin-bottom:10px">${hr || ''}</div>
        <div style="overflow-x:auto"><table>
          <thead><tr><th>Stock (TV)</th><th>Meta-ML %</th><th>Weekly</th><th>Confluence</th><th>Futures OI</th><th>RVOL / CLV</th><th>LTP</th><th>Target (1.6x) / SL (0.8x) [1:2]</th></tr></thead>
          <tbody>${arr.length ? arr.map(x => `
            <tr>
              <td>
                <a class="sym-link" href="https://in.tradingview.com/chart/?symbol=NSE%3A${encodeURIComponent(x.sym)}" target="_blank">${x.sym}</a>
                <div style="font-size:10px;color:#64748b">${x.sector} • <b style="color:#0284c7">${x.sig_date || ''}</b></div>
              </td>
              <td><span class="score-box ${k=='bull'?'s-up':'s-fall'}">${x.prob}%</span></td>
              <td><span class="tag ${/BULL/.test(x.w_tag)?'t-up':'t-fall'}">${x.w_tag}</span></td>
              <td style="font-size:11px;font-weight:600">${x.tags}</td>
              <td><span class="tag ${/COVERING|UNWIND/.test(x.oi_tag)?'t-warn':/FRESH/.test(x.oi_tag)?'t-up':'t-mid'}">${x.oi_tag}</span> <span style="font-size:10.5px;color:#64748b">${x.oi!=null?(x.oi>0?'+':'')+x.oi+'%':''}</span></td>
              <td>${x.rvol}x | ${x.clv}%</td>
              <td><strong>&#8377;${x.ltp}</strong></td>
              <td style="font-size:11.5px"><span class="pos">&#8377;${x.tgt}</span> / <span class="neg">&#8377;${x.sl}</span></td>
            </tr>`).join('') : `<tr><td colspan="8" style="text-align:center;padding:14px;color:#64748b">No high-conviction absorption setups right now.</td></tr>`}
          </tbody>
        </table></div>
      </div>`).join('');
  }
  if(d.running) setTimeout(pollRev, 4000);
}

async function runRadar(){
  await fetch('/api/radar', {method:'POST'});
  pollRadar();
}

async function pollRadar(){
  const r = await fetch('/api/radar');
  const d = await r.json();
  document.getElementById('radarMsg').innerText = d.msg;
  if(d.data){
    document.getElementById('radarOut').innerHTML = ['bull','bear'].map(k => `
      <div class="card">
        <h3 class="${k=='bull'?'pos':'neg'}" style="margin:0 0 4px">${k=='bull'?'🟢 Top 5 Bullish':'🔴 Top 5 Bearish'} (From ${d.data.date})</h3>
        <div style="font-size:11.5px;color:#64748b;margin-bottom:10px">${d.data[k+'_test']}</div>
        <div style="overflow-x:auto"><table>
          <thead><tr><th>Stock (TV)</th><th>1:2 Prob %</th><th>Trigger</th><th>Target (2.0x) / SL (1.0x)</th><th>Agreeing Models</th><th>Fut OI %</th><th>Close</th></tr></thead>
          <tbody>${d.data[k].map(x => `
            <tr>
              <td><a class="sym-link" href="https://in.tradingview.com/chart/?symbol=NSE%3A${encodeURIComponent(x.sym)}" target="_blank">${x.sym}</a></td>
              <td><strong>${x.prob}%</strong></td>
              <td class="${k=='bull'?'pos':'neg'}">${k=='bull'?'Above ':'Below '}&#8377;${x.trigger}</td>
              <td style="font-size:11.5px"><span class="pos">&#8377;${x.tgt}</span> / <span class="neg">&#8377;${x.sl}</span></td>
              <td style="font-size:11px">${x.votes || '–'}</td>
              <td class="${(x.oi||0)>=0?'pos':'neg'}">${x.oi != null ? x.oi+'%' : '–'}</td>
              <td>&#8377;${x.close}</td>
            </tr>`).join('')}</tbody>
        </table></div>
      </div>`).join('');
  }
  if(d.running) setTimeout(pollRadar, 4000);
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
  STRUCT_LIVE_TIMER = setInterval(pollStructLive, 2000);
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

async function pollStructLive(){
  if(ACTIVE_TAB !== 'struct' || !OPEN_STRUCT) return;
  const card = document.getElementById('structChartCard');
  if(!card || card.style.display === 'none') return;
  try{
    const r = await fetch(`/api/structure_live?sym=${encodeURIComponent(OPEN_STRUCT.sym)}`);
    const live = await r.json();
    if(!live.ok) return;
    OPEN_STRUCT.ltp = live.ltp;
    OPEN_STRUCT.m15_trend = live.m15_trend;
    OPEN_STRUCT.m15_label = live.m15_label;
    OPEN_STRUCT.ws = live.ws;
    OPEN_STRUCT.at = live.at;
    renderStructDetail(OPEN_STRUCT);
  }catch(e){}
}

function drawStructureSVG(d){
  const wp = d.w_pivots || [], hp = d.h3_pivots || [];
  if(wp.length < 2) return '<p style="color:#64748b">Not enough pivot data.</p>';
  const W = 660, H = 270, PL = 42, PR = 98, PT = 34, PB = 34;
  const allTs = [...wp.map(x=>x.ts), ...hp.map(x=>x.ts)];
  const minT = Math.min(...allTs);
  const rawMaxT = Math.max(...allTs, minT + 86400);
  const cmpTs = rawMaxT + Math.max((rawMaxT - minT) * 0.04, 43200);

  const allP = [...wp.map(x=>x.p), ...hp.map(x=>x.p), d.eq50, d.ltp];
  const minP = Math.min(...allP) * 0.985, maxP = Math.max(...allP) * 1.015;
  const X = ts => PL + ((ts - minT) / Math.max(cmpTs - minT, 1)) * (W - PL - PR);
  const Y = p => H - PB - ((p - minP) / Math.max(maxP - minP, 0.5)) * (H - PT - PB);

  const wLine = wp.map(x => `${X(x.ts).toFixed(1)},${Y(x.p).toFixed(1)}`).join(' ');
  const hLine = hp.map(x => `${X(x.ts).toFixed(1)},${Y(x.p).toFixed(1)}`).join(' ');
  const eqY = Y(d.eq50).toFixed(1);
  const cmpX = X(cmpTs).toFixed(1);
  const cmpY = Y(d.ltp).toFixed(1);
  const cmpCol = d.m15_trend === 1 ? '#16a34a' : '#dc2626';

  const lastRef = hp.length ? hp[hp.length - 1] : wp[wp.length - 1];
  const connLine = `<line x1="${X(lastRef.ts).toFixed(1)}" y1="${Y(lastRef.p).toFixed(1)}" x2="${cmpX}" y2="${cmpY}" stroke="${cmpCol}" stroke-width="1.5" stroke-dasharray="3,3"/>`;

  const wLabels = wp.map(x => `
    <circle cx="${X(x.ts).toFixed(1)}" cy="${Y(x.p).toFixed(1)}" r="3.2" fill="#0f172a"/>
    <text x="${X(x.ts).toFixed(1)}" y="${(Y(x.p) + (x.t==='H'?-7:13)).toFixed(1)}" text-anchor="middle" font-size="9.5" font-weight="700" fill="#0f172a">${x.p}</text>
  `).join('');

  return `
    <div style="display:flex;flex-wrap:wrap;gap:10px;align-items:center;font-size:11px;color:#475569;margin-bottom:6px">
      <span><b style="color:#0f172a">&#8213; Weekly Zigzag</b></span>
      <span><b style="color:#dc2626">&#8213; 3H Zigzag (Latest W Leg)</b></span>
      <span><b style="color:#0284c7">- - W-RUN 50% EQ (&#8377;${d.eq50})</b></span>
      <span style="color:${cmpCol};font-weight:800">&#9679; LIVE CMP: &#8377;${d.ltp} (${d.m15_label})</span>
      <span style="margin-left:auto;color:#64748b">${d.ws ? '⚡ WS Live' : 'Live'} • ${d.at || ''}</span>
    </div>
    <svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;background:#ffffff;border:1px solid #e2e8f0;border-radius:10px">
      <line x1="${PL}" y1="${eqY}" x2="${W-PR}" y2="${eqY}" stroke="#0284c7" stroke-width="1.8" stroke-dasharray="6,4"/>
      <text x="${W-PR+6}" y="${Number(eqY)+3}" font-size="9.5" font-weight="700" fill="#0284c7">EQ ${d.eq50}</text>
      <line x1="${PL}" y1="${cmpY}" x2="${cmpX}" y2="${cmpY}" stroke="${cmpCol}" stroke-width="1" stroke-dasharray="2,3" opacity="0.65"/>
      <polyline fill="none" stroke="#0f172a" stroke-width="2" points="${wLine}"/>
      ${hp.length >= 2 ? `<polyline fill="none" stroke="#dc2626" stroke-width="1.6" points="${hLine}"/>` : ''}
      ${connLine}
      ${wLabels}
      <circle class="cmp-halo" cx="${cmpX}" cy="${cmpY}" r="9" fill="${cmpCol}" fill-opacity="0.28"/>
      <circle cx="${cmpX}" cy="${cmpY}" r="4.5" fill="${cmpCol}" stroke="#ffffff" stroke-width="1.5"/>
      <rect x="${Number(cmpX)+8}" y="${Number(cmpY)-9}" width="84" height="18" rx="4" fill="${cmpCol}"/>
      <text x="${Number(cmpX)+50}" y="${Number(cmpY)+3.5}" text-anchor="middle" font-size="9.5" font-weight="800" fill="#ffffff">CMP &#8377;${d.ltp}</text>
      <text x="${PL}" y="${H-10}" font-size="10" fill="#64748b">${wp[0].d}</text>
      <text x="${W-PR-24}" y="${H-10}" font-size="10" fill="#64748b">NOW</text>
    </svg>`;
}

fetchFlow(false);
setInterval(() => fetchFlow(false), 60000);
setInterval(pollDeskTicks, 1500);
</script>
</body>
</html>"""

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
