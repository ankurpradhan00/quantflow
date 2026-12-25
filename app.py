import os, json, re, hashlib
from datetime import datetime, timedelta
from flask import Flask, request, redirect, jsonify, render_template_string
import requests

app = Flask(__name__)
CONFIG_FILE = "fyers_config.json"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"

INDEX_MAP = {
    "NIFTY": "NSE:NIFTY50-INDEX",
    "BANKNIFTY": "NSE:NIFTYBANK-INDEX",
    "FINNIFTY": "NSE:FINNIFTY-INDEX",
    "SENSEX": "BSE:SENSEX-INDEX"
}

SECTOR_MAP = {
    "HDFCBANK":"BANK","ICICIBANK":"BANK","SBIN":"BANK","KOTAKBANK":"BANK","AXISBANK":"BANK","INDUSINDBK":"BANK","BANKBARODA":"BANK","PNB":"BANK","CANBK":"BANK","AUBANK":"BANK","FEDERALBNK":"BANK","IDFCFIRSTB":"BANK","BANDHANBNK":"BANK","UNIONBANK":"BANK","INDIANB":"BANK","RBLBANK":"BANK",
    "TCS":"IT","INFY":"IT","HCLTECH":"IT","WIPRO":"IT","TECHM":"IT","LTIM":"IT","PERSISTENT":"IT","COFORGE":"IT","MPHASIS":"IT","LTTS":"IT","OFSS":"IT","KPITTECH":"IT","TATAELXSI":"IT","CYIENT":"IT","BSOFT":"IT",
    "TATAMOTORS":"AUTO","M&M":"AUTO","MARUTI":"AUTO","BAJAJ-AUTO":"AUTO","EICHERMOT":"AUTO","HEROMOTOCO":"AUTO","TVSMOTOR":"AUTO","ASHOKLEY":"AUTO","BHARATFORG":"AUTO","MOTHERSON":"AUTO","BOSCHLTD":"AUTO","BALKRISIND":"AUTO","MRF":"AUTO","APOLLOTYRE":"AUTO","EXIDEIND":"AUTO","ESCORTS":"AUTO","SONACOMS":"AUTO","TIINDIA":"AUTO",
    "SUNPHARMA":"PHARMA","DRREDDY":"PHARMA","CIPLA":"PHARMA","DIVISLAB":"PHARMA","LUPIN":"PHARMA","AUROPHARMA":"PHARMA","BIOCON":"PHARMA","ALKEM":"PHARMA","TORNTPHARM":"PHARMA","ZYDUSLIFE":"PHARMA","GLENMARK":"PHARMA","APOLLOHOSP":"PHARMA","MAXHEALTH":"PHARMA","LAURUSLABS":"PHARMA","GRANULES":"PHARMA","SYNGENE":"PHARMA","IPCALAB":"PHARMA",
    "RELIANCE":"ENERGY","ONGC":"ENERGY","NTPC":"ENERGY","POWERGRID":"ENERGY","COALINDIA":"ENERGY","BPCL":"ENERGY","IOC":"ENERGY","GAIL":"ENERGY","TATAPOWER":"ENERGY","ADANIGREEN":"ENERGY","ADANIENSOL":"ENERGY","JSWENERGY":"ENERGY","NHPC":"ENERGY","SJVN":"ENERGY","TORNTPOWER":"ENERGY","CESC":"ENERGY","PETRONET":"ENERGY","IGL":"ENERGY","MGL":"ENERGY","OIL":"ENERGY","IREDA":"ENERGY",
    "TATASTEEL":"METAL","JSWSTEEL":"METAL","HINDALCO":"METAL","VEDL":"METAL","JINDALSTEL":"METAL","NMDC":"METAL","SAIL":"METAL","NATIONALUM":"METAL","HINDCOPPER":"METAL","APLAPOLLO":"METAL","JSL":"METAL",
    "ITC":"FMCG","HINDUNILVR":"FMCG","NESTLEIND":"FMCG","BRITANNIA":"FMCG","TATACONSUM":"FMCG","DABUR":"FMCG","GODREJCP":"FMCG","MARICO":"FMCG","COLPAL":"FMCG","UBL":"FMCG","UNITDSPR":"FMCG","VBL":"FMCG","PATANJALI":"FMCG","KALYANKJIL":"FMCG","TITAN":"FMCG","TRENT":"FMCG","DMART":"FMCG","JUBLFOOD":"FMCG","PAGEIND":"FMCG","VOLTAS":"FMCG","HAVELLS":"FMCG","CROMPTON":"FMCG","DIXON":"FMCG","BLUESTARCO":"FMCG","POLYCAB":"FMCG","KEI":"FMCG",
    "BAJFINANCE":"FINANCE","BAJAJFINSV":"FINANCE","CHOLAFIN":"FINANCE","SHRIRAMFIN":"FINANCE","MUTHOOTFIN":"FINANCE","SBILIFE":"FINANCE","HDFCLIFE":"FINANCE","ICICIGI":"FINANCE","ICICIPRULI":"FINANCE","JIOFIN":"FINANCE","LICHSGFIN":"FINANCE","MANAPPURAM":"FINANCE","PFC":"FINANCE","RECLTD":"FINANCE","SBICARD":"FINANCE","ABCAPITAL":"FINANCE","LTF":"FINANCE","M&MFIN":"FINANCE","PNBHOUSING":"FINANCE","HUDCO":"FINANCE","ANGELONE":"FINANCE","BSE":"FINANCE","CDSL":"FINANCE","MCX":"FINANCE","CAMS":"FINANCE","HDFCAMC":"FINANCE","MFSL":"FINANCE","360ONE":"FINANCE","PAYTM":"FINANCE","POLICYBZR":"FINANCE","LICI":"FINANCE",
    "LT":"INFRA","ULTRACEMCO":"INFRA","GRASIM":"INFRA","AMBUJACEM":"INFRA","ACC":"INFRA","SHREECEM":"INFRA","DALBHARAT":"INFRA","RAMCOCEM":"INFRA","ADANIPORTS":"INFRA","ADANIENT":"INFRA","GMRAIRPORT":"INFRA","IRB":"INFRA","NCC":"INFRA","NBCC":"INFRA","CONCOR":"INFRA","INDIGO":"INFRA","IRCTC":"INFRA","IRFC":"INFRA","RVNL":"INFRA","TITAGARH":"INFRA","SIEMENS":"INFRA","ABB":"INFRA","CUMMINSIND":"INFRA","CGPOWER":"INFRA","BHEL":"INFRA","HAL":"INFRA","BEL":"INFRA","MAZDOCK":"INFRA","SOLARINDS":"INFRA","ASTRAL":"INFRA","SUPREMEIND":"INFRA",
    "DLF":"REALTY","GODREJPROP":"REALTY","OBEROIRLTY":"REALTY","LODHA":"REALTY","PRESTIGE":"REALTY","PHOENIXLTD":"REALTY","BRIGADE":"REALTY",
    "BHARTIARTL":"TELECOM","IDEA":"TELECOM","INDUSTOWER":"TELECOM","HFCL":"TELECOM","TATACOMM":"TELECOM","ZOMATO":"CONSUMER","NAUKRI":"CONSUMER","NYKAA":"CONSUMER","INDHOTEL":"CONSUMER","PIIND":"CHEM","SRF":"CHEM","UPL":"CHEM","DEEPAKNTR":"CHEM","TATACHEM":"CHEM","PIDILITIND":"CHEM","ASIANPAINT":"CHEM","BERGEPAINT":"CHEM"
}

MONTH_MAP = {"JAN":1,"FEB":2,"MAR":3,"APR":4,"MAY":5,"JUN":6,"JUL":7,"AUG":8,"SEP":9,"OCT":10,"NOV":11,"DEC":12}
FNO_CACHE = {"symbols": [], "fut_map": {}, "date": ""}
OI_HISTORY = {}

def ist_now():
    return datetime.utcnow() + timedelta(hours=5, minutes=30)

def get_redirect_uri():
    host = request.host
    scheme = "http" if ("127.0.0.1" in host or "localhost" in host or host.startswith("192.168.")) else "https"
    return f"{scheme}://{host}/callback"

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

def get_fno_data():
    today = ist_now().strftime("%Y-%m-%d")
    if FNO_CACHE["symbols"] and FNO_CACHE["date"] == today:
        return FNO_CACHE["symbols"], FNO_CACHE["fut_map"]
    try:
        r = requests.get("https://public.fyers.in/sym_details/NSE_FO.csv", headers={"User-Agent": UA}, timeout=15)
        matches = re.findall(r"(NSE:([A-Z0-9&-]+?)(\d{2})([A-Z]{3})FUT)", r.text)
        exclude = {"NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "NIFTYNXT50"}
        best_fut = {}
        for full_sym, base, yy, mmm in matches:
            if base in exclude or mmm not in MONTH_MAP:
                continue
            ym = int(yy) * 100 + MONTH_MAP[mmm]
            if base not in best_fut or ym < best_fut[base][0]:
                best_fut[base] = (ym, full_sym)
        syms = sorted(list(best_fut.keys()))
        fut_map = {k: v[1] for k, v in best_fut.items()}
        if len(syms) > 50:
            FNO_CACHE["symbols"] = syms
            FNO_CACHE["fut_map"] = fut_map
            FNO_CACHE["date"] = today
            return syms, fut_map
    except Exception:
        pass
    return sorted(list(SECTOR_MAP.keys())), {}

@app.route("/")
def home():
    cfg = load_config()
    today = ist_now().strftime("%Y-%m-%d")
    connected = bool(cfg.get("access_token") and cfg.get("token_date") == today)
    return render_template_string(HTML_PAGE, app_id=cfg.get("app_id",""), secret_id=cfg.get("secret_id",""), connected=connected)

@app.route("/save_keys", methods=["POST"])
def save_keys():
    cfg = load_config()
    cfg["app_id"] = request.form.get("app_id", "").strip()
    cfg["secret_id"] = request.form.get("secret_id", "").strip()
    save_config(cfg)
    auth_url = (
        f"https://api-t1.fyers.in/api/v3/generate-authcode"
        f"?client_id={cfg['app_id']}&redirect_uri={get_redirect_uri()}"
        f"&response_type=code&state=quantflow"
    )
    return redirect(auth_url)

@app.route("/callback")
def callback():
    auth_code = request.args.get("auth_code")
    if not auth_code:
        return "<h3>Login failed or cancelled. <a href='/'>Go Back</a></h3>"
    cfg = load_config()
    app_hash = hashlib.sha256(f"{cfg['app_id']}:{cfg['secret_id']}".encode()).hexdigest()
    res = requests.post(
        "https://api-t1.fyers.in/api/v3/validate-authcode",
        json={"grant_type": "authorization_code", "appIdHash": app_hash, "code": auth_code},
        headers={"User-Agent": UA},
        timeout=15
    ).json()
    if res.get("s") == "ok" and res.get("access_token"):
        cfg["access_token"] = res["access_token"]
        cfg["token_date"] = ist_now().strftime("%Y-%m-%d")
        save_config(cfg)
        return redirect("/")
    return f"<h3>Fyers Token Error: {res}</h3><a href='/'>Go Back</a>"

@app.route("/api/scan")
def api_scan():
    cfg = load_config()
    today = ist_now().strftime("%Y-%m-%d")
    if not (cfg.get("access_token") and cfg.get("token_date") == today):
        return jsonify({"error": "NOT_CONNECTED", "stocks": [], "sectors": []})
    syms, fut_map = get_fno_data()
    headers = {"Authorization": f"{cfg['app_id']}:{cfg['access_token']}", "User-Agent": UA, "Accept": "application/json"}

    # 1. Fetch Nifty 50 for Cross-Sectional Alpha
    nifty_chp = 0.0
    try:
        nr = requests.get("https://api-t1.fyers.in/data/quotes", params={"symbols": "NSE:NIFTY50-INDEX"}, headers=headers, timeout=8).json()
        if nr.get("s") == "ok" and nr.get("d"):
            nifty_chp = float(nr["d"][0].get("v", {}).get("chp", 0) or 0)
    except Exception:
        pass

    # 2. Fetch Futures Quotes (OI, OI Change, Futures LTP)
    fut_stats = {}
    fut_syms = [fut_map[s] for s in syms if s in fut_map]
    rev_fut = {v: k for k, v in fut_map.items()}
    for i in range(0, len(fut_syms), 50):
        batch = fut_syms[i:i+50]
        try:
            resp = requests.get("https://api-t1.fyers.in/data/quotes", params={"symbols": ",".join(batch)}, headers=headers, timeout=12)
            if resp.status_code != 200:
                continue
            r = resp.json()
            if r.get("s") == "ok" and r.get("d"):
                for item in r["d"]:
                    v = item.get("v", {})
                    base = rev_fut.get(item.get("n", ""), "")
                    if not base:
                        continue
                    oi = float(v.get("oi", 0) or 0)
                    pdoi = float(v.get("pdoi", 0) or v.get("prev_oi", 0) or 0)
                    oich = float(v.get("oich", 0) or 0)
                    if pdoi > 0:
                        oi_pct = round(((oi - pdoi) / pdoi) * 100, 2)
                    elif oi > 0 and oich != 0:
                        oi_pct = round((oich / max(oi - oich, 1)) * 100, 2)
                    else:
                        oi_pct = 0.0
                    fut_lp = float(v.get("lp", 0) or 0)
                    fut_stats[base] = {"oi": int(oi), "oi_pct": oi_pct, "fut_lp": fut_lp}
        except Exception:
            continue

    # 3. Fetch Cash Quotes (Price, Range, ATP/VWAP, Volume)
    stocks = []
    last_err = ""
    for i in range(0, len(syms), 50):
        batch = [f"NSE:{s}-EQ" for s in syms[i:i+50]]
        try:
            resp = requests.get("https://api-t1.fyers.in/data/quotes", params={"symbols": ",".join(batch)}, headers=headers, timeout=12)
            if resp.status_code != 200:
                last_err = f"HTTP {resp.status_code}"
                continue
            r = resp.json()
            if r.get("s") == "ok" and r.get("d"):
                for item in r["d"]:
                    v = item.get("v", {})
                    name = item.get("n", "").replace("NSE:", "").replace("-EQ", "")
                    lp = float(v.get("lp", 0) or 0)
                    if not name or lp <= 0:
                        continue
                    op = float(v.get("open_price", lp) or lp)
                    hi = float(v.get("high_price", lp) or lp)
                    lo = float(v.get("low_price", lp) or lp)
                    atp = float(v.get("atp", lp) or lp)
                    chp = round(float(v.get("chp", 0) or 0), 2)
                    vol = int(v.get("volume", 0) or 0)
                    turnover_cr = round((lp * vol) / 1e7, 1)
                    open_chg = round(((lp - op) / max(op, 1)) * 100, 2)
                    alpha = round(chp - nifty_chp, 2)
                    atp_diff = round(((lp - atp) / max(atp, 1)) * 100, 2)

                    # Opening Structure
                    ol_oh = ""
                    if op > 0 and abs(op - lo) / op <= 0.0012 and lp > op:
                        ol_oh = "O=L"
                    elif op > 0 and abs(op - hi) / op <= 0.0012 and lp < op:
                        ol_oh = "O=H"

                    # Futures OI & Buildup
                    fs = fut_stats.get(name, {"oi": 0, "oi_pct": 0.0, "fut_lp": 0.0})
                    oi_pct = fs["oi_pct"]
                    if chp >= 0.25 and oi_pct >= 0.5:
                        buildup = "LONG BUILDUP"
                    elif chp <= -0.25 and oi_pct >= 0.5:
                        buildup = "SHORT BUILDUP"
                    elif chp >= 0.25 and oi_pct <= -0.5:
                        buildup = "SHORT COVERING"
                    elif chp <= -0.25 and oi_pct <= -0.5:
                        buildup = "LONG UNWINDING"
                    else:
                        buildup = "NEUTRAL"

                    # Pillar 1 (35%): Range Position + ATP/VWAP Control + O=L/O=H
                    rng = max(hi - lo, 0.01)
                    pos_range = (lp - lo) / rng
                    atp_norm = max(0.0, min(1.0, (atp_diff + 1.0) / 2.0))
                    p1 = (pos_range * 22.0) + (atp_norm * 13.0)
                    if ol_oh == "O=L": p1 = min(35.0, p1 + 3.0)
                    elif ol_oh == "O=H": p1 = max(0.0, p1 - 3.0)

                    # Pillar 2 (30%): Institutional Futures OI Buildup
                    if buildup == "LONG BUILDUP":
                        p2 = 18.0 + min(12.0, max(0.0, oi_pct * 1.5))
                    elif buildup == "SHORT BUILDUP":
                        p2 = 12.0 - min(12.0, max(0.0, oi_pct * 1.5))
                    elif buildup == "SHORT COVERING":
                        p2 = 17.0
                    elif buildup == "LONG UNWINDING":
                        p2 = 13.0
                    else:
                        p2 = 15.0

                    # Pillar 3 (20%): Cross-Sectional Alpha + Open Momentum
                    alpha_norm = max(0.0, min(1.0, (alpha + 3.0) / 6.0))
                    open_norm = max(0.0, min(1.0, (open_chg + 2.5) / 5.0))
                    p3 = (alpha_norm * 10.0) + (open_norm * 10.0)

                    base_score = p1 + p2 + p3

                    stocks.append({
                        "sym": name, "sector": SECTOR_MAP.get(name, "OTHER"),
                        "ltp": round(lp, 2), "chp": chp, "open_chg": open_chg,
                        "alpha": alpha, "atp_diff": atp_diff, "oi_pct": oi_pct,
                        "buildup": buildup, "cr": turnover_cr, "ol_oh": ol_oh,
                        "base_score": base_score
                    })
            else:
                last_err = str(r.get("message", r))[:100]
        except Exception as e:
            last_err = str(e)[:100]
            continue

    # Pass 2: Sector Alignment (15% weight) + Final Quant Score & Early/Extended Tag
    sec_raw = {}
    for s in stocks:
        if s["sector"] != "OTHER":
            sec_raw.setdefault(s["sector"], []).append(s["base_score"] / 85.0)
    sec_avg_norm = {k: sum(v)/len(v) for k, v in sec_raw.items()}

    for s in stocks:
        p4 = sec_avg_norm.get(s["sector"], 0.5) * 15.0
        score = int(round(max(1, min(99, s["base_score"] + p4))))
        s["score"] = score
        abs_move = abs(s["chp"])
        if score >= 75:
            if abs_move >= 3.8:
                s["tag"] = "EXTENDED UP"
            elif s["buildup"] == "SHORT COVERING":
                s["tag"] = "COVERING UP"
            else:
                s["tag"] = "EARLY UP"
        elif score <= 25:
            if abs_move >= 3.8:
                s["tag"] = "EXTENDED FALL"
            elif s["buildup"] == "LONG UNWINDING":
                s["tag"] = "UNWIND FALL"
            else:
                s["tag"] = "EARLY FALL"
        elif score >= 62:
            s["tag"] = "STRONG"
        elif score <= 38:
            s["tag"] = "WEAK"
        else:
            s["tag"] = "NEUTRAL"
        del s["base_score"]

    # Build Sector Matrix
    sec_map = {}
    for s in stocks:
        if s["sector"] == "OTHER": continue
        sec_map.setdefault(s["sector"], []).append(s)
    sectors = []
    for k, arr in sec_map.items():
        adv = sum(1 for x in arr if x["chp"] > 0)
        dec = sum(1 for x in arr if x["chp"] < 0)
        avg_score = round(sum(x["score"] for x in arr) / len(arr), 1)
        avg_chp = round(sum(x["chp"] for x in arr) / len(arr), 2)
        arr_sorted = sorted(arr, key=lambda x: x["score"], reverse=True)
        sectors.append({
            "name": k, "avg": avg_score, "avg_chp": avg_chp,
            "count": len(arr), "adv": adv, "dec": dec,
            "top_up": f"{arr_sorted[0]['sym']} ({arr_sorted[0]['score']})",
            "top_dn": f"{arr_sorted[-1]['sym']} ({arr_sorted[-1]['score']})"
        })
    sectors.sort(key=lambda x: x["avg"], reverse=True)
    return jsonify({
        "time": ist_now().strftime("%H:%M:%S"),
        "nifty_chp": round(nifty_chp, 2),
        "count": len(stocks), "stocks": stocks, "sectors": sectors, "debug_err": last_err
    })

@app.route("/api/oi")
def api_oi():
    cfg = load_config()
    now = ist_now()
    today = now.strftime("%Y-%m-%d")
    if not (cfg.get("access_token") and cfg.get("token_date") == today):
        return jsonify({"error": "NOT_CONNECTED"})
    idx = request.args.get("index", "NIFTY").upper()
    expiry = request.args.get("expiry", "").strip()
    sc = int(request.args.get("strikes", "5"))
    interval = int(request.args.get("interval", "5"))
    symbol = INDEX_MAP.get(idx, "NSE:NIFTY50-INDEX")
    headers = {"Authorization": f"{cfg['app_id']}:{cfg['access_token']}", "User-Agent": UA, "Accept": "application/json"}
    params = {"symbol": symbol, "strikecount": sc}
    if expiry:
        params["timestamp"] = expiry
    try:
        resp = requests.get("https://api-t1.fyers.in/data/options-chain-v3", params=params, headers=headers, timeout=12)
        r = resp.json()
        if r.get("s") != "ok" or not r.get("data"):
            return jsonify({"error": r.get("message", "Unable to fetch Option Chain")})
        data = r["data"]
        expiries = data.get("expiryData", [])[:6]
        sel_exp = expiry or (expiries[0]["expiry"] if expiries else "")
        chain = data.get("optionsChain", [])
        spot, spot_chp = 0.0, 0.0
        strikes = {}
        for item in chain:
            otype = item.get("option_type", "")
            sp = item.get("strike_price", -1)
            if otype == "" or sp == -1:
                spot = float(item.get("ltp", 0) or 0)
                spot_chp = round(float(item.get("ltpchp", 0) or 0), 2)
                continue
            sp = int(sp) if float(sp).is_integer() else float(sp)
            strikes.setdefault(sp, {"strike": sp, "ce_oi": 0, "ce_chg": 0, "ce_ltp": 0, "pe_oi": 0, "pe_chg": 0, "pe_ltp": 0})
            if otype == "CE":
                strikes[sp]["ce_oi"] = int(item.get("oi", 0) or 0)
                strikes[sp]["ce_chg"] = int(item.get("oich", 0) or 0)
                strikes[sp]["ce_ltp"] = round(float(item.get("ltp", 0) or 0), 2)
            elif otype == "PE":
                strikes[sp]["pe_oi"] = int(item.get("oi", 0) or 0)
                strikes[sp]["pe_chg"] = int(item.get("oich", 0) or 0)
                strikes[sp]["pe_ltp"] = round(float(item.get("ltp", 0) or 0), 2)

        rows = [strikes[k] for k in sorted(strikes.keys())]
        tot_ce_oi = sum(x["ce_oi"] for x in rows)
        tot_pe_oi = sum(x["pe_oi"] for x in rows)
        tot_ce_chg = sum(x["ce_chg"] for x in rows)
        tot_pe_chg = sum(x["pe_chg"] for x in rows)
        put_minus_call = tot_pe_chg - tot_ce_chg
        pcr = round(tot_pe_oi / tot_ce_oi, 2) if tot_ce_oi > 0 else 0
        chg_pcr = round(tot_pe_chg / tot_ce_chg, 2) if (tot_ce_chg > 0 and tot_pe_chg > 0) else None
        max_ce = max(rows, key=lambda x: x["ce_oi"])["strike"] if rows else 0
        max_pe = max(rows, key=lambda x: x["pe_oi"])["strike"] if rows else 0
        atm = min(rows, key=lambda x: abs(x["strike"] - spot))["strike"] if (rows and spot > 0) else 0

        hkey = (today, idx, str(sel_exp), sc)
        hist = OI_HISTORY.setdefault(hkey, [])
        minute_num = now.hour * 60 + now.minute
        time_lbl = now.strftime("%I:%M %p").lstrip("0").lower()
        snap = {"m": minute_num, "time": time_lbl, "spot": round(spot, 2), "ce_chg": tot_ce_chg, "pe_chg": tot_pe_chg, "diff": put_minus_call, "pcr": pcr}
        if not hist or hist[-1]["m"] != minute_num:
            hist.append(snap)
            if len(hist) > 400: hist.pop(0)
        else:
            hist[-1] = snap

        filtered = []
        for s in hist:
            if not filtered or (s["m"] - filtered[-1]["m"]) >= interval:
                filtered.append(s)
        if hist and filtered[-1]["m"] != hist[-1]["m"]:
            filtered.append(hist[-1])

        trending = []
        for i, s in enumerate(filtered):
            since_last = (s["diff"] - filtered[i-1]["diff"]) if i > 0 else 0
            reading = "Calls adding faster" if since_last <= -100000 else ("Puts adding faster" if since_last >= 100000 else "Mixed")
            trending.append({"time": s["time"], "spot": s["spot"], "ce_chg": s["ce_chg"], "pe_chg": s["pe_chg"], "diff": s["diff"], "since_last": since_last, "pcr": s["pcr"], "reading": reading})
        trending.reverse()

        summary_reading = "Puts adding faster" if put_minus_call > 500000 else ("Calls adding faster" if put_minus_call < -500000 else "Mixed / Balanced")
        return jsonify({
            "time": now.strftime("%H:%M:%S"), "index": idx, "spot": round(spot, 2), "spot_chp": spot_chp, "atm": atm,
            "strike_total": len(rows), "expiries": expiries, "selected_expiry": sel_exp,
            "tot_ce_oi": tot_ce_oi, "tot_pe_oi": tot_pe_oi, "tot_ce_chg": tot_ce_chg, "tot_pe_chg": tot_pe_chg,
            "diff": put_minus_call, "pcr": pcr, "chg_pcr": chg_pcr, "max_ce": max_ce, "max_pe": max_pe,
            "reading": summary_reading, "trending": trending, "rows": rows
        })
    except Exception as e:
        return jsonify({"error": str(e)[:120]})

HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>QuantFlow v3.0 — Institutional F&O & Trending OI</title>
<style>
  *{box-sizing:border-box;font-family:system-ui,-apple-system,sans-serif}
  body{margin:0;background:#f4f6f9;color:#111827}
  header{background:#0f172a;color:#fff;padding:10px 14px;display:flex;justify-content:space-between;align-items:center;position:sticky;top:0;z-index:20}
  .brand{font-weight:800;font-size:17px}.brand span{color:#38bdf8}
  .badge{font-size:11px;padding:4px 9px;border-radius:99px;font-weight:700}
  .ok{background:#16a34a;color:#fff}.off{background:#dc2626;color:#fff}
  nav{background:#fff;border-bottom:1px solid #e2e8f0;display:flex;justify-content:center;gap:6px;padding:8px 10px;position:sticky;top:44px;z-index:15}
  .tab-btn{border:none;background:#f1f5f9;color:#334155;padding:8px 14px;border-radius:8px;font-weight:700;font-size:13px;cursor:pointer}
  .tab-btn.active{background:#0284c7;color:#fff}
  .wrap{max-width:1160px;margin:0 auto;padding:12px}
  .card{background:#fff;border-radius:12px;padding:14px;box-shadow:0 1px 4px rgba(0,0,0,.07);margin-bottom:12px}
  .view{display:none}.view.active{display:block}
  .controls{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:10px}
  .btn{border:none;padding:7px 11px;border-radius:8px;font-weight:700;font-size:12px;cursor:pointer;background:#e2e8f0;color:#1e293b}
  .btn.active{background:#0f172a;color:#fff}
  .btn.fall.active{background:#dc2626;color:#fff}.btn.up.active{background:#16a34a;color:#fff}
  input[type=text],input[type=password],select{padding:7px 10px;border:1px solid #cbd5e1;border-radius:8px;font-size:13px;background:#fff}
  table{width:100%;border-collapse:collapse;font-size:12px}
  th{text-align:left;padding:8px 7px;background:#f8fafc;color:#475569;font-size:11px;text-transform:uppercase;border-bottom:1px solid #e2e8f0;white-space:nowrap}
  td{padding:8px 7px;border-bottom:1px solid #f1f5f9;white-space:nowrap}
  tr:hover{background:#f8fafc}
  .score-box{display:inline-block;min-width:32px;text-align:center;padding:3px 6px;border-radius:6px;font-weight:800;color:#fff}
  .s-fall{background:#dc2626}.s-weak{background:#f97316}.s-mid{background:#64748b}.s-strong{background:#22c55e}.s-up{background:#15803d}
  .tag{font-size:10px;font-weight:800;padding:3px 7px;border-radius:99px;display:inline-block}
  .t-fall{background:#fee2e2;color:#b91c1c}.t-up{background:#dcfce7;color:#15803d}.t-mid{background:#f1f5f9;color:#475569}
  .t-warn{background:#fef3c7;color:#92400e}
  .pos{color:#15803d;font-weight:700}.neg{color:#dc2626;font-weight:700}
  .oi-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(145px,1fr));gap:10px;margin-bottom:12px}
  .stat-box{background:#fff;border:1px solid #e2e8f0;border-radius:12px;padding:12px;box-shadow:0 1px 2px rgba(0,0,0,.04)}
  .stat-lbl{font-size:11px;color:#64748b;font-weight:700;text-transform:uppercase}.stat-val{font-size:19px;font-weight:800;margin-top:4px}.stat-sub{font-size:11px;color:#64748b;margin-top:3px}
  .atm-row{background:#fef9c3 !important;font-weight:800}
  .bar-wrap{height:6px;background:#e2e8f0;border-radius:4px;overflow:hidden;margin-top:3px;min-width:55px}
  .bar-ce{height:100%;background:#dc2626}.bar-pe{height:100%;background:#16a34a}
</style>
</head>
<body>
<header>
  <div class="brand">Quant<span>Flow</span> v3.0</div>
  <div style="display:flex;gap:8px;align-items:center">
    <span id="statusBadge" class="badge {{ 'ok' if connected else 'off' }}">{{ 'FYERS LIVE' if connected else 'NOT CONNECTED' }}</span>
    <button class="btn" style="padding:5px 9px" onclick="document.getElementById('loginBox').style.display='block'">Fyers Login</button>
  </div>
</header>

<nav>
  <button class="tab-btn active" onclick="switchTab('scan',this)">🔥 Institutional Flow</button>
  <button class="tab-btn" onclick="switchTab('oi',this)">📊 Index OI Live</button>
  <button class="tab-btn" onclick="switchTab('sector',this)">🧭 Sector Matrix</button>
</nav>

<div class="wrap">
  <div id="loginBox" class="card" style="display:{{ 'none' if connected else 'block' }}">
    <h3 style="margin:0 0 8px;font-size:15px">Connect Fyers API</h3>
    <form action="/save_keys" method="POST" style="display:flex;flex-wrap:wrap;gap:8px">
      <input type="text" name="app_id" placeholder="App ID" value="{{ app_id }}" required style="flex:1;min-width:180px">
      <input type="password" name="secret_id" placeholder="Secret ID" value="{{ secret_id }}" required style="flex:1;min-width:180px">
      <button type="submit" class="btn active" style="background:#0284c7">Save &amp; Login with Fyers</button>
    </form>
  </div>

  <!-- TAB 1: INSTITUTIONAL FLOW SCANNER -->
  <div id="view-scan" class="view active">
    <div class="card">
      <div class="controls">
        <button class="btn fall active" onclick="setFilter('FALL',this)">One-Way Fall (&le;25)</button>
        <button class="btn up" onclick="setFilter('UP',this)">One-Way Up (&ge;75)</button>
        <button class="btn" onclick="setFilter('EARLY',this)">Early Institutional Only</button>
        <button class="btn" onclick="setFilter('ALL',this)">All F&O</button>
        <select id="secFilter" onchange="renderScan()"><option value="ALL">All Sectors</option></select>
        <button class="btn" style="background:#0284c7;color:#fff" onclick="fetchScan()">&#8635; Refresh Now</button>
        <input type="text" id="searchBox" placeholder="Search stock..." oninput="renderScan()" style="margin-left:auto;width:135px">
      </div>
      <div style="font-size:11px;color:#64748b;margin-bottom:8px" id="metaInfo">Loading Institutional Quant Data (Auto-refreshes every 4 min)...</div>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Stock (Dhan / Fyers)</th><th>Score</th><th>Signal</th><th>Futures Buildup</th><th>Fut OI %</th><th>Alpha vs Nifty</th><th>VWAP %</th><th>LTP / Day%</th></tr></thead>
          <tbody id="tblBody"><tr><td colspan="8" style="text-align:center;padding:20px;color:#64748b">Fyers Login korle Cash + Futures OI + VWAP + Alpha scan hobe...</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- TAB 2: INDEX OI LIVE -->
  <div id="view-oi" class="view">
    <div id="oiSummary" class="oi-grid"></div>
    <div class="card">
      <div class="controls">
        <button class="btn active" onclick="setIdx('NIFTY',this)">NIFTY</button>
        <button class="btn" onclick="setIdx('BANKNIFTY',this)">BANKNIFTY</button>
        <button class="btn" onclick="setIdx('FINNIFTY',this)">FINNIFTY</button>
        <button class="btn" onclick="setIdx('SENSEX',this)">SENSEX</button>
        <select id="expSelect" onchange="fetchOI(true)" style="font-weight:700"><option value="">Nearest Expiry</option></select>
        <select id="strikeSelect" onchange="fetchOI(false)">
          <option value="3">7 nearest strikes</option>
          <option value="5" selected>11 nearest strikes</option>
          <option value="7">15 nearest strikes</option>
        </select>
      </div>
      <div class="controls" style="justify-content:space-between;border-top:1px solid #f1f5f9;padding-top:10px">
        <div style="display:flex;gap:6px">
          <button class="btn active" id="subTrendBtn" onclick="setOiSub('trend')">Trending OI</button>
          <button class="btn" id="subChainBtn" onclick="setOiSub('chain')">Strike-wise OI</button>
        </div>
        <div style="display:flex;gap:6px" id="intBtns">
          <button class="btn" onclick="setIntervalMin(3,this)">3 min</button>
          <button class="btn active" onclick="setIntervalMin(5,this)">5 min</button>
          <button class="btn" onclick="setIntervalMin(15,this)">15 min</button>
        </div>
      </div>
      <div style="font-size:11px;color:#64748b;margin-bottom:8px" id="oiMeta">Loading live Option Chain...</div>
      <div id="oi-sub-trend" style="overflow-x:auto">
        <table>
          <thead><tr><th>Time</th><th id="thSpot">NIFTY</th><th>Call OI added</th><th>Put OI added</th><th>Put - Call</th><th>Since last</th><th>PCR</th><th>Reading</th></tr></thead>
          <tbody id="trendBody"><tr><td colspan="8" style="text-align:center;padding:20px;color:#64748b">Live market-e prottek 3/5/15 min-e ekhane row add hobe...</td></tr></tbody>
        </table>
      </div>
      <div id="oi-sub-chain" style="overflow-x:auto;display:none">
        <table>
          <thead><tr><th>CE LTP</th><th>CE OI</th><th>CE Chg OI</th><th style="text-align:center">STRIKE</th><th>PE Chg OI</th><th>PE OI</th><th>PE LTP</th></tr></thead>
          <tbody id="oiBody"></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- TAB 3: SECTOR MATRIX -->
  <div id="view-sector" class="view">
    <div class="card">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px">
        <strong style="font-size:14px">NSE F&O Sector Strength Matrix</strong>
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
</div>

<script>
let ACTIVE_TAB = 'scan', ALL_STOCKS = [], ALL_SECTORS = [], FILTER = 'FALL', CUR_IDX = 'NIFTY', INT_MIN = 5, LAST_ERR = '';

function switchTab(tab, btn){
  ACTIVE_TAB = tab;
  document.querySelectorAll('.tab-btn').forEach(b=>b.classList.remove('active'));
  btn.classList.add('active');
  document.querySelectorAll('.view').forEach(v=>v.classList.remove('active'));
  document.getElementById('view-'+tab).classList.add('active');
  if(tab === 'oi') fetchOI(false);
  else if(!ALL_STOCKS.length) fetchScan();
}

function setFilter(f, btn){
  FILTER = f;
  document.querySelectorAll('#view-scan .controls .btn').forEach(b=>b.classList.remove('active'));
  btn.classList.add('active');
  renderScan();
}

function setIdx(idx, btn){
  CUR_IDX = idx;
  document.getElementById('thSpot').innerText = idx;
  document.getElementById('expSelect').innerHTML = '<option value="">Nearest Expiry</option>';
  document.querySelectorAll('#view-oi .controls:first-child .btn').forEach(b=>b.classList.remove('active'));
  btn.classList.add('active');
  fetchOI(false);
}

function setIntervalMin(m, btn){
  INT_MIN = m;
  document.querySelectorAll('#intBtns .btn').forEach(b=>b.classList.remove('active'));
  btn.classList.add('active');
  fetchOI(false);
}

function setOiSub(sub){
  document.getElementById('oi-sub-trend').style.display = sub==='trend' ? 'block' : 'none';
  document.getElementById('oi-sub-chain').style.display = sub==='chain' ? 'block' : 'none';
  document.getElementById('subTrendBtn').classList.toggle('active', sub==='trend');
  document.getElementById('subChainBtn').classList.toggle('active', sub==='chain');
}

function jumpSector(sec){
  document.getElementById('secFilter').value = sec;
  switchTab('scan', document.querySelectorAll('.tab-btn')[0]);
  renderScan();
}

function openChart(sym, platform){
  if(navigator.clipboard) navigator.clipboard.writeText(sym).catch(()=>{});
  const url = platform === 'dhan' ? 'https://tv.dhan.co/' : 'https://trade.fyers.in/';
  window.open(url, '_blank');
}

function fmtNum(n){
  const abs = Math.abs(n), sign = n < 0 ? '-' : (n > 0 ? '+' : '');
  if(abs >= 1e7) return sign + (abs/1e7).toFixed(2) + ' Cr';
  if(abs >= 1e5) return sign + (abs/1e5).toFixed(2) + ' L';
  if(abs >= 1e3) return sign + (abs/1e3).toFixed(1) + ' K';
  return n.toString();
}
function fmtPlain(n){
  const abs = Math.abs(n);
  if(abs >= 1e7) return (abs/1e7).toFixed(2) + ' Cr';
  if(abs >= 1e5) return (abs/1e5).toFixed(2) + ' L';
  if(abs >= 1e3) return (abs/1e3).toFixed(1) + ' K';
  return n.toString();
}

function scoreClass(s){ return s<=25?'s-fall':s<=38?'s-weak':s>=75?'s-up':s>=62?'s-strong':'s-mid'; }
function tagClass(t){
  if(t.includes('EXTENDED')) return 't-warn';
  if(t.includes('FALL')) return 't-fall';
  if(t.includes('UP')) return 't-up';
  return 't-mid';
}
function buildupClass(b){
  if(b==='LONG BUILDUP') return 't-up';
  if(b==='SHORT BUILDUP') return 't-fall';
  if(b==='SHORT COVERING'||b==='LONG UNWINDING') return 't-warn';
  return 't-mid';
}
function readClass(r){ return r.includes('Calls')?'t-fall':(r.includes('Puts')?'t-up':'t-mid'); }

function renderScan(){
  const q = document.getElementById('searchBox').value.trim().toUpperCase();
  const sec = document.getElementById('secFilter').value;
  let list = ALL_STOCKS.filter(s => {
    if(sec !== 'ALL' && s.sector !== sec) return false;
    if(q && !s.sym.includes(q)) return false;
    if(FILTER === 'FALL') return s.score <= 25;
    if(FILTER === 'UP') return s.score >= 75;
    if(FILTER === 'EARLY') return s.tag === 'EARLY UP' || s.tag === 'EARLY FALL';
    return true;
  });
  list.sort((a,b) => FILTER === 'UP' ? b.score - a.score : (FILTER === 'FALL' ? a.score - b.score : Math.abs(b.score-50) - Math.abs(a.score-50)));
  const tb = document.getElementById('tblBody');
  if(!list.length){
    tb.innerHTML = `<tr><td colspan="8" style="text-align:center;padding:20px;color:#64748b">${LAST_ERR ? 'API Info: '+LAST_ERR : 'No stocks match this filter right now.'}</td></tr>`;
    return;
  }
  tb.innerHTML = list.map(s => `
    <tr>
      <td>
        <strong>${s.sym}</strong>
        <button class="tag" style="border:none;cursor:pointer;background:#e0f2fe;color:#0369a1;margin-left:4px" onclick="openChart('${s.sym}','dhan')">Dhan</button>
        <button class="tag" style="border:none;cursor:pointer;background:#ede9fe;color:#5b21b6;margin-left:2px" onclick="openChart('${s.sym}','fyers')">Fyers</button>
        ${s.ol_oh ? `<span class="tag t-warn" style="margin-left:3px">${s.ol_oh}</span>` : ''}
        <div style="font-size:10px;color:#64748b">${s.sector} • &#8377;${s.cr}Cr</div>
      </td>
      <td><span class="score-box ${scoreClass(s.score)}">${s.score}</span></td>
      <td><span class="tag ${tagClass(s.tag)}">${s.tag}</span></td>
      <td><span class="tag ${buildupClass(s.buildup)}">${s.buildup}</span></td>
      <td class="${s.oi_pct>=0?'pos':'neg'}">${s.oi_pct>0?'+':''}${s.oi_pct}%</td>
      <td class="${s.alpha>=0?'pos':'neg'}">${s.alpha>0?'+':''}${s.alpha}%</td>
      <td class="${s.atp_diff>=0?'pos':'neg'}">${s.atp_diff>0?'+':''}${s.atp_diff}%</td>
      <td><strong>&#8377;${s.ltp}</strong> <span class="${s.chp>=0?'pos':'neg'}" style="font-size:11px">(${s.chp>0?'+':''}${s.chp}%)</span></td>
    </tr>`).join('');
}

function renderSectors(){
  const tb = document.getElementById('secBody');
  if(!ALL_SECTORS.length) return;
  tb.innerHTML = ALL_SECTORS.map(sec => `
    <tr style="cursor:pointer" onclick="jumpSector('${sec.name}')">
      <td><strong>${sec.name}</strong> <span style="font-size:10px;color:#64748b">(${sec.count})</span></td>
      <td><span class="score-box ${scoreClass(sec.avg)}">${sec.avg}</span></td>
      <td class="${sec.avg_chp>=0?'pos':'neg'}">${sec.avg_chp>0?'+':''}${sec.avg_chp}%</td>
      <td><span class="pos">${sec.adv}</span> / <span class="neg">${sec.dec}</span></td>
      <td class="pos" style="font-size:12px">${sec.top_up}</td>
      <td class="neg" style="font-size:12px">${sec.top_dn}</td>
    </tr>`).join('');
}

async function fetchScan(){
  document.getElementById('metaInfo').innerText = 'Scanning 218 Cash + Futures OI + VWAP + Nifty Alpha...';
  try{
    const r = await fetch('/api/scan');
    const d = await r.json();
    if(d.error === 'NOT_CONNECTED') return;
    ALL_STOCKS = d.stocks || [];
    ALL_SECTORS = d.sectors || [];
    LAST_ERR = d.debug_err || '';
    document.getElementById('metaInfo').innerText = `${d.count} F&O Stocks • Nifty ${d.nifty_chp>0?'+':''}${d.nifty_chp}% • Updated ${d.time} IST (Auto-refresh: 4 min)`;
    const sel = document.getElementById('secFilter');
    if(sel.options.length <= 1 && ALL_SECTORS.length){
      ALL_SECTORS.forEach(s => { const o = document.createElement('option'); o.value = s.name; o.text = s.name; sel.add(o); });
    }
    renderScan();
    renderSectors();
  }catch(e){}
}

async function fetchOI(userChanged){
  const expSel = document.getElementById('expSelect');
  const expVal = expSel.value || '';
  const sc = document.getElementById('strikeSelect').value || '5';
  try{
    const r = await fetch(`/api/oi?index=${CUR_IDX}&expiry=${encodeURIComponent(expVal)}&strikes=${sc}&interval=${INT_MIN}`);
    const d = await r.json();
    if(d.error){ document.getElementById('oiMeta').innerText = `Status: ${d.error}`; return; }
    if(!userChanged && d.expiries && d.expiries.length && expSel.options.length <= 1){
      expSel.innerHTML = d.expiries.map(e => `<option value="${e.expiry}" ${e.expiry==d.selected_expiry?'selected':''}>Exp: ${e.date}</option>`).join('');
    }
    document.getElementById('oiMeta').innerText = `Newest first • ${d.strike_total} strikes around ${d.atm} • Sup ${d.max_pe} / Res ${d.max_ce} • Updated ${d.time} IST`;
    document.getElementById('oiSummary').innerHTML = `
      <div class="stat-box"><div class="stat-lbl">Call OI Added</div><div class="stat-val neg">${fmtNum(d.tot_ce_chg)}</div><div class="stat-sub">${d.strike_total} strikes around ${d.atm}</div></div>
      <div class="stat-box"><div class="stat-lbl">Put OI Added</div><div class="stat-val pos">${fmtNum(d.tot_pe_chg)}</div><div class="stat-sub">since the last close</div></div>
      <div class="stat-box"><div class="stat-lbl">Put - Call</div><div class="stat-val ${d.diff>=0?'pos':'neg'}">${fmtNum(d.diff)}</div><div class="stat-sub">${d.reading}</div></div>
      <div class="stat-box"><div class="stat-lbl">Change PCR</div><div class="stat-val">${d.chg_pcr !== null ? d.chg_pcr : '-'}</div><div class="stat-sub">Total PCR: ${d.pcr}</div></div>
      <div class="stat-box"><div class="stat-lbl">${d.index} Now</div><div class="stat-val">${d.spot}</div><div class="stat-sub ${d.spot_chp>=0?'pos':'neg'}">${d.spot_chp>0?'+':''}${d.spot_chp}% today</div></div>
    `;
    document.getElementById('trendBody').innerHTML = (d.trending||[]).map(t => `
      <tr>
        <td style="font-weight:700">${t.time}</td><td>${t.spot}</td>
        <td class="neg">${fmtNum(t.ce_chg)}</td><td class="pos">${fmtNum(t.pe_chg)}</td>
        <td class="${t.diff>=0?'pos':'neg'}">${fmtNum(t.diff)}</td>
        <td class="${t.since_last>=0?'pos':'neg'}">${fmtNum(t.since_last)}</td>
        <td style="font-weight:700">${t.pcr}</td><td><span class="tag ${readClass(t.reading)}">${t.reading}</span></td>
      </tr>`).join('');

    const maxChg = Math.max(1, ...d.rows.map(x => Math.max(Math.abs(x.ce_chg), Math.abs(x.pe_chg))));
    document.getElementById('oiBody').innerHTML = d.rows.map(row => {
      const ceW = Math.min(100, Math.round((Math.abs(row.ce_chg)/maxChg)*100));
      const peW = Math.min(100, Math.round((Math.abs(row.pe_chg)/maxChg)*100));
      return `
      <tr class="${row.strike===d.atm?'atm-row':''}">
        <td>${row.ce_ltp}</td><td style="color:#475569">${fmtPlain(row.ce_oi)}</td>
        <td><span class="${row.ce_chg>=0?'neg':'pos'}">${fmtNum(row.ce_chg)}</span><div class="bar-wrap"><div class="bar-ce" style="width:${ceW}%"></div></div></td>
        <td style="text-align:center;font-weight:800;background:#f8fafc">${row.strike}</td>
        <td><span class="${row.pe_chg>=0?'pos':'neg'}">${fmtNum(row.pe_chg)}</span><div class="bar-wrap"><div class="bar-pe" style="width:${peW}%"></div></div></td>
        <td style="color:#475569">${fmtPlain(row.pe_oi)}</td><td>${row.pe_ltp}</td>
      </tr>`;
    }).join('');
  }catch(e){}
}

fetchScan();
setInterval(() => { if(ACTIVE_TAB === 'scan' || ACTIVE_TAB === 'sector') fetchScan(); }, 240000);
setInterval(() => { if(ACTIVE_TAB === 'oi') fetchOI(false); }, 60000);
</script>
</body>
</html>"""

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
