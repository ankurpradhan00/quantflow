import os, json, re, hashlib
from datetime import datetime, timedelta
from flask import Flask, request, redirect, jsonify, render_template_string
import requests

app = Flask(__name__)
CONFIG_FILE = "fyers_config.json"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"

SECTOR_MAP = {
    "HDFCBANK":"BANK","ICICIBANK":"BANK","SBIN":"BANK","KOTAKBANK":"BANK","AXISBANK":"BANK","INDUSINDBK":"BANK","BANKBARODA":"BANK","PNB":"BANK","CANBK":"BANK","AUBANK":"BANK","FEDERALBNK":"BANK","IDFCFIRSTB":"BANK","BANDHANBNK":"BANK",
    "TCS":"IT","INFY":"IT","HCLTECH":"IT","WIPRO":"IT","TECHM":"IT","LTIM":"IT","PERSISTENT":"IT","COFORGE":"IT","MPHASIS":"IT","LTTS":"IT",
    "TATAMOTORS":"AUTO","M&M":"AUTO","MARUTI":"AUTO","BAJAJ-AUTO":"AUTO","EICHERMOT":"AUTO","HEROMOTOCO":"AUTO","TVSMOTOR":"AUTO","ASHOKLEY":"AUTO","BHARATFORG":"AUTO","MOTHERSON":"AUTO","BOSCHLTD":"AUTO",
    "SUNPHARMA":"PHARMA","DRREDDY":"PHARMA","CIPLA":"PHARMA","DIVISLAB":"PHARMA","LUPIN":"PHARMA","AUROPHARMA":"PHARMA","BIOCON":"PHARMA","ALKEM":"PHARMA","TORNTPHARM":"PHARMA","ZYDUSLIFE":"PHARMA","GLENMARK":"PHARMA",
    "RELIANCE":"ENERGY","ONGC":"ENERGY","NTPC":"ENERGY","POWERGRID":"ENERGY","COALINDIA":"ENERGY","BPCL":"ENERGY","IOC":"ENERGY","GAIL":"ENERGY","TATAPOWER":"ENERGY","ADANIGREEN":"ENERGY","PFC":"ENERGY","RECLTD":"ENERGY",
    "TATASTEEL":"METAL","JSWSTEEL":"METAL","HINDALCO":"METAL","VEDL":"METAL","JINDALSTEL":"METAL","NMDC":"METAL","SAIL":"METAL","NATIONALUM":"METAL",
    "ITC":"FMCG","HINDUNILVR":"FMCG","NESTLEIND":"FMCG","BRITANNIA":"FMCG","TATACONSUM":"FMCG","DABUR":"FMCG","GODREJCP":"FMCG","MARICO":"FMCG","COLPAL":"FMCG","UBL":"FMCG",
    "BAJFINANCE":"FINANCE","BAJAJFINSV":"FINANCE","CHOLAFIN":"FINANCE","SHRIRAMFIN":"FINANCE","MUTHOOTFIN":"FINANCE","SBILIFE":"FINANCE","HDFCLIFE":"FINANCE","ICICIGI":"FINANCE","JIOFIN":"FINANCE","LICHSGFIN":"FINANCE","MANAPPURAM":"FINANCE",
    "LT":"INFRA","ULTRACEMCO":"INFRA","GRASIM":"INFRA","AMBUJACEM":"INFRA","ACC":"INFRA","SHREECEM":"INFRA","DLF":"INFRA","GODREJPROP":"INFRA","OBEROIRLTY":"INFRA","ADANIPORTS":"INFRA","ADANIENT":"INFRA","HAL":"INFRA","BEL":"INFRA","BHEL":"INFRA"
}

FNO_CACHE = {"symbols": [], "date": ""}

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

def get_fno_symbols():
    today = ist_now().strftime("%Y-%m-%d")
    if FNO_CACHE["symbols"] and FNO_CACHE["date"] == today:
        return FNO_CACHE["symbols"]
    try:
        r = requests.get("https://public.fyers.in/sym_details/NSE_FO.csv", headers={"User-Agent": UA}, timeout=15)
        found = set(re.findall(r"NSE:([A-Z0-9&-]+?)\d{2}[A-Z]{3}FUT", r.text))
        exclude = {"NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "NIFTYNXT50"}
        syms = sorted([s for s in found if s not in exclude])
        if len(syms) > 50:
            FNO_CACHE["symbols"] = syms
            FNO_CACHE["date"] = today
            return syms
    except Exception:
        pass
    return sorted(list(SECTOR_MAP.keys()))

def calc_flow_score(v):
    lp = float(v.get("lp", 0) or 0)
    op = float(v.get("open_price", lp) or lp)
    hi = float(v.get("high_price", lp) or lp)
    lo = float(v.get("low_price", lp) or lp)
    chp = float(v.get("chp", 0) or 0)
    if lp <= 0:
        return 50
    rng = max(hi - lo, 0.01)
    pos_in_range = (lp - lo) / rng
    open_move = (lp - op) / max(op, 1) * 100
    open_score = max(0.0, min(1.0, (open_move + 2.5) / 5.0))
    chp_score = max(0.0, min(1.0, (chp + 3.5) / 7.0))
    score = (pos_in_range * 50) + (open_score * 30) + (chp_score * 20)
    return int(round(max(1, min(99, score))))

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
    syms = get_fno_symbols()
    headers = {
        "Authorization": f"{cfg['app_id']}:{cfg['access_token']}",
        "User-Agent": UA,
        "Accept": "application/json"
    }
    stocks = []
    last_err = ""
    for i in range(0, len(syms), 50):
        batch = [f"NSE:{s}-EQ" for s in syms[i:i+50]]
        try:
            resp = requests.get("https://api-t1.fyers.in/data/quotes", params={"symbols": ",".join(batch)}, headers=headers, timeout=12)
            if resp.status_code != 200:
                last_err = f"HTTP {resp.status_code}: {resp.text[:120]}"
                continue
            r = resp.json()
            if r.get("s") == "ok" and r.get("d"):
                for item in r["d"]:
                    v = item.get("v", {})
                    name = item.get("n", "").replace("NSE:", "").replace("-EQ", "")
                    if not name or not v.get("lp"):
                        continue
                    score = calc_flow_score(v)
                    lp = float(v.get("lp", 0))
                    op = float(v.get("open_price", lp))
                    hi = float(v.get("high_price", lp))
                    lo = float(v.get("low_price", lp))
                    chp = round(float(v.get("chp", 0)), 2)
                    vol = int(v.get("volume", 0) or 0)
                    tag = "ONE-WAY FALL" if score <= 20 else ("ONE-WAY UP" if score >= 80 else ("WEAK" if score <= 38 else ("STRONG" if score >= 62 else "NEUTRAL")))
                    stocks.append({
                        "sym": name, "sector": SECTOR_MAP.get(name, "OTHER"),
                        "ltp": round(lp, 2), "chp": chp, "open": round(op, 2),
                        "high": round(hi, 2), "low": round(lo, 2),
                        "vol": vol, "score": score, "tag": tag
                    })
            else:
                last_err = str(r.get("message", r))[:120]
        except Exception as e:
            last_err = str(e)[:120]
            continue
    sec_agg = {}
    for s in stocks:
        sec = s["sector"]
        if sec == "OTHER": continue
        sec_agg.setdefault(sec, []).append(s["score"])
    sectors = sorted([{"name": k, "avg": round(sum(v)/len(v), 1), "count": len(v)} for k, v in sec_agg.items()], key=lambda x: x["avg"], reverse=True)
    return jsonify({"time": ist_now().strftime("%H:%M:%S"), "count": len(stocks), "stocks": stocks, "sectors": sectors, "debug_err": last_err})

HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>QuantFlow IN — Live 218 F&O Scanner</title>
<style>
  *{box-sizing:border-box;font-family:system-ui,-apple-system,sans-serif}
  body{margin:0;background:#f4f6f9;color:#111827}
  header{background:#0f172a;color:#fff;padding:12px 16px;display:flex;justify-content:space-between;align-items:center;position:sticky;top:0;z-index:10}
  .brand{font-weight:800;font-size:18px;letter-spacing:.3px}.brand span{color:#38bdf8}
  .badge{font-size:12px;padding:4px 10px;border-radius:99px;font-weight:700}
  .ok{background:#16a34a;color:#fff}.off{background:#dc2626;color:#fff}
  .wrap{max-width:1100px;margin:0 auto;padding:12px}
  .card{background:#fff;border-radius:12px;padding:14px;box-shadow:0 1px 4px rgba(0,0,0,.07);margin-bottom:12px}
  .sec-grid{display:flex;gap:8px;overflow-x:auto;padding-bottom:4px}
  .sec-pill{min-width:98px;padding:8px 10px;border-radius:10px;background:#f8fafc;border:1px solid #e2e8f0;text-align:center;cursor:pointer}
  .sec-pill.active{border-color:#0284c7;background:#e0f2fe}
  .sec-name{font-size:11px;font-weight:700;color:#475569}.sec-val{font-size:16px;font-weight:800;margin-top:2px}
  .controls{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:10px}
  .btn{border:none;padding:8px 12px;border-radius:8px;font-weight:700;font-size:13px;cursor:pointer;background:#e2e8f0;color:#1e293b}
  .btn.active{background:#0f172a;color:#fff}
  .btn.fall.active{background:#dc2626;color:#fff}
  .btn.up.active{background:#16a34a;color:#fff}
  input[type=text],input[type=password]{padding:8px 10px;border:1px solid #cbd5e1;border-radius:8px;font-size:14px}
  table{width:100%;border-collapse:collapse;font-size:13px}
  th{text-align:left;padding:9px 8px;background:#f8fafc;color:#475569;font-size:11px;text-transform:uppercase;border-bottom:1px solid #e2e8f0;position:sticky;top:48px}
  td{padding:9px 8px;border-bottom:1px solid #f1f5f9}
  tr:hover{background:#f8fafc}
  .score-box{display:inline-block;min-width:36px;text-align:center;padding:3px 7px;border-radius:6px;font-weight:800;color:#fff}
  .s-fall{background:#dc2626}.s-weak{background:#f97316}.s-mid{background:#64748b}.s-strong{background:#22c55e}.s-up{background:#15803d}
  .tag{font-size:10px;font-weight:800;padding:3px 6px;border-radius:5px}
  .t-fall{background:#fee2e2;color:#b91c1c}.t-up{background:#dcfce7;color:#15803d}.t-mid{background:#f1f5f9;color:#475569}
  .pos{color:#15803d;font-weight:700}.neg{color:#dc2626;font-weight:700}
</style>
</head>
<body>
<header>
  <div class="brand">Quant<span>Flow</span> IN</div>
  <div style="display:flex;gap:8px;align-items:center">
    <span id="statusBadge" class="badge {{ 'ok' if connected else 'off' }}">{{ 'FYERS LIVE' if connected else 'NOT CONNECTED' }}</span>
    <button class="btn" style="padding:5px 10px;font-size:12px" onclick="document.getElementById('loginBox').style.display='block'">Fyers Login</button>
  </div>
</header>

<div class="wrap">
  <div id="loginBox" class="card" style="display:{{ 'none' if connected else 'block' }}">
    <h3 style="margin:0 0 8px">Connect Fyers API</h3>
    <form action="/save_keys" method="POST" style="display:flex;flex-wrap:wrap;gap:8px">
      <input type="text" name="app_id" placeholder="App ID (e.g. XY12345-100)" value="{{ app_id }}" required style="flex:1;min-width:200px">
      <input type="password" name="secret_id" placeholder="Secret ID" value="{{ secret_id }}" required style="flex:1;min-width:200px">
      <button type="submit" class="btn active" style="background:#0284c7">Save &amp; Login with Fyers</button>
    </form>
  </div>

  <div class="card">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px">
      <strong style="font-size:13px">NSE SECTOR FLOW (Click to filter)</strong>
      <span id="metaInfo" style="font-size:12px;color:#64748b">Waiting for data...</span>
    </div>
    <div id="secGrid" class="sec-grid"></div>
  </div>

  <div class="card">
    <div class="controls">
      <button class="btn fall active" onclick="setFilter('FALL',this)">One-Way Fall (&le;20)</button>
      <button class="btn up" onclick="setFilter('UP',this)">One-Way Up (&ge;80)</button>
      <button class="btn" onclick="setFilter('ALL',this)">All F&O</button>
      <input type="text" id="searchBox" placeholder="Search stock..." oninput="render()" style="margin-left:auto;width:160px">
    </div>
    <div style="overflow-x:auto">
      <table>
        <thead><tr><th>Stock</th><th>Flow Score</th><th>Signal</th><th>LTP</th><th>% Chg</th><th>Open</th><th>Low / High</th></tr></thead>
        <tbody id="tblBody"><tr><td colspan="7" style="text-align:center;padding:24px;color:#64748b">Fyers Login korle ekhane live 218 F&O stock dekhabe...</td></tr></tbody>
      </table>
    </div>
  </div>
</div>

<script>
let ALL_STOCKS = [], FILTER = 'FALL', SEL_SEC = 'ALL', LAST_ERR = '';
function setFilter(f, btn){
  FILTER = f;
  document.querySelectorAll('.controls .btn').forEach(b=>b.classList.remove('active'));
  btn.classList.add('active');
  render();
}
function setSec(s){ SEL_SEC = (SEL_SEC === s ? 'ALL' : s); render(); }
function scoreClass(s){ return s<=20?'s-fall':s<=38?'s-weak':s>=80?'s-up':s>=62?'s-strong':'s-mid'; }
function tagClass(t){ return t==='ONE-WAY FALL'?'t-fall':t==='ONE-WAY UP'?'t-up':'t-mid'; }

function render(){
  const q = document.getElementById('searchBox').value.trim().toUpperCase();
  let list = ALL_STOCKS.filter(s => {
    if(SEL_SEC !== 'ALL' && s.sector !== SEL_SEC) return false;
    if(q && !s.sym.includes(q)) return false;
    if(FILTER === 'FALL') return s.score <= 25;
    if(FILTER === 'UP') return s.score >= 75;
    return true;
  });
  list.sort((a,b) => FILTER === 'UP' ? b.score - a.score : a.score - b.score);
  const tb = document.getElementById('tblBody');
  if(!list.length){
    tb.innerHTML = `<tr><td colspan="7" style="text-align:center;padding:20px;color:#64748b">${LAST_ERR ? 'API Info: ' + LAST_ERR : 'No stocks match this filter right now.'}</td></tr>`;
    return;
  }
  tb.innerHTML = list.map(s => `
    <tr>
      <td><strong>${s.sym}</strong><div style="font-size:10px;color:#64748b">${s.sector}</div></td>
      <td><span class="score-box ${scoreClass(s.score)}">${s.score}</span></td>
      <td><span class="tag ${tagClass(s.tag)}">${s.tag}</span></td>
      <td><strong>&#8377;${s.ltp}</strong></td>
      <td class="${s.chp>=0?'pos':'neg'}">${s.chp>0?'+':''}${s.chp}%</td>
      <td>${s.open}</td>
      <td style="font-size:11px;color:#475569">${s.low} / ${s.high}</td>
    </tr>`).join('');
}

async function fetchLive(){
  try{
    const r = await fetch('/api/scan');
    const d = await r.json();
    if(d.error === 'NOT_CONNECTED') return;
    ALL_STOCKS = d.stocks || [];
    LAST_ERR = d.debug_err || '';
    document.getElementById('metaInfo').innerText = `${d.count} F&O Stocks • Updated ${d.time} IST`;
    document.getElementById('secGrid').innerHTML = (d.sectors||[]).map(sec => `
      <div class="sec-pill ${SEL_SEC===sec.name?'active':''}" onclick="setSec('${sec.name}')">
        <div class="sec-name">${sec.name}</div>
        <div class="sec-val" style="color:${sec.avg>=55?'#15803d':sec.avg<=45?'#dc2626':'#475569'}">${sec.avg}</div>
      </div>`).join('');
    render();
  }catch(e){}
}
fetchLive();
setInterval(fetchLive, 5000);
</script>
</body>
</html>"""

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
