"""Flask tab at /o930: 9:30 continuation / reversal scores (Quota-Safe & v9.5 Integrated)."""
import os
import time
import threading
from datetime import datetime
import joblib
import numpy as np
from flask import Blueprint, Response, jsonify, send_file
import train as T

def init(api, fno, sector, connected, admin=lambda: True, api_usage=None, is_trading_day=None):
    bp = Blueprint("o930", __name__)
    S = {
        "ctx": {}, "ctx_date": "", "scan_date": "", "bars": {}, "busy": "", "msg": "Ready",
        "cont": [], "rev": [], "report": [], "at": "", "checked": 0.0
    }
    clock = lambda: datetime.now(T.IST).strftime("%H:%M:%S")
    say = lambda m: S.update(msg=m)

    def under_cap(max_calls=4200):
        if not api_usage:
            return True
        return (time.time() >= api_usage.get("limit_hit_until", 0)) and (api_usage.get("count", 0) < max_calls)

    def trading_day():
        dt = datetime.now(T.IST)
        if is_trading_day:
            return is_trading_day(dt)
        return dt.weekday() < 5

    def quotes(syms):
        names = [T.NIFTY if s == "NIFTY" else f"NSE:{s}-EQ" for s in syms]
        out = {}
        for i in range(0, len(names), 50):
            for it in api("/data/quotes", symbols=",".join(names[i:i + 50])).get("d", []):
                key = "NIFTY" if it["n"] == T.NIFTY else it["n"][4:-3]
                out[key] = it.get("v", {})
        return out

    def prepare():
        if not under_cap(4100):
            return say("Paused: FYERS API quota near daily limit")
        day, ctx, bars = T.today(), {}, {}
        syms = ["NIFTY"] + sorted(fno())
        for n, s in enumerate(syms):
            if not under_cap(4300):
                say(f"Stopped prepare early at {n}/{len(syms)} to protect FYERS quota")
                break
            say(f"Preparing {n + 1}/{len(syms)} ({s})")
            hist = T.history(api, T.NIFTY if s == "NIFTY" else f"NSE:{s}-EQ", 40, 40)
            past = [T.summary(hist[d]) for d in sorted(hist) if d < day]
            if len(past) >= 21:
                ctx[s] = T.context(past)
            if day in hist and clock() >= "09:30:00":
                bars[s] = tuple(hist[day][0][1:])
        S.update(ctx=ctx, bars=bars, ctx_date=day, msg=f"Context ready for {len(ctx)} symbols")

    def scan():
        if not os.path.exists(T.MODEL):
            return say("Train the model first (click Train model once & save model930.joblib to GitHub)")
        if not under_cap(4300):
            return say("Paused: FYERS API quota near daily limit")
        if clock() < "09:30:00":
            return say("Wait until 9:30 AM IST")
        if S["ctx_date"] != T.today():
            prepare()
        if clock() <= "09:31:30":  # quote day-range is still the opening candle
            for s, v in quotes(list(S["ctx"])).items():
                if v.get("lp"):
                    S["bars"][s] = (
                        float(v["open_price"]), float(v["high_price"]),
                        float(v["low_price"]), float(v["lp"]), float(v.get("volume", 0) or 0)
                    )
        elif len(S["bars"]) < 0.8 * len(S["ctx"]):
            prepare()  # late start: read the 9:15 candle from history
        bars, ctx = S["bars"], S["ctx"]
        if "NIFTY" not in bars or "NIFTY" not in ctx:
            return say("No opening candle today (holiday or data error)")
        n = bars["NIFTY"]
        nifty = ((n[0] / ctx["NIFTY"]["pc"] - 1.0) * 100.0, (n[3] / n[0] - 1.0) * 100.0)
        items = [(s, bars[s], ctx[s]) for s in ctx if s in bars and s != "NIFTY"]
        if not items:
            return say("No stock opening candles available")
        saved = joblib.load(T.MODEL)
        X, meta = T.features(items, nifty, sector)
        P = T.predict(saved["m"], X)
        for side, k in (("cont", 1), ("rev", 2)):
            picks = []
            for i in T.top_indices(P, k, 5):
                m = meta[i]
                e = m["d"] if side == "cont" else -m["d"]  # trade direction
                picks.append({
                    "sym": m["sym"], "move": "Up" if m["d"] == 1 else "Down", "e": e,
                    "side": "CE" if e == 1 else "PE", "cont": round(float(P[i, 1]) * 100),
                    "rev": round(float(P[i, 2]) * 100), "tags": m["tags"],
                    "trig": m["h"] if e == 1 else m["l"], "stop": m["l"] if e == 1 else m["h"],
                    "status": "Waiting", "oi": None, "opt": "–"
                })
            S[side] = picks
        S.update(report=saved.get("report", []), scan_date=T.today(), at=clock(), msg="Checking Futures OI & Options")
        futs = fno()
        for p in S["cont"] + S["rev"]:
            # 1. Futures OI check (isolated so option-chain errors don't wipe Futures OI)
            try:
                if p["sym"] in futs:
                    d = next(iter(api("/data/depth", symbol=futs[p["sym"]], ohlcv_flag=1)["d"].values()))
                    oi_val, prev_oi = float(d.get("oi") or 0), float(d.get("pdoi") or 0)
                    if prev_oi > 0:
                        p["oi"] = round((oi_val / prev_oi - 1.0) * 100.0, 2)
            except Exception as ex:
                print("confirm fut_oi", p["sym"], ex)
            # 2. Stock option-chain OI bias check
            try:
                chain = api(
                    "/data/options-chain-v3", symbol=f"NSE:{p['sym']}-EQ", strikecount=5, timestamp=""
                ).get("data", {}).get("optionsChain", [])
                if chain:
                    ce = sum(float(o.get("oich", 0) or 0) for o in chain if o.get("option_type") == "CE")
                    pe = sum(float(o.get("oich", 0) or 0) for o in chain if o.get("option_type") == "PE")
                    bias = p["e"] * (pe - ce) / max(abs(pe) + abs(ce), 1.0)
                    p["opt"] = "Supports" if bias > 0.15 else ("Against" if bias < -0.15 else "Flat")
            except Exception as ex:
                print("confirm opt_chain", p["sym"], ex)
        say("Done")

    def start(name, fn):
        if S["busy"] or not connected():
            return
        S["busy"] = name

        def work():
            try:
                fn()
            except Exception as ex:
                say(f"{name} failed: {ex}")
            finally:
                S["busy"] = ""
        threading.Thread(target=work, daemon=True).start()

    def do_train():
        if not under_cap(3600):
            return say("Need ~900 API calls to train — run tomorrow morning with fresh FYERS quota")
        S["report"] = T.train(api, sorted(fno()), sector, say)
        say("Model saved (model930.joblib). Download it and commit to GitHub.")

    def check_status():
        picks = S["cont"] + S["rev"]
        if (not picks or S["busy"] or S["scan_date"] != T.today() or time.time() - S["checked"] < 90
                or not connected() or not under_cap(4400) or not trading_day() or clock() > "15:30:00"):
            return
        S["checked"] = time.time()
        q = quotes([p["sym"] for p in picks])
        for p in picks:
            lp = q.get(p["sym"], {}).get("lp")
            if not lp or p["status"] == "Invalid":
                continue
            lp = float(lp)
            if p["e"] * (lp - p["stop"]) < 0:
                p["status"] = "Invalid"
            elif p["e"] * (lp - p["trig"]) > 0:
                p["status"] = "Triggered"

    def auto():
        while True:
            try:
                t = clock()
                # Quota-safe: only auto-prepare at 8:45 AM if trained model930.joblib actually exists!
                if trading_day() and connected() and os.path.exists(T.MODEL) and under_cap(4100):
                    if "08:45:00" <= t < "09:25:00" and S["ctx_date"] != T.today():
                        start("prepare", prepare)
                    elif "09:30:03" <= t <= "09:31:00" and S["scan_date"] != T.today():
                        start("scan", scan)
            except Exception as ex:
                print("o930 auto", ex)
            time.sleep(10)

    @bp.route("/o930")
    def page():
        return Response(PAGE, mimetype="text/html")

    @bp.route("/o930/data")
    def data():
        try:
            check_status()
        except Exception as ex:
            print("o930 status", ex)
        out = {k: S[k] for k in ("busy", "msg", "cont", "rev", "report", "at", "scan_date")}
        out["has_model"] = os.path.exists(T.MODEL)
        out["api_count"] = api_usage.get("count", 0) if api_usage else None
        return jsonify(out)

    @bp.route("/o930/run/<job>", methods=["POST"])
    def run(job):
        if not admin():
            return jsonify(error="Admin only"), 403
        jobs = {"prepare": prepare, "scan": scan, "train": do_train}
        if job in jobs:
            start(job, jobs[job])
        return jsonify(ok=True)

    @bp.route("/o930/model")
    def model():
        if not admin() or not os.path.exists(T.MODEL):
            return "Not available", 404
        return send_file(os.path.abspath(T.MODEL), as_attachment=True)

    threading.Thread(target=auto, daemon=True).start()
    return bp

PAGE = """<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>QuantFlow • 9:30 Radar</title>
<style>
  *{box-sizing:border-box;font-family:system-ui,-apple-system,sans-serif}
  body{margin:0;background:#f4f6f9;color:#111827;font-variant-numeric:tabular-nums}
  header{background:#0f172a;color:#fff;padding:10px 14px;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px}
  .brand{font-weight:800;font-size:16px}.brand span{color:#38bdf8}
  .wrap{max-width:1120px;margin:0 auto;padding:12px}
  .card{background:#fff;border-radius:12px;padding:14px;box-shadow:0 1px 4px rgba(0,0,0,.07);margin-bottom:12px}
  .btn,a.btn{border:none;padding:7px 11px;border-radius:8px;font-weight:700;font-size:12px;cursor:pointer;background:#e2e8f0;color:#1e293b;text-decoration:none;display:inline-block}
  .btn.pri{background:#0284c7;color:#fff}.btn.dark{background:#334155;color:#fff}
  .x{overflow-x:auto}table{border-collapse:collapse;white-space:nowrap;width:100%;font-size:12.5px}
  th{text-align:left;padding:8px 7px;background:#f8fafc;color:#475569;font-size:11px;text-transform:uppercase;border-bottom:1px solid #e2e8f0}
  td{padding:8px 7px;border-bottom:1px solid #f1f5f9}
  .tag{font-size:10.5px;font-weight:800;padding:3px 8px;border-radius:99px;display:inline-block}
  .t-up{background:#dcfce7;color:#15803d}.t-fall{background:#fee2e2;color:#b91c1c}.t-mid{background:#f1f5f9;color:#475569}.t-warn{background:#fef3c7;color:#92400e}
  .sym-link{color:#0f172a;text-decoration:none;font-weight:800}.sym-link:hover{color:#0284c7;text-decoration:underline}
</style>
<header>
  <div class="brand">Quant<span>Flow</span> • 9:30 Radar</div>
  <div style="display:flex;gap:6px;align-items:center;flex-wrap:wrap">
    <span id="apiB" class="tag" style="background:#334155;color:#e2e8f0">API: –</span>
    <a class="btn dark" href="/">&#8592; Home (v9.5)</a>
    <a class="btn dark" href="/pro">&#9889; Trade Desk</a>
  </div>
</header>
<div class="wrap">
  <div class="card">
    <div style="display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:8px">
      <button class="btn" onclick="run('prepare')">1. Prepare Context</button>
      <button class="btn pri" onclick="run('scan')">2. Scan 9:30</button>
      <button class="btn" style="background:#7c3aed;color:#fff" onclick="run('train')">Train Model (~880 API calls)</button>
      <a id="dlBtn" class="btn" href="/o930/model" style="display:none">Download model930.joblib</a>
      <span id="modTag" class="tag t-mid" style="margin-left:auto">Checking model...</span>
    </div>
    <div id="m" style="font-size:12px;color:#0284c7;font-weight:700">Loading...</div>
    <div id="r" style="font-size:12px;color:#475569;margin-top:6px"></div>
  </div>
  <div id="t"></div>
</div>
<script>
const $=i=>document.getElementById(i);
const sTag=s=>s==='Triggered'?'<span class="tag t-up">Triggered</span>':s==='Invalid'?'<span class="tag t-fall">Invalid</span>':'<span class="tag t-warn">Waiting</span>';
const oTag=o=>o==='Supports'?'<span class="tag t-up">Supports</span>':o==='Against'?'<span class="tag t-fall">Against</span>':`<span class="tag t-mid">${o||'–'}</span>`;
const table=(title,a)=>`<div class="card"><h3 style="margin:0 0 10px;font-size:14.5px">${title}</h3><div class="x"><table><thead><tr>${['Stock (TV)','15m Move','Buy','Cont %','Rev %','Setup','Trigger','Stop','Status','Fut OI %','Options'].map(h=>`<th>${h}</th>`).join('')}</tr></thead><tbody>${a.map(p=>`<tr><td><a class="sym-link" href="https://in.tradingview.com/chart/?symbol=NSE%3A${encodeURIComponent(p.sym)}" target="_blank">${p.sym}</a></td><td>${p.move}</td><td><span class="tag ${p.side==='CE'?'t-up':'t-fall'}">${p.side}</span></td><td><b>${p.cont}%</b></td><td><b>${p.rev}%</b></td><td style="font-size:11.5px">${p.tags||'–'}</td><td><b>${(p.e==1?'Above ':'Below ')+p.trig}</b></td><td>${p.stop}</td><td>${sTag(p.status)}</td><td>${p.oi!=null?(p.oi>0?'+':'')+p.oi+'%':'–'}</td><td>${oTag(p.opt)}</td></tr>`).join('')}</tbody></table></div></div>`;
async function load(){
  if(document.hidden) return;
  const r=await fetch('/o930/data');
  if(r.status===401){location.href='/login';return;}
  const d=await r.json();
  if(d.api_count!=null) $('apiB').textContent=`API: ${d.api_count}/5k`;
  $('modTag').textContent=d.has_model?'Model Loaded':'No Model (Train Once)';
  $('modTag').className='tag '+(d.has_model?'t-up':'t-warn');
  $('dlBtn').style.display=d.has_model?'inline-block':'none';
  $('m').textContent=d.msg+(d.at?' | List from '+d.scan_date+' '+d.at:'');
  $('r').innerHTML=(d.report||[]).map(x=>`<div>&#8226; ${x}</div>`).join('');
  $('t').innerHTML=d.cont&&d.cont.length?table('🟢 Continuation (Top 5)',d.cont)+table('🔄 Reversal (Top 5)',d.rev):'';
}
async function run(j){await fetch('/o930/run/'+j,{method:'POST'});load();}
load();setInterval(load,10000);
</script>"""
