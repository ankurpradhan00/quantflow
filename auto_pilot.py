import os
import re
import time
import base64
import hashlib
import threading
from collections import deque
from urllib.parse import urlparse, parse_qs
import requests
from flask import jsonify, render_template_string

try:
    import pyotp
except Exception:
    pyotp = None

AP_LOCK = threading.Lock()
AP_STARTED = [False]
AP_LOG = deque(maxlen=25)
AP_STATE = {
    "login_date": "",
    "prep930_date": "",
    "scan930_date": "",
    "h1_slots": set(),
    "last_login_msg": "Waiting for schedule (08:20 AM IST) or manual test",
    "last_login_at": "",
    "cooldown_until": 0.0,
    "detected_o930": {},
}

VAGATOR_BASE = "https://api-t2.fyers.in/vagator/v2"
API_BASE = "https://api-t1.fyers.in/api/v3"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0.0.0 Safari/537.36"


def _log(g, msg):
    ts = g["now"]().strftime("%H:%M:%S IST")
    line = f"[{ts}] {msg}"
    AP_LOG.appendleft(line)
    print("AUTO_PILOT:", line, flush=True)


def _get_creds(g):
    cfg = g["load_config"]()
    user_id = os.environ.get("FYERS_USER_ID", "").strip().upper()
    pin = os.environ.get("FYERS_PIN", "").strip()
    totp_key = os.environ.get("FYERS_TOTP_KEY", "").replace(" ", "").strip().upper()
    app_id = (os.environ.get("FYERS_APP_ID", "") or cfg.get("app_id", "")).strip()
    secret_id = (os.environ.get("FYERS_SECRET_ID", "") or cfg.get("secret_id", "")).strip()
    redirect_uri = (
        os.environ.get("FYERS_REDIRECT_URI", "")
        or os.environ.get("FYERS_REDIRECT_URL", "")
    ).strip()
    return {
        "user_id": user_id,
        "pin": pin,
        "totp_key": totp_key,
        "app_id": app_id,
        "secret_id": secret_id,
        "redirect_uri": redirect_uri,
    }


def _b64(val):
    return base64.b64encode(val.encode("utf-8")).decode("utf-8")


def _freeze_until_ist(g, hh, mm, ss=0):
    t = g["now"]()
    target = t.replace(hour=hh, minute=mm, second=ss, microsecond=0)
    delta = (target - t).total_seconds()
    if delta > 0:
        g["FREEZE_BG_UNTIL"][0] = max(g["FREEZE_BG_UNTIL"][0], time.time() + delta)


def fyers_totp_login(g, trigger="auto"):
    if pyotp is None:
        return False, "pyotp not installed — add 'pyotp' to requirements.txt"

    c = _get_creds(g)
    missing = [k for k, v in c.items() if not v]
    if missing:
        return False, f"Missing Render Env Vars: {', '.join(missing)}"

    sess = requests.Session()
    sess.headers.update({"User-Agent": UA, "Content-Type": "application/json"})

    try:
        # 1. Send Login OTP (v2)
        r1 = sess.post(
            f"{VAGATOR_BASE}/send_login_otp_v2",
            json={"fy_id": _b64(c["user_id"]), "app_id": "2"},
            timeout=15,
        ).json()
        rk1 = r1.get("request_key")
        if not rk1:
            return False, f"Step 1 (Client ID) failed: {str(r1)[:140]}"

        # Avoid last 3 sec of a 30s TOTP window
        rem = int(time.time()) % 30
        if rem >= 27:
            time.sleep(31 - rem)
        otp_code = pyotp.TOTP(c["totp_key"]).now()

        # 2. Verify TOTP
        r2 = sess.post(
            f"{VAGATOR_BASE}/verify_otp",
            json={"request_key": rk1, "otp": otp_code},
            timeout=15,
        ).json()
        rk2 = r2.get("request_key")
        if not rk2:
            return False, f"Step 2 (TOTP) failed — check FYERS_TOTP_KEY: {str(r2)[:140]}"

        # 3. Verify 4-digit PIN
        r3 = sess.post(
            f"{VAGATOR_BASE}/verify_pin_v2",
            json={"request_key": rk2, "identity_type": "pin", "identifier": _b64(c["pin"])},
            timeout=15,
        ).json()
        pin_token = (r3.get("data") or {}).get("access_token")
        if not pin_token:
            return False, f"Step 3 (PIN) failed — check FYERS_PIN: {str(r3)[:140]}"

        # 4. Generate Auth Code
        if "-" in c["app_id"]:
            app_prefix, app_type = c["app_id"].rsplit("-", 1)
        else:
            app_prefix, app_type = c["app_id"], "100"

        resp4 = sess.post(
            f"{API_BASE}/token",
            headers={"Authorization": f"Bearer {pin_token}", "Content-Type": "application/json", "User-Agent": UA},
            json={
                "fyers_id": c["user_id"],
                "app_id": app_prefix,
                "redirect_uri": c["redirect_uri"],
                "appType": app_type,
                "code_challenge": "",
                "state": "quantflow",
                "scope": "",
                "nonce": "",
                "response_type": "code",
                "create_cookie": True,
            },
            timeout=15,
            allow_redirects=False,
        )
        redir_url = resp4.headers.get("Location", "")
        if not redir_url:
            try:
                j4 = resp4.json()
                redir_url = j4.get("Url") or j4.get("url") or ""
            except Exception:
                j4 = {}
        auth_code = parse_qs(urlparse(redir_url).query).get("auth_code", [""])[0] if redir_url else ""
        if not auth_code:
            return False, f"Step 4 (Auth Code) failed — check FYERS_APP_ID / FYERS_REDIRECT_URI: {resp4.text[:140]}"

        # 5. Exchange Auth Code for API v3 Access Token
        app_hash = hashlib.sha256(f"{c['app_id']}:{c['secret_id']}".encode("utf-8")).hexdigest()
        r5 = sess.post(
            f"{API_BASE}/validate-authcode",
            json={"grant_type": "authorization_code", "appIdHash": app_hash, "code": auth_code},
            timeout=15,
        ).json()
        access_token = r5.get("access_token")
        if r5.get("s") != "ok" or not access_token:
            return False, f"Step 5 (Token) failed — check FYERS_SECRET_ID: {str(r5)[:140]}"

        # 6. Save token into QuantFlow config
        cfg = g["load_config"]()
        cfg["app_id"] = c["app_id"]
        cfg["secret_id"] = c["secret_id"]
        cfg["access_token"] = access_token
        cfg["token_date"] = g["today"]()
        g["save_config"](cfg)

        with g["API_USAGE_LOCK"]:
            g["API_USAGE"]["limit_hit_until"] = 0.0
            g["API_USAGE"]["last_err"] = ""

        # If before 08:30 AM IST, hold heavy preload until 08:30 AM to save API quota
        hm = g["now"]().strftime("%H:%M")
        note = ""
        if hm < "08:30":
            _freeze_until_ist(g, 8, 30, 0)
            note = " (Heavy pre-market scans queued for 08:30 AM IST)"

        g["ensure_poller_running"]()
        AP_STATE["login_date"] = g["today"]()
        msg = f"FYERS Auto-Login OK ({trigger}){note}"
        AP_STATE["last_login_msg"] = msg
        AP_STATE["last_login_at"] = g["now"]().strftime("%H:%M:%S IST")
        _log(g, msg)
        return True, msg

    except Exception as e:
        err = f"Auto-Login Error: {str(e)[:140]}"
        AP_STATE["last_login_msg"] = err
        AP_STATE["last_login_at"] = g["now"]().strftime("%H:%M:%S IST")
        _log(g, err)
        return False, err


def _admin_client(flask_app, g):
    client = flask_app.test_client()
    if g.get("APP_PASSWORD"):
        with client.session_transaction() as sess:
            sess["auth_hash"] = g["pwd_hash"]()
    return client


def _discover_o930_jobs(flask_app, g):
    if AP_STATE["detected_o930"]:
        return AP_STATE["detected_o930"]
    found = {"context": [], "scan": []}
    try:
        with _admin_client(flask_app, g) as c:
            html = c.get("/o930").get_data(as_text=True)
        jobs = []
        for m in re.findall(r"run\(\s*['\"]([a-zA-Z0-9_-]+)['\"]\s*\)", html):
            if m != "train" and m not in jobs:
                jobs.append(m)
        for j in jobs:
            jl = j.lower()
            if any(k in jl for k in ("prep", "ctx", "context")):
                found["context"].append(j)
            elif any(k in jl for k in ("scan", "930", "live")):
                found["scan"].append(j)
        if not found["context"] and jobs:
            found["context"].append(jobs[0])
        if not found["scan"] and len(jobs) >= 2:
            found["scan"].append(jobs[1])
    except Exception:
        pass
    for fb in ("context", "prepare", "prep", "prepare_context"):
        if fb not in found["context"]:
            found["context"].append(fb)
    for fb in ("scan", "scan930", "live"):
        if fb not in found["scan"]:
            found["scan"].append(fb)
    AP_STATE["detected_o930"] = found
    return found


def _trigger_o930(flask_app, g, kind):
    jobs_map = _discover_o930_jobs(flask_app, g)
    with _admin_client(flask_app, g) as c:
        for job_name in jobs_map.get(kind, []):
            resp = c.post(f"/o930/run/{job_name}")
            if resp.status_code < 400:
                body = resp.get_json(silent=True) or {}
                err = str(body.get("error") or "").lower()
                if "unknown" not in err and "invalid" not in err:
                    _log(g, f"9:30 Radar triggered: {kind} (job='{job_name}')")
                    return True
    _log(g, f"9:30 Radar trigger failed for '{kind}'")
    return False


def _wait_o930_idle(flask_app, g, max_wait=180):
    deadline = time.time() + max_wait
    time.sleep(4)
    with _admin_client(flask_app, g) as c:
        while time.time() < deadline:
            d = c.get("/o930/data").get_json(silent=True) or {}
            if not d.get("busy"):
                return True
            time.sleep(5)
    return False


def _scheduler_loop(flask_app, g):
    _log(g, "IST Auto-Pilot Scheduler started (08:20 Login -> 08:30 Pre-Market -> 08:45 Prep -> 09:30:15 Scan)")
    while True:
        try:
            t = g["now"]()
            td = t.strftime("%Y-%m-%d")
            hms = t.strftime("%H:%M:%S")
            hm = hms[:5]
            ts_now = time.time()

            if g["is_trading_day"](t):
                # 1) 08:20 - 15:35 IST: Auto-Login if not connected
                if "08:20" <= hm <= "15:35" and not g["connected"]():
                    if ts_now >= AP_STATE["cooldown_until"]:
                        ok, _ = fyers_totp_login(g, trigger="auto")
                        if not ok:
                            AP_STATE["cooldown_until"] = ts_now + 180

                if g["connected"]():
                    # 2) 08:45 - 09:28 IST: 9:30 Radar Prepare Context (once/day, after preload finishes or by 09:05)
                    if (
                        "08:45" <= hm < "09:28"
                        and AP_STATE["prep930_date"] != td
                        and os.path.exists("model930.joblib")
                    ):
                        if (not g["PRELOAD_DONE"].get("running")) or hm >= "09:05":
                            if _trigger_o930(flask_app, g, "context"):
                                AP_STATE["prep930_date"] = td

                    # 3) 09:28:30 - 09:31:30 IST: Pause other background scans so 9:30 scan has zero API clash
                    if "09:28:30" <= hms < "09:31:30":
                        _freeze_until_ist(g, 9, 32, 0)

                    # 4) 09:30:15 - 09:45:00 IST: Live 9:30 Radar Scan (exact 15s after 9:15-9:30 candle close)
                    if (
                        "09:30:15" <= hms <= "09:45:00"
                        and AP_STATE["scan930_date"] != td
                        and os.path.exists("model930.joblib")
                    ):
                        if AP_STATE["prep930_date"] != td:
                            _log(g, "9:30 Context missing — running catch-up Prepare Context first...")
                            if _trigger_o930(flask_app, g, "context"):
                                AP_STATE["prep930_date"] = td
                                _wait_o930_idle(flask_app, g, max_wait=180)
                        if _trigger_o930(flask_app, g, "scan"):
                            AP_STATE["scan930_date"] = td

                    # 5) Exact NSE 1H candle-close Sniper updates (10:16, 11:16, 12:16, 13:16, 14:16 IST)
                    hh = t.hour
                    mm = t.minute
                    slot = f"{td}_{hh}"
                    if (
                        hh in (10, 11, 12, 13, 14)
                        and 16 <= mm <= 18
                        and slot not in AP_STATE["h1_slots"]
                        and g["PRELOAD_DONE"].get("date") == td
                        and not g["H1_SNIPER"].get("running")
                    ):
                        AP_STATE["h1_slots"].add(slot)
                        g["LAST_RUN"]["h1"] = ts_now
                        g["H1_SNIPER"].update(running=True, msg=f"Auto 1H Candle Close Scan ({hh}:16 IST)...")
                        _log(g, f"Auto 1H Sniper triggered for {hh}:16 IST candle close")
                        threading.Thread(target=g["_run_serialized"], args=(g["h1_sniper_job"], False), daemon=True).start()

        except Exception as e:
            _log(g, f"Loop note: {str(e)[:120]}")
        time.sleep(10)


AP_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>QuantFlow Auto-Pilot</title>
<style>
  *{box-sizing:border-box;font-family:system-ui,-apple-system,sans-serif}
  body{margin:0;background:#f4f6f9;color:#0f172a;padding:14px}
  .wrap{max-width:760px;margin:0 auto}
  .card{background:#fff;border-radius:12px;padding:16px;box-shadow:0 1px 4px rgba(0,0,0,.08);margin-bottom:12px}
  .row{display:flex;flex-wrap:wrap;gap:8px;align-items:center;justify-content:space-between}
  .btn{border:none;padding:9px 14px;border-radius:8px;font-weight:700;font-size:13px;cursor:pointer;background:#0284c7;color:#fff;text-decoration:none}
  .tag{font-size:11px;font-weight:800;padding:3px 9px;border-radius:99px;display:inline-block}
  .ok{background:#dcfce7;color:#15803d}.off{background:#fee2e2;color:#b91c1c}.mid{background:#f1f5f9;color:#475569}
  pre{background:#0f172a;color:#e2e8f0;padding:12px;border-radius:8px;font-size:12px;overflow-x:auto;margin:0}
  table{width:100%;border-collapse:collapse;font-size:13px}
  td,th{padding:8px 6px;border-bottom:1px solid #f1f5f9;text-align:left}
</style>
</head>
<body>
<div class="wrap">
  <div class="card">
    <div class="row">
      <div>
        <h2 style="margin:0;font-size:18px">QuantFlow IST Auto-Pilot</h2>
        <div id="sub" style="font-size:12px;color:#64748b;margin-top:3px">Loading...</div>
      </div>
      <div style="display:flex;gap:8px">
        <button class="btn" onclick="testLogin()">⚡ Test FYERS Auto-Login Now</button>
        <a class="btn" style="background:#334155" href="/">Home</a>
      </div>
    </div>
    <div id="msg" style="margin-top:10px;font-size:13px;font-weight:700;color:#0284c7"></div>
  </div>
  <div class="card">
    <h3 style="margin:0 0 8px;font-size:14px">Daily Auto-Pilot Checklist (IST)</h3>
    <table id="tbl"></table>
  </div>
  <div class="card">
    <h3 style="margin:0 0 8px;font-size:14px">Recent Auto-Pilot Log</h3>
    <pre id="logs">Loading...</pre>
  </div>
</div>
<script>
async function loadStatus(){
  const r = await fetch('/api/auto_pilot/status');
  const d = await r.json();
  document.getElementById('sub').innerText = `Now: ${d.now_ist} | FYERS: ${d.connected ? 'CONNECTED' : 'NOT CONNECTED'} | pyotp: ${d.pyotp_ok ? 'OK' : 'MISSING'}`;
  document.getElementById('msg').innerText = d.last_login_msg || '';
  const envOk = Object.entries(d.env_present || {}).map(([k,v]) => `<span class="tag ${v?'ok':'off'}">${k}: ${v?'OK':'MISSING'}</span>`).join(' ');
  const td = d.today;
  document.getElementById('tbl').innerHTML = `
    <tr><th colspan="2">${envOk}</th></tr>
    <tr><td><b>08:20 AM</b> — FYERS TOTP Auto-Login</td><td><span class="tag ${d.connected?'ok':'mid'}">${d.connected?'DONE / LIVE':'PENDING'}</span></td></tr>
    <tr><td><b>08:30 AM</b> — Structure + Matrix + Regime + Reversal + 1H</td><td><span class="tag ${d.preload_done===td?'ok':'mid'}">${d.preload_done===td?'DONE':'PENDING'}</span></td></tr>
    <tr><td><b>08:45 AM</b> — 9:30 Radar Prepare Context</td><td><span class="tag ${d.prep930_date===td?'ok':'mid'}">${d.prep930_date===td?'DONE':'PENDING'}</span></td></tr>
    <tr><td><b>09:30:15 AM</b> — 9:30 Radar Live Scan (BG paused 9:28:30–9:32)</td><td><span class="tag ${d.scan930_date===td?'ok':'mid'}">${d.scan930_date===td?'DONE':'PENDING'}</span></td></tr>
    <tr><td><b>10:16–14:16</b> — 1H Candle Close Sniper</td><td><span class="tag mid">${(d.h1_slots||[]).length} done today</span></td></tr>`;
  document.getElementById('logs').innerText = (d.logs || []).join('\\n') || 'No events yet.';
}
async function testLogin(){
  document.getElementById('msg').innerText = 'Running FYERS TOTP Auto-Login...';
  const r = await fetch('/api/auto_pilot/login', {method:'POST'});
  const d = await r.json();
  document.getElementById('msg').innerText = (d.ok ? '✅ ' : '❌ ') + (d.msg || d.error || '');
  loadStatus();
}
loadStatus();
setInterval(loadStatus, 10000);
</script>
</body>
</html>"""


def init(flask_app, g):
    @flask_app.route("/auto_pilot")
    def ap_page():
        if not g["is_admin"]():
            return jsonify(error="Admin only"), 403
        return render_template_string(AP_HTML)

    @flask_app.route("/api/auto_pilot/status")
    def ap_status():
        if not g["is_admin"]():
            return jsonify(error="Admin only"), 403
        c = _get_creds(g)
        return jsonify(
            now_ist=g["now"]().strftime("%d %b %Y %H:%M:%S IST"),
            today=g["today"](),
            connected=g["connected"](),
            pyotp_ok=(pyotp is not None),
            env_present={k: bool(v) for k, v in c.items()},
            preload_done=g["PRELOAD_DONE"].get("date", ""),
            prep930_date=AP_STATE["prep930_date"],
            scan930_date=AP_STATE["scan930_date"],
            h1_slots=sorted(AP_STATE["h1_slots"]),
            last_login_msg=AP_STATE["last_login_msg"],
            last_login_at=AP_STATE["last_login_at"],
            logs=list(AP_LOG),
        )

    @flask_app.route("/api/auto_pilot/login", methods=["POST"])
    def ap_manual_login():
        if not g["is_admin"]():
            return jsonify(error="Admin only"), 403
        ok, msg = fyers_totp_login(g, trigger="manual")
        return jsonify(ok=ok, msg=msg)

    with AP_LOCK:
        if not AP_STARTED[0]:
            AP_STARTED[0] = True
            threading.Thread(target=_scheduler_loop, args=(flask_app, g), daemon=True).start()
