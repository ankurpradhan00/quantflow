import os
import re
import gc
import json
import time
import zlib
import base64
import hashlib
import threading
from collections import deque
from urllib.parse import urlparse, parse_qs
import requests
from flask import jsonify, render_template_string, request

try:
    import pyotp
except Exception:
    pyotp = None

AP_LOCK = threading.Lock()
LOGIN_LOCK = threading.Lock()
TICK_LOCK = threading.Lock()
CLOUD_LOCK = threading.Lock()
AP_STARTED = [False]
AP_LOG = deque(maxlen=40)
STATE_CACHE_FILE = "state_cache.json"

CLOUD_STATE_KEY = "qf:state_v1"
CLOUD_FILES_KEY = "qf:files_v1"
CLOUD_TOKEN_KEY = "qf:token_v1"
CLOUD_TTL_SEC = 604800  # 7 days

SKIP_JSON_FILES = {
    STATE_CACHE_FILE,
    "config.json",
    "manifest.json",
    "package.json",
    "package-lock.json",
    "tsconfig.json",
}

AP_STATE = {
    "login_date": "",
    "prep930_date": "",
    "scan930_date": "",
    "h1_slots": set(),
    "last_login_ok": None,
    "last_login_msg": "Waiting for schedule (08:20 AM IST) or manual test",
    "last_login_at": "",
    "last_cron_at": "Not pinged yet",
    "cooldown_until": 0.0,
    "last_save_ts": 0.0,
    "last_cloud_ts": 0.0,
    "last_cloud_hash": "",
    "last_files_hash": "",
    "cloud_ok": None,
    "cloud_msg": "Checking Upstash Redis...",
    "cloud_last_sync": "Not synced yet",
    "cloud_kb": 0.0,
    "restore_src": "None (fresh boot)",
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


def _fail(g, msg):
    AP_STATE["last_login_ok"] = False
    AP_STATE["last_login_msg"] = msg
    AP_STATE["last_login_at"] = g["now"]().strftime("%H:%M:%S IST")
    _log(g, f"FAIL: {msg}")
    return False, msg


def _upstash_cfg():
    url = os.environ.get("UPSTASH_REDIS_REST_URL", "").strip().strip('"').strip("'").rstrip("/")
    tok = os.environ.get("UPSTASH_REDIS_REST_TOKEN", "").strip().strip('"').strip("'")
    return url, tok


def _upstash_cmd(cmd_list, timeout=8):
    url, tok = _upstash_cfg()
    if not url or not tok:
        return False, "UPSTASH env vars missing"
    try:
        r = requests.post(
            url,
            headers={
                "Authorization": f"Bearer {tok}",
                "Content-Type": "application/json",
            },
            json=cmd_list,
            timeout=timeout,
        )
        if r.status_code >= 400:
            return False, f"HTTP {r.status_code}: {r.text[:140]}"
        j = r.json()
        if "error" in j:
            return False, str(j["error"])[:140]
        return True, j.get("result")
    except Exception as e:
        return False, str(e)[:140]


def _pack_json(obj):
    raw = json.dumps(obj, separators=(",", ":"), default=str).encode("utf-8")
    digest = hashlib.sha1(raw).hexdigest()
    comp = zlib.compress(raw, level=6)
    b64 = base64.b64encode(comp).decode("ascii")
    return b64, digest, round(len(b64) / 1024.0, 1)


def _unpack_json(b64_str):
    if not b64_str or not isinstance(b64_str, str):
        return None
    raw = zlib.decompress(base64.b64decode(b64_str.encode("ascii")))
    return json.loads(raw.decode("utf-8"))


def _collect_local_json_files():
    """Safely capture auxiliary local JSON caches (e.g. 3m OI history, 9:30 Radar cache)."""
    bundle = {}
    try:
        for fname in os.listdir("."):
            if not fname.endswith(".json") or fname in SKIP_JSON_FILES or fname.startswith("."):
                continue
            if not os.path.isfile(fname):
                continue
            sz = os.path.getsize(fname)
            if 2 < sz <= 450_000:
                with open(fname, "r", encoding="utf-8") as f:
                    txt = f.read()
                json.loads(txt)  # verify valid JSON before syncing
                bundle[fname] = txt
    except Exception:
        pass
    return bundle


def _push_cloud_sync(g, payload=None, force=False):
    url, tok = _upstash_cfg()
    if not url or not tok:
        AP_STATE["cloud_ok"] = False
        AP_STATE["cloud_msg"] = "Disabled (add UPSTASH_REDIS_REST_URL & TOKEN on Render)"
        return False, AP_STATE["cloud_msg"]

    if not CLOUD_LOCK.acquire(blocking=force):
        return True, "Sync already in progress"

    try:
        now_ts = time.time()
        if not force and (now_ts - AP_STATE["last_cloud_ts"] < 120):
            return True, "Throttled"

        synced_parts = []
        total_kb = 0.0

        # 1) Main tab state cache
        if payload is not None:
            b64, digest, kb = _pack_json(payload)
            if force or digest != AP_STATE["last_cloud_hash"]:
                ok, res = _upstash_cmd(["SET", CLOUD_STATE_KEY, b64, "EX", str(CLOUD_TTL_SEC)], timeout=10)
                if not ok:
                    AP_STATE["cloud_ok"] = False
                    AP_STATE["cloud_msg"] = f"Write failed: {res}"
                    _log(g, f"Upstash state sync failed: {res}")
                    return False, AP_STATE["cloud_msg"]
                AP_STATE["last_cloud_hash"] = digest
                total_kb += kb
                synced_parts.append(f"tabs({kb}KB)")

        # 2) Auxiliary local JSON files (OI history / 9:30 radar caches)
        files_bundle = _collect_local_json_files()
        if files_bundle:
            fb64, fdig, fkb = _pack_json(files_bundle)
            if force or fdig != AP_STATE["last_files_hash"]:
                ok_f, _ = _upstash_cmd(["SET", CLOUD_FILES_KEY, fb64, "EX", str(CLOUD_TTL_SEC)], timeout=10)
                if ok_f:
                    AP_STATE["last_files_hash"] = fdig
                    total_kb += fkb
                    synced_parts.append(f"files:{len(files_bundle)}({fkb}KB)")

        # 3) Today's FYERS token (avoids mid-day relogin lag after restart)
        cfg = g["load_config"]()
        if cfg.get("access_token") and cfg.get("token_date") == g["today"]():
            tok_obj = {
                "access_token": cfg.get("access_token"),
                "token_date": cfg.get("token_date"),
                "token_hm": cfg.get("token_hm", ""),
            }
            tb64, _, _ = _pack_json(tok_obj)
            _upstash_cmd(["SET", CLOUD_TOKEN_KEY, tb64, "EX", "86400"], timeout=8)

        AP_STATE["last_cloud_ts"] = now_ts
        AP_STATE["cloud_ok"] = True
        if synced_parts:
            AP_STATE["cloud_kb"] = round(total_kb, 1)
            AP_STATE["cloud_last_sync"] = g["now"]().strftime("%H:%M:%S IST")
            AP_STATE["cloud_msg"] = f"Synced {', '.join(synced_parts)}"
            _log(g, f"Upstash Cloud Sync OK: {', '.join(synced_parts)}")
        elif force:
            ok_p, res_p = _upstash_cmd(["PING"], timeout=8)
            if not ok_p:
                AP_STATE["cloud_ok"] = False
                AP_STATE["cloud_msg"] = f"PING failed: {res_p}"
                return False, AP_STATE["cloud_msg"]
            AP_STATE["cloud_last_sync"] = g["now"]().strftime("%H:%M:%S IST")
            AP_STATE["cloud_msg"] = f"Connected (PING={res_p}; waiting for scan data)"
        return True, AP_STATE["cloud_msg"]
    except Exception as e:
        AP_STATE["cloud_ok"] = False
        AP_STATE["cloud_msg"] = f"Sync error: {str(e)[:120]}"
        return False, AP_STATE["cloud_msg"]
    finally:
        CLOUD_LOCK.release()


def _cap_sklearn_ram(g):
    """Keep 512MB Render Free safe from OOM by capping ExtraTrees size (~50% less RAM)."""
    orig_et = g.get("ExtraTreesClassifier")
    if orig_et is not None and not getattr(orig_et, "_qf_lean", False):
        def _lean_et(*args, **kwargs):
            kwargs["n_estimators"] = min(int(kwargs.get("n_estimators", 40)), 35)
            if kwargs.get("max_depth") is not None:
                kwargs["max_depth"] = min(int(kwargs["max_depth"]), 5)
            kwargs["n_jobs"] = 1
            return orig_et(*args, **kwargs)
        _lean_et._qf_lean = True
        g["ExtraTreesClassifier"] = _lean_et


def _trim_ram(g):
    """Release heavy temporary intraday/1H bar caches while keeping all rendered tab results intact."""
    for name in ("H1_CACHE", "M15_CACHE", "LIVE_QUOTE_CACHE"):
        store = g.get(name)
        if isinstance(store, dict) and len(store) > 40:
            store.clear()
    gc.collect()


def _build_state_payload(g):
    wm_lean = {}
    for sym, info in list((g.get("WEEKLY_MAP") or {}).items()):
        if isinstance(info, dict):
            wm_lean[sym] = {
                k: info.get(k) for k in (
                    "sym", "sector", "ltp", "trend", "wave", "eq50", "zone",
                    "leg_start", "w_pivots", "leg_start_ts", "w_dir", "w_bos",
                    "h3_badge", "h3_turn", "h3_pivots", "h3_st", "h3_ts"
                )
            }
    return {
        "date": g["today"](),
        "saved_at": g["now"]().strftime("%H:%M:%S IST"),
        "saved_ts": time.time(),
        "S": {k: g["S"].get(k) for k in ("rows", "sectors", "at", "nifty")},
        "STRUCT": {k: g["STRUCT"].get(k) for k in ("rows", "at", "msg")},
        "REGIME": {k: g["REGIME"].get(k) for k in ("regime", "squeezes", "sq_hr", "at", "msg")},
        "REV": {k: g["REV"].get(k) for k in ("bull", "bear", "bull_hr", "bear_hr", "mode", "at", "msg", "monthly_status")},
        "H1_SNIPER": {k: g["H1_SNIPER"].get(k) for k in ("bull", "bear", "bull_hr", "bear_hr", "mode", "at", "msg", "scanned_syms")},
        "AI_PULSE": {k: g["AI_PULSE"].get(k) for k in ("text", "bias", "at", "ts", "source", "msg")},
        "WEEKLY_MAP": wm_lean,
        "preload_done": g["PRELOAD_DONE"].get("date", ""),
        "ap_meta": {
            "prep930_date": AP_STATE["prep930_date"],
            "scan930_date": AP_STATE["scan930_date"],
            "h1_slots": sorted(AP_STATE["h1_slots"]),
        },
    }


def _save_state_cache(g, force=False, force_cloud=False):
    now_ts = time.time()
    if not force and not force_cloud and (now_ts - AP_STATE["last_save_ts"] < 45):
        return
    try:
        payload = _build_state_payload(g)
        has_data = bool(
            payload["STRUCT"]["rows"]
            or payload["S"]["rows"]
            or payload["REV"]["bull"]
            or payload["H1_SNIPER"]["bull"]
            or payload["AI_PULSE"]["text"]
        )
        if has_data:
            g["atomic_json_write"](STATE_CACHE_FILE, payload)
            AP_STATE["last_save_ts"] = now_ts
            if force_cloud or (now_ts - AP_STATE["last_cloud_ts"] >= 120):
                threading.Thread(
                    target=_push_cloud_sync,
                    args=(g, payload, force_cloud),
                    daemon=True,
                ).start()
        elif force_cloud:
            threading.Thread(
                target=_push_cloud_sync,
                args=(g, None, True),
                daemon=True,
            ).start()
    except Exception:
        pass


def _apply_state_data(g, data, source_label):
    if not isinstance(data, dict):
        return False
    for k in ("rows", "sectors", "at", "nifty"):
        if (data.get("S") or {}).get(k):
            g["S"][k] = data["S"][k]
    for target_name, keys in (
        ("STRUCT", ("rows", "at", "msg")),
        ("REGIME", ("regime", "squeezes", "sq_hr", "at", "msg")),
        ("REV", ("bull", "bear", "bull_hr", "bear_hr", "mode", "at", "msg", "monthly_status")),
        ("H1_SNIPER", ("bull", "bear", "bull_hr", "bear_hr", "mode", "at", "msg", "scanned_syms")),
        ("AI_PULSE", ("text", "bias", "at", "ts", "source", "msg")),
    ):
        src = data.get(target_name) or {}
        for k in keys:
            if src.get(k):
                g[target_name][k] = src[k]
    if isinstance(data.get("WEEKLY_MAP"), dict):
        g["WEEKLY_MAP"].update(data["WEEKLY_MAP"])
    td = g["today"]()
    if data.get("date") == td and data.get("preload_done") == td:
        if len(g["STRUCT"].get("rows") or []) >= 50:
            g["PRELOAD_DONE"]["date"] = td
    meta = data.get("ap_meta") or {}
    if meta.get("prep930_date") == td:
        AP_STATE["prep930_date"] = td
    if meta.get("scan930_date") == td:
        AP_STATE["scan930_date"] = td
    for slot in (meta.get("h1_slots") or []):
        if isinstance(slot, str) and slot.startswith(td):
            AP_STATE["h1_slots"].add(slot)
    AP_STATE["restore_src"] = f"{source_label} ({data.get('date', '')} {data.get('saved_at', '')})".strip()
    _log(g, f"Restored tabs from {AP_STATE['restore_src']}")
    return True


def _load_state_cache(g):
    disk_data = None
    if os.path.exists(STATE_CACHE_FILE):
        try:
            with open(STATE_CACHE_FILE, "r", encoding="utf-8") as f:
                disk_data = json.load(f)
        except Exception:
            disk_data = None

    cloud_data = None
    url, tok = _upstash_cfg()
    if url and tok:
        ok, res = _upstash_cmd(["GET", CLOUD_STATE_KEY], timeout=8)
        if ok:
            AP_STATE["cloud_ok"] = True
            if res:
                try:
                    cloud_data = _unpack_json(res)
                    AP_STATE["cloud_msg"] = "Connected (Cloud cache loaded)"
                except Exception as e:
                    AP_STATE["cloud_msg"] = f"Decode note: {str(e)[:80]}"
            else:
                AP_STATE["cloud_msg"] = "Connected (Empty cloud — ready for 1st sync)"
        else:
            AP_STATE["cloud_ok"] = False
            AP_STATE["cloud_msg"] = f"Connect error: {res}"
            _log(g, f"Upstash boot check failed: {res}")

        # Restore auxiliary local JSON files (OI history / 9:30 radar) if missing on disk
        ok_f, res_f = _upstash_cmd(["GET", CLOUD_FILES_KEY], timeout=8)
        if ok_f and res_f:
            try:
                files_bundle = _unpack_json(res_f) or {}
                restored_cnt = 0
                for fname, txt in files_bundle.items():
                    if "/" in fname or "\\" in fname or fname in SKIP_JSON_FILES or not fname.endswith(".json"):
                        continue
                    if (not os.path.exists(fname)) or os.path.getsize(fname) <= 10:
                        with open(fname, "w", encoding="utf-8") as f:
                            f.write(txt)
                        restored_cnt += 1
                if restored_cnt:
                    _log(g, f"Restored {restored_cnt} local JSON file(s) from Upstash Cloud")
            except Exception:
                pass

        # Restore today's FYERS token if disk config wiped on Render restart
        ok_t, res_t = _upstash_cmd(["GET", CLOUD_TOKEN_KEY], timeout=6)
        if ok_t and res_t:
            try:
                tinfo = _unpack_json(res_t) or {}
                td = g["today"]()
                if tinfo.get("token_date") == td and tinfo.get("access_token"):
                    cfg = g["load_config"]()
                    if cfg.get("token_date") != td or not cfg.get("access_token"):
                        c = _get_creds(g)
                        if c.get("app_id"):
                            cfg["app_id"] = c["app_id"]
                        if c.get("secret_id"):
                            cfg["secret_id"] = c["secret_id"]
                        cfg["access_token"] = tinfo["access_token"]
                        cfg["token_date"] = td
                        cfg["token_hm"] = tinfo.get("token_hm", "08:20")
                        g["save_config"](cfg)
                        _log(g, f"Restored today's FYERS token from Upstash Cloud ({cfg['token_hm']})")
            except Exception:
                pass
    else:
        AP_STATE["cloud_ok"] = False
        AP_STATE["cloud_msg"] = "Disabled (add UPSTASH_REDIS_REST_URL & TOKEN on Render)"

    # Pick whichever snapshot is newer (Cloud vs Local Disk)
    chosen = None
    src = ""
    d_ts = float((disk_data or {}).get("saved_ts") or 0)
    c_ts = float((cloud_data or {}).get("saved_ts") or 0)
    if cloud_data and (not disk_data or c_ts >= d_ts):
        chosen, src = cloud_data, "Upstash Cloud"
        try:
            g["atomic_json_write"](STATE_CACHE_FILE, cloud_data)
        except Exception:
            pass
    elif disk_data:
        chosen, src = disk_data, "Local Disk"

    if chosen:
        _apply_state_data(g, chosen, src)


def _get_creds(g):
    cfg = g["load_config"]()
    return {
        "user_id": os.environ.get("FYERS_USER_ID", "").strip().upper(),
        "pin": os.environ.get("FYERS_PIN", "").strip(),
        "totp_key": os.environ.get("FYERS_TOTP_KEY", "").replace(" ", "").strip().upper(),
        "app_id": (os.environ.get("FYERS_APP_ID", "") or cfg.get("app_id", "")).strip(),
        "secret_id": (os.environ.get("FYERS_SECRET_ID", "") or cfg.get("secret_id", "")).strip(),
        "redirect_uri": (
            os.environ.get("FYERS_REDIRECT_URI", "")
            or os.environ.get("FYERS_REDIRECT_URL", "")
        ).strip(),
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
    with LOGIN_LOCK:
        if pyotp is None:
            return _fail(g, "pyotp not installed — add 'pyotp' to requirements.txt")

        c = _get_creds(g)
        missing = [k for k, v in c.items() if not v]
        if missing:
            return _fail(g, f"Missing Render Env Vars: {', '.join(missing)}")

        sess = requests.Session()
        sess.headers.update({"User-Agent": UA, "Content-Type": "application/json"})

        try:
            r1 = sess.post(
                f"{VAGATOR_BASE}/send_login_otp_v2",
                json={"fy_id": _b64(c["user_id"]), "app_id": "2"},
                timeout=15,
            ).json()
            rk1 = r1.get("request_key")
            if not rk1:
                return _fail(g, f"Step 1 (Client ID) failed: {str(r1)[:160]}")

            rem = int(time.time()) % 30
            if rem >= 26:
                time.sleep(31 - rem)
            otp_code = pyotp.TOTP(c["totp_key"]).now()

            r2 = sess.post(
                f"{VAGATOR_BASE}/verify_otp",
                json={"request_key": rk1, "otp": otp_code},
                timeout=15,
            ).json()
            rk2 = r2.get("request_key")
            if not rk2:
                return _fail(g, f"Step 2 (TOTP) failed: {str(r2)[:160]}")

            r3 = sess.post(
                f"{VAGATOR_BASE}/verify_pin_v2",
                json={"request_key": rk2, "identity_type": "pin", "identifier": _b64(c["pin"])},
                timeout=15,
            ).json()
            pin_token = (r3.get("data") or {}).get("access_token")
            if not pin_token:
                return _fail(g, f"Step 3 (PIN) failed: {str(r3)[:160]}")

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
                    pass
            auth_code = parse_qs(urlparse(redir_url).query).get("auth_code", [""])[0] if redir_url else ""
            if not auth_code:
                return _fail(g, f"Step 4 (Auth Code) failed: {resp4.text[:160]}")

            app_hash = hashlib.sha256(f"{c['app_id']}:{c['secret_id']}".encode("utf-8")).hexdigest()
            r5 = sess.post(
                f"{API_BASE}/validate-authcode",
                json={"grant_type": "authorization_code", "appIdHash": app_hash, "code": auth_code},
                timeout=15,
            ).json()
            access_token = r5.get("access_token")
            if r5.get("s") != "ok" or not access_token:
                return _fail(g, f"Step 5 (Token) failed: {str(r5)[:160]}")

            hm = g["now"]().strftime("%H:%M")
            cfg = g["load_config"]()
            cfg["app_id"] = c["app_id"]
            cfg["secret_id"] = c["secret_id"]
            cfg["access_token"] = access_token
            cfg["token_date"] = g["today"]()
            cfg["token_hm"] = hm
            g["save_config"](cfg)

            with g["API_USAGE_LOCK"]:
                g["API_USAGE"]["limit_hit_until"] = 0.0
                g["API_USAGE"]["last_err"] = ""

            note = ""
            if hm < "08:30":
                _freeze_until_ist(g, 8, 30, 0)
                note = " (Heavy pre-market scans queued for 08:30 AM IST)"

            g["ensure_poller_running"]()
            AP_STATE["login_date"] = g["today"]()
            AP_STATE["last_login_ok"] = True
            msg = f"FYERS Auto-Login OK ({trigger}){note}"
            AP_STATE["last_login_msg"] = msg
            AP_STATE["last_login_at"] = g["now"]().strftime("%H:%M:%S IST")
            _log(g, msg)
            _save_state_cache(g, force=True, force_cloud=True)
            return True, msg

        except Exception as e:
            return _fail(g, f"Auto-Login Exception: {str(e)[:160]}")


def _admin_client(flask_app, g):
    client = flask_app.test_client()
    if g.get("APP_PASSWORD"):
        with client.session_transaction() as sess:
            sess["auth_hash"] = g["pwd_hash"]()
    return client


def _discover_o930_jobs(flask_app, g):
    if AP_STATE["detected_o930"]:
        return AP_STATE["detected_o930"]
    found = {"context": [], "scan": [], "use_query": False}
    try:
        with _admin_client(flask_app, g) as c:
            html = c.get("/o930").get_data(as_text=True)
        if "/o930/run?job=" in html or "job=" in html:
            found["use_query"] = True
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
    _trim_ram(g)
    jobs_map = _discover_o930_jobs(flask_app, g)
    with _admin_client(flask_app, g) as c:
        for job_name in jobs_map.get(kind, []):
            urls = (
                [f"/o930/run?job={job_name}", f"/o930/run/{job_name}"]
                if jobs_map.get("use_query")
                else [f"/o930/run/{job_name}", f"/o930/run?job={job_name}"]
            )
            for u in urls:
                resp = c.post(u)
                if resp.status_code < 400:
                    body = resp.get_json(silent=True) or {}
                    err = str(body.get("error") or "").lower()
                    if "unknown" not in err and "invalid" not in err:
                        _log(g, f"9:30 Radar triggered: {kind} ({u})")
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


def _run_scheduled_step(flask_app, g, from_cron=False):
    t = g["now"]()
    td = t.strftime("%Y-%m-%d")
    hms = t.strftime("%H:%M:%S")
    hm = hms[:5]
    ts_now = time.time()

    _save_state_cache(g)

    if not g["is_trading_day"](t):
        return

    # 1) 08:18 - 15:35 IST: Auto-Login if disconnected OR pre-06:15 AM token
    cfg = g["load_config"]()
    pre_6am_token = (cfg.get("token_date") == td and cfg.get("token_hm", "09:00") < "06:15")
    if "08:18" <= hm <= "15:35" and ((not g["connected"]()) or pre_6am_token):
        if ts_now >= AP_STATE["cooldown_until"]:
            ok, _ = fyers_totp_login(g, trigger="cron" if from_cron else "auto")
            if not ok:
                AP_STATE["cooldown_until"] = ts_now + 180

    if not g["connected"]():
        return

    under_cap = (ts_now >= g["API_USAGE"].get("limit_hit_until", 0)) and (g["API_USAGE"].get("count", 0) < 4300)
    if not under_cap:
        return

    recorded_now = False

    # 2) Direct 3-Min Trending OI & Sector Recorder on Cron Ping (works even with phone/PC off!)
    if from_cron and "09:15" <= hm <= "15:35" and ts_now >= g["FREEZE_BG_UNTIL"][0]:
        if ts_now - g["LAST_RUN"]["desk"] >= 165:
            g["LAST_RUN"]["desk"] = ts_now
            g["record_all_indices"]()
            recorded_now = True
            _log(g, "3m Cron: Recorded NIFTY & BANKNIFTY Trending OI")
        if ts_now - g["LAST_RUN"]["sector"] >= 350 or not g["S"]["rows"]:
            g["LAST_RUN"]["sector"] = ts_now
            g["scan_sectors"]()
            recorded_now = True
        if not g["AI_PULSE"]["running"] and (not g["AI_PULSE"]["text"] or ts_now - g["LAST_RUN"]["pulse"] >= 295):
            g["LAST_RUN"]["pulse"] = ts_now
            g["AI_PULSE"]["running"] = True
            threading.Thread(target=g["ai_pulse_job"], args=(True,), daemon=True).start()

    # 3) 08:30 AM+: Ensure Pre-Market Preload runs once
    if (
        "08:30" <= hm <= "15:35"
        and g["PRELOAD_DONE"]["date"] != td
        and not g["PRELOAD_DONE"]["running"]
        and ts_now >= g["FREEZE_BG_UNTIL"][0]
        and g["API_USAGE"].get("count", 0) < 3800
    ):
        threading.Thread(target=g["preload_heavy_tabs"], args=(False,), daemon=True).start()

    # 4) 08:45 - 09:28 IST: 9:30 Radar Prepare Context
    if (
        "08:45" <= hm < "09:28"
        and AP_STATE["prep930_date"] != td
        and os.path.exists("model930.joblib")
    ):
        if (not g["PRELOAD_DONE"].get("running")) or hm >= "09:05":
            if _trigger_o930(flask_app, g, "context"):
                AP_STATE["prep930_date"] = td

    # 5) 09:28:30 - 09:31:30 IST: Pause other scans for clean 9:30 Radar execution
    if "09:28:30" <= hms < "09:31:30":
        _freeze_until_ist(g, 9, 32, 0)

    # 6) 09:30:15 - 09:45:00 IST: Live 9:30 Radar Scan
    if (
        "09:30:15" <= hms <= "09:45:00"
        and AP_STATE["scan930_date"] != td
        and os.path.exists("model930.joblib")
    ):
        if AP_STATE["prep930_date"] != td:
            _log(g, "9:30 Context missing — running catch-up Prepare Context...")
            if _trigger_o930(flask_app, g, "context"):
                AP_STATE["prep930_date"] = td
                _wait_o930_idle(flask_app, g, max_wait=180)
        if _trigger_o930(flask_app, g, "scan"):
            AP_STATE["scan930_date"] = td

    # 7) Exact NSE 1H candle-close Sniper updates (10:16, 11:16, 12:16, 13:16, 14:16 IST)
    hh, mm = t.hour, t.minute
    slot = f"{td}_{hh}"
    if (
        hh in (10, 11, 12, 13, 14)
        and 16 <= mm <= 19
        and slot not in AP_STATE["h1_slots"]
        and g["PRELOAD_DONE"].get("date") == td
        and not g["H1_SNIPER"].get("running")
    ):
        AP_STATE["h1_slots"].add(slot)
        g["LAST_RUN"]["h1"] = ts_now
        g["H1_SNIPER"].update(running=True, msg=f"Auto 1H Candle Close Scan ({hh}:16 IST)...")
        _log(g, f"Auto 1H Sniper triggered ({hh}:16 IST)")
        threading.Thread(target=g["_run_serialized"], args=(g["h1_sniper_job"], False), daemon=True).start()

    _save_state_cache(g, force=recorded_now, force_cloud=recorded_now)


def _cron_tick_bg(flask_app, g):
    if not TICK_LOCK.acquire(blocking=False):
        return
    try:
        AP_STATE["last_cron_at"] = g["now"]().strftime("%H:%M:%S IST")
        _run_scheduled_step(flask_app, g, from_cron=True)
        _trim_ram(g)
    except Exception as e:
        _log(g, f"Cron tick note: {str(e)[:120]}")
    finally:
        TICK_LOCK.release()


def _scheduler_loop(flask_app, g):
    _log(g, "QuantFlow v10.1 Auto-Pilot started (Lean RAM + Upstash Cloud Cache + 3m Cron)")
    while True:
        try:
            _run_scheduled_step(flask_app, g, from_cron=False)
        except Exception as e:
            _log(g, f"Loop note: {str(e)[:120]}")
        time.sleep(15)


AP_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>QuantFlow v10.1 Auto-Pilot</title>
<style>
  *{box-sizing:border-box;font-family:system-ui,-apple-system,sans-serif}
  body{margin:0;background:#f4f6f9;color:#0f172a;padding:14px}
  .wrap{max-width:760px;margin:0 auto}
  .card{background:#fff;border-radius:12px;padding:16px;box-shadow:0 1px 4px rgba(0,0,0,.08);margin-bottom:12px}
  .row{display:flex;flex-wrap:wrap;gap:8px;align-items:center;justify-content:space-between}
  .btn{border:none;padding:9px 14px;border-radius:8px;font-weight:700;font-size:13px;cursor:pointer;background:#0284c7;color:#fff;text-decoration:none}
  .btn:disabled{opacity:.6;cursor:wait}
  .tag{font-size:11px;font-weight:800;padding:3px 9px;border-radius:99px;display:inline-block}
  .ok{background:#dcfce7;color:#15803d}.off{background:#fee2e2;color:#b91c1c}.mid{background:#f1f5f9;color:#475569}
  pre{background:#0f172a;color:#e2e8f0;padding:12px;border-radius:8px;font-size:12px;overflow-x:auto;margin:0;white-space:pre-wrap}
  table{width:100%;border-collapse:collapse;font-size:13px}
  td,th{padding:8px 6px;border-bottom:1px solid #f1f5f9;text-align:left}
  code{background:#f1f5f9;padding:2px 6px;border-radius:5px;font-size:12px}
</style>
</head>
<body>
<div class="wrap">
  <div class="card">
    <div class="row">
      <div>
        <h2 style="margin:0;font-size:18px">QuantFlow v10.1 IST Auto-Pilot</h2>
        <div id="sub" style="font-size:12px;color:#64748b;margin-top:3px">Loading...</div>
      </div>
      <div style="display:flex;gap:8px;flex-wrap:wrap">
        <button id="testBtn" class="btn" onclick="testLogin()">⚡ Test FYERS Auto-Login</button>
        <button id="cloudBtn" class="btn" style="background:#0d9488" onclick="testCloud()">☁️ Test & Sync Cloud</button>
        <a class="btn" style="background:#334155" href="/">Home</a>
      </div>
    </div>
    <div id="msg" style="margin-top:10px;font-size:13px;font-weight:700;color:#0284c7"></div>
  </div>
  <div class="card">
    <div class="row" style="margin-bottom:6px">
      <h3 style="margin:0;font-size:14px">Upstash Redis Persistent Cloud Cache</h3>
      <span id="cloudBadge" class="tag mid">Checking...</span>
    </div>
    <div id="cloudMeta" style="font-size:12px;color:#475569;line-height:1.6">Loading...</div>
  </div>
  <div class="card">
    <h3 style="margin:0 0 8px;font-size:14px">Daily Auto-Pilot Checklist (IST)</h3>
    <table id="tbl"></table>
  </div>
  <div class="card">
    <h3 style="margin:0 0 6px;font-size:14px">Keep-Alive URL (cron-job.org — * 1-23 * * *)</h3>
    <div style="font-size:12px;color:#475569;margin-bottom:6px">
      Set Mon–Sun <b>01:00 – 23:59 IST</b> (~721 hrs/mo safe under 750h limit) on <a href="https://cron-job.org" target="_blank">cron-job.org</a>:
    </div>
    <code id="cronUrl"></code>
    <div id="cronMeta" style="font-size:12px;color:#15803d;font-weight:700;margin-top:6px"></div>
  </div>
  <div class="card">
    <h3 style="margin:0 0 8px;font-size:14px">Recent Auto-Pilot Log</h3>
    <pre id="logs">Loading...</pre>
  </div>
</div>
<script>
let BUSY = false;
document.getElementById('cronUrl').innerText = location.origin + '/health?tick=1';
async function loadStatus(){
  try{
    const r = await fetch('/api/auto_pilot/status');
    const d = await r.json();
    document.getElementById('sub').innerText = `Now: ${d.now_ist} | FYERS: ${d.connected ? 'CONNECTED' : 'NOT CONNECTED'} | pyotp: ${d.pyotp_ok ? 'OK' : 'MISSING'}`;
    document.getElementById('cronMeta').innerText = `Last Cron Ping: ${d.last_cron_at || 'Not pinged yet'}`;
    const cb = document.getElementById('cloudBadge');
    cb.className = 'tag ' + (d.cloud_ok === true ? 'ok' : (d.cloud_ok === false ? 'off' : 'mid'));
    cb.innerText = d.cloud_ok === true ? 'UPSTASH LIVE' : (d.cloud_ok === false ? 'DISCONNECTED' : 'CHECKING');
    document.getElementById('cloudMeta').innerHTML =
      `<b>Status:</b> ${d.cloud_msg || '-'}<br>` +
      `<b>Last Sync:</b> ${d.cloud_last_sync || '-'} (${d.cloud_kb || 0} KB compressed) &nbsp;|&nbsp; <b>Boot Restore:</b> ${d.restore_src || '-'}`;
    if(!BUSY){
      const mEl = document.getElementById('msg');
      mEl.innerText = d.last_login_msg || '';
      mEl.style.color = d.last_login_ok === false ? '#dc2626' : (d.last_login_ok === true ? '#15803d' : '#0284c7');
    }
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
  }catch(e){}
}
async function testLogin(){
  const btn = document.getElementById('testBtn');
  const mEl = document.getElementById('msg');
  BUSY = true;
  btn.disabled = true;
  btn.innerText = '⏳ Logging in...';
  mEl.style.color = '#0284c7';
  mEl.innerText = 'Running FYERS TOTP Auto-Login...';
  try{
    const r = await fetch('/api/auto_pilot/login', {method:'POST'});
    const txt = await r.text();
    let d;
    try { d = JSON.parse(txt); } catch(_) { d = {ok:false, msg:'HTTP ' + r.status + ': ' + txt.slice(0,120)}; }
    mEl.style.color = d.ok ? '#15803d' : '#dc2626';
    mEl.innerText = (d.ok ? '✅ ' : '❌ ') + (d.msg || d.error || 'Unknown response');
  }catch(e){
    mEl.style.color = '#dc2626';
    mEl.innerText = '❌ Network error: ' + e;
  }finally{
    BUSY = false;
    btn.disabled = false;
    btn.innerText = '⚡ Test FYERS Auto-Login';
    loadStatus();
  }
}
async function testCloud(){
  const btn = document.getElementById('cloudBtn');
  const mEl = document.getElementById('msg');
  BUSY = true;
  btn.disabled = true;
  btn.innerText = '⏳ Syncing...';
  mEl.style.color = '#0d9488';
  mEl.innerText = 'Testing Upstash Redis & syncing cache...';
  try{
    const r = await fetch('/api/auto_pilot/cloud_sync', {method:'POST'});
    const d = await r.json();
    mEl.style.color = d.ok ? '#15803d' : '#dc2626';
    mEl.innerText = (d.ok ? '☁️✅ ' : '☁️❌ ') + (d.msg || 'Unknown response');
  }catch(e){
    mEl.style.color = '#dc2626';
    mEl.innerText = '☁️❌ Error: ' + e;
  }finally{
    BUSY = false;
    btn.disabled = false;
    btn.innerText = '☁️ Test & Sync Cloud';
    loadStatus();
  }
}
loadStatus();
setInterval(loadStatus, 10000);
</script>
</body>
</html>"""


def init(flask_app, g):
    _cap_sklearn_ram(g)
    _load_state_cache(g)

    # Wrap /health so free cron-job.org can wake Render + record 3m OI without auth issues
    orig_health = flask_app.view_functions.get("health")
    def _ap_health():
        if request.args.get("tick") == "1":
            threading.Thread(target=_cron_tick_bg, args=(flask_app, g), daemon=True).start()
        return orig_health() if orig_health else "ok"
    flask_app.view_functions["health"] = _ap_health

    @flask_app.route("/manifest.json")
    def pwa_manifest():
        return jsonify({
            "name": "QuantFlow Trading Terminal",
            "short_name": "QuantFlow",
            "start_url": "/",
            "display": "standalone",
            "background_color": "#0f172a",
            "theme_color": "#0284c7"
        })

    @flask_app.after_request
    def inject_v10_ui(resp):
        try:
            if request.path == "/" and resp.content_type and "text/html" in resp.content_type:
                body = resp.get_data(as_text=True)
                body = body.replace("Quant<span>Flow</span> v9.9", "Quant<span>Flow</span> v10.1")
                body = body.replace("Quant<span>Flow</span> v10.0", "Quant<span>Flow</span> v10.1")
                body = body.replace("<title>QuantFlow v9.9</title>", "<title>QuantFlow v10.1</title>")
                body = body.replace("<title>QuantFlow v10.0</title>", "<title>QuantFlow v10.1</title>")
                if 'rel="manifest"' not in body and "</head>" in body:
                    body = body.replace(
                        "</head>",
                        '<link rel="manifest" href="/manifest.json"><meta name="theme-color" content="#0f172a"></head>',
                        1
                    )
                if 'href="/auto_pilot"' not in body and "9:30 Radar</a>" in body:
                    body = body.replace(
                        "9:30 Radar</a>",
                        '9:30 Radar</a>\n  <a class="tab-btn" href="/auto_pilot" style="text-decoration:none">🤖 Auto-Pilot</a>',
                        1
                    )
                resp.set_data(body)
        except Exception:
            pass
        return resp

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
        u_url, u_tok = _upstash_cfg()
        env_map = {k: bool(v) for k, v in c.items()}
        env_map["upstash_redis"] = bool(u_url and u_tok)
        return jsonify(
            now_ist=g["now"]().strftime("%d %b %Y %H:%M:%S IST"),
            today=g["today"](),
            connected=g["connected"](),
            pyotp_ok=(pyotp is not None),
            env_present=env_map,
            preload_done=g["PRELOAD_DONE"].get("date", ""),
            prep930_date=AP_STATE["prep930_date"],
            scan930_date=AP_STATE["scan930_date"],
            h1_slots=sorted(AP_STATE["h1_slots"]),
            last_login_ok=AP_STATE["last_login_ok"],
            last_login_msg=AP_STATE["last_login_msg"],
            last_login_at=AP_STATE["last_login_at"],
            last_cron_at=AP_STATE["last_cron_at"],
            cloud_ok=AP_STATE["cloud_ok"],
            cloud_msg=AP_STATE["cloud_msg"],
            cloud_last_sync=AP_STATE["cloud_last_sync"],
            cloud_kb=AP_STATE["cloud_kb"],
            restore_src=AP_STATE["restore_src"],
            logs=list(AP_LOG),
        )

    @flask_app.route("/api/auto_pilot/login", methods=["POST"])
    def ap_manual_login():
        if not g["is_admin"]():
            return jsonify(error="Admin only"), 403
        ok, msg = fyers_totp_login(g, trigger="manual")
        return jsonify(ok=ok, msg=msg)

    @flask_app.route("/api/auto_pilot/cloud_sync", methods=["POST"])
    def ap_cloud_sync():
        if not g["is_admin"]():
            return jsonify(error="Admin only"), 403
        payload = _build_state_payload(g)
        has_data = bool(
            payload["STRUCT"]["rows"]
            or payload["S"]["rows"]
            or payload["REV"]["bull"]
            or payload["H1_SNIPER"]["bull"]
            or payload["AI_PULSE"]["text"]
        )
        ok, msg = _push_cloud_sync(g, payload if has_data else None, force=True)
        return jsonify(ok=ok, msg=msg)

    with AP_LOCK:
        if not AP_STARTED[0]:
            AP_STARTED[0] = True
            threading.Thread(target=_scheduler_loop, args=(flask_app, g), daemon=True).start()
