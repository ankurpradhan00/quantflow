"""Trade Desk (/pro): Index 1:2 options, Cash 1:4 sweep sniper, 3-4D swing, journal, Bengali briefing.
Patched for QuantFlow v9.5:
- Reuses v9.5 S["rows"], LIVE_OHLC, DESK_CACHE, DAILY_CACHE & read-only WEEKLY_MAP (Structure tab untouched)
- Explicit side-aware 1:4 SL/Target validation + 5m cache + API_USAGE quota guard
- Non-blocking background Gemini/Quant Bengali briefing + atomic JSON & CSV journal export
"""
import csv
import io
import json
import os
import time
import threading
from datetime import datetime, timedelta, timezone
import requests
from flask import Blueprint, Response, jsonify, send_file

IST = timezone(timedelta(hours=5, minutes=30))
LOG = "signals.json"

def now():
    return datetime.now(IST)

def day(bar):
    return datetime.fromtimestamp(bar[0], IST).date()

def sweep(td, ph, pl):
    """Stop-hunt and reclaim: buy near the low, sell near the high."""
    if len(td) < 8:
        return None
    atr = sum(b[2] - b[3] for b in td[-14:]) / len(td[-14:])
    if atr <= 0:
        return None
    o, c = float(td[-1][1]), float(td[-1][4])
    early, before, recent = td[:3], td[:-3], td[-3:]
    lo = min(float(b[3]) for b in recent)
    hi = max(float(b[2]) for b in recent)
    for name, lvl in (
        ("PDL", float(pl)),
        ("opening low", min(float(b[3]) for b in early)),
        ("day low", min(float(b[3]) for b in before)),
    ):
        if lo < lvl < c and c > o:
            return 1, c, lo - 0.15 * atr, name + " sweep"
    for name, lvl in (
        ("PDH", float(ph)),
        ("opening high", max(float(b[2]) for b in early)),
        ("day high", max(float(b[2]) for b in before)),
    ):
        if hi > lvl > c and c < o:
            return -1, c, hi + 0.15 * atr, name + " sweep"
    return None

def init(G):
    bp = Blueprint("pro", __name__)
    S = {
        "index": {}, "swing": [], "swing_test": "", "msg": "Ready (auto-scans every 5m during live market)",
        "brief": "", "busy": False, "brief_busy": False, "cycle_busy": False, "last": 0.0, "at": ""
    }
    JOURNAL_LOCK = threading.Lock()
    M5_CACHE = {}

    try:
        with open(LOG, "r", encoding="utf-8") as f:
            journal = json.load(f)
            if not isinstance(journal, list):
                journal = []
    except Exception:
        journal = []

    def save():
        with JOURNAL_LOCK:
            tmp = LOG + ".tmp"
            try:
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(journal[-500:], f)
                os.replace(tmp, LOG)
            except Exception:
                pass

    def under_cap(max_calls=4200):
        u = G.get("API_USAGE")
        if not u:
            return True
        return (time.time() >= u.get("limit_hit_until", 0)) and (u.get("count", 0) < max_calls)

    def trading_day():
        dt = now()
        fn = G.get("is_trading_day")
        return fn(dt) if fn else (dt.weekday() < 5)

    def is_admin():
        fn = G.get("is_admin")
        return fn() if fn else True

    def w_tag_for(sym):
        """Read-only lookup of v9.5 WEEKLY_MAP (never mutates Structure state)."""
        wmap = G.get("WEEKLY_MAP") or {}
        w = wmap.get(sym)
        if not w:
            return "–", ""
        tag = f"W-{w.get('trend', '')[:4]} {w.get('wave', '')} ({w.get('zone', '')[:4]})"
        return tag, str(w.get("h3_badge") or "")

    def hist(sym, res, days):
        d = now()
        return G["api"](
            "/data/history", symbol=sym, resolution=res, date_format="1", cont_flag="1",
            range_from=(d - timedelta(days=days)).strftime("%Y-%m-%d"),
            range_to=d.strftime("%Y-%m-%d")
        ).get("candles", [])

    def intraday(sym, cache):
        if sym in cache:
            c = cache[sym]
        else:
            mc = M5_CACHE.get(sym)
            if mc and (time.time() - mc["ts"] < 240):
                c = mc["bars"]
            else:
                raw = hist(sym, "5", 5)
                c = [b for b in raw if b[0] + 300 <= time.time()]  # closed 5m candles only
                M5_CACHE[sym] = {"ts": time.time(), "bars": c}
            cache[sym] = c
        td = [b for b in c if day(b) == now().date()]
        prior = [b for b in c if day(b) < now().date()]
        if not td or not prior:
            return None
        y = [b for b in prior if day(b) == day(prior[-1])]
        if not y:
            return None
        return td, max(float(b[2]) for b in y), min(float(b[3]) for b in y)

    def get_desk_score(u):
        """Reuse v9.5 DESK_CACHE first to avoid extra Option Chain / Heavyweight calls."""
        dcache = G.get("DESK_CACHE") or {}
        td_str = now().strftime("%Y-%m-%d")
        cached = dcache.get((td_str, u, "", 11))
        if cached and (time.time() - cached.get("ts", 0) < 240):
            return int(cached["data"].get("score", 0) or 0)
        return int(G["desk"](u, "", strikes_n=11, interval_min=3, include_heavy=False).get("score", 0) or 0)

    def add(kind, sym, ms, side, entry, sl, tgt, bar, why):
        key = (str(now().date()), kind, sym, side)
        wtag, _ = w_tag_for(sym)
        with JOURNAL_LOCK:
            if any((e["day"], e["kind"], e["sym"], e["side"]) == key for e in journal):
                return
            journal.append({
                "day": key[0], "kind": kind, "sym": sym, "ms": ms, "side": side, "why": why,
                "w_tag": wtag, "t": int(bar[0]) + 300, "time": now().strftime("%H:%M"),
                "entry": round(float(entry), 2), "sl": round(float(sl), 2), "tgt": round(float(tgt), 2),
                "state": "Open", "r": None
            })
        save()

    def index_signal(u, cache):
        ms = G["INDEX"][u]
        x = intraday(ms, cache)
        if not x:
            return {"action": "WAIT", "why": "No closed 5m candles today"}
        td, ph, pl = x
        score = get_desk_score(u)
        c = float(td[-1][4])
        orh = max(float(b[2]) for b in td[:3])
        orl = min(float(b[3]) for b in td[:3])
        s = sweep(td, ph, pl)
        setup = None
        if s and s[0] * score > -25:
            setup = s
        elif len(td) > 4 and c > orh >= float(td[-2][4]) and score >= 35:
            setup = (1, c, (orh + orl) / 2.0, "range break + option pressure")
        elif len(td) > 4 and c < orl <= float(td[-2][4]) and score <= -35:
            setup = (-1, c, (orh + orl) / 2.0, "range break + option pressure")
        if not setup:
            return {
                "action": "WAIT", "ltp": round(c, 2), "score": score,
                "why": f"Watch OR {orl:.0f}/{orh:.0f} • PDL {pl:.0f} • PDH {ph:.0f}"
            }
        side, entry, sl, why = setup
        risk = abs(entry - sl)
        if risk <= 0 or side * (entry - sl) <= 0:
            return {"action": "WAIT", "ltp": round(c, 2), "score": score, "why": "Invalid SL geometry"}
        tgt = entry + side * 2.0 * risk
        add("Index 1:2", u, ms, side, entry, sl, tgt, td[-1], why)
        return {
            "action": "BUY CE" if side == 1 else "BUY PE", "ltp": round(c, 2), "score": score, "why": why,
            "entry": round(entry, 2), "sl": round(sl, 2), "tgt": round(tgt, 2)
        }

    def build_live_candidates():
        """Build range-edge + relative-alpha candidate list directly from v9.5 S['rows'] + LIVE_OHLC."""
        rows = (G.get("S") or {}).get("rows") or []
        ohlc = G.get("LIVE_OHLC") or {}
        out = []
        for r in rows:
            sym = r.get("sym")
            if not sym or sym not in ohlc:
                continue
            op, hi, lo, lp, vol, chg = ohlc[sym]
            if lp <= 0 or hi <= lo:
                continue
            pos = (lp - lo) / max(hi - lo, lp * 0.001)
            surge = abs(float(r.get("rs", 0) or 0)) + abs(float(r.get("score", 50) or 50) - 50.0) / 10.0
            out.append({
                "sym": sym, "pos": pos, "surge": surge,
                "rs": float(r.get("rs", 0) or 0), "chg": float(chg), "score": int(r.get("score", 50) or 50)
            })
        return out

    def sniper(cache):
        """Cash 1:4 Sweep Sniper: strictly closed 5m candles + side-aware 1:4 geometry + room check."""
        cands = build_live_candidates()
        if not cands:
            return
        for side in (1, -1):
            near = [r for r in cands if (r["pos"] <= 0.42 if side == 1 else r["pos"] >= 0.58)]
            for r in sorted(near, key=lambda x: x["surge"], reverse=True)[:3]:
                if not under_cap(4300):
                    return
                try:
                    ms = f"NSE:{r['sym']}-EQ"
                    x = intraday(ms, cache)
                    s = x and sweep(*x)
                    if not s or s[0] != side:
                        continue
                    _, entry, sl, why = s
                    risk = abs(entry - sl)
                    if side * (entry - sl) <= 0:
                        continue
                    prev_rng = max(float(x[1]) - float(x[2]), entry * 0.005)
                    # Tight 1:4 SL gate: 0.20%–0.60% risk & 4R reachable inside ~1.25x prior day range
                    if (entry * 0.0020 <= risk <= entry * 0.0060) and (4.0 * risk <= 1.25 * prev_rng):
                        tgt = entry + side * 4.0 * risk
                        add("Cash 1:4", r["sym"], ms, side, entry, sl, tgt, x[0][-1], why)
                except Exception as e:
                    S["msg"] = f"{r['sym']}: {str(e)[:90]}"

    def track(cache):
        changed = False
        td_str = str(now().date())
        hm = now().strftime("%H:%M")
        with JOURNAL_LOCK:
            open_items = [e for e in journal if e["state"] == "Open" and e["day"] == td_str]
        for e in open_items:
            if not under_cap(4400):
                break
            try:
                if e["ms"] not in cache:
                    intraday(e["ms"], cache)
                bars = cache.get(e["ms"]) or []
                side, risk = int(e["side"]), abs(float(e["entry"]) - float(e["sl"])) or 1.0
                for b in bars:
                    if b[0] < e["t"]:
                        continue
                    # Conservative: check SL hit before Target hit on same candle
                    if side * ((float(b[3]) if side == 1 else float(b[2])) - float(e["sl"])) <= 0:
                        e["state"], e["r"], changed = "SL", -1.0, True
                        break
                    if side * ((float(b[2]) if side == 1 else float(b[3])) - float(e["tgt"])) >= 0:
                        e["state"] = "Target"
                        e["r"] = round(abs(float(e["tgt"]) - float(e["entry"])) / risk, 1)
                        changed = True
                        break
                if e["state"] == "Open" and hm >= "15:15" and bars:
                    e["state"] = "Time exit"
                    e["r"] = round(side * (float(bars[-1][4]) - float(e["entry"])) / risk, 2)
                    changed = True
            except Exception:
                pass
        if changed:
            save()

    def cycle():
        if S["cycle_busy"] or not under_cap(4250):
            return
        S["cycle_busy"] = True
        try:
            cache = {}
            for u in ("NIFTY", "BANKNIFTY"):
                if under_cap(4300):
                    S["index"][u] = index_signal(u, cache)
            if now().strftime("%H:%M") <= "14:30" and under_cap(4250):
                sniper(cache)
            track(cache)
            S["at"] = now().strftime("%H:%M:%S IST")
            S["msg"] = f"Live scan synced at {S['at']}"
        except Exception as e:
            S["msg"] = f"Cycle note: {str(e)[:110]}"
        finally:
            S["cycle_busy"] = False

    def loop():
        while True:
            try:
                t = now()
                if (G["connected"]() and trading_day() and "09:45" <= t.strftime("%H:%M") <= "15:25"
                        and under_cap(4200) and time.time() - S["last"] >= 300):
                    S["last"] = time.time()
                    cycle()
            except Exception as e:
                S["msg"] = str(e)[:110]
            time.sleep(30)

    def swing():
        """Daily 10-bar sweep in direction of 50D trend + 1Y backtest. Reuses v9.5 DAILY_CACHE (0 extra calls!)."""
        picks, results = [], []
        syms = sorted(G["fno"]())
        get_daily = G.get("get_daily_cached")
        for n, sym in enumerate(syms):
            if n % 15 == 0:
                S["msg"] = f"Swing scan {n + 1}/{len(syms)} ({sym})"
            try:
                c = get_daily(sym) if get_daily else hist(f"NSE:{sym}-EQ", "D", 365)
            except Exception as e:
                if "limit" in str(e).lower() or "5,000" in str(e):
                    raise
                continue
            if not c:
                continue
            c = list(c)
            if day(c[-1]) == now().date() and now().strftime("%H:%M") < "15:30":
                c = c[:-1]
            if len(c) < 80:
                continue
            ema = float(c[0][4])
            for i in range(1, len(c)):
                _, o, h, l, cl, v = [float(x) for x in c[i][:6]]
                ema += (cl - ema) * 2.0 / 51.0
                if i < 60:
                    continue
                lo10 = min(float(b[3]) for b in c[i - 10:i])
                hi10 = max(float(b[2]) for b in c[i - 10:i])
                side = 1 if (l < lo10 < cl and cl > o and cl > ema) else (-1 if (h > hi10 > cl and cl < o and cl < ema) else 0)
                if not side:
                    continue
                sl = l if side == 1 else h
                risk_close = abs(cl - sl)
                if i == len(c) - 1:
                    wtag, h3b = w_tag_for(sym)
                    picks.append({
                        "sym": sym, "opt": "CE" if side == 1 else "PE", "close": round(cl, 2),
                        "sl": round(sl, 2), "tgt": round(cl + side * 3.0 * risk_close, 2),
                        "w_tag": wtag, "h3": h3b, "turnover": cl * v
                    })
                elif i + 4 < len(c):
                    entry = float(c[i + 1][1])
                    risk = side * (entry - sl)
                    if risk <= entry * 0.003:
                        continue
                    out = side * (float(c[i + 4][4]) - entry) / risk
                    for b in c[i + 1:i + 5]:
                        if side * ((float(b[3]) if side == 1 else float(b[2])) - sl) <= 0:
                            out = -1.0
                            break
                        if side * ((float(b[2]) if side == 1 else float(b[3])) - entry) >= 3.0 * risk:
                            out = 3.0
                            break
                    results.append(out - 0.002 * entry / risk)
        if results:
            avg = sum(results) / len(results)
            S["swing_test"] = (
                f"1Y Pure Stock Backtest ({len(results)} trades): win {sum(r > 0 for r in results) / len(results):.0%}, "
                f"avg {avg:+.2f}R (stock price, not option premium)"
                + ("" if avg > 0.1 else ". WEAK EDGE: do not trade")
            )
        S["swing"] = sorted(picks, key=lambda p: p["turnover"], reverse=True)[:12]
        S["msg"] = f"Swing scan done ({len(S['swing'])} picks • {now().strftime('%H:%M IST')})"

    def brief_job():
        try:
            rows = (G.get("S") or {}).get("rows") or []
            order = sorted(rows, key=lambda r: float(r.get("chg", 0) or 0))
            with JOURNAL_LOCK:
                open_sigs = [
                    (e["sym"], e["kind"], "BUY" if e["side"] == 1 else "SELL")
                    for e in journal if e["day"] == str(now().date()) and e["state"] == "Open"
                ]
            facts = {
                "time_ist": now().strftime("%d %b %H:%M IST"),
                "stocks_up_pct": round(100 * sum(float(r.get("chg", 0) or 0) > 0 for r in rows) / max(len(rows), 1)),
                "top_gainers": [(r["sym"], r["chg"]) for r in order[-3:]],
                "top_losers": [(r["sym"], r["chg"]) for r in order[:3]],
                "gmm_regime": ((G.get("REGIME") or {}).get("regime") or {}).get("label"),
                "index_signals": S["index"],
                "open_signals": open_sigs[:8],
                "swing_picks": [(p["sym"], p["opt"], p["w_tag"]) for p in S["swing"][:5]],
                "swing_test": S["swing_test"]
            }
            fallback = "\n".join([
                f"Live Quant Brief ({facts['time_ist']})",
                f"• Breadth: {facts['stocks_up_pct']}% stocks up | GMM: {facts['gmm_regime'] or 'N/A'}",
                f"• Leaders: {facts['top_gainers']} | Laggards: {facts['top_losers']}",
                f"• Index Desk: { {k: v.get('action') for k, v in (S['index'] or {}).items()} }",
                f"• Open Signals: {open_sigs or 'None'}",
                f"• Swing Picks: {facts['swing_picks'] or 'Run Swing Scan'}"
            ])
            prompt = (
                "Write a crisp market briefing for an Indian trader in simple Romanized Bengali (Bangla in English letters): "
                "market tone, Nifty/BankNifty view, what to watch, what to avoid. "
                "Use ONLY the data below, invent nothing, no certainty claims, max 110 words.\n\n"
                + json.dumps(facts)
            )
            gkey = os.environ.get("GEMINI_API_KEY", "").strip()
            if gkey:
                disc = G.get("discover_gemini_models")
                models = disc(gkey) if disc else ["gemini-2.5-flash", "gemini-2.0-flash"]
                body = {"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"temperature": 0.3}}
                for mname in models:
                    try:
                        r = requests.post(
                            f"https://generativelanguage.googleapis.com/v1beta/models/{mname}:generateContent?key={gkey}",
                            json=body, timeout=25
                        )
                        if r.status_code == 200:
                            parts = r.json().get("candidates", [{}])[0].get("content", {}).get("parts", [])
                            txt = "\n".join(p.get("text", "") for p in parts if p.get("text") and not p.get("thought")).strip()
                            if txt:
                                S["brief"] = txt
                                return
                    except Exception:
                        continue
            S["brief"] = fallback
        except Exception as e:
            S["brief"] = f"Briefing note: {str(e)[:100]}"
        finally:
            S["brief_busy"] = False

    @bp.route("/pro")
    def page():
        return Response(PAGE, mimetype="text/html")

    @bp.route("/pro/data")
    def data():
        with JOURNAL_LOCK:
            snap_log = list(journal[-30:][::-1])
            done = [float(e["r"]) for e in journal if e.get("r") is not None]
        stats = (
            f"{len(done)} closed • {sum(r > 0 for r in done)} wins ({100*sum(r > 0 for r in done)/len(done):.0f}%) • Net {sum(done):+.2f}R"
            if done else "No closed signals yet"
        )
        u = G.get("API_USAGE") or {}
        return jsonify(
            index=S["index"], swing=S["swing"], swing_test=S["swing_test"],
            msg=S["msg"], brief=S["brief"], stats=stats, log=snap_log,
            busy=S["busy"], brief_busy=S["brief_busy"], cycle_busy=S["cycle_busy"],
            api_count=u.get("count", 0)
        )

    @bp.route("/pro/run", methods=["POST"])
    def run_cycle():
        if not is_admin():
            return jsonify(error="Admin only"), 403
        if G["connected"]() and not S["cycle_busy"]:
            threading.Thread(target=cycle, daemon=True).start()
        return jsonify(ok=True)

    @bp.route("/pro/swing", methods=["POST"])
    def run_swing():
        if not is_admin():
            return jsonify(error="Admin only"), 403
        def work():
            try:
                swing()
            except Exception as e:
                S["msg"] = f"Swing failed: {str(e)[:110]}"
            finally:
                S["busy"] = False
        if G["connected"]() and not S["busy"]:
            S["busy"] = True
            threading.Thread(target=work, daemon=True).start()
        return jsonify(ok=True)

    @bp.route("/pro/brief", methods=["POST"])
    def run_brief():
        if not is_admin():
            return jsonify(error="Admin only"), 403
        if not S["brief_busy"]:
            S["brief_busy"] = True
            S["brief"] = "Generating Bengali briefing..."
            threading.Thread(target=brief_job, daemon=True).start()
        return jsonify(ok=True)

    @bp.route("/pro/log")
    def log():
        if not is_admin():
            return jsonify(error="Admin only"), 403
        return send_file(os.path.abspath(LOG), as_attachment=True) if os.path.exists(LOG) else ("Empty", 404)

    @bp.route("/pro/log.csv")
    def log_csv():
        if not is_admin():
            return jsonify(error="Admin only"), 403
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["day", "time", "kind", "sym", "side", "entry", "sl", "tgt", "state", "r", "w_tag", "why"])
        with JOURNAL_LOCK:
            for e in journal:
                w.writerow([
                    e.get("day"), e.get("time"), e.get("kind"), e.get("sym"),
                    "BUY" if e.get("side") == 1 else "SELL",
                    e.get("entry"), e.get("sl"), e.get("tgt"),
                    e.get("state"), e.get("r"), e.get("w_tag", ""), e.get("why", "")
                ])
        return Response(
            buf.getvalue(), mimetype="text/csv",
            headers={"Content-Disposition": "attachment; filename=quantflow_journal.csv"}
        )

    threading.Thread(target=loop, daemon=True).start()
    return bp

PAGE = """<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>QuantFlow • Trade Desk (/pro)</title>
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
  pre{white-space:pre-wrap;font-family:inherit;font-size:12.5px;line-height:1.55;margin:8px 0 0;color:#1e293b}
  .tag{font-size:10.5px;font-weight:800;padding:3px 8px;border-radius:99px;display:inline-block}
  .t-up{background:#dcfce7;color:#15803d}.t-fall{background:#fee2e2;color:#b91c1c}.t-mid{background:#f1f5f9;color:#475569}.t-warn{background:#fef3c7;color:#92400e}
  .sym-link{color:#0f172a;text-decoration:none;font-weight:800}.sym-link:hover{color:#0284c7;text-decoration:underline}
</style>
<header>
  <div class="brand">Quant<span>Flow</span> • Trade Desk (/pro)</div>
  <div style="display:flex;gap:6px;align-items:center;flex-wrap:wrap">
    <span id="apiB" class="tag" style="background:#334155;color:#e2e8f0">API: –</span>
    <a class="btn dark" href="/">&#8592; Home (v9.5)</a>
    <a class="btn dark" href="/o930">&#9200; 9:30 Radar</a>
  </div>
</header>
<div class="wrap">
  <div class="card">
    <div style="display:flex;flex-wrap:wrap;gap:8px;align-items:center">
      <strong style="font-size:14px">&#9889; Bengali AI Briefing</strong>
      <button class="btn pri" onclick="post('brief')">Make Briefing</button>
      <button class="btn" onclick="post('run')" style="margin-left:auto">&#8635; Scan Index &amp; 1:4 Now</button>
    </div>
    <div id="m" style="font-size:11.5px;color:#0284c7;font-weight:700;margin-top:6px"></div>
    <pre id="b" style="color:#475569">Click "Make Briefing" for a quick Bengali desk summary.</pre>
  </div>

  <div class="card">
    <h3 style="margin:0 0 8px;font-size:14.5px">&#128202; Index Options (1:2 Sweep / ORB)</h3>
    <div id="i"></div>
  </div>

  <div class="card">
    <div style="display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:6px">
      <h3 style="margin:0;font-size:14.5px">&#127919; Intraday Signal Journal (Index 1:2 &amp; Cash 1:4)</h3>
      <a class="btn" href="/pro/log.csv" style="margin-left:auto">Download CSV</a>
      <a class="btn" href="/pro/log">JSON</a>
    </div>
    <div id="s" style="font-size:12px;color:#475569;font-weight:700;margin-bottom:8px"></div>
    <div id="l"></div>
  </div>

  <div class="card">
    <div style="display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:6px">
      <h3 style="margin:0;font-size:14.5px">&#128260; Stock Option Swing (3–4 Days • 1:3 RR + Weekly Tag)</h3>
      <button class="btn pri" onclick="post('swing')" style="margin-left:auto">Run Swing Scan (0 Extra API)</button>
    </div>
    <div id="w" style="font-size:12px;color:#475569;font-weight:600;margin-bottom:8px"></div>
    <div id="t"></div>
    <div style="font-size:11px;color:#64748b;margin-top:6px">Note: Expiry under 10 days away → use next month contract.</div>
  </div>
</div>
<script>
const $=i=>document.getElementById(i);
const actTag=a=>/CE|Buy/.test(a)?`<span class="tag t-up">${a}</span>`:/PE|Sell/.test(a)?`<span class="tag t-fall">${a}</span>`:`<span class="tag t-mid">${a||'WAIT'}</span>`;
const stTag=s=>s==='Target'?'<span class="tag t-up">Target</span>':s==='SL'?'<span class="tag t-fall">SL</span>':s==='Open'?'<span class="tag t-warn">Open</span>':`<span class="tag t-mid">${s||'–'}</span>`;
const tv=s=>`<a class="sym-link" href="https://in.tradingview.com/chart/?symbol=NSE%3A${encodeURIComponent(s)}" target="_blank">${s}</a>`;
const table=(h,r)=>`<div class="x"><table><thead><tr>${h.map(x=>`<th>${x}</th>`).join('')}</tr></thead><tbody>${r.length?r.map(a=>`<tr>${a.map(c=>`<td>${c??'–'}</td>`).join('')}</tr>`).join(''):`<tr><td colspan="${h.length}" style="text-align:center;color:#64748b;padding:14px">No entries yet.</td></tr>`}</tbody></table></div>`;
async function load(){
  if(document.hidden) return;
  const r=await fetch('/pro/data');
  if(r.status===401){location.href='/login';return;}
  const d=await r.json();
  if(d.api_count!=null) $('apiB').textContent=`API: ${d.api_count}/5k`;
  if(d.brief) $('b').textContent=d.brief;
  $('s').textContent=d.stats||'';
  $('w').textContent=d.swing_test||'Click "Run Swing Scan" (reuses v9.5 cached 1Y daily bars).';
  $('m').textContent=d.msg||'';
  $('i').innerHTML=table(['Index','Action','LTP','Entry','Stop','Target','Option Score','Reason'],
    Object.entries(d.index||{}).map(([k,x])=>[`<b>${k}</b>`,actTag(x.action),x.ltp,x.entry,x.sl,x.tgt,x.score,x.why]));
  $('l').innerHTML=table(['Time','Type','Symbol','Side','Entry','Stop','Target','State','R','Weekly Context','Setup'],
    (d.log||[]).map(e=>[e.day.slice(5)+' '+e.time,e.kind,tv(e.sym),actTag(e.side==1?'Buy':'Sell'),e.entry,e.sl,e.tgt,stTag(e.state),e.r!=null?(e.r>0?'+':'')+e.r+'R':'–',e.w_tag||'–',e.why]));
  $('t').innerHTML=table(['Stock (TV)','Option','Close','Stop','Target (3R)','Weekly Structure'],
    (d.swing||[]).map(p=>[tv(p.sym),actTag(p.opt),p.close,p.sl,p.tgt,p.w_tag||'–']));
}
async function post(x){await fetch('/pro/'+x,{method:'POST'});setTimeout(load,800);}
load();setInterval(load,20000);
</script>"""
