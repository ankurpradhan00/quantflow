"""9:30 model: will the first 15-min move continue, reverse, or do nothing?"""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import numpy as np
import joblib
from sklearn.linear_model import LogisticRegression
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.preprocessing import StandardScaler
from sklearn.pipeline import make_pipeline

try:
    import lightgbm as lgb
except Exception:
    lgb = None

IST = timezone(timedelta(hours=5, minutes=30))
MODEL = "model930.joblib"
NIFTY = "NSE:NIFTY50-INDEX"
BARRIER = 0.5  # target distance after 9:30, in daily ATR

def today():
    return datetime.now(IST).strftime("%Y-%m-%d")

def history(api, sym, days_back, chunk=92):
    """15-min candles grouped by date: {date: [(HH:MM, o, h, l, c, v), ...]}"""
    now, rows = datetime.now(IST), {}
    for start in range(0, days_back, chunk):
        end = now - timedelta(days=start)
        begin = end - timedelta(days=min(chunk, days_back - start) - 1)
        try:
            res = api(
                "/data/history", symbol=sym, resolution="15", date_format="1", cont_flag="1",
                range_from=begin.strftime("%Y-%m-%d"), range_to=end.strftime("%Y-%m-%d")
            )
            for r in res.get("candles", []):
                rows[r[0]] = r
        except Exception as e:
            msg = str(e).lower()
            if "limit" in msg or "5,000" in msg or "5000" in msg:
                raise
            print(sym, e)
    days = {}
    for ts in sorted(rows):
        d = datetime.fromtimestamp(ts, IST)
        days.setdefault(d.strftime("%Y-%m-%d"), []).append((d.strftime("%H:%M"), *rows[ts][1:6]))
    return {k: v for k, v in days.items() if v and v[0][0] == "09:15"}

def summary(b):
    return (b[0][1], max(x[2] for x in b), min(x[3] for x in b), b[-1][4], b[0][5])

def context(past):
    """Everything known before today's open. Needs 21 daily summaries."""
    past = past[-21:]
    tr = [max(b[1], a[3]) - min(b[2], a[3]) for a, b in zip(past, past[1:])]
    atr = float(np.mean(tr[-14:])) or 1.0
    o, h, l, c, _ = past[-1]
    return {
        "ph": h, "pl": l, "pc": c, "atr": atr,
        "clv": (2 * c - h - l) / max(h - l, 1e-9),
        "r5": (c - past[-6][3]) / atr,
        "r20": (c - past[0][3]) / atr,
        "hi": max(x[1] for x in past[1:]),
        "lo": min(x[2] for x in past[1:]),
        "v15": float(np.mean([x[4] for x in past[-10:]]))
    }

def features(items, nifty, sector):
    """items: [(sym, (o,h,l,c,v), ctx)]. Same code for training and live."""
    moves = {s: (b[3] - b[0]) / max(x["atr"], 1e-9) for s, b, x in items}
    groups = defaultdict(list)
    for s in moves:
        if s in sector:
            groups[sector[s]].append(s)
    ngap, nmove = nifty
    X, meta = [], []
    for s, (o, h, l, c, v), x in items:
        a = max(float(x["atr"]), 1e-9)
        d = 1 if c >= o else -1
        rng = max(h - l, 1e-9)
        ap = max(a / max(c, 1e-9) * 100.0, 0.05)
        with_, against = (x["ph"], x["pl"]) if d == 1 else (x["pl"], x["ph"])
        far, near = (h, l) if d == 1 else (l, h)
        wick = d * (far - c) / rng
        failed = float(d * (far - with_) > 0 and d * (c - with_) < 0)
        held = float(d * (c - with_) > 0)
        reclaim = float(d * (near - against) < 0 and d * (c - against) > 0)
        peers = [moves[p] for p in groups.get(sector.get(s), []) if p != s]
        sec = float(np.mean(peers)) if len(peers) >= 3 else 0.0
        X.append([
            d, d * (o - x["pc"]) / a, d * (c - o) / a, rng / a, wick,
            d * ((min(o, c) if d == 1 else max(o, c)) - near) / rng,
            np.log((max(v, 0) + 1.0) / (max(x["v15"], 0) + 1.0)),
            d * (c - (h + l + c) / 3.0) / a,
            failed, held, reclaim, d * x["clv"], d * x["r5"], d * x["r20"],
            d * (c - (x["hi"] if d == 1 else x["lo"])) / a, ap,
            d * ngap / ap, d * nmove / ap, d * ((c / max(o, 1e-9) - 1.0) * 100.0 - nmove) / ap, d * sec
        ])
        tags = []
        if reclaim: tags.append("Low sweep reclaim" if d == 1 else "High sweep rejection")
        if failed: tags.append("Failed breakout" if d == 1 else "Failed breakdown")
        if held and v > 1.5 * x["v15"]: tags.append("Breakout + volume" if d == 1 else "Breakdown + volume")
        if wick > 0.5: tags.append("Rejection wick")
        meta.append({"sym": s, "d": d, "h": round(float(h), 2), "l": round(float(l), 2), "tags": ", ".join(tags)})
    return np.array(X, float), meta

def label(bars, d, c, atr):
    for _, o, h, l, cl, v in bars[1:]:
        up, dn = h >= c + BARRIER * atr, l <= c - BARRIER * atr
        if up or dn:
            return 0 if (up and dn) else (1 if up == (d == 1) else 2)
    return 0

def fit(X, y):
    if lgb is not None:
        gbm = lgb.LGBMClassifier(
            n_estimators=200, learning_rate=0.02, num_leaves=15, min_child_samples=300,
            subsample=0.7, subsample_freq=1, colsample_bytree=0.7, reg_lambda=10,
            n_jobs=1, verbose=-1
        ).fit(X, y)
    else:
        gbm = HistGradientBoostingClassifier(
            max_iter=200, learning_rate=0.02, max_leaf_nodes=15, min_samples_leaf=300,
            l2_regularization=10.0, random_state=42
        ).fit(X, y)
    logit = make_pipeline(StandardScaler(), LogisticRegression(C=0.1, max_iter=1000)).fit(X, y)
    return gbm, logit

def predict(models, X):
    return sum(m.predict_proba(X) for m in models) / len(models)

def top_indices(P, k, n=5):
    """Rank descending by P(class=k) - P(class=opposite), where k in (1=Cont, 2=Rev)."""
    score = P[:, k] - P[:, 3 - k]
    return np.argsort(score)[::-1][:n]

def train(api, syms, sector, say):
    say("Nifty history")
    nf = history(api, NIFTY, 364)
    nd = sorted(nf)
    ng = {
        d: ((nf[d][0][1] / nf[p][-1][4] - 1.0) * 100.0, (nf[d][0][4] / nf[d][0][1] - 1.0) * 100.0)
        for p, d in zip(nd, nd[1:])
    }
    dates_map = defaultdict(list)
    for n, s in enumerate(syms):
        say(f"History {n + 1}/{len(syms)} ({s})")
        hist = history(api, f"NSE:{s}-EQ", 364)
        dates = sorted(hist)
        summ = [summary(hist[d]) for d in dates]
        for i in range(21, len(dates)):
            bars = hist[dates[i]]
            if dates[i] != today() and len(bars) >= 20:
                dates_map[dates[i]].append((s, tuple(bars[0][1:]), context(summ[:i]), bars))
    say("Training and testing (Purged 60D Holdout)")
    days = []
    for d in sorted(dates_map):
        rows = dates_map[d]
        if d in ng and len(rows) >= 50:
            X, meta = features([r[:3] for r in rows], ng[d], sector)
            y = np.array([label(r[3], m["d"], r[1][3], r[2]["atr"]) for r, m in zip(rows, meta)])
            days.append((X, y))
    if len(days) < 120:
        raise Exception(f"Only {len(days)} usable days; check history errors in the log")
    purge = 3 if len(days) > 65 else 0
    tr, te = days[:-(60 + purge)], days[-60:]
    model = fit(np.vstack([x for x, _ in tr]), np.concatenate([y for _, y in tr]))
    report = []
    ally = np.concatenate([y for _, y in te])
    for k, name in ((1, "Continuation"), (2, "Reversal")):
        picked = []
        for X, y in te:
            P = predict(model, X)
            picked += list(y[top_indices(P, k, 5)])
        picked = np.array(picked)
        hit, miss = (picked == k).mean(), (picked == 3 - k).mean()
        base, against = (ally == k).mean(), (ally == 3 - k).mean()
        edge = (hit - miss) - (base - against)
        report.append(
            f"{name} top 5, last 60 days: target first {hit:.0%}, opposite first {miss:.0%} "
            f"(all stocks {base:.0%} / {against:.0%})"
            + ("" if edge > 0.05 else ". WEAK EDGE: do not trade")
        )
    final = fit(np.vstack([x for x, _ in days]), np.concatenate([y for _, y in days]))
    joblib.dump({"m": final, "report": report, "engine": "lightgbm" if lgb else "hist_gboost"}, MODEL)
    return report
