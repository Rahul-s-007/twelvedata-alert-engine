#!/usr/bin/env python3
"""Self-check for levels 4 and 5, written for this engine (not part of the
organisers' evals).

Feeds synthetic ticks through POST /eval/ticks and compares the alerts with
an independent reference implementation of candles, indicators and firing.

    python3 evals/selfcheck.py --url http://localhost:8080 --token "$EVAL_TOKEN"

Standard library only."""
import argparse, json, math, os, random, sys, time, urllib.request, urllib.error, uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

p = argparse.ArgumentParser()
p.add_argument("--url", default="http://127.0.0.1:18080")
p.add_argument("--token", default=os.environ.get("EVAL_TOKEN", ""), help="bearer token of POST /eval/ticks")
p.add_argument("--only", default="l4,l5")
p.add_argument("--users", type=int, default=300)
p.add_argument("--rules-per-user", type=int, default=20)
p.add_argument("--symbols", type=int, default=500)
p.add_argument("--ticks", type=int, default=60000)
args = p.parse_args()
RUN = uuid.uuid4().hex[:6]


def call(method, path, body=None, token=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(args.url + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", "Bearer " + token)
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def ts(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + "%03dZ" % (t.microsecond // 1000)


def feed(ticks, chunk=1000):
    lat = []
    for i in range(0, len(ticks), chunk):
        t0 = time.time()
        st, body = call("POST", "/eval/ticks", {"ticks": ticks[i:i + chunk]}, args.token)
        lat.append(time.time() - t0)
        if st != 200 or body.get("accepted") != len(ticks[i:i + chunk]):
            print("  feed failed:", st, body); sys.exit(1)
    return lat


# ---------- reference indicators over closed candles ----------
def sma(closes, n):
    return sum(closes[-n:]) / n if len(closes) >= n else None

def ema_series(closes, n):
    if len(closes) < n: return []
    out = [sum(closes[:n]) / n]; k = 2 / (n + 1)
    for c in closes[n:]:
        out.append(c * k + out[-1] * (1 - k))
    return out

def ema(closes, n):
    s = ema_series(closes, n)
    return s[-1] if s else None

def rsi(closes, n):
    if len(closes) < n + 1: return None
    gains = [max(closes[i] - closes[i - 1], 0) for i in range(1, len(closes))]
    losses = [max(closes[i - 1] - closes[i], 0) for i in range(1, len(closes))]
    ag = sum(gains[:n]) / n; al = sum(losses[:n]) / n
    for g, l in zip(gains[n:], losses[n:]):
        ag = (ag * (n - 1) + g) / n; al = (al * (n - 1) + l) / n
    if al == 0: return 100.0
    return 100 - 100 / (1 + ag / al)

def roc(closes, n):
    return (closes[-1] / closes[-1 - n] - 1) * 100 if len(closes) >= n + 1 else None

def bb(closes, n, k, which):
    if len(closes) < n: return None
    w = closes[-n:]; m = sum(w) / n
    sd = math.sqrt(sum((x - m) ** 2 for x in w) / n)
    return {"upper_band": m + k * sd, "middle_band": m, "lower_band": m - k * sd}[which]

def macd(closes, fast, slow, sig, which):
    if len(closes) < slow + sig - 1: return None
    ef = ema_series(closes, fast)[slow - fast:]; es = ema_series(closes, slow)
    line = [a - b for a, b in zip(ef, es)]
    s = ema_series(line, sig)
    if not s: return None
    return {"macd": line[-1], "macd_signal": s[-1], "macd_hist": line[-1] - s[-1]}[which]


def gt(l, r): return l is not None and r is not None and l > r
def lt(l, r): return l is not None and r is not None and l < r

def crosses_above(prev, cur):
    if any(v is None for v in (*prev, *cur)): return False
    return prev[0] <= prev[1] and cur[0] > cur[1]

def crosses_below(prev, cur):
    if any(v is None for v in (*prev, *cur)): return False
    return prev[0] >= prev[1] and cur[0] < cur[1]


def level4():
    print("Level 4: stream indicators on EVAL symbols")
    sym = "EVAL:L4%s" % RUN
    user = "l4-" + RUN
    ind = lambda name, interval="1min", **kw: {"indicator": dict(name=name, interval=interval, **kw)}
    rules = {
        "rsi<35": {"left": ind("rsi", time_period=14), "op": "lt", "right": {"value": 35}},
        "rsi>65": {"left": ind("rsi", time_period=14), "op": "gt", "right": {"value": 65}},
        "price x> sma20": {"left": {"price": {}}, "op": "crosses_above", "right": ind("sma", time_period=20)},
        "price x< ema9 5min": {"left": {"price": {}}, "op": "crosses_below", "right": ind("ema", "5min", time_period=9)},
        "ema9 x> sma20": {"left": ind("ema", time_period=9), "op": "crosses_above", "right": ind("sma", time_period=20)},
        "macd hist>0": {"left": ind("macd", output="macd_hist"), "op": "gt", "right": {"value": 0}},
        "macd x< signal": {"left": ind("macd"), "op": "crosses_below", "right": ind("macd", output="macd_signal")},
        "price<bb lower": {"left": {"price": {}}, "op": "lt", "right": ind("bbands", output="lower_band")},
        "roc>0.05": {"left": ind("roc", time_period=10), "op": "gt", "right": {"value": 0.05}},
        "all rsi<45 & price<sma": {"all": [
            {"left": ind("rsi", time_period=14), "op": "lt", "right": {"value": 45}},
            {"left": {"price": {}}, "op": "lt", "right": ind("sma", time_period=20)}]},
    }
    ids = {}
    for name, cond in rules.items():
        st, body = call("POST", "/users/%s/rules" % user, {"name": name, "symbols": [sym], "condition": cond})
        if st != 201:
            print("  [FAIL] create %s: %s %s" % (name, st, body)); return False
        ids[body["rule_id"]] = name

    rnd = random.Random(7)
    t = datetime(2026, 12, 12, 10, 0, 0, tzinfo=timezone.utc)
    price = 100.0
    ticks, seq = [], []
    for _ in range(6 * 60 * 12):  # 6 hours, a tick about every 5 s
        t += timedelta(milliseconds=rnd.randint(1500, 8500))
        price = round(price * (1 + rnd.gauss(0, 0.0007)), 4)
        ticks.append({"symbol": sym, "price": price, "timestamp": ts(t)})
        seq.append((t, price))

    # reference
    closes = {"1min": [], "5min": []}
    cur = {"1min": None, "5min": None}
    width = {"1min": 60, "5min": 300}
    expected = {n: [] for n in rules}
    active = {n: False for n in rules}
    prev = None

    def snapshot(px):
        c1, c5 = closes["1min"], closes["5min"]
        return {
            "price": px, "rsi": rsi(c1, 14), "sma20": sma(c1, 20), "ema9": ema(c1, 9), "ema9_5": ema(c5, 9),
            "macd": macd(c1, 12, 26, 9, "macd"), "sig": macd(c1, 12, 26, 9, "macd_signal"),
            "hist": macd(c1, 12, 26, 9, "macd_hist"), "bbl": bb(c1, 20, 2, "lower_band"), "roc": roc(c1, 10),
        }

    for when, px in seq:
        for iv in closes:
            bucket = int(when.timestamp()) // width[iv]
            if cur[iv] is not None and bucket != cur[iv][0]:
                closes[iv].append(cur[iv][1])
            cur[iv] = (bucket, px)
        s = snapshot(px)
        pv = prev or {k: None for k in s}
        truth = {
            "rsi<35": lt(s["rsi"], 35), "rsi>65": gt(s["rsi"], 65),
            "price x> sma20": crosses_above((pv["price"], pv["sma20"]), (s["price"], s["sma20"])),
            "price x< ema9 5min": crosses_below((pv["price"], pv["ema9_5"]), (s["price"], s["ema9_5"])),
            "ema9 x> sma20": crosses_above((pv["ema9"], pv["sma20"]), (s["ema9"], s["sma20"])),
            "macd hist>0": gt(s["hist"], 0),
            "macd x< signal": crosses_below((pv["macd"], pv["sig"]), (s["macd"], s["sig"])),
            "price<bb lower": lt(s["price"], s["bbl"]),
            "roc>0.05": gt(s["roc"], 0.05),
            "all rsi<45 & price<sma": lt(s["rsi"], 45) and lt(s["price"], s["sma20"]),
        }
        for n, v in truth.items():
            if v and not active[n]:
                expected[n].append(ts(when))
            active[n] = v
        prev = s

    lat = feed(ticks)
    st, body = call("GET", "/users/%s/alerts" % user)
    got = {n: [] for n in rules}
    for a in body["alerts"]:
        got[ids[a["rule_id"]]].append(a["triggered_at"])
    ok = True
    for n in rules:
        g, e = sorted(got[n]), sorted(expected[n])
        good = g == e
        ok &= good
        print("  [%s] %-24s expected %3d, got %3d%s" % ("PASS" if good else "FAIL", n, len(e), len(g),
              "" if good else "  missing=%s extra=%s" % (sorted(set(e) - set(g))[:3], sorted(set(g) - set(e))[:3])))
    ids_seen = [a["alert_id"] for a in body["alerts"]]
    print("  alerts %d, unique ids %s, feed batch max %.0f ms" % (len(ids_seen), len(set(ids_seen)) == len(ids_seen), max(lat) * 1000))

    # out-of-order and auth
    st, b = call("POST", "/eval/ticks", {"ticks": [{"symbol": sym, "price": 1, "timestamp": ts(t + timedelta(seconds=5))},
                                                    {"symbol": sym, "price": 1, "timestamp": ts(t - timedelta(seconds=5))}]}, args.token)
    print("  [%s] out-of-order batch -> %s %s" % ("PASS" if st == 400 else "FAIL", st, b)); ok &= st == 400
    st2, b2 = call("GET", "/users/%s/alerts" % user)
    same = len(b2["alerts"]) == len(body["alerts"])
    print("  [%s] rejected batch applied nothing" % ("PASS" if same else "FAIL")); ok &= same
    st, b = call("POST", "/eval/ticks", {"ticks": []}); print("  [%s] no token -> %s" % ("PASS" if st == 401 else "FAIL", st)); ok &= st == 401
    return ok


def level5():
    print("Level 5: scale (%d users x %d rules, %d symbols, %d ticks)" % (args.users, args.rules_per_user, args.symbols, args.ticks))
    rnd = random.Random(11)
    syms = ["EVAL:S%s%04d" % (RUN, i) for i in range(args.symbols)]
    base = {s: rnd.uniform(10, 500) for s in syms}
    plan = []  # (user, symbol, op, threshold)
    for u in range(args.users):
        for r in range(args.rules_per_user):
            s = rnd.choice(syms)
            op = rnd.choice(["gt", "lt", "crosses_above", "crosses_below"])
            plan.append(("l5-%s-%d" % (RUN, u), s, op, round(base[s] * rnd.uniform(0.97, 1.03), 4)))

    def create(item):
        user, s, op, thr = item
        st, body = call("POST", "/users/%s/rules" % user, {"name": "%s %s %s" % (s, op, thr), "symbols": [s],
                        "condition": {"left": {"price": {}}, "op": op, "right": {"value": thr}}})
        return body.get("rule_id") if st == 201 else None

    t0 = time.time()
    with ThreadPoolExecutor(16) as ex:
        rule_ids = list(ex.map(create, plan))
    if None in rule_ids:
        print("  [FAIL] rule creation failed"); return False
    print("  created %d rules in %.1f s" % (len(plan), time.time() - t0))

    t = datetime(2026, 12, 12, 11, 0, 0, tzinfo=timezone.utc)
    px = dict(base); ticks = []
    for i in range(args.ticks):
        s = rnd.choice(syms)
        t += timedelta(milliseconds=rnd.randint(1, 40))
        px[s] = round(px[s] * (1 + rnd.gauss(0, 0.002)), 4)
        ticks.append({"symbol": s, "price": px[s], "timestamp": ts(t)})

    # reference
    by_symbol = {}
    for k, (user, s, op, thr) in enumerate(plan):
        by_symbol.setdefault(s, []).append(k)
    active = [False] * len(plan); expected = [0] * len(plan); last = {}
    for tk in ticks:
        s, v = tk["symbol"], tk["price"]; pv = last.get(s)
        for k in by_symbol.get(s, ()):
            op, thr = plan[k][2], plan[k][3]
            if op == "gt": truth = v > thr
            elif op == "lt": truth = v < thr
            elif op == "crosses_above": truth = pv is not None and pv <= thr and v > thr
            else: truth = pv is not None and pv >= thr and v < thr
            if truth and not active[k]: expected[k] += 1
            active[k] = truth
        last[s] = v

    t0 = time.time()
    lat = feed(ticks, chunk=2000)
    dt = time.time() - t0
    lat.sort()
    print("  fed %d ticks in %.2f s (%.0f ticks/s); batch p50 %.0f ms, max %.0f ms" % (
        len(ticks), dt, len(ticks) / dt, lat[len(lat) // 2] * 1000, lat[-1] * 1000))

    users = sorted({pl[0] for pl in plan})
    def alerts(user):
        return call("GET", "/users/%s/alerts" % user)[1]["alerts"]
    with ThreadPoolExecutor(16) as ex:
        all_alerts = [a for lst in ex.map(alerts, users) for a in lst]
    got = {}
    for a in all_alerts:
        got[a["rule_id"]] = got.get(a["rule_id"], 0) + 1
    bad = sum(1 for k, rid in enumerate(rule_ids) if got.get(rid, 0) != expected[k])
    total = sum(expected)
    print("  [%s] alerts: expected %d, got %d, rules with a wrong count: %d" % ("PASS" if bad == 0 and total == len(all_alerts) else "FAIL", total, len(all_alerts), bad))
    st, status = call("GET", "/status")
    print("  status stream:", json.dumps(status.get("stream")))
    return bad == 0


ok = True
if "l4" in args.only: ok &= level4()
if "l5" in args.only: ok &= level5()
print("RESULT:", "PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
