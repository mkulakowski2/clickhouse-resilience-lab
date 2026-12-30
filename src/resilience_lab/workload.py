"""Predict a recurring synthetic read burst, then test the decision against unseen traffic."""
import math
import statistics
import time

from .drills import check, scale, validate_copies, readiness
from .cluster import parallel

# Compressed workload. Counts are simultaneous requests, not queries per second.
TRAIN = [[4, 8, 16, 34, 25, 9], [5, 8, 18, 36, 26, 8], [4, 9, 17, 35, 27, 10]]
HOLDOUT = [5, 7, 19, 37, 28, 9]
SLOT_SECONDS = 30
REQUEST = ("SELECT sum(cityHash64(id, account, cents, k)) FROM balanced "
           "ARRAY JOIN range(8) AS k SETTINGS max_threads=1, use_query_cache=0")


def p95(xs):
    return sorted(xs)[math.ceil(.95*len(xs))-1]


def mae(pred, actual):
    return round(statistics.mean(abs(x-y) for x,y in zip(pred,actual)), 2)


def predict(history):
    """Seasonal median by time slot. Abstain on inadequate or inconsistent telemetry."""
    if len(history) < 3 or len(history[0]) < 2 or any(len(x)!=len(history[0]) for x in history):
        raise ValueError("need at least three complete, aligned cycles")
    result=[]
    for slot in zip(*history):
        if any(not all(math.isfinite(w[k]) and w[k]>0 for k in ("requests","p95_ms")) for w in slot):
            raise ValueError("missing or invalid history")
        result.append({k:statistics.median(w[k] for w in slot) for k in ("requests","p95_ms")})
    return result


def recommend(predicted, slo, copies, quorum, cross_site, lead_seconds, need_site_loss=True):
    """One additional A replica is the only allowed action in this exercise."""
    if cross_site and max(copies[0]+1,copies[1]) >= quorum:
        return "BLOCK_ACK_POLICY"
    if (need_site_loss and min(copies) < quorum) or sum(copies)<quorum:
        return "BLOCK_AVAILABILITY"
    hits = [x["p95_ms"]>slo for x in predicted]
    first = next((i for i in range(len(hits)-1) if hits[i] and hits[i+1]), None)
    if first is None:
        return "HOLD"
    if first*SLOT_SECONDS <= lead_seconds:
        return "TOO_LATE"
    return "PREPARE"


def burst(c, pool, size, expected):
    # Each designated serving replica admits one query at a time. A worker's queue
    # delay is included in client response time. All requests arrive together.
    t0 = time.perf_counter()
    def worker(item):
        i,n = item
        times=[]
        for _ in range(i,size,len(pool)):
            value = c.query(n,REQUEST)
            check(value == expected,"read fingerprint mismatch")
            times.append(round((time.perf_counter()-t0)*1000,3))
        return times
    times = [t for batch in parallel(list(enumerate(pool)),worker) for t in batch]
    check(len(times)==size,"lost read")
    return dict(requests=size, p95_ms=p95(times), samples_ms=times)


def tune(c):
    n = c.first[0]
    a=c.query(n,"SELECT sumIf(cents, account=101) FROM payments SETTINGS log_comment='lab_full'")
    b=c.query(n,"SELECT sum(cents) FROM payments PREWHERE account=101 SETTINGS log_comment='lab_key'")
    check(a==b and int(a)>0,"account sums disagree")
    c.query(n, "SYSTEM FLUSH LOGS")
    rows=c.query(n, """SELECT log_comment, read_rows FROM system.query_log
      WHERE type='QueryFinish' AND log_comment IN ('lab_full','lab_key') ORDER BY event_time_microseconds""")
    counts={k:int(v) for k,v in (line.split() for line in rows.splitlines())}
    check(counts["lab_full"]>counts["lab_key"],"no observed reduction in rows scanned")
    return dict(original_rows=counts["lab_full"], optimized_rows=counts["lab_key"], equal_result=True)


def exercise(c, slo=50):
    control=["s1r1","s1r2"]
    expected=c.query(control[0],REQUEST)
    check(c.query(control[1],REQUEST)==expected,"control mismatch")
    history=[[burst(c,control,m,expected) for m in cycle] for cycle in TRAIN]
    forecast=predict(history)
    per_site=c.size//2
    layout=(per_site,per_site)
    # Two distinct, predeclared contracts. The strict contract is never changed.
    strict=recommend(forecast,slo,layout,per_site+1,True,5,False)
    check(strict=="BLOCK_ACK_POLICY","cross-site safety regression")
    decision=recommend(forecast,slo,layout,per_site,False,5)
    res=dict(slo_ms=slo, decision=decision, cross_site_policy=strict, training=history,
             forecast=forecast, slot_seconds=SLOT_SECONDS, lead_budget_s=5)
    trial=None
    if decision=="PREPARE":
        start=time.monotonic()
        check(scale(c),"expected new replica")
        check(c.query(c.extra,REQUEST)==expected,"cold replica returned incorrect answer")
        ready=round(time.monotonic()-start,3)
        check(not scale(c),"duplicate addition")
        trial=control+[c.extra]
        res.update(ready_s=ready, first_risk_s=next(i*SLOT_SECONDS for i,r in enumerate(forecast)
                   if r["p95_ms"]>slo and i+1<len(forecast) and forecast[i+1]["p95_ms"]>slo),
                   replica_additions=1,ready_in_budget=ready<=5)
    # First access to the held-out trace follows the forecast and the decision.
    actual=[burst(c,control,m,expected) for m in HOLDOUT]
    y=[w["p95_ms"] for w in actual]
    p=[w["p95_ms"] for w in forecast]
    q=[w["requests"] for w in forecast]
    res.update(actual=actual, latency_mae_ms=mae(p,y), demand_mae=mae(q,HOLDOUT),
               flat_latency_mae_ms=mae([history[-1][-1]["p95_ms"]]*len(y),y),
               flat_demand_mae=mae([TRAIN[-1][-1]]*len(y),HOLDOUT),
               predicted_peak=max(q),actual_peak=max(HOLDOUT),
               predicted_violations=[i+1 for i,t in enumerate(p) if t>slo],
               actual_violations=[i+1 for i,t in enumerate(y) if t>slo])
    if trial:
        pairs=[]
        for i in range(6):
            pair={}
            arms=[("two",control),("three",trial)]
            for label,pool in (arms if i%2==0 else reversed(arms)):
                pair[label]=burst(c,pool,max(HOLDOUT),expected)
            pairs.append(pair)
        before,after=[statistics.median(x[k]["p95_ms"] for x in pairs) for k in ("two","three")]
        res.update(pairs=pairs, two_p95_ms=round(before,2), three_p95_ms=round(after,2),
                   reduction_pct=round((1-after/before)*100,1),
                   improved_pairs=sum(x["three"]["p95_ms"]<x["two"]["p95_ms"] for x in pairs))
        # Drain by returning to the original read pool. Retain data until lab shutdown.
        burst(c,control,4,expected)
        readiness(c,list(c.nodes))
        validate_copies(c,list(c.nodes))
        res["drained"]=True
        res["follow_up"]="REVIEW_CAPACITY" if after>slo else "TARGET_MET"
    else:
        res["follow_up"]="NO_REPLICA_ADDED"
    return res
