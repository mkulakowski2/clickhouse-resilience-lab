"""Real local checks. Only operates on a newly created cluster.Cluster."""
import time
from pathlib import Path

from .cluster import BIN, OLD, parallel, wait_for
from .planner import distributions
from .topology import evaluate

ROWS = 180000
TABLES = ("payments", "balanced")
COLUMNS = "(id UInt64, tenant UInt32, account UInt32, cents UInt64)"
SIG = "count(), uniqExact(id), sum(id), sum(cents), groupBitXor(cityHash64(id, tenant, account, cents))"
SOURCE = (f"SELECT number AS id, if(number < {ROWS*3//5}, 0, number % 6) AS tenant, "
          f"intDiv(number, 6) AS account, 100 + (number * 17) % 50000 AS cents FROM numbers({ROWS})")


def check(ok, detail):
    if not ok:
        raise AssertionError(detail)


def create(c, n):
    for table in TABLES:
        c.query(n, f"""CREATE TABLE IF NOT EXISTS {table} {COLUMNS}
            ENGINE=ReplicatedMergeTree('/lab/{{shard}}/{{table}}', '{{replica}}')
            ORDER BY (account, id)""", 40)


def sync(c, n):
    for table in TABLES:
        c.query(n, f"SYSTEM SYNC REPLICA {table} LIGHTWEIGHT", 35)


def fingerprint(c, n, t):
    return c.query(n, f"SELECT {SIG} FROM {t}")


def validate_copies(c, names):
    def verify(n):
        shard = c.nodes[n][0]
        for t in TABLES:
            check(fingerprint(c, n, t) == c.expected[shard, t], f"{n} {t} ledger mismatch")
    parallel(names, verify)


def readiness(c, names):
    def healthy(n):
        result = c.query(n, """SELECT count() FROM system.replicas WHERE database='default'
            AND table IN ('payments','balanced') AND NOT is_readonly AND NOT is_session_expired
            AND inserts_in_queue=0 AND absolute_delay<=3 AND active_replicas=total_replicas""", 3)
        return result == "2"
    wait_for(lambda: all(parallel(names, healthy)), label="all replicas writable and caught up")


def inventory(c):
    stats = c.query(c.first[0], """SELECT shard_num, replica_num, port, internal_replication
       FROM system.clusters WHERE cluster='lab' ORDER BY shard_num, replica_num""")
    ports = [int(row.split()[2]) for row in stats.splitlines()]
    check(sorted(ports) == sorted(c.ports[n][1] for n in c.initial), "inventory drift")
    check(all(row.endswith("\t1") for row in stats.splitlines()), "internal replication disabled")
    roles = [c.keeper_role(i) for i in c.keepers]
    check(roles.count("leader") == 1 and roles.count("follower") == len(roles)-1, "Keeper roles")
    versions = parallel(c.initial, lambda n: c.query(n, "SELECT version()"))
    return dict(servers=len(ports), keepers=len(roles), versions=sorted(set(versions)),
                listeners_on_loopback=len(c.check_listeners()), sites=c.sites)


def preflight(c):
    """Predict the site-loss drills from declared topology alone. The drills then test it."""
    result = evaluate(c.topology())
    check(result["single_domain_topology_pass"], "topology cannot survive the site-loss drills")
    return dict(topology=c.topology(), keeper_quorum=result["keeper_quorum"],
                predicted_to_survive_one_domain=True)


def ingest(c):
    parallel(c.initial, lambda n: create(c, n))
    a = c.first[0]
    c.expected = {}
    expected = c.query(a, f"SELECT {SIG} FROM ({SOURCE})")
    summary = {}
    for t, key in zip(TABLES, ["tenant", "account"]):
        c.query(a, f"CREATE TABLE dist_{t} {COLUMNS} ENGINE=Distributed(lab,default,{t},{key})")
        c.query(a, f"INSERT INTO dist_{t} {SOURCE} SETTINGS distributed_foreground_insert=1")
        for shard in (1, 2):
            c.expected[shard, t] = c.query(a, f"SELECT {SIG} FROM ({SOURCE}) WHERE {key}%2={shard-1}")
    parallel(c.initial, lambda n: sync(c, n))
    readiness(c, c.initial)
    validate_copies(c, c.initial)
    for t in TABLES:
        check(fingerprint(c, a, "dist_"+t) == expected, f"distributed {t} mismatch")
        summary[t] = [int(fingerprint(c, n, t).split()[0]) for n in c.first]
    check(summary == {"payments":[144000,36000], "balanced":[90000,90000]}, "row distribution")
    groups = []
    for i, n in enumerate(c.first, 1):
        for line in c.query(n, "SELECT tenant%6, account%6, count() FROM payments GROUP BY 1,2").splitlines():
            groups.append([i, *map(int, line.split())])
    routes = distributions(groups)
    check(routes[3]["rows"] == summary["balanced"], "projected distribution vs applied layout")
    return dict(tenant_rows=summary["payments"], account_rows=summary["balanced"],
                rerouted_pct=routes[3]["rerouted_pct"], logical_rows=ROWS,
                projected_three_shards=routes[2]["rows"])


def evidence(c):
    queries = [q for q in "\n".join(line for line in (Path(__file__).parent/"evidence.sql").read_text().splitlines()
                 if not line.lstrip().startswith("--")).split(";") if q.strip()]
    values = {"{cluster_name:String}":"'lab'", "{db:String}":"'default'", "{local_table:String}":"'payments'",
              "{window_end:DateTime}":"now() + INTERVAL 1 SECOND", "{lab_user:String}":"'default'"}
    a = c.first[0]
    c.query(a, "SYSTEM FLUSH LOGS")
    counts = []
    for sql in queries:
        for k,v in values.items():
            sql = sql.replace(k,v)
        counts.append(len(c.query(a,sql).splitlines()))
    check(len(counts)==5 and min(counts)>0 and counts[-1]==36, f"collector returned {counts}")
    return dict(template_results=counts)


def restore(c):
    for n in c.first:
        c.query(n, "BACKUP TABLE balanced TO File('balanced.zip')", 40)
    start = time.monotonic()
    for shard, n in enumerate(c.first,1):
        c.query(n, f"CREATE TABLE recovery {COLUMNS} ENGINE=MergeTree ORDER BY (account, id)")
        c.query(n, "RESTORE TABLE balanced AS recovery FROM File('balanced.zip') SETTINGS allow_different_table_def=1", 45)
        check(fingerprint(c,n,"recovery")==c.expected[shard,"balanced"], "backup mismatch")
    elapsed = time.monotonic()-start
    return dict(restored_rows=ROWS, restore_and_verify_s=round(elapsed,3), independent_storage=False)


def upgrade(c):
    n = c.first[0]
    prior = c.query(n, "SELECT version()")
    check(c.builds[n] == OLD, "old canary is required")
    start = time.monotonic()
    c.stop(n)
    check(c.processes[n].returncode == 0, "upgrade needs a clean stop")
    survivor = "s1r2"
    check(fingerprint(c, survivor, "balanced")==c.expected[1,"balanced"], "canary read diversion")
    c.start_node(n, BIN)
    sync(c, n)
    readiness(c, c.initial)
    validate_copies(c, [n])
    new = c.query(n, "SELECT version()")
    check(new != prior and fingerprint(c,n,"dist_payments").split()[0]==str(ROWS), "upgrade validation")
    return dict(before=prior, after=new, elapsed_s=round(time.monotonic()-start,3), survivor_read=True)


def scale(c):
    if c.alive(c.extra):
        validate_copies(c,[c.extra])
        return False
    c.wait_keepers()
    readiness(c, c.initial)
    c.start_node(c.extra)
    c.check_listeners()
    create(c,c.extra)
    sync(c,c.extra)
    readiness(c, list(c.nodes))
    validate_copies(c,[c.extra])
    return True


def probes(c):
    parallel(c.initial, lambda n: c.query(n, """CREATE TABLE probe (seq UInt64)
       ENGINE=ReplicatedMergeTree('/lab/{shard}/probe', '{replica}') ORDER BY seq"""))
    for i, n in enumerate(c.first,1):
        insert_probe(c,n,100*i,c.size//2+1)
    parallel(c.initial,lambda n:c.query(n,"SYSTEM SYNC REPLICA probe"))


def insert_probe(c,n,value,q):
    return c.query(n, f"INSERT INTO probe SETTINGS insert_quorum={q}, insert_quorum_timeout=3500, insert_keeper_max_retries=0, keeper_max_retries=0 VALUES ({value})",12)


class Supervisor:
    """One bounded restart per original data node. Never changes Keeper or quorum."""
    def __init__(self,c):
        self.c=c
        self.spent=set()
        self.admitted=set(c.initial)

    def check_once(self,marker=None):
        c=self.c
        failed=[n for n in c.initial if not c.alive(n)]
        if not failed:
            return None
        self.admitted.difference_update(failed)
        check(len(failed)==1,"multiple failures, suspend automatic repair")
        n=failed[0]
        check(n not in self.spent,"restart budget spent")
        self.spent.add(n)
        start=time.monotonic()
        buddy=next(m for m in c.initial if m in self.admitted and c.nodes[m][0]==c.nodes[n][0])
        check(fingerprint(c,buddy,"balanced")==c.expected[c.nodes[n][0],"balanced"],"alternate read invalid")
        route=time.monotonic()-start
        events=["detected exit","removed from local read pool","verified alternate"]
        c.wait_keepers()
        check(c.query(buddy,"SELECT is_readonly FROM system.replicas WHERE table='balanced'")=="0",
              "unhealthy survivor")
        if marker is not None:
            insert_probe(c,buddy,marker,1)
            events.append(f"wrote marker {marker}")
        c.start_node(n)
        c.check_listeners()
        sync(c,n)
        c.query(n,"SYSTEM SYNC REPLICA probe")
        if marker is not None:
            check(c.query(n,f"SELECT count() FROM probe WHERE seq={marker}")=="1","missing recovery marker")
        readiness(c,c.initial)
        validate_copies(c,[n])
        self.admitted.add(n)
        events.extend(["restarted once","verified ledger and health","readmitted"])
        return dict(node=n, alternate=buddy, route_and_read_s=round(route,3),
                    restart_and_verify_s=round(time.monotonic()-start,3),
                    restarts=1,marker=marker,events=events)


def one_failure(c):
    supervisor=Supervisor(c)
    check(supervisor.check_once() is None,"unexpected intervention")
    c.stop("s1r1",abrupt=True)
    outcome=supervisor.check_once(marker=101)
    check(outcome["node"]=="s1r1" and supervisor.check_once() is None,"restart must be idempotent")
    return outcome


def active(c,n,expected):
    return int(c.query(n,"SELECT active_replicas FROM system.replicas WHERE table='probe' AND is_readonly=0",4)
               or 0) == expected


def site_drill(c,site):
    """Stop one complete process group. Keeper and fixed write quorum are separate checks."""
    survivors = [n for n in c.initial if c.nodes[n][1]!=site]
    leaders = [next(n for n in survivors if c.nodes[n][0]==s) for s in (1,2)]
    lost = [n for n in c.initial if n not in survivors]
    ids = [i for i in c.keepers if c.keepers[i]==site]
    start = time.monotonic()
    parallel(lost+[f"k{i}" for i in ids], lambda name:c.stop(name,True),12)
    def remaining_ready():
        roles = [c.keeper_role(i) for i in c.keepers if i not in ids]
        return roles.count("leader")==1 and roles.count("follower")==len(roles)-1 and all(
            active(c,n,c.size//2) for n in leaders)
    wait_for(remaining_ready,50,"site-loss election and replica expiry")
    validate_copies(c,leaders)
    availability = time.monotonic()-start
    rejected = []
    q = c.size//2+1
    for i,n in enumerate(leaders):
        try:
            insert_probe(c,n,900+i,q)
        except RuntimeError as err:
            if "TOO_FEW_LIVE_REPLICAS" not in str(err):
                raise
            rejected.append(n)
    check(len(rejected)==2, "strict writes must be rejected on both shards")
    # Separate synthetic contract probes, never a retry of a failed strict request.
    marker = 301 if site=="A" else 401
    for i,n in enumerate(leaders):
        insert_probe(c,n,marker+i,c.size//2)
    for i in ids:
        c.start_keeper(i)
    c.wait_keepers()
    parallel(lost, c.start_node)
    parallel(c.initial, lambda n: c.query(n, "SYSTEM SYNC REPLICA probe"))
    readiness(c, c.initial)
    validate_copies(c, c.initial)
    for n in c.initial:
        check(c.query(n, f"SELECT countIf(seq={marker+c.nodes[n][0]-1}),countIf(seq>=900) FROM probe")=="1\t0",
              "missing or rejected write found in ledger")
    return dict(site=site, keepers_left=len(c.keepers)-len(ids), copies_left=c.size//2,
                verified_read_s=round(availability,3), strict_quorum=q, rejected_writes=len(rejected),
                separate_probe_quorum=c.size//2, verified_probe_writes=2,
                total_recovery_s=round(time.monotonic()-start,3))


def lose_votes(c):
    ids = [i for i,site in c.keepers.items() if site in ("A","C")]
    parallel(ids, lambda i:c.stop(f"k{i}",True))
    n = c.first[0]
    wait_for(lambda: c.query(n, "SELECT is_readonly OR is_session_expired FROM system.replicas WHERE table='probe'",4)=="1",
             45,"Keeper loss becoming visible")
    reason = None
    try:
        insert_probe(c,n,995,c.size//2+1)
    except RuntimeError as err:
        reason = next((e for e in ("TABLE_IS_READ_ONLY","NO_ZOOKEEPER","KEEPER_EXCEPTION",
                                    "READONLY","SESSION_EXPIRED") if e in str(err)),None)
        if not reason:
            raise
    check(reason,"write accepted without Keeper majority")
    for i in ids:
        c.start_keeper(i)
    c.wait_keepers()
    readiness(c,c.initial)
    wait_for(lambda:active(c,n,c.size),label="reconnect after Keeper quorum loss")
    insert_probe(c,n,500,c.size//2+1)
    for r in c.initial:
        if c.nodes[r][0]==1:
            c.query(r,"SYSTEM SYNC REPLICA probe")
            check(c.query(r,"SELECT countIf(seq=500),countIf(seq=995) FROM probe")=="1\t0","post-election ledger")
    return dict(remaining_voters=len(c.keepers)-len(ids), blocked=reason, verified_after_recovery=True)


def shadow(c):
    """A bounded backfill into independent test tables. No production routing is changed."""
    a = c.first[0]
    started = False
    if not c.alive(c.extra):
        c.start_node(c.extra)
        started = True
    nodes = c.first+[c.extra]
    c.check_listeners()
    for n in nodes:
        c.query(n,f"CREATE TABLE historical {COLUMNS} ENGINE=MergeTree ORDER BY (account,id)")
    c.query(a,f"CREATE TABLE dist_history {COLUMNS} ENGINE=Distributed(lab_shadow,default,historical,tenant)")
    for where in ("id < 150000","id >= 150000"):
        c.query(a, f"INSERT INTO dist_history SELECT * FROM dist_payments WHERE {where} SETTINGS distributed_foreground_insert=1")
    counts=[int(c.query(n,"SELECT count() FROM historical")) for n in nodes]
    check(counts == [132000,24000,24000],"third shard trial differs from projection")
    check(fingerprint(c,a,"dist_history")==fingerprint(c,a,"dist_payments"),"backfill validation")
    check(c.query(a, """SELECT count() FROM
        (SELECT id,tenant,account,cents FROM dist_payments EXCEPT ALL
         SELECT id,tenant,account,cents FROM dist_history)""")=="0", "historical row difference")
    c.query(a, "CREATE TABLE sandbox CLONE AS recovery")
    before=fingerprint(c,a,"recovery")
    check(fingerprint(c,a,"sandbox")==before,"clone mismatch")
    c.query(a, "INSERT INTO sandbox VALUES (999999,0,0,7)")
    check(c.query(a,"SELECT count() FROM sandbox")==str(ROWS//2+1)
          and fingerprint(c,a,"recovery")==before,"clone mutation leaked")
    return dict(shadow_rows=counts,backfill_rows=150000,replayed_tail=30000,
                source_unchanged=True,clone_rows=ROWS//2+1,shadow_only_node=started)


def storage(c):
    """Forecast a synthetic table budget using actual active part sizes."""
    n=c.first[0]
    c.query(n, "CREATE TABLE growth (seq UInt64, payload UInt64) ENGINE=MergeTree PARTITION BY intDiv(seq,20000) ORDER BY seq")
    sizes=[]
    def add(batch):
        c.query(n, f"INSERT INTO growth SELECT number, cityHash64(number) FROM numbers({batch*20000},20000)")
        sizes.append(int(c.query(n, "SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database='default' AND table='growth'")))
    for batch in range(5):
        add(batch)
    rate=(sizes[-1]-sizes[0])/4
    check(rate>0,"missing active bytes")
    budget=1600000
    forecast=round(sizes[-1]+rate)
    headroom=(budget-sizes[-1])/rate
    add(5)
    return dict(active_bytes=sizes, next_forecast=forecast, actual=sizes[-1],
                error_pct=round(100*abs(forecast-sizes[-1])/sizes[-1],2),
                budget_bytes=budget, projected_batches_left=round(headroom,2),
                alert=headroom<3)

def lag_drill(c):
    """Hold fetches on one replica while its peer accepts a synthetic marker."""
    n="s2r2"
    c.query(n,"SYSTEM STOP FETCHES probe")
    def eligible():
        return c.query(n, """SELECT count() FROM system.replicas WHERE table='probe'
            AND is_readonly=0 AND is_session_expired=0 AND inserts_in_queue=0""")=="1"
    try:
        insert_probe(c,"s2r1",207,1)
        wait_for(lambda: not eligible(),label="queued replica fetch")
        check(c.query(n,"SELECT count() FROM probe WHERE seq=207")=="0","replica should be stale")
        check(c.query("s2r1","SELECT count() FROM probe WHERE seq=207")=="1","source marker missing")
        blocked=not eligible()
        check(blocked,"stale replica must be excluded")
    finally:
        c.query(n,"SYSTEM START FETCHES probe")
    c.query(n,"SYSTEM SYNC REPLICA probe")
    wait_for(eligible,label="stale replica recovered")
    check(c.query(n,"SELECT count() FROM probe WHERE seq=207")=="1","missing catch-up")
    return dict(frozen_while_stale=blocked, marker=207, rechecked=True)
