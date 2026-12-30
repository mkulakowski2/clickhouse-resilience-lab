"""Run an isolated, finite ClickHouse OSS verification suite."""
import argparse
import datetime
import json
import os
import signal
import select
import sys
import time
import traceback

from . import drills
from .cluster import BIN, OLD, RESULTS, Cluster
from .report import render
from .workload import exercise, tune


def interactive(c):
    supervisor=drills.Supervisor(c)
    info=c.path/"client.xml"
    info.write_text(f"<config><host>127.0.0.1</host><port>{c.ports['s1r1'][1]}</port><password>{c.password}</password></config>")
    print("Use a second terminal to query ClickHouse")
    print(f"'{BIN}' client --config-file='{info}'")
    print("Type fault once to stop a replica, health to inspect, or Return to shut down.",flush=True)
    while True:
        recovery=supervisor.check_once()
        if recovery:
            print("Recovery",recovery,flush=True)
        if not select.select([sys.stdin],[],[],1)[0]:
            continue
        cmd=sys.stdin.readline().strip().lower()
        if cmd in ("","quit","stop"):
            return
        if cmd=="fault" and "s1r2" not in supervisor.spent:
            print("Injecting an exit on s1r2",flush=True)
            c.stop("s1r2",abrupt=True)
        elif cmd=="health":
            print("Original read pool", sorted(supervisor.admitted))
            print("Keeper roles", [c.keeper_role(i) for i in c.keepers])
            print("Payments", c.query("s1r1","SELECT count() FROM dist_payments"),flush=True)
        else:
            print("Allowed commands are fault (once), health or quit.",flush=True)


def execute(stretch=False, slo=50, hold=False):
    c=Cluster(stretch)
    profile="stretch" if stretch else "compact"
    print(f"Resilience Lab   {profile}   {c.path}", flush=True)
    report=dict(profile=profile, created=datetime.datetime.now().astimezone().isoformat(timespec="seconds"),
                run=c.path.name,checks={},status="running")
    start=time.monotonic()
    def step(name,fn):
        print("  "+name, end=" … ", flush=True)
        t=time.monotonic()
        entry=report['checks'][name]=dict(status="failed")
        data=fn()
        entry.update(status="passed",seconds=round(time.monotonic()-t,3),data=data)
        print(f"ok  {entry['seconds']}s",flush=True)
        (c.path/"run.json").write_text(json.dumps(report,indent=2))
        return data
    def boot():
        c.start(True)
        return drills.inventory(c)
    def heal():
        drills.probes(c)
        return drills.one_failure(c)
    try:
        step("Topology prediction",lambda:drills.preflight(c))
        step("Inventory",boot)
        step("Sharding",lambda:drills.ingest(c))
        step("Collector",lambda:drills.evidence(c))
        step("Query tuning",lambda:tune(c))
        step("Storage forecast",lambda:drills.storage(c))
        step("Restore",lambda:drills.restore(c))
        step("Patch upgrade",lambda:drills.upgrade(c))
        step("Self-healing",heal)
        step("Replication lag",lambda:drills.lag_drill(c))
        for site in ("A","B"):
            step("Loss of "+site,lambda:drills.site_drill(c,site))
        step("Keeper majority loss",lambda:drills.lose_votes(c))
        prediction=step("Predictive scaling",lambda:exercise(c,slo))
        print("   ",{k:v for k,v in prediction.items() if k not in ("training","pairs","actual","forecast")})
        step("Shadow migration and clone",lambda:drills.shadow(c))
        report["status"]="complete"
        if hold:
            interactive(c)
    except BaseException as e:
        report["status"]="failed"
        report["error"]=type(e).__name__+": "+str(e)[:550].replace(c.password,"[private]")
        traceback.print_exc()
    finally:
        c.close()
        report["elapsed_s"]=round(time.monotonic()-start,2)
        report["all_stopped"]=all(p.poll() is not None for p in c.processes.values())
        if not report["all_stopped"]:
            report["status"]="failed"
        out=json.dumps(report,indent=2,allow_nan=False)
        (c.path/"run.json").write_text(out)
        RESULTS.mkdir(parents=True,exist_ok=True)
        dest=RESULTS/(profile+".json")
        dest.write_text(out)
        print("Evidence",dest)
        render(report,dest.with_suffix(".html"))
        print("Report",dest.with_suffix(".html"))
    return report


def main(argv=None):
    ap=argparse.ArgumentParser(prog="lab run",description=__doc__)
    ap.add_argument("--stretch",action="store_true",help="12 servers and five voters on this Mac")
    ap.add_argument("--hold",action="store_true",help="keep the lab running interactively until Return")
    ap.add_argument("--slo",type=int,default=50,help="target read p95 in ms")
    args=ap.parse_args(argv)
    if args.slo<=0:
        ap.error("slo must be positive")
    if not (BIN.exists() and OLD.exists()):
        ap.error("run ./lab setup first")
    os.umask(0o077)
    def interrupted(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM,interrupted)
    signal.signal(signal.SIGHUP,interrupted)
    outcome=execute(args.stretch,args.slo,args.hold)
    return 0 if outcome["status"]=="complete" else 1
