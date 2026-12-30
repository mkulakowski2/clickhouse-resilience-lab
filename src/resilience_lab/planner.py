"""Offline ClickHouse OSS planning exercise. No credentials, network or executor."""
import argparse
import json
import math
from collections import Counter
from pathlib import Path

CASES = ("surge", "skew", "strict", "outage", "restore", "brief", "steady")
DATA_SITES = ("A", "B")
VOTERS = {"A": 2, "B": 2, "C": 1}
FAILURES = ((), ("A",), ("B",), ("C",), ("A", "C"), ("B", "C"), ("A", "B"))


def fixture(case):
    """Synthetic, recent traffic grouped by actual shard and two unsigned key residues."""
    # LCM(2, 3) = 6. These groups suffice for the exact routing comparisons below.
    groups = []
    for tenant in range(6):
        for account in range(6):
            rows = 100
            if case == "skew":
                rows = 100 + (900 if tenant == 0 else 0)
            groups.append([tenant % 2 + 1, tenant, account, rows])

    def shard(name, hot):
        windows = [[87, 440, 32], [90, 470, 36], [88, 460, 35]] if hot else [
            [42, 120, 8], [45, 124, 9], [41, 110, 8]]
        return dict(name=name, replicas={"A": 3, "B": 3}, read_site="A",
                    windows=windows, one_copy_gib=600, apply_mib_s=200,
                    incoming_mib_s=20, max_lag_s=1, healthy=True,
                    disk_ok=True, merges_growing=False, query_regression=False,
                    routing_balanced=True, site_capacity_tested=True)

    strict = case == "strict"
    return dict(
        synthetic=True, insert_quorum=4 if strict else 3,
        require_cross_site_ack=strict, require_writes_after_site_loss=not strict,
        unavailable=["A"] if case == "outage" else [],
        keeper_healthy=True, routing_tested=True, evidence_age_s=15,
        competing_change=False, cooldown_remaining_min=0,
        restore=dict(independent=True, verified=case != "restore", age_days=5,
                     rpo_s=120, rto_s=900),
        policy=dict(p95_ms=250, cpu_pct=80, concurrent_reads=24, lag_s=5,
                    max_skew=1.3, max_evidence_age_s=120,
                    max_restore_days=30, rpo_s=300, rto_s=1800,
                    max_replicas_per_shard=8),
        spare_gib=1000, provision_min=5, warmup_min=5,
        demand_remaining_min=20 if case == "brief" else 120,
        shards=[shard("S1", case != "steady"), shard("S2", False)], groups=groups)


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def validate(s):
    """Reject incomplete or out-of-scope exercises instead of imputing healthy values."""
    def check(value, example, key):
        if isinstance(example, dict):
            require(isinstance(value, dict) and value.keys() == example.keys(),
                    "missing or unexpected fields in " + key)
            for k, spec in example.items():
                check(value[k], spec, k)
        elif isinstance(example, bool):
            require(type(value) is bool, key + " must be boolean")
        elif isinstance(example, (int, float)):
            require(type(value) in (int, float) and math.isfinite(value) and value >= 0,
                    "invalid nonnegative measurement for " + key)
        elif isinstance(example, str):
            require(isinstance(value, str), "invalid label for " + key)
        else:
            require(isinstance(value, list), key + " must be a list")
            if key != "unavailable":
                if key != "groups":
                    require(len(value) == len(example), "wrong dimensions for " + key)
                for element in value:
                    check(element, example[0], key + " item")

    check(s, fixture("surge"), "snapshot")
    require(s["synthetic"], "only synthetic scenarios are supported")
    require(set(s["unavailable"]) <= set(VOTERS), "unknown site")
    require(type(s["insert_quorum"]) is int and s["insert_quorum"] >= 2, "fixed quorum >= 2 required")
    p = s["policy"]
    require(p["max_skew"] >= 1 and 0 < p["cpu_pct"] <= 100 and p["p95_ms"] > 0
            and p["concurrent_reads"] > 0, "invalid thresholds")
    for i, sh in enumerate(s["shards"], 1):
        require(sh["name"] == f"S{i}" and sh["read_site"] in DATA_SITES, "invalid shard or site")
        require(all(type(v) is int and v > 0 for v in sh["replicas"].values()), "invalid copies")
        require(sh["one_copy_gib"] > 0 and all(w[0] <= 100 for w in sh["windows"]), "invalid size or CPU")
    require(s["groups"], "empty routing sample")
    for source, tenant, account, rows in s["groups"]:
        require(all(type(v) is int for v in (source, tenant, account, rows)) and
                source in (1, 2) and 0 <= tenant < 6 and 0 <= account < 6 and rows > 0,
                "invalid routing group")


def distributions(groups):
    """Replay equal-weight modulo routing. One row per logical event, excluding replica copies."""
    out = []
    for key, n in [("observed", 2), ("tenant", 2), ("tenant", 3), ("account", 2), ("account", 3)]:
        counts = Counter()
        moved = 0
        for source, tenant, account, rows in groups:
            dest = source if key == "observed" else 1 + (tenant if key == "tenant" else account) % n
            counts[dest] += rows
            if dest != source:
                moved += rows
        total = sum(counts.values())
        out.append(dict(key=key, shards=n, rows=[counts[i+1] for i in range(n)],
                        peak_to_mean=max(counts.values()) * n / total, rerouted_rows=moved,
                        rerouted_pct=100 * moved / total))
    return out


def matrix(copies, quorum):
    """Upper bounds on reachable votes and acknowledgments, assuming connected survivors."""
    out = []
    needed = sum(VOTERS.values()) // 2 + 1
    for lost in FAILURES:
        votes = sum(n for site, n in VOTERS.items() if site not in lost)
        remaining = [sum(n for site, n in shard.items() if site not in lost) for shard in copies]
        out.append(dict(loss="+".join(lost) or "none", votes=votes, keeper=votes >= needed,
                        copies=remaining, all_shards_can_ack=votes >= needed and min(remaining) >= quorum))
    return out


def gates(s, copies):
    q = s["insert_quorum"]
    issues = []
    if s["unavailable"]:
        issues.append("Unavailable sites " + ", ".join(sorted(set(s["unavailable"]))))
    if not s["keeper_healthy"]:
        issues.append("Degraded Keeper health")
    if s["evidence_age_s"] > s["policy"]["max_evidence_age_s"]:
        issues.append("Stale observations")
    if not s["routing_tested"]:
        issues.append("Routing unverified")
    if s["competing_change"] or s["cooldown_remaining_min"] > 0:
        issues.append("Change lock or cooldown")
    dr, p = s["restore"], s["policy"]
    if not (dr["independent"] and dr["verified"] and dr["age_days"] <= p["max_restore_days"]
            and dr["rpo_s"] <= p["rpo_s"] and dr["rto_s"] <= p["rto_s"]):
        issues.append("Independent restore evidence missing, stale or outside recovery targets")
    for sh, replicas in zip(s["shards"], copies):
        name = sh["name"]
        if not sh["healthy"] or sh["max_lag_s"] > p["lag_s"] or not sh["disk_ok"]:
            issues.append(f"{name} replica health, lag or disk pressure")
        if not sh["site_capacity_tested"]:
            issues.append(f"{name} surviving-site capacity unverified")
        if sum(replicas.values()) > p["max_replicas_per_shard"]:
            issues.append(f"{name} replica budget exceeded")
        if q > sum(replicas.values()):
            issues.append(f"{name} cannot meet write quorum even with both sites")
        if s["require_cross_site_ack"] and max(replicas.values()) >= q:
            issues.append(f"{name} could acknowledge entirely in one site")
        if s["require_writes_after_site_loss"] and min(replicas.values()) < q:
            issues.append(f"{name} cannot meet write quorum after either-site loss")
    return issues


def plan(s):
    validate(s)
    copies = [sh["replicas"].copy() for sh in s["shards"]]
    p = s["policy"]
    routes = distributions(s["groups"])
    result = dict(mode="synthetic dry run", quorum=s["insert_quorum"],
                  acknowledgement_policy=dict(cross_site_required=s["require_cross_site_ack"],
                                               site_loss_writes_required=s["require_writes_after_site_loss"]),
                  observations=[dict(shard=sh["name"], site=sh["read_site"], windows=sh["windows"])
                                for sh in s["shards"]],
                  current=matrix(copies, s["insert_quorum"]), routes=routes,
                  blocked_by=gates(s, copies), action="HOLD", explanation="Within demo limits")
    def decision(action, why):
        result.update(action=action, explanation=why)
        return result

    if result["blocked_by"]:
        return decision("FREEZE", "Resolve availability and recovery checks before elective changes")
    if routes[1]["rerouted_rows"]:
        return decision("CHECK_ROUTING", "Observed placement differs from the assumed tenant rule")
    if routes[0]["peak_to_mean"] > p["max_skew"]:
        return decision("REPLAY_KEYS", "Review row skew, join locality and fan-out before adding capacity")
    for sh in s["shards"]:
        if sh["merges_growing"] or sh["query_regression"] or not sh["routing_balanced"]:
            return decision("DIAGNOSE", sh["name"] + " needs a merge, query or routing investigation")
    hot = [i for i, sh in enumerate(s["shards"]) if all(
        cpu >= p["cpu_pct"] and latency > p["p95_ms"] and reads >= p["concurrent_reads"]
        for cpu, latency, reads in sh["windows"])]
    if not hot:
        if any(all(w[1] > p["p95_ms"] for w in sh["windows"]) for sh in s["shards"]):
            return decision("DIAGNOSE", "Persistent latency without sustained read saturation")
        return result
    if len(hot) != 1:
        return decision("DIAGNOSE", "Multiple hot shards require a cluster-wide capacity review")
    i = hot[0]
    sh = s["shards"][i]
    site = sh["read_site"]
    copies[i][site] += 1
    result["candidate"] = dict(shard=sh["name"], site=site, copies=copies[i],
                               demand_remaining_min=s["demand_remaining_min"],
                               matrix=matrix(copies, s["insert_quorum"]))
    issues = result["blocked_by"] = gates(s, copies)
    if s["spare_gib"] < 1.3 * sh["one_copy_gib"]:
        issues.append("Insufficient spare disk including demo reserve")
    net = sh["apply_mib_s"] - sh["incoming_mib_s"]
    if net <= 0:
        issues.append("Replica cannot catch up at this rate")
    else:
        ready = s["provision_min"] + sh["one_copy_gib"] * 1024 / net / 60 + s["warmup_min"]
        result["candidate"]["estimated_ready_min"] = round(ready, 1)
        if ready >= s["demand_remaining_min"]:
            issues.append("Added capacity would arrive too late")
    if issues:
        return decision("BLOCK_ADD", "Reject the proposed replica and preserve the current policy")
    return decision("REVIEW_ADD", f"Rehearse one additional {sh['name']} replica in site {site}")


def report(result):
    print("Resilience Lab planner  /  synthetic dry run  /  no execution")
    print(result["action"], "—", result["explanation"])
    if "candidate" in result:
        c = result["candidate"]
        print("Candidate", c["shard"], c["site"], "+1  |  estimated minutes to serve",
              c.get("estimated_ready_min", "unknown"), " |  minutes left", c["demand_remaining_min"])
    for why in result["blocked_by"]:
        print("  •", why)
    print("\nThree 5-minute windows  ·  CPU % / p95 ms / concurrent reads")
    for obs in result["observations"]:
        print(obs["shard"], obs["site"], "  ", "    ".join("/".join(map(str, w)) for w in obs["windows"]))
    print("\nRecent row distribution       Rows by shard        Peak/mean  Different destination")
    for d in result["routes"]:
        label = f"{d['key']} × {d['shards']}"
        print(f"{label:28} {str(d['rows']):20} {d['peak_to_mean']:5.2f}× {d['rerouted_pct']:12.1f}%")
    print("\nFailure model · fixed insert_quorum", result["quorum"], "· connected survivors assumed")
    policy = result["acknowledgement_policy"]
    print("Cross-site acknowledgment required", policy["cross_site_required"],
          " |  writes after site loss required", policy["site_loss_writes_required"])
    if not policy["cross_site_required"]:
        print("This policy does not require a remote copy before success.")
    print("Lost   Votes   S1/S2 now   Writes possible?   S1/S2 proposed   Writes possible?")
    for j, row in enumerate(result["current"]):
        def cells(r):
            return f"{str(r['copies']):12}" + ("possible" if r["all_shards_can_ack"] else "blocked")
        after = cells(result["candidate"]["matrix"][j]) if "candidate" in result else "—"
        print(f"{row['loss']:6} {row['votes']}/5     {cells(row):23}{after}")
    print("Counts alone cannot establish routing, freshness, sustained capacity or recovery.")


def main(argv=None):
    parser = argparse.ArgumentParser(prog="lab plan", description=__doc__)
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--case", choices=CASES, default="surge")
    source.add_argument("--input", type=Path, help="edited synthetic scenario from --example")
    output = parser.add_mutually_exclusive_group()
    output.add_argument("--example", action="store_true", help="print editable scenario JSON")
    output.add_argument("--json", action="store_true", help="print detailed dry run JSON")
    args = parser.parse_args(argv)
    try:
        data = json.loads(args.input.read_text()) if args.input else fixture(args.case)
        result = plan(data)
        if args.example or args.json:
            print(json.dumps(data if args.example else result, indent=2, allow_nan=False))
        else:
            report(result)
    except (ValueError, TypeError, OSError, OverflowError) as error:
        parser.error(str(error))
    return 0
