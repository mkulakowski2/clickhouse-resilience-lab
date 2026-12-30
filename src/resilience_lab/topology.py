"""Will this topology survive losing any one failure domain? Pure arithmetic, no cluster access."""
import argparse
import json
import sys
from collections import Counter

KEEPER_DOC = "https://clickhouse.com/docs/guides/oss/deployment-and-scaling/keeper"
REPLICA_DOC = "https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/replication"
MAX_INPUT = 16000


def _placements(value, label):
    if not isinstance(value, list) or not value or len(value) > 100:
        raise ValueError(f"{label} must be a nonempty list of at most 100 failure-domain labels")
    if any(not isinstance(x, str) or not x.strip() or len(x) > 100 for x in value):
        raise ValueError(f"{label} contains an invalid failure-domain label")
    return value


def evaluate(spec):
    """Evaluate loss of any one declared failure domain, including all nodes in it.

    keeper_domains lists voting members only. replica_domains lists each shard's
    ReplicatedMergeTree replicas. Labels must name the same failure unit throughout.
    """
    if not isinstance(spec, dict) or set(spec) != {"keeper_domains", "replica_domains"}:
        raise ValueError("Provide exactly keeper_domains and replica_domains")
    keepers = _placements(spec["keeper_domains"], "keeper_domains")
    shards = spec["replica_domains"]
    if not isinstance(shards, list) or not shards or len(shards) > 100:
        raise ValueError("replica_domains must contain 1 to 100 shard lists")
    shards = [_placements(x, "shard") for x in shards]
    quorum = len(keepers) // 2 + 1
    keeper_ok = len(keepers) - max(Counter(keepers).values()) >= quorum
    replica_ok = all(len(set(shard)) >= 2 for shard in shards)
    findings = [
        dict(code="keeper_quorum", ok=keeper_ok, source=KEEPER_DOC,
             message="Keeper majority survives any one declared domain loss." if keeper_ok
             else "Keeper majority does not survive every single domain loss."),
        dict(code="replica_survival", ok=replica_ok, source=REPLICA_DOC,
             message="Every shard retains a replica after any one declared domain loss." if replica_ok
             else "At least one shard loses all replicas under a single domain loss.")]
    return dict(single_domain_topology_pass=keeper_ok and replica_ok, keeper_quorum=quorum,
                keeper_node_failure_tolerance=(len(keepers) - 1) // 2, findings=findings,
                limitations=[
                    "Assumes healthy voting Keeper members and healthy ReplicatedMergeTree replicas.",
                    "Does not check replication lag, insert quorum, routing, backups, capacity or live health.",
                    "Labels must represent the failure unit being assessed (host, zone, site)."])


def main(argv=None):
    ap = argparse.ArgumentParser(prog="lab topology", description=__doc__)
    ap.add_argument("file", nargs="?", type=argparse.FileType("r"), default=sys.stdin,
                    help="topology JSON (default: standard input)")
    args = ap.parse_args(argv)
    try:
        with args.file as source:
            text = source.read(MAX_INPUT + 1)
        if len(text) > MAX_INPUT:
            raise ValueError(f"Input exceeds the {MAX_INPUT}-character limit")
        try:
            spec = json.loads(text)
        except (ValueError, RecursionError):
            raise ValueError("Input must be valid JSON") from None
        result = evaluate(spec)
    except ValueError as exc:
        print(f"Invalid input: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2))
    return 0 if result["single_domain_topology_pass"] else 1
