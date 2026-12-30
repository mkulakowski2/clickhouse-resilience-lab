# ClickHouse Resilience Lab

Find out what your ClickHouse design does when a node, a site or the Keeper majority disappears, before production finds out for you.

One command starts a real sharded, replicated ClickHouse cluster on your Mac, breaks it on purpose, repairs it, reconciles every row and writes a report. No Docker, cloud account or Python packages.

Three things you can do with it:

| Command | What it answers | Runs on |
|---|---|---|
| `./lab topology` | Would this layout survive losing any one host, zone or site? | Anywhere with Python 3.9+ |
| `./lab run` | What actually happens to reads, writes and data during a failure? | Apple Silicon macOS |
| `./lab plan` | Should I add a replica, change the sharding key, or leave it alone? | Anywhere with Python 3.9+ |

## Check a topology in ten seconds

List the failure domain of each voting Keeper, and of each replica in each shard:

```json
{
  "keeper_domains": ["zone-a", "zone-b", "zone-c"],
  "replica_domains": [["zone-a", "zone-b"], ["zone-b", "zone-c"]]
}
```

```sh
./lab topology examples/topology.json
```

It exits 0 if the layout survives, 1 if it does not and 2 for invalid input, so it can gate a pull request. Try changing `zone-c` to `zone-a` in `keeper_domains`: three Keepers in two zones no longer survive losing zone A.

## Run the failure drills

```sh
./lab setup          # once: downloads two pinned official builds, about 340 MB (1.7 GB unpacked)
./lab run            # 4 data servers, 3 Keepers
./lab run --stretch  # 12 data servers, 5 Keepers across two data sites and a tiebreaker
./lab run --hold     # keep the compact cluster up afterwards to explore
```

Each takes a minute or two. The report is saved to `.lab/results/`. The command exits nonzero if any check fails.

The run first predicts from the topology alone that the cluster will survive either site, then tests that prediction with real processes.

| Drill | What happens | What is verified |
|---|---|---|
| Self-healing | A replica is killed. A supervisor diverts reads, restarts it once and readmits it | Data written during the outage arrives; row fingerprints match |
| Site loss | Every server and Keeper in site A is killed, then the same for site B | Survivors serve correct reads; writes needing both sites are refused; nothing refused appears later |
| Keeper majority loss | Two of three sites' Keepers are killed | Writes fail safely, then resume after recovery |
| Replication lag | One replica stops fetching | It is detected as stale and excluded until it catches up |
| Restore | Tables are backed up and restored to new ones | Counts, IDs, sums and hashes match |
| Patch upgrade | One server restarts on a newer patch build | A peer serves meanwhile; data matches afterwards |
| Sharding | 180,000 rows are routed by two different keys | Skew is measured and every replica reconciled |
| Shadow migration | History is copied to a three-shard layout | No row differs; the source is unchanged |
| Predictive scaling | A read burst is forecast, then one replica may be added | Forecast error and p95 with and without the replica |
| Query and storage | One query rewrite and a disk growth forecast | Same answer from fewer rows; forecast against actual |

**A passing run does not mean the performance target was met.** The report scores the latency target separately and says "Capacity review needed" when one more replica is not enough.

### Explore a running cluster

`./lab run --hold` prints a client command to paste into a second terminal, and accepts `health`, `fault` (kills one replica, once) and `quit`. Some useful queries:

```sql
SELECT _shard_num, count() FROM dist_payments GROUP BY _shard_num ORDER BY _shard_num;
SELECT table, is_readonly, absolute_delay, inserts_in_queue, active_replicas
FROM system.replicas WHERE database = 'default';
```

## Replay a scaling decision

```sh
./lab plan --case surge    # sustained read pressure: review one more replica
./lab plan --case strict   # same pressure, but the new replica would break a write guarantee
./lab plan --case brief    # the burst ends before a new replica could be ready
```

The other cases are `skew`, `outage`, `restore` and `steady`. The planner only prints a recommendation and never touches a cluster. [How it decides](docs/planning-model.md).

## What this does not prove

- **Sites are labels on one computer.** They share power, disk, memory and network. Network partitions, WAN latency and correlated hardware failures need separate hosts.
- **Backups stay on the same disk.** This tests that a restore is correct, not that you could recover from losing a machine.
- **Timings describe your Mac.** Do not use them to size hardware.
- **The upgrade is one server and one patch version**, not a full rolling upgrade.
- **The topology check is arithmetic.** It assumes healthy replicas and does not consider lag, insert quorum, routing or capacity.
- **All data and thresholds are synthetic.**

Before relying on a design, repeat the same checks on hosts that can fail independently, using your own workload, recovery targets and write settings.

## Safety

Servers listen only on 127.0.0.1, which every run verifies. The lab stops only processes it started. Run folders under `.lab/` contain a generated password and are ignored by git; delete `.lab/run-*` whenever you like. See [SECURITY.md](SECURITY.md).

## Development

```sh
PYTHONPATH=src python3 -m unittest discover -s tests
```

These tests cover the logic and safety checks without starting ClickHouse, and CI runs them on Linux and macOS. CI does not run the cluster drills, so run `./lab run` before changing `cluster.py`, `drills.py` or `workload.py`.

| File in `src/resilience_lab` | Purpose |
|---|---|
| `cluster.py` | Starts, stops and configures the local processes |
| `drills.py`, `workload.py` | Failure drills; traffic, forecast and scaling test |
| `runner.py`, `report.py` | Runs the drills in order; writes the report |
| `topology.py`, `planner.py` | Offline checks |
| `evidence.sql` | Read-only diagnostic queries you can adapt for your own cluster |

Linux support and drills on separate hosts would be the most useful contributions.

## License

[MIT](LICENSE). This is an independent project, not an official ClickHouse product. ClickHouse is a trademark of ClickHouse, Inc.
