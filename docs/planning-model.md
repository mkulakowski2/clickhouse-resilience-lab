# How the planner decides

`lab plan` replays a synthetic snapshot of a two-shard cluster and returns at most one proposed change. It has no database connection. Every threshold is an illustration to replace with your own baseline.

## Cases

| Case | Result | Why |
|---|---|---|
| `skew` | `REPLAY_KEYS` | One tenant dominates the rows. Review the sharding key before adding capacity |
| `surge` | `REVIEW_ADD` | Sustained read pressure on one shard, with time for a new replica to help |
| `brief` | `BLOCK_ADD` | The burst ends before a replica could serve |
| `strict` | `BLOCK_ADD` | A new replica would let one site acknowledge writes alone |
| `outage` | `FREEZE` | A site is down. Defer elective changes |
| `restore` | `FREEZE` | There is no verified restore |
| `steady` | `HOLD` | No sustained pressure or skew |

To try your own synthetic scenario:

```sh
./lab plan --case surge --example > my-scenario.json
./lab plan --input my-scenario.json --json
```

## Order of checks

1. **Safety gates.** Unavailable sites, unhealthy Keeper, stale evidence, untested routing, a competing change or a missing restore test all return `FREEZE`.
2. **Routing.** If rows are not where the sharding key says they should be, return `CHECK_ROUTING`.
3. **Skew.** If the busiest shard holds over 1.3 times the mean, return `REPLAY_KEYS`.
4. **Other causes.** Growing merges, a query regression or uneven routing return `DIAGNOSE`.
5. **Pressure.** Three consecutive five-minute windows must all exceed the CPU, p95 and concurrency thresholds.
6. **The proposed change.** Every safety gate is evaluated again with the extra replica, along with disk space and time to catch up.

## The write quorum conflict

With replicas in two sites and a fixed `insert_quorum`:

- To guarantee every acknowledged write reached both sites, the quorum must be **larger** than the replica count of the bigger site.
- To keep accepting writes after losing either site, the quorum must be **no larger** than the replica count of the smaller site.

Both cannot be true. With three replicas per site, a quorum of 4 gives the first and a quorum of 3 gives the second. A third Keeper site keeps the vote alive but stores no data, so it does not change this. Choose which guarantee matters, and never let automation lower the quorum during an incident.

Adding a replica can break the first guarantee: with four replicas in site A, a quorum of 4 can be met without site B. That is what the `strict` case catches.

## Time for a new replica to help

New data keeps arriving while the replica copies the old data:

```text
minutes = provisioning + size / (copy rate - arrival rate) + warm-up
```

For 600 GiB at 200 MiB/s with 20 MiB/s arriving, and five minutes each to provision and warm up, that is about 67 minutes. If data arrives as fast as it can be applied, the replica never catches up and the plan is blocked.

## Changing a sharding key

The planner replays the same sample under each key:

| Routing in the `skew` case | Rows per shard | Rows that would move |
|---|---|---|
| Tenant, two shards | 7,200 / 1,800 | 0% |
| Tenant, three shards | 6,600 / 1,200 / 1,200 | 26.7% |
| Account, two shards | 4,500 / 4,500 | 50% |

Adding a shard barely helps when one tenant dominates. Changing the key balances rows but may scatter reads for a tenant and break shard-local joins. A new key only affects future inserts, so existing rows need a separate, verified migration.

## Not modeled

Network partitions, asynchronous acknowledgment, buffering proxies, `insert_quorum='auto'`, weighted shards and correlated storage failure.
