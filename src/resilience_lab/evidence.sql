-- Read-only templates exercised by the local lab with synthetic parameters.
-- Use named ClickHouse parameters. Collect locally on each node and compare to
-- an independent inventory. Missing nodes, rows or privileges mean unknown.
-- Do not export raw host names, identifiers, query text or bind values.

-- 1. Each node's view of its logical cluster. Compare shard order and weights.
SELECT version() AS build, hostName() AS observer, shard_num, shard_weight,
       internal_replication, replica_num, host_name, port
FROM system.clusters
WHERE cluster = {cluster_name:String}
ORDER BY shard_num, replica_num
SETTINGS max_execution_time = 5, max_threads = 2;

-- 2. Per local replicated table. One missing table is significant.
SELECT hostName() AS node, replica_name, is_readonly, is_session_expired,
       absolute_delay, queue_size, inserts_in_queue, queue_oldest_time
FROM system.replicas
WHERE database = {db:String} AND table = {local_table:String}
SETTINGS max_execution_time = 5, max_threads = 2;

-- 3. Observe all copies. Pick one healthy copy per shard for logical sizing.
-- Track divergences separately. A part row is not necessarily a business event.
SELECT hostName() AS node, count() AS parts, sum(rows) AS part_rows,
       sum(bytes_on_disk) AS on_disk_bytes
FROM system.parts
WHERE active AND database = {db:String} AND table = {local_table:String}
SETTINGS max_execution_time = 5, max_threads = 2;

-- 4. Closed five-minute windows at query initiators for a dedicated lab user.
-- Run once per initiator. Merge aggregate states in the lab before computing
-- service p95. This query is a per-node diagnostic, never average its p95s.
-- Quantiles are for successful reads. Count errors independently.
SELECT hostName() AS node, toStartOfFiveMinutes(event_time) AS window_start,
       normalized_query_hash AS fingerprint,
       countIf(type = 'QueryFinish') AS completed,
       countIf(type IN ('ExceptionBeforeStart', 'ExceptionWhileProcessing')) AS errors,
       quantileIf(0.95)(query_duration_ms, type = 'QueryFinish') AS p95_ms,
       sumIf(read_bytes, type = 'QueryFinish') AS bytes_scanned
FROM system.query_log
WHERE event_time >= {window_end:DateTime} - INTERVAL 15 MINUTE
  AND event_time < {window_end:DateTime}
  AND is_initial_query = 1 AND query_kind = 'Select' AND user = {lab_user:String}
  AND type IN ('QueryFinish', 'ExceptionBeforeStart', 'ExceptionWhileProcessing')
GROUP BY window_start, fingerprint
ORDER BY window_start, completed DESC
LIMIT 500
SETTINGS max_execution_time = 10, max_threads = 2, max_rows_to_read = 5000000;

-- 5. Synthetic demo only. Reproduces the skew case with grouped counts.
-- The keys represent unsigned hash residues modulo 6. One hot tenant adds
-- 900 events in each of the six account groups. No customer data required.
SELECT 1 + modulo(tenant_bucket, 2) AS source_shard, tenant_bucket, account_bucket,
       100 + if(tenant_bucket = 0, 900, 0) AS events
FROM
(
    SELECT intDiv(number, 6) AS tenant_bucket, modulo(number, 6) AS account_bucket
    FROM numbers(36)
)
ORDER BY tenant_bucket, account_bucket;
