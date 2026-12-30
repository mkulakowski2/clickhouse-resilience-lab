"""Isolated ClickHouse OSS instances on loopback. Each run owns its child processes."""
import concurrent.futures
import http.client
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import tempfile
import time
from xml.sax.saxutils import escape

# Binaries, run data and reports live here, never inside the installed package.
LAB = Path(os.environ.get("RESILIENCE_LAB_HOME", ".lab")).resolve()
RESULTS = LAB / "results"
BIN = LAB / "bin" / "clickhouse"
OLD = LAB / "previous" / "clickhouse"
HOST = "127.0.0.1"


def parallel(items, fn, workers=6):
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(fn, items))


def wait_for(fn, seconds=35, label="readiness"):
    deadline = time.monotonic() + seconds
    reason = "condition remained false"
    while True:
        try:
            if fn():
                return
        except (OSError, RuntimeError, http.client.HTTPException) as exc:
            reason = str(exc)[:400]
        if time.monotonic() > deadline:
            raise RuntimeError(f"Timed out waiting for {label}. {reason}")
        time.sleep(.2)


def ports(n):
    sockets = []
    try:
        for _ in range(n):
            s = socket.socket()
            sockets.append(s)
            s.bind((HOST, 0))
        return iter([s.getsockname()[1] for s in sockets])
    finally:
        for s in sockets:
            s.close()


class Cluster:
    def __init__(self, stretch=False):
        LAB.mkdir(parents=True, exist_ok=True)
        self.path = Path(tempfile.mkdtemp(prefix="run-", dir=LAB))
        self.password = secrets.token_hex(20)
        self.size = 6 if stretch else 2
        self.sites = "AAABBB" if stretch else "AB"
        self.keepers = dict(enumerate("AABBC" if stretch else "ABC", start=1))
        self.nodes = {f"s{s}r{r}": (s, site) for s in (1, 2)
                      for r, site in enumerate(self.sites, start=1)}
        self.initial = list(self.nodes)
        self.extra = "s1extra"
        self.nodes[self.extra] = (1, "A")
        p = ports(len(self.keepers)*2 + len(self.nodes)*3)
        self.kports = {i: (next(p), next(p)) for i in self.keepers}
        self.ports = {n: (next(p), next(p), next(p)) for n in self.nodes}
        self.processes = {}
        self.builds = {}
        self.first = ["s1r1", "s2r1"]

    def topology(self):
        """Declared failure domains of the starting cluster, in topology.evaluate format."""
        return dict(keeper_domains=list(self.keepers.values()),
                    replica_domains=[[self.nodes[n][1] for n in self.initial if self.nodes[n][0] == s]
                                     for s in (1, 2)])

    def query(self, n, sql, timeout=20):
        if not self.alive(n):
            raise RuntimeError(f"{n} is down")
        c = http.client.HTTPConnection(HOST, self.ports[n][0], timeout=timeout)
        try:
            c.request("POST", "/?wait_end_of_query=1", body=sql.encode(),
                      headers={"X-ClickHouse-User":"default", "X-ClickHouse-Key":self.password})
            resp = c.getresponse()
            result = resp.read().decode()
            if resp.status != 200:
                raise RuntimeError(f"{n} HTTP {resp.status} {result[:650]}")
            return result.strip()
        finally:
            c.close()

    def keeper_role(self, i):
        if not self.alive(f"k{i}"):
            return "down"
        with socket.create_connection((HOST, self.kports[i][0]), timeout=1) as sock:
            sock.sendall(b"srvr")
            reply = sock.recv(8192).decode()
            for line in reply.splitlines():
                if line.startswith("Mode:"):
                    return line.split(":")[1].strip()
        return "unknown"

    def wait_keepers(self):
        def ready():
            roles = [self.keeper_role(i) for i in self.keepers]
            return roles.count("leader") == 1 and roles.count("follower") == len(roles)-1
        wait_for(ready, label="Keeper leader and followers")

    def spawn(self, name, kind, config, binary):
        if self.alive(name):
            return
        d = self.path / name
        d.mkdir(exist_ok=True)
        conf = d / "config.xml"
        conf.write_text("<clickhouse><logger><level>warning</level><console>true</console></logger>"
                        "<listen_host>127.0.0.1</listen_host>" + config + "</clickhouse>")
        with (d / "log").open("ab") as f:
            self.processes[name] = subprocess.Popen(
                [str(binary), kind, "--config-file=config.xml"], cwd=d,
                stdout=f, stderr=f, stdin=subprocess.DEVNULL, start_new_session=True,
                env=dict(os.environ, CLICKHOUSE_WATCHDOG_ENABLE="0"))
        self.builds[name] = binary

    def start_keeper(self, i):
        nodes = "".join(f"<server><id>{j}</id><hostname>{HOST}</hostname><port>{p[1]}</port></server>"
                        for j, p in self.kports.items())
        d = escape(str(self.path / f"k{i}"))
        self.spawn(f"k{i}", "keeper", f"""
        <path>{d}/data/</path>
        <interserver_listen_host>127.0.0.1</interserver_listen_host>
        <keeper_server>
          <tcp_port>{self.kports[i][0]}</tcp_port><server_id>{i}</server_id>
          <log_storage_path>{d}/logstore</log_storage_path>
          <snapshot_storage_path>{d}/snapshots</snapshot_storage_path>
          <enable_ipv6>false</enable_ipv6><hostname_checks_enabled>false</hostname_checks_enabled>
          <coordination_settings>
            <operation_timeout_ms>5000</operation_timeout_ms>
            <session_timeout_ms>10000</session_timeout_ms>
            <heart_beat_interval_ms>300</heart_beat_interval_ms>
            <election_timeout_lower_bound_ms>800</election_timeout_lower_bound_ms>
            <election_timeout_upper_bound_ms>1600</election_timeout_upper_bound_ms>
          </coordination_settings>
          <raft_configuration>{nodes}</raft_configuration>
        </keeper_server>""", BIN)

    def start_node(self, n, binary=None):
        if self.alive(n):
            return
        d = self.path / n
        d.mkdir(exist_ok=True)
        (d / "backup").mkdir(exist_ok=True)
        (d / "users.xml").write_text(f"""<clickhouse>
        <profiles><default><max_threads>2</max_threads><max_insert_threads>1</max_insert_threads>
          <max_memory_usage>400000000</max_memory_usage><log_queries>1</log_queries>
          <skip_unavailable_shards>0</skip_unavailable_shards>
        </default></profiles>
        <users><default><password>{self.password}</password>
          <networks><ip>127.0.0.1</ip></networks>
          <profile>default</profile><quota>default</quota>
        </default></users><quotas><default/></quotas></clickhouse>""")
        path = escape(str(d))
        http, tcp, inter = self.ports[n]
        s, _ = self.nodes[n]
        z = "".join(f"<node><host>{HOST}</host><port>{p[0]}</port></node>" for p in self.kports.values())
        remote = ""
        for shard in (1, 2):
            group = "".join(f"<replica><host>{HOST}</host><port>{self.ports[m][1]}</port>"
                            f"<user>default</user><password>{self.password}</password></replica>"
                            for m in self.initial if self.nodes[m][0] == shard)
            remote += "<shard><internal_replication>true</internal_replication>" + group + "</shard>"
        # Separate shadow routing, never used by the replicated tables.
        shadow = "".join(f"<shard><replica><host>{HOST}</host><port>{self.ports[m][1]}</port>"
                         f"<user>default</user><password>{self.password}</password></replica></shard>"
                         for m in self.first+[self.extra])
        self.spawn(n, "server", f"""
        <display_name>{n}</display_name><http_port>{http}</http_port><tcp_port>{tcp}</tcp_port>
        <interserver_http_port>{inter}</interserver_http_port><interserver_http_host>{HOST}</interserver_http_host>
        <interserver_listen_host>{HOST}</interserver_listen_host>
        <interserver_http_credentials><user>lab</user><password>{self.password}</password></interserver_http_credentials>
        <path>{path}/data/</path><tmp_path>{path}/tmp/</tmp_path>
        <user_files_path>{path}/user_files/</user_files_path><users_config>users.xml</users_config>
        <max_server_memory_usage>1800000000</max_server_memory_usage>
        <mark_cache_size>33554432</mark_cache_size><uncompressed_cache_size>16777216</uncompressed_cache_size>
        <max_thread_pool_size>240</max_thread_pool_size><max_thread_pool_free_size>16</max_thread_pool_free_size>
        <background_schedule_pool_size>8</background_schedule_pool_size>
        <background_message_broker_schedule_pool_size>2</background_message_broker_schedule_pool_size>
        <background_distributed_schedule_pool_size>2</background_distributed_schedule_pool_size>
        <background_buffer_flush_schedule_pool_size>2</background_buffer_flush_schedule_pool_size>
        <background_pool_size>16</background_pool_size>
        <background_fetches_pool_size>4</background_fetches_pool_size>
        <background_move_pool_size>2</background_move_pool_size>
        <background_common_pool_size>4</background_common_pool_size>
        <shutdown_wait_unfinished>2</shutdown_wait_unfinished>
        <query_log><database>system</database><table>query_log</table><flush_interval_milliseconds>1000</flush_interval_milliseconds></query_log>
        <remote_servers><lab>{remote}</lab><lab_shadow>{shadow}</lab_shadow></remote_servers>
        <macros><shard>{s}</shard><replica>{n}</replica></macros>
        <backups><allowed_path>{path}/backup/</allowed_path></backups>
        <zookeeper>{z}<session_timeout_ms>10000</session_timeout_ms><operation_timeout_ms>5000</operation_timeout_ms></zookeeper>
        """, binary or self.builds.get(n, BIN))
        def started():
            if not self.alive(n):
                raise ValueError(f"{n} failed, check {d}/log")
            return self.query(n, "SELECT 1", 2) == "1"
        wait_for(started, 30, n)

    def alive(self, name):
        p = self.processes.get(name)
        return p is not None and p.poll() is None

    def stop(self, name, abrupt=False):
        if self.alive(name):
            p = self.processes[name]
            p.send_signal(signal.SIGKILL if abrupt else signal.SIGTERM)
            try:
                p.wait(timeout=15)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=5)

    def close(self):
        parallel(list(self.nodes), self.stop, 14)
        parallel([f"k{i}" for i in self.keepers], self.stop)

    def start(self, old_canary=False):
        for i in self.keepers:
            self.start_keeper(i)
        self.wait_keepers()
        self.check_listeners()
        parallel(self.initial, lambda n: self.start_node(n, OLD if old_canary and n == "s1r1" else BIN))
        self.check_listeners()

    def check_listeners(self):
        pids = ",".join(str(p.pid) for p in self.processes.values() if p.poll() is None)
        lines = subprocess.check_output(["/usr/sbin/lsof", "-nP", "-a", "-p", pids,
                                         "-iTCP", "-sTCP:LISTEN", "-Fn"], text=True)
        listeners = [s[1:] for s in lines.splitlines() if s.startswith("n")]
        if not listeners or any(not s.startswith("127.0.0.1:") for s in listeners):
            raise RuntimeError(f"Unexpected listeners {listeners}")
        return listeners


if __name__ == "__main__":
    c = Cluster()
    print(c.path, flush=True)
    try:
        c.start()
        print(c.query("s1r1", "SELECT version(), count() FROM system.clusters WHERE cluster = 'lab'"))
        print(c.check_listeners())
    finally:
        c.close()
