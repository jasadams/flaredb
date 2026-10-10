#!/usr/bin/env python3
"""Run one frozen M3 lab pair; preserve raw evidence and fail on mismatches."""
import argparse
import concurrent.futures
import hashlib
import importlib.util
import json
import os
import re
from pathlib import Path
import subprocess
import threading
import time
import urllib.request
import urllib.error

TABLES = ("events", "profiles", "sessions")


class SnapshotNotCommitted(RuntimeError):
    pass


def exec_argument(value):
    # systemd Exec* quoting, not a shell; escape substitutions as literals.
    return '"' + str(value).replace('\\', '\\\\').replace('"', '\\"').replace('%', '%%').replace('$', '$$') + '"'


def command(arguments, **kwargs):
    return subprocess.run(arguments, check=True, text=True, capture_output=True, **kwargs).stdout.strip()


class Run:
    def __init__(self, args):
        self.args = args
        self.directory = args.output.resolve()
        self.directory.mkdir(parents=True, exist_ok=False)
        self.lock = threading.Lock()
        self.phase = "setup"
        self.query_failures = 0
        self.sample_failures = 0
        self.terminal_failures = 0
        self.engine_generation = 0
        self.invocation_id = None
        self.terminal_artifact = None
        self.resource_samples = {}
        self.unit = f"fla147-{args.name}.service"
        self.bucket = f"fla147-{args.name}"
        self.catalog_container = f"fla147-catalog-{args.name}"
        self.catalog_base = f"http://127.0.0.1:{args.catalog_port}"
        self.base = f"http://127.0.0.1:{args.port}"
        self.pid = None
        self.cgroup = None
        self.stop = threading.Event()
        spec = importlib.util.spec_from_file_location("fixture", args.fixture)
        self.fixture = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.fixture)
        self.rows = args.segments // 3 * 4000
        self.configs = self.directory / "configs"
        self.fixture.configs(self.configs, args.name)

    def record(self, kind, **values):
        row = dict(time_ns=time.time_ns(), phase=self.phase,
                   engine_generation=self.engine_generation, kind=kind, **values)
        with self.lock, (self.directory / "evidence.jsonl").open("a") as output:
            output.write(json.dumps(row, sort_keys=True) + "\n")

    def request(self, url, sql=None):
        data = None if sql is None else json.dumps({"sql": sql}).encode()
        request = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=35) as response:
            return response.read()

    def query(self, sql):
        start = time.monotonic_ns()
        try:
            result = json.loads(self.request(self.base + "/query/sql", sql))
            if "error" in result:
                raise RuntimeError(result["error"])
            self.record("query", sql=sql, elapsed_ns=time.monotonic_ns() - start,
                        http_status=200, result=result)
            return result["result_table"]["rows"]
        except Exception as error:
            with self.lock:
                self.query_failures += 1
            details = dict(http_status=error.code, response=error.read().decode(errors="replace")) if isinstance(error, urllib.error.HTTPError) else {}
            self.record("query_error", sql=sql, elapsed_ns=time.monotonic_ns() - start, error=str(error), **details)
            raise

    def start_engine(self):
        self.engine_generation += 1
        self.pid = None
        self.cgroup = None
        self.invocation_id = None
        self.terminal_artifact = self.directory / f"terminal-{self.engine_generation:04d}.json"
        self.phase = "startup"
        cpus = sorted(os.sched_getaffinity(0))[:4]
        if len(cpus) != 4:
            raise RuntimeError("four allowed CPUs unavailable")
        engine = [str(self.args.binary.resolve()), "--http", f"127.0.0.1:{self.args.port}",
                  "--data-dir", str(self.directory / "data"), "--load-tables", str(self.configs),
                  "--memory-limit", "4G", "--s3-endpoint", "http://127.0.0.1:39010",
                  "--s3-bucket", self.bucket, "--s3-access-key-id", "fla147_lab",
                  "--s3-secret-access-key", "fla147_local_fixture_only", "--s3-allow-http",
                  "--iceberg-sink-uri", self.catalog_base,
                  "--iceberg-sink-warehouse", f"s3://{self.bucket}/warehouse",
                  "--iceberg-sink-namespace", self.args.name]
        if self.args.candidate:
            engine += ["--memory-headroom", "256M", "--seal-headroom", "256M", "--max-concurrent-seals", "1"]
        hook = ["/usr/bin/python3", str(self.args.terminal_helper.resolve()),
                "--output", str(self.terminal_artifact),
                "--generation", str(self.engine_generation), "--unit", self.unit]
        launcher = ["systemd-run", "--user", "--collect", f"--unit={self.unit}",
                    "-p", "MemoryMax=6G", "-p", "MemorySwapMax=0", "-p", "TasksMax=2048",
                    "-p", "KillSignal=SIGINT", "-p", "TimeoutStopSec=300",
                    "-p", "ExecStopPost=" + " ".join(map(exec_argument, hook)),
                    "-p", "AllowedCPUs=" + ",".join(map(str, cpus)),
                    "-p", "CPUAffinity=" + ",".join(map(str, cpus)),
                    "-p", "StandardOutput=append:" + str(self.directory / "engine.log"),
                    "-p", "StandardError=append:" + str(self.directory / "engine.log")] + engine
        self.record("launch", command=launcher, terminal_artifact=str(self.terminal_artifact))
        command(launcher)
        deadline = time.monotonic() + self.args.seed_timeout
        while time.monotonic() < deadline:
            try:
                self.pid = int(command(["systemctl", "--user", "show", self.unit, "-p", "MainPID", "--value"]))
                relative = command(["systemctl", "--user", "show", self.unit, "-p", "ControlGroup", "--value"])
                self.cgroup = Path("/sys/fs/cgroup") / relative.lstrip("/")
                if self.pid and self.engine_ready(json.loads(self.request(self.base + "/health"))):
                    limits = {name: (self.cgroup / name).read_text().strip()
                              for name in ("memory.max", "memory.swap.max")}
                    limits["actual_cpu_affinity"] = sorted(os.sched_getaffinity(self.pid))
                    self.invocation_id = command(["systemctl", "--user", "show", self.unit,
                                                  "-p", "InvocationID", "--value"])
                    if not self.invocation_id:
                        raise RuntimeError("engine invocation identity unavailable")
                    self.record("limits", pid=self.pid, cgroup=str(self.cgroup), limits=limits,
                                invocation_id=self.invocation_id)
                    if limits["memory.max"] != str(6 * 1024**3) or limits["memory.swap.max"] != "0" or limits["actual_cpu_affinity"] != cpus:
                        raise RuntimeError("actual cgroup limits differ from protocol")
                    return
            except (ValueError, OSError, urllib.error.URLError):
                pass
            # A reachable listener can remain recovering for many minutes.
            # Polling must remain bounded on both false-ready and error paths.
            time.sleep(1)
        raise RuntimeError("engine failed to become ready")

    @staticmethod
    def engine_ready(health):
        # Table counts are best-effort under catalog contention; readiness is not.
        recovery = health.get("recovery", {})
        ingestion = health.get("ingestion", {})
        for table in TABLES:
            task = ingestion.get(f"{table}:p0", {})
            if recovery.get(table) == "failed" or task.get("status") == "error":
                raise RuntimeError(f"engine recovery/ingestion failed for {table}: {health}")
        return all(recovery.get(table) == "ready"
                   and ingestion.get(f"{table}:p0", {}).get("status") == "consuming"
                   and not ingestion.get(f"{table}:p0", {}).get("error")
                   for table in TABLES)

    def producer_command(self, arguments):
        result = subprocess.run(arguments, text=True, capture_output=True)
        self.record("producer_outcome", command=arguments, returncode=result.returncode,
                    stdout=result.stdout, stderr=result.stderr)
        if result.returncode:
            raise RuntimeError(f"producer command failed with exit {result.returncode}")
        return result.stdout.strip()

    def committed_state(self):
        selected = {}
        for table in TABLES:
            metadata = json.loads(self.request(
                f"{self.catalog_base}/v1/namespaces/{self.args.name}/tables/{table}"))["metadata"]
            current = metadata.get("current-snapshot-id")
            snapshot = next((item for item in metadata.get("snapshots", [])
                             if item["snapshot-id"] == current), None)
            if snapshot is None:
                raise SnapshotNotCommitted(f"missing current snapshot for {table}")
            selected[table] = dict(snapshot_id=current, summary=snapshot.get("summary", {}),
                                   snapshots=metadata.get("snapshots", []))
        return selected

    def verify_layout(self, state, total_segments):
        per_table = total_segments // len(TABLES)
        for table, selected in state.items():
            seals = [snapshot for snapshot in selected["snapshots"]
                     if "flaredb.segment_id" in snapshot.get("summary", {})]
            ids = [snapshot["summary"]["flaredb.segment_id"] for snapshot in seals]
            offsets = sorted(snapshot["summary"].get("flaredb.kafka.offsets", "")
                             for snapshot in seals)
            expected_offsets = sorted(f"{self.args.name}-{table}:0={count * 4000 - 1}"
                                      for count in range(1, per_table + 1))
            if (len(seals) != per_table or len(set(ids)) != per_table
                    or any(int(snapshot["summary"].get("added-records", -1)) != 4000
                           or int(snapshot["summary"].get("added-data-files", -1)) != 1
                           for snapshot in seals)
                    or int(selected["summary"].get("total-data-files", -1)) != per_table
                    or offsets != expected_offsets):
                self.record("layout_mismatch", table=table, selected=selected,
                            expected_segments=per_table, expected_offsets=expected_offsets)
                raise RuntimeError(f"historical layout differs from frozen protocol for {table}")
        self.record("verified_layout", total_segments=total_segments, state=state)

    def verify_restart(self, expected, delivered, segments=None):
        actual = self.await_commit(delivered, segments)
        if actual != expected:
            self.record("restart_snapshot_mismatch", expected=expected, actual=actual)
            raise RuntimeError("committed snapshot identities changed across restart")
        self.record("verified_restart_snapshots", state=actual)

    def stop_engine(self):
        pid, cgroup = self.pid, self.cgroup
        errors = []
        status, memory = None, {}
        try:
            status = Path(f"/proc/{pid}/status").read_text()
        except OSError as error:
            errors.append(f"pre-stop engine status: {error}")
        for name in ("memory.current", "memory.peak", "memory.events"):
            try:
                if cgroup is None:
                    raise RuntimeError("engine cgroup identity unavailable")
                memory[name] = (cgroup / name).read_text().strip()
                if not memory[name]:
                    raise RuntimeError("empty kernel observation")
            except (OSError, RuntimeError) as error:
                errors.append(f"pre-stop {name}: {error}")
        self.record("terminal_resource_sample", pid=pid, cgroup_path=str(cgroup),
                    status=status, cgroup=memory, errors=list(errors))
        stopped = False
        try:
            command(["systemctl", "--user", "stop", self.unit])
            stopped = True
        except Exception as error:
            errors.append(f"engine stop: {error}")
        try:
            terminal = json.loads(self.terminal_artifact.read_text())
            self.record("terminal_service_evidence", pid=pid, cgroup_path=str(cgroup),
                        artifact=str(self.terminal_artifact), terminal=terminal)
            if (terminal.get("unit") != self.unit
                    or terminal.get("engine_generation") != self.engine_generation
                    or not self.invocation_id
                    or terminal.get("systemd", {}).get("INVOCATION_ID") != self.invocation_id
                    or cgroup is None
                    or str(Path("/sys/fs/cgroup") / terminal.get("cgroup_relative", "").lstrip("/")) != str(cgroup)):
                errors.append("terminal hook identity differs from launched engine")
            errors.extend(terminal.get("errors", []))
            environment = terminal.get("systemd", {})
            if any(not environment.get(key) for key in ("SERVICE_RESULT", "EXIT_CODE", "EXIT_STATUS")):
                errors.append("terminal hook main-process exit status unavailable")
            if environment.get("SERVICE_RESULT") != "success":
                errors.append(f"engine terminal result: {environment.get('SERVICE_RESULT')}")
            if any(not terminal.get("cgroup", {}).get(key)
                   for key in ("memory.current", "memory.peak", "memory.events")):
                errors.append("terminal hook kernel evidence unavailable")
        except (OSError, ValueError, TypeError, AttributeError) as error:
            errors.append(f"terminal hook artifact unavailable or malformed: {error}")
        finally:
            if stopped:
                self.pid = None
        if errors:
            with self.lock:
                self.terminal_failures += 1
            self.record("terminal_evidence_error", pid=pid, artifact=str(self.terminal_artifact),
                        errors=errors)
            raise RuntimeError("terminal engine evidence failed: " + "; ".join(errors))

    def sample(self):
        while not self.stop.wait(1):
            if not self.pid:
                continue
            try:
                status = Path(f"/proc/{self.pid}/status").read_text()
                memory = {name: (self.cgroup / name).read_text().strip()
                          for name in ("memory.current", "memory.peak", "memory.events")}
                with self.lock:
                    self.resource_samples[self.phase] = self.resource_samples.get(self.phase, 0) + 1
                self.record("resource_sample", pid=self.pid, status=status, cgroup=memory)
                metrics = self.request(self.base + "/metrics").decode()
                self.record("sample", pid=self.pid, status=status, cgroup=memory, metrics=metrics)
                health = json.loads(self.request(self.base + "/health"))
                self.record("offset_sample", pid=self.pid, health=health)
            except Exception as error:
                with self.lock:
                    self.sample_failures += 1
                self.record("sample_error", error=str(error))

    def produce(self, table):
        stdout = (self.directory / f"seed-{table}.stdout").open("w")
        stderr = (self.directory / f"seed-{table}.stderr").open("w")
        producer = subprocess.Popen(["podman", "exec", "-i", "fla147-redpanda-20261005", "rpk", "topic",
                                     "produce", f"{self.args.name}-{table}", "-X", "brokers=127.0.0.1:39192",
                                     "--output-format", "", "--delivery-timeout", "30s"],
                                    stdin=subprocess.PIPE, stdout=stdout, stderr=stderr, text=True)
        digest = hashlib.sha256()
        submitted = 0
        try:
            for index in range(self.rows):
                line = json.dumps(self.fixture.record(table, index), separators=(",", ":")) + "\n"
                producer.stdin.write(line)
                digest.update(line.encode())
                submitted += 1
            producer.stdin.close()
            returncode = producer.wait()
            if returncode != 0:
                raise RuntimeError(f"history producer failed for {table}")
            self.record("history_delivery", table=table, records=self.rows, sha256=digest.hexdigest())
        finally:
            if producer.poll() is None:
                producer.terminate()
                producer.wait()
            stdout.close()
            stderr.close()
            self.record("seed_producer_outcome", table=table, returncode=producer.returncode,
                        submitted_records=submitted, sha256=digest.hexdigest(),
                        stdout=str(stdout.name), stderr=str(stderr.name))

    def await_commit(self, delivered, segments=None):
        deadline = time.monotonic() + self.args.seed_timeout
        while time.monotonic() < deadline:
            try:
                state = self.committed_state()
            except SnapshotNotCommitted as error:
                self.record("awaiting_table_commit", error=str(error))
                time.sleep(1)
                continue
            except urllib.error.HTTPError as error:
                if error.code != 404:
                    raise
                self.record("awaiting_table_commit", status=error.code)
                time.sleep(1)
                continue
            complete = all(selected["summary"].get("flaredb.kafka.offsets")
                           == f"{self.args.name}-{table}:0={delivered[table] - 1}"
                           for table, selected in state.items())
            if complete:
                if segments is not None:
                    self.verify_layout(state, segments)
                # Preserve health evidence, but never validate layout with its
                # intentionally best-effort (possibly zero) catalog counts.
                health = json.loads(self.request(self.base + "/health"))
                self.record("committed", delivered=delivered, health=health, state=state)
                return state
            time.sleep(1)
        raise RuntimeError("committed Iceberg watermarks did not reach delivered records")

    def verify(self, counts):
        for table in TABLES:
            rows = self.query(f"SELECT COUNT(*), SUM(LENGTH(payload)) FROM {table}")
            if rows != [[counts[table], counts[table] * 2048]]:
                raise RuntimeError(f"incorrect recovered count/payload for {table}: {rows}")

    def query_client(self, identity):
        index = identity
        while not self.stop.is_set() and self.phase == "live":
            table = TABLES[(index // 2) % 3]
            aggregate = "SUM(duration_sec)" if table == "sessions" else "COUNT(*)"
            sql = (f"SELECT SUM(LENGTH(payload)) FROM {table}" if index % 2 == 0
                   else f"SELECT tenant_id, {aggregate} FROM {table} GROUP BY tenant_id")
            try:
                self.query(sql)
            except Exception:
                pass  # Every error is recorded; never discard it from evidence.
            index += 1

    def prepare_backend(self):
        self.record("provenance", binary_sha256=hashlib.file_digest(self.args.binary.open("rb"), "sha256").hexdigest(),
                    arguments=vars(self.args) | {"binary": str(self.args.binary), "output": str(self.args.output), "fixture": str(self.args.fixture), "live": str(self.args.live), "terminal_helper": str(self.args.terminal_helper)})
        command(["podman", "run", "--rm", "--pull=never", "--network", "fla147-lab-20261005",
                 "-e", "MC_HOST_fixture=http://fla147_lab:fla147_local_fixture_only@fla147-minio:9000",
                 "c2ad77420d33", "mb", f"fixture/{self.bucket}"])
        environment = {
            "CATALOG_CATALOG__IMPL": "org.apache.iceberg.jdbc.JdbcCatalog",
            "CATALOG_URI": "jdbc:sqlite:file:/tmp/fla147_catalog",
            "CATALOG_JDBC_USER": "user", "CATALOG_JDBC_PASSWORD": "password",
            "CATALOG_JDBC_STRICT__MODE": "true", "CATALOG_IO__IMPL": "org.apache.iceberg.aws.s3.S3FileIO",
            "CATALOG_S3_ENDPOINT": "http://fla147-minio:9000", "CATALOG_S3_PATH__STYLE__ACCESS": "true",
            "CATALOG_WAREHOUSE": f"s3://{self.bucket}/warehouse", "AWS_REGION": "us-east-1",
            "AWS_ACCESS_KEY_ID": "fla147_lab", "AWS_SECRET_ACCESS_KEY": "fla147_local_fixture_only"}
        catalog_command = ["podman", "run", "-d", "--pull=never", "--name", self.catalog_container,
                           "--network", "fla147-lab-20261005", "--memory", "2g", "--cpus", "1",
                           "-p", f"127.0.0.1:{self.args.catalog_port}:8181"]
        for key, value in environment.items():
            catalog_command += ["-e", f"{key}={value}"]
        command(catalog_command + ["64e8788f5027"])
        deadline = time.monotonic() + 120
        while True:
            try:
                self.request(self.catalog_base + "/v1/config")
                break
            except (OSError, urllib.error.URLError):
                if time.monotonic() >= deadline:
                    raise RuntimeError("dedicated catalog failed readiness")
                time.sleep(1)
        self.record("backends", images=command(["podman", "inspect", "fla147-minio-m3-20261005",
                    self.catalog_container, "fla147-redpanda-20261005",
                    "--format", "{{.Name}} {{.Image}} {{.Config.Image}}"]))
        self.record("fixture_provenance", files={str(path): hashlib.sha256(path.read_bytes()).hexdigest()
                    for path in [self.args.fixture, self.args.live, self.args.terminal_helper,
                                 Path(__file__), *sorted(self.configs.glob("*.json"))]})
        for table in TABLES:
            command(["podman", "exec", "fla147-redpanda-20261005", "rpk", "topic", "create",
                     f"{self.args.name}-{table}", "--partitions", "1", "-X", "brokers=127.0.0.1:39192"])
    def execute(self):
        self.prepare_backend()
        sampler = threading.Thread(target=self.sample)
        sampler.start()
        try:
            self.start_engine()
            self.phase = "seed"
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as workers:
                list(workers.map(self.produce, TABLES))
            history = {table: self.rows for table in TABLES}
            seeded = self.await_commit(history, self.args.segments)
            self.verify({table: self.rows for table in TABLES})
            self.stop_engine()
            self.start_engine()
            self.verify_restart(seeded, history, self.args.segments)
            self.verify(history)
            self.phase = "warmup"
            for table in TABLES:
                self.query(f"SELECT SUM(LENGTH(payload)) FROM {table}")
            self.phase = "live"
            clients = [threading.Thread(target=self.query_client, args=(index,)) for index in range(4)]
            for client in clients:
                client.start()
            result = self.producer_command(["python3", str(self.args.live), "--prefix", self.args.name,
                              "--history-rows-per-table", str(self.rows), "--rate", "4000", "--seconds", "120"])
            delivery = json.loads(result)
            expected = {table: 160000 for table in TABLES}
            elapsed = delivery["elapsed_seconds"]
            measured_rate = delivery["actual_submission_records_per_second"]
            outcome = dict(submitted_counts_match=delivery["submitted_records"] == expected,
                           submission_rate_status="met" if measured_rate is not None and measured_rate >= 4000 else "missed",
                           actual_submission_records_per_second=measured_rate,
                           schedule=delivery,
                           delivery_elapsed_seconds=elapsed,
                           delivery_elapsed_records_per_second=sum(delivery["submitted_records"].values()) / elapsed,
                           delivery_elapsed_exceeds_requested_window=elapsed > 120)
            self.record("live_delivery", delivery=delivery, outcome=outcome)
            if not outcome["submitted_counts_match"]:
                raise RuntimeError("live submitted counts differ from frozen protocol")
            self.phase = "catchup"
            for client in clients:
                client.join()
            if delivery["failed_producers"]:
                raise RuntimeError("live producer failures")
            delivered = {table: self.rows + delivery["submitted_records"][table] for table in TABLES}
            committed = self.await_commit(delivered)
            counts = delivered | {"profiles": self.rows}
            self.verify(counts)
            self.stop_engine()
            self.start_engine()
            self.phase = "restart_verification"
            self.verify_restart(committed, delivered)
            self.verify(counts)
            with self.lock:
                errors = self.query_failures
                envelope = dict(status="pending_analysis", sample_failures=self.sample_failures,
                                terminal_failures=self.terminal_failures,
                                resource_samples=dict(self.resource_samples))
            self.record("envelope_outcome", **envelope)
            self.record("load_outcome", query_failures=errors, producer_outcome=outcome,
                        rate_status=outcome["submission_rate_status"])
            if errors:
                raise RuntimeError(f"live query load had {errors} failed requests")
            if outcome["submission_rate_status"] != "met":
                raise RuntimeError("actual live submission rate missed the frozen requested rate")
            self.record("completed", counts=counts, delivered=delivered,
                        rate_status=outcome["submission_rate_status"], workload_eligible=True,
                        measurement_eligible=False, envelope_eligibility="pending_analysis",
                        envelope_evidence=envelope, producer_outcome=outcome)
        finally:
            self.stop.set()
            if self.pid:
                self.stop_engine()
            sampler.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--name", required=True)
    parser.add_argument("--segments", required=True, type=int, choices=(156, 624))
    parser.add_argument("--port", type=int, default=39090)
    parser.add_argument("--catalog-port", type=int, default=39082)
    parser.add_argument("--seed-timeout", type=int, default=1800)
    parser.add_argument("--candidate", action="store_true")
    parser.add_argument("--terminal-helper", type=Path,
                        default=Path(__file__).with_name("fla147_terminal.py"))
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--live", type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,39}", args.name):
        parser.error("--name must be 2..40 lowercase letters/digits/hyphens")
    run = Run(args)
    try:
        run.execute()
    except BaseException as error:
        run.record("failed", error=str(error))
        raise


if __name__ == "__main__":
    main()
