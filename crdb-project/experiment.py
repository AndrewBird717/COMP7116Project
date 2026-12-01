#!/usr/bin/env python3
"""Configure, run, and compare CockroachDB TPC-C experiments."""

import argparse
import csv
import fcntl
import json
import os
import platform
import re
import signal
import subprocess
import sys
import threading
import time
import tomllib
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timezone
from itertools import combinations
from pathlib import Path
from uuid import uuid4

from docker_lab import DockerLab
from experiment_results import RAFT_TRAFFIC_COUNTERS, report, summarize_run
from lab_commands import CRDB, SERVICE, run_command

HERE = Path(__file__).resolve().parent
LAB = "crdb-lab"
KUBECTL = ["kubectl", "--context", LAB, "-n", LAB]
STARTED = b"creating load generator... done"
TABLES = ("warehouse", "district", "customer", "history", "order", "new_order", "item", "stock", "order_line")
METRIC_PREFIXES = (
    "ranges", "replicas", "capacity", "raft_replication_latency", "raft_process_commandcommit_latency",
    "sql_distsql_cumulative_contention_nanos", "sql_txn_contended", "sql_txn_abort",
    "sql_restart_savepoint", "txn_restarts",
    "sys_cpu", "sys_rss", "sys_host_disk", "sys_host_net",
)
DEFAULTS = {
    "name": "baseline", "nodes": 3, "rf": 3, "warehouses": 10, "workers": 25,
    "warmup_seconds": 120, "duration_seconds": 300, "repetitions": 1, "seed": 42,
    "wait": False, "isolation": "serializable", "sample_seconds": 15, "gateways": [],
    "statement_timeout_seconds": 0, "range_min_mib": 0, "range_max_mib": 0,
}
FAULT_DEFAULTS = {
    "kind": "none", "at_seconds": 60, "duration_seconds": 60, "latency_ms": 25,
    "loss_percent": 1, "targets": [], "groups": [],
}
LAUNCH_DEFAULTS = {"warehouses": 1, "workers": 5, "warmup_seconds": 10, "duration_seconds": 30}
LOCAL_DEFAULTS = {
    "warehouses": 1, "workers": 8, "warmup_seconds": 5, "duration_seconds": 30, "sample_seconds": 5,
    "node_cpus": 0, "node_memory_mib": 0, "gomaxprocs": 2, "cache_mib": 64, "sql_memory_mib": 128,
    "startup_timeout_seconds": 180, "load_timeout_seconds": 1800, "replication_timeout_seconds": 300,
}


def validate(config, docker, *, local=False):
    fault = config["fault"]
    for key, default in DEFAULTS.items():
        if type(config[key]) is not type(default):
            raise ValueError(f"{key} must be {type(default).__name__}")
    for key, default in FAULT_DEFAULTS.items():
        allowed = (int, float) if key == "loss_percent" else (type(default),)
        if type(fault[key]) not in allowed:
            raise ValueError(f"fault.{key} must be {type(default).__name__}")
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", config["name"]):
        raise ValueError("name must be 1–64 letters, numbers, underscores or hyphens")
    for key in ("nodes", "rf", "warehouses", "workers", "repetitions", "duration_seconds"):
        if config[key] < 1:
            raise ValueError(f"{key} must be positive")
    for key in ("warmup_seconds", "sample_seconds", "seed", "statement_timeout_seconds"):
        if config[key] < 0:
            raise ValueError(f"{key} cannot be negative")
    if config["seed"] + config["repetitions"] > 2**64:
        raise ValueError("seed plus repetitions exceeds CockroachDB's seed range")
    if config["rf"] > config["nodes"]:
        raise ValueError("rf cannot exceed nodes")
    if config["range_min_mib"] < 0 or config["range_max_mib"] < 0:
        raise ValueError("range_min_mib and range_max_mib must be nonnegative (0 keeps the default)")
    if config["range_max_mib"] and config["range_max_mib"] < 64:
        raise ValueError("CockroachDB 24.3 requires a range_max_mib of at least 64")
    if config["range_max_mib"] and config["range_min_mib"] >= config["range_max_mib"]:
        raise ValueError("range_min_mib must be less than range_max_mib")
    if config["isolation"] not in {"serializable", "read_committed"}:
        raise ValueError("isolation must be serializable or read_committed")
    if fault["kind"] not in {"none", "latency", "loss", "failure", "partition"}:
        raise ValueError("fault.kind must be none, latency, loss, failure or partition")
    if fault["latency_ms"] < 0 or not 0 <= fault["loss_percent"] <= 100:
        raise ValueError("latency must be nonnegative and loss must be between 0% and 100%")
    if fault["at_seconds"] < 1 or fault["duration_seconds"] < 1:
        raise ValueError("fault.at_seconds and fault.duration_seconds must be positive")

    def check_ordinals(values, name):
        if (not isinstance(values, list)
                or any(type(value) is not int or not 0 <= value < config["nodes"] for value in values)
                or len(values) != len(set(values))):
            raise ValueError(f"{name} must contain distinct database pod ordinals from 0 to nodes-1")

    check_ordinals(config["gateways"], "gateways")
    check_ordinals(fault["targets"], "fault.targets")
    if fault["kind"] in {"latency", "loss"} and len(fault["targets"]) == config["nodes"]:
        raise ValueError("for latency/loss across all links use empty fault.targets")
    for group in fault["groups"]:
        check_ordinals(group, "each fault.groups entry")
    if fault["kind"] == "partition":
        groups = fault["groups"]
        if len(groups) < 2 or any(not group for group in groups):
            raise ValueError("partitions require at least two nonempty fault.groups")
        if sorted(ordinal for group in groups for ordinal in group) != list(range(config["nodes"])):
            raise ValueError("fault.groups must cover each database pod exactly once")
        if config["gateways"] and any(len(set(group) & set(config["gateways"])) != 1 for group in groups):
            raise ValueError("select one gateway per partition group")
    if config["workers"] < len(gateways(config, docker)):
        raise ValueError("workers must be at least the number of workload gateways")
    if active_fault(fault) and fault["at_seconds"] + fault["duration_seconds"] >= config["duration_seconds"]:
        raise ValueError("the fault must leave time for recovery within duration_seconds")
    if docker:
        if config["nodes"] != 1 or config["rf"] != 1 or active_fault(fault) or config["gateways"]:
            raise ValueError("Docker mode requires nodes=1, rf=1, no active fault and no explicit gateways")
    elif local:
        if config["rf"] == 2:
            raise ValueError("CockroachDB 24.3 supports one voter or at least three voters per range")
        if active_fault(fault) and fault["kind"] in {"latency", "loss"} and config["nodes"] < 2:
            raise ValueError("An inter-node network fault needs at least two nodes")
        cpus = config["node_cpus"]
        if type(cpus) not in (int, float) or not 0 <= cpus < float("inf"):
            raise ValueError("node_cpus must be a finite number of CPUs (0 leaves it unlimited)")
        for key in ("node_memory_mib", "gomaxprocs", "cache_mib", "sql_memory_mib",
                    "startup_timeout_seconds", "load_timeout_seconds", "replication_timeout_seconds"):
            minimum = 0 if key == "node_memory_mib" else 1
            if type(config[key]) is not int or config[key] < minimum:
                raise ValueError(f"{key} must be an integer of at least {minimum}")
    elif config["nodes"] < 3:
        raise ValueError("the Kubernetes lab requires at least three database pods")


def active_fault(fault):
    return {
        "none": False, "latency": fault["latency_ms"] > 0, "loss": fault["loss_percent"] > 0,
        "failure": bool(fault["targets"]), "partition": True,
    }[fault["kind"]]


def gateways(config, docker):
    if isinstance(docker, str):
        return {"docker": "localhost"}
    ordinals = config["gateways"]
    if not ordinals and config["fault"]["kind"] == "partition":
        ordinals = [group[0] for group in config["fault"]["groups"]]
    suffix = "" if isinstance(docker, DockerLab) else ".cockroachdb"
    return {str(i): f"cockroachdb-{i}{suffix}" for i in ordinals} or {"service": SERVICE}


def read_configs(args, source=None):
    loaded = tomllib.loads(args.config.read_text() if source is None else source)
    sweep = loaded.pop("sweep", {})
    if not isinstance(sweep, dict) or sweep.keys() - {"field", "values"}:
        raise ValueError("sweep must be a table containing field and values")
    if sweep and (type(sweep.get("field")) is not str or not sweep["field"] or "values" not in sweep):
        raise ValueError("sweep requires a field name and values")
    fault = loaded.pop("fault", {})
    if not isinstance(fault, dict):
        raise ValueError("fault must be a TOML table")
    local = args.command == "local"
    defaults = DEFAULTS | {"launch": LAUNCH_DEFAULTS, "local": LOCAL_DEFAULTS}.get(args.command, {})
    if local and "rf" not in loaded and type(loaded.get("nodes")) is int and loaded["nodes"] < 3:
        defaults["rf"] = 1
    unknown = sorted((loaded.keys() - defaults.keys()) | {f"fault.{key}" for key in fault.keys() - FAULT_DEFAULTS.keys()})
    if unknown:
        raise ValueError(f"Unknown settings: {', '.join(unknown)}")
    fault_defaults = FAULT_DEFAULTS | ({"at_seconds": 10, "duration_seconds": 10} if local else {})
    config = {**defaults, **loaded, "fault": {**fault_defaults, **fault}}
    if bool(getattr(args, "sweep", None)) != bool(getattr(args, "values", None)):
        raise ValueError("use --sweep and --values together")
    sweep_field = getattr(args, "sweep", None) or sweep.get("field")
    if sweep_field and args.command != "init":
        prefix, _, field = sweep_field.rpartition(".")
        target = config["fault"] if prefix == "fault" else config
        if prefix not in {"", "fault"} or field not in target or field in {"fault", "name", "repetitions", "seed"}:
            raise ValueError(f"Cannot sweep {sweep_field}")
        values = json.loads(args.values) if getattr(args, "values", None) else sweep["values"]
        if not isinstance(values, list) or not values:
            raise ValueError("--values must be a nonempty JSON array")
        configs = []
        for value in values:
            target[field] = value
            configs.append(deepcopy(config))
    else:
        configs = [config]
    for case in configs:
        validate(case, args.docker, local=local)
    if args.command == "launch" or getattr(args, "grow", False):
        sizes = [case["nodes"] for case in configs]
        if sizes != sorted(sizes):
            raise ValueError("--grow requires node counts in ascending order")
    return configs


def database_command(docker, args, pod="workload"):
    if isinstance(docker, DockerLab):
        return docker.command(pod, args)
    prefix = ["docker", "exec", docker] if docker else [*KUBECTL, "exec", pod, "--"]
    return [*prefix, *args]


def sql_host(docker):
    return "localhost" if isinstance(docker, str) else SERVICE


def sql(docker, query, host=None, *, timeout=20):
    return run_command(database_command(docker, [
        CRDB, "sql", "--insecure", f"--host={host or sql_host(docker)}:26257",
        "--format=csv", "-e", query,
    ]), timeout=timeout)


def csv_rows(text):
    return list(csv.DictReader(text.splitlines(keepends=True)))


def write_json(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2) + "\n")
    tmp.replace(path)


def timestamp():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def dataset_count(docker, database="tpcc"):
    databases = csv_rows(sql(docker, f"SELECT database_name FROM [SHOW DATABASES] WHERE database_name = '{database}'"))
    if not databases:
        return None
    checks = ", ".join(f'EXISTS (SELECT 1 FROM {database}.public."{table}") AS "{table}"' for table in TABLES)
    row = csv_rows(sql(docker, f"SELECT {checks}, (SELECT count(*) FROM {database}.public.warehouse) AS warehouses"))[0]
    if any(row[table] != "t" for table in TABLES):
        raise RuntimeError(f"Existing {database} database has empty tables. Inspect it or use a fresh dataset.")
    return int(row["warehouses"])


def check_cluster(config, docker, grow=False):
    if isinstance(docker, DockerLab):
        deadline = time.monotonic() + config["startup_timeout_seconds"]
        while True:
            try:
                return live_node_ids(config, docker)
            except (RuntimeError, subprocess.TimeoutExpired) as exc:
                docker.check_running()
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"CockroachDB did not become ready: {exc}") from exc
                time.sleep(2)
    if not docker:
        statefulset = json.loads(run_command([*KUBECTL, "get", "statefulset", "cockroachdb", "-o", "json"]))
        current = statefulset["spec"]["replicas"]
        requested = config["nodes"]
        if requested != current:
            if not grow or requested < current:
                raise RuntimeError(f"Cluster has {current} pods, requested {requested}. "
                                   "Use --grow for upward scaling or prepare a fresh cluster.")
            run_command([*KUBECTL, "scale", "statefulset/cockroachdb", f"--replicas={requested}"])
        run_command([*KUBECTL, "rollout", "status", "statefulset/cockroachdb", "--timeout=300s"], timeout=310)
        run_command([*KUBECTL, "wait", "--for=condition=Ready", "pod/workload", "--timeout=60s"], timeout=70)
    return live_node_ids(config, docker)


def live_node_ids(config, docker):
    text = run_command(database_command(docker, [
        CRDB, "node", "status", "--insecure", f"--host={sql_host(docker)}:26257", "--format=csv",
    ]), timeout=10 if isinstance(docker, DockerLab) else 20)
    nodes = {int(row["id"]) for row in csv_rows(text)
             if row["is_live"] == "true" and row["is_available"] == "true"}
    if len(nodes) != config["nodes"]:
        raise RuntimeError(f"Expected {config['nodes']} live and available SQL nodes, found {len(nodes)}")
    return nodes


def init_dataset(config, docker):
    check_cluster(config, docker)
    count = dataset_count(docker)
    if count == config["warehouses"]:
        print(f"Existing TPC-C dataset has {count} warehouses")
        return
    if count is not None:
        raise RuntimeError(f"Existing TPC-C dataset has {count} warehouses. Use a fresh lab for a different size.")
    url = f"postgresql://root@{sql_host(docker)}:26257?sslmode=disable"
    subprocess.run(database_command(docker, [
        CRDB, "workload", "init", "tpcc", "--data-loader=INSERT", "--init-conns=2",
        f"--warehouses={config['warehouses']}", f"--seed={config['seed']}", url,
    ]), check=True)
    if dataset_count(docker) != config["warehouses"]:
        raise RuntimeError("TPC-C dataset verification failed after initialization")


def ranges_match(text, live, rf):
    rows = csv_rows(text)

    def nodes(value):
        return {int(node) for node in value.strip("{}").split(",") if node}

    return bool(rows) and all(
        len(voters := nodes(row["voting_replicas"])) == rf
        and voters <= live and nodes(row["replicas"]) == voters
        and row["lease_holder"] and int(row["lease_holder"]) in voters
        for row in rows
    )


RANGES = "SELECT range_id, voting_replicas, replicas, lease_holder FROM [SHOW RANGES FROM DATABASE {} WITH DETAILS]"


def replication_policy_matches(docker, settings, path, database):
    zone = sql(docker, f"SHOW ZONE CONFIGURATION FOR DATABASE {database}")
    path.write_text(zone)
    rows = csv_rows(zone)
    if len(rows) != 1:
        return False
    observed = {
        key: int(value) for key, value in re.findall(
            r"(?m)^\s*(num_replicas|num_voters|range_min_bytes|range_max_bytes)\s*=\s*(\d+)\b",
            rows[0]["raw_config_sql"],
        )
    }
    if not observed.get("num_voters"):
        observed["num_voters"] = observed.get("num_replicas")
    return all(observed.get(key) == value for key, value in settings.items())


def configure_replication(config, docker, path, database):
    target = config["rf"]
    settings = {"num_replicas": target, "num_voters": target}
    maximum = config["range_max_mib"]
    minimum = config["range_min_mib"] or maximum // 4
    if minimum:
        settings["range_min_bytes"] = minimum * 2**20
    if maximum:
        settings["range_max_bytes"] = maximum * 2**20
    if replication_policy_matches(docker, settings, path, database):
        return
    changes = ", ".join(f"{key}={value}" for key, value in settings.items())
    try:
        sql(docker, f"ALTER DATABASE {database} CONFIGURE ZONE USING {changes}", timeout=120)
    except subprocess.TimeoutExpired as exc:
        try:
            applied = replication_policy_matches(docker, settings, path, database)
        except (RuntimeError, subprocess.TimeoutExpired) as check_error:
            raise RuntimeError(f"RF={target} update timed out and the policy could not be verified: "
                               f"{check_error}") from exc
        if not applied:
            raise RuntimeError(f"RF={target} update timed out and the current policy still differs. See {path}") from exc
    else:
        if not replication_policy_matches(docker, settings, path, database):
            raise RuntimeError(f"RF={target} policy could not be confirmed. See {path}")


def load_fresh_dataset(config, docker, path, database="tpcc"):
    sql(docker, f"CREATE DATABASE {database}")
    configure_replication(config, docker, path / "replication-policy.csv", database)
    print(f"Loading {config['warehouses']} TPC-C warehouse(s). Log: {path / 'dataset-load.log'}", flush=True)
    url = f"postgresql://root@{sql_host(docker)}:26257?sslmode=disable"
    command = database_command(docker, [
        CRDB, "workload", "init", "tpcc", f"--db={database}", "--data-loader=INSERT", "--init-conns=1",
        f"--warehouses={config['warehouses']}", f"--seed={config['seed']}", url,
    ])
    with (path / "dataset-load.log").open("w") as log:
        subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True,
                       timeout=config["load_timeout_seconds"])


def ready_ranges(config, docker, live, path, *, update, database="tpcc"):
    target = config["rf"]
    if update:
        configure_replication(config, docker, path.with_name("replication-policy.csv"), database)
    deadline = time.monotonic() + config.get("replication_timeout_seconds", 300)
    consecutive = 0
    while True:
        try:
            snapshot = sql(docker, RANGES.format(database))
            path.write_text(snapshot)
            consecutive = consecutive + 1 if ranges_match(snapshot, live, target) else 0
            if consecutive == 2:
                return
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            path.with_suffix(".error").write_text(str(exc))
            consecutive = 0
        if time.monotonic() >= deadline:
            raise RuntimeError(f"TPC-C ranges did not converge to RF={target} with live voters and leases. See {path}")
        time.sleep(2)


def manifest_for(config, token):
    fault = config["fault"]
    if not active_fault(fault):
        return []
    kind = fault["kind"]
    all_nodes = list(range(config["nodes"]))
    targets = fault["targets"]

    def selector(ordinals):
        return {"pods": {LAB: [f"cockroachdb-{i}" for i in ordinals]}}

    def resource(chaos_kind, index, spec):
        return {
            "apiVersion": "chaos-mesh.org/v1alpha1", "kind": chaos_kind,
            "metadata": {"name": f"crdb-exp-{token}-{index}", "namespace": LAB,
                         "labels": {"crdb-experiment": token}},
            "spec": {"mode": "all", "duration": f"{fault['duration_seconds']}s", **spec},
        }

    if kind == "failure":
        return [resource("PodChaos", 0, {"action": "pod-failure", "selector": selector(targets)})]

    def network(index, action, source, destination, direction, options):
        return resource("NetworkChaos", index, {
            "action": action, "selector": selector(source), "direction": direction,
            "target": {"mode": "all", "selector": selector(destination)}, **options,
        })

    if kind == "partition":
        return [network(i, "partition", left, right, "both", {})
                for i, (left, right) in enumerate(combinations(fault["groups"], 2))]
    complement = [i for i in all_nodes if i not in targets]
    action = "delay" if kind == "latency" else "loss"
    options = {"delay": {"latency": f"{fault['latency_ms']}ms", "jitter": "0ms"}} if kind == "latency" else {
        "loss": {"loss": str(fault["loss_percent"]), "correlation": "0"},
    }
    return [network(0, action, targets or all_nodes, complement if targets else all_nodes,
                    "both" if targets else "to", options)]


def chaos_status(manifests):
    selector = f"crdb-experiment={manifests[0]['metadata']['labels']['crdb-experiment']}"
    kinds = ",".join(sorted({item["kind"].lower() for item in manifests}))
    response = run_command([*KUBECTL, "get", kinds, "-l", selector, "-o", "json"], timeout=5)
    return json.loads(response)["items"]


def all_in_condition(manifests, resources, condition):
    expected = {item["metadata"]["name"] for item in manifests}
    observed = {item["metadata"]["name"] for item in resources
                if any(state["type"] == condition and state["status"] == "True"
                       for state in item.get("status", {}).get("conditions", []))}
    return expected <= observed


def collect_metrics(config, docker, path, stop, started):
    def sample(node):
        command = database_command(docker, ["curl", "-fsS", "--max-time", "3", "http://localhost:8080/_status/vars"], node)
        metrics = []
        error = None
        try:
            response = run_command(command, timeout=6)
            for line in response.splitlines():
                metric_name = line.partition("{")[0].partition(" ")[0]
                if metric_name in RAFT_TRAFFIC_COUNTERS or line.startswith(METRIC_PREFIXES):
                    metrics.append(line)
        except (RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
            error = str(exc)
        now = time.monotonic()
        return {
            "at": timestamp(), "since_measurement_launch_s": round(now - started, 3), "monotonic_s": now,
            "pod": "docker" if isinstance(docker, str) else node, "metrics": metrics, "error": error,
        }

    nodes = [f"cockroachdb-{i}" for i in range(config["nodes"])]
    with path.open("w") as file, ThreadPoolExecutor(max_workers=min(len(nodes), 5)) as pool:
        while not stop.is_set():
            for measurement in pool.map(sample, nodes):
                file.write(json.dumps(measurement) + "\n")
            file.flush()
            stop.wait(config["sample_seconds"])


def snapshot(docker, path, stage):
    commands = {"node-status": database_command(docker, [
        CRDB, "node", "status", "--insecure", f"--host={sql_host(docker)}:26257",
        "--ranges", "--stats", "--format=csv",
    ])}
    if isinstance(docker, DockerLab):
        commands.update(docker.stats_commands())
    elif docker:
        commands["container-resources"] = ["docker", "stats", "--no-stream", "--format", "{{json .}}", docker]
        commands["docker-host"] = ["docker", "info", "--format", "{{.NCPU}} CPUs, {{.MemTotal}} bytes RAM"]
    else:
        commands["pods"] = [*KUBECTL, "get", "pods", "-o", (
            "custom-columns=NAME:.metadata.name,STATUS:.status.phase,NODE:.spec.nodeName,"
            "IMAGE:.spec.containers[*].image,CPU_REQUEST:.spec.containers[*].resources.requests.cpu,"
            "MEM_REQUEST:.spec.containers[*].resources.requests.memory,CPU_LIMIT:.spec.containers[*].resources.limits.cpu,"
            "MEM_LIMIT:.spec.containers[*].resources.limits.memory"
        )]
        commands["kubernetes-nodes"] = [*KUBECTL, "get", "nodes", "-o", (
            "custom-columns=NAME:.metadata.name,CPU:.status.capacity.cpu,MEMORY:.status.capacity.memory,"
            "KUBELET:.status.nodeInfo.kubeletVersion,RUNTIME:.status.nodeInfo.containerRuntimeVersion"
        )]
        commands["pod-resources"] = [*KUBECTL, "top", "pods"]
    for name, command in commands.items():
        try:
            (path / f"{stage}-{name}.txt").write_text(run_command(command, timeout=10))
        except (RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
            (path / f"{stage}-{name}.error").write_text(str(exc))


def workload(config, docker, path, clients, seed, manifests, starts, events, stage, database="tpcc", local_fault=None):
    measuring = stage == "workload"
    duration = config["duration_seconds" if measuring else "warmup_seconds"]
    if not duration:
        return
    budgets, remainder = divmod(config["workers"], len(clients))
    processes = {}
    streams = {}
    offsets = {}
    elapsed_start = time.monotonic()
    origin = None
    attempted_fault = False
    fault_active = bool(manifests) or local_fault is not None
    next_poll = 0
    injected = recovered = None
    metrics_stop = threading.Event()
    sampler = None
    manifest = json.dumps({"apiVersion": "v1", "kind": "List", "items": manifests})

    def event(name, **details):
        now = time.monotonic()
        events.append({
            "event": name, "at": timestamp(),
            "monotonic_s": now, "since_first_client_start_s": round(now - origin, 3) if origin else None,
            **details,
        })
        write_json(path / "events.json", events)
        return now

    try:
        for i, (gateway, host) in enumerate(clients.items()):
            workers = budgets + (i < remainder)
            url = f"postgresql://root@{host}:26257?sslmode=disable"
            args = [
                CRDB, "workload", "run", "tpcc", f"--warehouses={config['warehouses']}",
                f"--workers={workers}", f"--wait={str(config['wait']).lower()}", f"--duration={duration}s",
                f"--seed={(seed + i) % (2**64)}", f"--isolation-level={config['isolation']}",
                "--display-format=simple", "--display-every=1s", "--prometheus-port=0", "--tolerate-errors",
            ]
            if database != "tpcc":
                args.append(f"--db={database}")
            if measuring:
                args.append(f"--histograms=/tmp/{path.name}-{gateway}.json")
            if config["statement_timeout_seconds"]:
                args.append(f"--conn-vars=statement_timeout={config['statement_timeout_seconds']}s")
            command = database_command(docker, [*args, url])
            event(f"{stage}_client_launch", gateway=gateway, workers=workers, command=command)
            streams[gateway] = (path / f"{stage}-{gateway}.log").open("wb")
            processes[gateway] = subprocess.Popen(command, stdout=streams[gateway],
                                                  stderr=subprocess.STDOUT, start_new_session=True)
            offsets[gateway] = 0
        if measuring and config["sample_seconds"]:
            sampler = threading.Thread(target=collect_metrics,
                                       args=(config, docker, path / "metrics.jsonl", metrics_stop, elapsed_start))
            sampler.start()
        while True:
            for gateway, process in processes.items():
                if gateway not in starts:
                    with (path / f"{stage}-{gateway}.log").open("rb") as log:
                        log.seek(offsets[gateway])
                        for line in log:
                            if not line.endswith(b"\n"):
                                break
                            offsets[gateway] += len(line)
                            if STARTED in line:
                                starts[gateway] = event(f"{stage}_started", gateway=gateway)
                                break
                code = process.poll()
                if code not in (None, 0):
                    raise RuntimeError(f"{stage} client {gateway} exited {code}. See {stage}-{gateway}.log")
            now = time.monotonic()
            if len(starts) == len(clients) and origin is None:
                origin = min(starts.values())
            if all(process.poll() == 0 for process in processes.values()):
                break
            if origin is None and now - elapsed_start > 90:
                raise RuntimeError(f"{stage} clients did not start within 90 seconds")
            if origin is not None and now - origin > duration + 30:
                raise RuntimeError(f"{stage} exceeded its completion deadline")
            if fault_active and origin is not None:
                if not attempted_fault and now >= origin + config["fault"]["at_seconds"]:
                    if any(process.poll() is not None for process in processes.values()):
                        raise RuntimeError("A workload client finished before fault injection")
                    attempted_fault = True
                    event("fault_requested")
                    if local_fault:
                        local_fault.change(restore=False)
                        injected = event("fault_observed_injected")
                    else:
                        run_command([*KUBECTL, "create", "-f", "-"], data=manifest)
                        event("fault_created")
                if (local_fault and injected is not None and recovered is None
                        and now >= injected + config["fault"]["duration_seconds"]):
                    event("fault_restore_requested")
                    local_fault.change(restore=True)
                    recovered = event("fault_observed_recovered")
                elif manifests and attempted_fault and recovered is None and now >= next_poll:
                    next_poll = now + 1
                    try:
                        resources = chaos_status(manifests)
                    except (RuntimeError, subprocess.TimeoutExpired) as exc:
                        event("fault_status_error", detail=str(exc))
                    else:
                        with (path / "chaos-status.jsonl").open("a") as file:
                            file.write(json.dumps({"at": timestamp(), "items": resources}) + "\n")
                        if injected is None and all_in_condition(manifests, resources, "AllInjected"):
                            injected = event("fault_observed_injected")
                        if injected is not None and all_in_condition(manifests, resources, "AllRecovered"):
                            recovered = event("fault_observed_recovered")
            time.sleep(0.2)
        if len(starts) != len(clients):
            raise RuntimeError(f"Could not detect the workload start in all {stage} logs")
        if fault_active and (injected is None or recovered is None):
            raise RuntimeError("The experiment did not confirm both fault injection and removal during measurement")
    finally:
        try:
            if local_fault and attempted_fault and recovered is None:
                event("fault_cleanup_requested")
                local_fault.change(restore=True)
                event("fault_cleanup_complete")
            elif manifests and attempted_fault:
                # All names are generated for this run, so a partial create can also be cleaned up.
                event("fault_cleanup_requested")
                run_command([*KUBECTL, "delete", "--ignore-not-found", "--wait=true", "--timeout=30s", "-f", "-"],
                            data=manifest, timeout=35)
                event("fault_cleanup_complete")
        finally:
            for process in processes.values():
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
            for stream in streams.values():
                stream.close()
            metrics_stop.set()
            if sampler:
                sampler.join()


def export_histograms(path, docker, clients):
    errors = []
    for gateway in clients:
        remote = f"/tmp/{path.name}-{gateway}.json"
        output = path / f"histograms-{gateway}.jsonl"
        try:
            command = database_command(docker, ["cat", remote])
            with output.open("w") as file:
                result = subprocess.run(command, text=True, stdout=file, stderr=subprocess.PIPE, timeout=60)
            if result.returncode or not output.stat().st_size:
                raise RuntimeError(result.stderr.strip() or "Histogram output was empty")
            run_command(database_command(docker, ["rm", "-f", remote]))
        except (RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
            errors.append(f"{gateway}: {exc}")
    return errors


def ensure_no_chaos():
    resources = set(run_command([*KUBECTL, "api-resources", "--api-group=chaos-mesh.org", "-o", "name"]).split())
    for kind in ("podchaos", "networkchaos"):
        if f"{kind}.chaos-mesh.org" not in resources:
            continue
        items = json.loads(run_command([*KUBECTL, "get", kind, "-o", "json"]))["items"]
        if items:
            names = ", ".join(item["metadata"]["name"] for item in items)
            raise RuntimeError(f"Remove existing {kind} objects from {LAB} before measuring: {names}")


def prepare_docker_trial(config, docker, path, database="tpcc"):
    docker.start(path)
    live = check_cluster(config, docker)
    load_fresh_dataset(config, docker, path, database)
    return live


def run_case(config, docker, root, repetition, grow, database="tpcc"):
    token = uuid4().hex[:12]
    path = root / (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"-{config['name']}-{token}")
    seed = config["seed"] + repetition - 1
    clients = gateways(config, docker)
    local = isinstance(docker, DockerLab)
    manifests = [] if local else manifest_for(config, token)
    path.mkdir(parents=True, exist_ok=False)
    state = {
        "config": config, "seed": seed, "repetition": repetition,
        "backend": "docker-cluster" if local else ("docker" if docker else "kubernetes"),
        "gateways": clients, "database": database,
        "runner_host": platform.node(), "runner_platform": platform.platform(),
        "status": "running", "started_at": timestamp(),
    }
    if local:
        state["docker_lab"] = docker.token
    write_json(path / "run.json", state)
    print(f"{config['name']} repetition {repetition} → {path}", flush=True)
    starts, events = {}, []
    error = None
    try:
        if not docker:
            ensure_no_chaos()
        live = prepare_docker_trial(config, docker, path, database) if local else check_cluster(config, docker, grow)
        count = dataset_count(docker, database)
        if count != config["warehouses"]:
            raise RuntimeError(f"Expected {config['warehouses']} warehouses, found {count}. Use experiment.py init.")
        for gateway, host in clients.items():
            isolation = config["isolation"].replace("_", " ")
            response = sql(docker, f"BEGIN ISOLATION LEVEL {isolation.upper()}; SHOW transaction_isolation; ROLLBACK", host)
            (path / f"isolation-{gateway}.txt").write_text(response)
            if isolation not in response.splitlines():
                raise RuntimeError(f"Gateway {gateway} did not confirm isolation {isolation}")
        state["cockroach_version"] = run_command(database_command(docker, [CRDB, "version"]))
        state["server_version"] = csv_rows(sql(docker, "SELECT version() AS version"))[0]["version"]
        try:
            state["git_commit"] = run_command(["git", "-C", HERE, "rev-parse", "HEAD"]).strip()
            state["git_dirty"] = bool(run_command(["git", "-C", HERE, "status", "--porcelain"]).strip())
        except (OSError, RuntimeError, subprocess.TimeoutExpired):
            state.setdefault("git_commit", None)
        ready_ranges(config, docker, live, path / "ranges-before.csv", update=True, database=database)
        local_fault = None
        if local and active_fault(config["fault"]):
            local_fault = docker.preparation_fault()
            write_json(path / "fault-plan.json", local_fault.plan())
        if manifests:
            manifest = json.dumps({"apiVersion": "v1", "kind": "List", "items": manifests})
            (path / "chaos.json").write_text(manifest + "\n")
            run_command([*KUBECTL, "create", "--dry-run=server", "-f", "-"], data=manifest)
        snapshot(docker, path, "before")
        if local:
            print(f"Running {config['duration_seconds']}s measurement with {config['workers']} workers"
                  f" after {config['warmup_seconds']}s warm-up", flush=True)
        workload(config, docker, path, clients, seed, [], {}, events, "warmup", database)
        if config["warmup_seconds"]:
            ready_ranges(config, docker, live, path / "ranges-at-measurement.csv", update=False, database=database)
        workload(config, docker, path, clients, seed, manifests, starts, events, "workload", database, local_fault)
        if manifests or local_fault:
            recovered_nodes = check_cluster(config, docker) if local else live_node_ids(config, docker)
            ready_ranges(config, docker, recovered_nodes, path / "ranges-after.csv", update=False, database=database)
    except (Exception, KeyboardInterrupt) as exc:
        error = exc
    finally:
        if starts:
            histogram_errors = export_histograms(path, docker, starts)
            if histogram_errors:
                state["histogram_errors"] = histogram_errors
                if error is None:
                    error = RuntimeError("Could not export all workload histograms")
            snapshot(docker, path, "after")
        event_times = {event["event"]: event["monotonic_s"] for event in events}
        state["clients"] = summarize_run(path, clients, starts, event_times)
        if error is None and len(state["clients"]) != len(clients):
            error = RuntimeError("One or more workload logs have no complete benchmark totals")
        state["status"] = "interrupted" if isinstance(error, KeyboardInterrupt) else ("failed" if error else "complete")
        state["finished_at"] = timestamp()
        if error is not None:
            state["error"] = str(error) or type(error).__name__
        write_json(path / "run.json", state)
    if error is not None:
        raise error
    for client in state["clients"]:
        print(f"  {client['gateway']}: {client['tpmc']} tpmC, {client['ops_s']} ops/s, "
              f"mean {client['mean_ms']} ms, p95 {client['p95_ms']} ms, {client['errors']} errors")


def cli():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for action, description in (
        ("plan", "Validate configuration and print cases without contacting the cluster"),
        ("init", "Initialize a new TPC-C dataset, or check the existing dataset size"),
        ("run", "Run one configuration or a one-variable sweep"),
    ):
        command = commands.add_parser(action, help=description)
        command.add_argument("config", type=Path)
        command.add_argument("--docker", metavar="CONTAINER", help="Use an existing single-node Docker container")
        if action != "init":
            command.add_argument("--sweep", help="A config key to vary, such as workers or fault.latency_ms")
            command.add_argument("--values", help='JSON array of sweep values, for example "[1,5,10]"')
        if action == "run":
            command.add_argument("--grow", action="store_true", help="Allow scaling the StatefulSet up to nodes")
            command.add_argument("--results", type=Path, default=HERE / "results")
    summary = commands.add_parser("report", help="Produce CSVs comparing saved runs")
    summary.add_argument("--results", type=Path, default=HERE / "results")
    return parser.parse_args()


@contextmanager
def lab_lock():
    (HERE / "results").mkdir(exist_ok=True)
    with (HERE / "results" / ".experiment.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("Another experiment or dataset initialization is running from this checkout") from exc
        yield


def main():
    args = cli()
    if args.command == "report":
        report(args.results.resolve())
        return
    configs = read_configs(args)
    if args.command == "plan":
        print(json.dumps([{
            "config": config, "gateways": gateways(config, args.docker),
            "chaos": manifest_for(config, "preview"),
        } for config in configs], indent=2))
        return
    with lab_lock():
        if args.command == "init":
            init_dataset(configs[0], args.docker)
        else:
            for config in configs:
                for repetition in range(1, config["repetitions"] + 1):
                    run_case(config, args.docker, args.results.resolve(), repetition, args.grow)


if __name__ == "__main__":
    def interrupt(_signal, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    try:
        main()
    except KeyboardInterrupt:
        print("Interrupted", file=sys.stderr)
        sys.exit(130)
    except (ValueError, RuntimeError, OSError, subprocess.SubprocessError) as exc:
        print(f"Experiment error: {exc}", file=sys.stderr)
        sys.exit(1)
