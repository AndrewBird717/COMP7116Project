"""Disposable single-host CockroachDB clusters and scoped Docker faults."""

import ipaddress
import json
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

from lab_commands import CRDB, SERVICE, run_command

IMAGE = "cockroachdb/cockroach:v24.3.0"
NETEM_IMAGE = "comp7116-netem:bookworm-v1"
LABEL = "edu.comp7116.benchmark"
NETEM_DOCKERFILE = """FROM debian:bookworm-slim
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends iproute2 \\
    && rm -rf /var/lib/apt/lists/*
"""


def docker(*args, timeout=30, data=None):
    return run_command(["docker", *args], timeout=timeout, data=data)


def docker_info():
    return json.loads(docker("info", "--format",
                             '{"NCPU":{{.NCPU}},"MemTotal":{{.MemTotal}},'
                             '"CgroupDriver":{{json .CgroupDriver}},"ServerVersion":{{json .ServerVersion}}}'))


def check_resources(config, info):
    if (config["node_cpus"] or config["node_memory_mib"]) and info["CgroupDriver"] == "none":
        raise RuntimeError(
            "This Docker daemon has no cgroup driver for CPU or memory limits. "
            "Set node_cpus and node_memory_mib to 0, or use Docker with cgroups enabled."
        )


def ensure_images(network_faults):
    if not docker("image", "ls", "--quiet", IMAGE).strip():
        print(f"Pulling {IMAGE}", flush=True)
        docker("pull", IMAGE, timeout=600)
    if network_faults:
        if not docker("image", "ls", "--quiet", NETEM_IMAGE).strip():
            print("Building the network fault helper", flush=True)
            docker("build", "--tag", NETEM_IMAGE, "-", data=NETEM_DOCKERFILE, timeout=600)
        check_netem()


def netem_rules(effect, destinations):
    # The first band carries normal traffic. Only selected peer destinations use netem.
    priomap = "0 " * 15 + "0"
    lines = [
        f"qdisc add dev eth0 root handle 1: prio bands 2 priomap {priomap}",
        f"qdisc add dev eth0 parent 1:2 handle 10: netem {effect}",
        *(f"filter add dev eth0 protocol ip parent 1: prio 1 u32 match ip dst {ip}/32 flowid 1:2"
          for ip in destinations),
    ]
    return "\n".join(lines) + "\n"


def check_netem():
    rules = netem_rules("delay 1ms", ["192.0.2.1"]) + "qdisc del dev eth0 root\n"
    try:
        docker("run", "--rm", "-i", "--cap-drop", "ALL", "--cap-add", "NET_ADMIN",
               NETEM_IMAGE, "tc", "-batch", "-", data=rules)
    except (RuntimeError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError(
            "Network faults need Docker NET_ADMIN and Linux netem, prio and u32 support. "
            "On Ubuntu, load the matching kernel modules with "
            "'sudo modprobe sch_netem', 'sudo modprobe sch_prio' and 'sudo modprobe cls_u32', "
            f"then rerun the check. Probe failed: {exc}"
        ) from exc


def cleanup(token):
    if not re.fullmatch(r"[0-9a-f]{12}", token):
        raise ValueError("Use the 12-character Docker lab ID printed by the runner.")
    label = f"label={LABEL}={token}"
    containers = docker("ps", "-aq", "--filter", label).split()
    if containers:
        docker("rm", "--force", "--volumes", *containers, timeout=90)
    networks = docker("network", "ls", "--quiet", "--filter", label).split()
    if networks:
        docker("network", "rm", *networks)


class DockerLab:
    def __init__(self, config):
        self.config = config
        self.token = uuid4().hex[:12]
        self.name = f"crdb-bench-{self.token}"
        self.label = f"{LABEL}={self.token}"
        self.path = None

    def container(self, alias):
        return f"{self.name}-{alias}"

    def command(self, pod, args):
        return ["docker", "exec", self.container(pod), *args]

    def start(self, path):
        self.path = path
        config = self.config
        print(f"Starting {config['nodes']} CockroachDB nodes in Docker lab {self.token}", flush=True)
        docker("network", "create", "--internal", "--label", self.label, self.name)
        docker("run", "--detach", "--name", self.container("workload"), "--label", self.label,
               "--network", self.name, "--entrypoint", "sleep", IMAGE, "infinity", timeout=120)
        limits = []
        if config["node_cpus"]:
            limits.extend(["--cpus", str(config["node_cpus"])])
        if config["node_memory_mib"]:
            limits.extend(["--memory", f"{config['node_memory_mib']}m"])
        seeds = ",".join(f"cockroachdb-{i}:26257" for i in range(min(config["nodes"], 3)))
        for i in range(config["nodes"]):
            alias = f"cockroachdb-{i}"
            docker(
                "run", "--detach", "--name", self.container(alias), "--label", self.label, "--network", self.name,
                "--network-alias", alias, "--network-alias", SERVICE,
                "--env", f"GOMAXPROCS={config['gomaxprocs']}", *limits, IMAGE, "start", f"--join={seeds}", "--insecure",
                "--listen-addr=0.0.0.0:26257", f"--advertise-addr={alias}:26257",
                "--http-addr=0.0.0.0:8080", "--store=/cockroach/data",
                f"--cache={config['cache_mib']}MiB", f"--max-sql-memory={config['sql_memory_mib']}MiB",
                timeout=120,
            )
        self.initialize_cluster()

    def check_running(self):
        nodes = [self.container(f"cockroachdb-{i}") for i in range(self.config["nodes"])]
        status = docker("inspect", "--format", "{{.Name}} {{.State.Status}} {{.State.ExitCode}}", *nodes)
        for line in status.splitlines():
            name, state, code = line.split()
            if state != "running":
                raise RuntimeError(f"{name.lstrip('/')} is {state} (exit code {code}). See {self.path} for node logs.")

    def initialize_cluster(self):
        deadline = time.monotonic() + self.config["startup_timeout_seconds"]
        init = self.command("cockroachdb-0", [CRDB, "init", "--insecure", "--host=localhost:26257"])
        error = ""
        while time.monotonic() < deadline:
            try:
                run_command(init, timeout=8)
                return
            except (RuntimeError, subprocess.TimeoutExpired) as exc:
                if "already initialized" in str(exc).lower():
                    return
                error = str(exc)
                self.check_running()
            time.sleep(1)
        raise RuntimeError(f"CockroachDB did not initialize. See the node logs in {self.path}. {error}")

    def preparation_fault(self):
        fault = self.config["fault"]
        if fault["kind"] == "failure":
            return DockerFault(self, {i: [] for i in fault["targets"]})
        peers = fault_peers(self.config)
        network = json.loads(docker("network", "inspect", self.name))[0]
        addresses = {
            item["Name"]: str(ipaddress.IPv4Interface(item["IPv4Address"]).ip)
            for item in network["Containers"].values()
        }
        for source in peers:
            docker(
                "run", "--detach", "--name", self.container(f"netem-{source}"), "--label", self.label,
                "--network", f"container:{self.container(f'cockroachdb-{source}')}",
                "--cap-drop", "ALL", "--cap-add", "NET_ADMIN", NETEM_IMAGE, "sleep", "infinity", timeout=120,
            )
        return DockerFault(self, {
            source: [addresses[self.container(f"cockroachdb-{i}")] for i in targets]
            for source, targets in peers.items()
        })

    def stats_commands(self):
        node_names = [self.container(f"cockroachdb-{i}") for i in range(self.config["nodes"])]
        return {
            "container-resources": ["docker", "stats", "--no-stream", "--format", "{{json .}}",
                                    *node_names, self.container("workload")],
            "docker-host": ["docker", "info", "--format", "{{.NCPU}} CPUs, {{.MemTotal}} bytes RAM"],
            "container-images": ["docker", "inspect", "--format", "{{.Name}} {{.Image}}", *node_names],
        }

    def save_logs(self):
        names = docker("ps", "-a", "--filter", f"label={self.label}", "--format", "{{.Names}}").splitlines()
        for name in names:
            alias = name.removeprefix(f"{self.name}-")
            if alias.startswith("cockroachdb-"):
                with (self.path / f"{alias}.log").open("w") as output:
                    subprocess.run(["docker", "logs", "--timestamps", name], stdout=output,
                                   stderr=subprocess.STDOUT, timeout=15, check=True)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, _traceback):
        if self.path is None:
            return
        try:
            self.save_logs()
        except (RuntimeError, OSError, subprocess.SubprocessError) as log_error:
            print(f"Could not save all Docker node logs: {log_error}", file=sys.stderr)
        finally:
            try:
                cleanup(self.token)
            except (RuntimeError, OSError, subprocess.SubprocessError) as cleanup_error:
                message = f"Docker lab {self.token} cleanup failed. Use './bench.sh cleanup {self.token}'. {cleanup_error}"
                if exc is None:
                    raise RuntimeError(message) from cleanup_error
                print(message, file=sys.stderr)


def fault_peers(config):
    fault = config["fault"]
    members = range(config["nodes"])
    if fault["kind"] == "partition":
        group_of = {node: index for index, group in enumerate(fault["groups"]) for node in group}
        return {i: [j for j in members if group_of[i] != group_of[j]] for i in members}
    targets = set(fault["targets"])
    return {i: [j for j in members if j != i and (not targets or (i in targets) != (j in targets))]
            for i in members}


class DockerFault:
    def __init__(self, lab, peers):
        self.lab = lab
        self.peers = peers
        self.config = lab.config["fault"]

    def plan(self):
        return {"fault": self.config, "docker_lab": self.lab.token, "destination_ips_by_node": self.peers}

    def execute(self, node, *, restore):
        if self.config["kind"] == "failure":
            name = self.lab.container(f"cockroachdb-{node}")
            if restore:
                docker("start", name, timeout=45)
            else:
                docker("stop", "--time", "0", name, timeout=45)
            return
        helper = self.lab.container(f"netem-{node}")
        if restore:
            rules = json.loads(docker("exec", helper, "tc", "-j", "qdisc", "show", "dev", "eth0"))
            if any(rule["kind"] == "prio" and rule["handle"] == "1:" and rule.get("root") for rule in rules):
                docker("exec", helper, "tc", "qdisc", "del", "dev", "eth0", "root")
            return
        kind = self.config["kind"]
        if kind == "latency":
            effect = f"delay {self.config['latency_ms']}ms"
        else:
            loss = 100 if kind == "partition" else self.config["loss_percent"]
            effect = f"loss {loss}%"
        docker("exec", "-i", helper, "tc", "-batch", "-", data=netem_rules(effect, self.peers[node]))

    def change(self, *, restore):
        errors = []
        with ThreadPoolExecutor(max_workers=min(len(self.peers), 8)) as pool:
            tasks = {node: pool.submit(self.execute, node, restore=restore) for node in self.peers}
            for node, task in tasks.items():
                try:
                    task.result()
                except Exception as exc:
                    errors.append(f"node {node}: {exc}")
        if errors:
            raise RuntimeError("; ".join(errors))
