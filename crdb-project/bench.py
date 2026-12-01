#!/usr/bin/env python3
"""Start fresh Docker clusters and run TPC-C benchmarks on one machine."""

import argparse
import json
import shlex
import signal
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from docker_lab import DockerLab, check_resources, cleanup, docker_info, ensure_images
from experiment import (
    HERE, active_fault, dataset_count, lab_lock, prepare_docker_trial, read_configs, ready_ranges,
    run_case, snapshot, write_json,
)
from experiment_results import report
from lab_commands import CRDB

DEFAULT_CASE = HERE / "local.toml"
DEFAULT_RESULTS = HERE / "results" / "local"


def cli():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action")
    for action, description in (
        ("run", "Start, load, measure and save reports. A fresh cluster is used for every trial."),
        ("cluster", "Start a fresh cluster and load the dataset. Ctrl+C ends the session."),
        ("plan", "Validate a TOML case and print the resolved settings."),
        ("doctor", "Check Docker and the support needed by the selected case."),
    ):
        command = commands.add_parser(action, help=description, description=description)
        command.add_argument("config", type=Path, nargs="?", default=DEFAULT_CASE, metavar="CASE.toml")
        if action in {"run", "cluster"}:
            command.add_argument("--results", type=Path, default=DEFAULT_RESULTS, metavar="DIRECTORY",
                                 help="Parent directory for the timestamped output (default: results/local)")
        if action in {"run", "plan"}:
            command.add_argument("--sweep", help="One key to vary")
            command.add_argument("--values", help="A JSON array of sweep values")
    results = commands.add_parser("report", help="Regenerate CSV summaries for a results directory.")
    results.add_argument("results", type=Path, nargs="?", default=DEFAULT_RESULTS, metavar="DIRECTORY")
    remove = commands.add_parser("cleanup", help="Remove containers and temporary data for an interrupted lab.")
    remove.add_argument("lab_id", metavar="LAB_ID", help="The ID printed by the interrupted run")
    args = parser.parse_args(sys.argv[1:] or ["run"])
    args.command = "local"
    args.docker = None
    return args


def preflight(configs, *, faults=True):
    info = docker_info()
    for config in configs:
        check_resources(config, info)
    network_faults = faults and any(
        active_fault(case["fault"]) and case["fault"]["kind"] != "failure" for case in configs
    )
    ensure_images(network_faults)
    print(f"Docker {info['ServerVersion']} · {info['NCPU']} CPUs · {info['MemTotal'] / 2**30:.1f} GiB",
          flush=True)


def output_directory(parent, source, configs):
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    root = parent.resolve() / f"{timestamp}-{configs[0]['name']}-{uuid4().hex[:8]}"
    root.mkdir(parents=True)
    (root / "case.toml").write_text(source)
    write_json(root / "resolved-cases.json", configs)
    print(f"Results: {root}", flush=True)
    return root


def hold_cluster(config, root):
    with DockerLab(config) as lab:
        live = prepare_docker_trial(config, lab, root)
        if dataset_count(lab) != config["warehouses"]:
            raise RuntimeError("TPC-C warehouse count verification failed")
        ready_ranges(config, lab, live, root / "ranges-before.csv", update=False)
        snapshot(lab, root, "before")
        sql_command = ["docker", "exec", "-it", lab.container("workload"), CRDB, "sql",
                       "--insecure", "--host=cockroachdb-0:26257", "--database=tpcc"]
        print(f"Cluster {lab.token} is ready. In another terminal:\n  {shlex.join(sql_command)}\n"
              "Press Ctrl+C here to remove this temporary cluster.", flush=True)
        while True:
            signal.pause()


def main():
    args = cli()
    if args.action == "report":
        report(args.results.resolve())
        return
    if args.action == "cleanup":
        with lab_lock():
            cleanup(args.lab_id)
        print(f"Removed any Docker resources belonging to lab {args.lab_id}")
        return
    source = args.config.read_text()
    configs = read_configs(args, source)
    if args.action == "plan":
        print(json.dumps(configs, indent=2))
        return
    if args.action == "cluster" and len(configs) != 1:
        raise ValueError("Use one configuration for 'cluster'. Use 'run' for sweeps.")
    if args.action == "doctor":
        preflight(configs)
        print("The selected case passed the Docker prerequisites check.")
        return
    with lab_lock():
        root = output_directory(args.results, source, configs)
        preflight(configs, faults=args.action == "run")
        if args.action == "cluster":
            hold_cluster(configs[0], root)
        else:
            try:
                for config in configs:
                    for repetition in range(1, config["repetitions"] + 1):
                        with DockerLab(config) as lab:
                            run_case(config, lab, root, repetition, grow=False)
            finally:
                if any(root.glob("*/run.json")):
                    report(root)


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
        print(f"Benchmark error: {exc}", file=sys.stderr)
        sys.exit(1)
