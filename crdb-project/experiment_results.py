"""Parse CockroachDB v24.3 text output and export experiment CSVs."""

import csv
import json
import math
import statistics
from collections import defaultdict

RAFT_TRAFFIC_COUNTERS = {
    "raft_sent_bytes", "raft_rcvd_bytes",
    "raft_rcvd_app", "raft_rcvd_appresp", "raft_rcvd_vote", "raft_rcvd_voteresp",
    "raft_rcvd_prevote", "raft_rcvd_prevoteresp", "raft_rcvd_heartbeat", "raft_rcvd_heartbeatresp",
    "range_snapshots_sent_bytes", "range_snapshots_rcvd_bytes",
    "range_snapshots_recovery_sent_bytes", "range_snapshots_recovery_rcvd_bytes",
}

INTERVAL_COLUMNS = [
    "gateway", "elapsed_s", "transaction", "cumulative_errors",
    "inst_ops_s", "cumulative_ops_s", "p50_ms", "p95_ms", "p99_ms", "max_ms",
]
TOTAL_COLUMNS = [
    "gateway", "transaction", "elapsed_s", "errors", "operations", "ops_s",
    "mean_ms", "p50_ms", "p95_ms", "p99_ms", "max_ms",
]


def write_csv(path, rows, fields):
    with path.open("w", newline="") as file:
        writer = csv.DictWriter(file, fields)
        writer.writeheader()
        writer.writerows(rows)


def parse_workload(path, gateway):
    intervals, totals = [], []
    result = {}
    section = None
    for line in path.read_text(errors="replace").splitlines():
        if line.startswith("_elapsed"):
            if "ops/sec(inst)" in line:
                section = "interval"
            elif "ops(total)" in line:
                section = "result" if "__result" in line else "total"
            elif "tpmC" in line:
                section = "tpcc"
            continue
        parts = line.split()
        if not parts or not parts[0].endswith("s"):
            continue
        try:
            elapsed = float(parts[0][:-1])
            if section == "interval" and len(parts) == 9:
                errors, inst, cum, p50, p95, p99, maximum = parts[1:8]
                intervals.append(dict(zip(INTERVAL_COLUMNS, [
                    gateway, elapsed, parts[8], int(errors), float(inst), float(cum),
                    float(p50), float(p95), float(p99), float(maximum),
                ])))
            elif section in {"total", "result"} and len(parts) == (10 if section == "total" else 9):
                totals.append(dict(zip(TOTAL_COLUMNS, [
                    gateway, parts[9] if section == "total" else "all", elapsed,
                    int(parts[1]), int(parts[2]), *map(float, parts[3:9]),
                ])))
            elif section == "tpcc" and len(parts) == 9:
                result = {"tpmc": float(parts[1]), "efficiency_pct": float(parts[2].rstrip("%"))}
        except ValueError:
            continue
    return intervals, totals, result


def phase_for(begin, end, events):
    requested = events.get("fault_requested")
    injected = events.get("fault_observed_injected")
    recovered = events.get("fault_observed_recovered")
    if requested is None or end <= requested:
        return "baseline"
    if recovered is not None and begin >= recovered:
        return "recovery"
    if injected is not None and begin >= injected and (recovered is None or end <= recovered):
        return "fault"
    return "transition"


def phase_metrics(intervals, starts, events):
    # Phase estimates use complete display intervals. Error counters are shared
    # across transaction rows, so take one counter per tick before differencing.
    ticks = defaultdict(list)
    for row in intervals:
        ticks[(row["gateway"], row["elapsed_s"])].append(row)
    previous = defaultdict(lambda: (0, 0))
    phases = defaultdict(lambda: [0.0, 0, 0.0, 0.0])
    recovery_ticks = defaultdict(list)
    for (gateway, elapsed), rows in sorted(ticks.items()):
        before, errors_before = previous[gateway]
        errors = max(row["cumulative_errors"] for row in rows)
        previous[gateway] = elapsed, errors
        start = starts.get(gateway)
        if start is None or elapsed <= before:
            continue
        begin, end = start + before, start + elapsed
        phase = phase_for(begin, end, events)
        for row in rows:
            row["phase"] = phase
            if row["transaction"] == "newOrder":
                row["estimated_tpmc"] = round(row["inst_ops_s"] * 60, 2)
        if phase == "transition":
            continue
        seconds = elapsed - before
        tps = sum(row["inst_ops_s"] for row in rows)
        phase_total = phases[(gateway, phase)]
        phase_total[0] += tps * seconds
        phase_total[1] += max(0, errors - errors_before)
        phase_total[2] += seconds
        phase_total[3] += sum(row["inst_ops_s"] for row in rows if row["transaction"] == "newOrder") * seconds
        if phase == "recovery":
            recovery_ticks[gateway].append((end, tps))
    rows = []
    for (gateway, phase), (operations, errors, seconds, new_orders) in phases.items():
        baseline = phases.get((gateway, "baseline"))
        baseline_tps = baseline[0] / baseline[2] if baseline else 0
        tps = operations / seconds
        recovery_s = None
        if phase == "recovery" and baseline_tps:
            consecutive = 0
            for end, tick_tps in recovery_ticks[gateway]:
                consecutive = consecutive + 1 if tick_tps >= 0.9 * baseline_tps else 0
                if consecutive == 3:
                    recovery_s = round(end - events["fault_observed_recovered"], 2)
                    break
        rows.append({
            "gateway": gateway,
            "phase": phase,
            "sampled_s": round(seconds, 2),
            "estimated_operations": round(operations, 1),
            "errors": errors,
            "estimated_ops_s": round(tps, 2),
            "estimated_new_order_tpmc": round(new_orders * 60 / seconds, 2),
            "estimated_success_pct": round(100 * operations / (operations + errors), 2)
            if operations + errors else None,
            "change_vs_baseline_pct": round(100 * (tps / baseline_tps - 1), 2) if baseline_tps else None,
            "seconds_to_90pct_baseline": recovery_s,
        })
    return rows


PHASE_COLUMNS = [
    "gateway", "phase", "sampled_s", "estimated_operations", "errors", "estimated_ops_s", "estimated_new_order_tpmc",
    "estimated_success_pct", "change_vs_baseline_pct", "seconds_to_90pct_baseline",
]


def export_metrics(path, start, events):
    def rows():
        previous = {}
        with (path / "metrics.jsonl").open() as file:
            for line in file:
                sample = json.loads(line)
                now = sample["monotonic_s"]
                pod = sample["pod"]
                before, counters = previous.get(pod, (now, {}))
                captured = {}
                for metric in sample["metrics"]:
                    name_labels, value = metric.rsplit(None, 1)
                    name, _, labels = name_labels.partition("{")
                    rate = None
                    if name in RAFT_TRAFFIC_COUNTERS and math.isfinite(count := float(value)):
                        captured[name_labels] = count
                        prior = counters.get(name_labels)
                        if prior is not None and count >= prior and now > before:
                            rate = round((count - prior) / (now - before), 3)
                    yield {
                        "at": sample["at"], "elapsed_s": round(now - start, 3),
                        "phase": phase_for(now, now, events) if now >= start else "startup",
                        "pod": pod, "metric": name, "labels": labels.rstrip("}"), "value": value,
                        "rate_per_second": rate,
                    }
                previous[pod] = (now, captured)

    write_csv(path / "metrics.csv", rows(),
              ["at", "elapsed_s", "phase", "pod", "metric", "labels", "value", "rate_per_second"])


def summarize_run(path, gateways, starts, events):
    intervals, totals, summaries = [], [], []
    for gateway in gateways:
        log = path / f"workload-{gateway}.log"
        if not log.exists():
            continue
        ticks, transactions, tpcc = parse_workload(log, gateway)
        intervals.extend(ticks)
        totals.extend(transactions)
        aggregate = next((row for row in transactions if row["transaction"] == "all"), None)
        new_order = next((row for row in transactions if row["transaction"] == "newOrder"), None)
        if tpcc and aggregate:
            summaries.append({
                "gateway": gateway, **tpcc,
                **{key: aggregate[key] for key in ("operations", "errors", "ops_s", "mean_ms", "p95_ms", "p99_ms")},
                "new_order_mean_ms": new_order["mean_ms"] if new_order else None,
                "new_order_p95_ms": new_order["p95_ms"] if new_order else None,
            })
    phases = phase_metrics(intervals, starts, events)
    write_csv(path / "intervals.csv", intervals, [*INTERVAL_COLUMNS, "phase", "estimated_tpmc"])
    write_csv(path / "transactions.csv", totals, TOTAL_COLUMNS)
    write_csv(path / "phases.csv", phases, PHASE_COLUMNS)
    if starts and (path / "metrics.jsonl").exists():
        export_metrics(path, min(starts.values()), events)
    return summaries


def report(root):
    paths = sorted(root.rglob("run.json"))
    if not paths:
        raise ValueError(f"No runs found under {root}")
    rows, phase_rows, groups, configs = [], [], defaultdict(list), {}
    metrics = ("tpmc", "ops_s", "errors", "mean_ms", "p95_ms", "p99_ms", "new_order_mean_ms", "new_order_p95_ms")
    for path in paths:
        run = json.loads(path.read_text())
        config = run["config"].copy()
        config.pop("repetitions")
        config["backend"] = run["backend"]
        config["database"] = run.get("database", "tpcc")
        key = json.dumps(config, sort_keys=True)
        run_id = str(path.parent.relative_to(root))
        controls = {
            "experiment": config["name"],
            **{name: config[name] for name in ("backend", "database", "nodes", "rf", "workers", "warehouses", "isolation")},
            "fault": config["fault"]["kind"], "fault_settings": json.dumps(config["fault"], sort_keys=True),
            "settings": key,
        }
        configs[key] = controls
        summaries = {row["gateway"]: row for row in run.get("clients", [])}
        for gateway in run["gateways"]:
            summary = summaries.get(gateway, {})
            rows.append({
                "run": run_id, **controls, "gateway": gateway, "status": run["status"],
                "repetition": run["repetition"], "seed": run["seed"],
                "failure": run.get("error"), **summary,
            })
            groups[(key, gateway)].append((run["status"], summary))
        phase_path = path.with_name("phases.csv")
        if phase_path.exists():
            with phase_path.open(newline="") as file:
                phase_rows.extend(
                    {"run": run_id, **controls, "status": run["status"], **row}
                    for row in csv.DictReader(file)
                )

    comparisons = []
    for (key, gateway), entries in sorted(groups.items()):
        completed = [row for status, row in entries if status == "complete"]
        counts = {"completed": len(completed), "other": len(entries) - len(completed)}
        comparison = {**configs[key], "gateway": gateway, **counts}
        for name in metrics:
            values = [row[name] for row in completed if row.get(name) is not None]
            comparison[f"{name}_mean"] = round(statistics.mean(values), 3) if values else None
            comparison[f"{name}_sd"] = round(statistics.stdev(values), 3) if len(values) > 1 else None
        comparisons.append(comparison)
    control_fields = list(next(iter(configs.values())))
    write_csv(root / "runs.csv", rows, [
        "run", *control_fields, "gateway", "status", "repetition", "seed", "failure", *metrics,
        "efficiency_pct", "operations",
    ])
    write_csv(root / "comparison.csv", comparisons, [
        *control_fields, "gateway", "completed", "other",
        *(f"{name}_{stat}" for name in metrics for stat in ("mean", "sd")),
    ])
    write_csv(root / "phase-comparison.csv", phase_rows, [
        "run", *control_fields, "status", *PHASE_COLUMNS,
    ])
    print(f"Summarized {len(paths)} runs in {root / 'comparison.csv'}, runs.csv, and phase-comparison.csv")
