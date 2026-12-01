# CockroachDB / TPC-C / Chaos Mesh lab

## Run on one machine with Docker

On Linux with Docker running and Python 3.11 or newer, enter `crdb-project/` and run:

```bash
./bench.sh
```

The script reads [local.toml](local.toml), starts three CockroachDB 24.3.0 containers on a private Docker network, loads one warehouse, and benchmarks eight workers. Each trial uses a fresh cluster and dataset, including repetitions and sweeps. The runner removes the trial containers and database data when it exits and saves the reports under `results/local/`. The first run downloads the CockroachDB image if needed.

| Command | What it does |
|---|---|
| `./bench.sh run my-case.toml` | Runs the case and generates reports. Copy `local.toml` and edit the settings you need. |
| `./bench.sh run cases/local-nine-node.toml` | Runs nine nodes, ten warehouses, eight workers, and RFs 1, 3, 5, and 6. |
| `./bench.sh run cases/local-outage.toml` | Stops and restarts one database node during measurement. |
| `./bench.sh plan my-case.toml` | Prints the effective settings and sweep values offline. |
| `./bench.sh doctor my-case.toml` | Checks Docker and any Linux traffic controls required by the case. |
| `./bench.sh cluster my-case.toml` | Starts and loads a single configuration for inspection. Prints the SQL command to run in another terminal. Ctrl+C removes the temporary cluster. |
| `./bench.sh report` | Rebuilds the combined reports under `results/local/`. Pass a results directory to report on just that directory. |

Set `nodes` and `rf` independently. All database containers and the workload client share the machine's resources. Large configurations are accepted and depend on the host having enough memory, CPU, and disk. Adjust `gomaxprocs`, cache, SQL memory, and optional Docker CPU and memory caps per node in `local.toml`. A zero Docker cap leaves that limit unset. Use `range_min_mib` and `range_max_mib` to set the TPC-C zone thresholds. CockroachDB 24.3 requires a maximum of at least 64 MiB. The runner saves the effective zone and actual range placement.

The same TOML file controls workers, warehouses, timing, repetitions, seed, think time, isolation, SQL gateways, metric sampling, and faults. To run a sweep, add a `[sweep]` table with `field` and `values` or use flags:

```bash
./bench.sh run local.toml --sweep workers --values '[1,5,10,25]'
```

For an outage, set `fault.kind = "failure"` and select the zero-based node ordinals in `fault.targets`. The runner stops those containers, then restarts them with their data. For `latency`, `loss`, and `partition`, the first run builds a small helper that applies Linux traffic controls inside the lab containers. Run `./bench.sh doctor my-case.toml` before those cases. The Docker host kernel needs `sch_netem`, `sch_prio`, and `cls_u32`. On Ubuntu, use `sudo modprobe sch_netem`, `sudo modprobe sch_prio`, and `sudo modprobe cls_u32` if the check reports missing support. The helper changes only lab peer links. An empty latency/loss target list selects all peer links. Partition groups must cover every database node once.

Start with the run's `runs.csv` for **tpmC, operations per second, mean, p95, and p99 transaction latency**, including New Order mean and p95. `comparison.csv` reports the mean and sample standard deviation across repetitions. Each trial folder includes per-transaction and per-second CSVs, raw workload output and histograms, CockroachDB logs, and, when enabled, Raft and resource metrics. For fault cases, `events.json` marks when the fault was applied and removed, and `phases.csv` summarizes New Order throughput for each phase. The benchmark counts all transaction types in operations/sec and counts New Orders in tpmC.

If a process is forcibly killed, use `./bench.sh cleanup LAB_ID` with the Docker lab ID printed by that run. The command deletes the temporary database and network for that ID.

The [project benchmark cases](cases/project-study/README.md) provide an ordered study with controls, run commands, and analysis guidance.

## Run with Minikube

The experiment launcher runs test cases on the dedicated Minikube lab `crdb-lab`. It requires Python 3.11+, Docker, Minikube and kubectl. The database uses insecure SQL for this local lab.

### Drop a case to run it

From `crdb-project/`, run:

```bash
python3 experiment_launcher.py
```

The launcher opens a page in your local browser. Click **Run Quick check** for a short trial, click **Run Worker sweep** to compare worker counts, or drop one or more TOML case files onto the page. The launcher starts or resumes Minikube, prepares the requested dataset, runs the cases in order, and saves downloadable CSVs under `results/launcher/`. The first run takes longer while Kubernetes starts and loads the data. Keep the launcher terminal open while it runs.

If the browser does not open, use the address printed in the terminal. On a VM without a browser, run the same cases directly:

```bash
python3 experiment_launcher.py --run cases/quick-check.toml
python3 experiment_launcher.py --run cases/worker-sweep.toml
```

The launcher defaults to three nodes, RF=3, one warehouse, five workers, and one repetition. A fresh Minikube profile uses up to four CPUs and 4608 MB. Set `CPUS` or `MEMORY_MB` in the terminal if you need to override those resources. Cases that inject faults install Chaos Mesh when needed and require Helm 3 for that installation. Cases can grow the existing cluster. To run at a smaller size, use a separate fresh lab.

To define a new case, copy a preset from `cases/` and edit the settings you want to vary. For example, this file runs three consecutive worker counts with the same two-warehouse dataset:

```toml
name = "workers-two-warehouses"
warehouses = 2
repetitions = 2

[sweep]
field = "workers"
values = [1, 5, 10]
```

Managed datasets use names such as `tpcc_w2_s42` for two warehouses with seed 42. Existing manual `tpcc` data stays available. A new warehouse count or seed gets its own database and a Kubernetes loader Job. If the connection drops during a load, start the same case again to check the same Job. If the Job fails, inspect its saved log before retrying. To retry into a clean database while retaining a partial load for inspection, use a different seed and keep it consistent across comparable cases. Separate datasets consume disk, so reuse a warehouse count and seed across studies when appropriate.

## Run a baseline and worker sweep manually

Install Docker, Minikube and kubectl. The repository's `../install-dependencies.sh` targets Ubuntu and also installs Helm, which is needed for Chaos Mesh.

From `crdb-project/`:

```bash
cp experiment.toml my-experiment.toml
NODES=3 CPUS=4 MEMORY_MB=6144 bash setup.sh
python3 experiment.py init my-experiment.toml
python3 experiment.py plan my-experiment.toml --sweep workers --values '[1,5,10,25,50,100]'
python3 experiment.py run my-experiment.toml --sweep workers --values '[1,5,10,25,50,100]'
python3 experiment.py report
```

Set `nodes` in the TOML to match `NODES`. If you omit `NODES`, setup uses the replica count in `cockroach.yaml`. The sample config requests ten warehouses, two minutes of warm-up, five minutes of measurement, and three repetitions **per case**. Reduce the data size and timings for a trial run. Omit the sweep arguments for a single configuration. `plan` prints the resolved settings and generated fault resources without contacting the cluster. `run` and `report` accept `--results PATH`, which you can use to keep separate studies in separate directories.

`init` creates a dataset when `tpcc` is absent. It checks the warehouse count and table contents when the dataset already exists. Use a fresh lab to change warehouse count or recover from a partial load. The benchmark changes the dataset as it runs. For trials that require equivalent starting data, restore the same starting state externally. Within a sweep, repetitions use the same sequence of workload seeds across cases. Each gateway gets its own seed and shares the total worker budget.

## Configure other experiments

Start each comparison with the same settings and vary one factor. Use a distinct `name` in each study's TOML.

| Question | Configuration or sweep |
|---|---|
| More database nodes | Start with the smallest cluster and run `--sweep nodes --values '[3,5,7,10]' --grow`. Growth is permanent for that lab. Use a fresh cluster for a lower count. Wait for the range distribution to stabilize before recording scaling results. |
| More voting replicas | With at least five nodes, run `--sweep rf --values '[1,3,5]'`. The runner configures the **TPC-C database** zone and checks that all its ranges have the requested live voters and a leaseholder. System ranges retain their own zone settings. |
| Added latency | Set `fault.kind = "latency"` and sweep `fault.latency_ms` over `[0,5,10,25,50,100]`. Leave `targets = []` for all inter-pod links or set `targets = [0]` for links between node 0 and its peers. The configured delay applies to packets in each affected direction. |
| Node failures | Set `fault.kind = "failure"` and sweep `fault.targets` over `[[],[2],[1,2]]` for zero, one, and two failed pods on a three-node cluster. |
| Partitions | With five nodes and RF=5, set `fault.kind = "partition"` and `groups = [[0,1,2],[3,4]]` for a 3+2 split. The runner isolates each pair of groups and starts a separate client at the first pod in each group, or at one explicit gateway in each group. Use the same gateway ordinals and worker count in the healthy control. |
| Packet loss | Set `fault.kind = "loss"` and sweep `fault.loss_percent` over `[0,0.1,1,5,10]`. Target selection works the same way as latency. |
| Isolation | Run `--sweep isolation --values '["serializable","read_committed"]'`. The runner checks the requested transaction isolation at each gateway and passes it to the workload explicitly. |

For fault cases, run `bash install-chaos.sh` first. Set `fault.at_seconds` and `fault.duration_seconds` to fit comfortably within `duration_seconds`, with time left for recovery. For example, use 180 seconds before the fault, 240 seconds of fault duration, and 600 seconds of measurement. To bound SQL statement waits during outages, set `statement_timeout_seconds` to the same positive value in fault runs and their healthy controls. The runner records when it requests the fault, polls the controller for injection and recovery, and deletes the Chaos resources it created, including on ordinary interruption. It stops a sweep when a run fails. Inspect any reported cleanup error and the saved manifest before continuing. After an interrupted exec connection, confirm its workload has stopped before starting another trial.

Gateway ordinals are zero-based. Explicit gateways pin clients to individual pods. With `gateways = []` the regular workload uses the shared SQL service, except partition runs, which use one direct gateway per group. Keep gateway routing and worker assignment consistent across comparable runs.

## Read the results

Each run gets a unique directory. `run.json` records the resolved settings, version, seed, status, and whole-run figures. See `workload-*.log` and `histograms-*.jsonl` for the raw workload output. `transactions.csv` contains per-type totals and latency percentiles. `intervals.csv` contains per-type, per-gateway one-second samples for plotting. `ranges-before.csv` records the replica and leaseholder placement.

For fault cases, use `events.json` and `chaos-status.jsonl` to check the controller history. Interval labels use controller observations, which can lag the underlying network or pod change. `phases.csv` estimates throughput, success rate, and throughput change from full intervals in each phase. Recovery time is the time from observed restoration to the third consecutive sample at or above 90% of baseline throughput. A blank value means that criterion was unobserved. Interval throughput comes from rounded workload output. Use the whole-run totals for exact completed operation counts.

Set `sample_seconds` to configure periodic CockroachDB metric sampling, or use zero to disable it. `metrics.csv` contains tracked range, replica, Raft, contention and resource metrics. `metrics.jsonl` includes scrape failures. Some counters are host-wide, and Kubernetes pod CPU/memory snapshots require the metrics API. The metrics and client logs have different scopes. For example, workload errors are client-visible and contention or restart counters can include activity from other SQL sessions.

To see Raft traffic spikes, set `sample_seconds = 5` near the top of the case file. In each trial's `metrics.csv`, filter to `raft_sent_bytes` and plot `rate_per_second` against `elapsed_s`, grouping by pod and store. To estimate cluster-wide traffic, sum the send rates across stores in the same time window. `raft_rcvd_bytes` gives the receive-side view. Plot `raft_rcvd_app` for AppendEntries message rates or `raft_rcvd_vote` and `raft_rcvd_prevote` for election activity. Raft message bytes exclude snapshots, so use `range_snapshots_sent_bytes` or `range_snapshots_recovery_sent_bytes` to identify snapshot catch-up traffic. These counters cover all ranges on each store. Rates average activity over each scrape interval and are blank across missing samples or observed counter resets.

After a sweep, `report` writes:

- `runs.csv` for individual trials, status and whole-run metrics.
- `comparison.csv` for mean and sample standard deviation across completed repetitions with identical settings, separately by gateway.
- `phase-comparison.csv` for baseline, fault and recovery estimates by run and gateway.

For a worker sweep, plot mean tpmC and p95 latency against `workers`. For a partition, compare phase throughput and success rates for each gateway against its healthy control. tpmC tracks New Order transactions per minute. `ops_s` covers all transaction types. With `wait = false`, this is a TPC-C-derived stress workload. Nodes share one VM, so pod count measures logical cluster scaling under a fixed hardware budget. The runner captures controller status for network rules. Measuring realized wire delay or loss is a separate check.

## Single-node Docker smoke test

Use this path to check configuration, SQL, workload logging, and reports on a system that cannot run Minikube. Start a dedicated container:

```bash
docker run -d --name crdb-smoke cockroachdb/cockroach:v24.3.0 start-single-node --insecure \
  --store=type=mem,size=2GiB --cache=128MiB --max-sql-memory=512MiB
cp experiment.toml smoke.toml
```

In `smoke.toml`, set `nodes = 1`, `rf = 1`, `warehouses = 1`, `workers = 2`, `warmup_seconds = 0`, `duration_seconds = 10`, `repetitions = 1`, and keep `fault.kind = "none"`. Once the node is listening, run:

```bash
python3 experiment.py init smoke.toml --docker crdb-smoke
python3 experiment.py run smoke.toml --docker crdb-smoke --results results/smoke
python3 experiment.py report --results results/smoke
docker rm -f crdb-smoke
```

## Lab maintenance and manual commands

- Stop with `minikube stop -p crdb-lab`. Resume with `minikube start -p crdb-lab` and check pod health.
- Inspect pods with `kubectl --context crdb-lab -n crdb-lab get pods`. Inspect database logs with `kubectl --context crdb-lab -n crdb-lab logs cockroachdb-0`.
- The manual `benchmark.sh` and `faults/` examples remain available. The legacy `benchmark.sh init` drops and recreates the TPC-C database, so use `experiment.py init` for routine initialization.
- To reset the lab, `minikube delete -p crdb-lab` destroys cluster storage. Run it only when you want a fresh cluster. Local results remain on disk.
