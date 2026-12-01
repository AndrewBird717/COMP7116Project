# Project benchmark cases

Run these from `crdb-project/` on a Linux machine with Docker running. Start with the quorum test and the healthy replication sweep. They give you two results to connect to Raft and the CockroachDB paper. Add delay and partitions if the host passes the network check. Test 07 is the follow-up to the RF=5 versus RF=6 availability model.

```bash
./bench.sh run cases/project-study/01-node-failures.toml --results results/study
./bench.sh run cases/project-study/02-replication.toml --results results/study
```

The eight cases define 24 conditions. Each condition runs once by default. The runner starts and loads a fresh cluster for every trial, so total time includes setup and data loading. Copy the cases you select for final results, set `repetitions = 3`, and preserve the same controls across conditions. The runner uses the same sequence of seeds across sweep values. Keep the interpretation specific to the shared host.

| Case | What changes | What to plot or compare |
|---|---|---|
| `01-node-failures.toml` | 0, 1, and 2 nodes stopped on three nodes at RF=3 | New Order tpmC before, during, and after the outage. The workload stays on node 0 for all three conditions. Check when writes resume and whether a Raft or snapshot traffic burst follows restart. |
| `02-replication.toml` | RF 1, 3, 5, and 6 on nine healthy nodes | tpmC and mean or p95 New Order latency versus RF. Check that the ranges have the requested voter count before each run. |
| `03-network-delay.toml` | 0, 25, 50, and 100 ms one-way delay on every link between database nodes | Compare New Order tpmC and p95 in the injection window with the same elapsed window in the zero-delay control. |
| `04-partition.toml` | Healthy cluster versus a 2+1 partition at RF=3 | Plot New Order tpmC and errors separately from gateways 0 and 2. This isolates what clients on each side can observe. |
| `05-dataset-size.toml` | 2 versus 10 warehouses at the same load on three nodes | New Order mean/p95 latency and tpmC alongside disk usage and contention. The comparison can show whether spreading work across more warehouses helps under your memory budget. |
| `06-cluster-size.toml` | 3, 5, and 9 database nodes at RF=3 | tpmC and p95 at fixed workers, data, and host. Discuss the cost of changing topology within the same hardware budget. |
| `07-rf5-vs-rf6-outage.toml` | RF 5 versus 6 with the same three of nine nodes stopped | Estimate which ranges lose write quorum from actual voter placement. Compare that with observed New Order tpmC for each run. Both RFs tolerate any two voter losses per range. The third depends on placement. |
| `08-worker-pressure.toml` | 1, 8, 16, and 32 workers at RF=3 | Identify where throughput levels off and p95 latency or retries rise. Compare `orderStatus` and `stockLevel` with `newOrder` and `payment` in `transactions.csv` to explore read/write behavior within the same transaction mix. |

Pass any filename in the table to `./bench.sh run cases/project-study/FILE.toml --results results/study`. If nine nodes are too costly on your machine, try the healthy RF=1 versus RF=3 comparison on three nodes.

```bash
./bench.sh run cases/project-study/06-cluster-size.toml --sweep rf --values '[1,3]' --results results/study
```

The delay and partition cases require Linux traffic control support. Check it before these runs. You can use the zero-delay case as a healthy control if the kernel can't apply the delay.

```bash
./bench.sh doctor cases/project-study/03-network-delay.toml
./bench.sh run cases/project-study/03-network-delay.toml --results results/study
./bench.sh run cases/project-study/04-partition.toml --results results/study
```

## Use the results

- Use `./bench.sh report results/study` to combine your run directories. In `comparison.csv`, report the mean and sample standard deviation from completed repetitions. Show individual trial values from `runs.csv` when discussing outliers.
- For outages and partitions, use `estimated_new_order_tpmc` from `phase-comparison.csv` and `estimated_tpmc` from `intervals.csv`. Use `events.json` to align phase boundaries. For healthy controls, use the same elapsed window as the affected interval. The recovery statistic in `phases.csv` uses overall ops/s relative to the trial's own baseline.
- For a quorum prediction, use `ranges-at-measurement.csv` and map the failed container ordinals to CockroachDB IDs in `before-node-status.txt`. Count a range as writable when more than half of its recorded voters survive. For partitions, do the calculation separately for each group. Use observed throughput and errors to discuss application behavior.
- For Raft, filter `metrics.csv` to `raft_sent_bytes` and plot `rate_per_second` over elapsed time. Use `range_snapshots_recovery_sent_bytes` separately for recovery snapshot traffic. Each series is scoped to a store and byte rates summarize a scrape interval.
- Keep the healthy RF comparison and the outage comparison distinct in your figures. For each reported result, record the actual warehouse count and duration from `run.json`. Show modeled values with their modeling assumptions.
