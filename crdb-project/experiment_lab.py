"""Prepare the local Kubernetes lab and keep dataset loads independent of kubectl exec."""

import json
import os
import shutil
import subprocess
import time

from experiment import CRDB, HERE, KUBECTL, LAB, SERVICE, active_fault, dataset_count, run_command

LOAD_DEADLINE = 1800


def get_resource(kind, name):
    response = run_command([*KUBECTL, "get", kind, name, "--ignore-not-found", "-o", "json"])
    return json.loads(response) if response.strip() else None


def reject_shrink(statefulset, nodes):
    current = statefulset["spec"]["replicas"]
    if current > nodes:
        raise RuntimeError(
            f"The lab has {current} CockroachDB nodes and this case requests {nodes}. "
            "Use a case matching the current size or a fresh lab for a smaller cluster."
        )


def ensure_lab(config):
    for binary in ("docker", "minikube", "kubectl"):
        if not shutil.which(binary):
            raise RuntimeError(f"Install {binary} first. See the setup instructions in README.md.")
    try:
        run_command(["kubectl", "--context", LAB, "--request-timeout=8s", "get", "--raw=/readyz"], timeout=10)
    except (RuntimeError, subprocess.TimeoutExpired):
        statefulset = None
    else:
        statefulset = get_resource("statefulset", "cockroachdb")
    if statefulset:
        reject_shrink(statefulset, config["nodes"])
        pod = get_resource("pod", "workload")
        if (statefulset["status"].get("readyReplicas") == statefulset["spec"]["replicas"]
                and pod and any(condition["type"] == "Ready" and condition["status"] == "True"
                                for condition in pod["status"].get("conditions", []))):
            print("Using the ready crdb-lab cluster", flush=True)
            return
    print("Starting or resuming the crdb-lab cluster", flush=True)
    env = os.environ.copy()
    env.setdefault("CPUS", str(min(4, os.cpu_count() or 2)))
    env.setdefault("MEMORY_MB", "4608")
    env["NODES"] = str(config["nodes"])
    subprocess.run(["bash", HERE / "setup.sh", "--resume"], env=env, check=True)
    reject_shrink(get_resource("statefulset", "cockroachdb"), config["nodes"])


def ensure_chaos(configs):
    needed = set()
    for config in configs:
        fault = config["fault"]
        if active_fault(fault):
            needed.add("podchaos.chaos-mesh.org" if fault["kind"] == "failure" else "networkchaos.chaos-mesh.org")
    if not needed:
        return
    available = set(run_command([*KUBECTL, "api-resources", "--api-group=chaos-mesh.org", "-o", "name"]).split())
    if needed <= available:
        return
    if not shutil.which("helm"):
        raise RuntimeError("Install Helm 3 to run cases that inject faults.")
    print("Installing Chaos Mesh for this fault case", flush=True)
    subprocess.run(["bash", HERE / "install-chaos.sh"], check=True)


def dataset_identity(config):
    suffix = f"w{config['warehouses']}_s{config['seed']}"
    if len(suffix) > 45:
        raise ValueError("Warehouse count is too large for a managed dataset name")
    return f"tpcc_{suffix}", f"tpcc-load-{suffix.replace('_', '-')}"


def dataset_job(config, image, database, job_name):
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": job_name, "namespace": LAB,
                     "labels": {"app.kubernetes.io/managed-by": "crdb-experiment-launcher"}},
        "spec": {
            "activeDeadlineSeconds": LOAD_DEADLINE,
            "backoffLimit": 0,
            "template": {"spec": {
                "restartPolicy": "Never",
                "automountServiceAccountToken": False,
                "containers": [{
                    "name": "loader",
                    "image": image,
                    "command": [CRDB, "workload", "init", "tpcc", "--data-loader=INSERT", "--init-conns=1",
                                f"--db={database}", f"--warehouses={config['warehouses']}",
                                f"--seed={config['seed']}", f"postgresql://root@{SERVICE}:26257?sslmode=disable"],
                }],
            }},
        },
    }


def load_log(job_name, root):
    path = root / f"{job_name}.log"
    try:
        path.write_text(run_command([*KUBECTL, "logs", f"job/{job_name}"], timeout=30))
    except (RuntimeError, subprocess.TimeoutExpired) as exc:
        print(f"Could not fetch loader logs: {exc}", flush=True)
    return path


def ensure_dataset(config, root):
    database, job_name = dataset_identity(config)
    job = get_resource("job", job_name)
    if job is None:
        if dataset_count(None, database) is not None:
            raise RuntimeError(f"{database} exists without its loader Job. Inspect the dataset before reusing it.")
        image = get_resource("pod", "workload")["spec"]["containers"][0]["image"]
        manifest = dataset_job(config, image, database, job_name)
        print(f"Loading {config['warehouses']} warehouse(s) into {database}", flush=True)
        # If creation is interrupted after the API accepts the Job, the next launch adopts it.
        run_command([*KUBECTL, "create", "-f", "-"], data=json.dumps(manifest))
    elif job["metadata"].get("labels", {}).get("app.kubernetes.io/managed-by") != "crdb-experiment-launcher":
        raise RuntimeError(f"Job {job_name} exists and is managed by another workflow.")
    else:
        print(f"Checking the existing loader Job for {database}", flush=True)

    deadline = time.monotonic() + LOAD_DEADLINE + 30
    next_progress = time.monotonic() + 30
    unavailable = 0
    while time.monotonic() < deadline:
        try:
            job = get_resource("job", job_name)
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            unavailable += 1
            if unavailable >= 4:
                raise RuntimeError(f"Lost contact with loader Job {job_name}. Start the same case again to "
                                   "reattach when Kubernetes responds.") from exc
        else:
            if job is None:
                raise RuntimeError(f"Loader Job {job_name} disappeared. Check the lab before retrying.")
            unavailable = 0
            status = job.get("status", {})
            conditions = {item["type"]: item for item in status.get("conditions", [])
                          if item["status"] == "True"}
            if "Failed" in conditions:
                reason = conditions["Failed"].get("message", "Job failed")
                raise RuntimeError(f"Loader {job_name} failed: {reason}. See {load_log(job_name, root)}. "
                                   "The partial database was kept for inspection.")
            if "Complete" in conditions:
                load_log(job_name, root)
                if dataset_count(None, database) != config["warehouses"]:
                    raise RuntimeError(f"Dataset {database} failed warehouse-count verification.")
                print(f"Dataset {database} is ready", flush=True)
                return database
        if time.monotonic() >= next_progress:
            print(f"Waiting for {job_name}; Kubernetes is running the load independently", flush=True)
            next_progress = time.monotonic() + 30
        time.sleep(3)
    raise RuntimeError(f"Timed out waiting for {job_name}. Start the same case again to check its status.")
