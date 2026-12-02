#!/usr/bin/env bash
# Run from Ubuntu, not from inside Minikube.
set -euo pipefail
cd "$(dirname "$0")"
for cmd in docker minikube kubectl; do command -v "$cmd" >/dev/null || { echo "Install $cmd first"; exit 1; }; done
resume=0
case "${1:-}" in
  --resume) resume=1 ;;
  '') ;;
  *) echo 'Usage: bash setup.sh [--resume]' >&2; exit 2 ;;
esac
manifests=(-f cockroach.yaml -f workload.yaml)
if [[ -n "${NODES:-}" ]]; then
  [[ "$NODES" =~ ^([3-9]|[1-9][0-9]+)$ ]] || { echo 'NODES must be an integer of at least 3'; exit 1; }
  overlay=$(mktemp -d)
  trap 'rm -rf "$overlay"' EXIT
  cp cockroach.yaml workload.yaml "$overlay/"
  cat > "$overlay/kustomization.yaml" <<EOF
resources:
  - cockroach.yaml
  - workload.yaml
replicas:
  - name: cockroachdb
    count: $NODES
EOF
  kubectl kustomize "$overlay" > "$overlay/rendered.yaml"
  manifests=(-f "$overlay/rendered.yaml")
fi
k=(kubectl --context crdb-lab -n crdb-lab)
if [[ "$resume" == 0 ]]; then
  minikube start -p crdb-lab --driver=docker --container-runtime=containerd --cpus="${CPUS:-6}" --memory="${MEMORY_MB:-8192}"
elif ! kubectl --context crdb-lab --request-timeout=10s get --raw=/readyz >/dev/null 2>&1; then
  profiles=$(minikube profile list -o json)
  profile=$(python3 -c 'import json, sys; p = json.load(sys.stdin); print(next((key for key in ("valid", "invalid") for item in p.get(key, []) if item["Name"] == "crdb-lab"), ""))' <<< "$profiles")
  case "$profile" in
    valid) minikube start -p crdb-lab ;;
    invalid) echo 'Minikube reports an invalid crdb-lab profile. Inspect it before continuing.' >&2; exit 1 ;;
    *) minikube start -p crdb-lab --driver=docker --container-runtime=containerd --cpus="${CPUS:-6}" --memory="${MEMORY_MB:-8192}" ;;
  esac
fi
existing=$("${k[@]}" --request-timeout=15s get statefulset cockroachdb --ignore-not-found -o name)
if [[ -z "$existing" ]]; then
  kubectl --context crdb-lab create namespace crdb-lab --dry-run=client -o yaml | kubectl --context crdb-lab apply -f -
  "${k[@]}" apply "${manifests[@]}"
elif [[ "$resume" == 0 ]]; then
  echo 'Database already exists; use the launcher or the README resume instructions.' >&2; exit 1
elif [[ -z $("${k[@]}" --request-timeout=15s get pod workload --ignore-not-found -o name) ]]; then
  "${k[@]}" apply -f workload.yaml
fi
# Init must happen BEFORE readiness. Retry until RPC is available.
initialized=0
if [[ "$resume" == 1 && $("${k[@]}" get pod cockroachdb-0 --ignore-not-found -o 'jsonpath={.status.conditions[?(@.type=="Ready")].status}') == True ]]; then
  initialized=1
fi
for ((i=0;i<90 && initialized==0;i++)); do
  if output=$(timeout 20s "${k[@]}" exec cockroachdb-0 -- /cockroach/cockroach init --insecure --host=localhost:26257 2>&1); then
    echo "$output"; initialized=1; break
  fi
  echo "$output"
  if [[ "$output" == *"already initialized"* ]]; then initialized=1; break; fi
  sleep 5
done
[[ "$initialized" == 1 ]] || { echo 'Initialization failed; inspect pod logs.'; exit 1; }
"${k[@]}" rollout status statefulset/cockroachdb --timeout=300s
"${k[@]}" wait --for=condition=Ready pod/workload --timeout=300s
"${k[@]}" exec cockroachdb-0 -- /cockroach/cockroach node status --insecure
