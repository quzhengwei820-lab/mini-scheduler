#!/bin/sh
# Three or four rotations with a fresh API server per rotation. Only deletes clusters
# whose setup has succeeded here. Does not touch the caller's kubeconfig.
set -eu
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
: "${BENCH_DIR:?choose a directory to hold test artifacts and results}"
mkdir -p "$BENCH_DIR"
base=$(cd "$BENCH_DIR" && pwd)
out="$base/refill"
mkdir -p "$out"
export PYTHONDONTWRITEBYTECODE=1
sides=mini,volcano,kube
rounds="1 2 3"
if [ -n "${BENCH_BASELINE:-}" ]; then
    sides=baseline,mini,volcano,kube
    rounds="1 2 3 4"
fi
for round in $rounds; do
    BENCH_NAME=mini-sat-$(python3 -c 'import secrets;print(secrets.token_hex(5))')
    BENCH_DIR=$(mktemp -d "$base/rotation-$round.XXXXXX")
    export BENCH_NAME BENCH_DIR
    sh "$here/setup.sh"
    export BENCH_ARTIFACTS=${BENCH_ARTIFACTS:-$BENCH_DIR}
    node="$BENCH_NAME-control-plane"
    docker exec "$node" sha256sum /bench/mini /bench/volcano /bench/ks
    # Completed (case, mode, side, round) keys are skipped by run.py.
    if [ -n "${BENCH_BASELINE:-}" ] && [ "$round" = 1 ]; then
        python3 "$here/verify_gangs.py" > "$out/checks.jsonl"
        cat "$out/checks.jsonl"
    fi
    python3 -u "$here/run.py" --cases steady --mode refill --sides "$sides" --rounds "$round" --out "$out"
    if [ -n "${BENCH_BASELINE:-}" ]; then
        # Three rotations isolate binding concurrency on the same executable.
        if [ "$round" -le 3 ]; then
            python3 -u "$here/run.py" --cases inference --sides baseline,serial,mini --rounds "$round" --out "$out"
        fi
        # A single pair per shape checks behavior, not a throughput ranking.
        case "$round" in
            1) extra=train ;;
            2) extra=flow-topo ;;
            3) extra=ark-topo ;;
            4) extra=mixed-gpu ;;
        esac
        python3 -u "$here/run.py" --cases "$extra" --sides baseline,mini --rounds 1 --out "$out"
    fi
    docker exec "$node" cat /sys/fs/cgroup/memory.events
    kubectl --kubeconfig "$BENCH_DIR/kubeconfig" --context "kind-$BENCH_NAME" get pods -n kube-system \
        -o "custom-columns=NAME:.metadata.name,RESTARTS:.status.containerStatuses[0].restartCount"
    test "$(docker inspect -f '{{index .Config.Labels "io.x-k8s.kind.cluster"}}' "$node")" = "$BENCH_NAME"
    kind delete cluster --name "$BENCH_NAME" --kubeconfig "$BENCH_DIR/kubeconfig"
done
if [ -n "${BENCH_BASELINE:-}" ]; then
    python3 "$here/audit.py" "$out" --comparison
else
    python3 "$here/audit.py" "$out"
fi
python3 "$here/report.py" "$out" "$out/report.html"
