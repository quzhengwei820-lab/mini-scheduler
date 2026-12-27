#!/bin/sh
# Use a fresh kind node, never the current kubectl context.
set -eu
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
: "${BENCH_DIR:?choose an empty working directory}"
: "${BENCH_NAME:?choose a unique mini-sat-xxxx name}"
echo "$BENCH_NAME" | grep -Eq '^mini-sat-[a-z0-9]{4,12}$'
mkdir -p "$BENCH_DIR"
dir=$(cd "$BENCH_DIR" && pwd)
if [ -e "$dir/kubeconfig" ] || kind get clusters | grep -Fxq "$BENCH_NAME"; then
    echo "Refusing to reuse an existing kind cluster or kubeconfig" >&2
    exit 1
fi
image=${KIND_IMAGE:-kindest/node:v1.36.1}
kwok=${KWOK_IMAGE:-registry.k8s.io/kwok/kwok:v0.4.0}
node="$BENCH_NAME-control-plane"
k() { kubectl --kubeconfig "$dir/kubeconfig" --context "kind-$BENCH_NAME" "$@"; }
export PYTHONDONTWRITEBYTECODE=1
artifacts=${BENCH_ARTIFACTS:-$dir}
if [ -z "${BENCH_ARTIFACTS:-}" ]; then
    (cd "$here/../godel"; GOWORK=off CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o "$dir/godel-final" ./cmd/godel-aio)
    sh "$here/prepare-volcano.sh" "$dir"
    id=$(docker create "$kwok")
    docker cp "$id":/kwok "$dir/kwok"
    docker rm "$id" >/dev/null
fi
for input in godel-final vc-scheduler kwok volc/scheduler.conf volc/sched-crds.yaml; do
    test -s "$artifacts/$input" || { echo "Missing $artifacts/$input" >&2; exit 1; }
done
if [ -n "${BENCH_BASELINE:-}" ]; then
    test -x "$BENCH_BASELINE" || { echo "Missing baseline executable" >&2; exit 1; }
fi
kind create cluster --name "$BENCH_NAME" --kubeconfig "$dir/kubeconfig" --image "$image" --config "$here/kind.yaml"
docker update --memory=1900m --memory-swap=1900m "$node" >/dev/null
docker exec "$node" sh -ec 'mkdir -p /bench; cp /proc/$(pidof kube-scheduler)/root/usr/local/bin/kube-scheduler /bench/ks'
docker cp "$artifacts/godel-final" "$node":/bench/mini
if [ -n "${BENCH_BASELINE:-}" ]; then
    docker cp "$BENCH_BASELINE" "$node":/bench/baseline
    docker exec "$node" sha256sum /bench/baseline
fi
docker cp "$artifacts/vc-scheduler" "$node":/bench/volcano
docker cp "$artifacts/volc/scheduler.conf" "$node":/bench/scheduler.conf
docker cp "$here/kube-scheduler.yaml" "$node":/bench/kube.yaml
docker cp "$artifacts/kwok" "$node":/bench/kwok
docker exec -d "$node" sh -c 'exec /bench/kwok --kubeconfig=/etc/kubernetes/admin.conf --manage-nodes-with-annotation-selector=kwok.x-k8s.io/node=fake --disregard-status-with-label-selector=run --node-ip=10.0.0.2 --node-name=kwok >/bench/kwok.log 2>&1'
k apply -f "$artifacts/volc/sched-crds.yaml"
k wait --for=condition=Established -f "$artifacts/volc/sched-crds.yaml" --timeout=60s
k apply -f "$here/apf.yaml"
k create namespace mini-sat
python3 "$here/cluster.py"
