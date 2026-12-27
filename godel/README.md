# Mini Godel

The [walkthrough from main.go to binding](docs/scheduling-flow.md) maps each step to the corresponding upstream function and the file that implements it here. Run the demo and tests from this directory with Go 1.25 or later.

```bash
go run ./cmd/godel-aio --demo
go test ./...
```

## Entry points

| Entry point | Responsibility | Handoff |
| --- | --- | --- |
| [godel-aio](cmd/godel-aio/main.go) | Maintains scheduling state in one process and submits bindings concurrently in the background | Keeps intermediate state in memory until it submits a binding |
| [godel-dispatcher](cmd/godel-dispatcher/main.go) | Selects pending Pods assigned to this scheduler | Writes `Dispatched` |
| [godel-scheduler](cmd/godel-scheduler/main.go) | Dequeues a scheduling unit, selects nodes, and reserves resources | Writes `Assumed` and the target node |
| [godel-binder](cmd/godel-binder/main.go) | Rechecks resources and constraints for the whole group, then submits each Pod's binding concurrently | Waits for watch confirmation on success. A failed Pod can return to `Dispatched`. |

For a given `schedulerName`, run one mode and one replica of each component. To run the all-in-one scheduler locally against a test cluster, use the following command.

```bash
go run ./cmd/godel-aio --kubeconfig "$HOME/.kube/config"
```

For separate processes, run these commands in three terminals. Use the same `--scheduler-name` for all three and the same `--gpu-resource` for the Scheduler and Binder.

```bash
go run ./cmd/godel-dispatcher --kubeconfig "$HOME/.kube/config"
go run ./cmd/godel-scheduler --kubeconfig "$HOME/.kube/config"
go run ./cmd/godel-binder --kubeconfig "$HOME/.kube/config"
```

All three processes need permission to list and watch Pods and Nodes and to patch Pods. The Binder also needs `create` on `pods/binding`. The processes hand off state through the `pod-state`, `selected-scheduler`, `assumed-node`, `assumed-node-uid`, and `egpu-card` annotations under `mini-scheduler.io/`. Use this mode in a controlled test environment and keep workloads and other writers from modifying those annotations. The deployment manifest below grants permissions only to the all-in-one scheduler (AIO).

## Concurrency settings

In cluster mode, `--bind-workers` defaults to 16 for AIO and the Binder. Set it to 1 to keep the asynchronous handoff with at most one binding request in flight. For the Dispatcher and Scheduler, `--patch-workers` defaults to 8. AIO keeps intermediate state in memory, so it skips those patches. For AIO and the Scheduler, `--node-parallelism` defaults to 0, which uses the node count to decide whether to run Filter and Score in parallel. The offline demo runs one round synchronously.

The client uses its default rate limits. For load tests, set both `--kube-api-qps` and `--kube-api-burst` and monitor request latency and rejection rates on a dedicated control plane. The [concurrency and performance guide](../docs/performance.md) covers metrics, failure handling, and the corresponding upstream code.

## Deploy to Kubernetes

To deploy locally with kind, run these commands from this directory. The image uses `cmd/godel-aio` as its entry point.

```bash
docker build -t mini-scheduler:local .
kind create cluster --name mini-scheduler
kind load docker-image mini-scheduler:local --name mini-scheduler
kubectl --context kind-mini-scheduler apply -f deploy/mini-scheduler.yaml
kubectl --context kind-mini-scheduler -n mini-scheduler-system rollout status deploy/mini-scheduler

kubectl --context kind-mini-scheduler apply -f deploy/example-pod.yaml
kubectl --context kind-mini-scheduler wait --for=condition=Ready pod/mini-scheduler-example --timeout=90s
kubectl --context kind-mini-scheduler get pod mini-scheduler-example -o wide
```

For an existing cluster, push the image to a registry the cluster can reach and update `image` in `deploy/mini-scheduler.yaml`. The manifest creates a single-replica Deployment and a ServiceAccount with cluster-wide permission to list and watch Pods and Nodes and to create `pods/binding`.

Set `spec.schedulerName: mini-scheduler` on a Pod. For a controller such as a Deployment or Job, set `spec.template.spec.schedulerName`. The scheduler's informer observes the new unbound Pod. The scheduler selects a node and submits the binding through `pods/binding`. The API server updates `spec.nodeName`, and the kubelet on that node starts the containers. The cluster's `default-scheduler` places the scheduler Pod itself.

Inspect the selected node and the scheduler logs.

```bash
kubectl --context kind-mini-scheduler get pod mini-scheduler-example -o jsonpath='{.spec.nodeName}{"\n"}'
kubectl --context kind-mini-scheduler -n mini-scheduler-system logs deploy/mini-scheduler
```

Submit the gang example with `kubectl --context kind-mini-scheduler apply -f deploy/example-gang.yaml`. Members in the same namespace share a `mini-scheduler.io/gang` value and a positive integer `mini-scheduler.io/min-member`. Bound members that are still active count toward the threshold. The scheduler first checks whether it can place enough remaining members, then submits bindings concurrently for the admitted Pods. Kubernetes accepts bindings per Pod. If one binding in a batch fails, successful bindings stand and the scheduler replans from observed state in the next round.

### Hierarchical gangs

Set `mini-scheduler.io/gang` and `mini-scheduler.io/min-member` for the root group. Give each member a `mini-scheduler.io/gang-path` such as `set:1/w0:2/r0:2`. Each level counts its immediate child groups or Pods. A group counts toward its parent's threshold only after it meets its own. See the [hierarchical gang guide](docs/hierarchical-gang.md).

## Network topology and GPU fragmentation

Whole GPUs use `nvidia.com/gpu` by default. If nodes and workloads use another extended resource name, set the Deployment's `--gpu-resource` accordingly. GPU capacity comes from each node's `status.allocatable`, and usage comes from requests across all active Pods on that node. By default, the scheduler compares remaining capacity across network domains first, then uses GPUBinPacking and GPUShapePacking to choose a node. The topology key defaults to `mini-scheduler.io/network-domain`. Use `--topology-key=` to disable domain scoring or `--gpu-shape-packing=false` to disable whole-GPU shape scoring.

For eGPU workloads, filtering, reservation, and binding account for compute and memory on each card. Annotations carry the device inventory and card index. Actual device allocation requires a node-side component. See the [fragmentation guide](../docs/fragmentation.md).

In cluster mode, the scheduler accounts for CPU, memory, Pod count limits, one whole-GPU extended resource, and eGPU compute and memory. It rounds memory requests up to whole MiB and node capacity down. It checks node readiness, cordons, NoSchedule and NoExecute taints, nodeSelector, required NodeAffinity, and scheduling gates. Pods stay pending if they use PVCs, inline CSI volumes, DRA, hostPort, other extended resources, or hard inter-Pod affinity or topology spread constraints on the Pod itself. Add `--debug` to the Deployment to see why a Pod is waiting, including unsupported features and candidate-node constraints.

Run a single replica with a controlled test node pool. Schedulers that allocate from the same pool use independent snapshots and can compete for the same capacity.

## Preemption

Preemption is disabled by default. To enable it, add `--enable-preemption` to AIO or the standalone Scheduler and grant its identity `create` on `pods/eviction`. For deployments from this directory, use the [additional RBAC manifest](deploy/preemption-rbac.yaml).

When ordinary scheduling cannot meet a gang's threshold, the scheduler considers only lower-priority victims that it manages. If any pending member sets `preemptionPolicy: Never`, the whole gang skips preemption. Each round considers up to 64 victims. The scheduler first tries to place enough members to satisfy the entire minimum gang, then tries to spare victims in descending priority order. Evictions respect PodDisruptionBudgets. The scheduler can reuse resources in a new round once it observes that the original Pod has left the node or entered a terminal phase.

Preemption frees resources for queued high-priority work. The adjacent [Godel Rescheduler](../godel-rescheduler/README.md) adjusts the distribution of running workloads.
