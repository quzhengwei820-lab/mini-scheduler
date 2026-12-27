# Mini Godel Rescheduler

The rescheduler operates on bound Pods. Use `--policy` to select CPU load balancing, topology-domain packing, whole-GPU packing, or per-card eGPU packing. By default, it prints the plan. The adjacent [Godel scheduler](../godel/) handles initial placement and selects a node when a Pod is recreated. Each project has its own `go.mod`. A local `replace` directive gives the rescheduler access to Godel's Go packages.

## Run a demo round

Run these commands from this directory with Go 1.25 or later.

```bash
go run ./cmd/godel-rescheduler --demo
go test ./...
```

The `--demo` option uses the client-go in-memory client and follows the same informer, policy, and validation steps as cluster mode. Each of the two nodes has four CPU cores. Background workloads on `node-a` request three cores, and `default/worker` requests one more. Node `node-b` starts empty. The output includes these fields.

```text
pod=default/worker from=node-a suggestedTarget=node-b sourceAfterMilliCPU=3000 targetAfterMilliCPU=1000 dryRun=true
```

In this round's snapshot, the proposed move would leave CPU requests at 75% of capacity on the source and 25% on the target. With `--threshold=25`, the target would reach the threshold after the move, so the output reads `no movement`.

## Try the fragmentation policies

```bash
go run ./cmd/godel-rescheduler --demo --policy=TopologyBinPacking
go run ./cmd/godel-rescheduler --demo --policy=TopologyBinPacking --gang-cards=8 --gang-pod-cards=4
go run ./cmd/godel-rescheduler --demo --policy=GPUBinPacking
go run ./cmd/godel-rescheduler --demo --policy=EGPUBinPacking
```

The [fragmentation guide](../docs/fragmentation.md) describes the inputs, benefit calculation, and expected logs for each policy. A round plans moves for at most eight Pods by default. Set `--max-movements` to change the limit. Whole-domain packing requires a network topology label, which defaults to `mini-scheduler.io/network-domain`.

## Trace a round from main.go to eviction

Upstream Godel starts one controller per policy in `Rescheduler.run`. Here, `New` assembles one policy per process. The default policy is `LoadBalance`.

| Upstream location | Execution path in Mini |
| --- | --- |
| `cmd/godel-rescheduler` | [main.go](cmd/godel-rescheduler/main.go) → [NewGodelReschedulerCmd and runCommand](cmd/godel-rescheduler/app/server.go) → [Options.Config](cmd/godel-rescheduler/app/options/options.go) → [Complete](cmd/godel-rescheduler/app/config/config.go) → `app.Run` |
| `pkg/godel-rescheduler` | [New](pkg/godel-rescheduler/rescheduler.go) builds the policy, cache, and [event handlers](pkg/godel-rescheduler/eventhandler.go). After starting the informers, `Rescheduler.Run` waits for both handlers to receive their initial lists, then enters `PolicyController.Run`. |
| `policyconfig` and `framework/runtime/registry` | [NewReschedulerPolicy](pkg/godel-rescheduler/policyconfig/policyconfig.go) builds the [DetectorPlugin and AlgorithmPlugin](pkg/godel-rescheduler/framework/api/interface.go) from the [plugin registry](pkg/godel-rescheduler/framework/runtime/registry/registry.go). The plugins share a [ReschedulerForPolicy](pkg/godel-rescheduler/rescheduler_handler.go). |
| `policycontroller/round.go` | [RunBatch](pkg/godel-rescheduler/policycontroller/round.go) takes a [snapshot](pkg/godel-rescheduler/cache/snapshot.go) and calls the active plugin's Detect and Reschedule methods in order. See [LoadBalance](pkg/godel-rescheduler/framework/plugins/balancesche/load-balance.go). |
| `rescheduler_handler.go` and `framework/runtime` | [FindNodesThatFitPod](pkg/godel-rescheduler/framework/runtime/framework.go) checks node constraints and calls the adjacent [Pod Scheduler's Prepare method](../godel/pkg/godel-scheduler/core/pod_scheduler/scheduling.go) to run PreFilter and Filter. |
| `policycontroller/movementcontroller.go` | A fresh snapshot supplies Pod identities, node resources, and target constraints for validation. `AssumeCard` simulates each removal and placement in order. [makeMovements](pkg/godel-rescheduler/policycontroller/movementcontroller.go) prints the plan. When execution is enabled, it also checks ReplicaSets and submits evictions. |

`LoadBalance` measures node load as the ratio of active Pods' CPU requests to allocatable CPU. The threshold defaults to 80%. After a trial move, the target must remain below the threshold and satisfy CPU, memory, Pod count, GPU, nodeSelector, required NodeAffinity, taint, and other placement constraints. Each round selects at most one move, choosing the largest reduction in the higher of the two nodes' loads. Ties are broken by Pod namespace/name and then node name.

## Connect to a test cluster

```bash
go run ./cmd/godel-rescheduler --kubeconfig "$HOME/.kube/config" --once --namespace=demo
```

Without `--kubeconfig`, the rescheduler uses its in-cluster ServiceAccount. Without `--once`, it evaluates immediately and then once per minute by default. Set `--period` to change the interval. Cluster mode needs permission to list and watch all Pods across namespaces and all Nodes. A namespace filter limits move candidates. Pods in other namespaces still contribute to resource usage.

A candidate must be in scope, controlled by an `apps/v1` ReplicaSet, Running, Ready, and free of a deletion timestamp. It must use the configured `schedulerName` (default `mini-scheduler`) and carry the label `mini-scheduler.io/reschedule=true`. The rescheduler skips gang members, Pods with scheduling gates, and Pods with features outside Godel's supported set. Both the demo and dry-run leave cluster state untouched.

**Eviction interrupts the Pod.** To enable eviction, explicitly set all three options: `--dry-run=false`, `--once`, and `--namespace`. Before execution, the rescheduler groups the entire plan by ReplicaSet UID and verifies each ReplicaSet's identity and deletion status. Moving N Pods from one ReplicaSet in a round requires at least N+1 available replicas. The process needs `get replicasets.apps` and `create pods/eviction` in the target namespace. Each eviction carries Pod UID and resourceVersion preconditions. The first eviction batch starts only after every preflight check passes.

The default `--eviction-workers=1` runs serially and stops at the first failure. Set it to a value from `2` through `128` to cap concurrency for both ReplicaSet checks and eviction requests. Setting this option alone keeps dry-run active and skips both ReplicaSet queries and evictions.

- Preflight checks run in batches, following the order in which ReplicaSets first appear in the plan. Each ReplicaSet is queried once. If any check fails, the round ends before issuing any writes.
- Execution takes consecutive batches from the plan. A second Pod from the same ReplicaSet starts a new batch to preserve order within the group. With a limit of two and a plan of A₁, A₂, B₁, the rescheduler processes A₁ first, then A₂ and B₁ together.
- Each batch waits for all in-flight requests, then collects the results in plan order. A PodDisruptionBudget rejection, another API rejection, or context cancellation stops subsequent batches. **Other requests in the same batch can still succeed. Accepted evictions cannot be rolled back.** The log records each confirmed eviction, and the error includes the cumulative number confirmed.

This version omits Movement and Reservation CRDs, concurrent policies, NUMA, and leader election. Suggested nodes and card indices exist only in the simulation. The rescheduler neither reserves capacity nor passes the placement to another process. After eviction, the ReplicaSet creates a replacement Pod. The scheduler chooses a node based on current resources and may place the Pod back on its original node.

## Snapshots and concurrency

The [cache](pkg/godel-rescheduler/cache/cache.go) calculates resource requests on Pod events and tracks membership by node. Node changes and Pod updates or deletions mark only the affected nodes. When taking a snapshot, the cache rebuilds those nodes from their original card inventories. This releases eGPU capacity when a deleted Pod's card index was unknown. Snapshot creation still copies the maps of nodes, Pods, usage, and requests, so its cost grows with cluster size. Trial placement replaces entries only in the current round. Informer objects and older snapshots remain read-only.

By default, `--node-parallelism=0` adapts concurrency to the input size. When at least 64 nodes need refreshing, the cache uses up to four concurrent tasks and divides the work with the scheduler's [ForChunks](../godel/pkg/godel-scheduler/framework/runtime/parallel.go). Node filtering uses the scheduler's adaptive parallelism. Set the option to `1` for a serial baseline or `2` through `128` for an explicit cap. Tasks read shared inputs and write to separate result slots. Results are combined before publication. The policy selects moves in a fixed order and rechecks them one by one on a fresh snapshot. Set eviction concurrency separately with `--eviction-workers`.

- CPU balancing first rules out targets already at the load threshold or above. It uses the source load after removal and the target load after placement to bound the possible benefit. It skips candidates that cannot improve on the best plan while preserving the name-based tie order.
- Whole-GPU and topology policies index target nodes by node class and device type and precompute the gang capacity available in each topology domain. Each move accounts for capacity lost in the receiving domain. Trials for multiple sources in a round share a [private snapshot](pkg/godel-rescheduler/cache/trial.go). A failed trial rolls back only the affected nodes and Pods.
- The eGPU policy also groups candidates by node class and device type. Compute and memory upper bounds rule out infeasible requests. Actual placement requires a single card to meet both requirements. Each node contributes its best-fitting occupied card, and candidates are ranked by remaining memory and compute. The policy commits a batch of trial moves only when they empty a source card.

For a continuous dry-run, add `--diagnostics-address=127.0.0.1:6061` to expose `/metrics` and `/debug/pprof/`. Diagnostics are disabled by default and accept only loopback IP addresses. The metrics `mini_stage_calls_total`, `mini_stage_duration_seconds_total`, and `mini_stage_active` use the `stage` label for the full round (`reschedule`), snapshot creation (`snapshot`), detection (`detect`), planning (`plan`), and validation (`refit`). Execution also records each ReplicaSet check (`replicaset_check`) and eviction (`evict`). The full round includes the individual stages, and validation reads another snapshot, so adding the durations would double-count work.

## Reproduce the microbenchmarks

```bash
go test -race ./...
go test -run '^$' -bench BenchmarkRescheduler -benchtime=250ms -benchmem -count=5 ./pkg/godel-rescheduler
```

The [benchmarks](pkg/godel-rescheduler/benchmark_test.go) create 200 in-memory nodes with 20 active Pods per node. Initial loading and warm-up run outside the timed interval. The first two benchmarks measure a steady-state snapshot and a snapshot after one Pod's ResourceVersion changes. The others measure snapshot creation, detection, and planning. They exclude the API server, final validation, eviction, Pod recreation, and rebinding. End-to-end scheduling throughput in kind requires a separate measurement.

- In LoadBalance, half the nodes request 20 of 22 cores and half request 20 of 40 cores. Each round should produce one move.
- The three BinPacking cases leave fragments too small for the requested placement. In the whole-GPU and topology cases, each node has three cards free and the Pod needs five. In the eGPU case, each card has 350 milliGPU and 28 memory units free, and the Pod needs 650 milliGPU and 52 memory units.
- In GPUDrainRetry, each source has two Pods requesting two cards each. The second Pod's node selector causes the first 199 trials to fail as a batch. The final source should yield two moves. In EGPUDrain, each Pod uses 250 milliGPU and 20 memory units, and the expected plan contains eight moves.

Both Mini versions ran the same benchmark code on an Apple M5 Pro with darwin/arm64, Go 1.26.2, and GOMAXPROCS=18. The table gives the median time and median bytes allocated across five runs. Allocation measures cumulative bytes per operation. See the [before](testdata/bench-before.txt) and [after](testdata/bench-after.txt) outputs. To rerun the older version, copy the same `benchmark_test.go` into its corresponding directory and use the adjacent Godel module from that revision.

| Benchmark | Before (ms/op) | After (ms/op) | Time ratio (before / after) | Allocated MiB/op (before → after) |
| --- | ---: | ---: | ---: | ---: |
| Snapshot | 3.347 | 0.102 | 33.0× | 4.55 → 0.99 |
| OnePodChange | 3.382 | 0.110 | 30.6× | 4.56 → 0.99 |
| LoadBalance | 51.342 | 3.239 | 15.8× | 112.08 → 3.26 |
| GPUBinPacking | 24.938 | 0.691 | 36.1× | 108.04 → 1.39 |
| TopologyBinPacking | 11.146 | 0.889 | 12.5× | 25.07 → 1.35 |
| EGPUBinPacking | 20.068 | 0.989 | 20.3× | 103.92 → 1.51 |
| GPUDrainRetry | 29.303 | 11.768 | 2.5× | 115.88 → 19.55 |
| EGPUDrain | 5.889 | 1.325 | 4.4× | 9.41 → 2.35 |
