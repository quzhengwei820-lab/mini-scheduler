# Mini Scheduler

This workspace contains two Go projects. Follow a pending Pod from dispatch to binding in Godel, then use the rescheduler to see how a policy chooses a running Pod to move.

| Project | Entry point | What happens in one round |
| --- | --- | --- |
| [godel](godel/README.md) | [Scheduler](godel/cmd/godel-scheduler/main.go) or [all-in-one scheduler](godel/cmd/godel-aio/main.go) | Selects nodes for a single Pod or a gang. The Binder rechecks the placement and submits the bindings. |
| [godel-rescheduler](godel-rescheduler/README.md) | [Rescheduler](godel-rescheduler/cmd/godel-rescheduler/main.go) | Simulates and rechecks moves for CPU balancing, network topology, whole GPUs, or eGPUs. The default action prints the plan. |

## Run the offline demos

Run these commands from this directory with Go 1.25 or later. Both demos use fake clients and run without a kubeconfig.

```bash
go run ./godel/cmd/godel-aio --demo
go run ./godel-rescheduler/cmd/godel-rescheduler --demo
```

In the first demo, two workers belong to the same gang and each requests one GPU. Topology scoring places them on `node-a` and `node-b`, both in `leaf-1`, leaving nine GPUs free in another domain. An eGPU Pod uses the partially occupied card 1 on `node-e`. The second demo uses a separate cluster fixture. It simulates moving a Pod that requests one CPU core from `node-a` to `node-b`. CPU requests as a share of node capacity change from 100% and 0% to 75% and 25%, respectively.

## Run the GPU fragmentation examples

```bash
make demo-fragments
```

The [fragmentation guide](docs/fragmentation.md) pairs inputs with logs and breakpoints for network-domain scoring, clearing a whole domain, calculating capacity for a gang, packing whole GPUs, and consolidating eGPU compute and memory on individual cards.

## Hierarchical gangs and scheduling throughput

The [hierarchical gang guide](godel/docs/hierarchical-gang.md) covers per-level thresholds, recursive trial placement, backtracking, and Binder checks. The [concurrency and performance guide](docs/performance.md) traces the critical paths in Mini and upstream Godel, shows which operations run concurrently, and describes how to measure them.

In the sustained inference test, **100 × 20** means 100 independent gangs of 20 Pods each. In the large training test, **1 × 1,000** means one gang that must wait for all 1,000 Pods. Every flat gang in these tests requires all its members. Hierarchical gangs have a separate threshold at each level.

[Training, inference and mixed GPU](#training-inference-and-mixed-gpu) · [Sustained load](#inference-scheduling-under-sustained-load) · [Flow and Ark](#hierarchical-gangs-and-network-topology) · [Other experiments](#other-experiments)

### Training, inference and mixed GPU

Each cell gives the median **Pods/s** and **time to bind all 1,000 Pods** across three runs. Compare schedulers within a row. In **preloaded** runs, the driver creates the entire batch and starts the clock when it resumes the paused scheduler. In **live** runs, scheduling continues during submission and timing starts when the driver begins creating Pods. Neither mode refills the queue.

| Submission | Workload (gangs × Pods per gang) | Mini AIO | kube-scheduler v1.36.1 | Volcano v1.11.2 |
| --- | --- | ---: | ---: | ---: |
| Preloaded | Training, 1 × 1,000 | 1,717.8 (0.582 s) | 366.4 (2.729 s) | 348.3 (2.871 s) |
| Preloaded | Inference, 50 × 20 | 978.7 (1.022 s) | 382.0 (2.618 s) | 385.5 (2.594 s) |
| Preloaded | Mixed GPU, 1 × 500 + 25 × 20 | 995.1 (1.005 s) | 288.2 (3.469 s) | 350.6 (2.853 s) |
| Live | Training, 1 × 1,000 | 498.5 (2.006 s) | 178.9 (5.590 s) | 141.0 (7.094 s) |
| Live | Inference, 50 × 20 | 622.2 (1.607 s) | 315.2 (3.172 s) | 384.4 (2.602 s) |
| Live | Mixed GPU, 1 × 500 + 25 × 20 | 488.4 (2.048 s) | 241.2 (4.146 s) | 344.0 (2.907 s) |

In the mixed workload, one training gang of 500 shared 1,600 simulated GPUs with 25 inference gangs of 20. Mini filled all eight cards on each of 125 nodes and left 75 nodes empty. Both other schedulers spread the same requests across 200 nodes.

Mini had the highest median binding rate in all six rows. The kind container reached its memory limit during this series, with no OOM kills or control plane restarts. These short runs on a shared VM cannot establish production throughput limits.

#### Test conditions

- The **kind cluster** ran Kubernetes v1.36.1 on a Linux/arm64 Colima VM with 4 vCPUs and 5.77 GiB of RAM. The kind container had a 1,900 MiB limit and the API server used `GOMEMLIMIT=768MiB`. KWOK v0.4.0 simulated 200 nodes, each with 64 cores, 512 GiB of RAM, 500 Pod slots and 8 GPUs.
- Up to **32 clients** submitted Pods requesting 1 CPU and 1 GiB each. Each mixed-workload Pod also requested one whole GPU. Scheduler clients used 1,000 QPS and burst 2,000. The benchmark user was exempt from API Priority and Fairness limits.
- **Mini** ran one `godel-aio` process with 16 binding workers, in-memory handoffs, gang annotations and a smaller plugin set than upstream Godel. It evaluated 200 nodes serially. Volcano used PodGroups and a 1-second scheduling period. kube-scheduler used native PodGroups with `GenericWorkload` and `GangScheduling` enabled. Plugin work and API traffic differ across these configurations.
- The driver created the PodGroups for Volcano and kube-scheduler before timing. It counted a **binding** when the watch first observed a nonempty `spec.nodeName`. The measurements include API and watch delays. KWOK runs no model code, so the results measure neither training speed nor inference requests per second.
- All six rows used **one fresh control plane**. Each trial started a single scheduler under test and allowed two seconds for warm-up. The starting scheduler rotated across three rounds per row. The audit verified 54,000 bindings in 54 complete trials. The driver reran one trial after a watch disconnect.

[Reproduce the six comparisons](bench/README.md#compare-flat-gangs-in-two-submission-modes) · [Environment and binary hashes](bench/results/optimized/three-way/environment.json) · [Round-by-round results and GPU placement](bench/results/optimized/three-way/summary.md) · [Interactive report](bench/results/optimized/three-way/report.html)

### Inference scheduling under sustained load

With a backlog of **20-Pod gangs**, Mini AIO bound **1,036.5 Pods/s** over the middle 80% of bindings. Its median rate was **1.76×** that of kube-scheduler and **2.94×** that of Volcano. Mini led in all four rounds.

| Scheduler | Middle 80% (Pods/s) | Range across rounds (Pods/s) | All 2,000 Pods (s) | Pod P99 (s) | CPU (ms/Pod) |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Mini AIO (16 binding workers)** | **1,036.5** | 993.5–1,127.1 | 1.837 | 0.602 | 0.357 |
| kube-scheduler v1.36.1 | 588.2 | 479.0–676.2 | 3.295 | 1.046 | 0.802 |
| Volcano v1.11.2 | 352.4 | 344.5–381.7 | 7.099 | 1.966 | 2.075 |
| Mini AIO before optimization | 487.7 | 445.4–533.2 | 4.716 | 1.837 | 0.432 |

In this separate experiment, the [refill driver](bench/refill.py) preloaded 600 Pods and added 200 whenever at most 400 were pending, up to 2,000 total. It divided 1,600 by the time between bindings 200 and 1,800. Each window lasted 1.42–4.64 seconds with at least 200 created Pods still awaiting an observed binding. This confirms a short, continuous backlog. CPU saturation remains unverified.

The driver rotated scheduler order across four rounds, each on a fresh cluster with the limits above. Four interrupted watches prompted reruns, leaving 16 valid trials and 32,000 verified bindings. The table reports four-run medians and the range of the middle-80% rates. Batch time starts at scheduler resume. Pod P99 starts at each Pod's create response, including any wait before resume. CPU time covers the scheduler process alone.

[Reproduce the four-way comparison](bench/README.md#compare-mini-before-and-after-optimization-in-the-same-round) · [Environment and binary hashes](bench/results/optimized/environment.json) · [Per-run data](bench/results/optimized/runs.jsonl) · [Full results](bench/results/optimized/summary.md) · [Interactive report](bench/results/optimized/report.html)

### Hierarchical gangs and network topology

A separate live experiment used **Mini AIO only**. It repeated the flat training gang as a control on that cluster. The [load generator](bench/load.py) preserves tree thresholds and rejects attempts to flatten these trees for the two other schedulers. The 18 valid trials cover 16,500 bindings after one watch disconnect and retry.

| Workload | Shape | From start of submission (s) | From last create response (s) | App P50 (s) | Slowest app (s) |
| --- | --- | ---: | ---: | ---: | ---: |
| Flat training | 1 × 1,000 | 1.463 | 0.726 | 0.726 | 0.726 |
| Flow 500 | 10 × 10 × 5 | 0.597 | 0.313 | 0.313 | 0.313 |
| Flow 1,000 | 10 × 10 × 10 | 1.162 | 0.552 | 0.552 | 0.552 |
| Flow 1,000 with topology | 10 × 10 × 10 | 1.206 | 0.579 | 0.579 | 0.579 |
| Ark | 50 × (1 × 5 × 2 × 2) | 2.167 | 1.503 | 1.311 | 1.910 |
| Ark with topology | 50 × (1 × 5 × 2 × 2) | 2.196 | 1.380 | 1.284 | 1.935 |

- **Flow** requires all children at all three levels of its single application. **Ark** has 50 applications of 20 Pods, with minimum counts of 1, 1, 2 and 2 at successive levels. Each measurement follows all submitted Pods through binding, including members beyond the minimum.
- In **topology** runs the 200 nodes form two S2 domains with ten S1 domains each and ten nodes per S1. A node selector fixes S2 per application. S1 influences scoring. The test excludes dynamic S2 selection.
- Both **batch times** end at the last observed binding. Each application has its own clock from its final Pod creation response to its last binding. App P50 and the slowest app are calculated within each run, then each column takes the median across three runs. Ark with topology ranged from 0.082 to 1.545 seconds for App P50, so the small median difference alone gives little evidence of a topology benefit.

[Reproduce the live runs](bench/README.md#measure-live-hierarchical-gangs) · [Per-run data](bench/results/optimized/hierarchy/runs.jsonl) · [Interactive report](bench/results/optimized/hierarchy/report.html)

### Other experiments

- In the [missing-member checks](bench/results/optimized/three-way/checks.jsonl), all three flat gangs and Mini's four-level gang bound zero Pods after four seconds with 7 of 8 present. All eight bound once the last member arrived. Kubernetes still processes bindings individually.
- For 50 preloaded gangs of 20, changing only `--bind-workers` from 1 to 16 raised Mini's median throughput from 568.3 to 1,474.7 Pods/s over three runs per setting. See the [concurrency guide](docs/performance.md).
- The [scheduler benchmarks](docs/performance.md#调度器微基准) measure node ranking for CPU, topology, GPUs and eGPUs. The [rescheduler benchmarks](godel-rescheduler/README.md#reproduce-the-microbenchmarks) measure planning over 200 in-memory nodes and 4,000 Pods. They exclude eviction, recreation and rebinding.

<details>
<summary>Preloaded batches before and after Mini optimization</summary>

The [paired runs](bench/results/optimized/summary.md) used the same 1,000-Pod workload for both versions. Times run from scheduler resume to the last observed binding. The single-run rows are regression checks. The repeated three-way measurements above used a separate cluster.

| Scenario | Trials per version | Earlier Mini (s) | Optimized Mini (s) |
| --- | ---: | ---: | ---: |
| Inference, 50 × 20 | 3 | 2.127 | 0.678 |
| Training, 1 × 1,000 | 1 | 2.882 | 1.646 |
| Mixed GPU | 1 | 1.907 | 0.764 |
| Flow 1,000 with topology | 1 | 1.794 | 0.948 |
| Ark with topology | 1 | 1.932 | 0.895 |

</details>

<details>
<summary>Earlier three-way measurements, 4,000-Pod queue and client rate limits</summary>

These [historical results](bench/results/summary.md) used **Mini before optimization**. Each cell gives median full-batch Pods/s over three runs. The first three rows ran without the later memory limits. The long queue and live runs used a rebuilt cluster with the limits described above.

| Submission | Workload | Earlier Mini AIO | kube-scheduler v1.36.1 | Volcano v1.11.2 |
| --- | --- | ---: | ---: | ---: |
| Preloaded | Training, 1 × 1,000 | 490.6 | 359.0 | 354.7 |
| Preloaded | Inference, 50 × 20 | 458.9 | 620.1 | 469.4 |
| Preloaded | Mixed GPU, 1 × 500 + 25 × 20 | 488.3 | 616.9 | 455.4 |
| Preloaded | Long queue, 200 × 20 | 269.0 | 333.8 | 399.8 |
| Live | Training, 1 × 1,000 | 191.9 | 161.0 | 126.6 |
| Live | Inference, 50 × 20 | 245.7 | 232.1 | 236.2 |

The control plane's default scheduler and controller manager restarted under memory pressure during the third long-queue round. The separate benchmark processes completed, but this row is unsuitable for ranking schedulers.

In a separate 50-Pod preloaded gang, changing the earlier Mini client's QPS and burst from 5 and 10 to 1,000 and 2,000 raised median throughput from 5.6 to 45.4 Pods/s. This small diagnostic shared the host with a Go test run.

</details>

## How scheduling and rescheduling fit together

```mermaid
flowchart TD
    P[Pending Pod] --> D[Dispatcher]
    D -->|Dispatched| Q[SchedulingQueue]
    Q --> U[Unit Scheduler]
    U --> F[Pod Scheduler / Filter / Score]
    F -->|Assumed| B[Binder]
    B -->|Binding| R[Bound Pod]
    R --> S[Rescheduler Cache / Snapshot]
    S --> C[PolicyController]
    C --> L[Detect / Reschedule]
    L --> V[Reuse Pod Scheduler filters and recheck the target]
    V --> M[Batch of PodMovement objects]
    M -->|Default| T[Print the plan]
    M -->|Execution enabled| E[Eviction]
    E -->|ReplicaSet creates a replacement Pod| P
```

The rescheduler imports the adjacent Godel module through a local `replace` directive in its [go.mod](godel-rescheduler/go.mod). It reuses resource calculations, Pod filter plugins, and eviction interfaces. Both processes observe cluster state through Kubernetes. This version has no Movement or Reservation CRD, so the suggested target stays available to other Pods. When the ReplicaSet creates a replacement Pod, the scheduler selects a node again. The [cross-module test](godel-rescheduler/integration/pipeline_test.go) shows what happens when the suggested node fills up and later regains capacity.

## Build, test, and trace the code

The [Go workspace](go.work) includes both modules. Run `make demo`, `make test`, `make race`, `make vet`, or `make build` from the workspace root. You can also run `go test ./...` in either module. Keep the two module directories next to each other.

- The [scheduling walkthrough and breakpoints](godel/docs/scheduling-flow.md) cover all-in-one and separate processes, gangs, queue backoff, snapshots, preemption, and binding.
- The [rescheduler walkthrough](godel-rescheduler/README.md) covers plugin registration, policy rounds, trial placement, failure handling, and eviction requirements.
- `godel/cmd/godel-aio` takes over the role of the former `cmd/mini-scheduler-kube` entry point. The Dockerfile, deployment manifests, and examples live under [godel](godel/) and still use `schedulerName: mini-scheduler`.
