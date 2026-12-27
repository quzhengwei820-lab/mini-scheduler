# Compare Mini, Volcano, and kube-scheduler on a local kind cluster

The [three-way comparison](results/optimized/three-way/report.html) covers training, inference and mixed GPU batches. See the [hierarchical gang report](results/optimized/hierarchy/report.html) for Flow and Ark, and the [concurrency results](results/optimized/summary.md) and [refill report](results/optimized/report.html) for sustained inference. Each valid tag in a [run log](results/optimized/runs.jsonl) identifies a `<tag>.csv.gz` file in the same directory. Each file records the relative creation time, binding time, and actual node for every simulated Pod.

You need an arm64 Linux VM for Docker, Go 1.25 or later, Python 3.9 or later, kind, kubectl, and two base images. The benchmark used locally cached images for kindest/node v1.36.1 and KWOK v0.4.0. If Docker Hub is unavailable, point the image environment variables at local images of the same versions.

## Reproduce the steady refill benchmark

Run the commands below from the project root. With `BENCH_BASELINE` unset, the script creates a temporary kind cluster for each round and rotates the order of the three schedulers on that control plane. It uses a dedicated kubeconfig. Check that the VM can accommodate another 1900 MiB node. For Colima, see the [control plane setup](#rerun-the-remaining-scenarios-on-a-dedicated-control-plane) for the inotify limit. After a successful round, the script removes that round's cluster and keeps the results. If interrupted, use the `mini-sat-*` cluster name in the logs and its rotation directory to inspect and clean up the cluster.

```bash
export BENCH_DIR=$(mktemp -d)
export KIND_IMAGE=mini-bench/node:v1.36.1-9a5u
export KWOK_IMAGE=godel-local/kwok:v0.4.0
sh bench/refill-matrix.sh
echo "$BENCH_DIR/refill/report.html"
```

[refill.py](refill.py) uses 100 groups of 20 Pods and starts by submitting 600 Pods. Once scheduling resumes, it submits 200 more each time the number of create responses minus observed bindings falls to 400 or below, for seven refill batches in total. `window_rate` measures throughput between the 200th and 1,800th binding events. After each binding, the script reconstructs the pending count from creation and binding timestamps. The lowest count in the measurement window is `min_pending`. A zero invalidates the round. The rate measures throughput at the observer while work is pending. Internal queue occupancy and CPU saturation are outside this measurement.

## Compare Mini before and after optimization in the same round

Run from the project root. The [earlier source archive](results/optimized/mini-before.tar.gz) contains the two modules' Go sources, tests, and dependency manifests. Extract it into a fresh temporary directory to protect the working tree. Use a terminal with the local images listed above or specify other image names for the same versions.

```bash
export BENCH_DIR=$(mktemp -d)
export KIND_IMAGE=mini-bench/node:v1.36.1-9a5u
export KWOK_IMAGE=godel-local/kwok:v0.4.0
mkdir "$BENCH_DIR/before"
tar -xzf bench/results/optimized/mini-before.tar.gz -C "$BENCH_DIR/before"
export BENCH_BASELINE="$BENCH_DIR/mini-before"
(cd "$BENCH_DIR/before/godel" && GOWORK=off CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o "$BENCH_BASELINE" ./cmd/godel-aio)
sh bench/refill-matrix.sh
python3 bench/audit.py "$BENCH_DIR/refill" --comparison
echo "$BENCH_DIR/refill/report.html"
unset BENCH_BASELINE
```

With `BENCH_BASELINE` set, the script rotates the four schedulers across four fresh control planes for the refill benchmark. Only one scheduler under test runs at a time. Each of the first three control planes also runs a prefilled inference round, rotating among the earlier Mini, optimized Mini with one binding worker, and optimized Mini with its defaults. The two optimized configurations use the same binary and the same queue and node parallelism settings. The single-worker configuration adds only `--bind-workers=1`. Training, Flow topology, Ark topology, and mixed-GPU workloads each get a pair of earlier and optimized Mini samples. Before the first measurement, the script also verifies that single-level and hierarchical gangs wait for missing members before binding. The [first experiment notes](results/summary.md) and [report](results/report.html) are also available.

### Resume an interrupted fourth round

In the recorded fourth round, two consecutive watch disconnects during the kube-scheduler sample stopped the script. Both invalid samples are recorded in `runs.jsonl`. To resume at that point, verify the temporary cluster name, dedicated kubeconfig, API server readiness (`readyz`), and cgroup memory state, then restart measurement on the same control plane. The script skips valid combinations already recorded. For the commands below, set `BENCH_NAME` and `BENCH_DIR` to that round's `mini-sat-*` cluster name and `rotation-4.*` directory, respectively. Set `out` to the original `refill` directory shared by all four rounds. If an OOM or control plane failure occurs, stop the load and investigate before resuming.

```bash
out="$(dirname "$BENCH_DIR")/refill"
python3 -B bench/run.py --cases steady --mode refill --sides baseline,mini,volcano,kube --rounds 4 --out "$out"
python3 -B bench/run.py --cases mixed-gpu --sides baseline,mini --rounds 1 --out "$out"
python3 -B bench/audit.py "$out" --comparison
python3 -B bench/report.py "$out" "$out/report.html"
```

After the run, verify the dedicated cluster's identity and follow the cleanup steps in the next section. Restore the original inotify limit if you changed it manually.

## Rerun the remaining scenarios on a dedicated control plane

Run these commands in one terminal from the mini-scheduler root.

```bash
export BENCH_DIR=$(mktemp -d)
export BENCH_NAME=mini-sat-$(python3 -c 'import secrets;print(secrets.token_hex(3))')
export KIND_IMAGE=mini-bench/node:v1.36.1-9a5u
export KWOK_IMAGE=godel-local/kwok:v0.4.0
sh bench/setup.sh
sh bench/matrix.sh
echo "$BENCH_DIR/results/report.html"
```

On the benchmark machine, `mini-bench/node:v1.36.1-9a5u` is a local tag for image `3489c7674813`. On other machines, set the two image variables to locally available images of the same versions. The Colima VM had an inotify instance limit of 128 and reported `Failed to create control group inotify object` when starting a new node. If you encounter this error, record the original value with `colima ssh -- sysctl fs.inotify.max_user_instances`, then temporarily raise it with `colima ssh -- sudo sysctl -w fs.inotify.max_user_instances=512`. After cluster cleanup, run the same command with the recorded value in place of 512.

Use [setup.sh](setup.sh) only with a fresh temporary kind cluster. It builds `godel/cmd/godel-aio` from the adjacent module, builds Volcano with a [pinned version and checksum](prepare-volcano.sh), and uses the kube-scheduler binary in the kind node. It uses `$BENCH_DIR/kubeconfig` and leaves the default context intact. The schedulers connect directly to the dedicated API server with the container's admin.conf. The API Priority and Fairness (APF) exemption for the benchmark user applies only to this cluster. Use [apf.yaml](apf.yaml) exclusively on a dedicated benchmark cluster.

The [kind configuration](kind.yaml) runs only the control plane needed for scheduling. It omits the CNI and kube-proxy, so the real control plane node may report NotReady. The benchmark requires 200 Ready, untainted KWOK nodes. Each has 64 cores, 512 GiB of memory, 500 Pod slots, and eight simulated GPUs. The simulated nodes do not run containers. The benchmark ignores Pod startup status updates and sets the node heartbeat grace period to 30 minutes. All test programs share CPU and memory in the same kind container.

The scripts use the resource limits from the repeat measurements. The kind node container has a combined memory and swap limit of 1900 MiB, and the API server uses `GOMEMLIMIT=768MiB`. Before each round, the script stops generating load if the Docker VM has less than 850 MiB available or the dedicated node recorded an OOM kill. The benchmark VM had four vCPUs and 5.77 GiB of memory. The first experiment encountered memory pressure after the long queue was added, so the long-queue measurements were repeated from scratch on a rebuilt cluster with resource limits. The original results label those experiments `initial` and `limited`, respectively. The scripts reproduce the limited environment. Steady refill results use the label `rotation`, with a fresh environment and the same limits for each round. Interpret each batch in the context of its own scenario.

After inspecting the results, remove the temporary cluster from the same terminal if you have finished using it. Keep the working directory for further analysis. It contains a temporary kubeconfig, so share individual result files only.

```bash
kind delete cluster --name "$BENCH_NAME" --kubeconfig "$BENCH_DIR/kubeconfig"
```

## Compare flat gangs in two submission modes

See the [individual rounds and GPU placements](results/optimized/three-way/summary.md), [three-way report](results/optimized/three-way/report.html), [run records](results/optimized/three-way/runs.jsonl) and [environment](results/optimized/three-way/environment.json). Each of the six scenarios has three rounds. The scheduler order rotates from Mini → Volcano → kube-scheduler to Volcano → kube-scheduler → Mini and then kube-scheduler → Mini → Volcano.

Start a fresh [dedicated control plane](#rerun-the-remaining-scenarios-on-a-dedicated-control-plane) using the commands through `sh bench/setup.sh`. In the same shell, run the following commands in place of `sh bench/matrix.sh`. Keep any temporary Colima inotify increase in effect through the last scheduler run. Volcano also needs an instance to watch its configuration file. Restore the original value after cleanup.

```bash
(
    set -eu
    out="$BENCH_DIR/three-way"
    mkdir "$out"
    python3 -B bench/verify_gangs.py > "$out/checks.jsonl"
    for mode in backlog live; do
        python3 -B bench/run.py --cases train,inference,mixed-gpu --sides mini,volcano,kube \
            --mode "$mode" --rounds 3 --out "$out"
    done
    python3 -B bench/audit.py "$out"
    python3 -B bench/report.py "$out" "$out/report.html"
)
```

The first 27 valid trials begin with 1,000 pending Pods. The next 27 include concurrent Pod submission in the elapsed time. Each run starts a fresh scheduler process on the same dedicated cluster. The [load generator](load.py) creates PodGroups before it starts the timer. To check results, expect 54 valid trials and 54,000 bindings. The audit excludes interrupted watches. The raw files retain their failure records.

## Measure live hierarchical gangs

The [Mini-only report](results/optimized/hierarchy/report.html) and [run records](results/optimized/hierarchy/runs.jsonl) use a separate fresh control plane. Start with [setup.sh](setup.sh) as above. Replay the original order by moving the first two cases to the end each round. The driver skips valid rounds already in the output directory.

```bash
(
    set -eu
    out="$BENCH_DIR/hierarchy"
    mkdir "$out"
    python3 -B bench/run.py --mode live --sides mini --rounds 1 --out "$out" \
        --cases flow500,flow1000,ark,flow-topo,ark-topo,train
    python3 -B bench/run.py --mode live --sides mini --rounds 2 --out "$out" \
        --cases ark,flow-topo,ark-topo,train,flow500,flow1000
    python3 -B bench/run.py --mode live --sides mini --rounds 3 --out "$out" \
        --cases ark-topo,train,flow500,flow1000,ark,flow-topo
    python3 -B bench/audit.py "$out"
    python3 -B bench/report.py "$out" "$out/report.html"
)
```

Expect 18 valid trials and 16,500 bindings. The flat `train` case provides a control for these runs. All six use the [same Mini executable](results/optimized/hierarchy/environment.json). For each application, subtract its last Pod creation response time from its last observed binding time. The median and maximum of these differences are `app_p50` and `app_max`. For the whole batch, `after_create_s` starts at the last Pod creation response and `elapsed_s` starts when submission begins. Take the median of each metric across three valid trials.

To check the saved results without a cluster, run the following from the project root.

```bash
python3 -B bench/test_load.py
python3 -B bench/audit.py bench/results/optimized/three-way
python3 -B bench/audit.py bench/results/optimized/hierarchy
```

## Run a single scenario

Run the following after setup. The script skips existing valid rounds. Choose a fresh output directory for a new set of results. Run the commands sequentially to avoid extra load on the same control plane.

```bash
python3 bench/verify_gangs.py
python3 bench/run.py --cases train --sides mini,volcano,kube --rounds 3 --out "$BENCH_DIR/one"
python3 bench/run.py --cases flow1000,ark --sides mini --mode live --rounds 3 --out "$BENCH_DIR/one"
python3 bench/report.py "$BENCH_DIR/one" "$BENCH_DIR/one/report.html"
```

To reuse compiled artifacts, point `BENCH_ARTIFACTS` at the working directory from a previous successful setup.sh run. Use only directories and binaries you have verified.

Run `python3 bench/audit.py bench/results` to check each Pod's placement and timestamps, each node's capacity, and the aggregate data independently. Run `python3 -B bench/test_load.py` offline to check that the three schedulers receive equivalent requests. Regenerate the interactive report from saved raw data with `python3 bench/report.py bench/results "$BENCH_DIR/report.html"`.

## Interpreting the comparisons

The methodology follows wasbench.py and matrix.py from the [reference report and attachments](https://bytedance.larkoffice.com/docx/CDl4dcHT6o1mkTx4CmTcu6vrnte). It retains 32 concurrent creators, two levels of network-domain labels, a common clock for create responses and watch events, alternating run order, and the median of three runs per scheduler. This benchmark adds prefilled queues, mixed whole-GPU workloads, and long queues. All results here come from local measurements.

- [load.py](load.py) uses the same resource requests and node selectors for all schedulers. Each Pod requests one core and 1 GiB. Every single-level group requires all members. Mini uses this project's annotations, Volcano uses scheduling.volcano.sh/v1beta1 PodGroup, and kube-scheduler uses scheduling.k8s.io/v1alpha2 PodGroup. The comparison excludes additional preemption load tests. The control plane's default scheduler ignores the dedicated schedulerName values.
- [verify_gangs.py](verify_gangs.py) initially submits seven members, waits four seconds, and checks that none have bound. After submitting the eighth member, it verifies that all eight bind. Mini also runs a four-level case in which the root group, Workerset, Worker, and Role require 1, 2, 2, and 2 members, respectively.
- [run.py](run.py) starts a separate scheduler process for each round and gives it two seconds to warm up. In backlog mode, it pauses the process, creates all pending objects, confirms zero bindings, and resumes scheduling. The measured drain time includes event handling, scheduling-cycle waits, computation, and API binding. In live mode, the scheduler keeps running and timing starts when concurrent Pod creation begins. Both modes record binding completion at the first observation of a nonempty `spec.nodeName`.
- Except in the default rate-limit comparison, all three schedulers use QPS 1000 and burst 2000. Mini accepts `--kube-api-qps` and `--kube-api-burst` together and uses client-go defaults when both are omitted. Per-Pod scheduler CPU cost is estimated from changes in user and kernel CPU time in Linux `/proc/PID/stat`, with 10 ms granularity. This metric excludes the API server, etcd, and load generator.
- A watch disconnect, placement on a non-test node, incomplete binding, an APF rejection, detected system sleep, or an unexpected simulated node count invalidates a round. The script records failures, retries, and stops after two consecutive invalid samples. Read the rate between first and last binding alongside total duration and latency because batched event delivery can skew that rate.

| Case | Workload |
| --- | --- |
| train | One single-level training gang of 1,000 Pods |
| inference | 50 independent applications with 20 Pods each |
| mixed-gpu | One training gang of 500 Pods and 25 inference gangs of 20 Pods each. Every Pod also requests one simulated whole GPU. |
| steady | 100 inference applications with 20 Pods each, submitted in refill batches based on the observed pending count |
| pressure | 200 inference applications with 20 Pods each, prefilling a queue of 4,000 Pods |
| flow500, flow1000 | Three Mini levels of 10×10×5 and 10×10×10, respectively. Every level requires all members. |
| ark | Four Mini levels across 50×(1×5×2×2), with per-application thresholds of 1, 1, 2, and 2 |
| flow-topo, ark-topo | A nodeSelector fixes S2, and tp/s1 participates in scoring within that domain. This simplified scenario omits dynamic S2 selection. |
| stock | 50 Pods comparing default and raised rate limits on the same Mini binary |

The reference report uses Kubernetes 1.37 and CompositePodGroup. This kind cluster runs 1.36.1. The three-way comparisons use single-level groups with identical thresholds. Mini's [hierarchical gang implementation](../godel/docs/hierarchical-gang.md) builds a tree from path annotations, so its measurements exclude the upstream API cost of maintaining PodGroup objects at each level. These results measure scheduling in this environment. Training step rates and inference request throughput require workload-level measurements.
