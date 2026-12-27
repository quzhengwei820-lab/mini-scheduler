"""Compare scheduler processes inside a dedicated local kind control-plane container."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import gzip
import json
import math
from pathlib import Path
import secrets
import shlex
import statistics
import sys
import threading
import time

from cluster import NS, PODS, PG, NODE, client, connect, docker, execute, parallel, ready, req
from load import MINI_SIDES, SCHEDULER, workload
from refill import PREFILL, replenish, window

clock = time.monotonic


def rejected():
    return sum(float(line.split()[-1]) for line in req("GET", "/metrics").splitlines()
               if line.startswith("apiserver_flowcontrol_rejected_requests_total{"))


class Watch(threading.Thread):
    """One continuous watch per trial. A disconnect invalidates this trial."""
    def __init__(self, url, total, timeout):
        super().__init__(daemon=True)
        self.url, self.total, self.timeout = url, total, timeout
        self.bound, self.nodes = {}, {}
        self.error = None
        self.done = threading.Event()
        self.started = threading.Event()

    def run(self):
        c = connect(self.timeout + 60)
        try:
            listing = req("GET", self.url)
            if listing["items"]:
                raise RuntimeError("run label collision")
            rv = listing["metadata"]["resourceVersion"]
            c.request("GET", self.url + "&watch=1&resourceVersion=" + rv)
            stream = c.getresponse()
            if stream.status != 200:
                raise RuntimeError(f"watch HTTP {stream.status}")
            self.started.set()
            while len(self.bound) < self.total:
                line = stream.readline()
                now = clock()
                if not line:
                    raise RuntimeError("watch closed")
                event = json.loads(line)
                if event["type"] == "ERROR":
                    raise RuntimeError(str(event["object"])[:240])
                p = event["object"]
                host = p.get("spec", {}).get("nodeName")
                if host and event["type"] in ("ADDED", "MODIFIED"):
                    name = p["metadata"]["name"]
                    self.bound.setdefault(name, now)
                    self.nodes.setdefault(name, host)
        except Exception as e:
            self.error = str(e)
        finally:
            self.done.set()
            c.close()


class Scheduler:
    def __init__(self, side, topology, tag):
        common = ["--kubeconfig=/etc/kubernetes/admin.conf"]
        if side != "stock":
            common += ["--kube-api-qps=1000", "--kube-api-burst=2000"]
        if side in MINI_SIDES:
            args = ["/bench/baseline" if side == "baseline" else "/bench/mini", *common]
            if side == "serial":
                args.append("--bind-workers=1")
            if topology:
                args.append("--topology-key=tp/s1")
        elif side == "volcano":
            args = ["/bench/volcano", *common, "--scheduler-conf=/bench/scheduler.conf",
                    "--leader-elect=false", "--schedule-period=1s", "--listen-address=127.0.0.1:18080"]
        elif side == "kube":
            args = ["/bench/ks", "--config=/bench/kube.yaml", "--secure-port=0",
                    "--feature-gates=GenericWorkload=true,GangScheduling=true"]
        self.log = "/bench/" + tag + ".log"
        self.pidfile = "/bench/" + tag + ".pid"
        self.path = args[0]
        docker("exec", "-d", NODE, "sh", "-ec",
               f"echo $$ > {self.pidfile}; exec {shlex.join(args)} > {self.log} 2>&1")

    def act(self, command):
        return execute(f'pid=$(cat {self.pidfile}); test "$(readlink /proc/$pid/exe)" = {self.path}; ' + command)

    def cpu(self):
        return float(self.act("""awk '{print ($14+$15)/100}' /proc/$pid/stat"""))

    def stop(self):
        try:
            self.act("kill -CONT $pid; kill -TERM $pid")
        except Exception:
            print(execute("tail -8 " + self.log)[:1300], file=sys.stderr)
            raise


def measure(case, side, mode, go, timeout, out, tag):
    if int(execute("awk '/^MemAvailable:/ {print $2}' /proc/meminfo")) < 850 * 1024:
        raise RuntimeError("less than 850 MiB available in VM, stop before a new round")
    if execute("test ! -e /sys/fs/cgroup/memory.events || awk '/^oom_kill / && $2 > 0 { print $2 }' /sys/fs/cgroup/memory.events"):
        raise RuntimeError("previous OOM on the benchmark node, stop before a new round")
    groups, pods, apps = workload(case, side, tag)
    n = len(pods)
    for _ in range(30):
        nodes = ready()
        if len(nodes) == 200:
            break
        time.sleep(1)
    if len(nodes) != 200 or req("GET", PODS + "?limit=1")["items"]:
        raise RuntimeError("expected 200 ready KWOK nodes and an empty benchmark namespace")
    url = PODS + "?labelSelector=run%3D" + tag
    pg = PG[side] + f"/namespaces/{NS}/podgroups" if groups else None
    for group in groups:
        group["metadata"]["labels"] = {"run": tag}
    w = Watch(url, n, timeout)
    scheduler = Scheduler(side, case.endswith("-topo"), tag)
    record = dict(case=case, side=side, mode=mode, round=go, tag=tag, n=n,
                  start=datetime.now(timezone.utc).isoformat())
    created = {}
    try:
        time.sleep(2)
        if mode in ("backlog", "refill"):
            scheduler.act("kill -STOP $pid")
        start_cpu = scheduler.cpu()
        before = rejected()
        wall = time.time()
        mono = clock()
        w.start()
        if not w.started.wait(8):
            raise RuntimeError(w.error or "watch did not start")
        for group in groups:
            req("POST", pg, group)

        def post(p):
            req("POST", PODS, p)
            created[p["metadata"]["name"]] = clock()

        start = clock()
        parallel(post, pods[:PREFILL] if mode == "refill" else pods)
        submitted = max(created.values())
        prebound = len(w.bound)
        release = start
        if mode in ("backlog", "refill"):
            if prebound:
                raise RuntimeError("unexpected binding before release")
            release = clock()
            scheduler.act("kill -CONT $pid")
        if mode == "refill":
            replenish(pods, lambda chunk: parallel(post, chunk), w, release + timeout)
            submitted = max(created.values())
            prebound = len(w.bound)
        if not w.done.wait(timeout) or w.error:
            raise RuntimeError(f"bound {len(w.bound)}/{n}: {w.error or 'timeout'}")
        cpu = scheduler.cpu() - start_cpu
        skipped = (time.time() - wall) - (clock() - mono)
        apf = rejected() - before
        if set(w.bound) != set(created) or set(w.nodes.values()) - nodes or apf or abs(skipped) > 1:
            raise RuntimeError(f"invalid bindings, APF rejects={apf}, sleep={skipped}")
        if len(ready()) != 200:
            raise RuntimeError("node readiness changed")
        if max(Counter(w.nodes.values()).values()) > (8 if case == "mixed-gpu" else 64):
            raise RuntimeError("node capacity exceeded")
        if case.endswith("-topo"):
            for index, names in enumerate(apps.values()):
                if {int(w.nodes[p].split("-")[1]) for p in names} != {index % 2}:
                    raise RuntimeError("S2 violated")

        times = sorted(w.bound.values())
        first, last = times[0], times[-1]
        waits = sorted(w.bound[p] - created[p] for p in created)
        completed = [max(w.bound[p] for p in names)-max(created[p] for p in names)
                     for names in apps.values()]
        record.update(bound=len(times), posted_s=submitted-start, bound_at_last_post=prebound,
                      after_create_s=last-submitted, first_bind_s=first-release, elapsed_s=last-release,
                      throughput=n/(last-release), bind_rate=n/(last-first),
                      e2e_rate=n/(last-min(created.values())), app_p50=statistics.median(completed),
                      app_max=max(completed), pod_p50=statistics.median(waits),
                      pod_p99=waits[math.ceil(.99*n)-1], cpu_ms=cpu*1000/n, apf_rejects=apf,
                      off_kwok=0, watch_errors=0, sleep_s=skipped,
                      timeline=dict(Counter(int(t-release) for t in times)))
        if mode == "refill":
            record.update(window([c-release for c in created.values()], [t-release for t in times]))
        if case == "mixed-gpu":
            record.update(train_s=completed[0], infer_p50=statistics.median(completed[1:]))
        # Relative timings preserve raw evidence without retaining cluster credentials or Pod objects.
        with gzip.open(out / (tag+".csv.gz"), "wt") as f:
            f.write("pod,create_s,bind_s,node\n")
            for p in sorted(created):
                f.write(f"{p},{created[p]-release:.6f},{w.bound[p]-release:.6f},{w.nodes[p]}\n")
    except Exception as err:
        record.update(invalid=str(err), bound=len(w.bound))
        print("INVALID", record, flush=True)
    finally:
        try:
            scheduler.stop()
        finally:
            req("DELETE", url+"&gracePeriodSeconds=0")
            if pg:
                req("DELETE", pg+"?labelSelector=run%3D"+tag)
            for _ in range(90):
                if not req("GET", url+"&limit=1")["items"]:
                    break
                time.sleep(1)
            else:
                raise RuntimeError("cleanup timed out")
    return record


def main():
    arg = argparse.ArgumentParser()
    arg.add_argument("--cases", default="train,inference,mixed-gpu")
    arg.add_argument("--sides", default="mini,volcano,kube")
    arg.add_argument("--mode", choices=["backlog", "live", "refill"], default="backlog")
    arg.add_argument("--rounds", type=int, default=3)
    arg.add_argument("--timeout", type=int, default=150)
    arg.add_argument("--out", type=Path, required=True)
    a = arg.parse_args()
    if (a.mode == "refill") != (a.cases == "steady") or ("steady" in a.cases.split(",") and a.mode != "refill"):
        arg.error("use --mode refill with --cases steady only")
    if set(a.sides.split(",")) - SCHEDULER.keys():
        arg.error("unknown scheduler variant")
    a.out.mkdir(parents=True, exist_ok=True)
    results = a.out / "runs.jsonl"
    done = set()
    if results.exists():
        for line in results.read_text().splitlines():
            r = json.loads(line)
            if "invalid" not in r:
                done.add((r["case"],r["side"],r["mode"],r["round"]))
    with client():
        sides = a.sides.split(",")
        for case in a.cases.split(","):
            for i in range(a.rounds):
                offset = i % len(sides)
                for side in sides[offset:]+sides[:offset]:
                    if (case, side, a.mode, i+1) in done:
                        continue
                    for attempt in range(2):
                        tag = "t"+secrets.token_hex(5)
                        print(datetime.now().isoformat(timespec="seconds"), case, side, a.mode, i+1, tag, flush=True)
                        try:
                            row = measure(case, side, a.mode, i+1, a.timeout, a.out, tag)
                        except Exception as err:
                            # Infrastructure or cleanup failure. Keep evidence, never attempt another load.
                            row = dict(case=case, side=side, mode=a.mode, round=i+1, tag=tag,
                                       n=len(workload(case,side,tag)[1]), invalid=str(err)[:320])
                            with results.open("a") as stream:
                                print(json.dumps(row), file=stream)
                            raise
                        with results.open("a") as stream:
                            print(json.dumps(row), file=stream)
                        if "invalid" not in row:
                            print("  bound=%d %.1f pods/s after_create=%.3fs CPU=%.2fms/pod" %
                                  (row["bound"],row["throughput"],row["after_create_s"],row["cpu_ms"]),flush=True)
                            break
                    else:
                        raise SystemExit("two invalid trials")


if __name__ == "__main__":
    main()
