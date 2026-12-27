"""Local client and cluster preparation for a disposable mini-sat-* kind node."""
import concurrent.futures
import contextlib
import http.client
import json
import os
from pathlib import Path
import re
import subprocess
import threading
import time

HERE = Path(__file__).resolve().parent
NS = "mini-sat"
PODS = f"/api/v1/namespaces/{NS}/pods"
NODES = "/api/v1/nodes"
VC = "/apis/scheduling.volcano.sh/v1beta1"
PG = {"volcano": VC, "kube": "/apis/scheduling.k8s.io/v1alpha2"}
NAME = os.environ["BENCH_NAME"]
if not re.fullmatch(r"mini-sat-[a-z0-9]{4,12}", NAME):
    raise ValueError("dedicated mini-sat-* cluster required")
NODE = NAME + "-control-plane"
KCFG = Path(os.environ["BENCH_DIR"]).resolve() / "kubeconfig"
K = ["kubectl", "--kubeconfig", str(KCFG), "--context", "kind-" + NAME]
LOCAL = threading.local()


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=30).strip()


def execute(script):
    return docker("exec", NODE, "sh", "-ec", script)


@contextlib.contextmanager
def client():
    global port
    if not KCFG.is_file() or docker("inspect", "-f", '{{index .Config.Labels "io.x-k8s.kind.cluster"}}', NODE) != NAME:
        raise RuntimeError("Cluster identity mismatch")
    with subprocess.Popen(K + ["proxy", "--address=127.0.0.1", "--port=0"],
                          stdout=subprocess.PIPE, text=True) as proc:
        try:
            port = int(proc.stdout.readline().strip().rsplit(":", 1)[1])
            # Both the API and the Docker command channel must point at this kind node.
            req("GET", NODES + "/" + NODE)
            req("GET", "/api/v1/namespaces/" + NS)
            yield
        finally:
            proc.terminate()


def connect(timeout=60):
    return http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)


def req(method, url, data=None, allowed=(200, 201, 202)):
    if not hasattr(LOCAL, "conn"):
        LOCAL.conn = connect()
    c = LOCAL.conn
    c.request(method, url, json.dumps(data) if data is not None else None,
              {"Content-Type": "application/json"})
    r = c.getresponse()
    body = r.read()
    if r.status not in allowed:
        raise RuntimeError(f"{method} {url} {r.status}: {body[:650]}")
    if url == "/metrics":
        return body.decode()
    return json.loads(body) if body else {}


def parallel(f, items, n=32):
    with concurrent.futures.ThreadPoolExecutor(n) as pool:
        return list(pool.map(f, items))


def ready():
    nodes = req("GET", NODES + "?labelSelector=type%3Dkwok")["items"]
    return {n["metadata"]["name"] for n in nodes
            if any(c["type"] == "Ready" and c["status"] == "True"
                   for c in n.get("status", {}).get("conditions", []))
            and not n.get("spec", {}).get("taints")
            and n["status"]["allocatable"].get("cpu") == "64"
            and n["status"]["allocatable"].get("nvidia.com/gpu") == "8"}


def populate():
    def create(i):
        s2, s1, j = i // 100, i // 10 % 10, i % 10
        name = f"kwok-{s2}-{s1}-{j}"
        res = {"cpu": "64", "memory": "512Gi", "pods": "500", "nvidia.com/gpu": "8"}
        labels = {"type": "kwok", "kubernetes.io/hostname": name,
                  "tp/s2": f"s2-{s2}", "tp/s1": f"s2-{s2}-s1-{s1}"}
        req("POST", NODES, {"apiVersion": "v1", "kind": "Node",
            "metadata": {"name": name, "labels": labels,
                         "annotations": {"kwok.x-k8s.io/node": "fake"}},
            "status": {"capacity": res, "allocatable": res}}, (201, 409))
    req("POST", VC + "/queues", {"apiVersion": VC[6:], "kind": "Queue",
        "metadata": {"name": "default"}, "spec": {"weight": 1}}, (201, 409))
    parallel(create, range(200), 16)
    for _ in range(90):
        if len(ready()) == 200:
            print("200 KWOK nodes ready")
            return
        time.sleep(1)
    raise RuntimeError(f"only {len(ready())}/200 nodes ready")


if __name__ == "__main__":
    with client():
        populate()
