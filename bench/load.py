"""Matched PodGroup workloads and the two hierarchical applications."""
from cluster import PG, NS

MINI_SIDES = ("mini", "baseline", "serial", "stock")
SCHEDULER = {**dict.fromkeys(MINI_SIDES, "mini-scheduler"),
             "volcano": "volcano", "kube": "bench-kube"}


def shapes(case):
    # (number of applications, fanout at each level, admission thresholds)
    if case == "smoke":
        return [(2, (10,), (10,))]
    if case == "stock":
        return [(1, (50,), (50,))]
    if case == "train":
        return [(1, (1000,), (1000,))]
    if case == "inference":
        return [(50, (20,), (20,))]
    if case == "steady":
        return [(100, (20,), (20,))]
    if case == "pressure":
        return [(200, (20,), (20,))]
    if case == "mixed-gpu":
        return [(1, (500,), (500,)), (25, (20,), (20,))]
    if case in ("flow500", "flow1000", "flow-topo"):
        fanout = (10, 10, 5 if case == "flow500" else 10)
        return [(1, fanout, fanout)]
    if case in ("ark", "ark-topo"):
        return [(50, (1, 5, 2, 2), (1, 1, 2, 2))]
    raise ValueError(case)


def workload(case, side, tag):
    groups, pods, apps = [], [], {}
    for count, fanout, minima in shapes(case):
        if len(fanout) > 1 and side not in MINI_SIDES:
            raise ValueError("Do not silently flatten multi-level gangs")
        for _ in range(count):
            index = len(apps)
            app = f"{tag}-a{index:02d}"
            apps[app] = []
            if side in PG:
                if side == "kube":
                    spec = {"schedulingPolicy": {"gang": {"minCount": minima[0]}}}
                else:
                    spec = {"minMember": minima[0], "queue": "default"}
                groups.append({"apiVersion": PG[side][6:], "kind": "PodGroup",
                               "metadata": {"name": app, "namespace": NS}, "spec": spec})

            def descend(depth, path):
                leaf = depth == len(fanout)-1
                for i in range(fanout[depth]):
                    if not leaf:
                        descend(depth+1, path + [f"c{i}:{minima[depth+1]}"])
                        continue
                    name = f"{app}-p{len(apps[app]):04d}"
                    apps[app].append(name)
                    req = {"cpu": "1", "memory": "1Gi"}
                    if case == "mixed-gpu":
                        req["nvidia.com/gpu"] = "1"
                    selector = {"type": "kwok"}
                    if case.endswith("-topo"):
                        selector["tp/s2"] = "s2-" + str(index % 2)
                    meta = {"name": name, "labels": {"app": app, "run": tag}}
                    spec = {"schedulerName": SCHEDULER[side], "nodeSelector": selector,
                            "restartPolicy": "Never", "terminationGracePeriodSeconds": 0,
                            "containers": [{"name": "work", "image": "registry.k8s.io/pause:3.10",
                                            "resources": {"requests": req, "limits": req}}]}
                    if side in MINI_SIDES:
                        a = {"mini-scheduler.io/gang": app,
                             "mini-scheduler.io/min-member": str(minima[0])}
                        if path:
                            a["mini-scheduler.io/gang-path"] = "/".join(path)
                        meta["annotations"] = a
                    elif side == "kube":
                        spec["schedulingGroup"] = {"podGroupName": app}
                    elif side == "volcano":
                        meta["annotations"] = {"scheduling.k8s.io/group-name": app}
                    pods.append({"apiVersion": "v1", "kind": "Pod", "metadata": meta, "spec": spec})
            descend(0, [])
    return groups, pods, apps
