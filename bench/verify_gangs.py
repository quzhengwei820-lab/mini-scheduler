"""Before interpreting performance, verify no early bindings with one missing Pod."""
import json
import secrets
import time

from cluster import NS, PG, PODS, client, req
from load import workload
from run import Scheduler


def verify(side, nested=False):
    tag = "verify" + secrets.token_hex(4)
    groups, pods, _ = workload("smoke", side, tag)
    # One root with two workers x two roles x two Pods. The flat control requires all eight.
    pods = pods[:8]
    url = PODS + "?labelSelector=run%3D" + tag
    group_url = None
    if groups:
        pg = groups[0]
        if side == "kube":
            pg["spec"]["schedulingPolicy"]["gang"]["minCount"] = 8
        else:
            pg["spec"]["minMember"] = 8
        pg_url = PG[side] + f"/namespaces/{NS}/podgroups"
        req("POST", pg_url, pg)
        group_url = pg_url + "/" + pg["metadata"]["name"]
    else:
        for i, p in enumerate(pods):
            annotations = p["metadata"]["annotations"]
            annotations["mini-scheduler.io/min-member"] = "1" if nested else "8"
            if nested:
                annotations["mini-scheduler.io/gang-path"] = f"set:2/w{i//4}:2/r{i//2%2}:2"
    scheduler = Scheduler(side, False, tag)
    try:
        for p in pods[:-1]:
            req("POST", PODS, p)
        time.sleep(4)

        def bound():
            return sum(bool(p["spec"].get("nodeName")) for p in req("GET", url)["items"])

        early = bound()
        req("POST", PODS, pods[-1])
        deadline = time.monotonic() + 35
        while bound() < 8 and time.monotonic() < deadline:
            time.sleep(.15)
        result = dict(side=side, nested=nested, before_last=early, after_last=bound())
        print(json.dumps(result), flush=True)
        if early or result["after_last"] != 8:
            raise RuntimeError("gang check failed")
    finally:
        scheduler.stop()
        req("DELETE", url+"&gracePeriodSeconds=0")
        if group_url:
            req("DELETE", group_url, allowed=(200,202,404))


if __name__ == "__main__":
    with client():
        for s in ("mini", "volcano", "kube"):
            verify(s)
        verify("mini", True)
