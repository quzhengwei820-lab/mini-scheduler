"""Recheck benchmark JSON against per-Pod watch observations, without cluster access."""
from collections import Counter
import csv
import gzip
import json
import math
from pathlib import Path
import statistics

from refill import window


def comparison_keys():
    # Four balanced refill rotations, three paired inference rotations,
    # and one old/new functionality check for each remaining workload.
    keys = {("refill", "steady", side, i) for side in ("baseline", "mini", "volcano", "kube")
            for i in range(1, 5)}
    keys.update(("backlog", "inference", side, i) for side in ("baseline", "serial", "mini")
                for i in range(1, 4))
    keys.update(("backlog", case, side, 1) for case in ("train", "flow-topo", "ark-topo", "mixed-gpu")
                for side in ("baseline", "mini"))
    return keys


def audit(folder, comparison=False):
    seen = set()
    invalid, total = 0, 0
    gates = folder / "checks.jsonl"
    if comparison and not gates.exists():
        raise ValueError("missing gang checks")
    if gates.exists():
        checks = [json.loads(line) for line in gates.read_text().splitlines()]
        if {(r["side"], r["nested"]) for r in checks} != {
            ("mini", False), ("volcano", False), ("kube", False), ("mini", True)
        } or any(r["before_last"] or r["after_last"] != 8 for r in checks):
            raise ValueError("incomplete or failed gang check")
    nodes = {f"kwok-{i}-{j}-{k}" for i in range(2) for j in range(10) for k in range(10)}
    for line in (folder / "runs.jsonl").read_text().splitlines():
        r = json.loads(line)
        if "invalid" in r:
            invalid += 1
            continue
        key = r["mode"], r["case"], r["side"], r["round"]
        if key in seen:
            raise ValueError(f"duplicate trial {key}")
        seen.add(key)
        with gzip.open(folder / (r["tag"]+".csv.gz"), "rt") as stream:
            pods = list(csv.DictReader(stream))
        if not (len(pods) == len({p["pod"] for p in pods}) == r["bound"] == r["n"]):
            raise ValueError(f"mismatching counts for {key}")
        total += len(pods)
        if r["apf_rejects"] or r["off_kwok"] or r["watch_errors"] or abs(r["sleep_s"]) > 1:
            raise ValueError(f"invalid trial included {key}")
        used = Counter(p["node"] for p in pods)
        limit = 8 if r["case"] == "mixed-gpu" else 64
        if used.keys() - nodes or max(used.values()) > limit:
            raise ValueError(f"unexpected placement or node overcommit {key}")
        end = max(float(p["bind_s"]) for p in pods)
        start = max(float(p["create_s"]) for p in pods)
        if r["mode"] == "backlog" and (r["bound_at_last_post"] or start > 0 or min(float(p["bind_s"]) for p in pods)<0):
            raise ValueError(f"incomplete preload {key}")
        apps = {}
        for p in pods:
            name = p["pod"].rsplit("-p",1)[0]
            apps.setdefault(name, []).append(p)
        if comparison:
            shape = {"inference": [20]*50, "steady": [20]*100, "train": [1000],
                     "flow-topo": [1000], "ark-topo": [20]*50, "mixed-gpu": [20]*25+[500]}
            if sorted(map(len, apps.values())) != shape[r["case"]]:
                raise ValueError(f"unexpected application sizes for {key}")
        delays = [max(float(p["bind_s"]) for p in group)-max(float(p["create_s"]) for p in group)
                  for group in apps.values()]
        if r["case"].endswith("-topo"):
            if any({int(p["node"].split("-")[1]) for p in group} != {int(app.rsplit("-a",1)[1])%2}
                   for app, group in apps.items()):
                raise ValueError(f"S2 split {key}")
        created = [float(p["create_s"]) for p in pods]
        bound = [float(p["bind_s"]) for p in pods]
        waits = sorted(b-c for b, c in zip(bound, created))
        if r["mode"] == "refill":
            observed_window = window(created, bound)
            if not math.isclose(observed_window["window_rate"], r["window_rate"], rel_tol=2e-6):
                raise ValueError(f"refill rate differs for {key}")
            if observed_window["min_pending"] != r["min_pending"] or not math.isclose(
                    observed_window["window_s"], r["window_s"], abs_tol=2e-6):
                raise ValueError(f"refill backlog differs for {key}")
        for field, observed in [("pod_p50",statistics.median(waits)),
                                ("pod_p99",waits[math.ceil(.99*len(waits))-1]),
                                ("first_bind_s",min(bound)), ("elapsed_s",end), ("after_create_s",end-start),
                                ("app_p50",statistics.median(delays)), ("app_max",max(delays)),
                                ("throughput",len(pods)/end)]:
            if not math.isclose(observed, r[field], abs_tol=2e-6, rel_tol=2e-6):
                raise ValueError(f"{key} {field} differs: {observed} vs {r[field]}")
    if comparison and seen != comparison_keys():
        raise ValueError(f"missing or unexpected trials: {sorted(seen ^ comparison_keys())}")
    print(f"Verified {total:,} bindings in {len(seen)} trials. Excluded {invalid} invalid trials.")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("folder", type=Path)
    parser.add_argument("--comparison", action="store_true", help="require the full old/new Mini comparison")
    args = parser.parse_args()
    audit(args.folder, args.comparison)
