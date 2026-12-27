"""Offline checks for the three adapters and their common workload dimensions."""
from collections import Counter
import os
import shlex
import unittest
from unittest.mock import patch

os.environ.setdefault("BENCH_DIR", "/tmp")
os.environ.setdefault("BENCH_NAME", "mini-sat-test")
from audit import comparison_keys
from load import workload
from run import Scheduler
from refill import window


class WorkloadTest(unittest.TestCase):
    def test_matched_pods(self):
        for case, sizes in (("train", [1000]), ("inference", [20]*50),
                            ("mixed-gpu", [500]+[20]*25), ("pressure", [20]*200), ("steady", [20]*100)):
            baseline = None
            for side in ("mini", "baseline", "volcano", "kube"):
                groups, pods, apps = workload(case, side, "trial")
                self.assertEqual(list(map(len, apps.values())), sizes)
                self.assertEqual(len(pods), sum(sizes))
                self.assertEqual(len(groups), 0 if side in ("mini","baseline") else len(sizes))
                requests = []
                for p in pods:
                    spec = p["spec"]
                    req = spec["containers"][0]["resources"]["requests"]
                    self.assertEqual("nvidia.com/gpu" in req, case=="mixed-gpu")
                    requests.append((p["metadata"]["name"], spec["nodeSelector"], req))
                if baseline is not None:
                    self.assertEqual(requests, baseline)
                baseline = requests

    def test_same_mini_inputs(self):
        for case in ("steady", "inference", "train", "mixed-gpu", "flow1000", "ark", "flow-topo", "ark-topo"):
            for side in ("baseline", "serial"):
                self.assertEqual(workload(case, "mini", "trial"), workload(case, side, "trial"))

    def test_binding_comparison_changes_only_worker_count(self):
        def command(side):
            with patch("run.docker") as execute:
                Scheduler(side, False, "trial")
                return shlex.split(execute.call_args.args[-1].split("exec ", 1)[1].split(" >", 1)[0])

        current = command("mini")
        self.assertEqual(current[0], "/bench/mini")
        self.assertEqual(command("baseline"), ["/bench/baseline", *current[1:]])
        self.assertEqual(command("serial"), [*current, "--bind-workers=1"])
        self.assertIn("--kube-api-qps=1000", current)
        self.assertIn("--kube-api-burst=2000", current)
        self.assertEqual(len(comparison_keys()), 33)

    def test_refill(self):
        ends = [i / 100 for i in range(1, 2001)]
        posts = [-1] * 600 + [i / 100 for i in range(1, 1401)]
        self.assertEqual(window(posts, ends), dict(min_pending=200, window_s=16, window_rate=100))
        with self.assertRaises(ValueError):
            window([-1] * 600 + [7] * 1400, ends)

    def test_flow_and_ark(self):
        for case, n, count, size, sample in (
            ("flow500", 500, 100, 5, "c0:10/c0:5"),
            ("flow1000", 1000, 100, 10, "c0:10/c0:10"),
            ("ark", 1000, 500, 2, "c0:1/c0:2/c0:2"),
        ):
            _, pods, _ = workload(case, "mini", "test")
            self.assertEqual(len(pods), n)
            paths = Counter((p["metadata"]["labels"]["app"],
                             p["metadata"]["annotations"]["mini-scheduler.io/gang-path"]) for p in pods)
            self.assertEqual(len(paths), count)
            self.assertEqual(paths["test-a00",sample],size)
            self.assertEqual(set(paths.values()),{size})
            for other in ("volcano","kube"):
                with self.assertRaises(ValueError):
                    workload(case, other, "test")


if __name__ == "__main__":
    unittest.main()
