import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from cramjam import snappy
from scripts.range_query import compare, measure, Endpoint, full_scan
from unittest.mock import Mock
from scripts.remote_write import prepare, varint, encode_label
from scripts.record_bench_history import summarize


class ComparisonTests(unittest.TestCase):
    ctx = SimpleNamespace(start=10, end=12, selector='m{instance="a"}', step_sec=1, series=1)

    @staticmethod
    def series(stamps=(10, 11, 12), instance="a", value=1):
        return {"metric": {"instance": instance}, "values": [[t, value] for t in stamps]}

    def check(self, a, b):
        compare(a, b, self.ctx, "sum_over_time", 1, 2, 1e-6, 1e-4)

    def test_bad_grids(self):
        row = self.series()
        for bad in [[], [self.series((13, 14))], [self.series((10, 12))],
                    [self.series((10, 11, 11, 12))], [row, row], [self.series(instance="b")],
                    [self.series(value="NaN")], [self.series(value=None)], [self.series(value=2)]]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.check([row], bad)
        with self.assertRaises(ValueError):
            self.check([], [])
        self.check([self.series((8, 9, 10, 11, 12))], [row])

    def test_http_diagnostics(self):
        for vm in (True, False):
            endpoint = Endpoint("http://localhost:1", vm=vm)
            endpoint.conn = Mock()
            response = endpoint.conn.getresponse.return_value
            response.status = 200
            response.read.return_value = json.dumps({
                "status": "success", "data": {"resultType": "matrix", "result": []},
                "stats": {"executionTimeMsec": 0},
            }).encode()
            endpoint.fetch("q", 10, 12, 1)
            request = endpoint.conn.request.call_args
            self.assertNotIn("query_id=", request.args[1])
            if vm:
                self.assertEqual(endpoint.diagnostic, 0)
            else:
                self.assertEqual(request.kwargs["headers"]["X-ClickHouse-Query-Id"], endpoint.diagnostic)

    def test_both_engines_missing_the_same_data(self):
        ctx = SimpleNamespace(samples_per_series=3, step_sec=1, start=10, total_samples=6)
        args = SimpleNamespace(correctness=True, no_bench=False, iters=1, rel_tol=0, abs_tol=0)
        endpoint = SimpleNamespace(fetch=lambda *a: (1, [{"metric": {}, "values": [[12, "5"]]}]))
        result = full_scan([endpoint, endpoint], ctx, args, "count_over_time")
        self.assertEqual(result["status"], "failed")
        self.assertIn("expected 6", result["error"])

    def test_multi(self):
        self.ctx = SimpleNamespace(start=10, end=12, selector="m", step_sec=1, series=2)
        a, b = self.series(), self.series(instance="b", value=3)
        self.check([a,b], [b,a])
        with self.assertRaises(ValueError):
            self.check([a,b], [self.series(value=2), self.series(instance="b",value=2)])

    def test_median_and_failed_iteration(self):
        def endpoints(bad=False):
            def endpoint(scale):
                it = iter([0, 1, 3, 8])
                def fetch(*args):
                    t = next(it)
                    return t * scale, [self.series(value=scale if t==8 and bad else 1)]
                return SimpleNamespace(fetch=fetch)
            return [endpoint(1), endpoint(2)]
        args = SimpleNamespace(correctness=True, iters=3, no_bench=False, rel_tol=0, abs_tol=0)
        def run(bad=False):
            return measure(endpoints(bad), ["x","x"], self.ctx, "count_over_time", 1, 2, args)
        self.assertEqual(run()["ch_ms"], 3)
        self.assertIsNone(run(True)["winner"])
        args.correctness = False
        cell = run()
        self.assertIsNone(cell["winner"])
        self.assertIsNone(summarize({"queries":[cell]})["ch_query_median_ms"])


class GeneratorTests(unittest.TestCase):
    def test_partial_groups_and_order(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            dest = Path(tmp)
            prepare(dest, 3, 5, 2, 2, 100000, 1000, "m")
            requests = json.loads((dest / "manifest.json").read_text())["requests"]
            data = (dest / "payload.bin").read_bytes()
            self.assertEqual([r["samples"] for r in requests], [4, 2, 4, 2, 2, 1])
            for i, r in enumerate(requests):
                self.assertEqual(r["group"], i % 2)
                body = bytes(snappy.decompress_raw(data[r["offset"]:r["offset"]+r["size"]]))
                for index in range(3):
                    self.assertEqual(encode_label("instance",f"i-{index}") in body, index//2==i%2)
                self.assertIn(b"\x10" + varint(100000+2000*(i//2)), body)


if __name__ == "__main__":
    unittest.main()
