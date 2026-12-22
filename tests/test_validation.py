import math
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from cramjam import snappy

from perf_compare_ch_vm import case_context, make_context
from scripts import dashboard_data, signals
from scripts.promql_cases import CASES
from scripts.range_query import compare
from scripts.reference import Reference, write_source
from scripts.remote_write import prepare


class SourceTests(unittest.TestCase):
    def test_split_and_reset(self):
        args = SimpleNamespace(series=5, samples_per_series=4, t0=100, step_sec=1,
                               query_mode="all", labels_per_series=3, profile="mixed-v1")
        ctx = make_context(args)
        self.assertEqual(signals.layout(5, args.profile), (3, 2))
        for fn in ("rate", "irate", "increase", "resets", "delta", "deriv"):
            selected, kind = case_context(ctx, args.profile, CASES[fn])
            count = 3 if fn in ("delta", "deriv") else 2
            self.assertEqual(selected.series, count)
            self.assertEqual(kind == "counter", count == 2)
            self.assertEqual("bench_counter_total" in selected.selector, count == 2)
        self.assertEqual(signals.sample(10007, True), 0)
        self.assertGreater(signals.sample(37, True) - signals.sample(36, True), 1)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            meta = prepare(root, 5, 4, 5, 4, 100000, 1000, "bench_metric", profile=args.profile)
            payload = bytes(snappy.decompress_raw((root / "payload.bin").read_bytes()))
            self.assertEqual(meta["samples"], 20)
            self.assertEqual(payload.count(b"bench_counter_total"), 2)
            self.assertEqual(payload.count(b"bench_metric"), 3)
            write_source(root / "source.om", ctx, args, [CASES["rate"], CASES["delta"]])
            self.assertEqual(len((root / "source.om").read_text().splitlines()), 21)

    def test_reference_chunk_boundary(self):
        ref = Reference.__new__(Reference)
        ref.endpoint = Mock()
        def fetch(expr, first, last, step):
            return 0, [{"metric": {}, "values": [[i, "1"] for i in range(first, last+1, step)]}]
        ref.endpoint.fetch.side_effect = fetch
        rows = ref.fetch("m", 10, 30013, 3)
        self.assertEqual([t for t, _ in rows[0]["values"]], list(range(10, 30014, 3)))
        self.assertEqual(ref.endpoint.fetch.call_count, 2)


class ReferenceTests(unittest.TestCase):
    def check(self, fn, ch, vm, ref, *, named=False, window=0, invalid=False):
        ctx = SimpleNamespace(start=0, end=len(ch) - (not window), selector='m{instance="i-0"}',
                              step_sec=1, series=1)
        def rows(values, retain=False):
            metric = {"instance": "i-0"}
            if retain:
                metric["__name__"] = signals.GAUGE
            return [{"metric": metric, "values": list(enumerate(values, int(bool(window))))}]
        self.info = {}
        return compare(rows(ch), rows(vm, named), ctx, fn, 1, window, 1e-6, 1e-4,
                       reference=rows(ref), diagnostics=self.info, tan_input=2e-10, invalid_input=invalid)

    def test_only_name_is_ignored_for_numeric_check(self):
        self.assertEqual(self.check("ceil", [1], [1], [1], named=True), "label_diff")
        self.assertEqual(self.info["vm_ref"], "labels")
        self.assertEqual(self.info["value_bad"], 0)
        for fn in ("ceil", "abs"):
            with self.assertRaises(ValueError):
                self.check(fn, [1], [2], [1], named=True)
        with self.assertRaises(ValueError):
            self.check("abs", [1], [1], [1], named=True)

    def test_common_error_fails(self):
        with self.assertRaises(ValueError):
            self.check("floor", [2], [2], [1])
        self.assertEqual((self.info["ch_bad"], self.info["vm_bad"]), (1, 1))

    def test_known_algorithm_is_checked_at_every_point(self):
        self.assertEqual(self.check("rate", [0.5, 1], [1, 1], [0.5, 1], window=2), "semantic_diff")
        self.assertEqual([self.info[k] for k in ("early_points", "early_bad", "full_points", "full_bad")],
                         [1, 1, 1, 0])
        with self.assertRaises(ValueError):
            self.check("rate", [0.5, 1], [1, 1.2], [0.5, 1], window=2)
        self.assertEqual(self.check("irate", [1], [0], [1], invalid=True, window=2), "invalid_input")

    def test_precision_only_near_tangent_poles(self):
        x = 98.96007919009847
        a, b = math.tan(x), math.tan(98.96007919)
        self.assertEqual(self.check("tan", [a], [b], [a]), "precision_diff")
        for fn, vm in (("tan", a + 2), ("sin", b)):
            with self.assertRaises(ValueError):
                self.check(fn, [a], [vm], [a])

    def test_projection_keeps_unranked_diagnostics(self):
        rows = [dict(func="rate", step=15, window=60, status=s, input_series=2,
                     ch_ms=10, vm_ms=1, early_bad=5, vm_bad=8)
                for s in dashboard_data.STATUSES]
        rec = dict(run="demo", queries=rows, query_mode="all", samples_per_series=20,
                   total_samples=100, reference_version="3.8.0")
        result = dashboard_data.project(rec)
        for row in result["cells"]:
            self.assertEqual(row["logical_samples"], 40)
            self.assertEqual(row["ratio"] is not None, row["status"] == "passed")
            self.assertEqual(row["early_bad"], 5)
            self.assertEqual(result["runs"][0][row["status"]], 1)

    def test_absence_ignores_only_pre_data_points(self):
        ctx = SimpleNamespace(start=0, end=10, step_sec=1, selector="m", series=1)
        before = [{"metric": {"job": "bench"}, "values": [[-10, 1]]}]
        self.assertEqual(compare(before, [], ctx, "absent_over_time", 10, 10, 0, 0, reference=[]), "passed")
        with self.assertRaises(ValueError):
            compare(before, [], ctx, "absent_over_time", 10, 10, 0, 0, reference=[
                {"metric": {}, "values": [[0, 1]]}])

    def test_reset_on_first_point_in_window(self):
        ctx = SimpleNamespace(start=0, end=10008, step_sec=1, selector="m", series=1)
        def row(value):
            return [{"metric": {"instance": "i-0"}, "values": [[0, 0], [10008, value]]}]
        self.assertEqual(compare(row(0), row(1), ctx, "resets", 10008, 2, 0, 0,
                                 reference=row(0)), "semantic_diff")
        with self.assertRaises(ValueError):
            compare(row(0), row(2), ctx, "resets", 10008, 2, 0, 0, reference=row(0))

    def test_timing_phase_preserves_grid_and_data_origin(self):
        from perf_compare_ch_vm import window_context
        ctx = make_context(SimpleNamespace(series=2, samples_per_series=1000, t0=10,
                                           step_sec=1, query_mode="single"))
        rate = CASES["rate"]
        self.assertIsNone(window_context(ctx, rate, 60, 60, "partial"))
        partial = window_context(ctx, rate, 60, 301, "partial")
        complete = window_context(ctx, rate, 60, 301, "complete")
        self.assertEqual((partial.eval_start, partial.end), (70, 310))
        self.assertEqual((complete.eval_start, complete.start), (370, 10))
        self.assertIsNone(window_context(ctx, rate, 60, 3600, "complete"))
        self.assertIs(window_context(ctx, CASES["ceil"], 60, 0, "partial"), ctx)

    def test_review_is_bound_to_history_and_cannot_enable_ranking(self):
        import hashlib
        import json
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            path = Path(tmp) / 'run.json'
            path.write_text(json.dumps(dict(run="r", queries=[dict(func="rate", step=1, window=3,
                status="failed", ch_ms=1, vm_ms=2)])))
            sidecar = path.parent / 'reviews' / path.name
            sidecar.parent.mkdir()
            data = dict.fromkeys(dashboard_data.CHECK_FIELDS.split(), 0)
            data.update(func="rate", step=1, window=3, ch_ref="pass", vm_ref="values",
                        input_kind="counter", status="semantic_diff")
            review = dict(sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                          reference_version="3.8.0", checks=[data])
            sidecar.write_text(json.dumps(review))
            cell = dashboard_data.project(dashboard_data.reviewed_record(path))["cells"][0]
            self.assertEqual(cell["status"], "semantic_diff")
            self.assertIsNone(cell["ratio"])
            self.assertEqual(json.loads(path.read_text())["queries"][0]["status"], "failed")
            data["status"] = "passed"
            sidecar.write_text(json.dumps(review))
            with self.assertRaises(ValueError):
                dashboard_data.reviewed_record(path)
            data["status"] = "semantic_diff"
            sidecar.write_text(json.dumps(review))
            path.write_text(path.read_text() + " ")
            with self.assertRaises(ValueError):
                dashboard_data.reviewed_record(path)

    def test_idle_socket_is_retired_without_replaying_requests(self):
        from unittest.mock import patch
        from scripts.range_query import Endpoint
        endpoint = Endpoint("http://localhost")
        endpoint.conn = Mock()
        response = endpoint.conn.getresponse.return_value
        response.status = 200
        response.read.return_value = b'{"status":"success","data":{"resultType":"matrix","result":[]}}'
        endpoint.last_read = 1
        with patch("scripts.range_query.time.monotonic", return_value=20):
            endpoint.fetch("m", 0, 0, 1)
        endpoint.conn.close.assert_called_once()
        endpoint.conn.request.assert_called_once()

    def test_failed_reference_cannot_be_ranked(self):
        from scripts.range_query import measure
        ref = Mock()
        ref.fetch.side_effect = OSError("offline")
        ctx = SimpleNamespace(start=10, end=20)
        result = measure([Mock(), Mock()], ("m", "m"), ctx, "abs", 1, 0,
                         SimpleNamespace(correctness=True, no_bench=False, iters=3), ref=ref)
        self.assertEqual(result["status"], "failed")
        self.assertIn("Prometheus reference", result["error"])
        self.assertIsNone(result["winner"])

    def test_predict_linear_needs_two_source_samples(self):
        ctx = SimpleNamespace(start=10, end=55, step_sec=20, selector='m{instance="i-0"}', series=1)
        self.assertEqual(CASES["predict_linear"].start(ctx, 15, 60), 40)
        rows = [{"metric": {"instance": "i-0"}, "values": [[40, 1], [55, 2]]}]
        self.assertEqual(compare(rows, rows, ctx, "predict_linear", 15, 60, 0, 0, reference=rows), "passed")
        with self.assertRaises(ValueError):
            compare(rows, [{"metric": {"instance": "i-0"}, "values": [[55, 2]]}], ctx,
                    "predict_linear", 15, 60, 0, 0, reference=rows)
