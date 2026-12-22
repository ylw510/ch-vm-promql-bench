import json
import unittest
from types import SimpleNamespace
from unittest.mock import Mock

from perf_compare_ch_vm import DEFAULT_CONFIGS, validate_vm_grid_limits
from scripts.dashboard_data import cell_row
from scripts.promql_cases import CASES, query_grid, select_cases
from scripts.range_query import Endpoint, compare, measure
from scripts.record_bench_history import summarize


class CatalogTests(unittest.TestCase):
    def test_legacy_names_and_selection(self):
        old = select_cases(only="timeSeriesCountOverTimeToGrid, changes, abs")
        self.assertEqual([case.name for case in old], ["count_over_time", "changes", "abs"])
        self.assertEqual(old[1].expressions("m", 60), ("changes(m[60s])", "changes_prometheus(m[60s])"))
        self.assertEqual(CASES["quantile_over_time"].expressions("m", 60)[0], "quantile_over_time(0.5, m[60s])")
        self.assertEqual(CASES["predict_linear"].expressions("m", 60)[0], "predict_linear(m[60s], 60)")
        for bad in ("", "not_a_case", "abs,,sum", "count_over_time,timeSeriesCountOverTimeToGrid"):
            with self.assertRaises(ValueError):
                select_cases(only=bad)

    def test_grid_and_rendering(self):
        grid = list(query_grid(DEFAULT_CONFIGS, select_cases()))
        self.assertEqual(len(set(grid)), len(grid))
        self.assertEqual(sum(case.family == "legacy" for case, _, _ in grid), 140)
        self.assertEqual([(s, w) for c, s, w in grid if c.name == "abs"], [(60, 0), (15, 0)])
        self.assertEqual(sum(c.name == "rate" for c, _, _ in grid), 7)
        self.assertEqual(len(select_cases("extended")) + len(select_cases("legacy")), len(CASES))
        for case, _, window in grid:
            for expr in case.expressions('m{job="bench"}', window):
                self.assertIn('m{job="bench"}', expr)
                self.assertEqual("[" in expr, case.windowed)
        self.assertEqual(CASES["topk"].expressions("m", 0)[0], "topk by (job) (3, m)")
        self.assertIn('"$1"', CASES["label_replace"].expressions("m", 0)[0])

    def test_grid_limit_uses_only_selected_case(self):
        ctx = SimpleNamespace(start=0, end=499999, step_sec=1, configs=[(1, 60)])
        self.assertFalse(validate_vm_grid_limits(ctx, select_cases("math")))
        self.assertTrue(validate_vm_grid_limits(ctx, select_cases("legacy")))

    def test_resolution_on_large_clickhouse_requests_only(self):
        for vm in (True, False):
            ep = Endpoint("http://localhost", vm)
            ep.conn = Mock(sock=None)
            ep.conn.getresponse.return_value.status = 200
            ep.conn.getresponse.return_value.read.return_value = json.dumps(
                dict(status="success", data=dict(resultType="matrix", result=[]))).encode()
            for n in (11000, 11001):
                ep.fetch("q", 0, (n - 1) * 15, 15)
                path = ep.conn.request.call_args.args[1]
                self.assertEqual("promql_max_points_per_series=11001" in path, n > 11000 and not vm)


class ValidationTests(unittest.TestCase):
    ctx = SimpleNamespace(start=0, end=60, step_sec=15, selector='m{job="bench"}', series=4)

    @staticmethod
    def row(name, times, value=1):
        return {"metric": {"instance": name}, "values": [[t, value] for t in times]}

    def compare(self, fn, a, b, window=0):
        compare(a, b, self.ctx, fn, 15, window, 1e-6, 1e-4)

    def test_aggregations_and_instant_grid(self):
        group = [self.row("group", range(0, 61, 15), 4)]
        self.compare("count", group, group)
        with self.assertRaises(ValueError):
            self.compare("abs", group, group)
        for bad in ([self.row("group", [0, 60], 4)], [self.row("group", range(0, 61, 15), 3)]):
            with self.assertRaises(ValueError):
                self.compare("count", bad, bad)

    def test_topk_membership_can_change(self):
        rows = [self.row("a", [0]), self.row("b", [15, 30, 45, 60]),
                self.row("c", range(0, 61, 15)), self.row("d", range(0, 61, 15))]
        self.compare("topk", rows, rows[::-1])
        with self.assertRaises(ValueError):
            self.compare("bottomk", rows[1:], rows[1:])

    def test_two_sample_start_and_missing_points(self):
        rows = [self.row(str(i), [15, 30, 45, 60]) for i in range(4)]
        self.compare("irate", rows, rows, 60)
        rows[0]["values"].pop(1)
        with self.assertRaises(ValueError):
            self.compare("irate", rows, rows, 60)
        self.assertEqual(CASES["rate"].start(self.ctx, 60, 300), 60)

    def test_failed_warmup_keeps_unranked_diagnostics(self):
        args = SimpleNamespace(correctness=True, no_bench=False, iters=2, rel_tol=1e-6, abs_tol=1e-4)
        good = [self.row("group", range(0, 61, 15), 4)]
        bad = [self.row("group", range(0, 61, 15), 3)]
        endpoints = [Mock(), Mock()]
        endpoints[0].fetch.return_value = (1, good)
        endpoints[1].fetch.side_effect = [(2, bad), (2, good), (3, good)]
        result = measure(endpoints, ["q", "q"], self.ctx, "count", 15, 0, args)
        self.assertEqual(result["status"], "failed")
        self.assertIsNone(result["winner"])
        self.assertEqual(result["vm_ms"], 2.5)
        cell = dict(func="count", family="aggregate", step=15, window=0, **result)
        rec = dict(run="example", queries=[cell])
        self.assertIsNone(summarize(rec)["ch_query_median_ms"])
        row = cell_row(rec, cell)
        self.assertIsNone(row["ratio"])
        self.assertEqual(row["family"], "aggregate")
        self.assertEqual(row["window"], 0)
