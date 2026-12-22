import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from xml.etree import ElementTree

import perf_compare_ch_vm as bench
from scripts import dashboard_data as data, phase_cpu, phase_exporter, record_bench_history as history

ROOT = Path(__file__).resolve().parents[1]


class DashboardTests(unittest.TestCase):
    def setUp(self):
        self.cell = dict(func="count_over_time", step=60, window=300, status="passed",
                         ch_ms=12, vm_ms=0.5, ch_query_ids=["a", "b", "c"],
                         ch_query_log=[dict(read_rows=10906, cpu_us=0), None, dict(read_rows=10908, cpu_us=40)])
        self.record = dict(run="test", queries=[self.cell], query_mode="single", series=100000,
                           samples_per_series=1000, total_samples=100000000, timing="HTTP", iters=5,
                           dataset={"sha256": "abc", "step_ms": 15000}, workers=4, rate_limit=0)

    def test_defaults_without_writing(self):
        with patch.object(sys, "argv", ["bench", "--skip-start", "--no-bench"]), \
             patch.object(bench, "clickhouse_version"), patch.object(bench, "vm_version"), \
             patch.object(bench, "write_last_run") as save:
            self.assertEqual(bench.main(), 0)
            row = save.call_args.args[0]
            self.assertEqual((row["series"], row["samples_per_series"], row["total_samples"]),
                             (500, 2000000, 1000000000))
        xml = ElementTree.parse(ROOT / "docker/clickhouse/users.d/async_insert.xml")
        self.assertEqual(int(xml.findtext(".//async_insert_max_data_size")), 10 * 1024**2)

    def test_missing_logs_and_zero(self):
        row = data.cell_row(self.record, self.cell)
        self.assertEqual((row["log_count"], row["expected_logs"]), (2, 3))
        self.assertEqual((row["read_amp"], row["cpu_us"], row["ratio"]), (10.907, 20, 24))
        self.assertIsNone(row["os_read_bytes"])
        self.assertIsNone(data.cell_row(self.record, dict(self.cell, vm_ms=0))["ratio"])
        full = data.cell_row(self.record, dict(self.cell, func="full_count_over_time"))
        self.assertEqual(full["logical_samples"], 100000000)
        self.assertEqual(full["scenario"], "full_scan")

    def test_unverified_cells(self):
        for status in ("failed", "unchecked", "legacy"):
            cell = dict(self.cell, status=status, error="label mismatch: private query")
            if status == "legacy":
                del cell["status"]
            rec = dict(self.record, queries=[cell])
            self.assertIsNone(data.cell_row(rec, cell)["ratio"])
            self.assertIsNone(history.summarize(rec)["ch_query_median_ms"])
            lines = "\n".join(data.gauges(rec, phase_exporter._esc))
            self.assertIn(f'status="{status}"}} 1', lines)
            self.assertNotIn("private query", lines)
            self.assertNotIn("query_median_ratio", lines)

    def test_compatibility(self):
        def keys(**changes):
            row = data.project(dict(self.record, **changes))["runs"][0]
            return row["load_id"], row["query_key"]
        self.assertEqual(keys(dataset=None), ("", ""))
        a, b = keys()
        self.assertNotEqual(a, keys(workers=2)[0])
        self.assertNotEqual(b, keys(query_mode="all")[1])
        self.assertNotEqual(b, keys(iters=2)[1])
        self.assertEqual(keys(ch_version="new"), (a, b))

    def test_empty_snapshot_and_reload(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            data.snapshots(folder, [])
            rows = folder / "cells.jsonl"
            self.assertEqual(len(rows.read_text().splitlines()), 2)
            data.snapshots(folder, [self.record])
            names, types, values = map(json.loads, rows.read_text().splitlines())
            self.assertEqual(len(names), len(types))
            self.assertEqual(dict(zip(names, values))["read_amp"], 10.907)

    def test_phase_counter(self):
        start = dict(ts=1, cpu_us=100)
        end = dict(ts=1.5, cpu_us=1000100)
        self.assertEqual(phase_cpu.cost(start, end, 2000000)["cpu_per_million"], 0.5)
        self.assertEqual(phase_cpu.cost(start, end)["avg_cores"], 2)
        self.assertFalse(phase_cpu.cost(start, dict(ts=2, cpu_us=0)))
        self.assertFalse(phase_cpu.cost(start, dict(ts=2)))
        with patch.object(history, "regions", return_value=[("clickhouse", "insert", start, end)]), \
             patch.object(history, "prom_query_range") as fetch:
            stats = history.collect_resources()["clickhouse"]["insert"]
            self.assertIsNone(stats["mem_peak"])
            self.assertEqual(stats["cpu_seconds"], 1)
            fetch.assert_not_called()

    def test_live_intervals_and_dashboard_identity(self):
        dirs = ROOT / "docker/grafana/dashboards"
        boards = [json.loads(p.read_text()) for p in dirs.glob("*.json")]
        self.assertEqual(len({b["uid"] for b in boards}), len(boards))
        self.assertIn("ch-vm-rollup", {b["uid"] for b in boards})
        for b in boards:
            self.assertEqual(len(b["panels"]), len({p["id"] for p in b["panels"]}))
            self.assertIn(b["refresh"], ("", "5s"))
        self.assertIn("scrape_interval: 5s", (ROOT / "docker/prometheus/prometheus.yml").read_text())
        self.assertIn("--housekeeping_interval=5s", (ROOT / "docker-compose.yml").read_text())
