import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scripts.rollup.__main__ import LiveGrid, assemble, digest, history, resume_run
from scripts.rollup.cases import AVG, FAMILIES, HIT_INPUTS, PROFILES, REQUESTS, Query, catalogue
from scripts.rollup.measure import compare, matrix, vm_delta, wave
from scripts.rollup.snapshot import NUM, TEXT, prepare, publish, record_case

ROOT = Path(__file__).resolve().parents[1]
END = 1_800_000_000


class RollupWorkloads(unittest.TestCase):
    def test_standard_plan_from_other_directory(self):
        with tempfile.TemporaryDirectory() as cwd:
            cmd = [ROOT/"run.sh", "--rollup", "--list", "--standard"]
            result = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, check=True,
                                    env=dict(os.environ, CH_VERSION="legacy"))
            self.assertFalse(list(Path(cwd).iterdir()))
        sizes = [line for line in result.stdout.splitlines() if line.endswith(" cases")]
        self.assertEqual(sizes, ["A 1000 1 86400 86400000 81 cases", "B 10000 15 86400 57600000 81 cases",
                                 "C 100000 15 86400 576000000 81 cases", "D 1000000 15 21600 1440000000 81 cases"])
        expected = {f"{family}{i}" for family, n in zip("CHSZKERP", (4, 5, 7, 6, 7, 7, 7, 6))
                    for i in range(1, n+1)}
        blocks = {p: [] for p in PROFILES}
        for line in result.stdout.splitlines():
            if line.endswith(" cases"):
                profile = line.split()[0]
            else:
                name, workers = line.split()[:2]
                blocks[profile].append((name, int(workers)))
        for block in blocks.values():
            self.assertEqual({n.split(".")[0] for n, _ in block}, expected)
            self.assertEqual(len(set(block)), 81)
            self.assertEqual(block, blocks["A"])
            self.assertEqual(list(dict.fromkeys(n[0] for n, _ in block)), list(FAMILIES))
            for i in range(1,7):
                self.assertEqual([w for n, w in block if n == f"P{i}"], [1,4,8,16])
        default = subprocess.run(cmd[:-1], capture_output=True, text=True, check=True)
        self.assertEqual([s.partition(" Query(")[0] for s in default.stdout.splitlines()],
                         [s.partition(" Query(")[0] for s in result.stdout.splitlines()])

    def test_resume_verifies_binary_identity_and_rejects_complete_runs(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            binary = folder/"server"
            binary.write_bytes(b"first")
            manifest = dict(options=dict(ch_bin=str(binary), vm_bin=str(binary)), cpus=sorted(os.sched_getaffinity(0)),
                            ch_sha=digest(binary), vm_sha=digest(binary))
            (folder/"manifest.json").write_text(json.dumps(manifest))
            args, _ = resume_run(folder)
            self.assertEqual(args.ch_bin, binary)
            binary.write_bytes(b"second")
            with self.assertRaisesRegex(ValueError, "binary changed"):
                resume_run(folder)
            (folder/"complete").touch()
            with self.assertRaisesRegex(ValueError, "incomplete run"):
                resume_run(folder)

    def test_assembly_requires_complete_scales_and_exact_matrix(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            case = next(catalogue("A", END, 1, [1]))
            plans = {"A": [case], "B": [case]}
            for p in plans:
                (base/p).mkdir()
                record_case(base/p, dict(run=base.name, profile=p, case_id=case.name, workers=1))
            (base/"A"/"complete").touch()
            with self.assertRaisesRegex(ValueError, "Incomplete scale"):
                assemble(base, plans)
            self.assertFalse((base/"summary.jsonl").exists())
            (base/"B"/"complete").touch()
            assemble(base, plans)
            summary = (base/"summary.jsonl").read_text()
            self.assertEqual([json.loads(l)["profile"] for l in summary.splitlines()], ["A", "B"])
            with self.assertRaisesRegex(ValueError, "Unexpected workload matrix"):
                assemble(base, {"A": [case, case]})
            self.assertEqual((base/"summary.jsonl").read_text(), summary)

    def test_concurrency_ceiling(self):
        for clients in (17, 32):
            cmd = [ROOT/"run.sh", "--rollup", "--list", "--concurrency", str(clients)]
            response = subprocess.run(cmd, capture_output=True, text=True)
            self.assertEqual(response.returncode, 2)
            self.assertIn("16 clients", response.stderr)

    def test_input_counts_and_hit_grids(self):
        for scale, (n, interval, span) in PROFILES.items():
            by_id = {c.name: c for c in catalogue(scale, END, 128, [1])}
            self.assertEqual(by_id["C2"].inputs(scale, 128), n)
            self.assertEqual(by_id["K4"].inputs(scale, 128), min(n, 10_000)//100)
            for case_id, size in HIT_INPUTS.items():
                case = by_id[case_id]
                self.assertEqual(case.inputs(scale, 128), size)
                q = case.targets[0]
                self.assertEqual((q.end-q.start)//q.step+1, 5761 if case_id == "H4" else 361)

    @patch("scripts.rollup.__main__.verify_count")
    @patch("scripts.rollup.__main__.load")
    def test_d_history_has_real_samples_and_separate_backfill(self, load, verify):
        load.side_effect = lambda clients, name, n, first, pts, step, panel, origin: n*pts
        cases = list(catalogue("D", END, 128, [1,4,8,16]))
        fixtures = history({}, cases, "D", END, 128)
        primary = [call.args[2:6] for call in load.call_args_list if call.args[1]==REQUESTS]
        self.assertEqual(primary, [(1_000_000, END-21600+15, 1440, 15),
                                   (100_000, END-21600-300, 21, 15),
                                   (10_000, END-86400-300, 4320, 15)])
        self.assertEqual(fixtures[REQUESTS]["samples"], 1_440_000_000)
        self.assertEqual(fixtures[REQUESTS]["lookback_samples"], 45_300_000)
        verify.assert_any_call({}, REQUESTS, END-21600+15, END, 1_440_000_000)
        verify.assert_any_call({}, REQUESTS, END-86400-300, END, 1_485_300_000)

    def test_binary_and_filters(self):
        cmd = [ROOT/"run.sh", "--rollup", "--list", "--profiles", "B", "--cases", "E2", "S1.avg"]
        result = subprocess.run(cmd + ["--ch-bin=/bin/true"], capture_output=True, text=True, check=True)
        self.assertIn("2 cases", result.stdout)
        bad = subprocess.run(cmd + ["--ch-bin", "/missing/ck"], capture_output=True)
        self.assertEqual(bad.returncode, 2)

    @patch("scripts.rollup.__main__.verify_count")
    @patch("scripts.rollup.__main__.load")
    def test_d_standalone_lookback(self, load, verify):
        load.side_effect = lambda clients, name, n, first, pts, step, panel, origin: n*pts
        cases = [c for c in catalogue("D", END, 1, [1]) if c.name == "K3"]
        history({}, cases, "D", END, 128)
        self.assertEqual(load.call_args.args[3], cases[0].targets[0].start - 900)

    def test_trajectories(self):
        for scale, (_, _, span) in PROFILES.items():
            cases = list(catalogue(scale, END, 128, [1, 4, 8, 16]))
            self.assertEqual(len({(c.name, c.workers) for c in cases}), len(cases))
            for c in cases:
                if c.name.startswith("H"):
                    self.assertEqual(c.seed, c.targets)
                if c.live:
                    self.assertEqual(c.targets[0].shift(-c.refresh), c.seed[0])
                    continue
                for q in c.seed + c.targets:
                    self.assertLessEqual(q.end, END)
                    self.assertGreaterEqual(q.start, END - 86400)
                    self.assertEqual((q.end - q.start) % q.step, 0)
                    if c.name != "K7":
                        self.assertEqual(q.start % q.step, 0)
        by_id = {c.name: c for c in catalogue("B", END, 128, [4])}
        for i, delta in enumerate([1, 5, 30, 180, -5, -180, 361], 1):
            for expr in ["rate", "group", "avg"]:
                slide = by_id[f"S{i}.{expr}"]
                self.assertEqual(len(slide.targets), 128 if i == 1 else 1)
                for n, q in enumerate(slide.targets, 1):
                    self.assertEqual(q, slide.seed[0].shift(delta * n * 60))
        self.assertEqual(by_id["Z6"].seed[1].start - by_id["Z6"].seed[0].end, 7200)
        self.assertEqual(by_id["K7"].targets[0], by_id["K7"].seed[0].shift(15))
        self.assertEqual(len(set(by_id["P4"].targets)), 4)
        old = by_id["P4"].seed[0]
        for target in by_id["P4"].targets:
            self.assertLess(target.start, old.end)
            self.assertGreater(target.end, old.end)
        self.assertEqual(len({q.query for q in by_id["P5"].targets}), 4)

    @patch("scripts.rollup.__main__.load")
    @patch("scripts.rollup.__main__.time.time", return_value=END)
    def test_live_writes_even_for_equal_anchors(self, clock, load):
        grid = LiveGrid({}, 128)
        case = next(c for c in catalogue("B", END, 1, [1]) if c.name == "R7")
        for metric in ("first", "second"):
            anchor = grid.prepare(case, metric)
            self.assertEqual(grid.last, anchor - 300)
            grid.advance(anchor)
            self.assertEqual(load.call_args.args[1:6], (metric, 128, anchor - 285, 20, 15))
        self.assertEqual(load.call_count, 4)


class RollupValidation(unittest.TestCase):
    q = Query(AVG, 15, 135, 60)

    def grid(self, name="", stamps=(15, 75, 135), value="1", allow_phase=False):
        row = dict(metric={"job": "0", "__name__": name}, values=[[t, value] for t in stamps])
        raw = json.dumps(dict(status="success", data=dict(resultType="matrix", result=[row])))
        return matrix(raw, self.q, allow_phase)

    def test_comparability(self):
        self.assertEqual(compare(self.grid(), self.grid()), "passed")
        self.assertEqual(compare(self.grid(), self.grid("cpu_usage")), "label_diff")
        shifted = self.grid(stamps=(0, 60, 120), allow_phase=True)
        self.assertEqual(compare(self.grid(), shifted), "grid_diff")
        for bad in [(0, 60, 120), (15, 75), (15, 75, 75), (15, 78, 135)]:
            with self.assertRaises(ValueError):
                self.grid(stamps=bad)
        with self.assertRaises(ValueError):
            compare(self.grid(), self.grid(value="2"))
        with self.assertRaises(ValueError):
            self.grid(value="NaN")

    @patch("scripts.rollup.measure.request", return_value=b"ok")
    def test_request_modes(self, send):
        for engine in ("ch", "vm"):
            for mode in ("on", "off"):
                wave(None, {engine: [object()]}, engine, [self.q], mode, "rc1")
                self.assertEqual("nocache=1" in send.call_args.args[1], mode == "off")
                self.assertEqual("X-ClickHouse-Query-Id" in send.call_args.kwargs["headers"], engine == "ch")

    @patch("scripts.rollup.measure.metrics")
    def test_counter_deltas_exclude_seeds(self, metrics):
        before = dict(full_hits=2, partial_hits=0, miss=4, requests=6, resets=2, too_big=1)
        metrics.return_value = dict(full_hits=4, partial_hits=3, miss=6, requests=13, resets=4, too_big=1)
        _, counts = vm_delta({}, before, 2, dict(full=0, partial=0, miss=2))
        self.assertEqual(counts, dict(vm_full=2, vm_partial=3, vm_miss=0, vm_oversize=0))
        with self.assertRaises(ValueError):
            vm_delta({}, before, 1, dict(full=0, partial=0, miss=2))

    def test_dashboard_promql_and_coverage(self):
        board = json.loads((ROOT/"docker/grafana/dashboards/ch-vm-rollup.json").read_text())
        bars = [p for p in board["panels"] if p["type"] == "barchart"]
        self.assertEqual(len(bars), 2)
        for panel in bars:
            self.assertIn("promql", panel["targets"][0]["rawSql"])
            self.assertIn("xTickLabelMaxLength", panel["options"])
        self.assertTrue(any(p["title"].startswith("Coverage by scale") for p in board["panels"]))
        self.assertTrue(any(p["title"].startswith("Executed PromQL") for p in board["panels"]))

    def test_snapshot_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)/"rollup"/"run"
            base.mkdir(parents=True)
            dest = Path(tmp)/"dashboard"
            prepare(dest)
            for case in ["C2", "H3"]:
                row = {k: "" for k in TEXT} | {k: 1 for k in NUM}
                record_case(base, dict(row, case_id=case, ch_on_p95=None))
            self.assertFalse((dest/"rollup_run.jsonl").exists())
            (base/"B").mkdir()
            requests = [dict(mode=mode, engine=engine, ms=4, case_id="H3", workers=1, query=f"metric_{tick}")
                        for tick in range(2) for engine in ("ch", "vm") for mode in ("on", "off")]
            (base/"B"/"requests.jsonl").write_text("".join(json.dumps(r)+"\n" for r in requests))
            publish(base)
            points = (dest/"rolltrace_run.jsonl").read_text().splitlines()[2:]
            self.assertEqual([json.loads(p)[4:6] for p in points],
                             [[1, "ch"], [1, "vm"], [2, "ch"], [2, "vm"]])
            expressions = (dest/"rollqueries_run.jsonl").read_text().splitlines()[2:]
            self.assertEqual([json.loads(p)[4:] for p in expressions], [[1, "metric_0"], [2, "metric_1"]])
            schema, types, first, last = map(json.loads, (dest/"rollup_run.jsonl").read_text().splitlines())
            self.assertEqual(len(schema), len(types))
            self.assertEqual(dict(zip(schema, first))["case_id"], "C2")
            self.assertEqual(dict(zip(schema, last))["case_id"], "H3")
            self.assertIsNone(dict(zip(schema, last))["ch_on_p95"])
            self.assertEqual(len((base/"summary.jsonl").read_text().splitlines()), 2)
            self.assertEqual(len((base/"comparison.csv").read_text().splitlines()), 3)
