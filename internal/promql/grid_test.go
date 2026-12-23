package promql

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"ch-vm-promql-bench/internal/dataset"
)

func setup(t *testing.T, args ...string) (options, []function) {
	t.Helper()
	t.Setenv("VM_MAX_POINTS", "500000")
	t.Setenv("BENCH_PHASE_URL", "")
	o, err := parse(args)
	if err != nil {
		t.Fatal(err)
	}
	cases, err := selectCases(o)
	if err != nil {
		t.Fatal(err)
	}
	return o, cases
}

func TestCatalogAndAliases(t *testing.T) {
	for _, tc := range []struct {
		suite        string
		cases, grids int
	}{{"all", 65, 260}, {"extended", 45, 120}, {"legacy", 20, 140}} {
		o, cases := setup(t, "--suite", tc.suite)
		grid, err := o.grid(cases)
		if err != nil || len(cases) != tc.cases || len(grid) != tc.grids {
			t.Fatalf("%s %d %d %v", tc.suite, len(cases), len(grid), err)
		}
		seen := map[query]bool{}
		for _, q := range grid {
			if seen[q] {
				t.Fatal("duplicate query", q)
			}
			seen[q] = true
			for _, expr := range q.expr {
				if !strings.Contains(expr, "job=") || strings.Contains(expr, "[") != q.windowed() {
					t.Fatal(expr)
				}
			}
		}
	}
	o, cases := setup(t, "--only", "timeSeriesCountOverTimeToGrid,changes,quantile_over_time,predict_linear,topk,label_replace")
	for i, pattern := range []string{"count_over_time(", "changes_prometheus(", "quantile_over_time(0.5, ", "[60s], 60)", "topk by (job) (3, ", `"$1"`} {
		if expr := o.makeQuery(cases[i], 60, 60).expr[1]; !strings.Contains(expr, pattern) {
			t.Fatal(expr)
		}
	}
	for _, args := range [][]string{{"--only", ""}, {"--only", "abs,,ceil"}, {"--only", "missing"}, {"--only", "count_over_time,timeSeriesCountOverTimeToGrid"}, {"--only", "rate", "--suite", "rates"}, {"--profile", "counter", "--only", "abs"}, {"--iters", "0"}, {"--rel-tol", "NaN"}, {"--series", "1"}, {"--correctness", "--no-bench", "--bench-only"}} {
		o, err := parse(args)
		if err == nil {
			_, err = selectCases(o)
		}
		if err == nil {
			t.Errorf("accepted %v", args)
		}
	}
}

func TestWindowPhaseAndLimits(t *testing.T) {
	o, cases := setup(t, "--only", "rate,ceil,predict_linear", "--t0", "10", "--samples-per-series", "1000")
	o.windowPhase = "partial"
	q := o.makeQuery(cases[0], 60, 301)
	if q.start != 70 || q.end != 310 {
		t.Fatal(q)
	}
	grid, err := o.grid(cases)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range grid {
		if q.start > q.end || q.name == "ceil" && (q.start != 10 || q.end != 1009) {
			t.Fatal(q)
		}
	}
	o.windowPhase = "complete"
	if q = o.makeQuery(cases[0], 60, 301); q.start != 370 || o.start != 10 {
		t.Fatal(q)
	}
	grid, err = o.grid(cases)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range grid {
		if q.window >= 3600 {
			t.Fatal(q)
		}
	}
	o.sampleStep = 20
	o.windowPhase = "both"
	if q = o.makeQuery(cases[2], 15, 60); q.start != 40 {
		t.Fatal(q)
	}
	o.sampleStep = 1
	o.maxPoints = 67
	if _, err = o.grid(cases[1:2]); err != nil {
		t.Fatal(err)
	}
	_, windowed := setup(t, "--only", "count_over_time")
	if _, err = o.grid(windowed); err == nil {
		t.Fatal("unbounded pre-data grid")
	}
}

func TestMixedSourceAndReuse(t *testing.T) {
	o, cases := setup(t, "--suite", "rates", "--query-mode", "all", "--series", "5", "--samples-per-series", "4", "--series-per-request", "5", "--t0", "100")
	for _, f := range cases {
		q := o.makeQuery(f, 60, 300)
		counter := oneOf(f.name, "rate", "irate", "increase")
		if (q.kind == "counter") != counter || (q.inputs == 2) != counter || strings.Contains(q.expr[0], counterMetric) != counter {
			t.Fatal(q)
		}
	}
	if dataset.Counter(10007, 0) != 0 || dataset.Counter(37, 0)-dataset.Counter(36, 0) <= 1 {
		t.Fatal("reset or burst missing")
	}
	root := t.TempDir()
	file := filepath.Join(root, "source.om")
	if err := o.writeSource(file, cases); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(data), "\n") != 21 || strings.Count(string(data), counterMetric) != 8 || !strings.HasSuffix(string(data), "# EOF\n") {
		t.Fatalf("bad reference: %s", data)
	}
	d, err := o.prepare(root)
	if err != nil {
		t.Fatal(err)
	}
	if d.Plan() != o.plan {
		t.Fatal(d.Plan())
	}
	if _, err = o.prepare(root); err != nil {
		t.Fatal(err)
	}
	o.plan.Start++
	if _, err = o.prepare(root); err == nil {
		t.Fatal("wrong timestamp accepted")
	}
}

func TestPartTotals(t *testing.T) {
	rows := []record{
		{"target": "data", "new_parts": 2.0, "new_bytes": 40.0, "merge_bytes": 20.0, "merge_bytes_at_ack": 8.0, "last_merge_us": 3000000.0},
		{"target": "tags", "new_parts": 1.0, "new_bytes": 60.0},
		{"target": "data", "active_parts": 1.0, "active_bytes": 19.0},
	}
	totals, err := partTotals(rows, 1000000)
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]float64{"new_parts": 3, "active_parts": 1, "wa": 1.2, "wa_at_ack": 1.08, "post_ack_merge_seconds": 2} {
		if totals["all"][k] != want {
			t.Errorf("%s=%v", k, totals["all"][k])
		}
	}
	if _, err = partTotals(nil, 0); err == nil {
		t.Fatal("empty part log accepted")
	}
}
