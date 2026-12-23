// Package promql runs the ordinary PromQL function benchmark.
package promql

import (
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"ch-vm-promql-bench/internal/dataset"
)

const (
	gaugeMetric   = "bench_metric"
	counterMetric = "bench_counter_total"
	ch            = "clickhouse"
	vm            = "victoriametrics"
)

type record = map[string]any

type options struct {
	root, phaseFile, phaseURL, lastRun                                                      string
	client, chURL, vmURL, chWrite, vmWrite                                                  string
	vmData, vmPID, startScript, generator, dir                                              string
	plan                                                                                    dataset.Plan
	start, sampleStep, iters, workers, encoders, maxPoints                                  int
	shard, rate                                                                             int64
	mode, reference, windowPhase, suite, only                                               string
	rel, abs, tan                                                                           float64
	refresh, skipStart, skipClear, skipIngest, list, check, noBench, checkOnly, stats, full bool
}

func env(k, def string) string {
	if s, ok := os.LookupEnv(k); ok {
		return s
	}
	return def
}

func projectRoot() string {
	if v := os.Getenv("BENCH_ROOT"); v != "" {
		return v
	}
	exe, _ := os.Executable()
	cwd, _ := os.Getwd()
	for _, dir := range []string{cwd, filepath.Dir(exe)} {
		for ; dir != "." && dir != "/"; dir = filepath.Dir(dir) {
			if _, err := os.Stat(filepath.Join(dir, "scripts/vm_start.sh")); err == nil {
				return dir
			}
		}
	}
	return cwd
}

func parse(args []string) (options, error) {
	var o options
	o.root = projectRoot()
	data := filepath.Join(o.root, "data")
	o.phaseFile = env("BENCH_PHASE_FILE", filepath.Join(data, "bench-phases.json"))
	o.phaseURL = strings.TrimRight(env("BENCH_PHASE_URL", "http://127.0.0.1:9101"), "/")
	o.lastRun = env("BENCH_LAST_RUN", filepath.Join(data, "history/last_run.json"))
	fs := flag.NewFlagSet("bench promql", flag.ContinueOnError)
	fs.StringVar(&o.client, "ch-client", env("CH_CLIENT", "clickhouse-client"), "ClickHouse client executable")
	fs.StringVar(&o.chWrite, "ch-write-url", env("CH_WRITE_URL", "http://127.0.0.1:9093/write"), "ClickHouse remote write endpoint")
	fs.StringVar(&o.chURL, "ch-url", env("CH_URL", ""), "ClickHouse query base URL")
	fs.StringVar(&o.vmURL, "vm-url", env("VM_URL", "http://127.0.0.1:8428"), "VictoriaMetrics query base URL")
	fs.StringVar(&o.vmWrite, "vm-write-url", env("VM_WRITE_URL", "http://127.0.0.1:8428/api/v1/write"), "VictoriaMetrics remote write endpoint")
	fs.StringVar(&o.vmData, "vm-data-path", env("VM_DATA", filepath.Join(data, "vm-data")), "VictoriaMetrics data directory")
	fs.StringVar(&o.vmPID, "vm-pid-file", env("VM_PID", filepath.Join(data, "victoria-metrics.pid")), "VictoriaMetrics pid file")
	fs.StringVar(&o.startScript, "vm-start-script", env("VM_START_SCRIPT", filepath.Join(o.root, "scripts/vm_start.sh")), "VictoriaMetrics start script")
	fs.StringVar(&o.generator, "remote-write-script", env("REMOTE_WRITE_SCRIPT", ""), "custom dataset executable (default: built-in Go)")
	fs.IntVar(&o.start, "t0", 1704067200, "first sample Unix timestamp in seconds")
	fs.IntVar(&o.plan.Series, "series", 500, "total series")
	fs.IntVar(&o.plan.Points, "samples-per-series", 2000000, "samples per series")
	fs.IntVar(&o.sampleStep, "step-sec", 1, "sample interval in seconds")
	fs.StringVar(&o.mode, "query-mode", "single", "single or all series")
	fs.IntVar(&o.encoders, "generator-workers", 8, "parallel encoders")
	fs.Int64Var(&o.shard, "shard-mib", 256, "target compressed shard size")
	fs.IntVar(&o.workers, "ingest-workers", 8, "parallel replay connections")
	fs.IntVar(&o.plan.Batch, "ingest-batch", 50000, "samples per series per request")
	fs.IntVar(&o.plan.Batch, "samples-per-series-per-request", 50000, "alias for --ingest-batch")
	fs.IntVar(&o.plan.Rows, "series-per-request", 1, "series per request")
	fs.IntVar(&o.plan.Labels, "labels-per-series", 3, "labels per series")
	fs.Int64Var(&o.rate, "rate-limit", 0, "samples per second, zero for unlimited")
	fs.StringVar(&o.dir, "dataset-dir", "", "create or reuse a verified dataset")
	fs.BoolVar(&o.refresh, "refresh-data", false, "clear both stores and load the dataset")
	fs.BoolVar(&o.skipStart, "skip-start", false, "use running servers")
	fs.BoolVar(&o.skipClear, "skip-clear", false, "do not clear stores on refresh")
	fs.BoolVar(&o.skipIngest, "skip-ingest", false, "skip writes on refresh")
	fs.StringVar(&o.plan.Profile, "profile", "mixed-v1", "mixed-v1, gauge or counter")
	fs.StringVar(&o.reference, "reference", "auto", "isolated Prometheus (auto), base URL or off")
	fs.StringVar(&o.windowPhase, "window-phase", "both", "both, partial or complete")
	fs.Float64Var(&o.tan, "tan-input-tol", 2e-10, "tan input uncertainty")
	fs.Float64Var(&o.rel, "rel-tol", 1e-6, "relative tolerance")
	fs.Float64Var(&o.abs, "abs-tol", 1e-4, "absolute tolerance")
	fs.StringVar(&o.suite, "suite", "all", "all, extended, legacy, rates, math, time, labels, aggregate or binary")
	fs.StringVar(&o.only, "only", "", "comma-separated function names or ClickHouse aliases")
	fs.BoolVar(&o.list, "list-functions", false, "print selected expressions without starting services")
	correctness := fs.Bool("correctness", false, "validate even with --no-bench")
	unchecked := fs.Bool("no-correctness", false, "skip validation and ranking")
	benchOnly := fs.Bool("bench-only", false, "alias for --no-correctness")
	fs.BoolVar(&o.noBench, "no-bench", false, "skip timed runs")
	fs.BoolVar(&o.stats, "server-stats", true, "attach server diagnostics")
	noStats := fs.Bool("no-server-stats", false, "skip server diagnostics")
	fs.BoolVar(&o.full, "full-scan", false, "also measure full-dataset count and sum")
	fs.IntVar(&o.iters, "iters", 3, "timed repetitions per query")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	used := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { used[f.Name] = true })
	if used["only"] && (used["suite"] || o.only == "") {
		return o, errors.New("use either --suite or a nonempty --only")
	}
	o.stats = o.stats && !*noStats
	o.checkOnly = o.noBench && *correctness
	o.check = !(*benchOnly || *unchecked)
	if o.checkOnly && !o.check {
		return o, errors.New("conflicting validation options")
	}
	if o.mode != "single" && o.mode != "all" || o.windowPhase != "both" && o.windowPhase != "partial" && o.windowPhase != "complete" {
		return o, errors.New("invalid query mode or window phase")
	}
	if o.chURL == "" {
		i := strings.LastIndex(o.chWrite, "/")
		if i >= 0 {
			o.chURL = o.chWrite[:i]
		}
	}
	if o.encoders < 1 || o.workers < 1 || o.encoders > 1024 || o.workers > 1024 || o.shard < 1 || o.shard > 1<<30 || o.rate < 0 || o.iters < 1 {
		return o, errors.New("invalid workers, shard size, rate or repetitions")
	}
	for _, v := range []float64{o.rel, o.abs, o.tan} {
		if math.IsInf(v, 0) || math.IsNaN(v) || v < 0 {
			return o, errors.New("invalid numeric tolerance")
		}
	}
	var err error
	o.maxPoints, err = strconv.Atoi(env("VM_MAX_POINTS", "500000"))
	if err != nil {
		return o, fmt.Errorf("VM_MAX_POINTS: %w", err)
	}
	if o.sampleStep < 1 || o.sampleStep > math.MaxInt64/1000 || o.start > math.MaxInt64/1000 || o.start < math.MinInt64/1000 || o.plan.Profile == "rollup-v1" {
		return o, errors.New("invalid profile or time range")
	}
	o.plan.Name = gaugeMetric
	o.plan.Start = int64(o.start) * 1000
	o.plan.Step = int64(o.sampleStep) * 1000
	err = o.plan.Validate()
	return o, err
}

func Run(args []string) int {
	o, err := parse(args)
	if err == flag.ErrHelp {
		return 0
	}
	var cases []function
	if err == nil {
		cases, err = selectCases(o)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if o.list {
		fmt.Println("family\tcase\tClickHouse\tVictoriaMetrics")
		for _, f := range cases {
			q := o.makeQuery(f, 60, 300)
			fmt.Printf("%s\t%s\t%s\t%s\n", f.family, f.name, q.expr[0], q.expr[1])
		}
		return 0
	}
	grid, err := o.grid(cases)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if err := o.run(cases, grid); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}
