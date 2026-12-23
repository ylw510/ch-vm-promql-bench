package rollup

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"time"

	"ch-vm-promql-bench/internal/dataset"
	"ch-vm-promql-bench/internal/report"
)

const loader = "remote-write-disk-v1"

type options struct {
	CH               string   `json:"ch_bin"`
	VM               string   `json:"vm_bin"`
	Profiles         []string `json:"profiles"`
	Cases            []string `json:"cases"`
	Rounds           int      `json:"rounds"`
	Ticks            int      `json:"ticks"`
	LiveSteps        int      `json:"live_steps"`
	Concurrency      []int    `json:"concurrency"`
	DatasetDir       string   `json:"dataset_dir"`
	GeneratorWorkers int      `json:"generator_workers"`
	IngestWorkers    int      `json:"ingest_workers"`
	ShardMiB         int      `json:"shard_mib"`
	Threads          int      `json:"threads"`
	PanelSeries      int      `json:"panel_series"`
	ReadAhead        int      `json:"read_ahead"`
	List             bool     `json:"list"`
	Standard         bool     `json:"standard"`
	Resume           string   `json:"resume"`
}

type manifest struct {
	Loader  string  `json:"loader"`
	CHSHA   string  `json:"ch_sha"`
	VMSHA   string  `json:"vm_sha"`
	CPUs    []int   `json:"cpus"`
	End     int     `json:"end"`
	Options options `json:"options"`
}

func parse(args []string) (options, error) {
	var o options
	f := flag.NewFlagSet("bench rollup", flag.ContinueOnError)
	path := func(s string) string { return filepath.Join(report.Root(), s) }
	f.StringVar(&o.CH, "ch-bin", report.Env("CH_BIN", path("third_party/p10/clickhouse")), "ClickHouse executable")
	f.StringVar(&o.VM, "vm-bin", report.Env("VM_BIN", path("third_party/victoria-metrics")), "VictoriaMetrics executable")
	f.StringVar(&o.DatasetDir, "dataset-dir", path("data/replay/rollup"), "directory for reusable historical segments")
	f.Func("resume", "resume an interrupted run by name", func(name string) error {
		if name == "" {
			return fmt.Errorf("empty run name")
		}
		o.Resume = name
		return nil
	})
	f.IntVar(&o.Rounds, "rounds", 1, "rounds per workload")
	f.IntVar(&o.Ticks, "ticks", 128, "historical one-step slides per round")
	f.IntVar(&o.LiveSteps, "live-steps", 1, "wall-clock refreshes per round")
	f.IntVar(&o.GeneratorWorkers, "generator-workers", 8, "dataset workers")
	f.IntVar(&o.IngestWorkers, "ingest-workers", 6, "replay workers")
	f.IntVar(&o.ShardMiB, "shard-mib", 256, "shard target size in MiB")
	f.IntVar(&o.Threads, "threads", 4, "threads per engine")
	f.IntVar(&o.PanelSeries, "panel-series", 128, "per-series and live panel width")
	f.IntVar(&o.ReadAhead, "read-ahead", 7, "ClickHouse read-ahead steps")
	f.BoolVar(&o.List, "list", false, "list cases without preparing data or starting servers")
	f.BoolVar(&o.Standard, "standard", false, "run every selected case (default)")
	o.Profiles = []string{"A", "B", "C", "D"}
	o.Concurrency = []int{1, 4, 8, 16}
	f.Func("profiles", "profiles (default A B C D)", func(s string) error { o.Profiles = strings.Fields(s); return nil })
	f.Func("cases", "families or IDs, e.g. C2 S1.rate E R1 P3", func(s string) error {
		o.Cases = strings.Fields(s)
		if len(o.Cases) == 0 {
			return fmt.Errorf("empty --cases")
		}
		return nil
	})
	f.Func("concurrency", "client counts (default 1 4 8 16)", func(s string) error {
		o.Concurrency = nil
		for _, a := range strings.Fields(s) {
			n, err := strconv.Atoi(a)
			if err != nil {
				return err
			}
			o.Concurrency = append(o.Concurrency, n)
		}
		return nil
	})
	var flags []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch arg {
		case "--profiles", "--cases", "--concurrency":
			j := i + 1
			for j < len(args) && !strings.HasPrefix(args[j], "-") {
				j++
			}
			if j == i+1 {
				return o, fmt.Errorf("%s requires a value", arg)
			}
			arg += "=" + strings.Join(args[i+1:j], " ")
			i = j - 1
		}
		flags = append(flags, arg)
	}
	if err := f.Parse(flags); err != nil {
		return o, err
	}
	if f.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments: %v", f.Args())
	}
	if o.Resume != "" {
		alone := len(flags) == 2 && flags[0] == "--resume" ||
			len(flags) == 1 && strings.HasPrefix(flags[0], "--resume=")
		if !alone || filepath.Base(o.Resume) != o.Resume ||
			o.Resume == "." || o.Resume == ".." || o.Resume == "/" {
			return o, fmt.Errorf("use --resume RUN alone with a run directory name")
		}
		return o, nil
	}
	err := o.validate()
	return o, err
}

func (o *options) validate() error {
	if len(o.Profiles) == 0 || len(o.Concurrency) == 0 || o.Ticks > 180 || o.ReadAhead < 0 ||
		o.GeneratorWorkers > 1024 || o.IngestWorkers > 1024 || o.ShardMiB > 1<<42 {
		return fmt.Errorf("invalid dimensions, maximum 180 ticks and 1024 workers")
	}
	for _, n := range []int{o.Rounds, o.Ticks, o.LiveSteps, o.GeneratorWorkers, o.IngestWorkers, o.ShardMiB, o.Threads, o.PanelSeries} {
		if n < 1 {
			return fmt.Errorf("use positive dimensions")
		}
	}
	seen := map[int]bool{}
	for _, n := range o.Concurrency {
		if n < 1 || n > 16 || seen[n] {
			return fmt.Errorf("use distinct concurrency levels with at most 16 clients")
		}
		seen[n] = true
	}
	used := map[string]bool{}
	for _, name := range o.Profiles {
		if _, ok := profiles[name]; !ok || used[name] {
			return fmt.Errorf("invalid or duplicate profile %q", name)
		}
		used[name] = true
	}
	for _, ptr := range []*string{&o.CH, &o.VM, &o.DatasetDir} {
		if strings.HasPrefix(*ptr, "~/") {
			home, err := os.UserHomeDir()
			if err != nil {
				return err
			}
			*ptr = filepath.Join(home, (*ptr)[2:])
		}
		abs, err := filepath.Abs(*ptr)
		if err != nil {
			return err
		}
		*ptr = abs
		if !o.List && ptr != &o.DatasetDir {
			st, e := os.Stat(abs)
			if e != nil || !st.Mode().IsRegular() || st.Mode()&0111 == 0 {
				return fmt.Errorf("missing executable %s", abs)
			}
		}
	}
	return nil
}

func digest(file string) (string, error) {
	f, err := os.Open(file)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err = io.Copy(h, f); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

func affinity() ([]int, error) {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return nil, err
	}
	for _, line := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(line, "Cpus_allowed_list:") {
			continue
		}
		var cpus []int
		for _, s := range strings.Split(strings.TrimSpace(strings.TrimPrefix(line, "Cpus_allowed_list:")), ",") {
			a, b, ok := strings.Cut(s, "-")
			lo, err := strconv.Atoi(a)
			if err != nil {
				return nil, err
			}
			hi := lo
			if ok {
				hi, err = strconv.Atoi(b)
				if err != nil {
					return nil, err
				}
			}
			for i := lo; i <= hi; i++ {
				cpus = append(cpus, i)
			}
		}
		return cpus, nil
	}
	return nil, fmt.Errorf("CPU affinity not available")
}

type plans map[string][]workload

func selectCases(o options, end int) (plans, error) {
	result := plans{}
	known := map[string]bool{}
	for _, p := range o.Profiles {
		for _, c := range catalogue(profiles[p], end, o) {
			id, _, _ := strings.Cut(c.name, ".")
			ok := len(o.Cases) == 0
			for _, k := range o.Cases {
				if k == id || k == c.name || k == id[:1] {
					known[k] = true
					ok = true
				}
			}
			if ok {
				result[p] = append(result[p], c)
			}
		}
	}
	for _, k := range o.Cases {
		if !known[k] {
			return nil, fmt.Errorf("no applicable cases for %q", k)
		}
	}
	return result, nil
}

func list(o options, plan plans) {
	for _, name := range o.Profiles {
		p := profiles[name]
		fmt.Println(name, p.n, p.interval, p.duration, p.n*(p.duration/p.interval), len(plan[name]), "cases")
		for _, c := range plan[name] {
			n, step := c.dimensions(p, o.PanelSeries)
			t := c.targets[0]
			fmt.Printf("%s %d %s inputs=%d scrape=%ds Query(query='%s', start=%d, end=%d, step=%d)\n", c.name, c.workers, c.title, n, step, t.expr, t.start, t.end, t.step)
		}
	}
}

func (r *runner) runScale(name string, meta manifest, cases []workload) error {
	p := profiles[name]
	r.panel = min(p.n, r.PanelSeries)
	if err := os.Mkdir(r.out, 0755); err != nil {
		return err
	}
	if err := os.MkdirAll(r.DatasetDir, 0755); err != nil {
		return err
	}
	work, err := os.MkdirTemp(r.out, "private-")
	if err != nil {
		return err
	}
	r.work = work
	defer os.RemoveAll(work)
	fixtures, plans := history(p, meta.End, r.panel, cases)
	type prepared struct {
		s segment
		d *dataset.Dataset
	}
	var segments []prepared
	for _, p := range plans {
		s, err := r.prepare(p, false)
		if err != nil {
			return err
		}
		d, err := r.open(s)
		if err != nil {
			return err
		}
		segments = append(segments, prepared{s, d})
		action := "Prepared"
		if s.reused {
			action = "Reused"
		}
		fmt.Printf("%s %s: %d samples in %s\n", action, p.Name, d.Metadata().Samples, s.dir)
	}
	if err = r.Err(); err != nil {
		return err
	}
	if err = r.start(); err != nil {
		return err
	}
	defer r.close()
	if _, err = r.sql("CREATE TABLE rc ENGINE=TimeSeries"); err != nil {
		return err
	}
	version, err := r.sql("SELECT version()")
	if err != nil {
		return err
	}
	vm, err := r.metrics()
	if err != nil {
		return err
	}
	if vm.values["limit"] != 256<<20 {
		return fmt.Errorf("unexpected VM rollup budget %d", vm.values["limit"])
	}
	counts := map[string]int{}
	for _, x := range segments {
		if err = r.replay(x.s, x.d); err != nil {
			return err
		}
		plan := x.s.plan
		counts[plan.Name] += plan.Series * plan.Points
		if err = r.verify(plan, meta.End, counts[plan.Name]); err != nil {
			return err
		}
	}
	build, err := r.sql("SELECT buildId()")
	if err != nil {
		return err
	}
	config := struct {
		manifest
		Profile   string `json:"profile"`
		CHVersion string `json:"ch_version"`
		VMVersion string `json:"vm_version"`
		Build     string `json:"ch_build_id"`
		Fixtures  row    `json:"fixtures"`
	}{meta, name, version, vm.version, build, fixtures}
	if err = report.Save(filepath.Join(r.out, "config.json"), config); err != nil {
		return err
	}
	for i, c := range cases {
		fmt.Printf("%s %s %s × %d\n", name, c.name, c.title, c.workers)
		summary, rows, err := r.measure(c, fmt.Sprint("rc", i), &vm)
		if err != nil {
			return fmt.Errorf("%s/%s: %w", name, c.name, err)
		}
		if err = report.Append(filepath.Join(r.out, "requests.jsonl"), rows...); err != nil {
			return err
		}
		n, interval := c.dimensions(p, r.panel)
		record := row{
			"run": filepath.Base(filepath.Dir(r.out)), "profile": name, "family": families[c.name[0]],
			"case_id": c.name, "title": c.title, "workers": c.workers,
			"rounds": r.Rounds, "inputs": n, "samples": p.n * (p.duration / p.interval),
			"interval": interval, "ch_version": version, "vm_version": vm.version,
			"ch_sha": meta.CHSHA, "vm_sha": meta.VMSHA, "threads": r.Threads,
			"read_ahead": r.ReadAhead,
		}
		for k, v := range summary {
			record[k] = v
		}
		var queries []string
		seen := map[string]bool{}
		for _, v := range rows {
			expr := v["query"].(string)
			if !seen[expr] {
				queries = append(queries, expr)
				seen[expr] = true
			}
		}
		record["queries"] = queries
		if err = report.Save(filepath.Join(r.out, c.name, fmt.Sprint(c.workers, ".json")), record); err != nil {
			return err
		}
		delete(record, "queries")
		if err = report.Append(filepath.Join(r.out, "summary.jsonl"), record); err != nil {
			return err
		}
		fmt.Printf("%s CH / VM on ms %.3f %.3f\n", summary["status"], summary["ch_on"], summary["vm_on"])
	}
	return os.WriteFile(filepath.Join(r.out, "complete"), nil, 0644)
}

func execute(ctx context.Context, o options) error {
	root := filepath.Join(report.Root(), "data", "rollup")
	now := time.Now().UTC()
	base := filepath.Join(root, strings.ReplaceAll(now.Format("2006-01-02_150405.000000"), ".", "_"))
	meta := manifest{Loader: loader, End: int(now.Unix()-86400) / hour * hour, Options: o}
	resume := o.Resume != ""
	if resume {
		base = filepath.Join(root, o.Resume)
		if _, err := os.Stat(filepath.Join(base, "complete")); !os.IsNotExist(err) {
			return fmt.Errorf("expected an incomplete run directory")
		}
		meta = manifest{}
		if err := report.Read(filepath.Join(base, "manifest.json"), &meta); err != nil {
			return err
		}
		if meta.Loader != loader || meta.Options.List || meta.Options.Resume != "" || meta.End <= 0 {
			return fmt.Errorf("incompatible run manifest")
		}
		o = meta.Options
		if o.DatasetDir == "" {
			return fmt.Errorf("missing dataset directory in manifest")
		}
		if err := o.validate(); err != nil {
			return err
		}
	}
	plan, err := selectCases(o, meta.End)
	if err != nil {
		return err
	}
	if o.List {
		list(o, plan)
		return nil
	}
	ch, err := digest(o.CH)
	if err != nil {
		return err
	}
	vm, err := digest(o.VM)
	if err != nil {
		return err
	}
	cpus, err := affinity()
	if err != nil {
		return err
	}
	if resume {
		if ch != meta.CHSHA || vm != meta.VMSHA {
			return fmt.Errorf("binary changed since the first attempt")
		}
		if !reflect.DeepEqual(cpus, meta.CPUs) {
			return fmt.Errorf("use the original CPU affinity")
		}
	} else {
		meta.CHSHA, meta.VMSHA, meta.CPUs = ch, vm, cpus
		if err = os.MkdirAll(root, 0755); err != nil {
			return err
		}
		if err = os.Mkdir(base, 0755); err != nil {
			return err
		}
		if err = report.Save(filepath.Join(base, "manifest.json"), meta); err != nil {
			return err
		}
	}
	fmt.Println(base)
	for _, name := range o.Profiles {
		out := filepath.Join(base, name)
		if _, err = os.Stat(filepath.Join(out, "complete")); err == nil {
			fmt.Println("Reusing complete scale", name)
			continue
		} else if !os.IsNotExist(err) {
			return err
		}
		if _, err = os.Stat(out); err == nil {
			dir := filepath.Join(base, "interrupted", fmt.Sprint(time.Now().UnixNano()))
			if err = os.MkdirAll(dir, 0755); err != nil {
				return err
			}
			if err = os.Rename(out, filepath.Join(dir, name)); err != nil {
				return err
			}
		} else if !os.IsNotExist(err) {
			return err
		}
		fmt.Printf("Starting %s: %d workloads\n", name, len(plan[name]))
		r := runner{Context: ctx, options: o, out: out}
		if err = r.runScale(name, meta, plan[name]); err != nil {
			return err
		}
	}
	if err = assemble(base, o, plan); err != nil {
		return err
	}
	if err = publish(base, o.Profiles); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(base, "complete"), nil, 0644); err != nil {
		return err
	}
	fmt.Printf("Grafana http://127.0.0.1:%s/d/ch-vm-rollup?var-run=%s (./run.sh --rollup-dashboard)\n", report.Env("ROLLUP_GRAFANA_PORT", "13000"), filepath.Base(base))
	return nil
}

func Run(args []string) int {
	o, err := parse(args)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err = execute(ctx, o); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}
