package promql

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"ch-vm-promql-bench/internal/report"
)

func (o options) post(path string, payload record) { report.Post(o.phaseURL, path, payload) }

func cpuPath(engine string) string {
	name := os.Getenv("BENCH_CONTAINER_" + strings.ToUpper(engine))
	if name == "" {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b, err := exec.CommandContext(ctx, "docker", "inspect", "-f", "{{.State.Pid}} {{.Id}}", name).Output()
	fields := strings.Fields(string(b))
	if err == nil && len(fields) == 2 {
		groups, _ := os.ReadFile(filepath.Join("/proc", fields[0], "cgroup"))
		for _, s := range strings.Split(string(groups), "\n") {
			if strings.HasPrefix(s, "0::/") && strings.Contains(s, fields[1]) {
				return filepath.Join("/sys/fs/cgroup", s[4:], "cpu.stat")
			}
		}
	}
	fmt.Fprintln(os.Stderr, "No phase CPU counter for", engine)
	return ""
}

func cpuCounter(path string) any {
	if path == "" {
		return nil
	}
	b, _ := os.ReadFile(path)
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "usage_usec ") {
			if n, err := strconv.ParseInt(strings.TrimSpace(line[11:]), 10, 64); err == nil {
				return n
			}
		}
	}
	fmt.Fprintln(os.Stderr, "Cannot read CPU counter", path)
	return nil
}

func (o options) mark(phase, engine, path string, active bool) error {
	event := record{"cpu_us": cpuCounter(path), "ts": float64(time.Now().UnixNano()) / 1e9, "phase": phase, "engine": engine, "active": active}
	var events []record
	b, err := os.ReadFile(o.phaseFile)
	if err == nil && len(bytes.TrimSpace(b)) > 0 {
		if err = json.Unmarshal(b, &events); err != nil {
			return err
		}
	} else if err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := report.Save(o.phaseFile, append(events, event)); err != nil {
		return err
	}
	state := 0
	if active {
		state = 1
	}
	o.post("/phase", record{"phase": phase, "engine": engine, "active": state})
	fmt.Println("phase:", engine, phase, []string{"end", "start"}[state])
	return nil
}

func (o options) phase(name string, engines []string, work func() error) (err error) {
	var paths []string
	defer func() {
		for i, path := range paths {
			if e := o.mark(name, engines[i], path, false); err == nil {
				err = e
			}
		}
	}()
	for _, engine := range engines {
		path := cpuPath(engine)
		if err := o.mark(name, engine, path, true); err != nil {
			return err
		}
		paths = append(paths, path)
	}
	return work()
}

func (o options) chVersion() string {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, o.client, "--query", "SELECT version()").Output()
	if s := strings.TrimSpace(string(out)); err == nil && s != "" {
		return strings.Split(s, "\n")[0]
	}
	if b, err := os.ReadFile(filepath.Join(o.root, "third_party/clickhouse.version")); err == nil && len(bytes.TrimSpace(b)) > 0 {
		return strings.TrimSpace(string(b))
	}
	return "unknown"
}

func (o options) vmVersion() string {
	client := http.Client{Timeout: 10 * time.Second}
	r, err := client.Get(strings.TrimRight(o.vmURL, "/") + "/metrics")
	if err == nil {
		defer r.Body.Close()
		b, err := io.ReadAll(r.Body)
		if err == nil {
			for _, line := range strings.Split(string(b), "\n") {
				if strings.HasPrefix(line, "vm_app_version{") {
					for _, key := range []string{`short_version="`, "tags-"} {
						if _, rest, ok := strings.Cut(line, key); ok {
							return strings.Split(rest, `"`)[0]
						}
					}
				}
			}
		}
	}
	return env("VM_VERSION", "unknown")
}

func (o options) save(start time.Time, cases []function, meta, refVersion any, ingest record, cells []record) error {
	names := make([]string, len(cases))
	for i, c := range cases {
		names[i] = c.name
	}
	failed, invalid, passed := 0, 0, 0
	for _, cell := range cells {
		switch cell["status"] {
		case "failed":
			failed++
		case "invalid_input":
			invalid++
		case "passed":
			passed++
		}
	}
	result := record{
		"started": start.UTC().Format("2006-01-02T15:04:05Z"), "started_unix": float64(start.UnixNano()) / 1e9,
		"dataset": meta, "step_ms": o.plan.Step, "t0_ms": o.plan.Start, "environment": os.Getenv("BENCH_ENVIRONMENT"),
		"timing": "HTTP query_range wall time median (ms)", "validated": len(cells) > 0 && passed == len(cells),
		"profile": o.plan.Profile, "reference_version": refVersion, "window_phase": o.windowPhase,
		"tolerances": record{"relative": o.rel, "absolute": o.abs, "tan_input": o.tan},
		"workers":    o.workers, "rate_limit": o.rate, "ch_version": o.chVersion(), "vm_version": o.vmVersion(),
		"series": o.plan.Series, "samples_per_series": o.plan.Points, "total_samples": o.plan.Series * o.plan.Points,
		"query_mode": o.mode, "query_cases": names, "iters": o.iters, "correctness_failed": failed, "ingest": ingest, "queries": cells,
	}
	if err := report.Save(o.lastRun, result); err != nil {
		return err
	}
	fmt.Println("wrote last run:", o.lastRun)
	if failed+invalid > 0 {
		return fmt.Errorf("%d failed and %d invalid query cells", failed, invalid)
	}
	return nil
}
