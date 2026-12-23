package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"ch-vm-promql-bench/internal/report"
)

// Exercise both launch paths from outside the repository. Only list plans or
// use temporary data. No services or stored benchmark history are required.
func TestCLI(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "bench")
	script, err := filepath.Abs("../../run.sh")
	if err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	last := filepath.Join(dir, "last.json")
	history := filepath.Join(dir, "history")
	run := func(t *testing.T, code int, program string, args ...string) string {
		t.Helper()
		cmd := exec.Command(program, args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "BENCH_BIN="+bin, "BENCH_ROOT="+dir,
			"HISTORY_DIR="+history, "BENCH_LAST_RUN="+last,
			"BENCH_PHASE_URL=", "BENCH_PHASE_FILE="+filepath.Join(dir, "phases.json"))
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != code {
			t.Fatalf("%v: want exit %d, got %v\n%s", args, code, err, stderr.String())
		}
		return string(out)
	}

	t.Run("functions", func(t *testing.T) {
		direct := run(t, 0, bin, "promql", "--list-functions")
		if strings.Count(direct, "\n") != 66 || run(t, 0, script, "--list-functions") != direct {
			t.Fatal("function catalog mismatch")
		}
		only := run(t, 0, bin, "--list-functions", "--only", "timeSeriesChangesToGrid,rate")
		if !strings.Contains(only, "changes_prometheus(") || !strings.Contains(only, "bench_counter_total") {
			t.Fatal(only)
		}
		run(t, 2, bin, "--list-functions", "--only", "rate,rate")
	})
	t.Run("rollup", func(t *testing.T) {
		sizes := []string{"A 1000 1 86400 86400000 81 cases", "B 10000 15 86400 57600000 81 cases",
			"C 100000 15 86400 576000000 81 cases", "D 1000000 15 86400 5760000000 81 cases"}
		plans := func(args ...string) []string {
			out := run(t, 0, script, append([]string{"--rollup", "--list"}, args...)...)
			lines := strings.Split(strings.TrimSpace(out), "\n")
			if len(lines) != len(sizes)*82 {
				t.Fatal(len(lines))
			}
			for i, line := range lines {
				if i%82 == 0 {
					if line != sizes[i/82] {
						t.Fatalf("wrong profile: %q", line)
					}
					continue
				}
				fields := strings.Fields(line)
				lines[i] = fields[0] + "/" + fields[1]
				if lines[i] != lines[i%82] {
					t.Fatalf("case %d: %s", i, lines[i])
				}
			}
			return lines
		}
		if strings.Join(plans(), "\n") != strings.Join(plans("--standard"), "\n") {
			t.Fatal("default plan differs from --standard")
		}
		if !strings.Contains(run(t, 0, script, "--rollup", "--list", "--profiles", "B", "--cases", "E2", "S1.avg", "--ch-bin=/bin/true"), "2 cases") {
			t.Fatal("case filter")
		}
		run(t, 2, script, "--rollup", "--list", "--ch-bin", filepath.Join(dir, "missing"))
		run(t, 2, script, "--rollup", "--list", "--concurrency", "17")
	})
	t.Run("snapshots", func(t *testing.T) {
		run(t, 0, bin, "promql", "--skip-start", "--no-bench", "--ch-client", "/bin/false", "--vm-url", "invalid")
		var rec report.Row
		if err := report.Read(last, &rec); err != nil {
			t.Fatal(err)
		}
		if rec["series"] != float64(500) || rec["samples_per_series"] != float64(2000000) || rec["total_samples"] != float64(1000000000) || rec["validated"] != false || len(rec["queries"].([]any)) != 0 || len(rec["ingest"].(map[string]any)) != 0 {
			t.Fatal(rec)
		}
		rec["run"] = "compat"
		if err := report.Save(filepath.Join(history, "compat.json"), rec); err != nil {
			t.Fatal(err)
		}
		run(t, 0, bin, "snapshots")
		for _, name := range []string{"runs", "cells", "resources", "ingest", "parts"} {
			data, err := os.ReadFile(filepath.Join(dir, "dashboard", name+".jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			n := 2
			if name == "runs" {
				n++
			}
			rows := bytes.Split(bytes.TrimSpace(data), []byte("\n"))
			if len(rows) != n {
				t.Fatal(name, len(rows))
			}
			var columns, types []string
			if json.Unmarshal(rows[0], &columns) != nil || json.Unmarshal(rows[1], &types) != nil || len(columns) == 0 || len(columns) != len(types) {
				t.Fatal(name)
			}
		}
	})
	t.Run("dataset", func(t *testing.T) {
		dest := filepath.Join(dir, "prepared")
		got := run(t, 0, bin, "dataset", "generate", "--output", dest, "--series", "3", "--samples-per-series", "5", "--series-per-request", "2", "--batch", "2")
		var meta struct{ Samples int }
		if json.Unmarshal([]byte(got), &meta) != nil || meta.Samples != 15 || got != run(t, 0, bin, "dataset", "verify", "--input", dest) {
			t.Fatal(got)
		}
		if err := os.WriteFile(filepath.Join(dest, "payload.bin"), []byte("broken"), 0600); err != nil {
			t.Fatal(err)
		}
		run(t, 1, bin, "dataset", "verify", "--input", dest)
	})
}
