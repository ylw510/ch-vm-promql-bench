package promql

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"ch-vm-promql-bench/internal/dataset"
)

func command(name string, args ...string) error {
	c := exec.Command(name, args...)
	c.Stdout = os.Stdout
	c.Stderr = os.Stderr
	return c.Run()
}

// Preserve the optional custom generator protocol. Normal runs call Go directly.
func (o options) generate(dir string) error {
	p := o.plan
	if o.generator == "" {
		return dataset.Prepare(dir, p, o.encoders, o.shard<<20, dataset.GeneratorBudget)
	}
	args := []string{"--prepare-dir", dir, "--profile", p.Profile,
		"--series", strconv.Itoa(p.Series), "--samples-per-series", strconv.Itoa(p.Points),
		"--series-per-request", strconv.Itoa(p.Rows), "--batch", strconv.Itoa(p.Batch),
		"--t0-ms", strconv.FormatInt(p.Start, 10), "--step-ms", strconv.FormatInt(p.Step, 10),
		"--labels-per-series", strconv.Itoa(p.Labels)}
	return command(o.generator, args...)
}

func (o options) prepare(dir string) (*dataset.Dataset, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	if _, err := os.Stat(filepath.Join(dir, "manifest.json")); os.IsNotExist(err) {
		if err := o.generate(dir); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	d, err := dataset.Open(dir, o.workers, dataset.ReplayBudget)
	if err != nil {
		return nil, err
	}
	if d.Plan() != o.plan {
		return nil, fmt.Errorf("dataset %s does not match requested plan: %+v, want %+v", dir, d.Plan(), o.plan)
	}
	return d, nil
}

func (o options) startVM() error {
	c := exec.Command(o.startScript)
	c.Env = append(os.Environ(), "VM_DATA="+o.vmData, "VM_PID="+o.vmPID)
	c.Stderr = os.Stderr
	c.Stdout = os.Stdout
	return c.Run()
}

// Only stop the process belonging to this benchmark's PID file and storage path.
func (o options) stopVM() error {
	b, err := os.ReadFile(o.vmPID)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || pid <= 1 {
		return fmt.Errorf("invalid VM pid file %s", o.vmPID)
	}
	cmdline, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if os.IsNotExist(err) {
		return os.Remove(o.vmPID)
	}
	if err != nil {
		return err
	}
	if !bytes.Contains(cmdline, []byte("victoria-metrics")) || !bytes.Contains(cmdline, []byte("-storageDataPath="+o.vmData+"\x00")) {
		return fmt.Errorf("PID %d does not match VictoriaMetrics storage %s", pid, o.vmData)
	}
	if err = syscall.Kill(pid, syscall.SIGTERM); err != nil {
		return err
	}
	deadline := time.Now().Add(30 * time.Second)
	for syscall.Kill(pid, 0) != syscall.ESRCH {
		if time.Now().After(deadline) {
			return fmt.Errorf("VictoriaMetrics PID %d did not stop", pid)
		}
		time.Sleep(200 * time.Millisecond)
	}
	return os.Remove(o.vmPID)
}

func (o options) clear() error {
	reset := strings.TrimSpace(os.Getenv("VM_RESET_SCRIPT"))
	if reset == "" {
		path, err := filepath.Abs(o.vmData)
		if err != nil {
			return err
		}
		// Never follow a symlink or clear an unrelated directory via a mistyped flag.
		if o.vmData == "" || path == "/" || path == o.root {
			return fmt.Errorf("unsafe VM data directory %s", path)
		}
		if fi, err := os.Lstat(path); err == nil && !fi.IsDir() {
			return fmt.Errorf("expected VM data directory %s", path)
		} else if err != nil && !os.IsNotExist(err) {
			return err
		}
		items, err := os.ReadDir(path)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		if len(items) > 0 {
			if _, err := os.Stat(filepath.Join(path, "flock.lock")); err != nil {
				return fmt.Errorf("unrecognized VM data directory: %w", err)
			}
			if fi, err := os.Stat(filepath.Join(path, "data")); err != nil || !fi.IsDir() {
				return fmt.Errorf("unrecognized VM data directory %s", path)
			}
		}
		if err := o.stopVM(); err != nil {
			return err
		}
	}
	if err := command(o.client, "--query", "TRUNCATE TABLE IF EXISTS default.prometheus"); err != nil {
		return err
	}
	if reset != "" {
		return command(reset)
	}
	if err := os.MkdirAll(o.vmData, 0755); err != nil {
		return err
	}
	items, err := os.ReadDir(o.vmData)
	if err != nil {
		return err
	}
	for _, item := range items {
		if err := os.RemoveAll(filepath.Join(o.vmData, item.Name())); err != nil {
			return err
		}
	}
	return o.startVM()
}

func (o options) ingest(d *dataset.Dataset, stats record) error {
	scope, err := o.startParts()
	if err != nil {
		return err
	}
	for _, dest := range []struct{ name, base, url string }{{ch, o.chURL, o.chWrite}, {vm, o.vmURL, o.vmWrite}} {
		var result struct {
			*dataset.Stats
			TailProbe float64 `json:"tail_probe_seconds"`
			Parts     record  `json:"parts,omitempty"`
		}
		report := func(reset bool, n int64) { o.post("/ingest", record{"engine": dest.name, "reset": reset, "total": n}) }
		err = o.phase("insert", []string{dest.name}, func() error {
			report(true, 0)
			var err error
			result.Stats, err = d.Replay(dest.url, o.rate, func(n int64) { report(false, n) })
			if err == nil {
				report(false, result.Samples)
			}
			return err
		})
		if err != nil {
			return fmt.Errorf("%s ingest: %w", dest.name, err)
		}
		e := newEndpoint(dest.base, dest.name)
		elapsed, err := o.waitVisible(e)
		e.close()
		if err != nil {
			return err
		}
		result.TailProbe = elapsed
		if dest.name == ch {
			result.Parts, err = o.finishParts(scope, result.Stats)
			if err != nil {
				return err
			}
		}
		fmt.Println(dest.name, "samples/s", result.SamplesPerSecond)
		stats[dest.name] = result
	}
	return nil
}

func (o options) refreshData(stats record) (any, error) {
	var d *dataset.Dataset
	var err error
	if !o.skipIngest {
		dir := o.dir
		if dir == "" {
			parent := filepath.Dir(o.lastRun)
			if err = os.MkdirAll(parent, 0755); err != nil {
				return nil, err
			}
			dir, err = os.MkdirTemp(parent, "requests-")
			if err != nil {
				return nil, err
			}
			defer os.RemoveAll(dir)
		}
		// Verify the complete dataset and its parameters before touching either store.
		d, err = o.prepare(dir)
		if err != nil {
			return nil, err
		}
	}
	if !o.skipClear {
		err = o.clear()
	} else if !o.skipStart {
		err = o.startVM()
	}
	if err != nil {
		return nil, err
	}
	if d == nil {
		return nil, nil
	}
	return d.Metadata(), o.ingest(d, stats)
}

func (o options) run(cases []function, grid []query) error {
	start := time.Now()
	ingest := record{}
	var meta, version any
	var err error
	if o.refresh {
		meta, err = o.refreshData(ingest)
	} else if !o.skipStart {
		err = o.startVM()
	}
	if err != nil {
		return err
	}
	cells := []record{}
	if !o.noBench || o.checkOnly {
		var ref *endpoint
		if o.check && o.reference != "off" {
			base := o.reference
			if base == "auto" {
				var cleanup func()
				base, cleanup, err = o.startReference(cases)
				if err != nil {
					return fmt.Errorf("start Prometheus reference: %w", err)
				}
				defer cleanup()
			}
			version, err = referenceVersion(base)
			if err != nil {
				return err
			}
			ref = newEndpoint(base, "prometheus")
			defer ref.close()
		}
		err = o.phase("query", []string{ch, vm}, func() error {
			var err error
			cells, err = o.benchmark(grid, ref)
			return err
		})
		if err != nil {
			return err
		}
	}
	return o.save(start, cases, meta, version, ingest, cells)
}
