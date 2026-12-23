package datasetcli

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"

	"ch-vm-promql-bench/internal/dataset"
	"ch-vm-promql-bench/internal/report"
)

type remoteOptions struct {
	plan                                     dataset.Plan
	prepare, replay, verify                  string
	generator, binary, url, engine, progress string
	workers, encoders                        int
	rate, shard                              int64
}

// RemoteWrite accepts the original standalone flags, including one-shot generation and replay.
func RemoteWrite(args []string) int {
	var o remoteOptions
	f := flag.NewFlagSet("bench remote-write", flag.ContinueOnError)
	planFlags(f, &o.plan)
	f.StringVar(&o.url, "url", "http://127.0.0.1:9093/write", "Remote Write endpoint")
	f.StringVar(&o.generator, "generator", "go", "go (sharded) or single (legacy inline index)")
	f.IntVar(&o.encoders, "generator-workers", 8, "parallel encoders")
	f.Int64Var(&o.shard, "shard-mib", 256, "target compressed shard size")
	f.StringVar(&o.binary, "replay-bin", "", "optional external replay executable")
	f.IntVar(&o.workers, "workers", 8, "parallel replay connections")
	f.Int64Var(&o.rate, "rate-limit", 0, "samples per second, zero for unlimited")
	f.StringVar(&o.engine, "engine", "", "engine label for ingestion progress")
	f.StringVar(&o.progress, "progress-url", os.Getenv("BENCH_PHASE_URL"), "progress exporter URL")
	f.StringVar(&o.prepare, "prepare-dir", "", "generate only")
	f.StringVar(&o.replay, "replay-dir", "", "verify and replay an existing dataset")
	f.StringVar(&o.verify, "verify-dir", "", "verify only")
	if err := f.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	dirs := 0
	emptyDir := false
	f.Visit(func(v *flag.Flag) {
		switch v.Name {
		case "prepare-dir", "replay-dir", "verify-dir":
			dirs++
			emptyDir = emptyDir || v.Value.String() == ""
		}
	})
	if dirs > 1 || emptyDir {
		fmt.Fprintln(os.Stderr, "use a single nonempty --prepare-dir, --replay-dir or --verify-dir")
		return 2
	}
	switch o.generator {
	case "python":
		fmt.Fprintln(os.Stderr, "--generator python is an alias for --generator single. All encoding runs in Go.")
		o.generator = "single"
	case "go", "single":
	default:
		fmt.Fprintln(os.Stderr, "expected --generator go or single")
		return 2
	}
	if f.NArg() > 0 || o.workers < 1 || o.workers > 1024 || o.encoders < 1 || o.encoders > 1024 || o.rate < 0 || o.shard < 1 || o.shard > 1<<30 {
		fmt.Fprintln(os.Stderr, "invalid remote-write arguments")
		return 2
	}
	switch o.plan.Profile {
	case "mixed-v1", "gauge", "counter":
	default:
		fmt.Fprintln(os.Stderr, "expected --profile mixed-v1, gauge or counter")
		return 2
	}
	if err := o.run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func (o remoteOptions) generate(dir string) error {
	if o.generator == "single" {
		return dataset.PrepareSingleFile(dir, o.plan)
	}
	if o.binary == "" {
		return dataset.Prepare(dir, o.plan, o.encoders, o.shard<<20, dataset.GeneratorBudget)
	}
	// Third-party replay binaries accept the input fields, not derived series counts.
	if err := o.plan.Validate(); err != nil {
		return err
	}
	p := o.plan
	data, err := json.Marshal(report.Row{
		"profile": p.Profile, "name": p.Name, "series": p.Series, "samples_per_series": p.Points,
		"series_per_request": p.Rows, "samples_per_series_per_request": p.Batch,
		"t0_ms": p.Start, "step_ms": p.Step, "labels": p.Labels, "panel_series": 0, "origin_ms": 0,
	})
	if err != nil {
		return err
	}
	cmd := exec.Command(o.binary, "-prepare", "-dir", dir, "-workers", strconv.Itoa(o.encoders), "-shard-mib", strconv.FormatInt(o.shard, 10))
	cmd.Stdin, cmd.Stdout, cmd.Stderr = bytes.NewReader(data), os.Stdout, os.Stderr
	return cmd.Run()
}

func (o remoteOptions) ingest(n int64, reset bool) {
	if o.engine != "" {
		report.Post(o.progress, "/ingest", report.Row{"engine": o.engine, "reset": reset, "total": n})
	}
}

func (o remoteOptions) replayExternal(dir string) (*dataset.Stats, error) {
	cmd := exec.Command(o.binary, "-dir", dir, "-url", o.url, "-workers", strconv.Itoa(o.workers), "-rate", strconv.FormatInt(o.rate, 10))
	cmd.Stderr = os.Stderr
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(pipe)
	var stats *dataset.Stats
	for {
		var raw json.RawMessage
		err = dec.Decode(&raw)
		if err != nil {
			break
		}
		if raw[0] == '{' {
			if err = json.Unmarshal(raw, &stats); err != nil {
				break
			}
		} else {
			var total int64
			if err = json.Unmarshal(raw, &total); err != nil {
				break
			}
			o.ingest(total, false)
		}
	}
	if err != io.EOF {
		pipe.Close()
		cmd.Process.Kill()
		cmd.Wait()
		return nil, err
	}
	if err = cmd.Wait(); err != nil {
		return nil, err
	}
	if stats == nil || stats.Samples <= 0 {
		return nil, fmt.Errorf("missing replay statistics")
	}
	return stats, nil
}

func (o remoteOptions) run() error {
	if o.verify != "" {
		if o.binary != "" {
			cmd := exec.Command(o.binary, "-dir", o.verify, "-verify")
			cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
			return cmd.Run()
		}
		_, err := dataset.Open(o.verify, o.workers, dataset.ReplayBudget)
		return err
	}
	dir := o.replay
	if dir == "" {
		dir = o.prepare
		if dir == "" {
			var err error
			dir, err = os.MkdirTemp(".", ".remote-write-")
			if err != nil {
				return err
			}
			defer os.RemoveAll(dir)
		}
		if err := o.generate(dir); err != nil {
			return err
		}
		var meta dataset.Metadata
		if err := report.Read(filepath.Join(dir, "manifest.json"), &meta); err != nil {
			return err
		}
		fmt.Print("Prepared ")
		if err := json.NewEncoder(os.Stdout).Encode(meta); err != nil {
			return err
		}
		if o.prepare != "" {
			return nil
		}
	}
	var stats *dataset.Stats
	var err error
	if o.binary != "" {
		o.ingest(0, true)
		stats, err = o.replayExternal(dir)
	} else {
		d, e := dataset.Open(dir, o.workers, dataset.ReplayBudget)
		if e != nil {
			return e
		}
		o.ingest(0, true)
		stats, err = d.Replay(o.url, o.rate, func(n int64) { o.ingest(n, false) })
	}
	if err != nil {
		return err
	}
	o.ingest(stats.Samples, false)
	fmt.Print(o.engine, " ")
	return json.NewEncoder(os.Stdout).Encode(stats)
}
