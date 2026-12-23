// Package datasetcli adapts the dataset and legacy replay flags to the same Go API.
package datasetcli

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"time"

	"ch-vm-promql-bench/internal/dataset"
)

func planFlags(fs *flag.FlagSet, p *dataset.Plan) {
	fs.StringVar(&p.Profile, "profile", "mixed-v1", "metric profile")
	fs.IntVar(&p.Series, "series", 500, "number of series")
	fs.IntVar(&p.Points, "samples-per-series", 2000000, "points per series")
	fs.IntVar(&p.Batch, "batch", 50000, "points per series per request")
	fs.IntVar(&p.Batch, "samples-per-series-per-request", 50000, "alias of --batch")
	fs.IntVar(&p.Rows, "series-per-request", 1, "series per request")
	fs.IntVar(&p.Labels, "labels-per-series", 3, "label count")
	fs.Int64Var(&p.Start, "t0-ms", 1704067200000, "first timestamp in milliseconds")
	fs.Int64Var(&p.Step, "step-ms", 1000, "sample interval in milliseconds")
	fs.StringVar(&p.Name, "name", "bench_metric", "metric name")
}

func Run(args []string, legacy bool) int {
	op := ""
	if !legacy {
		if len(args) == 0 || args[0] == "--help" || args[0] == "-h" {
			fmt.Println("bench dataset generate --output DIR [--profile mixed-v1|gauge|counter|A|B|C|D]\nbench dataset verify --input DIR\nbench dataset replay --input DIR --engine clickhouse|vm [--url URL]")
			if len(args) == 0 {
				return 2
			}
			return 0
		}
		op, args = args[0], args[1:]
		if op != "generate" && op != "verify" && op != "replay" {
			fmt.Fprintln(os.Stderr, "unknown dataset command:", op)
			return 2
		}
	}
	fs := flag.NewFlagSet("dataset "+op, flag.ContinueOnError)
	var p dataset.Plan
	var dir string
	var generate, verify bool
	var mirror string
	writers := 6
	if legacy {
		fs.BoolVar(&generate, "prepare", false, "read generation plan from stdin")
		fs.BoolVar(&verify, "verify", false, "check files without sending")
		fs.StringVar(&mirror, "mirror-url", "", "second streaming endpoint")
		fs.IntVar(&writers, "writers", 6, "ordered streaming lanes")
	} else if op == "generate" {
		fs.StringVar(&dir, "output", "", "output directory")
		planFlags(fs, &p)
		fs.IntVar(&p.Panel, "panel-series", 128, "rollup panel width")
	} else {
		fs.StringVar(&dir, "input", "", "prepared directory")
	}
	fs.StringVar(&dir, "dir", "", "dataset directory")
	url := fs.String("url", "", "remote write URL")
	engine := fs.String("engine", "", "clickhouse or vm")
	workers := fs.Int("workers", 4, "parallel encoders or persistent connections")
	rate := fs.Int64("rate", 0, "sample rate, zero for unlimited")
	shard := fs.Int64("shard-mib", 256, "target compressed file size")
	queue := fs.Int64("queue-mib", 256, "maximum buffered replay payload")
	buffers := fs.Int64("buffers-mib", 512, "encoder buffer budget")
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 || *workers < 1 || *workers > 1024 || *rate < 0 || writers < 1 || writers > 1024 || *shard < 1 || *shard > 1<<30 || *queue < 1 || *queue > 1<<30 || *buffers < 1 || *buffers > 1024 || generate && verify {
		fmt.Fprintln(os.Stderr, "invalid dataset arguments")
		return 2
	}
	runtime.GOMAXPROCS(*workers)
	fail := func(err error) int { fmt.Fprintln(os.Stderr, err); return 1 }
	if generate {
		dec := json.NewDecoder(os.Stdin)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&p); err != nil {
			return fail(err)
		}
		if *url != "" || mirror != "" {
			if *url == "" || mirror == "" || dir != "" {
				return fail(fmt.Errorf("use both streaming endpoints without -dir"))
			}
			if err := dataset.Stream(p, *workers, writers, *buffers<<20, []string{*url, mirror}, os.Stdout); err != nil {
				return fail(err)
			}
			return 0
		}
	}
	if op == "generate" {
		explicit := map[string]bool{}
		fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
		switch p.Profile {
		case "A", "B", "C", "D":
			for _, k := range []string{"series", "samples-per-series", "batch", "samples-per-series-per-request", "series-per-request", "labels-per-series", "step-ms", "name"} {
				if explicit[k] {
					return fail(fmt.Errorf("use --profile rollup-v1 for custom --%s", k))
				}
			}
			p.Series = map[string]int{"A": 1000, "B": 10000, "C": 100000, "D": 1000000}[p.Profile]
			p.Step = 15000
			if p.Profile == "A" {
				p.Step = 1000
			}
			p.Points = int(86400000 / p.Step)
			if !explicit["t0-ms"] {
				p.Start = (time.Now().Unix()/3600*3600-2*86400)*1000 + p.Step
			}
			p.Profile = "rollup-v1"
			p.Name = "http_requests_total"
			p.Batch = p.Points
			p.Rows = 1000000 / p.Batch
		}
		if p.Profile == "rollup-v1" {
			p.Labels = 7
			p.Origin = p.Start
			if !explicit["name"] {
				p.Name = "http_requests_total"
			}
			if p.Panel > p.Series {
				p.Panel = p.Series
			}
		} else {
			p.Panel = 0
		}
	}
	if generate || op == "generate" {
		if err := dataset.Prepare(dir, p, *workers, *shard<<20, *buffers<<20); err != nil {
			return fail(err)
		}
		if generate {
			return 0
		}
	}
	d, err := dataset.Open(dir, *workers, *queue<<20)
	if err != nil {
		return fail(err)
	}
	if verify {
		return 0
	}
	if op == "generate" || op == "verify" {
		if err := json.NewEncoder(os.Stdout).Encode(d.Metadata()); err != nil {
			return fail(err)
		}
		return 0
	}
	if *engine != "" {
		var defaultURL string
		switch *engine {
		case "clickhouse", "ch":
			defaultURL = os.Getenv("CH_WRITE_URL")
			if defaultURL == "" {
				defaultURL = "http://127.0.0.1:9093/write"
			}
		case "vm", "victoriametrics":
			defaultURL = os.Getenv("VM_WRITE_URL")
			if defaultURL == "" {
				defaultURL = "http://127.0.0.1:8428/api/v1/write"
			}
		default:
			return fail(fmt.Errorf("unsupported engine %q", *engine))
		}
		if *url == "" {
			*url = defaultURL
		}
	}
	stats, err := d.Replay(*url, *rate, func(n int64) { fmt.Println(n) })
	if err != nil {
		return fail(err)
	}
	if err = json.NewEncoder(os.Stdout).Encode(stats); err != nil {
		return fail(err)
	}
	return 0
}
