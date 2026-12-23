package rollup

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"ch-vm-promql-bench/internal/dataset"
	"ch-vm-promql-bench/internal/report"
)

type row = report.Row
type segment struct {
	plan     dataset.Plan
	dir, key string
	reused   bool
}

type runner struct {
	context.Context
	options
	out, work string
	panel     int
	*servers
}

func plan(metric string, n, first, points, step, panel, origin int) dataset.Plan {
	batch := min(points, 100000)
	return dataset.Plan{
		Profile: "rollup-v1", Name: metric, Series: n,
		Points: points, Rows: min(n, 1000000/batch), Batch: batch,
		Start: int64(first) * 1000, Step: int64(step) * 1000, Labels: 7,
		Panel: panel, Origin: int64(origin) * 1000,
	}
}

// Existing directories are named by the hash of the sorted, space-separated JSON plan.
func key(p dataset.Plan) string {
	spec := fmt.Sprintf(`{"labels": %d, "name": %q, "origin_ms": %d, "panel_series": %d, `+
		`"profile": %q, "samples_per_series": %d, "samples_per_series_per_request": %d, `+
		`"series": %d, "series_per_request": %d, "step_ms": %d, "t0_ms": %d}`,
		p.Labels, p.Name, p.Origin, p.Panel, p.Profile, p.Points, p.Batch, p.Series, p.Rows, p.Step, p.Start)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(spec)))
}

func (r *runner) prepare(p dataset.Plan, live bool) (segment, error) {
	s := segment{plan: p}
	if err := r.Err(); err != nil {
		return s, err
	}
	if err := p.Validate(); err != nil {
		return s, err
	}
	if !live {
		s.key = key(p)
		s.dir = filepath.Join(r.DatasetDir, s.key)
		_, err := os.Stat(s.dir)
		if err == nil {
			s.reused = true
		} else if !os.IsNotExist(err) {
			return s, err
		}
	}
	if !s.reused {
		tmp, err := os.MkdirTemp(r.DatasetDir, ".generate-")
		if err != nil {
			return s, err
		}
		defer os.RemoveAll(tmp)
		staging := filepath.Join(tmp, "new")
		if err = dataset.PrepareContext(r.Context, staging, p, r.GeneratorWorkers, int64(r.ShardMiB)<<20, dataset.GeneratorBudget); err != nil {
			return s, err
		}
		if live {
			s.dir = filepath.Join(r.DatasetDir, "live-"+filepath.Base(tmp))
		}
		if err = os.Rename(staging, s.dir); err != nil {
			return s, err
		}
	}
	return s, nil
}

func (r *runner) open(s segment) (*dataset.Dataset, error) {
	d, err := dataset.OpenContext(r.Context, s.dir, r.IngestWorkers, dataset.ReplayBudget)
	if err != nil {
		return nil, err
	}
	if d.Plan() != s.plan {
		return nil, fmt.Errorf("wrong dataset in %s", s.dir)
	}
	return d, nil
}

func history(p scale, end, panel int, cases []workload) (row, []dataset.Plan) {
	start := end - p.duration + p.interval
	main := plan(requests, p.n, start, p.duration/p.interval, p.interval, panel, start)
	plans := []dataset.Plan{main}
	first, width := start, 0
	type fixture struct {
		name          string
		n, step, span int
	}
	extras := []fixture{
		{aggregate, hits["H1"].inputs, 15, 6*hour + 300},
		{dense, hits["H3"].inputs, 15, 6*hour + 300},
		{sparse, hits["H5"].inputs, 240, 6*hour + 240},
		{gauge, panel, p.interval, 86400},
		{errorsMetric, panel, p.interval, 86400},
	}
	needed := map[string]bool{}
	for _, c := range cases {
		if c.refresh != 0 {
			continue
		}
		for _, qs := range [][]query{c.seed, c.targets} {
			for _, q := range qs {
				if strings.Contains(q.expr, requests) {
					lo := q.start - 300
					if strings.Contains(q.expr, "[15m]") {
						lo = q.start - 900
					}
					if lo < start {
						first = min(first, lo)
						if n, _ := c.dimensions(p, panel); n > width {
							width = n
						}
					}
				}
				for _, f := range extras {
					if strings.Contains(q.expr, f.name) {
						needed[f.name] = true
					}
				}
			}
		}
	}
	extra := (start - first) / p.interval
	if extra > 0 {
		plans = append(plans, plan(requests, width, first, extra, p.interval, panel, start))
	}
	fixtures := row{requests: row{"series": p.n, "step": p.interval, "samples": p.n * main.Points, "lookback_samples": width * extra}}
	for _, f := range extras {
		if !needed[f.name] {
			continue
		}
		lo := end - f.span + f.step
		if f.name == sparse {
			lo -= f.step
		}
		pts := f.span / f.step
		plans = append(plans, plan(f.name, f.n, lo, pts, f.step, panel, lo))
		fixtures[f.name] = row{"series": f.n, "step": f.step, "samples": f.n * pts}
	}
	return fixtures, plans
}

func (r *runner) replay(s segment, d *dataset.Dataset) error {
	stats := row{}
	for _, engine := range []string{"ch", "vm"} {
		path := "/write"
		if engine == "vm" {
			path = "/api/v1/write"
		}
		if err := r.Err(); err != nil {
			return err
		}
		st, err := d.Replay(r.base[engine]+path, 0, nil)
		if err != nil {
			return err
		}
		if st.Samples != d.Metadata().Samples {
			return fmt.Errorf("incomplete %s replay of %s", engine, s.plan.Name)
		}
		stats[engine] = st
	}
	if _, err := r.get("vm", "/internal/force_flush"); err != nil {
		return err
	}
	result := row{"mode": "replay", "reused": s.reused, "dataset": d.Metadata(), "ingest": stats}
	if s.key != "" {
		result["key"] = s.key
		result["directory"] = s.dir
	}
	return report.Append(filepath.Join(r.out, "loads.jsonl"), result)
}

func (r *runner) verify(p dataset.Plan, end, expected int) error {
	ch, err := r.sql(fmt.Sprintf("SELECT sum(length(samples)) FROM rc WHERE metric_name='%s'", p.Name))
	if err != nil {
		return err
	}
	params := url.Values{"query": {fmt.Sprintf("sum(count_over_time(%s[%ds]))", p.Name, end-int(p.Start/1000)+1)}, "time": {strconv.Itoa(end)}, "nocache": {"1"}}
	data, err := r.get("vm", "/api/v1/query?"+params.Encode())
	if err != nil {
		return err
	}
	var body struct {
		Data struct{ Result []struct{ Value [2]any } }
	}
	if err = json.Unmarshal(data, &body); err != nil {
		return err
	}
	if len(body.Data.Result) != 1 || ch != strconv.Itoa(expected) || fmt.Sprint(body.Data.Result[0].Value[1]) != ch {
		return fmt.Errorf("%s expected %d samples, CH %s VM %.500s", p.Name, expected, ch, data)
	}
	fmt.Printf("Checked %s in both stores: %d samples\n", p.Name, expected)
	return nil
}

type liveGrid struct {
	metric       string
	origin, last int
}

func (g *liveGrid) advance(r *runner, end int) error {
	if wait := time.Until(time.Unix(int64(end), 0)); wait > 0 {
		select {
		case <-r.Done():
			return r.Err()
		case <-time.After(wait):
		}
	}
	start := g.last + 15
	if start > end {
		return nil
	}
	s, err := r.prepare(plan(g.metric, r.panel, start, (end-start)/15+1, 15, r.panel, g.origin), true)
	if err != nil {
		return err
	}
	defer os.RemoveAll(s.dir)
	d, err := r.open(s)
	if err != nil {
		return err
	}
	if err = r.replay(s, d); err != nil {
		return err
	}
	g.last = end
	return nil
}
