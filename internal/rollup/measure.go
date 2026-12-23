package rollup

import (
	"context"
	"fmt"
	"math"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"ch-vm-promql-bench/internal/rangeapi"
)

type matrix struct {
	name          string
	shift, points int
	series        map[string][]rangeapi.Point
}

func decode(data []byte, q query, allowPhase bool) (matrix, error) {
	m := matrix{series: make(map[string][]rangeapi.Point)}
	results, _, err := rangeapi.Decode(data)
	if err != nil {
		return m, err
	}
	if len(results) == 0 {
		return m, fmt.Errorf("empty result for %s", q.expr)
	}
	for i, s := range results {
		name := s.Metric["__name__"]
		if (name != "" && (name != gauge || !strings.Contains(q.expr, gauge))) || (i > 0 && m.name != name) {
			return m, fmt.Errorf("unexpected metric name %q", name)
		}
		m.name = name
		delete(s.Metric, "__name__")
		k := s.Key()
		if len(s.Values) == 0 || m.series[k] != nil {
			return m, fmt.Errorf("empty or duplicate series %s", k)
		}
		if i == 0 && allowPhase {
			m.shift = s.Values[0].Stamp - q.start
		}
		if m.shift != 0 && m.shift != -15 {
			return m, fmt.Errorf("unexpected grid shift %d", m.shift)
		}
		lo, hi := q.start+m.shift, q.end+m.shift
		for j, p := range s.Values {
			if p.Stamp < lo || p.Stamp > hi || (p.Stamp-lo)%q.step != 0 || j > 0 && p.Stamp <= s.Values[j-1].Stamp || math.IsNaN(p.Value) || math.IsInf(p.Value, 0) {
				return m, fmt.Errorf("invalid sample %v for %s", p, q.expr)
			}
		}
		if !strings.Contains(q.expr, sparse) && len(s.Values) != (hi-lo)/q.step+1 {
			return m, fmt.Errorf("truncated grid for %s", k)
		}
		m.series[k] = s.Values
		m.points += len(s.Values)
	}
	return m, nil
}

func (a matrix) compare(b matrix) (string, error) {
	if len(a.series) != len(b.series) {
		return "", fmt.Errorf("different output cardinality")
	}
	for k, x := range a.series {
		y, ok := b.series[k]
		if !ok {
			return "", fmt.Errorf("missing series %s", k)
		}
		if a.shift != b.shift {
			continue
		}
		if len(x) != len(y) {
			return "", fmt.Errorf("different grid sizes for %s", k)
		}
		for i, p := range x {
			v := y[i]
			tol := math.Max(1e-12, 1e-9*math.Max(math.Abs(p.Value), math.Abs(v.Value)))
			if p.Stamp != v.Stamp || math.Abs(p.Value-v.Value) > tol {
				return "", fmt.Errorf("different samples for %s: %v vs %v", k, p, v)
			}
		}
	}
	if a.shift != b.shift {
		return "grid_diff", nil
	}
	if a.name != b.name {
		return "label_diff", nil
	}
	return "passed", nil
}

// One persistent transport per worker. Preconnect before the first timed wave,
// after any long seed or live data preparation.
type lane struct {
	client *http.Client
	first  net.Conn
	mu     sync.Mutex
}

func (l *lane) connect(ctx context.Context, addr string) error {
	d := &net.Dialer{Timeout: 45 * time.Second}
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	l.first = c
	tr := &http.Transport{DisableCompression: true, MaxConnsPerHost: 1, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		l.mu.Lock()
		conn := l.first
		l.first = nil
		l.mu.Unlock()
		if conn != nil {
			return conn, nil
		}
		return d.DialContext(ctx, network, address)
	}}
	l.client = &http.Client{Transport: tr, Timeout: 210 * time.Second}
	return nil
}

func (l *lane) close() {
	if l.client != nil {
		l.client.CloseIdleConnections()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.first != nil {
		l.first.Close()
		l.first = nil
	}
}

type trial struct {
	rangeapi.Reply
	id  string
	err error
}

// Shared queries fan out to all lanes. Mixed batches carry one query per lane.
func queryFor(queries []query, i int) query {
	if len(queries) == 1 {
		return queries[0]
	}
	return queries[i]
}

func (r *runner) wave(lanes []lane, engine, mode, prefix string, queries []query) ([]trial, float64, error) {
	if len(queries) != 1 && len(queries) != len(lanes) {
		return nil, 0, fmt.Errorf("expected one query or one per worker")
	}
	replies := make([]trial, len(lanes))
	reqs := make([]*http.Request, len(lanes))
	for i := range lanes {
		v := queryFor(queries, i).params()
		if mode == "off" {
			v.Set("nocache", "1")
		}
		req, err := http.NewRequestWithContext(r.Context, "GET", r.base[engine]+"/api/v1/query_range?"+v.Encode(), nil)
		if err != nil {
			return nil, 0, err
		}
		if lanes[i].client == nil {
			if err = lanes[i].connect(r.Context, req.URL.Host); err != nil {
				return nil, 0, err
			}
		}
		replies[i].id = fmt.Sprintf("%s_%s_%d", prefix, mode, i)
		if engine == "ch" {
			req.Header.Set("X-ClickHouse-Query-Id", replies[i].id)
		}
		reqs[i] = req
	}
	var ready, done sync.WaitGroup
	ready.Add(len(lanes))
	done.Add(len(lanes))
	for i := range lanes {
		go func(i int) {
			defer done.Done()
			ready.Done()
			ready.Wait()
			replies[i].Reply, replies[i].err = rangeapi.Fetch(lanes[i].client, reqs[i])
		}(i)
	}
	done.Wait()
	lo, hi := replies[0].Start, replies[0].Stop
	for _, v := range replies {
		if v.err != nil {
			return nil, 0, fmt.Errorf("%s %s: %w", engine, v.id, v.err)
		}
		if v.Start.Before(lo) {
			lo = v.Start
		}
		if v.Stop.After(hi) {
			hi = v.Stop
		}
	}
	return replies, hi.Sub(lo).Seconds() * 1000, nil
}

type measurement struct {
	rows   []row
	status string
	seeds  map[string]int
	lanes  map[string][]lane
}

func (m *measurement) paired(r *runner, c workload, queries []query, prefix string, turn int) error {
	ref := map[query]matrix{}
	engines, modes := []string{"vm", "ch"}, []string{"off", "on"}
	if turn%2 != 0 {
		engines[0], engines[1] = "ch", "vm"
	}
	if turn%4 >= 2 {
		modes[0], modes[1] = "on", "off"
	}
	for _, mode := range modes {
		for _, engine := range engines {
			replies, span, err := r.wave(m.lanes[engine], engine, mode, prefix, queries)
			if err != nil {
				return err
			}
			for i, v := range replies {
				q := queryFor(queries, i)
				answer, err := decode(v.Data, q, c.name == "K7" && engine == "vm" && mode == "on")
				if err != nil {
					return fmt.Errorf("%s %s: %w", engine, v.id, err)
				}
				if baseline, ok := ref[q]; ok {
					status, e := baseline.compare(answer)
					if e != nil {
						return fmt.Errorf("%s %s: %w", engine, v.id, e)
					}
					if status != "passed" {
						m.status = status
					}
				} else {
					ref[q] = answer
				}
				if h, ok := hits[c.name]; ok && len(answer.series) != h.outputs {
					return fmt.Errorf("%s expected %d series, got %d", c.name, h.outputs, len(answer.series))
				}
				m.rows = append(m.rows, row{
					"case_id": c.name, "workers": c.workers, "id": v.id,
					"engine": engine, "mode": mode, "ms": v.Millis(),
					"batch_ms": span, "bytes": len(v.Data), "series": len(answer.series),
					"shift": answer.shift, "points": answer.points, "query": q.expr,
					"start": q.start, "end": q.end, "step": q.step,
				})
				replies[i].Data = nil
			}
		}
	}
	return nil
}

func (r *runner) measure(c workload, prefix string, before *counters) (row, []row, error) {
	m := measurement{status: "passed", seeds: map[string]int{}, lanes: map[string][]lane{}}
	for _, e := range []string{"ch", "vm"} {
		m.lanes[e] = make([]lane, c.workers)
		for i := range m.lanes[e] {
			defer m.lanes[e][i].close()
		}
	}
	for round := 0; round < r.Rounds; round++ {
		if _, err := r.sql("SYSTEM CLEAR TIME SERIES CACHES rc"); err != nil {
			return nil, nil, err
		}
		if _, err := r.get("vm", "/internal/resetRollupResultCache"); err != nil {
			return nil, nil, err
		}
		pair := func(tick int, qs []query) error {
			return m.paired(r, c, qs, fmt.Sprintf("%s_%d_%d", prefix, round, tick), round*3+tick)
		}
		if c.refresh > 0 {
			anchor := int(time.Now().Unix()) / c.refresh * c.refresh
			g := liveGrid{metric: fmt.Sprintf("live_requests_%s_%d_total", prefix, round), origin: anchor + c.seed[0].start - 300}
			g.last = g.origin - 15
			if err := g.advance(r, anchor-c.refresh); err != nil {
				return nil, nil, err
			}
			target := c.targets[0]
			target.expr = strings.ReplaceAll(target.expr, "live_requests_total", g.metric)
			if err := r.seed(target.shift(anchor-c.refresh), m.seeds); err != nil {
				return nil, nil, err
			}
			for tick := 0; tick < r.LiveSteps; tick++ {
				end := anchor + tick*c.refresh
				if err := g.advance(r, end); err != nil {
					return nil, nil, err
				}
				if err := pair(tick, []query{target.shift(end)}); err != nil {
					return nil, nil, err
				}
				if int(time.Now().Unix()) >= end+c.refresh {
					m.status = "live_overrun"
				}
			}
		} else {
			for _, q := range c.seed {
				if err := r.seed(q, m.seeds); err != nil {
					return nil, nil, err
				}
			}
			if c.name[0] == 'P' {
				if err := pair(0, c.targets); err != nil {
					return nil, nil, err
				}
			} else {
				for tick, q := range c.targets {
					if err := pair(tick, []query{q}); err != nil {
						return nil, nil, err
					}
				}
			}
		}
	}
	summary, err := r.diagnostics(c, prefix, before, &m)
	if err != nil {
		return nil, nil, err
	}
	for _, e := range []string{"ch", "vm"} {
		for _, mode := range []string{"on", "off"} {
			var times []float64
			var batches, total float64
			for _, v := range m.rows {
				if v["engine"] != e || v["mode"] != mode {
					continue
				}
				if len(times)%c.workers == 0 {
					batches += v["batch_ms"].(float64)
				}
				t := v["ms"].(float64)
				times = append(times, t)
				total += t
			}
			sort.Float64s(times)
			n := len(times)
			key := e + "_" + mode
			summary[key] = (times[(n-1)/2] + times[n/2]) / 2
			summary[key+"_mean"] = total / float64(n)
			summary[key+"_qps"] = float64(n) * 1000 / batches
			summary[key+"_p95"] = nil
			if n >= 20 {
				summary[key+"_p95"] = times[(95*n+99)/100-1]
			}
		}
	}
	return summary, m.rows, nil
}
