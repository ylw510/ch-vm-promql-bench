// Package rollup benchmarks paired range queries against private ClickHouse and VM instances.
package rollup

import (
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

const (
	hour         = 3600
	requests     = "http_requests_total"
	errorsMetric = "http_errors_total"
	gauge        = "cpu_usage"
	sparse       = "rc_sparse"
	aggregate    = "rc_aggregate_total"
	dense        = "rc_dense_total"
	windowSeries = 10000
	panelRate    = `rate(http_requests_total{panel="yes"}[5m])`
	errorRate    = `rate(http_errors_total{panel="yes"}[5m])`
	avg          = "avg_over_time(cpu_usage[5m])"
)

type scale struct{ n, interval, duration int }

var profiles = map[string]scale{"A": {1000, 1, 86400}, "B": {10000, 15, 86400}, "C": {100000, 15, 86400}, "D": {1000000, 15, 86400}}

var families = map[byte]string{'C': "Cold", 'H': "Full hit", 'S': "Sliding", 'Z': "Zoom", 'K': "Key change", 'E': "Subexpressions", 'R': "Live", 'P': "Concurrency"}

var hits = map[string]struct{ inputs, outputs int }{"H1": {100000, 1}, "H2": {100000, 100}, "H3": {10000, 10000}, "H4": {1000, 1000}, "H5": {10000, 10000}}

func min(x, y int) int {
	if x < y {
		return x
	}
	return y
}

type query struct {
	expr             string
	start, end, step int
}

func (q query) shift(s int) query {
	q.start += s
	q.end += s
	return q
}

func (q query) params() url.Values {
	return url.Values{"query": {q.expr}, "start": {strconv.Itoa(q.start)}, "end": {strconv.Itoa(q.end)}, "step": {strconv.Itoa(q.step)}}
}

type workload struct {
	name, title      string
	seed, targets    []query
	workers, refresh int
}

func (c workload) dimensions(p scale, panel int) (int, int) {
	n, step := min(p.n, windowSeries), p.interval
	expr := c.targets[0].expr
	switch {
	case hits[c.name].inputs != 0:
		n = hits[c.name].inputs
	case c.name == "C2":
		n = p.n
	case c.refresh > 0 || strings.Contains(expr, gauge) || strings.Contains(expr, `panel="yes"`):
		n = min(p.n, panel)
	case c.name == "K4":
		n = (n + 99) / 100
	}
	if c.refresh > 0 || strings.Contains(expr, aggregate) || strings.Contains(expr, dense) {
		step = 15
	}
	if c.name == "H5" {
		step = 240
	}
	return n, step
}

func catalogue(p scale, end int, o options) []workload {
	var all []workload
	rate := func(metric string) string { return "rate(" + metric + "[5m])" }
	group := func(expr string) string { return "sum by (job) (" + expr + ")" }
	window, fleet, grid, long, filter := requests, requests, requests, requests, requests+`{job="0"}`
	if p.n > windowSeries {
		window += `{window="yes"}`
		filter = requests + `{window="yes",job="0"}`
	}
	// Fixed hit cases keep the same input and output widths on every scale.
	if p.n < hits["H1"].inputs {
		fleet = aggregate
	} else if p.n > hits["H1"].inputs {
		fleet += `{fleet="yes"}`
	}
	if p.n < hits["H3"].inputs {
		grid = dense
	} else {
		grid = window
	}
	if p.n != hits["H4"].inputs {
		long += `{long_grid="yes"}`
	}
	grouped := group(rate(window))
	q := func(expr string) query { return query{expr, end - 6*hour, end, 60} }
	small := query{grouped, end - 2400, end - 600, 60}
	add := func(name, title string, target query, seed ...query) {
		all = append(all, workload{name, title, seed, []query{target}, 1, 0})
	}
	add("C1", "Per-series rate", q(rate(window)))
	cold := small
	cold.expr = group(rate(requests))
	add("C2", "Grouped rate · all series", cold)
	add("C3", "Hourly p95", q("quantile_over_time(0.95, cpu_usage[1h])"))
	add("C4", "Rolling mean", q(avg))
	for i, x := range []struct {
		title string
		t     query
	}{
		{"Global rate", q("sum(" + rate(fleet) + ")")}, {"100 jobs", q(group(rate(fleet)))},
		{"Dense grid", q(rate(grid))}, {"Long grid", query{rate(long), end - 86400, end, 15}},
		{"Sparse grid", q("count_over_time(rc_sparse[1m])")},
	} {
		add(fmt.Sprint("H", i+1), x.title, x.t, x.t)
	}
	for i, minutes := range []int{1, 5, 30, 180, -5, -180, 361} {
		for _, variant := range []struct{ name, expr string }{{"rate", panelRate}, {"group", grouped}, {"avg", avg}} {
			seed := q(variant.expr).shift(-7 * hour)
			ticks := 1
			if i == 0 {
				ticks = o.Ticks
			}
			targets := make([]query, ticks)
			for j := range targets {
				targets[j] = seed.shift((j + 1) * minutes * 60)
			}
			all = append(all, workload{fmt.Sprintf("S%d.%s", i+1, variant.name), fmt.Sprintf("%+d min · %s", minutes, variant.name), []query{seed}, targets, 1, 0})
		}
	}
	center := func(hours, step int) query {
		return query{grouped, end - 12*hour - hours*1800, end - 12*hour + hours*1800, step}
	}
	z := center(6, 60)
	for i, h := range []int{1, 3, 8, 24, 24} {
		step := 60
		if i == 4 {
			step = 300
		}
		add(fmt.Sprint("Z", i+1), fmt.Sprintf("6h to %dh", h), center(h, step), z)
	}
	left, right := z, z
	left.end = left.start + 7200
	right.start = right.end - 7200
	add("Z6", "Fill middle gap", z, left, right)
	base := func(expr string) query { return q(expr).shift(-7 * hour) }
	k := base(grouped)
	for i, step := range []int{30, 300} {
		t := k
		t.step = step
		add(fmt.Sprint("K", i+1), fmt.Sprintf("%ds resolution", step), t, k)
	}
	add("K3", "15m lookback", base(strings.ReplaceAll(grouped, "[5m]", "[15m]")), k)
	add("K4", "Job filter", base(group(rate(filter))), k)
	add("K5", "Increase", base(strings.ReplaceAll(grouped, "rate(", "increase(")), k)
	add("K6", "Group by instance", base("sum by (instance) ("+panelRate+")"), base(group(panelRate)))
	add("K7", "15s phase shift", k.shift(15), k)
	a, b := q(errorRate), q(panelRate)
	ratio := q(errorRate + " / " + panelRate)
	add("E1", "One branch", ratio, a)
	add("E2", "Both branches", ratio, a, b)
	add("E3", "Scale ratio", q("100 * ("+ratio.expr+")"), ratio)
	add("E4", "Change operator", q(errorRate+" + "+panelRate), ratio)
	add("E5", "Scale rate", q("100 * "+errorRate), a)
	add("E6", "Group ratio", q(group(errorRate)+" / "+group(panelRate)), q(group(errorRate)), q(group(panelRate)))
	add("E7", "Slide both", ratio, a.shift(-60), b.shift(-60))
	live := func(name, title string, span, step, workers int) {
		t := query{group(rate("live_requests_total")), -span, 0, step}
		all = append(all, workload{name, title, []query{t.shift(-step)}, []query{t}, workers, step})
	}
	for i, v := range [][2]int{{300, 15}, {600, 15}, {1800, 15}, {3600, 15}, {21600, 60}, {86400, 60}, {604800, 300}} {
		live(fmt.Sprint("R", i+1), fmt.Sprintf("Live %d min", v[0]/60), v[0], v[1], 1)
	}
	levels := append([]int(nil), o.Concurrency...)
	sort.Ints(levels)
	for i, title := range []string{"Cold batch", "Warm batch", "Tail batch", "Mixed ranges", "Mixed expressions", "Live batch"} {
		for _, n := range levels {
			c := workload{fmt.Sprint("P", i+1), title, nil, []query{small}, n, 0}
			switch i {
			case 1:
				c.seed = []query{small}
			case 2:
				c.seed = []query{small.shift(-60)}
			case 3, 4:
				s := small
				if i == 3 {
					s.step = 15
					c.seed = []query{s}
				}
				c.targets = make([]query, n)
				for j := range c.targets {
					if i == 3 {
						c.targets[j] = s.shift((j + 1) * 15)
					} else {
						s.expr = strings.ReplaceAll(grouped, "[5m]", fmt.Sprintf("[%ds]", 300+j*15))
						c.targets[j] = s
					}
				}
			case 5:
				live(c.name, title, hour, 60, n)
				continue
			}
			all = append(all, c)
		}
	}
	return all
}
