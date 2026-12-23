package promql

import (
	"fmt"
	"strconv"
	"strings"
)

type function struct{ name, family, alias, vmName, template string }

func (f function) counter() bool    { return oneOf(f.name, "rate", "irate", "increase", "resets") }
func (f function) twoSamples() bool { return f.family == "rates" || f.name == "predict_linear" }
func (f function) windowed() bool   { return f.family == "legacy" || f.family == "rates" }
func oneOf(x string, choices ...string) bool {
	for _, v := range choices {
		if x == v {
			return true
		}
	}
	return false
}

func selectCases(o options) ([]function, error) {
	var out []function
	if o.only != "" {
		seen := map[string]bool{}
		for _, raw := range strings.Split(o.only, ",") {
			name := strings.TrimSpace(raw)
			found := false
			for _, f := range catalog {
				if name != "" && (name == f.name || name == f.alias) {
					if seen[f.name] {
						return nil, fmt.Errorf("duplicate case %s", f.name)
					}
					seen[f.name] = true
					found = true
					out = append(out, f)
					break
				}
			}
			if !found {
				return nil, fmt.Errorf("unknown or empty case %q, see --list-functions", name)
			}
		}
	} else {
		for _, f := range catalog {
			if o.suite == "all" || o.suite == f.family || o.suite == "extended" && f.family != "legacy" {
				out = append(out, f)
			}
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("unknown suite %q", o.suite)
	}
	for _, f := range out {
		if !f.counter() && o.plan.Gauges == 0 {
			return nil, fmt.Errorf("%s needs gauge series", f.name)
		}
	}
	return out, nil
}

type query struct {
	function
	expr   [2]string
	kind   string
	inputs int
	// HTTP start may include a synthetic pre-data window.
	start, compareStart, end, step, window int
	full                                   bool
}

func (o options) makeQuery(f function, step, window int) query {
	q := query{function: f, step: step, window: window, kind: "gauge", inputs: o.plan.Gauges,
		start: o.start - window, compareStart: o.start, end: o.start + o.sampleStep*o.plan.Points - 1}
	metric := gaugeMetric
	if f.counter() {
		if o.plan.Counters == 0 {
			q.kind = "invalid_counter"
		} else {
			metric = counterMetric
			q.inputs = o.plan.Counters
			q.kind = "counter"
		}
	}
	selector := metric + `{job="bench"}`
	if o.mode == "single" {
		q.inputs = 1
		selector = metric + `{job="bench",instance="i-0"}`
	}
	for i, name := range []string{f.name, f.vmName} {
		if name == "" {
			name = f.name
		}
		q.expr[i] = strings.NewReplacer("{fn}", name, "{selector}", selector, "{window}", strconv.Itoa(window)).Replace(f.template)
	}
	if f.twoSamples() {
		q.start = o.start + (o.sampleStep+step-1)/step*step
		q.compareStart = q.start
	}
	if window > 0 && o.windowPhase != "both" {
		q.start = q.compareStart
		if o.windowPhase == "partial" {
			if last := o.start + window - 1; last < q.end {
				q.end = last
			}
		} else if first := o.start + (window+step-1)/step*step; first > q.start {
			q.start = first
		}
		q.compareStart = q.start
	}
	return q
}

var configs = [][2]int{{60, 60}, {60, 300}, {60, 600}, {60, 3600}, {60, 7200}, {15, 3600}, {15, 7200}}

func (o options) grid(cases []function) ([]query, error) {
	var result []query
	steps := map[int]bool{}
	for _, c := range configs {
		for _, f := range cases {
			step, window := c[0], c[1]
			if !f.windowed() {
				if steps[step] {
					continue
				}
				window = 0
			}
			q := o.makeQuery(f, step, window)
			if window != 0 && o.windowPhase != "both" && q.start > q.end {
				continue
			}
			result = append(result, q)
		}
		steps[c[0]] = true
	}
	if !o.noBench || o.checkOnly {
		if len(result) == 0 {
			return nil, fmt.Errorf("no evaluations in the requested window phase")
		}
		for _, q := range result {
			if n := (q.end-q.start)/q.step + 1; n > o.maxPoints {
				return nil, fmt.Errorf("step=%d window=%d: %d grid points > VM limit %d (raise VM_MAX_POINTS / -search.maxPointsPerTimeseries and restart VM)", q.step, q.window, n, o.maxPoints)
			}
		}
	}
	if o.full {
		span := o.plan.Points * o.sampleStep
		stamp := o.start + span - o.sampleStep
		for _, fn := range []string{"count_over_time", "sum_over_time"} {
			var terms []string
			for _, metric := range []string{gaugeMetric, counterMetric} {
				if metric == gaugeMetric && o.plan.Gauges == 0 || metric == counterMetric && o.plan.Counters == 0 {
					continue
				}
				terms = append(terms, fmt.Sprintf(`sum(%s(%s{job="bench"}[%ds]))`, fn, metric, span))
			}
			expr := strings.Join(terms, " + ")
			result = append(result, query{function: function{name: fn, family: "full_scan"}, inputs: 1, kind: "all series", full: true, expr: [2]string{expr, expr}, start: stamp, compareStart: stamp, end: stamp, step: span, window: span})
		}
	}
	return result, nil
}
