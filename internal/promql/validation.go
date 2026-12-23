package promql

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"ch-vm-promql-bench/internal/dataset"
)

type diagnostics struct {
	points, early, full, earlyBad, fullBad, valueBad, chBad, vmBad int
	labelDiff                                                      bool
	chRef, vmRef, detail                                           string
}

func (d diagnostics) addTo(cell record) {
	cell["points"] = d.points
	cell["early_points"] = d.early
	cell["full_points"] = d.full
	cell["early_bad"] = d.earlyBad
	cell["full_bad"] = d.fullBad
	cell["value_bad"] = d.valueBad
	cell["ch_ref"] = d.chRef
	cell["vm_ref"] = d.vmRef
	cell["label_diff"] = d.labelDiff
	if d.chRef == "off" {
		cell["ch_bad"] = nil
		cell["vm_bad"] = nil
	} else {
		cell["ch_bad"] = d.chBad
		cell["vm_bad"] = d.vmBad
	}
	if d.detail != "" {
		cell["detail"] = d.detail
	}
}

type matrix map[string]series

func normalize(rows []series, q query, strip bool) (matrix, error) {
	result := make(matrix, len(rows))
	for _, s := range rows {
		if s.Metric == nil || s.Values == nil {
			return nil, fmt.Errorf("missing metric or values")
		}
		if strip {
			if s.Metric["__name__"] != gaugeMetric {
				return nil, fmt.Errorf("unexpected metric name %s", s.Key())
			}
			labels := make(map[string]string, len(s.Metric)-1)
			for k, v := range s.Metric {
				if k != "__name__" {
					labels[k] = v
				}
			}
			s.Metric = labels
		}
		key := s.Key()
		if _, ok := result[key]; ok {
			return nil, fmt.Errorf("duplicate labels %s", key)
		}
		// The normal case is already ordered. Sort only out-of-order responses.
		if !sort.SliceIsSorted(s.Values, func(i, j int) bool { return s.Values[i].Stamp < s.Values[j].Stamp }) {
			sort.Slice(s.Values, func(i, j int) bool { return s.Values[i].Stamp < s.Values[j].Stamp })
		}
		for len(s.Values) > 0 && s.Values[0].Stamp < q.compareStart {
			s.Values = s.Values[1:]
		}
		for i, p := range s.Values {
			if p.Stamp > q.end || (p.Stamp-q.compareStart)%q.step != 0 {
				return nil, fmt.Errorf("off-grid timestamp %d", p.Stamp)
			}
			if i > 0 && p.Stamp == s.Values[i-1].Stamp {
				return nil, fmt.Errorf("duplicate timestamp %d %s", p.Stamp, key)
			}
		}
		result[key] = s
	}
	return result, nil
}

func (m matrix) sameLabels(other matrix) bool {
	if len(m) != len(other) {
		return false
	}
	for k := range m {
		if _, ok := other[k]; !ok {
			return false
		}
	}
	return true
}
func sameStamps(a, b []point) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Stamp != b[i].Stamp {
			return false
		}
	}
	return true
}
func (o options) close(a, b float64) bool {
	if a == b {
		return true
	}
	if math.IsInf(a, 0) || math.IsInf(b, 0) {
		return false
	}
	return math.Abs(a-b) <= math.Max(o.abs, o.rel*math.Max(math.Abs(a), math.Abs(b)))
}

// Only explain a difference when ClickHouse agrees with the independent oracle.
func (o options) explain(q query, t int, s series, ref, value float64) string {
	if q.name == "tan" && math.Abs(ref) > 1 && !math.IsInf(value, 0) && math.Abs(math.Atan(value)-math.Atan(ref)) <= o.tan {
		return "precision_diff"
	}
	if !oneOf(q.name, "delta", "rate", "increase", "resets") {
		return ""
	}
	i, err := strconv.Atoi(strings.TrimPrefix(s.Metric["instance"], "i-"))
	if err != nil {
		return ""
	}
	k := (t - o.start) / o.sampleStep
	lo := (t - o.start - q.window) / o.sampleStep
	if lo < 0 {
		lo = 0
	}
	var expected float64
	switch q.name {
	case "delta":
		var x, y [1]float64
		dataset.Gauges(x[:], k)
		dataset.Gauges(y[:], lo)
		expected = x[0] - y[0]
	case "resets":
		if value == float64(k/dataset.ResetPeriod-lo/dataset.ResetPeriod) {
			return "semantic_diff"
		}
		return ""
	default:
		corrected := func(j int) float64 {
			return float64(j/dataset.ResetPeriod)*dataset.Counter(dataset.ResetPeriod-1, i) + dataset.Counter(j, i)
		}
		expected = corrected(k) - corrected(lo)
		if q.name == "rate" {
			expected /= float64((k - lo) * o.sampleStep)
		}
	}
	if o.close(value, expected) {
		return "semantic_diff"
	}
	return ""
}

func (o options) compare(q query, rows [2][]series, oracle matrix, d *diagnostics) (string, error) {
	d.chRef, d.vmRef = "off", "off"
	status := "passed"
	invalid := q.kind == "invalid_counter"
	if invalid {
		status = "invalid_input"
	}
	left, err := normalize(rows[0], q, false)
	if err != nil {
		return "", err
	}
	right, err := normalize(rows[1], q, false)
	if err != nil {
		return "", err
	}
	if oracle != nil {
		d.chRef, d.vmRef = "pass", "pass"
	}
	absent := q.name == "absent_over_time"
	if absent && q.window >= o.sampleStep {
		for _, m := range []matrix{left, right, oracle} {
			for _, s := range m {
				if len(s.Values) > 0 {
					return "", fmt.Errorf("unexpected absent result on populated grid")
				}
			}
		}
		return status, nil
	}
	if oracle != nil {
		if !left.sameLabels(oracle) {
			d.chRef = "labels"
		}
		if !right.sameLabels(oracle) {
			d.vmRef = "labels"
		}
		if d.chRef == "labels" {
			return "", fmt.Errorf("CH label mismatch against Prometheus")
		}
		if d.vmRef == "labels" && oneOf(q.name, "ceil", "floor", "round", "clamp", "clamp_min", "clamp_max", "avg_over_time", "min_over_time", "max_over_time", "quantile_over_time", "predict_linear") {
			right, err = normalize(rows[1], q, true)
			if err != nil {
				return "", err
			}
			d.labelDiff = true
			d.detail = "VM retains __name__"
			status = "label_diff"
		}
	}
	if !left.sameLabels(right) {
		return "", fmt.Errorf("label mismatch CH=%d VM=%d", len(left), len(right))
	}
	expected := q.inputs
	if q.family == "aggregate" {
		expected = 1
	}
	ranked := oneOf(q.name, "topk", "bottomk")
	if ranked {
		expected = 3
		if q.inputs < expected {
			expected = q.inputs
		}
		sizes := map[int]int{}
		for _, s := range left {
			for _, p := range s.Values {
				sizes[p.Stamp]++
			}
		}
		for t := q.compareStart; t <= q.end; t += q.step {
			if sizes[t] != expected {
				return "", fmt.Errorf("expected %d series per %s instant", expected, q.name)
			}
		}
	} else if !absent && len(left) != expected {
		return "", fmt.Errorf("expected %d series, got %d", expected, len(left))
	}
	count := (q.end-q.compareStart)/q.step + 1
	sparse := q.twoSamples() && q.window < 2*o.sampleStep
	valid := func(t int) bool { return (t-o.start)%o.sampleStep+o.sampleStep < q.window }
	if sparse {
		count = 0
		for t := q.compareStart; t <= q.end; t += q.step {
			if valid(t) {
				count++
			}
		}
	}
	exact := strings.HasPrefix(q.name, "ts_of_") || q.family == "time" || oneOf(q.name, "count", "group", "gt_bool", "count_over_time", "changes", "resets", "present_over_time", "absent_over_time")
	close := func(a, b float64) bool { return a == b || !exact && o.close(a, b) }
	dense := q.window == 0 || q.twoSamples() || q.window >= o.sampleStep
	origin := o.start
	if q.full {
		origin = q.start
	}
	var unexplained error
	for _, row := range rows[0] {
		key := row.Key()
		s := left[key]
		a, b, ref := s.Values, right[key].Values, oracle[key].Values
		if oracle != nil {
			if !sameStamps(a, ref) {
				d.chRef = "timestamps"
			}
			if !sameStamps(b, ref) {
				d.vmRef = "timestamps"
			}
			if d.chRef == "timestamps" || d.vmRef == "timestamps" {
				return "", fmt.Errorf("timestamp mismatch against Prometheus %s", key)
			}
		}
		if !sameStamps(a, b) {
			return "", fmt.Errorf("missing timestamp %s", key)
		}
		if !absent && !ranked && (len(a) == 0 || dense && len(a) != count) {
			return "", fmt.Errorf("incomplete grid %s: got %d, expected %d", key, len(a), count)
		}
		for j, p := range a {
			t, x, y := p.Stamp, p.Value, b[j].Value
			if sparse && !valid(t) {
				return "", fmt.Errorf("unexpected two-sample grid %s", key)
			}
			if math.IsNaN(x) || math.IsNaN(y) {
				return "", fmt.Errorf("null/NaN at %d %s", t, key)
			}
			if q.name == "count" && x != float64(q.inputs) {
				return "", fmt.Errorf("expected count %d at %d, got %g", q.inputs, t, x)
			}
			early := q.window != 0 && t < origin+q.window
			d.points++
			if early {
				d.early++
			} else {
				d.full++
			}
			chOK, vmOK, pairOK := true, true, close(x, y)
			if oracle != nil {
				v := ref[j].Value
				if math.IsNaN(v) || math.IsInf(v, 0) {
					return "", fmt.Errorf("invalid Prometheus value at %d", t)
				}
				chOK, vmOK = close(x, v), close(y, v)
				if !chOK {
					d.chBad++
					d.chRef = "values"
				}
				if !vmOK {
					d.vmBad++
					d.vmRef = "values"
				}
			}
			if !pairOK {
				d.valueBad++
				if early {
					d.earlyBad++
				} else {
					d.fullBad++
				}
			}
			if pairOK && chOK && vmOK {
				continue
			}
			if d.detail == "" {
				d.detail = fmt.Sprintf("value mismatch at %d %s: CH=%g, VM=%g", t, key, x, y)
				if oracle != nil {
					d.detail += fmt.Sprintf(", Prometheus=%g", ref[j].Value)
				}
			}
			if invalid {
				continue
			}
			kind := ""
			if oracle != nil && chOK && !vmOK && !pairOK {
				kind = o.explain(q, t, s, ref[j].Value, y)
			}
			if kind == "" || status != "passed" && status != kind {
				if unexplained == nil {
					unexplained = fmt.Errorf("value mismatch at %d %s: CH=%g, VM=%g", t, key, x, y)
				}
			} else {
				status = kind
			}
		}
	}
	if invalid {
		d.detail = "Counter function evaluated on gauge data"
	}
	return status, unexplained
}
