package promql

import (
	"fmt"
	"sort"
	"strconv"
)

func median(samples []float64) float64 {
	sorted := append([]float64(nil), samples...)
	sort.Float64s(sorted)
	return (sorted[(len(sorted)-1)/2] + sorted[len(sorted)/2]) / 2
}

func (q query) cell() record {
	cell := record{"func": q.name, "family": q.family, "input_kind": q.kind, "step": q.step, "window": q.window, "ch_ms": nil, "vm_ms": nil, "winner": nil, "status": "unchecked"}
	if q.full {
		cell["func"] = "full_" + q.name
		cell["query"] = q.expr[0]
	} else {
		cell["ch_fn"] = nil
		if q.alias != "" {
			cell["ch_fn"] = q.alias
		}
		cell["ch_promql"], cell["vm_promql"] = q.expr[0], q.expr[1]
		cell["input_series"] = q.inputs
	}
	return cell
}

func (o options) measure(q query, ends [2]*endpoint, ref *endpoint) record {
	cell := q.cell()
	fail := func(err error) record { cell["status"] = "failed"; cell["error"] = err.Error(); return cell }
	if q.start > q.end || q.twoSamples() && q.window <= o.sampleStep {
		return fail(fmt.Errorf("insufficient samples for %s at this step and window", q.name))
	}
	var oracle matrix
	if ref != nil && !q.full {
		var err error
		oracle, err = ref.reference(q)
		if err != nil {
			return fail(fmt.Errorf("Prometheus reference query: %w", err))
		}
	}
	var samples [2][]float64
	var server [2][]any
	var baseline diagnostics
	var firstStatus string
	first, stop := 0, o.iters
	if o.check {
		first = -1
	}
	if o.noBench {
		stop = 0
	}
	for i := first; i < stop; i++ {
		var rows [2][]series
		// Untimed validation starts with ClickHouse. Timed runs alternate VM/CH and CH/VM.
		for _, side := range []int{1 - (i & 1), i & 1} {
			r, err := ends[side].fetch(q.expr[side], q.start, q.end, q.step)
			if err != nil {
				return fail(fmt.Errorf("%s query: %w", []string{"ClickHouse", "VictoriaMetrics"}[side], err))
			}
			rows[side] = r.rows
			if i >= 0 {
				samples[side] = append(samples[side], r.ms)
				if o.stats {
					server[side] = append(server[side], r.diagnostic)
				}
			}
		}
		if !o.check {
			continue
		}
		var info diagnostics
		status, err := o.compare(q, rows, oracle, &info)
		if err == nil && q.full && q.name == "count_over_time" {
			want := o.plan.Series * o.plan.Points
			if got := rows[0][0].Values[0].Value; got != float64(want) {
				err = fmt.Errorf("expected %d samples, got %g", want, got)
			}
		}
		counts := info
		counts.detail = ""
		if err == nil && firstStatus != "" && (status != firstStatus || baseline != counts) {
			err = fmt.Errorf("validation result changed across iterations")
		}
		if cell["status"] == "failed" {
			continue
		}
		info.addTo(cell)
		if err != nil {
			// Retain diagnostic timings, but a failed iteration disqualifies the entire cell.
			fail(err)
			continue
		}
		baseline, firstStatus = counts, status
		cell["status"] = status
	}
	if !o.noBench {
		chMS, vmMS := median(samples[0]), median(samples[1])
		cell["ch_ms"], cell["vm_ms"] = chMS, vmMS
		cell["ch_runs_ms"], cell["vm_runs_ms"] = samples[0], samples[1]
		if o.stats {
			cell["ch_query_ids"], cell["vm_execution_ms"] = server[0], server[1]
		}
		if cell["status"] == "passed" {
			cell["winner"] = "VM"
			if chMS <= vmMS {
				cell["winner"] = "CH"
			}
		}
	}
	return cell
}

func (o options) benchmark(grid []query, ref *endpoint) ([]record, error) {
	ends := [2]*endpoint{newEndpoint(o.chURL, ch), newEndpoint(o.vmURL, vm)}
	for _, e := range ends {
		defer e.close()
	}
	o.post("/reset-query", record{})
	cells := make([]record, 0, len(grid))
	for _, q := range grid {
		cell := o.measure(q, ends, ref)
		cells = append(cells, cell)
		fmt.Println(cell["func"], q.step, q.window, cell["status"], cell["ch_ms"], cell["vm_ms"], cell["error"])
		if cell["winner"] != nil {
			for i, key := range []string{"ch_ms", "vm_ms"} {
				payload := record{"engine": ends[i].engine, "func": cell["func"], "step": strconv.Itoa(q.step), "window": strconv.Itoa(q.window), "seconds": cell[key].(float64) / 1000}
				if !q.full {
					payload["query"] = q.expr[i]
				}
				o.post("/query", payload)
			}
		}
	}
	if o.stats {
		if err := o.queryDiagnostics(ends[0].prefix, cells); err != nil {
			return nil, err
		}
	}
	return cells, nil
}
