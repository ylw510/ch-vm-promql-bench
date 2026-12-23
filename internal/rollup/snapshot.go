package rollup

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"ch-vm-promql-bench/internal/report"
)

var summaryTable = report.Schema("run profile family case_id title status promql ch_version vm_version ch_sha vm_sha",
	`workers rounds inputs samples interval step span requests points output_series threads read_ahead
 ch_on ch_off vm_on vm_off ch_on_mean ch_off_mean vm_on_mean vm_off_mean
 ch_on_p95 ch_off_p95 vm_on_p95 vm_off_p95 ch_on_qps ch_off_qps vm_on_qps vm_off_qps
 ch_full ch_partial ch_miss ch_bypass ch_prefetch ch_coalesced ch_read_points ch_written_points
 ch_read_rows ch_cpu_us ch_overflow ch_rejected vm_full vm_partial vm_miss vm_oversize`)
var queryTable = report.Table{Names: strings.Fields("run profile case_id workers seq promql"), Types: strings.Fields("String String String UInt32 UInt64 String")}

var traceTable = report.Table{Names: strings.Fields("run profile case_id workers seq engine ms"), Types: strings.Fields("String String String UInt32 UInt64 String Float64")}

func Prepare(folder string) error {
	for k, t := range map[string]report.Table{"rollup": summaryTable, "rollqueries": queryTable, "rolltrace": traceTable} {
		path := filepath.Join(folder, k+"_empty.jsonl")
		if _, err := os.Stat(path); err == nil {
			continue
		} else if !os.IsNotExist(err) {
			return err
		}
		if err := t.Write(path, nil); err != nil {
			return err
		}
	}
	return nil
}

func assemble(base string, o options, plan plans) error {
	return report.Atomic(filepath.Join(base, "summary.jsonl"), func(w io.Writer) error {
		e := json.NewEncoder(w)
		for _, p := range o.Profiles {
			dir := filepath.Join(base, p)
			if _, err := os.Stat(filepath.Join(dir, "complete")); err != nil {
				return err
			}
			i := 0
			err := report.Each(filepath.Join(dir, "summary.jsonl"), func(v row) error {
				if i >= len(plan[p]) || v["profile"] != p || v["run"] != filepath.Base(base) || v["case_id"] != plan[p][i].name || fmt.Sprint(v["workers"]) != fmt.Sprint(plan[p][i].workers) {
					return fmt.Errorf("unexpected workload matrix for %s", p)
				}
				i++
				return e.Encode(v)
			})
			if err != nil {
				return err
			}
			if i != len(plan[p]) {
				return fmt.Errorf("incomplete scale %s", p)
			}
		}
		return nil
	})
}

func writeCSV(dir string) error {
	fields := strings.Fields(`profile family case_id title workers inputs output_series span step interval
 requests status ch_on ch_off vm_on vm_off ch_on_p95 vm_on_p95 ch_full ch_partial
 ch_miss vm_full vm_partial vm_miss ch_rejected promql`)
	return report.Atomic(filepath.Join(dir, "comparison.csv"), func(w io.Writer) error {
		c := csv.NewWriter(w)
		c.UseCRLF = true
		if err := c.Write(fields); err != nil {
			return err
		}
		err := report.Each(filepath.Join(dir, "summary.jsonl"), func(v row) error {
			values := make([]string, len(fields))
			for i, k := range fields {
				if v[k] != nil {
					values[i] = fmt.Sprint(v[k])
				}
			}
			return c.Write(values)
		})
		if err != nil {
			return err
		}
		c.Flush()
		return c.Error()
	})
}

func publish(base string, names []string) error {
	folder := filepath.Join(filepath.Dir(filepath.Dir(base)), "dashboard")
	if err := Prepare(folder); err != nil {
		return err
	}
	if err := writeCSV(base); err != nil {
		return err
	}
	run := filepath.Base(base)
	ordered := append([]string(nil), names...)
	sort.Strings(ordered)
	// The summary is the dashboard's index. Rename it only after both detail files are complete.
	return summaryTable.Write(filepath.Join(folder, "rollup_"+run+".jsonl"), func(summary *json.Encoder) error {
		type key struct{ profile, id, workers, engine string }
		expected := map[key]string{}
		err := report.Each(filepath.Join(base, "summary.jsonl"), func(v row) error {
			values := make([]any, len(summaryTable.Names))
			for i, k := range summaryTable.Names {
				value, ok := v[k]
				if !ok {
					return fmt.Errorf("missing summary field %s", k)
				}
				values[i] = value
			}
			for _, e := range []string{"ch", "vm"} {
				expected[key{fmt.Sprint(v["profile"]), fmt.Sprint(v["case_id"]), fmt.Sprint(v["workers"]), e}] = fmt.Sprint(v["requests"])
			}
			return summary.Encode(values)
		})
		if err != nil {
			return err
		}
		return traceTable.Write(filepath.Join(folder, "rolltrace_"+run+".jsonl"), func(trace *json.Encoder) error {
			return queryTable.Write(filepath.Join(folder, "rollqueries_"+run+".jsonl"), func(queries *json.Encoder) error {
				counts := map[key]int{}
				for _, p := range ordered {
					dir := filepath.Join(base, p)
					if err := writeCSV(dir); err != nil {
						return err
					}
					if err := report.Each(filepath.Join(dir, "requests.jsonl"), func(v row) error {
						if v["mode"] != "on" {
							return nil
						}
						k := key{p, fmt.Sprint(v["case_id"]), fmt.Sprint(v["workers"]), fmt.Sprint(v["engine"])}
						if _, ok := expected[k]; !ok || v["ms"] == nil || v["query"] == nil {
							return fmt.Errorf("unexpected trace row for %v", k)
						}
						counts[k]++
						point := []any{run, p, k.id, v["workers"], counts[k]}
						if err := trace.Encode(append(point, k.engine, v["ms"])); err != nil {
							return err
						}
						if k.engine == "ch" {
							return queries.Encode(append(point, v["query"]))
						}
						return nil
					}); err != nil {
						return err
					}
				}
				for k, n := range expected {
					if fmt.Sprint(counts[k]) != n {
						return fmt.Errorf("incomplete trace for %v", k)
					}
				}
				return nil
			})
		})
	})
}
