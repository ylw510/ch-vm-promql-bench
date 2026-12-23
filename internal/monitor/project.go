// Package monitor exports archived records and live metrics for the provisioned Grafana dashboards.
package monitor

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"ch-vm-promql-bench/internal/report"
)

type row = report.Row
type tables map[string][]row

const (
	statuses       = "passed semantic_diff label_diff precision_diff invalid_input failed unchecked legacy"
	checks         = "points value_bad early_points early_bad full_points full_bad ch_bad vm_bad input_series"
	ingestFields   = "samples_per_second seconds samples requests connections wire_payload_bytes payload_bytes_per_second client_cpu_seconds p50_ms p95_ms p99_ms failed retries tail_probe_seconds"
	partFields     = "new_parts new_bytes merges merge_bytes merge_bytes_at_ack active_parts active_bytes post_ack_merge_seconds wa wa_at_ack avg_part_bytes errors"
	diagnostics    = "query_duration_ms read_rows read_bytes cpu_us memory_usage selected_marks selected_parts compressed_bytes os_read_bytes file_opens"
	resourceFields = "duration_seconds cpu_seconds cpu_per_million avg_cores rss_peak_bytes cpu_p50 cpu_p90 cpu_peak mem_p50 mem_p90 mem_peak observations"
)

var schemas = map[string]report.Table{
	"runs": report.Schema("run started ch_version vm_version mode timing dataset_id load_id query_key environment profile reference_version window_phase",
		"series samples_per_series total_samples step_ms batch_series batch_points workers rate_limit iters semantic_diff label_diff precision_diff invalid_input passed failed unchecked legacy timed timeout_ms adaptive max_bytes flushes avg_samples observation_seconds"),
	"ingest":    report.Schema("run engine", ingestFields),
	"parts":     report.Schema("run target", partFields),
	"resources": report.Schema("run engine phase source", resourceFields),
	"cells": report.Schema("run scenario family func status reason error ch_promql vm_promql input_kind ch_ref vm_ref reference_version verification",
		"step window ch_ms vm_ms ratio logical_samples read_amp log_count expected_logs vm_execution_ms "+checks+" "+diagnostics),
}

var engines = []string{"clickhouse", "victoriametrics"}

var phases = []string{"insert", "query"}

func obj(x any) row { r, _ := x.(row); return r }

func list(x any) []any { v, _ := x.([]any); return v }

func str(v any) string {
	if v == nil {
		return ""
	}
	if n, ok := v.(float64); ok {
		return strconv.FormatFloat(n, 'f', -1, 64)
	}
	return fmt.Sprint(v)
}

func first(xs ...any) string {
	for _, x := range xs {
		if s := str(x); s != "" {
			return s
		}
	}
	return ""
}

func number(v any) any {
	if v == nil {
		return nil
	}
	if b, ok := v.(bool); ok {
		if b {
			return float64(1)
		}
		return float64(0)
	}
	n, ok := v.(float64)
	if !ok {
		var err error
		n, err = strconv.ParseFloat(str(v), 64)
		if err != nil {
			return nil
		}
	}
	if math.IsNaN(n) || math.IsInf(n, 0) {
		return nil
	}
	return n
}

func num(v any) float64 { n, _ := number(v).(float64); return n }

func pick(r row, keys string) row {
	out := row{}
	for _, k := range strings.Fields(keys) {
		out[k] = r[k]
	}
	return out
}

func keys(m row) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func median(values []float64) any {
	n := len(values)
	if n == 0 {
		return nil
	}
	sort.Float64s(values)
	return (values[(n-1)/2] + values[n/2]) / 2
}

func midpoint(rows []row, k string) any {
	var vals []float64
	for _, r := range rows {
		if n, ok := number(r[k]).(float64); ok {
			vals = append(vals, n)
		}
	}
	return median(vals)
}

func signature(xs ...any) string {
	for _, x := range xs {
		if x == nil || x == "" {
			return ""
		}
	}
	b, _ := json.Marshal(xs)
	return string(b)
}

func reason(s string) string {
	if s == "" {
		return ""
	}
	for _, k := range strings.Fields("label timestamp grid value count http timeout series") {
		if strings.Contains(strings.ToLower(s), k) {
			return k
		}
	}
	return "other"
}

func cell(rec, c row) row {
	scenario := first(rec["query_mode"], "unknown")
	if strings.HasPrefix(str(c["func"]), "full_") {
		scenario = "full_scan"
	}
	status := first(c["status"], "legacy")
	detail := first(c["error"], c["detail"])
	v := pick(c, checks+" func input_kind step window ch_ref vm_ref ch_ms vm_ms")
	v["run"] = rec["run"]
	v["scenario"] = scenario
	v["status"] = status
	v["error"] = detail
	v["reason"] = status
	if status == "failed" {
		v["reason"] = reason(detail)
	}
	family := "legacy"
	if scenario == "full_scan" {
		family = scenario
	}
	v["family"] = first(c["family"], family)
	_, retry := c["first_attempt"]
	_, reviewed := c["reference_version"]
	switch {
	case retry:
		v["verification"] = "rechecked"
	case reviewed:
		v["verification"] = "reviewed"
	case c["ch_ref"] == "off":
		v["verification"] = "paired"
	case str(c["ch_ref"]) != "":
		v["verification"] = "three-way"
	default:
		v["verification"] = "archived"
	}
	v["reference_version"] = first(c["reference_version"], rec["reference_version"])
	v["ch_promql"] = first(c["ch_promql"], c["query"])
	v["vm_promql"] = first(c["vm_promql"], c["query"])
	var logs []row
	for _, entry := range list(c["ch_query_log"]) {
		if r := obj(entry); len(r) > 0 {
			logs = append(logs, r)
		}
	}
	v["log_count"] = len(logs)
	v["expected_logs"] = len(list(c["ch_query_ids"]))
	for _, k := range strings.Fields(diagnostics) {
		v[k] = midpoint(logs, k)
	}
	var vmExec []float64
	for _, t := range list(c["vm_execution_ms"]) {
		if n, ok := number(t).(float64); ok {
			vmExec = append(vmExec, n)
		}
	}
	v["vm_execution_ms"] = median(vmExec)
	switch scenario {
	case "single":
		v["logical_samples"] = rec["samples_per_series"]
	case "all", "full_scan":
		v["logical_samples"] = rec["total_samples"]
		if scenario == "all" && num(c["input_series"]) > 0 && num(rec["samples_per_series"]) > 0 {
			v["logical_samples"] = num(c["input_series"]) * num(rec["samples_per_series"])
		}
	}
	if n := num(v["logical_samples"]); n > 0 && v["read_rows"] != nil {
		v["read_amp"] = num(v["read_rows"]) / n
	}
	if status == "passed" && number(c["ch_ms"]) != nil && num(c["vm_ms"]) > 0 {
		v["ratio"] = num(c["ch_ms"]) / num(c["vm_ms"])
	}
	return v
}

func project(rec row) tables {
	ds, ing := obj(rec["dataset"]), obj(rec["ingest"])
	parts := obj(obj(ing["clickhouse"])["parts"])
	settings, flush := obj(parts["settings"]), obj(parts["async_insert"])
	run := rec["run"]
	main := pick(rec, "run started ch_version vm_version timing series samples_per_series total_samples workers rate_limit iters profile reference_version")
	step, ok := ds["step_ms"]
	if !ok {
		step = rec["step_ms"]
	}
	phase := first(rec["window_phase"], "both")
	mode := str(rec["query_mode"])
	digest := ds["sha256"]
	main["mode"] = mode
	main["dataset_id"] = digest
	main["window_phase"] = phase
	main["step_ms"] = step
	main["environment"] = first(rec["environment"], rec["measurement"])
	main["load_id"] = signature(digest, rec["workers"], rec["rate_limit"])
	main["query_key"] = signature(digest, mode, rec["timing"], rec["iters"], step, phase)
	main["batch_series"] = ds["series_per_request"]
	main["batch_points"] = ds["samples_per_series_per_request"]
	main["timeout_ms"] = settings["async_insert_busy_timeout_max_ms"]
	main["adaptive"] = settings["async_insert_use_adaptive_busy_timeout"]
	main["max_bytes"] = settings["async_insert_max_data_size"]
	main["flushes"] = flush["flushes"]
	main["avg_samples"] = flush["avg_samples"]
	main["observation_seconds"] = parts["observation_seconds"]
	data := tables{"runs": {main}}
	counts := map[string]int{}
	for _, q := range list(rec["queries"]) {
		v := cell(rec, obj(q))
		counts[str(v["status"])]++
		if v["ratio"] != nil {
			counts["timed"]++
		}
		data["cells"] = append(data["cells"], v)
	}
	for _, k := range strings.Fields(statuses + " timed") {
		main[k] = counts[k]
	}
	for _, engine := range keys(ing) {
		if r := obj(ing[engine]); len(r) > 0 {
			v := pick(r, ingestFields)
			v["run"] = run
			v["engine"] = engine
			data["ingest"] = append(data["ingest"], v)
		}
	}
	targets := obj(parts["tables"])
	for _, k := range keys(targets) {
		v := pick(obj(targets[k]), partFields)
		v["target"] = k
		v["run"] = run
		data["parts"] = append(data["parts"], v)
	}
	resources := obj(rec["resources"])
	for _, engine := range keys(resources) {
		spans := obj(resources[engine])
		for _, phase := range keys(spans) {
			r := obj(spans[phase])
			v := pick(r, resourceFields)
			source := "cadvisor"
			if _, ok := r["cpu_seconds"]; ok {
				source = "proc"
			}
			v["source"] = first(r["source"], source)
			if v["source"] == "proc" && v["rss_peak_bytes"] == nil {
				v["rss_peak_bytes"] = v["mem_peak"]
				v["mem_peak"] = nil
				v["mem_p50"] = nil
				v["mem_p90"] = nil
			}
			v["run"] = run
			v["engine"] = engine
			v["phase"] = phase
			data["resources"] = append(data["resources"], v)
		}
	}
	return data
}

// Apply a review only to the exact archived bytes and cells it audited.
func reviewedRecord(path string) (row, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var rec row
	if err = json.Unmarshal(raw, &rec); err != nil || rec == nil {
		return nil, fmt.Errorf("invalid history record %s", path)
	}
	if _, ok := rec["run"]; !ok {
		rec["run"] = strings.TrimSuffix(filepath.Base(path), ".json")
	}
	var audit row
	if err = report.Read(filepath.Join(filepath.Dir(path), "reviews", filepath.Base(path)), &audit); os.IsNotExist(err) {
		return rec, nil
	} else if err != nil {
		return nil, err
	}
	if fmt.Sprintf("%x", sha256.Sum256(raw)) != audit["sha256"] {
		return nil, fmt.Errorf("review does not match %s", path)
	}
	id := func(v row) string { return signature(v["func"], v["step"], v["window"]) }
	failed := map[string]row{}
	for _, q := range list(rec["queries"]) {
		v := obj(q)
		if v["status"] == "failed" {
			failed[id(v)] = v
		}
	}
	for _, q := range list(audit["checks"]) {
		v := obj(q)
		k := id(v)
		c := failed[k]
		if c == nil {
			return nil, fmt.Errorf("invalid review for %s %s", path, k)
		}
		switch v["status"] {
		case "semantic_diff", "precision_diff", "label_diff", "invalid_input":
		default:
			return nil, fmt.Errorf("invalid review status for %s", path)
		}
		delete(failed, k)
		for _, field := range strings.Fields(checks + " input_kind ch_ref vm_ref status") {
			if _, ok := v[field]; !ok {
				return nil, fmt.Errorf("incomplete review for %s: missing %s", path, field)
			}
			c[field] = v[field]
		}
		c["reference_version"] = audit["reference_version"]
		c["error"] = "Reviewed · " + str(c["error"])
	}
	return rec, nil
}

func snapshots(dir string, data tables) error {
	for _, name := range []string{"cells", "ingest", "parts", "resources", "runs"} {
		t := schemas[name]
		err := t.Write(filepath.Join(dir, name+".jsonl"), func(enc *json.Encoder) error {
			for _, r := range data[name] {
				values := make([]any, len(t.Names))
				for i, k := range t.Names {
					if t.Types[i] == "String" {
						values[i] = str(r[k])
					} else {
						values[i] = number(r[k])
					}
				}
				if err := enc.Encode(values); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}
