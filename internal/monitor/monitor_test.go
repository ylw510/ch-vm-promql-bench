package monitor

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"ch-vm-promql-bench/internal/report"
)

func save(t *testing.T, path string, x any) {
	t.Helper()
	if err := report.Save(path, x); err != nil {
		t.Fatal(err)
	}
}

func sampleRecord() row {
	c := row{"func": "count_over_time", "step": 60, "window": 300, "status": "passed", "ch_ms": 12, "vm_ms": .5,
		"ch_query_ids": []any{"a", "b", "c"}, "ch_query_log": []any{row{"read_rows": 10906, "cpu_us": 0}, nil, row{"read_rows": 10908, "cpu_us": 40}}}
	return row{"run": "test", "queries": []any{c}, "query_mode": "single", "series": 100000, "samples_per_series": 1000, "total_samples": 100000000, "timing": "HTTP", "iters": 5, "dataset": row{"sha256": "abc", "step_ms": 15000}, "workers": 4, "rate_limit": 0}
}

func TestProjection(t *testing.T) {
	rec := sampleRecord()
	c := obj(list(rec["queries"])[0])
	v := cell(rec, c)
	if v["log_count"] != 2 || v["expected_logs"] != 3 || v["read_amp"] != 10.907 || v["cpu_us"] != float64(20) || v["ratio"] != float64(24) || v["os_read_bytes"] != nil {
		t.Fatal(v)
	}
	c["vm_ms"] = 0
	if cell(rec, c)["ratio"] != nil {
		t.Fatal("ratio for zero duration")
	}
	c["func"] = "full_count_over_time"
	if v = cell(rec, c); v["scenario"] != "full_scan" || v["logical_samples"] != 100000000 {
		t.Fatal(v)
	}
	rec["queries"] = []any{}
	for _, status := range strings.Fields(statuses) {
		cell := row{"func": "rate", "step": 15, "window": 0, "status": status, "error": "label mismatch: private query", "input_series": 2, "ch_ms": 10, "vm_ms": 1, "early_bad": 5, "vm_bad": 8}
		if status == "legacy" {
			delete(cell, "status")
		}
		rec["queries"] = append(list(rec["queries"]), cell)
	}
	rec["query_mode"] = "all"
	projected := project(rec)
	for _, v := range projected["cells"] {
		if v["logical_samples"] != float64(2000) || (v["ratio"] != nil) != (v["status"] == "passed") || v["early_bad"] != 5 || projected["runs"][0][str(v["status"])] != 1 {
			t.Fatal(v)
		}
	}
	rec["queries"] = list(rec["queries"])[1:]
	var m metrics
	m.history(rec, project(rec))
	if b := m.text(); strings.Contains(b, "private query") || strings.Contains(b, "query_median_ratio") || summarize(rec)["ch_query_median_ms"] != nil {
		t.Fatal("unranked cells used for comparisons")
	}
}

func TestSnapshotIdentity(t *testing.T) {
	rec := sampleRecord()
	main := func() row { return project(rec)["runs"][0] }
	a := main()
	if a["load_id"] != `["abc",4,0]` || a["query_key"] != `["abc","single","HTTP",5,15000,"both"]` {
		t.Fatal(a)
	}
	rec["ch_version"] = "new"
	b := main()
	if a["load_id"] != b["load_id"] || a["query_key"] != b["query_key"] {
		t.Fatal(b)
	}
	rec["workers"] = 2
	rec["iters"] = 2
	b = main()
	if a["load_id"] == b["load_id"] || a["query_key"] == b["query_key"] {
		t.Fatal(b)
	}
	rec["dataset"] = nil
	b = main()
	if b["load_id"] != "" || b["query_key"] != "" {
		t.Fatal(b)
	}
	dir := t.TempDir()
	if err := snapshots(dir, nil); err != nil {
		t.Fatal(err)
	}
	for k, table := range schemas {
		data, err := os.ReadFile(filepath.Join(dir, k+".jsonl"))
		if err != nil || strings.Count(string(data), "\n") != 2 || len(table.Names) != len(table.Types) {
			t.Fatal(k, err)
		}
	}
	if err := snapshots(dir, project(rec)); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "cells.jsonl"))
	if err != nil || !strings.Contains(string(data), "10.907") {
		t.Fatal(err)
	}
}

func TestReviewedRecord(t *testing.T) {
	rec := sampleRecord()
	c := obj(list(rec["queries"])[0])
	c["status"] = "failed"
	dir := t.TempDir()
	path := filepath.Join(dir, "test.json")
	save(t, path, rec)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	check := pick(c, "func step window")
	for _, k := range strings.Fields(checks) {
		check[k] = 0
	}
	check["status"] = "semantic_diff"
	check["ch_ref"] = "pass"
	check["vm_ref"] = "values"
	check["input_kind"] = "counter"
	evidence := row{"sha256": fmt.Sprintf("%x", sha256.Sum256(raw)), "reference_version": "3.8.0", "checks": []any{check}}
	sidecar := filepath.Join(dir, "reviews", "test.json")
	save(t, sidecar, evidence)
	audited, err := reviewedRecord(path)
	if err != nil {
		t.Fatal(err)
	}
	if v := project(audited)["cells"][0]; v["status"] != "semantic_diff" || v["ratio"] != nil || v["verification"] != "reviewed" {
		t.Fatal(v)
	}
	check["status"] = "passed"
	save(t, sidecar, evidence)
	if _, err = reviewedRecord(path); err == nil {
		t.Fatal("invalid review accepted")
	}
	check["status"] = "semantic_diff"
	save(t, sidecar, evidence)
	if err = os.WriteFile(path, append(raw, ' '), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err = reviewedRecord(path); err == nil {
		t.Fatal("stale review accepted")
	}
}

func TestExporter(t *testing.T) {
	dir := t.TempDir()
	history := filepath.Join(dir, "history")
	state := filepath.Join(dir, "state.json")
	for i := 0; i < 41; i++ {
		save(t, filepath.Join(history, fmt.Sprintf("%02d.json", i)), row{"run": fmt.Sprint(i)})
	}
	s, err := newExporter(history, state)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(s.metrics(), "bench_history_info{") != 40 {
		t.Fatal("metrics limit")
	}
	all, err := os.ReadFile(filepath.Join(dir, "dashboard", "runs.jsonl"))
	if err != nil || strings.Count(string(all), "\n") != 43 {
		t.Fatal(err)
	}
	call := func(path, payload string, status int) {
		r := httptest.NewRequest("POST", path, strings.NewReader(payload))
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != status {
			t.Errorf("%s: %d", path, w.Code)
		}
	}
	call("/phase", `{"engine":"clickhouse","phase":"query","active":1}`, 204)
	call("/phase", `{"engine":"other","phase":"insert"}`, 400)
	call("/ingest", `{"engine":"clickhouse","reset":true,"total":80}`, 204)
	call("/query", `{"engine":"clickhouse","func":"rate","window":0,"step":15,"seconds":0.012,"query":"private"}`, 204)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); call("/ingest", `{"engine":"clickhouse","samples":5}`, 204); s.metrics() }()
	}
	wg.Wait()
	call("/reload-history", "{}", 204)
	call("/query", "{", 400)
	call("/unknown", "{}", 404)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	out := w.Body.String()
	for _, v := range []string{`bench_phase{engine="clickhouse",phase="query"} 1`, `bench_ingest_samples_total{engine="clickhouse"} 100`, `grid="rate/15/0"} 0.012`} {
		if !strings.Contains(out, v) {
			t.Fatal(v)
		}
	}
	if strings.Contains(out, "private") {
		t.Fatal("query text in metrics")
	}
	s, err = newExporter(history, state)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.queries) != 1 || s.ingest["clickhouse"] != 100 || s.phase["clickhouse"]["query"] != 0 {
		t.Fatal("wrong state after restart")
	}
	call("/reset-query", "", 204)
	if len(s.queries) != 0 {
		t.Fatal("query not reset")
	}
}

func TestResourceCollectionAndAnnotations(t *testing.T) {
	dir := t.TempDir()
	phases := filepath.Join(dir, "phases.json")
	t.Setenv("BENCH_PHASE_FILE", phases)
	t.Setenv("HISTORY_DIR", filepath.Join(dir, "history"))
	t.Setenv("BENCH_LAST_RUN", filepath.Join(dir, "last.json"))
	t.Setenv("GRAFANA_USER", "tester")
	t.Setenv("GRAFANA_PASSWORD", "secret")
	var mu sync.Mutex
	calls := map[string]int{}
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		calls[r.URL.Path]++
		switch r.URL.Path {
		case "/api/v1/query_range":
			if r.URL.Query().Get("start") != "6.000" || r.URL.Query().Get("step") != "5s" {
				t.Error(r.URL)
			}
			io.WriteString(w, `{"status":"success","data":{"result":[{"values":[[6,"2"],[11,"NaN"],[16,"4"]]}]}}`)
		case "/api/annotations":
			user, pwd, ok := r.BasicAuth()
			var v row
			if !ok || user != "tester" || pwd != "secret" || json.NewDecoder(r.Body).Decode(&v) != nil || v["dashboardUID"] != "ch-vm-resources" || v["time"] != float64(1000) {
				t.Error("invalid annotation")
			}
		case "/reload-history":
			w.WriteHeader(204)
		default:
			t.Error(r.URL)
		}
	}))
	defer mock.Close()
	for _, k := range []string{"PROMETHEUS_URL", "GRAFANA_URL", "BENCH_PHASE_URL"} {
		t.Setenv(k, mock.URL)
	}
	end := row{"engine": "clickhouse", "phase": "insert", "active": false, "ts": 1.5, "cpu_us": 1000100}
	events := []row{{"engine": "clickhouse", "phase": "insert", "active": true, "ts": 1, "cpu_us": 100}, end}
	save(t, phases, events)
	ing := row{"clickhouse": row{"samples": 2000000}}
	res, err := collect(ing)
	if err != nil {
		t.Fatal(err)
	}
	v := obj(obj(res["clickhouse"])["insert"])
	if v["avg_cores"] != float64(2) || v["cpu_per_million"] != .5 || v["mem_peak"] != nil || v["observations"] != 0 {
		t.Fatal(v)
	}
	end["ts"] = 16
	save(t, phases, events)
	rec := sampleRecord()
	rec["ingest"] = ing
	rec["started"] = "2026-12-01T12:00:00Z"
	rec["ch_version"] = "ch/1"
	save(t, os.Getenv("BENCH_LAST_RUN"), rec)
	if err = record(); err != nil {
		t.Fatal(err)
	}
	if err = annotate(); err != nil {
		t.Fatal(err)
	}
	var saved row
	if err = report.Read(filepath.Join(historyDir(), "2026-12-01T120000Z_ch-1.json"), &saved); err != nil {
		t.Fatal(err)
	}
	stats := obj(obj(obj(saved["resources"])["clickhouse"])["insert"])
	if stats["cpu_p50"] != float64(3) || stats["mem_peak"] != float64(4) || stats["observations"] != float64(2) {
		t.Fatal(stats)
	}
	mu.Lock()
	defer mu.Unlock()
	if calls["/api/v1/query_range"] != 2 || calls["/api/annotations"] != 1 || calls["/reload-history"] != 1 {
		t.Error(calls)
	}
}

func TestMemoryAndVersions(t *testing.T) {
	src := `vm_app_version{version="tags-v1.55.1",short_version="v1"} 1
process_resident_memory_bytes 200
vm_cache_size_bytes{type="promql/rollupResult"} 50
`
	if vmVersion(src) != "v1" || vmVersion(`vm_app_version{version="tags-v1.55.1"} 1`) != "v1.55.1" {
		t.Fatal("version parsing")
	}
	var m metrics
	vmMemory(&m, src)
	if !strings.Contains(m.text(), `bench_mem_ratio{engine="victoriametrics",metric="vm_cache_size_bytes",type="promql/rollupResult",source="victoriametrics /metrics"} 0.25`) {
		t.Fatal(m.text())
	}
}
