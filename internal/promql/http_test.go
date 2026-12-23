package promql

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestRangeHeadersAndReferenceChunks(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		start, _ := strconv.Atoi(params.Get("start"))
		end, _ := strconv.Atoi(params.Get("end"))
		step, _ := strconv.Atoi(params.Get("step"))
		engine := params.Get("query")
		id := r.Header.Get("X-ClickHouse-Query-Id")
		if (id != "") != (engine == ch) || (params.Get("nocache") == "1") != (engine == vm) {
			t.Error("wrong engine headers", r.URL, id)
		}
		if (params.Get("promql_max_points_per_series") == "11001") != (engine == ch && end == 11000) {
			t.Error("wrong CH resolution", r.URL)
		}
		if r.Header.Get("Accept-Encoding") != "" {
			t.Error("unexpected content negotiation")
		}
		var result []any
		if engine == "reference" {
			calls.Add(1)
			values := [][]any{}
			for n := start; n <= end; n += step {
				values = append(values, []any{n, "1"})
			}
			result = append(result, record{"metric": record{}, "values": values})
		} else {
			result = []any{}
		}
		json.NewEncoder(w).Encode(record{"status": "success", "data": record{"resultType": "matrix", "result": result}, "stats": record{"executionTimeMsec": 0}})
	}))
	defer s.Close()
	for _, engine := range []string{ch, vm} {
		e := newEndpoint(s.URL, engine)
		defer e.close()
		for _, end := range []int{10999, 11000} {
			r, err := e.fetch(engine, 0, end, 1)
			if err != nil {
				t.Fatal(err)
			}
			if engine == ch && !strings.HasPrefix(fmt.Sprint(r.diagnostic), e.prefix) || engine == vm && r.diagnostic != float64(0) {
				t.Fatal(r.diagnostic)
			}
		}
	}
	ref := newEndpoint(s.URL, "prometheus")
	defer ref.close()
	m, err := ref.reference(query{compareStart: 10, end: 30013, step: 3, expr: [2]string{"reference", ""}})
	if err != nil {
		t.Fatal(err)
	}
	pts := m["{}"].Values
	if len(pts) != 10002 || calls.Load() != 2 {
		t.Fatalf("%d points %d calls", len(pts), calls.Load())
	}
	for i, p := range pts {
		if p.Stamp != 10+3*i {
			t.Fatal(p)
		}
	}
}

func TestMeasurementAndRanking(t *testing.T) {
	if median([]float64{8, 1, 3}) != 3 || median([]float64{3, 2}) != 2.5 {
		t.Fatal("median")
	}
	for _, kind := range []string{"normal", "warmup", "last", "unchecked", "reference", "full", "correctness"} {
		t.Run(kind, func(t *testing.T) {
			o, cases := setup(t, "--only", "count_over_time", "--series", "2", "--samples-per-series", "1", "--t0", "10", "--iters", "2")
			o.check = kind != "unchecked"
			o.noBench = kind == "correctness"
			q := o.makeQuery(cases[0], 1, 2)
			if kind == "full" {
				q.full = true
				q.start = 10
			}
			var mu sync.Mutex
			var order []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				if kind == "reference" {
					http.Error(w, "offline", 503)
					return
				}
				engine := ch
				if r.URL.Query().Get("nocache") == "1" {
					engine = vm
				}
				order = append(order, engine)
				value := 1
				if kind == "warmup" && len(order) == 2 || kind == "last" && len(order) == 6 {
					value = 2
				}
				fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[10,"%d"]]}]}}`, value)
			}))
			defer srv.Close()
			ends := [2]*endpoint{newEndpoint(srv.URL, ch), newEndpoint(srv.URL, vm)}
			defer ends[0].close()
			defer ends[1].close()
			var ref *endpoint
			if kind == "reference" {
				ref = newEndpoint(srv.URL, "prometheus")
				defer ref.close()
			}
			row := o.measure(q, ends, ref)
			mu.Lock()
			defer mu.Unlock()
			if (row["winner"] != nil) != (kind == "normal") {
				t.Fatal(row)
			}
			switch kind {
			case "normal":
				if row["status"] != "passed" || !reflect.DeepEqual(order, []string{ch, vm, vm, ch, ch, vm}) || len(row["ch_runs_ms"].([]float64)) != 2 {
					t.Fatal(order, row)
				}
			case "unchecked":
				if row["status"] != "unchecked" || len(order) != 4 {
					t.Fatal(row)
				}
			case "correctness":
				if row["status"] != "passed" || len(order) != 2 || row["ch_ms"] != nil {
					t.Fatal(row)
				}
			case "reference":
				if !strings.Contains(fmt.Sprint(row["error"]), "Prometheus reference") {
					t.Fatal(row)
				}
			default:
				if row["status"] != "failed" || row["ch_ms"] == nil {
					t.Fatal(row)
				}
			}
		})
	}
}

func TestPhaseAndResultContract(t *testing.T) {
	o, _ := setup(t, "--skip-start", "--no-bench")
	dir := t.TempDir()
	o.phaseFile = filepath.Join(dir, "phases.json")
	t.Setenv("BENCH_CONTAINER_CLICKHOUSE", "")
	t.Setenv("BENCH_CONTAINER_VICTORIAMETRICS", "")
	var mu sync.Mutex
	paths := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		paths[r.URL.Path]++
		if r.Method != "POST" {
			t.Error(r.Method)
		}
		var body record
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if r.URL.Path == "/query" && (body["step"] != "60" || body["seconds"] == nil || body["engine"] == nil) {
			t.Error(body)
		}
	}))
	defer server.Close()
	o.phaseURL = server.URL
	if err := o.phase("query", []string{ch, vm}, func() error {
		o.post("/reset-query", record{})
		o.post("/query", record{"step": "60", "engine": vm, "seconds": 0.1})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(o.phaseFile)
	if err != nil {
		t.Fatal(err)
	}
	var events []record
	if err := json.Unmarshal(b, &events); err != nil || len(events) != 4 || events[0]["active"] != true || events[3]["active"] != false {
		t.Fatal(string(b))
	}
	mu.Lock()
	defer mu.Unlock()
	if paths["/phase"] != 4 || paths["/reset-query"] != 1 || paths["/query"] != 1 {
		t.Fatal(paths)
	}
}

func TestNoReplayOnDroppedResponse(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 2 {
			c, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			c.Close()
			return
		}
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
	}))
	defer server.Close()
	e := newEndpoint(server.URL, ch)
	defer e.close()
	if _, err := e.fetch("x", 1, 2, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := e.fetch("x", 1, 2, 1); err == nil || calls.Load() != 2 {
		t.Fatalf("failed query retried: %v requests", calls.Load())
	}
}
