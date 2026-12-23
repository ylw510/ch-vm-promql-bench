package monitor

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"ch-vm-promql-bench/internal/report"
)

type queryKey struct{ engine, function, step, window string }

func queryID(v row) queryKey {
	return queryKey{str(v["engine"]), str(v["func"]), str(v["step"]), str(v["window"])}
}

type exporter struct {
	mu                 sync.Mutex
	reloadMu           sync.Mutex
	dir, state, ch, vm string
	phase              map[string]map[string]int
	ingest             map[string]int64
	queries            map[queryKey]row
	version            map[string]string
	mem, history       string
}

func newExporter(dir, state string) (*exporter, error) {
	s := &exporter{dir: dir, state: state, ch: base("CLICKHOUSE_URL", "http://clickhouse:8123"), vm: base("VICTORIAMETRICS_URL", "http://victoriametrics:8428"),
		phase: map[string]map[string]int{}, ingest: map[string]int64{}, queries: map[queryKey]row{}, version: map[string]string{}}
	var saved struct {
		Ingest map[string]int64
		Query  []row
	}
	if err := report.Read(state, &saved); err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	for _, e := range engines {
		// Active phases are transient. Only ingestion and query gauges survive a restart.
		s.phase[e] = map[string]int{"insert": 0, "query": 0}
		s.ingest[e] = saved.Ingest[e]
		s.version[e] = "unknown"
	}
	for _, v := range saved.Query {
		s.queries[queryID(v)] = v
	}
	return s, s.reload()
}

func (s *exporter) reload() error {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	text, err := loadHistory(s.dir)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.history = text
	s.mu.Unlock()
	return nil
}

func (s *exporter) save() error {
	queries := make([]row, 0, len(s.queries))
	for _, v := range s.queries {
		queries = append(queries, v)
	}
	sort.Slice(queries, func(i, j int) bool {
		a, b := queryID(queries[i]), queryID(queries[j])
		if a.engine != b.engine {
			return a.engine < b.engine
		}
		if a.function != b.function {
			return a.function < b.function
		}
		if a.step != b.step {
			return a.step < b.step
		}
		return a.window < b.window
	})
	return report.Save(s.state, row{"phase": s.phase, "ingest": s.ingest, "query": queries})
}

func (s *exporter) metrics() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var m metrics
	for _, e := range engines {
		for _, p := range phases {
			m.emit("phase", s.phase[e][p], "engine", e, "phase", p)
		}
		m.emit("ingest_samples_total", s.ingest[e], "engine", e)
		m.emit("engine_info", 1, "engine", e, "version", s.version[e])
	}
	for k, v := range s.queries {
		m.emit("query_duration_seconds", v["seconds"], "engine", k.engine, "func", k.function, "step", k.step, "window", k.window, "grid", k.function+"/"+k.step+"/"+k.window)
	}
	return m.text() + s.history + s.mem
}

func (s *exporter) update(path string, v row) int {
	if path == "/reload-history" {
		if err := s.reload(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 500
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	engine := str(v["engine"])
	_, valid := s.ingest[engine]
	switch path {
	case "/reload-history":
	case "/phase":
		p := str(v["phase"])
		if _, ok := s.phase[engine][p]; !ok {
			return 400
		}
		n := 0
		if active(v["active"]) {
			n = 1
		}
		s.phase[engine][p] = n
	case "/ingest":
		if !valid {
			return 400
		}
		amount := v["samples"]
		if v["total"] != nil {
			amount = v["total"]
		}
		var n int64
		if amount != nil {
			var err error
			n, err = strconv.ParseInt(str(amount), 10, 64)
			if err != nil || n < 0 {
				return 400
			}
		}
		if active(v["reset"]) {
			s.ingest[engine] = 0
			s.queries = map[queryKey]row{}
		}
		if v["total"] != nil {
			s.ingest[engine] = n
		} else {
			s.ingest[engine] += n
		}
	case "/query":
		if !valid || v["seconds"] != nil && number(v["seconds"]) == nil {
			return 400
		}
		k := queryID(v)
		expr := first(strings.TrimSpace(str(v["query"])), s.queries[k]["query"])
		s.queries[k] = row{"engine": engine, "func": k.function, "step": k.step, "window": k.window, "seconds": num(v["seconds"]), "query": expr}
	case "/reset-query":
		s.queries = map[queryKey]row{}
	default:
		return 404
	}
	if err := s.save(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 500
	}
	return 204
}

func (s *exporter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case "GET":
		if r.URL.Path != "/" && r.URL.Path != "/metrics" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		io.WriteString(w, s.metrics())
	case "POST":
		var v row
		b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil || len(b) > 0 && json.Unmarshal(b, &v) != nil {
			http.Error(w, "invalid JSON", 400)
			return
		}
		w.WriteHeader(s.update(r.URL.Path, v))
	default:
		w.WriteHeader(405)
	}
}

func serve() error {
	s, err := newExporter(report.Env("HISTORY_DIR", "/data/history"), report.Env("STATE_FILE", os.TempDir()+"/bench-exporter-state.json"))
	if err != nil {
		return err
	}
	for _, poll := range []struct {
		name, def string
		fn        func()
	}{{"VERSION_REFRESH_SECONDS", "30", s.versions}, {"MEMORY_REFRESH_SECONDS", "5", s.memory}} {
		seconds, err := strconv.ParseFloat(report.Env(poll.name, poll.def), 64)
		d := time.Duration(seconds * 1e9)
		if err != nil || d <= 0 {
			return fmt.Errorf("invalid %s", poll.name)
		}
		go func(fn func(), delay time.Duration) {
			ticker := time.NewTicker(delay)
			defer ticker.Stop()
			for {
				fn()
				<-ticker.C
			}
		}(poll.fn, d)
	}
	server := http.Server{Addr: ":" + report.Env("PORT", "9101"), Handler: s, ReadHeaderTimeout: 5 * time.Second}
	fmt.Println("phase exporter on http://0.0.0.0" + server.Addr + "/metrics")
	return server.ListenAndServe()
}
