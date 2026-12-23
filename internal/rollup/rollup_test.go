package rollup

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"ch-vm-promql-bench/internal/report"
)

const end = 1800000000

func TestPlans(t *testing.T) {
	o, err := parse([]string{"--list", "--standard"})
	if err != nil {
		t.Fatal(err)
	}
	cases, err := selectCases(o, end)
	if err != nil {
		t.Fatal(err)
	}
	for name, all := range cases {
		p := profiles[name]
		ids := map[string]workload{}
		for _, c := range all {
			id := fmt.Sprintf("%s/%d", c.name, c.workers)
			ids[id] = c
			n, _ := c.dimensions(p, 128)
			if c.name == "C2" && n != p.n || c.name == "K4" && n != min(p.n, 10000)/100 {
				t.Fatal(name, c.name, n)
			}
			if c.name[0] == 'H' {
				q := c.targets[0]
				want := 361
				if c.name == "H4" {
					want = 5761
				}
				if n != hits[c.name].inputs || !reflect.DeepEqual(c.seed, c.targets) || (q.end-q.start)/q.step+1 != want {
					t.Fatal(name, c)
				}
			}
			if c.refresh > 0 {
				if c.seed[0] != c.targets[0].shift(-c.refresh) {
					t.Fatal(c)
				}
				continue
			}
			for _, q := range append(c.seed, c.targets...) {
				if q.start < end-86400 || q.end > end || (q.end-q.start)%q.step != 0 || c.name != "K7" && q.start%q.step != 0 {
					t.Fatal(name, c.name, q)
				}
			}
		}
		if len(ids) != 81 || len(all) != 81 {
			t.Fatal(name, len(ids), len(all))
		}
		for i, delta := range []int{1, 5, 30, 180, -5, -180, 361} {
			for _, variant := range []string{"rate", "group", "avg"} {
				c := ids[fmt.Sprintf("S%d.%s/1", i+1, variant)]
				n := 1
				if i == 0 {
					n = 128
				}
				if len(c.targets) != n {
					t.Fatal(c.name)
				}
				for j, q := range c.targets {
					if q != c.seed[0].shift(60*delta*(j+1)) {
						t.Fatal(q)
					}
				}
			}
		}
		if z := ids["Z6/1"]; z.seed[1].start-z.seed[0].end != 7200 {
			t.Fatal(z)
		}
		if k := ids["K7/1"]; k.targets[0] != k.seed[0].shift(15) {
			t.Fatal(k)
		}
		for _, id := range []string{"P4/4", "P5/4"} {
			distinct := map[query]bool{}
			c := ids[id]
			for _, q := range c.targets {
				if c.name == "P4" && (q.start >= c.seed[0].end || q.end <= c.seed[0].end) {
					t.Fatal(q)
				}
				distinct[q] = true
			}
			if len(distinct) != 4 {
				t.Fatal(id)
			}
		}
	}
	// Inspect dimensions only. No background dataset is materialized here.
	fixture, plans := history(profiles["D"], end, 128, cases["D"])
	primary := fixture[requests].(row)
	if primary["samples"] != 5760000000 || primary["lookback_samples"] != 210000 || plans[0].Origin != plans[1].Origin || plans[1].Series != 10000 {
		t.Fatal(primary)
	}
	o.Cases = []string{"K3"}
	subset, err := selectCases(o, end)
	if err != nil {
		t.Fatal(err)
	}
	_, short := history(profiles["D"], end, 128, subset["D"])
	if len(short) != 1 {
		t.Fatal(short)
	}
}

func TestInvalidOptions(t *testing.T) {
	for _, args := range [][]string{{"--concurrency", "1", "17"}, {"--profiles", "A", "A"}, {"--cases="}, {"--ticks", "181"}, {"--concurrency", "1", "1"}, {"--resume", "../x"}, {"--resume", ""}, {"--resume", "run", "--list"}} {
		if _, err := parse(args); err == nil {
			t.Error(args)
		}
	}
}

func TestComparability(t *testing.T) {
	grid := func(name string, stamps []int, value string, phase bool) (matrix, error) {
		var points [][]any
		for _, s := range stamps {
			points = append(points, []any{s, value})
		}
		b, _ := json.Marshal(row{"status": "success", "data": row{"resultType": "matrix", "result": []row{{"metric": row{"job": "0", "__name__": name}, "values": points}}}})
		return decode(b, query{avg, 15, 135, 60}, phase)
	}
	ts := []int{15, 75, 135}
	baseline, err := grid("", ts, "1", false)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		ts     []int
		status string
	}{{"", ts, "passed"}, {gauge, ts, "label_diff"}, {"", []int{0, 60, 120}, "grid_diff"}} {
		m, err := grid(test.name, test.ts, "1", true)
		if err != nil {
			t.Fatal(err)
		}
		if got, e := baseline.compare(m); e != nil || got != test.status {
			t.Fatal(got, e)
		}
	}
	for _, bad := range [][]int{{0, 60, 120}, {15, 75}, {15, 75, 75}, {15, 78, 135}} {
		if _, err := grid("", bad, "1", false); err == nil {
			t.Error(bad)
		}
	}
	if _, err := grid("", ts, "NaN", false); err == nil {
		t.Fatal("accepted NaN")
	}
	m, _ := grid("", ts, "2", false)
	if _, err := baseline.compare(m); err == nil {
		t.Fatal("accepted incorrect result")
	}
}

func TestDiskAndLiveReplay(t *testing.T) {
	var mu sync.Mutex
	var writes []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			t.Error(err)
		}
		mu.Lock()
		defer mu.Unlock()
		writes = append(writes, req.URL.Path, string(body))
		w.WriteHeader(204)
	}))
	defer server.Close()
	ctx := context.Background()
	dir := t.TempDir()
	r := runner{Context: ctx, options: options{DatasetDir: dir, GeneratorWorkers: 2, IngestWorkers: 2, ShardMiB: 1}, out: t.TempDir(), panel: 8,
		servers: &servers{ctx: ctx, client: server.Client(), base: map[string]string{"ch": server.URL, "vm": server.URL}}}
	p := plan(requests, 8, 1000, 60, 15, 2, 1000)
	s, err := r.prepare(p, false)
	if err != nil {
		t.Fatal(err)
	}
	if s.reused || s.key != "a4fcc2e01ac8edb5995c69aee363722361757a071e0cac3551fe4ce8dd0e9649" {
		t.Fatal(s)
	}
	d, err := r.open(s)
	if err != nil || d.Metadata().Samples != 480 {
		t.Fatal(err)
	}
	again, err := r.prepare(p, false)
	if err != nil || !again.reused || again.dir != s.dir {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(s.dir, "payload.bin"), []byte("broken"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err = r.open(again); err == nil {
		t.Fatal("corruption accepted")
	}
	for _, metric := range []string{"live_requests_a_total", "live_requests_b_total"} {
		g := liveGrid{metric, 1000, 985}
		if err = g.advance(&r, 1030); err != nil {
			t.Fatal(err)
		}
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 1 {
		t.Fatal(files, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(writes) != 12 {
		t.Fatal(len(writes))
	}
	for i := 0; i < len(writes); i += 6 {
		if writes[i] != "/write" || writes[i+2] != "/api/v1/write" || writes[i+4] != "/internal/force_flush" || writes[i+1] != writes[i+3] || writes[i+1] == "" {
			t.Fatal("bad replay order or different wire bytes")
		}
	}
}

func TestModesAndCounters(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			fmt.Fprint(w, `vm_app_version{version="v"} 1
vm_cache_size_max_bytes{type="promql/rollupResult"} 268435456
vm_too_big_rollup_results_total 1
vm_rollup_result_cache_resets_total 4
vm_rollup_result_cache_requests_total 13
vm_rollup_result_cache_full_hits_total 4
vm_rollup_result_cache_partial_hits_total 3
vm_rollup_result_cache_miss_total 6
`)
			return
		}
		mode := r.URL.Query().Get("nocache")
		fmt.Fprint(w, mode+"/"+r.Header.Get("X-ClickHouse-Query-Id"))
	}))
	defer server.Close()
	ctx := context.Background()
	r := runner{Context: ctx, options: options{Rounds: 2}, servers: &servers{ctx: ctx, client: server.Client(), base: map[string]string{"ch": server.URL, "vm": server.URL}}}
	for _, e := range []string{"ch", "vm"} {
		lanes := make([]lane, 2)
		defer lanes[0].close()
		defer lanes[1].close()
		for _, mode := range []string{"on", "off"} {
			replies, _, err := r.wave(lanes, e, mode, "rc1", []query{{avg, 15, 135, 60}})
			if err != nil {
				t.Fatal(err)
			}
			for _, reply := range replies {
				want := "/"
				if mode == "off" {
					want = "1/"
				}
				if e == "ch" {
					want += reply.id
				}
				if string(reply.Data) != want {
					t.Fatal(string(reply.Data), want)
				}
			}
		}
	}
	before := counters{"v", map[string]int{"full_hits": 2, "partial_hits": 0, "miss": 4, "requests": 6, "resets": 2, "too_big": 1}}
	totals := map[string]int{}
	old := before
	if err := r.delta(&before, map[string]int{"miss": 2}, totals); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(totals, map[string]int{"vm_full": 2, "vm_partial": 3, "vm_miss": 0, "vm_oversize": 0}) {
		t.Fatal(totals)
	}
	r.Rounds = 1
	if err := r.delta(&old, nil, totals); err == nil {
		t.Fatal("unexpected reset accepted")
	}
}

func TestResumeAndPublication(t *testing.T) {
	root := t.TempDir()
	t.Setenv("BENCH_ROOT", root)
	base := filepath.Join(root, "data", "rollup", "run")
	dir := filepath.Join(base, "B")
	o, err := parse([]string{"--profiles", "B", "--cases", "S1.avg", "--ticks", "2", "--vm-bin", "/bin/true", "--ch-bin", "/bin/true"})
	if err != nil {
		t.Fatal(err)
	}
	cpus, err := affinity()
	if err != nil {
		t.Fatal(err)
	}
	sha, err := digest("/bin/true")
	if err != nil {
		t.Fatal(err)
	}
	meta := manifest{loader, "changed", sha, cpus, end, o}
	save := func() {
		if err := report.Save(filepath.Join(base, "manifest.json"), meta); err != nil {
			t.Fatal(err)
		}
	}
	save()
	resume := func() error { return execute(context.Background(), options{Resume: "run"}) }
	if err = resume(); err == nil || !strings.Contains(err.Error(), "binary changed") {
		t.Fatal(err)
	}
	meta.CHSHA = sha
	save()
	if err = os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "complete"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	v := row{}
	for i, k := range summaryTable.Names {
		if summaryTable.Types[i] == "String" {
			v[k] = ""
		} else {
			v[k] = 1
		}
	}
	v["profile"] = "B"
	v["run"] = "run"
	v["case_id"] = "S1.avg"
	v["requests"] = 2
	v["ch_on_p95"] = nil
	if err = report.Append(filepath.Join(dir, "summary.jsonl"), v); err != nil {
		t.Fatal(err)
	}
	if err = resume(); err == nil {
		t.Fatal("published incomplete trace")
	}
	dashboard := filepath.Join(root, "data", "dashboard")
	if _, err = os.Stat(filepath.Join(dashboard, "rollup_run.jsonl")); !os.IsNotExist(err) {
		t.Fatal(err)
	}
	for tick := 0; tick < 2; tick++ {
		for _, e := range []string{"ch", "vm"} {
			for _, mode := range []string{"on", "off"} {
				if err = report.Append(filepath.Join(dir, "requests.jsonl"), row{"mode": mode, "engine": e, "ms": 4, "case_id": "S1.avg", "workers": 1, "query": fmt.Sprintf("metric_%d", tick)}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if err = resume(); err != nil {
		t.Fatal(err)
	}
	if err = resume(); err == nil {
		t.Fatal("accepted a completed run")
	}
	for file, count := range map[string]int{"rollup": 3, "rolltrace": 6, "rollqueries": 4} {
		b, err := os.ReadFile(filepath.Join(dashboard, file+"_run.jsonl"))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Count(string(b), "\n") != count {
			t.Fatal(file)
		}
		if file == "rollqueries" && !strings.Contains(string(b), `["run","B","S1.avg",1,2,"metric_1"]`) {
			t.Fatal(string(b))
		}
	}
}
