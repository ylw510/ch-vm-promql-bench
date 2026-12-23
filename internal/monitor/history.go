package monitor

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"ch-vm-promql-bench/internal/report"
)

func base(key, def string) string { return strings.TrimRight(report.Env(key, def), "/") }

func grafana() string { return base("GRAFANA_URL", "http://127.0.0.1:3000") }

func fetch(endpoint string, timeout time.Duration) ([]byte, error) {
	client := http.Client{Timeout: timeout}
	resp, err := client.Get(endpoint)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("GET %s: HTTP %d", endpoint, resp.StatusCode)
	}
	return io.ReadAll(resp.Body)
}

func post(endpoint string, data row, auth bool) error {
	b, err := json.Marshal(data)
	if err != nil {
		return err
	}
	req, err := http.NewRequest("POST", endpoint, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if auth {
		req.SetBasicAuth(report.Env("GRAFANA_USER", "admin"), report.Env("GRAFANA_PASSWORD", "admin"))
	}
	client := http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("POST %s: HTTP %d", endpoint, resp.StatusCode)
	}
	return nil
}

type region struct {
	engine, phase string
	begin, end    row
}

func active(x any) bool { return x == true || num(x) != 0 }

func regions() ([]region, error) {
	path := report.Env("BENCH_PHASE_FILE", filepath.Join(report.Root(), "data", "bench-phases.json"))
	var events []row
	if err := report.Read(path, &events); os.IsNotExist(err) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	opened := map[[2]string]row{}
	var spans []region
	for _, v := range events {
		k := [2]string{str(v["engine"]), str(v["phase"])}
		if active(v["active"]) {
			opened[k] = v
		} else if start, ok := opened[k]; ok {
			spans = append(spans, region{k[0], k[1], start, v})
			delete(opened, k)
		}
	}
	return spans, nil
}

func annotate() error {
	spans, err := regions()
	if err != nil {
		return err
	}
	for _, s := range spans {
		a, b := num(s.begin["ts"]), num(s.end["ts"])
		data := row{
			"dashboardUID": "ch-vm-resources", "time": int64(a * 1000), "timeEnd": int64(b * 1000),
			"tags": []string{s.phase, s.engine, "bench"}, "text": s.engine + " " + s.phase,
		}
		if err = post(grafana()+"/api/annotations", data, true); err != nil {
			return err
		}
		fmt.Printf("annotation %s %s: %.1fs\n", s.engine, s.phase, b-a)
	}
	fmt.Println("Grafana:", grafana()+"/d/ch-vm-resources?orgId=1")
	return nil
}

func promRange(expr string, start, end float64) ([]float64, error) {
	params := url.Values{"query": {expr}, "start": {fmt.Sprintf("%.3f", start)}, "end": {fmt.Sprintf("%.3f", end)}, "step": {"5s"}}
	b, err := fetch(base("PROMETHEUS_URL", "http://127.0.0.1:9090")+"/api/v1/query_range?"+params.Encode(), 30*time.Second)
	if err != nil {
		return nil, err
	}
	var reply struct {
		Status string
		Data   struct{ Result []struct{ Values [][2]any } }
	}
	if err = json.Unmarshal(b, &reply); err != nil {
		return nil, err
	}
	if reply.Status != "success" {
		return nil, fmt.Errorf("Prometheus status %s", reply.Status)
	}
	var values []float64
	for _, series := range reply.Data.Result {
		for _, p := range series.Values {
			if v, ok := number(p[1]).(float64); ok {
				values = append(values, v)
			}
		}
	}
	sort.Float64s(values)
	return values, nil
}

func percentile(sorted []float64, p float64) any {
	if len(sorted) == 0 {
		return nil
	}
	k := float64(len(sorted)-1) * p
	lo, hi := int(k), int(math.Ceil(k))
	return sorted[lo] + (sorted[hi]-sorted[lo])*(k-float64(lo))
}

func collect(ingest row) (row, error) {
	spans, err := regions()
	if err != nil {
		return nil, err
	}
	resources := row{}
	for _, s := range spans {
		start, end := num(s.begin["ts"]), num(s.end["ts"])
		dur := end - start
		v := row{"source": "cadvisor", "duration_seconds": dur}
		a, aok := number(s.begin["cpu_us"]).(float64)
		b, bok := number(s.end["cpu_us"]).(float64)
		if aok && bok && b >= a && dur > 0 {
			v["source"] = "cgroup_v2"
			v["cpu_seconds"] = (b - a) / 1e6
			v["avg_cores"] = (b - a) / 1e6 / dur
			v["cpu_per_million"] = nil
			if n := num(obj(ingest[s.engine])["samples"]); s.phase == "insert" && n > 0 {
				v["cpu_per_million"] = (b - a) / n
			}
		}
		for _, sample := range []struct{ name, expr string }{
			{"cpu", `rate(container_cpu_usage_seconds_total{name="bench-%s",cpu="total"}[20s])`},
			{"mem", `container_memory_working_set_bytes{name="bench-%s"}`},
		} {
			k, pattern := sample.name, sample.expr
			var observations []float64
			// Skip the scrape preceding the phase. Missing observations stay null.
			if dur >= 5 {
				observations, err = promRange(fmt.Sprintf(pattern, s.engine), start+5, end)
				if err != nil {
					fmt.Fprintln(os.Stderr, "resource sampling:", err)
				}
			}
			if k == "mem" {
				v["observations"] = len(observations)
			}
			v[k+"_p50"] = percentile(observations, .5)
			v[k+"_p90"] = percentile(observations, .9)
			v[k+"_peak"] = percentile(observations, 1)
		}
		if resources[s.engine] == nil {
			resources[s.engine] = row{}
		}
		obj(resources[s.engine])[s.phase] = v
	}
	return resources, nil
}

func paired(c row) bool {
	return c["status"] == "passed" && number(c["ch_ms"]) != nil && number(c["vm_ms"]) != nil
}

func summarize(rec row) row {
	var passed []row
	for _, q := range list(rec["queries"]) {
		c := obj(q)
		if paired(c) && !strings.HasPrefix(str(c["func"]), "full_") {
			passed = append(passed, c)
		}
	}
	s := row{}
	for i, e := range engines {
		k := []string{"ch", "vm"}[i]
		s[k+"_query_median_ms"] = midpoint(passed, k+"_ms")
		s[k+"_ingest_sps"] = obj(obj(rec["ingest"])[e])["samples_per_second"]
	}
	return s
}

func format(value any, digits int) string {
	n, ok := number(value).(float64)
	if !ok {
		return "n/a"
	}
	if digits < 0 {
		for _, unit := range []string{"B", "KiB", "MiB", "GiB"} {
			if n < 1024 || unit == "GiB" {
				return fmt.Sprintf("%.1f %s", n, unit)
			}
			n /= 1024
		}
	}
	return fmt.Sprintf("%.*f", digits, n)
}

func peaks() error {
	resources, err := collect(nil)
	if err != nil {
		return err
	}
	if len(resources) == 0 {
		fmt.Println("no bench phases recorded")
		return nil
	}
	fmt.Println("\n=== Resource peaks (cAdvisor via Prometheus) ===")
	fmt.Printf("%-18s %-8s %8s %8s %8s %12s %12s %12s %10s\n", "engine", "phase", "cpu_p50", "cpu_p90", "cpu_peak", "mem_p50", "mem_p90", "mem_peak", "duration")
	for _, e := range keys(resources) {
		for _, p := range keys(obj(resources[e])) {
			v := obj(obj(resources[e])[p])
			fmt.Printf("%-18s %-8s %8s %8s %8s %12s %12s %12s %9.1fs\n", e, p, format(v["cpu_p50"], 3), format(v["cpu_p90"], 3), format(v["cpu_peak"], 3), format(v["mem_p50"], -1), format(v["mem_p90"], -1), format(v["mem_peak"], -1), v["duration_seconds"])
		}
	}
	fmt.Println(strings.Repeat("-", 108))
	fmt.Println("queried at", time.Now().Format("2006-01-02 15:04:05"))
	return nil
}

func historyDir() string {
	return report.Env("HISTORY_DIR", filepath.Join(report.Root(), "data", "history"))
}

func record() error {
	dir := historyDir()
	last := report.Env("BENCH_LAST_RUN", filepath.Join(dir, "last_run.json"))
	var rec row
	if err := report.Read(last, &rec); os.IsNotExist(err) {
		fmt.Println("no last run at", last)
		return nil
	} else if err != nil {
		return err
	}
	if rec == nil {
		return fmt.Errorf("empty last run")
	}
	resources, err := collect(obj(rec["ingest"]))
	if err != nil {
		return err
	}
	rec["resources"] = resources
	rec["summary"] = summarize(rec)
	started := first(rec["started"], time.Now().UTC().Format(time.RFC3339))
	run := strings.ReplaceAll(started, ":", "") + "_" + strings.ReplaceAll(first(rec["ch_version"], "unknown"), "/", "-")
	if filepath.Base(run) != run {
		return fmt.Errorf("invalid run id %q", run)
	}
	rec["run"] = run
	filename := run + ".json"
	dest := filepath.Join(dir, filename)
	var index []string
	path := filepath.Join(dir, "index.json")
	if err = report.Read(path, &index); err != nil && !os.IsNotExist(err) {
		return err
	}
	found := false
	for _, name := range index {
		if filepath.Base(name) != name {
			return fmt.Errorf("invalid history path %q", name)
		}
		if name == filename {
			found = true
		}
	}
	if !found {
		index = append(index, filename)
	}
	if err = report.Save(dest, rec); err != nil {
		return err
	}
	if err = report.Save(path, index); err != nil {
		return err
	}
	if err = post(base("BENCH_PHASE_URL", "http://127.0.0.1:9101")+"/reload-history", row{}, false); err != nil {
		fmt.Fprintln(os.Stderr, "phase exporter not reloaded:", err)
	}
	fmt.Println("\n=== Bench history ===")
	fmt.Println("recorded", dest)
	const line = "%-42s %-16s %-10s %12s %12s %10s %10s\n"
	fmt.Printf(line, "run", "CH", "VM", "CH ingest/s", "VM ingest/s", "CH med ms", "VM med ms")
	fmt.Println(strings.Repeat("-", 118))
	if len(index) > 12 {
		index = index[len(index)-12:]
	}
	for _, name := range index {
		var v row
		if err = report.Read(filepath.Join(dir, name), &v); err != nil {
			fmt.Fprintln(os.Stderr, err)
			continue
		}
		summary := obj(v["summary"])
		if len(summary) == 0 {
			summary = summarize(v)
		}
		fmt.Printf(line, first(v["run"], name), str(v["ch_version"]), str(v["vm_version"]), format(summary["ch_ingest_sps"], 0), format(summary["vm_ingest_sps"], 0), format(summary["ch_query_median_ms"], 1), format(summary["vm_query_median_ms"], 1))
	}
	fmt.Println(strings.Repeat("-", 118))
	fmt.Println("Grafana history:", grafana()+"/d/ch-vm-history")
	return nil
}
