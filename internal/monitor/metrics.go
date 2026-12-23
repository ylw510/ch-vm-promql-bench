package monitor

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

type metrics struct {
	samples map[string][]string
}

var escape = strings.NewReplacer("\\", "\\\\", "\n", "\\n", "\"", "\\\"")

func (m *metrics) emit(name string, value any, tags ...string) {
	n, ok := number(value).(float64)
	if !ok {
		return
	}
	if m.samples == nil {
		m.samples = map[string][]string{}
	}
	var b strings.Builder
	b.WriteString("bench_" + name + "{")
	for i := 0; i < len(tags); i += 2 {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(tags[i] + "=\"" + escape.Replace(tags[i+1]) + "\"")
	}
	b.WriteString("} " + strconv.FormatFloat(n, 'f', -1, 64) + "\n")
	m.samples[name] = append(m.samples[name], b.String())
}

func (m *metrics) text() string {
	var names []string
	for k := range m.samples {
		names = append(names, k)
	}
	sort.Strings(names)
	var b strings.Builder
	for _, name := range names {
		kind := "gauge"
		if name == "ingest_samples_total" {
			kind = "counter"
		}
		fmt.Fprintf(&b, "# HELP bench_%s Benchmark %s\n# TYPE bench_%s %s\n", name, strings.ReplaceAll(name, "_", " "), name, kind)
		lines := m.samples[name]
		sort.Strings(lines)
		for _, line := range lines {
			b.WriteString(line)
		}
	}
	return b.String()
}

func (m *metrics) history(rec row, t tables) {
	run := str(rec["run"])
	ch := first(rec["ch_version"], "unknown")
	m.emit("history_info", 1, "run", run, "ch_version", ch, "vm_version", first(rec["vm_version"], "unknown"), "started", str(rec["started"]))
	emit := func(prefix string, r row, fields string, tags ...string) {
		for _, k := range strings.Fields(fields) {
			v, ok := number(r[k]).(float64)
			if !ok {
				continue
			}
			if strings.HasSuffix(k, "_ms") {
				k = strings.TrimSuffix(k, "_ms") + "_seconds"
				v /= 1000
			}
			if strings.HasSuffix(k, "_us") {
				k = strings.TrimSuffix(k, "_us") + "_seconds"
				v /= 1e6
			}
			m.emit("history_"+prefix+k, v, append([]string{"run", run}, tags...)...)
		}
	}
	main := t["runs"][0]
	emit("async_", main, "flushes avg_samples timeout_ms max_bytes adaptive")
	for _, status := range strings.Fields(statuses) {
		m.emit("history_query_cells", main[status], "run", run, "status", status)
	}
	for _, r := range t["ingest"] {
		engine := str(r["engine"])
		emit("ingest_", r, strings.TrimPrefix(ingestFields, "samples_per_second "), "engine", engine)
		m.emit("history_ingest_samples_per_second", r["samples_per_second"], "run", run, "engine", engine, "ch_version", ch)
	}
	for _, r := range t["parts"] {
		emit("part_", r, partFields, "target", str(r["target"]))
	}
	for _, r := range t["resources"] {
		emit("resource_", r, resourceFields, "engine", str(r["engine"]), "phase", str(r["phase"]), "source", str(r["source"]))
	}
	for engine, spans := range obj(rec["resources"]) {
		for phase, stats := range obj(spans) {
			for _, stat := range []string{"p50", "p90", "peak"} {
				for k, name := range map[string]string{"cpu": "cpu_cores", "mem": "memory_bytes"} {
					m.emit("history_"+name, obj(stats)[k+"_"+stat], "run", run, "engine", engine, "phase", phase, "stat", stat, "ch_version", ch)
				}
			}
		}
	}
	groups := map[string][]row{}
	for _, c := range t["cells"] {
		if c["ratio"] != nil {
			k := str(c["scenario"])
			groups[k] = append(groups[k], c)
		}
		if !paired(c) {
			continue
		}
		for i, e := range engines {
			k := []string{"ch_ms", "vm_ms"}[i]
			m.emit("history_query_duration_seconds", num(c[k])/1000, "run", run, "engine", e, "func", str(c["func"]), "step", historyLabel(c["step"]), "window", historyLabel(c["window"]), "ch_version", ch)
		}
	}
	for scenario, cells := range groups {
		fields := diagnostics + " read_amp ratio"
		stats := row{}
		for _, k := range strings.Fields(fields) {
			stats[k] = midpoint(cells, k)
		}
		emit("query_median_", stats, fields, "scenario", scenario)
	}
	summary := summarize(rec)
	for i, e := range engines {
		if n, ok := summary[[]string{"ch_query_median_ms", "vm_query_median_ms"}[i]].(float64); ok {
			m.emit("history_query_median_seconds", n/1000, "run", run, "engine", e, "ch_version", ch)
		}
	}
}

func loadHistory(dir string) (string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil && !os.IsNotExist(err) {
		return "", err
	}
	var paths []string
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() && strings.HasSuffix(name, ".json") && name != "index.json" && name != "last_run.json" {
			paths = append(paths, filepath.Join(dir, name))
		}
	}
	var m metrics
	data := tables{}
	for i, path := range paths {
		rec, err := reviewedRecord(path)
		if err != nil {
			return "", err
		}
		t := project(rec)
		for k, rows := range t {
			data[k] = append(data[k], rows...)
		}
		if i >= len(paths)-40 {
			m.history(rec, t)
		}
	}
	if err := snapshots(filepath.Join(filepath.Dir(dir), "dashboard"), data); err != nil {
		return "", err
	}
	return m.text(), nil
}

// The historical exporter used an empty label for numeric zero windows.
func historyLabel(x any) string {
	if n, ok := x.(float64); ok && n == 0 {
		return ""
	}
	return str(x)
}
