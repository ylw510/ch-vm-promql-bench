package grafana

import (
	"fmt"
	"strings"
)

func (b *board) row(title string, y int) {
	b.add(panel{Title: title, Kind: "row", W: 24, H: 1, Y: y})
}

func (b *board) stat(title, expr, unit string, x, y, w, decimals int) {
	b.add(panel{Title: title, Kind: "stat", X: x, Y: y, W: w, H: 4, Unit: unit, Decimals: decimals, Targets: []target{{expr, "v", "A"}}})
}

var engines = []string{"clickhouse", "victoriametrics"}
var engineNames = []string{"ClickHouse", "VictoriaMetrics"}

func versioned(engine, expr string) target {
	i := 0
	if engine == "victoriametrics" {
		i = 1
	}
	return target{fmt.Sprintf(`(%s) * on() group_left(version) bench_engine_info{engine="%s"}`, expr, engine), engineNames[i] + " {{version}}", []string{"A", "B"}[i]}
}

func phaseExpr(engine, phase string, cpu bool) string {
	expr := fmt.Sprintf(`container_memory_working_set_bytes{name="bench-%s"}`, engine)
	if cpu {
		expr = fmt.Sprintf(`rate(container_cpu_usage_seconds_total{name="bench-%s",cpu="total"}[20s])`, engine)
	}
	return fmt.Sprintf(`(%s) and on() (bench_phase{engine="%s",phase="%s"} == 1)`, expr, engine, phase)
}

func resources(b *board) {
	b.row("Insert (remote_write)", 0)
	speed := panel{Title: "Write speed (samples/s, 20s rate)", Kind: "timeseries", Unit: "ops", W: 24, H: 8, Y: 1}
	for _, e := range engines {
		speed.Targets = append(speed.Targets, versioned(e, fmt.Sprintf(`rate(bench_ingest_samples_total{engine="%s"}[20s])`, e)))
	}
	b.add(speed)
	for _, phase := range []string{"insert", "query"} {
		y, title := 9, "Insert"
		if phase == "query" {
			y, title = 26, "Query"
			b.row("Query (HTTP query_range · alternating engines)", y-1)
		}
		cpuTitle := "CPU during " + phase + " (20s rate)"
		if phase == "insert" {
			cpuTitle = "CPU during insert (20s rate, cores)"
		}
		for i, name := range []string{cpuTitle, "Memory during " + phase + " (working set)"} {
			p := panel{Kind: "timeseries", Title: name, Unit: []string{"short", "bytes"}[i], X: i * 12, Y: y, W: 12, H: 8}
			for _, engine := range engines {
				p.Targets = append(p.Targets, versioned(engine, phaseExpr(engine, phase, i == 0)))
			}
			b.add(p)
		}
		for metric, kind := range []string{"CPU", "memory"} {
			for i, e := range engines {
				grid := "(" + phaseExpr(e, phase, metric == 0) + ")[$__range:5s]"
				for j, stat := range []string{"peak", "p50", "p90"} {
					expr := []string{"max_over_time(", "quantile_over_time(0.5, ", "quantile_over_time(0.9, "}[j] + grid + ")"
					b.stat(title+" "+stat+" "+kind+" · "+engineNames[i], expr, []string{"short", "bytes"}[metric], i*12+j*4, y+8+metric*4, 4, 2-metric)
				}
			}
		}
	}
}

func memory(b *board, engine string) {
	name := "ClickHouse"
	metrics := []string{"MemoryResident", "MemoryTracking", "QueriesMemoryUsage"}
	title := "MemoryResident / MemoryTracking / jemalloc.allocated / QueriesMemoryUsage"
	filter := "MemoryResident|MemoryTracking|TrackedMemory|jemalloc[.]allocated|jemalloc[.]resident|QueriesMemoryUsage|QueriesPeakMemoryUsage"
	cacheTitle := "Caches · change in bytes per second"
	cache := `metric=~"MarkCacheBytes|CompiledExpressionCacheBytes|SerializationCacheBytesInMemoryAllocated|IndexMarkCacheBytes|QueryCacheBytes|UncompressedCacheBytes|PageCacheBytes|PrimaryIndexCacheBytes|StatisticsCacheBytes|TimeSeriesTagsDeduplicationCacheBytes"`
	description := "Label metric= is the ClickHouse name from system.asynchronous_metrics or system.metrics. Ratio is vs MemoryResident."
	height, legend := 10, "{{metric}}"
	if engine == "victoriametrics" {
		name = "VictoriaMetrics"
		metrics = []string{"process_resident_memory_bytes", "go_memstats_heap_inuse_bytes", "go_memstats_sys_bytes"}
		title = strings.Join(metrics[:2], " / ")
		filter = strings.Join(metrics, "|")
		cacheTitle = "vm_cache_size_bytes · B/s"
		cache = `metric="vm_cache_size_bytes"`
		height, legend = 8, "{{type}}"
		description = "Label metric= is the name from VictoriaMetrics /metrics. vm_cache_size_bytes keeps its original type= label. Ratio vs process_resident_memory_bytes."
	}
	b.row(name, 0)
	for i, k := range metrics {
		b.stat(k, fmt.Sprintf(`bench_mem_bytes{engine="%s",metric="%s"}`, engine, k), "bytes", 8*i, 1, 8, 1)
	}
	b.add(panel{Title: title, Kind: "timeseries", Y: 5, W: 24, H: 8, Unit: "bytes", Targets: []target{
		{fmt.Sprintf(`bench_mem_bytes{engine="%s",metric=~"%s"}`, engine, filter), "{{metric}}", "A"},
	}})
	b.add(panel{Title: cacheTitle, Kind: "timeseries", Y: 13, W: 24, H: height, Unit: "Bps", Bars: true, Targets: []target{
		{fmt.Sprintf(`deriv(bench_mem_bytes{engine="%s",%s}[$__rate_interval])`, engine, cache), legend, "A"},
	}})
	b.add(panel{Title: "All collected metrics · share of " + metrics[0], Kind: "table", Y: 13 + height, W: 24, H: 14,
		Description: description, Targets: []target{{Expr: fmt.Sprintf(`bench_mem_ratio{engine="%s"}`, engine)}}})
}

func asyncInserts(b *board) {
	b.row("system.metric_log · 1s", 0)
	for i, k := range []string{"AsynchronousInsertQueueSize", "AsynchronousInsertQueueBytes", "PendingAsyncInsert", "AsynchronousInsertThreadsActive"} {
		unit := "short"
		if strings.HasSuffix(k, "Bytes") {
			unit = "bytes"
		}
		b.add(panel{Title: k, Kind: "timeseries", Unit: unit, X: i % 2 * 12, Y: 1 + i/2*10, W: 12, H: 10, Bars: true,
			SQL:         fmt.Sprintf("SELECT event_time AS time, CurrentMetric_%s AS `%s` FROM system.metric_log WHERE $__timeFilter(event_time) ORDER BY event_time", k, k),
			Description: "1s CurrentMetric_* from system.metric_log (collect_interval_milliseconds=1000). These are gauges, not rates."})
	}
}
