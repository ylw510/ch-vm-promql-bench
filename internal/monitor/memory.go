package monitor

import (
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var asyncMetrics = strings.Fields(`MemoryResident
MemoryResidentMax
MemoryResidentWithoutPageCache
MemoryCode
MemoryShared
TrackedMemory
UntrackedMemory
QueriesMemoryUsage
QueriesPeakMemoryUsage
jemalloc.allocated
jemalloc.active
jemalloc.resident
jemalloc.metadata
jemalloc.fragmentation
jemalloc.mapped
jemalloc.jit_arena.active_bytes
jemalloc.jit_arena.dirty_bytes
jemalloc.mergetree_arena.active_bytes
jemalloc.mergetree_arena.dirty_bytes
CGroupMemoryUsed
CGroupMemoryUsedWithoutPageCache
TotalPrimaryKeyBytesInMemory
TotalPrimaryKeyBytesInMemoryAllocated
TotalIndexGranularityBytesInMemory
TotalIndexGranularityBytesInMemoryAllocated
TotalProjectionPrimaryKeyBytesInMemory
TotalProjectionPrimaryKeyBytesInMemoryAllocated
TotalProjectionIndexGranularityBytesInMemory
TotalProjectionIndexGranularityBytesInMemoryAllocated`)
var vmMetrics = strings.Fields(`process_resident_memory_bytes
process_resident_memory_anon_bytes
process_resident_memory_file_bytes
process_resident_memory_shared_bytes
process_resident_memory_peak_bytes
go_memstats_heap_inuse_bytes
go_memstats_heap_idle_bytes
go_memstats_heap_released_bytes
go_memstats_heap_alloc_bytes
go_memstats_heap_sys_bytes
go_memstats_stack_inuse_bytes
go_memstats_gc_sys_bytes
go_memstats_other_sys_bytes
go_memstats_mspan_sys_bytes
go_memstats_mcache_sys_bytes
go_memstats_buck_hash_sys_bytes
go_memstats_sys_bytes`)
var extraMetrics = strings.Fields(`MemoryTracking
MemoryTrackingUncorrected
MergesMutationsMemoryTracking
SerializationCacheBytesInMemory
SerializationCacheBytesInMemoryAllocated`)

var shortVersion = regexp.MustCompile(`\bshort_version="([^"]+)"`)
var tagVersion = regexp.MustCompile(`tags-(v[0-9][0-9.]*)`)
var cacheType = regexp.MustCompile(`\btype="([^"]+)"`)

func vmVersion(b string) string {
	for _, line := range strings.Split(b, "\n") {
		if !strings.HasPrefix(line, "vm_app_version{") {
			continue
		}
		for _, re := range []*regexp.Regexp{shortVersion, tagVersion} {
			if v := re.FindStringSubmatch(line); v != nil {
				return v[1]
			}
		}
	}
	return ""
}

func (s *exporter) versions() {
	ch, err := fetch(s.ch+"/?query=SELECT%20version()", 3*time.Second)
	if err == nil {
		if v := strings.TrimSpace(strings.SplitN(string(ch), "\n", 2)[0]); v != "" {
			s.setVersion("clickhouse", v)
		}
	}
	vm, err := fetch(s.vm+"/metrics", 3*time.Second)
	if err == nil {
		if v := vmVersion(string(vm)); v != "" {
			s.setVersion("victoriametrics", v)
		}
	}
}

func (s *exporter) setVersion(engine, v string) { s.mu.Lock(); s.version[engine] = v; s.mu.Unlock() }

func (s *exporter) tsv(query string) (map[string]float64, error) {
	body, err := fetch(s.ch+"/?default_format=TabSeparated&query="+url.QueryEscape(query), 8*time.Second)
	if err != nil {
		return nil, err
	}
	values := map[string]float64{}
	for _, line := range strings.Split(string(body), "\n") {
		k, v, ok := strings.Cut(line, "\t")
		if !ok {
			continue
		}
		if n, err := strconv.ParseFloat(v, 64); err == nil {
			values[k] = n
		}
	}
	return values, nil
}

func (m *metrics) memory(engine, name, source, cache string, n, rss float64) {
	if n < 0 {
		n = 0
	}
	tags := []string{"engine", engine, "metric", name}
	if cache != "" {
		tags = append(tags, "type", cache)
	}
	tags = append(tags, "source", source)
	m.emit("mem_bytes", n, tags...)
	if rss > 0 {
		m.emit("mem_ratio", n/rss, tags...)
	}
}

func (s *exporter) clickhouseMemory(m *metrics) error {
	sql := func(table string, names []string) string {
		return fmt.Sprintf("SELECT metric, value FROM system.%s WHERE metric IN ('%s')", table, strings.Join(names, "','"))
	}
	live, err := s.tsv(sql("metrics", extraMetrics) + " OR (endsWith(metric, 'CacheBytes') AND metric NOT LIKE 'FilesystemCache%')")
	if err != nil {
		return err
	}
	async, err := s.tsv(sql("asynchronous_metrics", asyncMetrics))
	if err != nil {
		return err
	}
	rss := async["MemoryResident"]
	for k, v := range async {
		if _, ok := live[k]; !ok {
			m.memory("clickhouse", k, "system.asynchronous_metrics", "", v, rss)
		}
	}
	for k, v := range live {
		m.memory("clickhouse", k, "system.metrics", "", v, rss)
	}
	return nil
}

func vmMemory(m *metrics, body string) {
	values := map[string]float64{}
	caches := map[string]float64{}
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "go_memstats_") && !strings.HasPrefix(line, "process_resident_memory_") && !strings.HasPrefix(line, "vm_cache_size_bytes{") {
			continue
		}
		i := strings.LastIndexAny(line, " \t")
		if i < 1 {
			continue
		}
		n, err := strconv.ParseFloat(line[i+1:], 64)
		if err != nil {
			continue
		}
		if strings.HasPrefix(line, "vm_cache_size_bytes{") {
			typ := "unknown"
			if v := cacheType.FindStringSubmatch(line); v != nil {
				typ = v[1]
			}
			caches[typ] = n
		} else {
			values[line[:i]] = n
		}
	}
	rss := values["process_resident_memory_bytes"]
	const src = "victoriametrics /metrics"
	for _, name := range vmMetrics {
		if n, ok := values[name]; ok {
			m.memory("victoriametrics", name, src, "", n, rss)
		}
	}
	for typ, n := range caches {
		m.memory("victoriametrics", "vm_cache_size_bytes", src, typ, n, rss)
	}
}

func (s *exporter) memory() {
	var m metrics
	if err := s.clickhouseMemory(&m); err != nil {
		fmt.Println("ClickHouse memory:", err)
	}
	if b, err := fetch(s.vm+"/metrics", 8*time.Second); err == nil {
		vmMemory(&m, string(b))
	} else {
		fmt.Println("VM memory:", err)
	}
	value := m.text()
	s.mu.Lock()
	s.mem = value
	s.mu.Unlock()
}
