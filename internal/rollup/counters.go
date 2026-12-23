package rollup

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type counters struct {
	version string
	values  map[string]int
}

var versionRE = regexp.MustCompile(`(?m)^vm_app_version\{version="([^"]+)"`)
var counterRE = regexp.MustCompile(`(?m)^vm_(rollup_result_cache_(\w+)_total|too_big_rollup_results_total|cache_size_max_bytes\{type="promql/rollupResult"\}) (\d+)$`)

func (s *servers) metrics() (counters, error) {
	b, err := s.get("vm", "/metrics")
	if err != nil {
		return counters{}, err
	}
	v := versionRE.FindSubmatch(b)
	if v == nil {
		return counters{}, fmt.Errorf("missing VM version")
	}
	c := counters{string(v[1]), map[string]int{}}
	for _, m := range counterRE.FindAllSubmatch(b, -1) {
		k := string(m[2])
		if k == "" {
			k = "limit"
			if bytes.HasPrefix(m[0], []byte("vm_too_big")) {
				k = "too_big"
			}
		}
		n, e := strconv.Atoi(string(m[3]))
		if e != nil {
			return c, e
		}
		c.values[k] = n
	}
	for _, k := range []string{"resets", "requests", "full_hits", "partial_hits", "miss", "limit", "too_big"} {
		if _, ok := c.values[k]; !ok {
			return c, fmt.Errorf("missing VM metric %s", k)
		}
	}
	return c, nil
}

func (s *servers) seed(q query, seeds map[string]int) error {
	for _, e := range []string{"ch", "vm"} {
		v := q.params()
		if e == "vm" {
			v.Set("trace", "1")
		}
		b, err := s.get(e, "/api/v1/query_range?"+v.Encode())
		if err != nil {
			return err
		}
		if e == "vm" {
			var res struct{ Trace json.RawMessage }
			if err = json.Unmarshal(b, &res); err != nil {
				return err
			}
			if len(res.Trace) == 0 {
				return fmt.Errorf("missing VM trace")
			}
			full := bytes.Count(res.Trace, []byte("the result is fully cached"))
			partial := bytes.Count(res.Trace, []byte("partial cache hit"))
			seeds["full"] += full
			seeds["partial"] += partial
			seeds["miss"] += bytes.Count(res.Trace, []byte("rollup cache get series:")) - full - partial
		}
	}
	return nil
}

// VM caches /metrics for one second. Subtract all untimed seed lookups.
func (r *runner) delta(before *counters, seeds, totals map[string]int) error {
	deadline := time.Now().Add(5 * time.Second)
	for {
		after, err := r.metrics()
		if err != nil {
			return err
		}
		diff := func(k string) int { return after.values[k] - before.values[k] }
		resets := diff("resets")
		if resets > r.Rounds || resets < 0 {
			return fmt.Errorf("unexpected VM cache resets %d", resets)
		}
		if resets == r.Rounds {
			n := 0
			for field, k := range map[string]string{"full": "full_hits", "partial": "partial_hits", "miss": "miss"} {
				v := diff(k) - seeds[field]
				if v < 0 {
					return fmt.Errorf("negative VM %s count", field)
				}
				totals["vm_"+field] = v
				n += diff(k)
			}
			if n != diff("requests") {
				return fmt.Errorf("VM lookup counter mismatch")
			}
			totals["vm_oversize"] = diff("too_big")
			*before = after
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("no VM reset visible")
		}
		select {
		case <-r.Done():
			return r.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

var events = map[string]string{
	"FullHits": "full", "PartialHits": "partial", "Misses": "miss",
	"ReadPoints": "read_points", "WrittenPoints": "written_points", "PrefetchedSteps": "prefetch",
	"CoalescedScans": "coalesced", "ShortRangeBypasses": "bypass", "WriteOverflows": "overflow",
	"RejectedWrites": "rejected",
}

func (s *servers) logs(prefix string, rows []row) error {
	if _, err := s.sql("SYSTEM FLUSH LOGS query_log"); err != nil {
		return err
	}
	ids := map[string]row{}
	for _, v := range rows {
		if v["engine"] == "ch" {
			ids[v["id"].(string)] = v
		}
	}
	fields := "query_id, read_rows, read_bytes, memory_usage, ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu_us"
	for k, name := range events {
		fields += ", ProfileEvents['TimeSeriesRollupCache" + k + "'] AS " + name
	}
	b, err := s.sql("SELECT " + fields + " FROM system.query_log WHERE type='QueryFinish' AND startsWith(query_id,'" + prefix + "_') AND is_initial_query FORMAT JSONEachRow")
	if err != nil {
		return err
	}
	for _, line := range strings.Split(b, "\n") {
		var log row
		decoder := json.NewDecoder(strings.NewReader(line))
		decoder.UseNumber()
		if err = decoder.Decode(&log); err != nil {
			return err
		}
		id, _ := log["query_id"].(string)
		v, ok := ids[id]
		if !ok {
			return fmt.Errorf("unexpected or duplicate query ID %s", id)
		}
		delete(ids, id)
		delete(log, "query_id")
		for key, x := range log {
			n, err := strconv.Atoi(fmt.Sprint(x))
			if err != nil {
				return err
			}
			v[key] = n
		}
		if len(log) != len(events)+4 {
			return fmt.Errorf("missing events for %s", id)
		}
		for _, name := range events {
			if v[name] == nil {
				return fmt.Errorf("missing %s for %s", name, id)
			}
		}
		if v["mode"] == "off" && (v["full"] != 0 || v["partial"] != 0 || v["miss"] != 0) {
			return fmt.Errorf("CH bypass failed for %s", id)
		}
	}
	if len(ids) != 0 {
		return fmt.Errorf("missing %d query log rows", len(ids))
	}
	return nil
}

func (r *runner) diagnostics(c workload, prefix string, before *counters, m *measurement) (row, error) {
	if err := r.logs(prefix, m.rows); err != nil {
		return nil, err
	}
	sums := map[string]int{}
	if err := r.delta(before, m.seeds, sums); err != nil {
		return nil, err
	}
	var on []row
	for _, v := range m.rows {
		if v["engine"] != "ch" || v["mode"] != "on" {
			continue
		}
		on = append(on, v)
		for _, k := range strings.Fields("full partial miss bypass overflow rejected prefetch coalesced read_points written_points read_rows cpu_us") {
			n, ok := v[k].(int)
			if !ok {
				return nil, fmt.Errorf("missing %s", k)
			}
			sums["ch_"+k] += n
		}
	}
	switch {
	case sums["vm_oversize"] > 0 || sums["ch_overflow"] > 0:
		m.status = "cache_limit"
	case sums["ch_rejected"] > 0:
		m.status = "write_rejected"
	case c.refresh == 0 && c.name != "K7":
		for _, e := range []string{"ch_", "vm_"} {
			if sums[e+"full"]+sums[e+"partial"]+sums[e+"miss"] == 0 {
				return nil, fmt.Errorf("%s cache not exercised in %s", e, c.name)
			}
			if c.name[0] == 'H' && sums[e+"full"] != len(on) {
				m.status = "not_full"
			}
		}
	}
	v := on[0]
	result := row{
		"status": m.status, "requests": len(on), "output_series": v["series"],
		"points": v["points"], "promql": v["query"], "step": v["step"],
		"span": v["end"].(int) - v["start"].(int),
	}
	for k, n := range sums {
		result[k] = n
	}
	return result, nil
}
