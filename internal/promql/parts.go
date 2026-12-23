package promql

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"strings"
	"time"

	"ch-vm-promql-bench/internal/dataset"
)

func (o options) sql(sql string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, o.client, "--query", sql)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	return strings.TrimSpace(string(out)), err
}

func (o options) rows(sql string) ([]record, error) {
	text, err := o.sql(sql + " SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow")
	if err != nil {
		return nil, err
	}
	var rows []record
	dec := json.NewDecoder(strings.NewReader(text))
	for {
		var row record
		if err := dec.Decode(&row); err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

type partScope struct {
	filter   string
	settings map[string]string
}

func (o options) startParts() (partScope, error) {
	var scope partScope
	uuid, err := o.sql("SELECT toString(uuid) FROM system.tables WHERE database='default' AND name='prometheus' AND engine='TimeSeries'")
	if err != nil {
		return scope, err
	}
	if uuid == "" {
		return scope, fmt.Errorf("missing default.prometheus TimeSeries table")
	}
	scope.filter = fmt.Sprintf("database='default' AND endsWith(table, '.%s') AND startsWith(table, '.inner_id.')", uuid)
	rows, err := o.rows(`SELECT name,value FROM system.settings WHERE name IN
 ('async_insert','async_insert_busy_timeout_max_ms','async_insert_max_data_size',
 'async_insert_use_adaptive_busy_timeout','max_threads')`)
	if err != nil {
		return scope, err
	}
	scope.settings = map[string]string{}
	for _, r := range rows {
		scope.settings[fmt.Sprint(r["name"])] = fmt.Sprint(r["value"])
	}
	_, err = o.sql("SYSTEM FLUSH LOGS")
	return scope, err
}

// Acknowledge the client separately from background merges.
func (o options) finishParts(scope partScope, run *dataset.Stats) (record, error) {
	begin := time.Now()
	changed := begin
	previous := ""
	for {
		snapshot, err := o.sql(fmt.Sprintf(`SELECT count(),sum(bytes_on_disk),groupBitXor(cityHash64(name,table)),
 (SELECT count() FROM system.merges WHERE %[1]s)
 FROM system.parts WHERE active AND %[1]s`, scope.filter))
		if err != nil {
			return nil, err
		}
		fields := strings.Fields(snapshot)
		if len(fields) != 4 {
			return nil, fmt.Errorf("invalid parts snapshot %q", snapshot)
		}
		if snapshot != previous || fields[3] != "0" {
			changed = time.Now()
			previous = snapshot
		}
		if time.Since(changed) >= 8*time.Second {
			break
		}
		if time.Since(begin) > 120*time.Second {
			return nil, fmt.Errorf("TimeSeries parts did not stabilize")
		}
		time.Sleep(500 * time.Millisecond)
	}
	observation := time.Since(begin).Seconds()
	if _, err := o.sql("SYSTEM FLUSH LOGS"); err != nil {
		return nil, err
	}
	since, ack := run.StartUS, run.AckUS
	events, err := o.rows(fmt.Sprintf(`SELECT splitByChar('.',table)[3] AS target,
 countIf(event_type='NewPart') AS new_parts, sumIf(size_in_bytes,event_type='NewPart') AS new_bytes,
 countIf(event_type='MergeParts') AS merges, sumIf(size_in_bytes,event_type='MergeParts') AS merge_bytes,
 sumIf(size_in_bytes,event_type='MergeParts' AND toUnixTimestamp64Micro(event_time_microseconds)<=%d) AS merge_bytes_at_ack,
 maxIf(toUnixTimestamp64Micro(event_time_microseconds),event_type='MergeParts') AS last_merge_us,
 countIf(error!=0) AS errors FROM system.part_log WHERE %s AND toUnixTimestamp64Micro(event_time_microseconds)>=%d
 AND event_type IN ('NewPart','MergeParts') GROUP BY target`, ack, scope.filter, since))
	if err != nil {
		return nil, err
	}
	active, err := o.rows(fmt.Sprintf(`SELECT splitByChar('.',table)[3] AS target, count() AS active_parts,
 sum(bytes_on_disk) AS active_bytes FROM system.parts WHERE active AND %s GROUP BY target`, scope.filter))
	if err != nil {
		return nil, err
	}
	tables, err := partTotals(append(events, active...), ack)
	if err != nil {
		return nil, err
	}
	flushes, err := o.rows(fmt.Sprintf(`SELECT uniqExactIf(flush_query_id,status='Ok') AS flushes,
 count() AS requests,countIf(status!='Ok') AS errors FROM system.asynchronous_insert_log
 WHERE database='default' AND table='prometheus' AND toUnixTimestamp64Micro(event_time_microseconds)>=%d`, since))
	if err != nil {
		return nil, err
	}
	if len(flushes) != 1 || number(flushes[0], "errors") != 0 || scope.settings["async_insert"] == "1" && number(flushes[0], "requests") != float64(run.Requests) {
		return nil, fmt.Errorf("unexpected async log coverage: %v, expected %v", flushes, run.Requests)
	}
	flush := flushes[0]
	flush["avg_samples"] = nil
	if n := number(flush, "flushes"); n > 0 {
		flush["avg_samples"] = float64(run.Samples) / n
	}
	return record{"tables": tables, "async_insert": flush, "observation_seconds": observation, "settings": scope.settings}, nil
}

// Numeric columns in JSONEachRow are unquoted. Missing event columns count as zero for inactive targets.
func number(r record, k string) float64 { v, _ := r[k].(float64); return v }

func partTotals(rows []record, ack int64) (map[string]record, error) {
	tables := map[string]record{}
	all := record{}
	for _, r := range rows {
		if number(r, "errors") != 0 {
			return nil, fmt.Errorf("failed part log events: %v", r)
		}
		name := fmt.Sprint(r["target"])
		if tables[name] == nil {
			tables[name] = record{}
		}
		for k, v := range r {
			if k != "target" {
				tables[name][k] = v
			}
		}
	}
	for _, r := range tables {
		for _, k := range []string{"new_parts", "new_bytes", "merges", "merge_bytes", "merge_bytes_at_ack", "active_parts", "active_bytes"} {
			all[k] = number(all, k) + number(r, k)
		}
		all["last_merge_us"] = math.Max(number(all, "last_merge_us"), number(r, "last_merge_us"))
	}
	if number(all, "new_parts") == 0 {
		return nil, fmt.Errorf("no NewPart events for the benchmark table")
	}
	tables["all"] = all
	for _, r := range tables {
		r["post_ack_merge_seconds"] = math.Max(0, number(r, "last_merge_us")-float64(ack)) / 1e6
		delete(r, "last_merge_us")
		r["wa"], r["wa_at_ack"], r["avg_part_bytes"] = nil, nil, nil
		n := number(r, "new_bytes")
		if n > 0 {
			r["wa"] = 1 + number(r, "merge_bytes")/n
			r["wa_at_ack"] = 1 + number(r, "merge_bytes_at_ack")/n
		}
		if count := number(r, "new_parts"); count > 0 {
			r["avg_part_bytes"] = n / count
		}
	}
	return tables, nil
}

func (o options) queryDiagnostics(prefix string, cells []record) error {
	if _, err := o.sql("SYSTEM FLUSH LOGS"); err != nil {
		return err
	}
	rows, err := o.rows(fmt.Sprintf(`SELECT query_id, query_duration_ms, read_rows, read_bytes,
 ProfileEvents['SelectedMarks'] AS selected_marks, ProfileEvents['SelectedParts'] AS selected_parts,
 ProfileEvents['ReadCompressedBytes'] AS compressed_bytes, ProfileEvents['OSReadBytes'] AS os_read_bytes,
 ProfileEvents['FileOpen'] AS file_opens, memory_usage,
 ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu_us
 FROM system.query_log WHERE type='QueryFinish' AND startsWith(query_id,'%s')`, prefix))
	if err != nil {
		return err
	}
	byID := map[string]record{}
	for _, r := range rows {
		byID[fmt.Sprint(r["query_id"])] = r
	}
	for _, cell := range cells {
		if ids, ok := cell["ch_query_ids"].([]any); ok {
			log := make([]record, len(ids))
			for i, id := range ids {
				log[i] = byID[id.(string)]
			}
			cell["ch_query_log"] = log
		}
	}
	return nil
}
