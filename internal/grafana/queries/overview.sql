{{define "chThroughput"}}
SELECT samples_per_second FROM {{.Ingest}} WHERE {{.Filter}} AND engine='clickhouse'
{{end}}

{{define "vmThroughput"}}
SELECT samples_per_second FROM {{.Ingest}} WHERE {{.Filter}} AND engine='victoriametrics'
{{end}}

{{define "writeAmplification"}}
SELECT wa FROM {{.Parts}} WHERE {{.Filter}} AND target='all'
{{end}}

{{define "validated"}}
SELECT timed FROM {{.Runs}} WHERE {{.Filter}}
{{end}}

{{define "failed"}}
SELECT failed FROM {{.Runs}} WHERE {{.Filter}}
{{end}}

{{define "readAmplification"}}
SELECT quantileExactInclusiveOrNull(0.5)(read_amp) FROM {{.Cells}} WHERE {{.Filter}} AND {{.Valid}} AND scenario='single'
{{end}}

{{define "configuration"}}
SELECT ch_version AS CH, vm_version AS VM, reference_version AS Prometheus, profile, window_phase, mode, series, samples_per_series AS points_per_series,
    step_ms, batch_series * batch_points AS batch, workers, rate_limit, iters, timeout_ms, adaptive, max_bytes FROM {{.Runs}} WHERE {{.Filter}}
{{end}}

{{define "writeSummary"}}
SELECT engine, samples, requests,
        samples_per_second, seconds, p50_ms, p95_ms, p99_ms, tail_probe_seconds, failed, retries
        FROM {{.Ingest}} WHERE {{.Filter}} ORDER BY engine
{{end}}

{{define "pairedMedians"}}
SELECT scenario, count() AS cells,
        countIf(status='passed') AS passed, countIf(status='failed') AS failed,
        countIf(status='semantic_diff') AS semantic_diff, countIf(status='label_diff') AS label_diff,
        countIf(status='precision_diff') AS precision_diff, countIf(status='invalid_input') AS invalid_input,
        countIf(status IN ('unchecked','legacy')) AS unverified, countIf({{.Valid}}) AS timed,
        quantileExactInclusiveIfOrNull(0.5)(ch_ms, {{.Valid}}) AS CH_ms, quantileExactInclusiveIfOrNull(0.5)(vm_ms, {{.Valid}}) AS VM_ms,
        quantileExactInclusiveOrNull(0.5)(ratio) AS `CH / VM`, countIf(ratio <= 1) AS CH_wins, countIf(ratio > 1) AS VM_wins
        FROM {{.Cells}} WHERE {{.Filter}} GROUP BY scenario ORDER BY scenario
{{end}}

{{define "resourceCosts"}}
SELECT phase, engine, source,
        cpu_seconds, cpu_per_million, avg_cores, rss_peak_bytes, cpu_peak, mem_peak AS working_set_peak_bytes,
        observations FROM {{.Resources}} WHERE {{.Filter}} ORDER BY phase, engine
{{end}}

{{define "provenance"}}
SELECT started, dataset_id, timing, environment FROM {{.Runs}} WHERE {{.Filter}}
{{end}}
