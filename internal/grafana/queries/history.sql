{{define "comparability"}}
SELECT a.run AS A, b.run AS B,
        if({{.LoadMatch}}, 'matched', 'blocked') AS replay, if({{.QueryMatch}}, 'matched', 'blocked') AS queries,
        multiIf(a.run=b.run, 'Choose two runs', a.dataset_id='' OR b.dataset_id='', 'Missing dataset SHA',
        a.dataset_id!=b.dataset_id, 'Dataset changed', 'Same payload') AS dataset,
        if(a.environment!='' AND a.environment=b.environment, 'same description', 'verify environment') AS hardware
        {{.Pair}}
{{end}}

{{define "settings"}}
SELECT if(run=${baseline:sqlstring}, 'A', 'B') AS side, timed, failed, semantic_diff, label_diff, precision_diff, invalid_input, max_bytes AS threshold_bytes, ch_version AS CH, vm_version AS VM, reference_version AS Prometheus, profile, window_phase, mode, series, samples_per_series AS points_per_series,
    step_ms, batch_series * batch_points AS batch, workers, rate_limit, iters, timeout_ms, adaptive, max_bytes, unchecked, legacy, environment
        FROM {{.Runs}} WHERE run IN (${baseline:sqlstring},${candidate:sqlstring}) ORDER BY run!=${baseline:sqlstring}
{{end}}

{{define "throughput"}}
SELECT engine, a.samples_per_second AS A_sps,
        b.samples_per_second AS B_sps, round(100 * (b.samples_per_second / nullIf(a.samples_per_second, 0) - 1), 2) AS throughput_pct,
        a.p95_ms AS A_p95_ms, b.p95_ms AS B_p95_ms, round(100 * (b.p95_ms / nullIf(a.p95_ms, 0) - 1), 2) AS p95_pct,
        round(100 * (b.p99_ms / nullIf(a.p99_ms, 0) - 1), 2) AS p99_pct, round(100 * (b.tail_probe_seconds / nullIf(a.tail_probe_seconds, 0) - 1), 2) AS visibility_pct
        FROM (SELECT * FROM {{.Ingest}} WHERE run=${baseline:sqlstring} ) AS a
            INNER JOIN (SELECT * FROM {{.Ingest}} WHERE run=${candidate:sqlstring} ) AS b USING (engine)
            WHERE (SELECT {{.LoadMatch}} {{.Pair}}) ORDER BY engine
{{end}}

{{define "compaction"}}
SELECT target, a.new_parts AS A_parts, b.new_parts AS B_parts,
        a.merge_bytes AS A_merge_bytes, b.merge_bytes AS B_merge_bytes, a.wa AS A_WA, b.wa AS B_WA,
        round(100 * (b.wa / nullIf(a.wa, 0) - 1), 2) AS `Change %` FROM (SELECT * FROM {{.Parts}} WHERE run=${baseline:sqlstring} ) AS a
            INNER JOIN (SELECT * FROM {{.Parts}} WHERE run=${candidate:sqlstring} ) AS b USING (target)
            WHERE (SELECT {{.LoadMatch}} {{.Pair}}) ORDER BY target
{{end}}

{{define "writeResources"}}
SELECT engine, source,
        a.cpu_per_million AS A_cpu_s_per_M, b.cpu_per_million AS B_cpu_s_per_M,
        round(100 * (b.cpu_per_million / nullIf(a.cpu_per_million, 0) - 1), 2) AS `Change %`, round(100 * (b.rss_peak_bytes / nullIf(a.rss_peak_bytes, 0) - 1), 2) AS RSS_pct,
        round(100 * (b.mem_peak / nullIf(a.mem_peak, 0) - 1), 2) AS working_set_pct FROM (SELECT * FROM {{.Resources}} WHERE run=${baseline:sqlstring} AND phase='insert') AS a
            INNER JOIN (SELECT * FROM {{.Resources}} WHERE run=${candidate:sqlstring} AND phase='insert') AS b USING (engine, phase, source)
            WHERE (SELECT {{.LoadMatch}} {{.Pair}})
{{end}}

{{define "sharedQueries"}}
SELECT scenario, family, count() AS pairs,
        quantileExactInclusive(0.5)(a.ch_ms) AS A_CH_ms, quantileExactInclusive(0.5)(b.ch_ms) AS B_CH_ms,
        quantileExactInclusive(0.5)(round(100 * (b.ch_ms / nullIf(a.ch_ms, 0) - 1), 2)) AS CH_median_change_pct,
        quantileExactInclusive(0.5)(a.vm_ms) AS A_VM_ms, quantileExactInclusive(0.5)(b.vm_ms) AS B_VM_ms,
        quantileExactInclusive(0.5)(round(100 * (b.vm_ms / nullIf(a.vm_ms, 0) - 1), 2)) AS VM_median_change_pct FROM (SELECT * FROM {{.Cells}} WHERE run=${baseline:sqlstring} AND {{.Valid}}) AS a
            INNER JOIN (SELECT * FROM {{.Cells}} WHERE run=${candidate:sqlstring} AND {{.Valid}}) AS b USING (scenario, family, func, step, window)
            WHERE (SELECT {{.QueryMatch}} {{.Pair}}) GROUP BY scenario, family ORDER BY scenario, family
{{end}}

{{define "changes"}}
SELECT scenario, family, func, step, window,
        a.ch_ms AS A_CH_ms, b.ch_ms AS B_CH_ms, round(100 * (b.ch_ms / nullIf(a.ch_ms, 0) - 1), 2) AS `Change %`,
        a.vm_ms AS A_VM_ms, b.vm_ms AS B_VM_ms, round(100 * (b.vm_ms / nullIf(a.vm_ms, 0) - 1), 2) AS VM_pct,
        a.read_amp AS A_read_amp, b.read_amp AS B_read_amp FROM (SELECT * FROM {{.Cells}} WHERE run=${baseline:sqlstring} AND {{.Valid}}) AS a
            INNER JOIN (SELECT * FROM {{.Cells}} WHERE run=${candidate:sqlstring} AND {{.Valid}}) AS b USING (scenario, family, func, step, window)
            WHERE (SELECT {{.QueryMatch}} {{.Pair}}) ORDER BY `Change %` DESC
{{end}}

{{define "archive"}}
SELECT run, ch_version, vm_version,
        total_samples, mode, reference_version, profile, passed, semantic_diff, label_diff, precision_diff, invalid_input, failed, unchecked, legacy, timed FROM {{.Runs}} ORDER BY run DESC
{{end}}
