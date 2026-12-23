{{define "passed"}}
SELECT countIf(status='passed') FROM {{.Cells}} WHERE {{.Filter}}
{{end}}

{{define "semanticDiff"}}
SELECT countIf(status='semantic_diff') FROM {{.Cells}} WHERE {{.Filter}}
{{end}}

{{define "labelDiff"}}
SELECT countIf(status='label_diff') FROM {{.Cells}} WHERE {{.Filter}}
{{end}}

{{define "precisionDiff"}}
SELECT countIf(status='precision_diff') FROM {{.Cells}} WHERE {{.Filter}}
{{end}}

{{define "invalidInput"}}
SELECT countIf(status='invalid_input') FROM {{.Cells}} WHERE {{.Filter}}
{{end}}

{{define "unexplained"}}
SELECT countIf(status='failed') FROM {{.Cells}} WHERE {{.Filter}}
{{end}}

{{define "reference"}}
SELECT reference_version AS Prometheus,
        verification, input_kind AS input, ch_ref AS CH, vm_ref AS VM, count() AS cells, sumOrNull(points) AS points_checked,
        sumOrNull(ch_bad) AS CH_value_diffs, sumOrNull(vm_bad) AS VM_value_diffs
        FROM {{.Cells}} WHERE {{.Filter}} GROUP BY reference_version, verification, input_kind, ch_ref, vm_ref ORDER BY verification, input, CH, VM
{{end}}

{{define "differences"}}
SELECT status, func, step, window, input_kind AS input,
        ch_ref AS CH_ref, vm_ref AS VM_ref, value_bad AS diffs, points, ch_ms, vm_ms, error
        FROM {{.Cells}} WHERE {{.Filter}} AND status NOT IN ('passed','unchecked','legacy')
        ORDER BY status!='failed', status, func, step, window
{{end}}

{{define "windowCoverage"}}
SELECT func, step, window, status,
        early_points, early_bad, full_points, full_bad,
        round(100 * early_bad / nullIf(early_points,0),3) AS early_diff_pct,
        round(100 * full_bad / nullIf(full_points,0),3) AS full_diff_pct
        FROM {{.Cells}} WHERE {{.Filter}} AND window>0 AND scenario!='full_scan' AND points IS NOT NULL
        ORDER BY full_bad DESC, early_bad DESC, func, step, window
{{end}}

{{define "families"}}
SELECT family, count() AS cells,
        countIf({{.Valid}}) AS timed, countIf(status='failed') AS failed,
        quantileExactInclusiveIfOrNull(0.5)(ch_ms, {{.Valid}}) AS CH_ms, quantileExactInclusiveIfOrNull(0.5)(vm_ms, {{.Valid}}) AS VM_ms,
        quantileExactInclusiveOrNull(0.5)(ratio) AS `CH / VM` FROM {{.Cells}} WHERE {{.Filter}} GROUP BY family ORDER BY family
{{end}}

{{define "correctness"}}
SELECT scenario, status, reason, count() AS cells,
        countIf(ratio IS NOT NULL) AS timed FROM {{.Cells}} WHERE {{.Filter}} GROUP BY scenario, status, reason
        ORDER BY scenario, status, reason
{{end}}

{{define "latencyGrid"}}
SELECT
        concat(func, ' · ', toString(toUInt64(step)), 's',
            if(window=0, ' instant', concat(' / ', toString(toUInt64(window)), 's'))) AS grid,
        ch_ms AS CH, vm_ms AS VM FROM {{.Cells}} WHERE {{.Filter}} AND {{.Valid}}
        ORDER BY ratio DESC, grid LIMIT 20
{{end}}

{{define "latencies"}}
SELECT family, scenario, func, step, window,
        status, ch_ms, vm_ms, ratio AS `CH / VM`, verification, ch_promql, vm_promql FROM {{.Cells}} WHERE {{.Filter}}
        ORDER BY scenario, ratio DESC NULLS LAST, func, step, window
{{end}}

{{define "readAmplification"}}
SELECT scenario, func, step, window,
        logical_samples, read_rows, read_amp, read_bytes, selected_marks, selected_parts, log_count, expected_logs
        FROM {{.Cells}} WHERE {{.Filter}} AND log_count > 0 ORDER BY read_amp DESC, func, step, window
{{end}}

{{define "diagnostics"}}
SELECT scenario, func, step, window,
        query_duration_ms AS CH_server_ms, vm_execution_ms AS VM_server_ms, cpu_us, memory_usage,
        compressed_bytes, os_read_bytes, file_opens FROM {{.Cells}} WHERE {{.Filter}} AND log_count > 0
        ORDER BY cpu_us DESC, func, step, window
{{end}}
