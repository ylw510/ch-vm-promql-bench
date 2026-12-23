{{define "compared"}}
SELECT count() FROM {{.Rollup}} WHERE {{.Filter}} AND status='passed'
{{end}}

{{define "chFaster"}}
SELECT countIf(ch_on<vm_on) FROM {{.Rollup}} WHERE {{.Filter}} AND status='passed'
{{end}}

{{define "vmFaster"}}
SELECT countIf(vm_on<ch_on) FROM {{.Rollup}} WHERE {{.Filter}} AND status='passed'
{{end}}

{{define "chGain"}}
SELECT quantileExactInclusiveOrNull(0.5)(ch_off/ch_on) FROM {{.Rollup}} WHERE {{.Filter}} AND status='passed'
{{end}}

{{define "vmGain"}}
SELECT quantileExactInclusiveOrNull(0.5)(vm_off/vm_on) FROM {{.Rollup}} WHERE {{.Filter}} AND status='passed'
{{end}}

{{define "unranked"}}
SELECT countIf(NOT (status='passed')) FROM {{.Rollup}} WHERE {{.Filter}}
{{end}}

{{define "coverage"}}
SELECT profile AS scale,
        toUInt64(max(samples)) AS base_samples, uniqExact(splitByChar('.',case_id)[1]) AS cases,
        countIf(startsWith(case_id,'C')) AS C, countIf(startsWith(case_id,'H')) AS H, countIf(startsWith(case_id,'S')) AS S, countIf(startsWith(case_id,'Z')) AS Z, countIf(startsWith(case_id,'K')) AS K, countIf(startsWith(case_id,'E')) AS E, countIf(startsWith(case_id,'R')) AS R, countIf(startsWith(case_id,'P')) AS P, count() AS workloads, countIf(status='passed') AS ranked
        FROM {{.Rollup}} WHERE {{.Filter}} GROUP BY profile ORDER BY profile
{{end}}

{{define "latency"}}
SELECT
        concat(rightPadUTF8({{.Key}},14,' '),' · PromQL ',promql,
            if(case_id='P5' AND workers>1,concat('  (+',toString(toUInt32(workers)-1),' variants)'),'')) AS workload,
        ch_on AS `CH on`, ch_off AS `CH off`, vm_on AS `VM on`, vm_off AS `VM off`
        FROM {{.Rollup}} WHERE {{.Filter}} AND status='passed' ORDER BY greatest(ch_on, vm_on) DESC, {{.Order}} LIMIT 12
{{end}}

{{define "cacheTimings"}}
SELECT {{.Key}} AS workload, promql AS PromQL, toUInt32(inputs) AS inputs,
        round(ch_on,3) AS `CH on`, round(ch_off,3) AS `CH off`, round(vm_on,3) AS `VM on`, round(vm_off,3) AS `VM off`,
        if(status='passed',round(ch_on/vm_on,2),NULL) AS `CH / VM`,
        if(status='passed',round(ch_off/ch_on,2),NULL) AS `CH gain`,
        if(status='passed',round(vm_off/vm_on,2),NULL) AS `VM gain`, {{.Validation}} AS validation, requests AS n
        FROM {{.Rollup}} WHERE {{.Filter}} ORDER BY {{.Order}}
{{end}}

{{define "promql"}}
SELECT {{.Key}} AS workload, promql AS PromQL,
        min(seq) AS first_request, count() AS requests_per_arm
        FROM {{.Queries}} WHERE (run,profile,case_id,workers) IN (
            SELECT run,profile,case_id,toUInt32(workers) FROM {{.Rollup}} WHERE {{.Filter}})
        GROUP BY profile,case_id,workers,promql ORDER BY {{.Order}}, first_request
{{end}}

{{define "categories"}}
SELECT profile AS scale, family AS category,
        count() AS compared, countIf(ch_on < vm_on) AS CH_faster, countIf(vm_on < ch_on) AS VM_faster,
        round(quantileExactInclusive(0.5)(ch_off/ch_on),2) AS `CH gain`,
        round(quantileExactInclusive(0.5)(vm_off/vm_on),2) AS `VM gain`,
        round(quantileExactInclusive(0.5)(ch_on/vm_on),2) AS `CH / VM`
        FROM {{.Rollup}} WHERE {{.Filter}} AND status='passed' GROUP BY profile, family ORDER BY profile, min({{.FamilyOrder}})
{{end}}

{{define "requests"}}
SELECT
        concat(rightPadUTF8(concat(profile,' · ',case_id,' #',toString(seq)),20,' '),' · PromQL ',promql) AS workload,
        maxIf(ms,engine='ch') AS `CH on`, maxIf(ms,engine='vm') AS `VM on`
        FROM {{.Traces}} AS t
        INNER JOIN {{.Queries}} AS q USING (run,profile,case_id,workers,seq)
        WHERE (run,profile,case_id,workers) IN (
            SELECT run,profile,case_id,toUInt32(workers) FROM {{.Rollup}} WHERE {{.Filter}}
            ORDER BY case_id!='S1.rate', requests DESC, {{.Order}} LIMIT 1)
        GROUP BY profile,case_id,seq,promql ORDER BY seq LIMIT 1024
{{end}}

{{define "lookups"}}
SELECT {{.Key}} AS workload,
        ch_full AS CH_full, ch_partial AS CH_partial, ch_miss AS CH_miss, ch_bypass AS CH_bypass,
        vm_full AS VM_full, vm_partial AS VM_partial, vm_miss AS VM_miss, ch_prefetch AS CH_prefetch,
        ch_read_points AS CH_reused, ch_written_points AS CH_written, ch_coalesced AS CH_coalesced
        FROM {{.Rollup}} WHERE {{.Filter}} ORDER BY {{.Order}}
{{end}}

{{define "tails"}}
SELECT {{.Key}} AS workload, requests AS n,
        round(ch_on_mean,2) AS CH_mean_ms, round(vm_on_mean,2) AS VM_mean_ms,
        round(ch_on_p95,2) AS CH_on_P95, round(vm_on_p95,2) AS VM_on_P95,
        round(ch_off_p95,2) AS CH_off_P95, round(vm_off_p95,2) AS VM_off_P95,
        round(ch_on_qps,1) AS CH_on_QPS, round(vm_on_qps,1) AS VM_on_QPS,
        round(ch_off_qps,1) AS CH_off_QPS, round(vm_off_qps,1) AS VM_off_QPS
        FROM {{.Rollup}} WHERE {{.Filter}} ORDER BY {{.Order}}
{{end}}

{{define "validation"}}
SELECT {{.Key}} AS workload, {{.Validation}} AS validation,
        promql, inputs, output_series, points, span AS range_s, step AS step_s, interval AS scrape_s,
        ch_overflow, ch_rejected, vm_oversize, ch_read_rows, ch_cpu_us
        FROM {{.Rollup}} WHERE {{.Filter}} ORDER BY {{.Order}}
{{end}}

{{define "identity"}}
SELECT DISTINCT profile, samples AS base_samples, rounds, threads, read_ahead,
        ch_version, substring(ch_sha,1,16) AS CH_SHA256, vm_version, substring(vm_sha,1,16) AS VM_SHA256
        FROM {{.Rollup}} WHERE {{.Filter}} ORDER BY profile
{{end}}
