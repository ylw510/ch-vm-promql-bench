{{define "asyncSettings"}}
SELECT timeout_ms, adaptive, max_bytes,
        batch_series, batch_points, workers, flushes, avg_samples, observation_seconds FROM {{.Runs}} WHERE {{.Filter}}
{{end}}

{{define "amplification"}}
SELECT target, wa_at_ack, wa,
        round(wa - wa_at_ack, 4) AS post_ack_wa, merge_bytes_at_ack, merge_bytes,
        post_ack_merge_seconds FROM {{.Parts}} WHERE {{.Filter}} ORDER BY target!='all', target
{{end}}

{{define "compaction"}}
SELECT target, new_parts, new_bytes, avg_part_bytes,
        merges, active_parts, active_bytes, errors FROM {{.Parts}} WHERE {{.Filter}} ORDER BY target!='all', target
{{end}}

{{define "replay"}}
SELECT engine, connections, requests, samples,
        wire_payload_bytes, payload_bytes_per_second, client_cpu_seconds, failed, retries
        FROM {{.Ingest}} WHERE {{.Filter}} ORDER BY engine
{{end}}

{{define "archive"}}
SELECT run, timeout_ms, max_bytes, flushes,
        new_parts, merges, wa_at_ack, wa, post_ack_merge_seconds FROM {{.Parts}} INNER JOIN {{.Runs}} USING (run)
        WHERE target='all' ORDER BY run DESC
{{end}}
