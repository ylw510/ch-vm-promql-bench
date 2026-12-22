"""Historical dashboards use the exporter's typed, read-only snapshots."""
DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}


def source(name):
    return f"file('bench/{name}.jsonl', JSONCompactEachRowWithNamesAndTypes)"


RUNS, INGEST, PARTS, RES, CELLS = map(source, ("runs", "ingest", "parts", "resources", "cells"))
RUN = "${run:sqlstring}"
A, B = "${baseline:sqlstring}", "${candidate:sqlstring}"
FILTER = "run = " + RUN
FAMILY = "(${family:sqlstring} = 'All' OR family = ${family:sqlstring})"
STATUS = "(${status:sqlstring} = 'All' OR status = ${status:sqlstring})"
FUNC = "(${func:sqlstring} = 'All' OR func = ${func:sqlstring})"
VALID = "status = 'passed' AND ratio IS NOT NULL"
CONFIG = """ch_version AS CH, vm_version AS VM, reference_version AS Prometheus, profile, window_phase, mode, series, samples_per_series AS points_per_series,
    step_ms, batch_series * batch_points AS batch, workers, rate_limit, iters, timeout_ms, adaptive, max_bytes"""
NOTE = "Only paired, timed, validated cells enter ratios. A blank means no measurement. Full scans are grouped separately."


def variable(name, query):
    return dict(name=name, label=name.title(), type="query", datasource=DS, query=query, definition=query,
                refresh=1, sort=0, multi=False, includeAll=False, current={}, options=[])


def run_var(name="run"):
    order = f"run = (SELECT max(run) FROM {RUNS}), " if name == "baseline" else ""
    return variable(name, f"""SELECT run FROM (SELECT run FROM {RUNS}
        UNION ALL SELECT 'No recorded runs' AS run WHERE NOT EXISTS (SELECT 1 FROM {RUNS}))
        ORDER BY {order}run DESC""")


def colors(name, steps):
    return {"matcher": {"id": "byName", "options": name}, "properties": [
        {"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}},
        {"id": "color", "value": {"mode": "thresholds"}},
        {"id": "thresholds", "value": {"mode": "absolute", "steps": [
            {"value": v, "color": c} for v, c in steps]}}]}


RATIO = colors("CH / VM", [(None, "green"), (0.8, "blue"), (1.2, "orange"), (2, "red")])
DELTA = colors("Change %", [(None, "green"), (-5, "blue"), (5, "orange"), (20, "red")])
FAIL = colors("failed", [(None, "green"), (1, "red")])


class Layout:
    def __init__(self):
        self.panels = []
        self.y = 0

    def panel(self, title, sql, h=7, desc="", overrides=(), kind="table", x=0, w=24, unit="none"):
        target = dict(datasource=DS, refId="A", rawSql=sql.strip(), format=1, queryType="table",
                      editorType="sql", rawQuery=True)
        defaults = dict(unit=unit, noValue="—", custom={"align": "auto", "minWidth": 85})
        overrides = list(overrides)
        if kind == "table":
            for regex, prop, value in (
                ("^(run|A|B)$", "custom.width", 264),
                ("^(func|engine|scenario|status|reason|target)$", "custom.width", 164),
                ("^(ch_promql|vm_promql|error|environment|dataset_id|timing)$", "custom.width", 390),
                ("(_bytes|^memory_usage|^max_bytes)$", "unit", "bytes"),
                ("_pct$|^Change %$", "unit", "percent"),
            ):
                overrides.append(dict(matcher=dict(id="byRegexp", options=regex),
                                      properties=[dict(id=prop, value=value)]))
        opts = dict(showHeader=True, cellHeight="sm", footer={"show": False})
        if kind == "stat":
            defaults.update(color={"mode": "fixed", "fixedColor": "blue"}, decimals=0 if unit=="none" else 2)
            opts = dict(graphMode="none", colorMode="value", textMode="value",
                        reduceOptions={"calcs": ["lastNotNull"], "values": False})
            color = {"PASS": "green", "SEMANTIC_DIFF": "blue", "LABEL_DIFF": "light-blue",
                     "PRECISION_DIFF": "yellow", "INVALID_INPUT": "orange"}.get(title)
            if color:
                defaults["color"]["fixedColor"] = color
            if title in ("Failed", "UNEXPLAINED"):
                defaults.update(color={"mode": "thresholds"}, thresholds=FAIL["properties"][-1]["value"])
        self.panels.append(dict(id=len(self.panels) + 1, title=title, description=desc, type=kind,
                                datasource=DS, targets=[target], options=opts,
                                gridPos=dict(x=x, y=self.y, h=h, w=w),
                                fieldConfig=dict(defaults=defaults, overrides=list(overrides))))
        if x + w == 24:
            self.y += h

    def cards(self, entries):
        w = 24 // len(entries)
        for i, (title, sql, unit) in enumerate(entries):
            self.panel(title, sql, h=4, kind="stat", x=i*w, w=w, unit=unit)


def overview():
    page = Layout()
    page.cards([
        ("CH · samples/s", f"SELECT samples_per_second FROM {INGEST} WHERE {FILTER} AND engine='clickhouse'", "short"),
        ("VM · samples/s", f"SELECT samples_per_second FROM {INGEST} WHERE {FILTER} AND engine='victoriametrics'", "short"),
        ("CH · write amplification", f"SELECT wa FROM {PARTS} WHERE {FILTER} AND target='all'", "suffix:×"),
        ("Validated + timed", f"SELECT timed FROM {RUNS} WHERE {FILTER}", "none"),
        ("Failed", f"SELECT failed FROM {RUNS} WHERE {FILTER}", "none"),
        ("CH · read amplification", f"SELECT quantileExactInclusiveOrNull(0.5)(read_amp) FROM {CELLS} WHERE {FILTER} AND {VALID} AND scenario='single'", "suffix:×"),
    ])
    page.panel("Run configuration · samples per request",
               f"SELECT {CONFIG} FROM {RUNS} WHERE {FILTER}", 4)
    page.panel("Write · client ACK and tail visibility", f"""SELECT engine, samples, requests,
        samples_per_second, seconds, p50_ms, p95_ms, p99_ms, tail_probe_seconds, failed, retries
        FROM {INGEST} WHERE {FILTER} ORDER BY engine""", 5,
               "Throughput ends at the last HTTP ACK. The visibility probe is separate from durability.", [FAIL])
    page.panel("Query · paired medians by scope", f"""SELECT scenario, count() AS cells,
        countIf(status='passed') AS passed, countIf(status='failed') AS failed,
        countIf(status='semantic_diff') AS semantic_diff, countIf(status='label_diff') AS label_diff,
        countIf(status='precision_diff') AS precision_diff, countIf(status='invalid_input') AS invalid_input,
        countIf(status IN ('unchecked','legacy')) AS unverified, countIf({VALID}) AS timed,
        quantileExactInclusiveIfOrNull(0.5)(ch_ms, {VALID}) AS CH_ms, quantileExactInclusiveIfOrNull(0.5)(vm_ms, {VALID}) AS VM_ms,
        quantileExactInclusiveOrNull(0.5)(ratio) AS `CH / VM`, countIf(ratio <= 1) AS CH_wins, countIf(ratio > 1) AS VM_wins
        FROM {CELLS} WHERE {FILTER} GROUP BY scenario ORDER BY scenario""", 6, NOTE, [FAIL, RATIO])
    page.panel("Resource cost · server CPU seconds per million samples", f"""SELECT phase, engine, source,
        cpu_seconds, cpu_per_million, avg_cores, rss_peak_bytes, cpu_peak, mem_peak AS working_set_peak_bytes,
        observations FROM {RES} WHERE {FILTER} ORDER BY phase, engine""", 7,
               "Source identifies phase counters or earlier process samples. cAdvisor reports the container working set. Short phases can have no scrapes.")
    page.panel("Provenance", f"SELECT started, dataset_id, timing, environment FROM {RUNS} WHERE {FILTER}", 4)
    return page.panels, [run_var()]


def writes():
    page = Layout()
    page.panel("Async inserts · thresholds and actual flushes", f"""SELECT timeout_ms, adaptive, max_bytes,
        batch_series, batch_points, workers, flushes, avg_samples, observation_seconds FROM {RUNS} WHERE {FILTER}""", 4,
               "The timeout is an upper bound. Size, adaptive timing and concurrency also affect flushes.")
    page.panel("Write amplification · ACK vs end of observation", f"""SELECT target, wa_at_ack, wa,
        round(wa - wa_at_ack, 4) AS post_ack_wa, merge_bytes_at_ack, merge_bytes,
        post_ack_merge_seconds FROM {PARTS} WHERE {FILTER} ORDER BY target!='all', target""", 7,
               "WA = 1 + sum(MergeParts bytes) / sum(NewPart bytes). The total uses byte sums across inner tables. This excludes filesystem and WAL overhead.")
    page.panel("Part creation and compaction", f"""SELECT target, new_parts, new_bytes, avg_part_bytes,
        merges, active_parts, active_bytes, errors FROM {PARTS} WHERE {FILTER} ORDER BY target!='all', target""", 7)
    page.panel("Replay overhead · requests and payload", f"""SELECT engine, connections, requests, samples,
        wire_payload_bytes, payload_bytes_per_second, client_cpu_seconds, failed, retries
        FROM {INGEST} WHERE {FILTER} ORDER BY engine""", 5, overrides=[FAIL])
    page.panel("History · write amplification by run", f"""SELECT run, timeout_ms, max_bytes, flushes,
        new_parts, merges, wa_at_ack, wa, post_ack_merge_seconds FROM {PARTS} INNER JOIN {RUNS} USING (run)
        WHERE target='all' ORDER BY run DESC""", 8)
    return page.panels, [run_var()]


def latency():
    page = Layout()
    where = f"FROM {CELLS} WHERE {FILTER} AND {FAMILY} AND {FUNC} AND {STATUS}"
    categories = [("PASS", "passed"), ("SEMANTIC_DIFF", "semantic_diff"), ("LABEL_DIFF", "label_diff"),
                  ("PRECISION_DIFF", "precision_diff"), ("INVALID_INPUT", "invalid_input"), ("UNEXPLAINED", "failed")]
    page.cards([(label, f"SELECT countIf(status='{key}') {where}", "none") for label, key in categories])
    page.panel("Prometheus reference · independent checks", f"""SELECT reference_version AS Prometheus,
        verification, input_kind AS input, ch_ref AS CH, vm_ref AS VM, count() AS cells, sumOrNull(points) AS points_checked,
        sumOrNull(ch_bad) AS CH_value_diffs, sumOrNull(vm_bad) AS VM_value_diffs
        {where} GROUP BY reference_version, verification, input_kind, ch_ref, vm_ref ORDER BY verification, input, CH, VM""", 8,
        "Each cell counts one response grid. Rechecked cells were verified separately and never ranked. Reviewed indicates a later audit of archived results. Off means no Prometheus comparison.")
    page.panel("Differences · unranked HTTP timings", f"""SELECT status, func, step, window, input_kind AS input,
        ch_ref AS CH_ref, vm_ref AS VM_ref, value_bad AS diffs, points, ch_ms, vm_ms, error
        {where} AND status NOT IN ('passed','unchecked','legacy')
        ORDER BY status!='failed', status, func, step, window""", 9,
        "Label differences retain the numeric check. Semantic differences require a matching reference and an independently verified VM formula. Failed includes execution errors.")
    page.panel("Window coverage · partial vs complete", f"""SELECT func, step, window, status,
        early_points, early_bad, full_points, full_bad,
        round(100 * early_bad / nullIf(early_points,0),3) AS early_diff_pct,
        round(100 * full_bad / nullIf(full_points,0),3) AS full_diff_pct
        {where} AND window>0 AND scenario!='full_scan' AND points IS NOT NULL
        ORDER BY full_bad DESC, early_bad DESC, func, step, window""", 8,
        "Partial windows start before the first source sample. Counts cover pairwise numeric differences on the original grid, excluding pre-data warmup.")

    page.panel("Function families · validated HTTP timings", f"""SELECT family, count() AS cells,
        countIf({VALID}) AS timed, countIf(status='failed') AS failed,
        quantileExactInclusiveIfOrNull(0.5)(ch_ms, {VALID}) AS CH_ms, quantileExactInclusiveIfOrNull(0.5)(vm_ms, {VALID}) AS VM_ms,
        quantileExactInclusiveOrNull(0.5)(ratio) AS `CH / VM` {where} GROUP BY family ORDER BY family""", 8, NOTE, [FAIL, RATIO])
    page.panel("Correctness · selected cells", f"""SELECT scenario, status, reason, count() AS cells,
        countIf(ratio IS NOT NULL) AS timed {where} GROUP BY scenario, status, reason
        ORDER BY scenario, status, reason""", 6, NOTE)
    page.panel("Latency by grid · validated HTTP wall time (ms)", f"""SELECT
        concat(func, ' · ', toString(toUInt64(step)), 's',
            if(window=0, ' instant', concat(' / ', toString(toUInt64(window)), 's'))) AS grid,
        ch_ms AS CH, vm_ms AS VM {where} AND {VALID}
        ORDER BY ratio DESC, grid LIMIT 20""", 10, "Top 20 CH / VM ratios. Select a function to see its individual steps and windows.", kind="barchart")
    chart = page.panels[-1]
    chart["options"] = dict(orientation="horizontal", xField="grid", showValue="auto",
                            barWidth=0.9, groupWidth=0.78, legend=dict(showLegend=True, placement="bottom"))
    chart["fieldConfig"]["defaults"] = dict(unit="ms", color=dict(mode="palette-classic"))
    page.panel("HTTP latency · CH / VM above 1 means CH took longer", f"""SELECT family, scenario, func, step, window,
        status, ch_ms, vm_ms, ratio AS `CH / VM`, verification, ch_promql, vm_promql {where}
        ORDER BY scenario, ratio DESC NULLS LAST, func, step, window""", 11, NOTE, [RATIO])
    page.panel("CH · rows read per logical sample", f"""SELECT scenario, func, step, window,
        logical_samples, read_rows, read_amp, read_bytes, selected_marks, selected_parts, log_count, expected_logs
        {where} AND log_count > 0 ORDER BY read_amp DESC, func, step, window""", 10,
               "Median query_log.read_rows divided by samples in the selected series or dataset. This includes metadata reads. It is not a count of physical disk reads.")
    page.panel("Server diagnostics · medians across iterations", f"""SELECT scenario, func, step, window,
        query_duration_ms AS CH_server_ms, vm_execution_ms AS VM_server_ms, cpu_us, memory_usage,
        compressed_bytes, os_read_bytes, file_opens {where} AND log_count > 0
        ORDER BY cpu_us DESC, func, step, window""", 9, "Server timers have different definitions. Only HTTP wall time determines the winner.")
    def options(name, condition):
        return variable(name, f"""SELECT DISTINCT {name} FROM (SELECT 'All' AS {name}
            UNION ALL SELECT {name} FROM {CELLS} WHERE {condition}) ORDER BY {name}!='All', {name}""")

    return page.panels, [run_var(), options("family", FILTER), options("func", f"{FILTER} AND {FAMILY}"),
                        options("status", f"{FILTER} AND {FAMILY} AND {FUNC}")]


def history():
    page = Layout()
    pair = f"""FROM (SELECT * FROM {RUNS} WHERE run={A}) AS a
        CROSS JOIN (SELECT * FROM {RUNS} WHERE run={B}) AS b"""
    compatible = "a.run != b.run AND a.dataset_id != '' AND a.dataset_id=b.dataset_id"
    load = f"{compatible} AND a.load_id!='' AND a.load_id=b.load_id"
    query = f"{compatible} AND a.query_key!='' AND a.query_key=b.query_key"
    page.panel("Comparability · A baseline → B candidate", f"""SELECT a.run AS A, b.run AS B,
        if({load}, 'matched', 'blocked') AS replay, if({query}, 'matched', 'blocked') AS queries,
        multiIf(a.run=b.run, 'Choose two runs', a.dataset_id='' OR b.dataset_id='', 'Missing dataset SHA',
        a.dataset_id!=b.dataset_id, 'Dataset changed', 'Same payload') AS dataset,
        if(a.environment!='' AND a.environment=b.environment, 'same description', 'verify environment') AS hardware
        {pair}""", 4, "Replay requires matching payload SHA, workers and rate. Queries require matching SHA, scope, HTTP timing, iterations and sample interval. Verify host limits separately.")
    page.panel("Settings and coverage", f"""SELECT if(run={A}, 'A', 'B') AS side, timed, failed, semantic_diff, label_diff, precision_diff, invalid_input, max_bytes AS threshold_bytes, {CONFIG}, unchecked, legacy, environment
        FROM {RUNS} WHERE run IN ({A},{B}) ORDER BY run!={A}""", 5, overrides=[FAIL])
    def delta(col):
        return f"round(100 * (b.{col} / nullIf(a.{col}, 0) - 1), 2)"
    def matching(table, keys, guard, pred=""):
        return f"""FROM (SELECT * FROM {table} WHERE run={A} {pred}) AS a
            INNER JOIN (SELECT * FROM {table} WHERE run={B} {pred}) AS b USING ({keys})
            WHERE (SELECT {guard} {pair})"""
    page.panel("Write · positive throughput change is faster", f"""SELECT engine, a.samples_per_second AS A_sps,
        b.samples_per_second AS B_sps, {delta('samples_per_second')} AS throughput_pct,
        a.p95_ms AS A_p95_ms, b.p95_ms AS B_p95_ms, {delta('p95_ms')} AS p95_pct,
        {delta('p99_ms')} AS p99_pct, {delta('tail_probe_seconds')} AS visibility_pct
        {matching(INGEST,'engine',load)} ORDER BY engine""", 5)
    page.panel("Compaction · change in WA", f"""SELECT target, a.new_parts AS A_parts, b.new_parts AS B_parts,
        a.merge_bytes AS A_merge_bytes, b.merge_bytes AS B_merge_bytes, a.wa AS A_WA, b.wa AS B_WA,
        {delta('wa')} AS `Change %` {matching(PARTS,'target',load)} ORDER BY target""", 7, overrides=[DELTA])
    page.panel("Write resources · matching measurement source", f"""SELECT engine, source,
        a.cpu_per_million AS A_cpu_s_per_M, b.cpu_per_million AS B_cpu_s_per_M,
        {delta('cpu_per_million')} AS `Change %`, {delta('rss_peak_bytes')} AS RSS_pct,
        {delta('mem_peak')} AS working_set_pct {matching(RES,'engine, phase, source',load,"AND phase='insert'")}""", 5, overrides=[DELTA])
    cells = matching(CELLS, "scenario, family, func, step, window", query, f"AND {VALID}")
    page.panel("Query · shared validated cells only", f"""SELECT scenario, family, count() AS pairs,
        quantileExactInclusive(0.5)(a.ch_ms) AS A_CH_ms, quantileExactInclusive(0.5)(b.ch_ms) AS B_CH_ms,
        quantileExactInclusive(0.5)({delta('ch_ms')}) AS CH_median_change_pct,
        quantileExactInclusive(0.5)(a.vm_ms) AS A_VM_ms, quantileExactInclusive(0.5)(b.vm_ms) AS B_VM_ms,
        quantileExactInclusive(0.5)({delta('vm_ms')}) AS VM_median_change_pct {cells} GROUP BY scenario, family ORDER BY scenario, family""", 8, NOTE)
    page.panel("Query · per-cell change, positive means slower", f"""SELECT scenario, family, func, step, window,
        a.ch_ms AS A_CH_ms, b.ch_ms AS B_CH_ms, {delta('ch_ms')} AS `Change %`,
        a.vm_ms AS A_VM_ms, b.vm_ms AS B_VM_ms, {delta('vm_ms')} AS VM_pct,
        a.read_amp AS A_read_amp, b.read_amp AS B_read_amp {cells} ORDER BY `Change %` DESC""", 11, NOTE, [DELTA])
    page.panel("Run archive · including unverified results", f"""SELECT run, ch_version, vm_version,
        total_samples, mode, reference_version, profile, passed, semantic_diff, label_diff, precision_diff, invalid_input, failed, unchecked, legacy, timed FROM {RUNS} ORDER BY run DESC""", 9, overrides=[FAIL])
    return page.panels, [run_var("baseline"), run_var("candidate")]
