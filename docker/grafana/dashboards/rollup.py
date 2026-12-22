"""Native ClickHouse panels over the paired range-query snapshots."""
from analysis import Layout, colors, variable

QUERIES = "file('bench/rollqueries_*.jsonl', JSONCompactEachRowWithNamesAndTypes)"
SOURCE = "file('bench/rollup_*.jsonl', JSONCompactEachRowWithNamesAndTypes)"
PALETTE = {"CH on": "#F7CF50", "CH off": "#B58035", "VM on": "#40DBCC", "VM off": "#417BA8"}
MATCH = "status='passed'"
FAMILY_ORDER = "indexOf(['C','H','S','Z','K','E','R','P'],left(case_id,1))"
CASE_ORDER = (FAMILY_ORDER + ", splitByChar('.',case_id)[1], "
              "indexOf(['rate','group','avg'],splitByChar('.',case_id)[2])")
ORDER = f"profile, {CASE_ORDER}, workers"
KEY = "concat(profile, ' · ', case_id, if(workers=1,'',concat(' ×', toString(toUInt32(workers)))))"
STATUS = "if(ch_rejected>0 AND ch_overflow=0 AND vm_oversize=0,'write_rejected',status)"
RATIO = colors("CH / VM", [(None, "transparent"), (0, "green"), (0.8, "blue"), (1.2, "orange"), (2, "red")])


def overrides(name, **properties):
    return dict(matcher=dict(id="byName", options=name),
                properties=[dict(id=key, value=val) for key, val in properties.items()])


def build():
    page = Layout()
    filters = ["run=${run:sqlstring}"]
    variables = [variable("run", f"""SELECT run FROM (SELECT DISTINCT run FROM {SOURCE}
        UNION ALL SELECT 'No completed runs' AS run WHERE NOT EXISTS (SELECT 1 FROM {SOURCE}))
        ORDER BY run DESC""")]
    for name, label, col in [("scale", "Scale", "profile"), ("category", "Category", "family"),
                             ("test", "Case", "case_id"), ("clients", "Clients", "toString(toUInt32(workers))"),
                             ("validation", "Validation", STATUS)]:
        sort = {"test": CASE_ORDER.replace("case_id", "opt"),
                "category": "indexOf(['Cold','Full hit','Sliding','Zoom','Key change','Subexpressions','Live','Concurrency'],opt)",
                "clients": "toUInt32OrZero(opt)"}.get(name, "opt")
        opt = variable(name, f"""SELECT opt FROM (SELECT 'All' AS opt UNION ALL
            SELECT {col} AS opt FROM {SOURCE} WHERE {' AND '.join(filters)}) GROUP BY opt ORDER BY opt!='All', {sort}, opt""")
        opt["label"] = label
        variables.append(opt)
        val = "${" + name + ":sqlstring}"
        filters.append(f"({val}='All' OR {col}={val})")
    where = f"FROM {SOURCE} WHERE " + " AND ".join(filters)
    valid = f"{where} AND {MATCH}"
    page.cards([
        ("Compared", f"SELECT count() {valid}", "none"),
        ("CH faster · on", f"SELECT countIf(ch_on<vm_on) {valid}", "none"),
        ("VM faster · on", f"SELECT countIf(vm_on<ch_on) {valid}", "none"),
        ("CH gain · P50", f"SELECT quantileExactInclusiveOrNull(0.5)(ch_off/ch_on) {valid}", "suffix:×"),
        ("VM gain · P50", f"SELECT quantileExactInclusiveOrNull(0.5)(vm_off/vm_on) {valid}", "suffix:×"),
        ("Not ranked", f"SELECT countIf(NOT ({MATCH})) {where}", "none"),
    ])
    for panel, color in zip(page.panels, ["#A0B6D5", "#F7CF50", "#40DBCC", "#F7CF50", "#40DBCC", "#E58E61"]):
        panel["fieldConfig"]["defaults"]["color"]["fixedColor"] = color
        panel["description"] = ("One vote per matched scale, query and client count. "
                                "Median gain = median of each engine's OFF / ON latency. Greater than 1 is faster.")
    coverage = ", ".join(f"countIf(startsWith(case_id,'{prefix}')) AS {prefix}" for prefix in "CHSZKERP")
    page.panel("Coverage by scale · cases and workload counts", f"""SELECT profile AS scale,
        toUInt64(max(samples)) AS base_samples, uniqExact(splitByChar('.',case_id)[1]) AS cases,
        {coverage}, count() AS workloads, countIf({MATCH}) AS ranked
        {where} GROUP BY profile ORDER BY profile""", 6,
        "One complete scale has 49 case IDs and 81 workloads with up to 16 clients. C cold, H full hit, S sliding, Z zoom, "
        "K key change, E subexpressions, R live, P concurrency. Counts reflect current filters.",
        [overrides("base_samples", **{"custom.width": 168})])
    page.panel("HTTP latency · P50 by workload", f"""SELECT
        concat(rightPadUTF8({KEY},14,' '),' · PromQL ',promql,
            if(case_id='P5' AND workers>1,concat('  (+',toString(toUInt32(workers)-1),' variants)'),'')) AS workload,
        ch_on AS `CH on`, ch_off AS `CH off`, vm_on AS `VM on`, vm_off AS `VM off`
        {valid} ORDER BY greatest(ch_on, vm_on) DESC, {ORDER} LIMIT 12""", 9,
        "Hover to see the PromQL for each of the 12 slowest matched workloads by cache-on P50. All variants appear below.",
        kind="barchart", unit="ms")
    bar = page.panels[-1]
    bar["fieldConfig"] = dict(defaults=dict(unit="ms", min=0, decimals=2, custom=dict(fillOpacity=90, lineWidth=0)),
                              overrides=[overrides(key, color=dict(mode="fixed", fixedColor=color))
                                         for key, color in PALETTE.items()])
    bar["options"] = dict(orientation="vertical", stacking="none", xField="workload", groupWidth=.78,
                          barWidth=.89, showValue="never", xTickLabelRotation=0, xTickLabelMaxLength=14,
                          legend=dict(showLegend=True, displayMode="list", placement="bottom"),
                          tooltip=dict(mode="multi", sort="none"))
    page.panel("Cache on vs off · P50 in ms", f"""SELECT {KEY} AS workload, promql AS PromQL, toUInt32(inputs) AS inputs,
        round(ch_on,3) AS `CH on`, round(ch_off,3) AS `CH off`, round(vm_on,3) AS `VM on`, round(vm_off,3) AS `VM off`,
        if({MATCH},round(ch_on/vm_on,2),NULL) AS `CH / VM`,
        if({MATCH},round(ch_off/ch_on,2),NULL) AS `CH gain`,
        if({MATCH},round(vm_off/vm_on,2),NULL) AS `VM gain`, {STATUS} AS validation, requests AS n
        {where} ORDER BY {ORDER}""", 12,
        "CH / VM below 1 means ClickHouse was faster with both caches on. Gain is OFF / ON. "
        "Rows with unmatched names, grids, live boundaries or cache publication problems do not enter rankings.", [RATIO])
    page.panel("Executed PromQL · all variants", f"""SELECT {KEY} AS workload, promql AS PromQL,
        min(seq) AS first_request, count() AS requests_per_arm
        FROM {QUERIES} WHERE (run,profile,case_id,workers) IN (
            SELECT run,profile,case_id,toUInt32(workers) {where})
        GROUP BY profile,case_id,workers,promql ORDER BY {ORDER}, first_request""", 9,
        "One row per actual query string. Mixed-expression batches and live rounds can use multiple expressions.",
        [overrides("PromQL", **{"custom.width": 815})])
    page.panel("Results by category · median gain with caching", f"""SELECT profile AS scale, family AS category,
        count() AS compared, countIf(ch_on < vm_on) AS CH_faster, countIf(vm_on < ch_on) AS VM_faster,
        round(quantileExactInclusive(0.5)(ch_off/ch_on),2) AS `CH gain`,
        round(quantileExactInclusive(0.5)(vm_off/vm_on),2) AS `VM gain`,
        round(quantileExactInclusive(0.5)(ch_on/vm_on),2) AS `CH / VM`
        {valid} GROUP BY profile, family ORDER BY profile, min({FAMILY_ORDER})""", 10,
        "Each workload contributes one ratio. Gain above 1 means caching helped. CH / VM below 1 favors ClickHouse.",
        [RATIO, overrides("category", **{"custom.width": 205})])
    page.panel("Individual requests · cache on", f"""SELECT
        concat(rightPadUTF8(concat(profile,' · ',case_id,' #',toString(seq)),20,' '),' · PromQL ',promql) AS workload,
        maxIf(ms,engine='ch') AS `CH on`, maxIf(ms,engine='vm') AS `VM on`
        FROM file('bench/rolltrace_*.jsonl', JSONCompactEachRowWithNamesAndTypes) AS t
        INNER JOIN {QUERIES} AS q USING (run,profile,case_id,workers,seq)
        WHERE (run,profile,case_id,workers) IN (
            SELECT run,profile,case_id,toUInt32(workers) {where}
            ORDER BY case_id!='S1.rate', requests DESC, {ORDER} LIMIT 1)
        GROUP BY profile,case_id,seq,promql ORDER BY seq LIMIT 1024""", 9,
        "Select a case to inspect its first 1024 cache-on requests. Defaults to S1.rate if available, "
        "then the largest matching workload. The x-axis counts submissions across rounds, including concurrent clients. "
        "Unranked cases show raw latency only.", kind="barchart", unit="ms")
    timeline = page.panels[-1]
    timeline["fieldConfig"] = bar["fieldConfig"]
    timeline["options"] = dict(bar["options"], groupWidth=.96, barWidth=1, xTickLabelSpacing=200, xTickLabelMaxLength=20)
    page.panel("Cache lookups · scope includes subexpressions", f"""SELECT {KEY} AS workload,
        ch_full AS CH_full, ch_partial AS CH_partial, ch_miss AS CH_miss, ch_bypass AS CH_bypass,
        vm_full AS VM_full, vm_partial AS VM_partial, vm_miss AS VM_miss, ch_prefetch AS CH_prefetch,
        ch_read_points AS CH_reused, ch_written_points AS CH_written, ch_coalesced AS CH_coalesced
        {where} ORDER BY {ORDER}""", 9,
        "Only timed cache-on lookups. VM counters come from the isolated process, with seed traces subtracted. "
        "One HTTP request can contain multiple lookups. Full, partial and miss totals need not match the request count.")
    page.panel("Tail latency and batch throughput", f"""SELECT {KEY} AS workload, requests AS n,
        round(ch_on_mean,2) AS CH_mean_ms, round(vm_on_mean,2) AS VM_mean_ms,
        round(ch_on_p95,2) AS CH_on_P95, round(vm_on_p95,2) AS VM_on_P95,
        round(ch_off_p95,2) AS CH_off_P95, round(vm_off_p95,2) AS VM_off_P95,
        round(ch_on_qps,1) AS CH_on_QPS, round(vm_on_qps,1) AS VM_on_QPS,
        round(ch_off_qps,1) AS CH_off_QPS, round(vm_off_qps,1) AS VM_off_QPS
        {where} ORDER BY {ORDER}""", 9,
        "Milliseconds. P95 requires at least 20 requests per arm. QPS divides requests by sum of batch durations, excluding idle time.")
    page.panel("Validation and query details", f"""SELECT {KEY} AS workload, {STATUS} AS validation,
        promql, inputs, output_series, points, span AS range_s, step AS step_s, interval AS scrape_s,
        ch_overflow, ch_rejected, vm_oversize, ch_read_rows, ch_cpu_us
        {where} ORDER BY {ORDER}""", 10,
        "Inputs is the target series count per selector after filtering. Output series and points describe the first ClickHouse cache-on response. "
        "label_diff is a retained metric name. grid_diff means the engines evaluated different timestamps.")
    page.panel("Run and binary identity", f"""SELECT DISTINCT profile, samples AS base_samples, rounds, threads, read_ahead,
        ch_version, substring(ch_sha,1,16) AS CH_SHA256, vm_version, substring(vm_sha,1,16) AS VM_SHA256
        {where} ORDER BY profile""", 6, "Base samples exclude extra lookback, live and companion metrics. Full fingerprints are stored in config.json.")
    for panel in page.panels:
        if panel["title"] == "Cache on vs off · P50 in ms":
            panel["fieldConfig"]["overrides"].append(overrides("PromQL", **{"custom.width": 385}))
        if panel["type"] == "table":
            for name, width in [("workload", 164), ("title", 190), ("validation", 160), ("promql", 410),
                                ("vm_version", 410), ("CH_SHA256", 176), ("VM_SHA256", 176)]:
                panel["fieldConfig"]["overrides"].append(overrides(name, **{"custom.width": width}))
    return page.panels, variables
