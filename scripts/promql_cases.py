"""PromQL workloads shared by the CLI, HTTP comparator and dashboard records."""
from dataclasses import dataclass

# Preserve the original --only names for saved benchmark commands.
PROMQL_FN: dict[str, str] = {
    "timeSeriesCountOverTimeToGrid": "count_over_time",
    "timeSeriesSumOverTimeToGrid": "sum_over_time",
    "timeSeriesAvgOverTimeToGrid": "avg_over_time",
    "timeSeriesStddevOverTimeToGrid": "stddev_over_time",
    "timeSeriesStdvarOverTimeToGrid": "stdvar_over_time",
    "timeSeriesPresentOverTimeToGrid": "present_over_time",
    "timeSeriesAbsentOverTimeToGrid": "absent_over_time",
    "timeSeriesMinOverTimeToGrid": "min_over_time",
    "timeSeriesMaxOverTimeToGrid": "max_over_time",
    "timeSeriesFirstOverTimeToGrid": "first_over_time",
    "timeSeriesLastOverTimeToGrid": "last_over_time",
    "timeSeriesTsOfFirstOverTimeToGrid": "ts_of_first_over_time",
    "timeSeriesTsOfLastOverTimeToGrid": "ts_of_last_over_time",
    "timeSeriesTsOfMinOverTimeToGrid": "ts_of_min_over_time",
    "timeSeriesTsOfMaxOverTimeToGrid": "ts_of_max_over_time",
    "timeSeriesChangesToGrid": "changes",
    "timeSeriesResetsToGrid": "resets",
    "timeSeriesQuantileOverTimeToGrid": "quantile_over_time",
    "timeSeriesMadOverTimeToGrid": "mad_over_time",
    "timeSeriesPredictLinearToGrid": "predict_linear",
}

VM_PROMQL_FN: dict[str, str] = {
    "timeSeriesTsOfFirstOverTimeToGrid": "tfirst_over_time",
    "timeSeriesTsOfLastOverTimeToGrid": "tlast_over_time",
    "timeSeriesTsOfMinOverTimeToGrid": "tmin_over_time",
    "timeSeriesTsOfMaxOverTimeToGrid": "tmax_over_time",
    "timeSeriesChangesToGrid": "changes_prometheus",
}


RATES = ("rate", "irate", "increase", "delta", "idelta", "deriv")
TWO_SAMPLE = (*RATES, "predict_linear")
AGGREGATES = ("sum", "avg", "count", "min", "max", "stddev", "stdvar", "group", "quantile", "topk", "bottomk")
CALENDAR = ("year", "month", "day_of_month", "day_of_week", "hour", "minute")
RANGE_TEMPLATE = "{fn}({selector}[{window}s])"


@dataclass(frozen=True)
class Case:
    name: str
    family: str
    template: str = "{fn}({selector})"
    ch_fn: str | None = None

    @property
    def windowed(self):
        return self.family in ("legacy", "rates")

    def expressions(self, selector, window):
        vm_name = VM_PROMQL_FN.get(self.ch_fn, self.name)
        return tuple(self.template.format(fn=fn, selector=selector, window=window)
                     for fn in (self.name, vm_name))

    def start(self, ctx, step, window):
        if self.name in TWO_SAMPLE:
            # The first evaluation must have two real samples, aligned to the original grid.
            return ctx.start + ((ctx.step_sec + step - 1) // step) * step
        return ctx.start - window


def catalog():
    for alias, name in PROMQL_FN.items():
        template = {"quantile_over_time": "{fn}(0.5, {selector}[{window}s])",
                    "predict_linear": "{fn}({selector}[{window}s], {window})"}.get(name, RANGE_TEMPLATE)
        yield Case(name, "legacy", template, alias)
    for name in RATES:
        yield Case(name, "rates", RANGE_TEMPLATE)
    for name in ("abs", "ceil", "floor", "round", "sgn", "sin", "cos", "tan"):
        yield Case(name, "math")
    # Keep logarithms and square roots defined even for negative synthetic samples.
    for name in ("sqrt", "ln", "log2", "log10"):
        yield Case(name, "math", "{fn}(abs({selector}) + 1)")
    for name, bounds in (("clamp", "0, 50"), ("clamp_min", "0"), ("clamp_max", "50")):
        yield Case(name, "math", "{fn}({selector}, " + bounds + ")")
    yield Case("timestamp", "time")
    for name in CALENDAR:
        yield Case(name, "time", "{fn}(timestamp({selector}))")
    yield Case("label_join", "labels", '{fn}({selector}, "combined", "/", "job", "instance")')
    yield Case("label_replace", "labels", '{fn}({selector}, "node", "$1", "instance", "i-(.*)")')
    for name in AGGREGATES:
        param = {"quantile": "0.5, ", "topk": "3, ", "bottomk": "3, "}.get(name, "")
        yield Case(name, "aggregate", "{fn} by (job) (" + param + "{selector})")
    yield Case("add_scalar", "binary", "{selector} + 1")
    yield Case("multiply_scalar", "binary", "{selector} * 2")
    yield Case("gt_bool", "binary", "{selector} > bool 0")
    yield Case("vector_match", "binary", "{selector} + on(instance) abs({selector})")


CASES = {case.name: case for case in catalog()}
SUITES = ("all", "extended", *dict.fromkeys(case.family for case in CASES.values()))


def select_cases(suite="all", only=None):
    if only is None:
        if suite not in SUITES:
            raise ValueError(f"unknown suite {suite}")
        return [c for c in CASES.values() if suite in ("all", c.family)
                or (suite == "extended" and c.family != "legacy")]
    selected = []
    for raw in only.split(","):
        name = raw.strip()
        case = CASES.get(PROMQL_FN.get(name, name))
        if not case:
            raise ValueError(f"unknown or empty case {name!r}, see --list-functions")
        if case in selected:
            raise ValueError(f"duplicate case {case.name}")
        selected.append(case)
    return selected


def query_grid(configs, cases):
    # A function without a lookbehind has exactly one query per evaluation step.
    seen = set()
    for step, window in configs:
        for case in cases:
            key = (case, step, window if case.windowed else 0)
            if key not in seen:
                seen.add(key)
                yield key
