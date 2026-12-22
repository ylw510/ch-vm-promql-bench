"""Classify differences only when the independent reference and measured evidence agree."""
import math
from . import signals

NAME_RETENTION = {
    "ceil", "floor", "round", "clamp", "clamp_min", "clamp_max", "avg_over_time",
    "min_over_time", "max_over_time", "quantile_over_time", "predict_linear",
}


def without_name(series):
    result = {}
    for key, points in series.items():
        labels = dict(key)
        if labels.pop("__name__", None) != signals.GAUGE:
            raise ValueError(f"unexpected metric name {key}")
        normalized = tuple(sorted(labels.items()))
        if normalized in result:
            raise ValueError("ambiguous labels after removing __name__")
        result[normalized] = points
    return result


def metricsql_value(fn, stamp, key, ctx, window):
    """Boundary sample and reset correction for our regular, gap-free source."""
    k = (stamp - ctx.start) // ctx.step_sec
    lo = max(0, (stamp - ctx.start - window) // ctx.step_sec)
    index = int(dict(key)["instance"].removeprefix("i-"))
    if fn == "delta":
        return signals.sample(k, False) - signals.sample(lo, False)
    if fn == "resets":
        return k // signals.RESET_PERIOD - lo // signals.RESET_PERIOD

    def corrected(j):
        return (j // signals.RESET_PERIOD * signals.sample(signals.RESET_PERIOD - 1, True) + signals.sample(j, True)) * (index + 1)
    gain = corrected(k) - corrected(lo)
    return gain / ((k - lo) * ctx.step_sec) if fn == "rate" else gain


def explain(fn, stamp, key, ctx, window, reference, vm, rel, absolute, tan_input):
    if fn in ("rate", "increase", "delta", "resets"):
        expected = metricsql_value(fn, stamp, key, ctx, window)
        if (vm == expected if fn == "resets" else math.isclose(vm, expected, rel_tol=rel, abs_tol=absolute)):
            return "semantic_diff"
    if fn == "tan" and abs(reference) > 1 and math.isfinite(vm):
        if abs(math.atan(vm) - math.atan(reference)) <= tan_input:
            return "precision_diff"
    return None
