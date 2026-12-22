"""Shared deterministic source for remote write and the Prometheus reference."""
import math

GAUGE = "bench_metric"
COUNTER = "bench_counter_total"
COUNTER_CASES = {"rate", "irate", "increase", "resets"}
PROFILE = "mixed-v1"
RESET_PERIOD = 10007


def layout(series, profile):
    if profile == "gauge":
        return series, 0
    if profile == "counter":
        return 0, series
    if profile != PROFILE or series < 2:
        raise ValueError("mixed-v1 requires at least two series")
    return (series + 1) // 2, series // 2


def sample(k, counter):
    if counter:
        # Bursts every 37 scrapes, followed by periodic process restarts.
        age = k % RESET_PERIOD
        return age + 17 * (age // 37)
    return math.sin(k * 0.0007) * 100 + k % 53


def labels(metric, index, count):
    tags = {"__name__": metric, "instance": f"i-{index}", "job": "bench"}
    tags.update({f"label_{j:03}": f"v-{(index + j) % 32}" for j in range(count - 3)})
    return tags
