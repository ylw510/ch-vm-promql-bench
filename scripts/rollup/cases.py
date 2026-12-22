"""PromQL range trajectories. All endpoints are inclusive Unix seconds."""
from dataclasses import dataclass, replace

HOUR = 3600
PROFILES = {
    "A": (1_000, 1, 24 * HOUR),
    "B": (10_000, 15, 24 * HOUR),
    "C": (100_000, 15, 24 * HOUR),
    "D": (1_000_000, 15, 6 * HOUR),
}
FAMILIES = dict(C="Cold", H="Full hit", S="Sliding", Z="Zoom", K="Key change",
                E="Subexpressions", R="Live", P="Concurrency")
LIVE = [(300, 15), (600, 15), (1800, 15), (3600, 15), (21600, 60), (86400, 60), (604800, 300)]
REQUESTS = "http_requests_total"
ERRORS = "http_errors_total"
GAUGE = "cpu_usage"
SPARSE = "rc_sparse"
AGGREGATE = "rc_aggregate_total"
DENSE = "rc_dense_total"
WINDOW_SERIES = 10_000
HIT_INPUTS = {"H1": 100_000, "H2": 100_000, "H3": 10_000, "H4": 1_000, "H5": 10_000}
HIT_OUTPUTS = {"H1": 1, "H2": 100, "H3": 10_000, "H4": 1_000, "H5": 10_000}
RATE = "rate(http_requests_total[5m])"
PANEL = f"sum by (job) ({RATE})"
R = 'rate(http_requests_total{panel="yes"}[5m])'
E = 'rate(http_errors_total{panel="yes"}[5m])'
AVG = "avg_over_time(cpu_usage[5m])"


@dataclass(frozen=True)
class Query:
    query: str
    start: int
    end: int
    step: int = 60

    def shift(self, seconds):
        return replace(self, start=self.start + seconds, end=self.end + seconds)


@dataclass(frozen=True)
class Case:
    name: str
    title: str
    seed: tuple
    targets: tuple
    workers: int = 1
    refresh: int = 0

    def inputs(self, profile, panel):
        n = PROFILES[profile][0]
        if self.name in HIT_INPUTS:
            return HIT_INPUTS[self.name]
        if self.name == "C2":
            return n
        expr = self.targets[0].query
        if self.live or GAUGE in expr or 'panel="yes"' in expr:
            return min(n, panel)
        if self.name == "K4":
            return (min(WINDOW_SERIES, n) + 99) // 100
        return min(WINDOW_SERIES, n)

    def interval(self, profile):
        expr = self.targets[0].query
        if self.live or AGGREGATE in expr or DENSE in expr:
            return 15
        return 240 if self.name == "H5" else PROFILES[profile][1]

    @property
    def family(self):
        return FAMILIES[self.name[0]]

    @property
    def live(self):
        return self.refresh != 0


def case_order(name):
    return (list(FAMILIES).index(name[0]), name.split(".")[0], {"rate": 0, "group": 1, "avg": 2}.get(name.partition(".")[2], 0))


def catalogue(profile, end, ticks, concurrency):
    yield from sorted(_cases(profile, end, ticks, concurrency), key=lambda c: (case_order(c.name), c.workers))


def _cases(profile, end, ticks, concurrency):
    """Visit the same cases, in the same order, inside every dataset profile."""
    def q(expr=PANEL, span=6 * HOUR, stop=end, step=60):
        return Query(expr, stop - span, stop, step)

    n = PROFILES[profile][0]
    window = REQUESTS if n <= WINDOW_SERIES else REQUESTS + '{window="yes"}'
    rate = RATE.replace(REQUESTS, window)
    grouped = PANEL.replace(REQUESTS, window)
    small = q(grouped, span=1800, stop=end - 600)
    yield Case("C1", "Per-series rate", (), (q(rate),))
    yield Case("C2", "Grouped rate · all series", (), (replace(small, query=PANEL),))
    yield Case("C3", "Hourly p95", (), (q("quantile_over_time(0.95, cpu_usage[1h])"),))
    yield Case("C4", "Rolling mean", (), (q(AVG),))

    # Keep the specified response shapes even on a smaller background dataset.
    fleet = AGGREGATE if n < HIT_INPUTS["H1"] else REQUESTS
    if n > HIT_INPUTS["H1"]:
        fleet += '{fleet="yes"}'
    full_rate = RATE.replace(REQUESTS, fleet)
    dense = RATE.replace(REQUESTS, DENSE) if n < HIT_INPUTS["H3"] else rate
    long_rate = RATE if n == HIT_INPUTS["H4"] else RATE.replace(REQUESTS, REQUESTS+'{long_grid="yes"}')
    for name, title, query in [
        ("H1", "Global rate", q(f"sum({full_rate})")),
        ("H2", "100 jobs", q(f"sum by (job) ({full_rate})")),
        ("H3", "Dense grid", q(dense)),
        ("H4", "Long grid", q(long_rate, 24 * HOUR, step=15)),
        ("H5", "Sparse grid", q("count_over_time(rc_sparse[1m])")),
    ]:
        yield Case(name, title, (query,), (query,))

    base = q(grouped, stop=end - 7 * HOUR)
    for i, minutes in enumerate((1, 5, 30, 180, -5, -180, 361), 1):
        for variant, expr in [("rate", R), ("group", grouped), ("avg", AVG)]:
            seed = replace(base, query=expr)
            steps = ticks if i == 1 else 1
            targets = tuple(seed.shift(j * minutes * 60) for j in range(1, steps + 1))
            yield Case(f"S{i}.{variant}", f"{minutes:+} min · {variant}", (seed,), targets)
    def center(hours, step=60):
        return q(grouped, span=hours * HOUR, stop=end - 12 * HOUR + hours * 1800, step=step)
    for i, (old, new, step) in enumerate([(6, 1, 60), (6, 3, 60), (6, 8, 60), (6, 24, 60), (6, 24, 300)], 1):
        yield Case(f"Z{i}", f"{old}h to {new}h", (center(old),), (center(new, step),))
    seed = center(6)
    yield Case("Z6", "Fill middle gap", (replace(seed, end=seed.start+7200),
                                        replace(seed, start=seed.end-7200)), (seed,))
    filtered = REQUESTS + ('{window="yes",job="0"}' if n > WINDOW_SERIES else '{job="0"}')
    for i, (title, target) in enumerate([
        ("30s resolution", replace(base, step=30)), ("300s resolution", replace(base, step=300)),
        ("15m lookback", replace(base, query=grouped.replace("[5m]", "[15m]"))),
        ("Job filter", replace(base, query=PANEL.replace(REQUESTS, filtered))),
        ("Increase", replace(base, query=grouped.replace("rate(", "increase("))),
        ("Group by instance", replace(base, query=f"sum by (instance) ({R})")),
        ("15s phase shift", base.shift(15)),
    ], 1):
        seed = replace(base, query=f"sum by (job) ({R})") if i == 6 else base
        yield Case(f"K{i}", title, (seed,), (target,))
    ratio = f"{E} / {R}"
    a, b = f"sum by (job) ({E})", f"sum by (job) ({R})"
    for i, (title, warm, target) in enumerate([
        ("One branch", [E], ratio), ("Both branches", [E, R], ratio),
        ("Scale ratio", [ratio], f"100 * ({ratio})"), ("Change operator", [ratio], f"{E} + {R}"),
        ("Scale rate", [E], f"100 * {E}"), ("Group ratio", [a, b], f"{a} / {b}"),
        ("Slide both", [E, R], ratio),
    ], 1):
        yield Case(f"E{i}", title, tuple(q(x).shift(-60 if i == 7 else 0) for x in warm), (q(target),))

    # Relative grids are anchored to the same wall-clock instant on both servers at execution.
    for i, (span, step) in enumerate(LIVE, 1):
        target = q('sum by (job) (rate(live_requests_total[5m]))', span, 0, step)
        yield Case(f"R{i}", f"Live {span//60} min", (target.shift(-step),), (target,), refresh=step)
    for workers in concurrency:
        for i, (title, seed, targets) in enumerate([
            ("Cold batch", (), (small,)),
            ("Warm batch", (small,), (small,)),
            ("Tail batch", (small.shift(-60),), (small,)),
            ("Mixed ranges", (replace(small, step=15),),
             tuple(replace(small, step=15).shift((j+1)*15) for j in range(workers))),
            ("Mixed expressions", (), tuple(replace(small, query=grouped.replace("[5m]", f"[{300+15*j}s]"))
                                              for j in range(workers))),
        ], 1):
            yield Case(f"P{i}", title, seed, targets, workers)
        target = q('sum by (job) (rate(live_requests_total[5m]))', HOUR, 0, 60)
        yield Case("P6", "Live batch", (target.shift(-60),), (target,), workers, 60)


def select(profile, end, args):
    cases = list(catalogue(profile, end, args.ticks, args.concurrency))
    return [c for c in cases if not args.cases or any(k in (c.name, c.name.split(".")[0], c.name[0]) for k in args.cases)]
