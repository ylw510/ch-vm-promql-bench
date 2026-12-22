"""Read local Docker cgroup v2 CPU counters at phase boundaries."""
import os
import subprocess
import sys
from pathlib import Path


def resolve(engine):
    name = os.environ.get("BENCH_CONTAINER_" + engine.upper())
    if not name:
        return None
    try:
        raw = subprocess.check_output(
            ["docker", "inspect", "-f", "{{.State.Pid}} {{.Id}}", name], text=True, timeout=5)
        pid, identity = raw.split()
        for line in Path(f"/proc/{int(pid)}/cgroup").read_text().splitlines():
            if line.startswith("0::/") and identity in line:
                return Path("/sys/fs/cgroup") / line[4:] / "cpu.stat"
        raise ValueError("local cgroup v2 for the container is unavailable")
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        print(f"No phase CPU counter for {engine}: {exc}", file=sys.stderr)
        return None


def counter(path):
    if path is None:
        return None
    try:
        values = dict(line.split() for line in path.read_text().splitlines())
        return int(values["usage_usec"])
    except (KeyError, ValueError, OSError) as exc:
        print(f"Cannot read {path}: {exc}", file=sys.stderr)
        return None


def cost(start, end, samples=None):
    a, b = start.get("cpu_us"), end.get("cpu_us")
    duration = end["ts"] - start["ts"]
    if a is None or b is None or b < a or duration <= 0:
        return {}
    seconds = (b - a) / 1e6
    return dict(source="cgroup_v2", cpu_seconds=seconds, avg_cores=seconds / duration,
                cpu_per_million=(b - a) / samples if samples else None)
