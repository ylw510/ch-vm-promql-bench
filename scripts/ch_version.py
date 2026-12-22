#!/usr/bin/env python3
"""Resolve a ClickHouse version via clickhousectl.

Default: newest version already installed locally (no download).
If --version is set and missing locally, run `clickhousectl local install`.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

HOME = Path.home()
VERSION_ROOTS = [
    HOME / ".clickhouse" / "versions",
    HOME / ".local/share/clickhousectl" / "versions",
    HOME / ".local/share/clickhouse" / "versions",
]


def version_key(s: str) -> tuple:
    parts = []
    for p in str(s).replace("-", ".").split("."):
        parts.append(int(p) if p.isdigit() else 0)
    return tuple(parts)


def ctl_list() -> list[dict]:
    try:
        data = json.loads(
            subprocess.check_output(
                ["clickhousectl", "local", "list", "--json"],
                text=True,
                stderr=subprocess.DEVNULL,
            )
        )
    except (subprocess.CalledProcessError, json.JSONDecodeError, FileNotFoundError):
        return []
    return list(data.get("versions") or [])


def binary_for(version: str) -> Path | None:
    for root in VERSION_ROOTS:
        p = root / version / "clickhouse"
        if p.is_file() and os.access(p, os.X_OK):
            return p
    return None


def local_versions() -> list[str]:
    found: set[str] = set()
    for row in ctl_list():
        v = str(row.get("version") or "")
        if v:
            found.add(v)
    for root in VERSION_ROOTS:
        if not root.is_dir():
            continue
        for child in root.iterdir():
            if (child / "clickhouse").is_file():
                found.add(child.name)
    return sorted(found, key=version_key)


def newest_local() -> str | None:
    vers = local_versions()
    return vers[-1] if vers else None


def log(msg: str) -> None:
    print(msg, flush=True, file=sys.stderr)


def install(version: str) -> None:
    log(f"clickhousectl local install {version} ...")
    subprocess.check_call(["clickhousectl", "local", "install", version])
    subprocess.call(["clickhousectl", "local", "use", version])


def resolve(requested: str) -> tuple[str, Path]:
    requested = (requested or "").strip()
    if requested in ("", "local-latest", "installed"):
        ver = newest_local()
        if not ver:
            log("No local ClickHouse versions; installing latest via clickhousectl.")
            install("latest")
            ver = newest_local()
        if not ver:
            raise SystemExit("clickhousectl install latest did not produce a local version")
        path = binary_for(ver)
        if path is None:
            raise SystemExit(f"installed {ver} but binary not found under {VERSION_ROOTS[0]}")
        return ver, path

    path = binary_for(requested)
    if path is not None:
        log(f"Using local ClickHouse {requested} ({path})")
        subprocess.call(["clickhousectl", "local", "use", requested])
        return requested, path

    log(f"{requested} is not installed locally.")
    install(requested)
    path = binary_for(requested)
    if path is None:
        # `latest` installs as a concrete version name
        ver = newest_local()
        if ver:
            path = binary_for(ver)
            if path is not None:
                return ver, path
        raise SystemExit(f"clickhousectl install {requested} did not leave a binary")
    return requested, path


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("command", choices=("list", "resolve"))
    p.add_argument(
        "--version",
        default="",
        help="exact version, or empty/local-latest for newest already downloaded",
    )
    args = p.parse_args()
    if args.command == "list":
        vers = local_versions()
        if not vers:
            print("No local ClickHouse versions.", flush=True)
            return 0
        newest = vers[-1]
        print("Local ClickHouse versions (clickhousectl):", flush=True)
        for v in vers:
            mark = "  (newest local, default)" if v == newest else ""
            print(f"  {v}{mark}", flush=True)
        return 0
    ver, path = resolve(args.version)
    print(f"{ver}\t{path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
