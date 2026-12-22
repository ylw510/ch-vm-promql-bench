"""Install the signed ClickHouse data source in the shared plugin directory."""
import argparse
import hashlib
import json
import platform
import shutil
import tempfile
import urllib.request
import zipfile
from pathlib import Path

PLUGIN = "grafana-clickhouse-datasource"
VERSION = "4.8.2"
SHA256 = {
    "amd64": "81e824a64b3b2881ca506de798dcc4ba56e11f5f1e3acc7c01faf4b69ac71649",
    "arm64": "c2f75ed9cfa0a1ecc2d7114f659f4c9c7124dbcec4d9273213128d5c34db713f",
}


def install(root, archive=None):
    arch = {"x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64"}[platform.machine()]
    binary = f"gpx_clickhouse_linux_{arch}"
    root.mkdir(parents=True, exist_ok=True)
    dest = root / PLUGIN
    if dest.exists():
        meta = json.loads((dest / "plugin.json").read_text())
        if (meta["info"]["version"] == VERSION and meta["id"] == PLUGIN
                and (dest / binary).is_file() and (dest / "MANIFEST.txt").is_file()):
            (dest / binary).chmod(0o755)
            return
        raise RuntimeError(f"Move the incompatible plugin out of {dest} before installing {VERSION}")
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        if archive is None:
            archive = Path(tmp) / "plugin.zip"
            url = f"https://grafana.com/api/plugins/{PLUGIN}/versions/{VERSION}/download?os=linux&arch={arch}"
            with urllib.request.urlopen(url, timeout=90) as response, archive.open("wb") as out:
                shutil.copyfileobj(response, out)
        if hashlib.sha256(archive.read_bytes()).hexdigest() != SHA256[arch]:
            raise ValueError(f"Bad SHA-256 for {PLUGIN} {VERSION} linux-{arch}")
        with zipfile.ZipFile(archive) as z:
            z.extractall(tmp)
        unpacked = Path(tmp) / PLUGIN
        (unpacked / binary).chmod(0o755)
        unpacked.rename(dest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", type=Path, default=Path("docker/grafana/plugins"))
    parser.add_argument("--archive", type=Path)
    args = parser.parse_args()
    install(args.dir, args.archive)
