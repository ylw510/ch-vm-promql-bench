"""Test actual request bytes without starting a database or running benchmarks."""
import json
import struct
import subprocess
import tempfile
import unittest
from pathlib import Path

from cramjam import snappy
from scripts import remote_write as rw


def messages(root):
    manifest = json.loads((root / "manifest.json").read_text())
    for shard in manifest.get("shards", [{"file": "payload.bin"}]):
        requests = (json.loads((root / shard["index"]).read_text())
                    if "index" in shard else manifest["requests"])
        with (root / shard["file"]).open("rb") as stream:
            for request in requests:
                yield bytes(snappy.decompress_raw(stream.read(request["size"])))


class DatasetTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.tmp.cleanup)
        cls.binary = rw.build_replay(cls.tmp.name)

    def test_python_compatibility(self):
        # Time varints change width and both dimensions have a partial batch.
        # Also cover the counter burst at 37 and the reset at 10007.
        for profile in ("mixed-v1", "gauge", "counter"):
            with self.subTest(profile=profile), tempfile.TemporaryDirectory() as tmp:
                old, new = Path(tmp) / "old", Path(tmp) / "new"
                args = (5, 10013, 3, 2000, 100, 1000, "test_metric", 6, profile)
                rw.prepare_python(old, *args)
                rw.prepare(new, *args, binary=self.binary)
                for path in (old, new):
                    rw.verify(path, self.binary)
                self.assertEqual(list(messages(old)), list(messages(new)))

    def test_rollup_samples(self):
        for name in ("http_requests_total", "http_errors_total", "cpu_usage", "rc_sparse", "live_counter_total"):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                rw.prepare(root, 5, 7, 3, 4, 1000000, 15000, name, 7, "rollup-v1",
                           panel=2, origin_ms=1030000, binary=self.binary)
                got = list(messages(root))
                expected = []
                for first in (0, 4):
                    for base in (0, 3):
                        request = b""
                        for i in range(base, min(base+3, 5)):
                            tags = dict(__name__=name, instance=str(i), job=str(i % 100),
                                        panel="yes" if i < 2 else "no", window="yes", fleet="yes", long_grid="yes")
                            series = b"".join(rw.len_delim(1, rw.encode_label(k, v)) for k, v in sorted(tags.items()))
                            for j in range(first, min(first+4, 7)):
                                stamp = 1000000 + 15000*j
                                if name == "cpu_usage":
                                    value = (37*j + 43*i) % 1009
                                elif name == "rc_sparse":
                                    value = (j+i) % 101
                                    stamp += (i % 4)*60000
                                else:
                                    slope = 1+i % 3 if name == "http_errors_total" else 90+15*(i % 7)
                                    value = (1000000-2+j)*slope
                                series += rw.len_delim(2, b"\x09"+struct.pack("<d", value)+b"\x10"+rw.varint(stamp))
                            request += rw.len_delim(1, series)
                        expected.append(request)
                self.assertEqual(got, expected)

    def test_deterministic_shards_and_preflight(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            args = (101, 3000, 32, 1000, 1704067200000, 15000, "m", 5, "mixed-v1")
            one = rw.prepare(root/"one", *args, binary=self.binary, workers=1)
            many = rw.prepare(root/"many", *args, binary=self.binary, workers=4, shard_mib=1)
            self.assertEqual(one["sha256"], many["sha256"])
            self.assertEqual(list(messages(root/"one")), list(messages(root/"many")))
            rw.verify(root/"many", self.binary)
            shards = json.loads((root/"many"/"manifest.json").read_text())["shards"]
            self.assertGreater(len(shards), 1)
            index = root/"many"/shards[-1]["index"]
            good = index.read_bytes()
            bad = json.loads(good)
            bad[-1]["group"] += 1
            index.write_text(json.dumps(bad))
            self.assert_rejected(root/"many", "bad request index")
            index.write_bytes(good)
            with (root/"many"/shards[-1]["file"]).open("ab") as last:
                last.write(b"corrupt")
            self.assert_rejected(root/"many", "checksum mismatch")

    def assert_rejected(self, root, reason):
        proc = subprocess.run([self.binary, "-verify", "-dir", root], capture_output=True, text=True)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn(reason, proc.stderr)
