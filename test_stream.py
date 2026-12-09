import json
from pathlib import Path
import select
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parent
FIXTURE = 'fixtures/crash-retry.json'


class StreamTest(unittest.TestCase):
    def test_process_replies_before_eof_and_recovers(self):
        model = json.loads((ROOT / FIXTURE).read_text())
        with subprocess.Popen([sys.executable, "-B", "stream.py"], cwd=ROOT,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
            def send(raw):
                proc.stdin.write(raw + b"\n")
                proc.stdin.flush()
                self.assertTrue(select.select([proc.stdout], [], [], 3)[0], "no immediate report")
                return json.loads(proc.stdout.readline())
            try:
                first = json.dumps({"request_id": "first", "model": model}).encode()
                good = send(first)
                self.assertIn(good["decision"], {"pass", "block"})
                self.assertEqual(good["request_id"], "first")
                self.assertEqual(len(good["model_sha256"]), 64)
                self.assertEqual(send(b' ' * (128*1024 + 1))["decision"], "invalid")
                self.assertEqual(send(b'{"request_id":"duplicate","model":{},"model":{}}')["decision"], "invalid")
                self.assertEqual(send(first)["model_sha256"], good["model_sha256"])
                proc.stdin.close()
                self.assertEqual(proc.wait(timeout=3), 2)
            finally:
                if proc.poll() is None:
                    proc.kill()

    def test_known_block_exits_one(self):
        model = json.loads((ROOT / 'fixtures/crash-retry.json').read_text())
        request = json.dumps({"request_id": "blocked", "model": model}) + "\n"
        proc = subprocess.run([sys.executable, "-B", "stream.py", *[]], cwd=ROOT,
                              input=request, text=True, capture_output=True, timeout=3)
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(json.loads(proc.stdout)["decision"], 'block')

    def test_no_input_fails_closed(self):
        proc = subprocess.run([sys.executable, "-B", "stream.py"], cwd=ROOT,
                              input=b"", capture_output=True, timeout=3)
        self.assertEqual((proc.returncode, proc.stdout), (2, b""))


if __name__ == "__main__":
    unittest.main()
