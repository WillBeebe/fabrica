"""Exercise both peer processes and the actual bootstrap locally, without SSH."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest

import run


class ExchangeTest(unittest.TestCase):
    def test_round_trip(self):
        env = dict(os.environ, GOWORK="off", GOTOOLCHAIN="local", CGO_ENABLED="0")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out = root / "evidence"
            out.mkdir()
            binary = root / "native"
            subprocess.run(["go", "build", "-trimpath", "-o", binary, "."],
                           cwd=run.HERE, env=env, check=True)
            src = Path(subprocess.check_output(
                ["go", "list", "-m", "-f", "{{.Dir}}", "github.com/WillBeebe/fabrica"],
                cwd=run.HERE, env=env, text=True).strip())
            (out / "src").symlink_to(src, target_is_directory=True)
            (root / "linux").symlink_to(binary)
            args = SimpleNamespace(local="alpha", remote="beta")
            command = [sys.executable, "-c", run.BOOTSTRAP, "beta", "alpha"]
            run.transfer(command, args, root, out, src)
            pin = hashlib.sha256((out / "pins.json").read_bytes()).hexdigest()
            verify = [binary, "verify"]
            result = json.loads(subprocess.check_output([*verify, pin], cwd=out))
            self.assertEqual(result["verdict"], "reproduced")
            self.assertTrue(result["files_compared"])
            self.assertNotEqual(subprocess.run([*verify, "0" * 64], cwd=out).returncode, 0)
            (out / "round-1/fabrica").write_bytes(b"altered")
            self.assertNotEqual(subprocess.run([*verify, pin], cwd=out).returncode, 0)


if __name__ == "__main__":
    unittest.main()
