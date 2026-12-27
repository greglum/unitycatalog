import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


class TestClientRunner(unittest.TestCase):
    def test_setup_failure_stops_before_pytest(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            client = root / "clients/python"
            (client / "target").mkdir(parents=True)
            runner = shutil.copy(Path(__file__).parents[1] / "run-tests.sh", client)
            tools = root / "build"
            tools.mkdir()
            for name in ("sbt", "uv"):
                tool = tools / name
                tool.write_text('#!/bin/sh\necho "$1"\nif [ "$1" = "$FAIL" ]; then exit 23; fi\n')
                tool.chmod(0o755)

            steps = ["pythonClient/generate", "buildSampleDatabase", "sync", "pip", "run"]
            for i, step in enumerate(steps + [""]):
                with self.subTest(step=step):
                    env = dict(os.environ, PATH=f"{tools}:{os.defpath}", FAIL=step)
                    result = subprocess.run(
                        [runner], cwd=root, env=env, capture_output=True, text=True
                    )
                    self.assertEqual(result.returncode == 0, not step, result.stderr)
                    self.assertEqual(result.stdout.splitlines(), steps[: i + 1])
