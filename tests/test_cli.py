"""Run the real CLI against a listening upstream, including manifest replay."""

import asyncio
import json
import sys
import tempfile
import unittest
from pathlib import Path

from cwndkit.server import Simulator, listen


class CliTest(unittest.IsolatedAsyncioTestCase):
    async def test_quickstart_manifest(self):
        async def invoke(*args):
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "cwndkit",
                "--config",
                str(cfg),
                *args,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, err = await process.communicate()
            self.assertEqual(process.returncode, 0, err.decode(errors="replace"))
            return stdout.decode()

        sim = Simulator()
        with tempfile.TemporaryDirectory() as d:
            base = Path(d)
            cfg = base / "config.json"
            await invoke("init")
            async with listen(sim.app) as url:
                settings = json.loads(cfg.read_text())
                settings.update(base_url=url, database=str(base / "ledger.sqlite"))
                cfg.write_text(json.dumps(settings))
                tasks = base / "jobs.jsonl"
                tasks.write_text(
                    '{"id":"one"}\n{"id":"two","path":"/sse","sse":true}\n'
                )
                for cmd in ("run", "recover"):
                    results = [
                        json.loads(line)
                        for line in (await invoke(cmd, str(tasks))).splitlines()
                    ]
                    self.assertTrue(all("data" not in row for row in results))
                    self.assertEqual(
                        [r["state"] for r in results], ["success", "success"]
                    )
                self.assertEqual(sim.calls, 2)
                status = json.loads(await invoke("status"))
                self.assertEqual(status["budget"]["attempts"], 2)
                report = base / "diagnostics.json"
                await invoke("diagnose", "--out", str(report))
                self.assertEqual(len(json.loads(report.read_text())["attempt_log"]), 2)
