"""Regression boundaries for elapsed time, quota signals and broker-owned leases."""

import asyncio
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import httpx
from aiohttp import web

from cwndkit import AdaptiveClient, Budget, Config, Job, RetryPolicy
from cwndkit.adapter import retry_after
from cwndkit.control import Gate
from cwndkit.ledger import Ledger
from cwndkit.server import broker, listen


class AdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def test_rollback_across_owner_restart(self):
        tick, wall = [40.0], [10000.0]
        clock = SimpleNamespace(monotonic=lambda: tick[0], time=lambda: wall[0])
        with tempfile.TemporaryDirectory() as tmp, patch("cwndkit.clock.time", clock):
            path = str(Path(tmp) / "db")
            job = Job("limited", token_estimate=4)
            cfg = Config(database=path, rpm=1, tpm=4)
            ledger = Ledger(path, Budget())
            ledger.register(job)
            expires = ledger.deadline(job.id, 75)
            token, _ = ledger.reserve(job, 1)
            ledger.mark(token, phase="sent")
            ledger.close()
            tick[0] += 15
            wall[0] -= 9000
            ledger = Ledger(path, Budget())
            try:
                gate = Gate(cfg, ledger, clock.monotonic)
                self.assertEqual(expires - ledger.clock.now(), 60)
                self.assertFalse(gate.allowed(job))
                tick[0] += 44.9
                self.assertFalse(gate.allowed(job))
                tick[0] += 0.2
                self.assertTrue(gate.allowed(job))
                self.assertEqual(ledger.status()["p95"], 15)
            finally:
                ledger.close()

    async def test_sparse_demand_and_idle_decay(self):
        ledger = Ledger(":memory:", Budget())
        self.addCleanup(ledger.close)
        tick = [0.0]
        gate = Gate(
            Config(initial=4, interval=1, min_samples=1, idle_decay=10),
            ledger,
            lambda: tick[0],
        )
        job = Job("sparse")
        a, m = job.resource.scopes()
        gate.window(a).size = 1
        model = gate.window(m)
        model.size = 12
        for _ in range(3):
            lease = await gate.acquire(job, 1)
            queued = asyncio.create_task(gate.acquire(job, 1))
            await asyncio.sleep(0)
            tick[0] += 2
            gate.release(job, lease, "ok", 0.1)
            self.assertEqual(model.size, 12)
            gate.release(job, await queued, "ok", 0.1)
            gate.window(a).size = 1
        tick[0] += 11
        lease = await gate.acquire(job, 1)
        self.assertEqual((model.size, model.reason), (4, "idle decay"))
        gate.release(job, lease, "ok", 0.1)

    async def test_managed_httpx_info_and_retained_headers(self):
        from cwndkit.privacy import scrub
        from cwndkit.server import Simulator

        async with (
            listen(Simulator().app) as url,
            AdaptiveClient(Config(database=":memory:", base_url=url)) as client,
        ):
            with self.assertNoLogs("httpx", level="INFO"):
                await client.request(Job("secret", "/private-prompt?api_key=hidden"))
        value = scrub(
            {"Proxy-Authorization": "Basic hidden", "msg": "X-API-Key: hidden"}
        )
        self.assertNotIn("hidden", str(value))

    async def test_billing_codes_block_siblings(self):
        for code in (
            "insufficient_quota",
            "credit_balance_exhausted",
            "enforced_spend_limit_reached",
        ):

            async def reject(req):
                return web.json_response(
                    {"error": {"code": "generic", "type": code}},
                    status=429,
                    headers={"retry-after-ms": "200"},
                )

            mock = web.Application()
            mock.router.add_get("/", reject)
            async with (
                listen(mock) as url,
                AdaptiveClient(
                    Config(database=":memory:", base_url=url, retry=RetryPolicy(4))
                ) as client,
            ):
                first = await client.request(Job("first"))
                sibling = await client.request(Job("second"))
                self.assertEqual(
                    (first.reason, first.attempts, sibling.attempts),
                    ("quota_blocked", 1, 0),
                )
                self.assertEqual(client.ledger.spend()["retries"], 0)

    async def test_retry_after_floor_outlives_congestion_wave(self):
        self.assertEqual(retry_after("2", "3500"), 3.5)
        self.assertEqual(retry_after("4", "3500"), 4)
        ledger = Ledger(":memory:", Budget())
        self.addCleanup(ledger.close)
        tick = [0.0]
        gate = Gate(Config(strategy="fixed"), ledger, lambda: tick[0])
        j = Job("j")
        first, second = await gate.acquire(j, 1), await gate.acquire(j, 1)
        gate.release(j, first, "concurrency", 0.1, 2)
        tick[0] += 1
        gate.release(j, second, "concurrency", 0.1, 4)
        tick[0] = 4.99
        self.assertFalse(gate.allowed(j))
        tick[0] = 5
        self.assertTrue(gate.allowed(j))

    async def test_killed_submitter_lease_expires(self):
        entered, finish = asyncio.Event(), asyncio.Event()

        async def hang(request):
            entered.set()
            await finish.wait()
            return web.Response()

        upstream = web.Application()
        upstream.router.add_get("/hang", hang)
        script = """import sys, urllib.request
req=urllib.request.Request(sys.argv[1]+"/jobs",data=b'{"id":"lost","path":"/hang"}',headers={"Authorization":"Bearer fixture","Content-Type":"application/json"})
urllib.request.urlopen(req).read()
"""
        async with (
            listen(upstream) as url,
            AdaptiveClient(
                Config(
                    base_url=url,
                    database=":memory:",
                    initial=1,
                    lease_ttl=2,
                    deadline=60,
                    retry=RetryPolicy(1),
                )
            ) as client,
        ):
            async with listen(broker(client, "fixture")) as addr:
                proc = await asyncio.create_subprocess_exec(
                    sys.executable, "-c", script, addr
                )
                try:
                    await asyncio.wait_for(entered.wait(), 8)
                    self.assertEqual(client.gate.active, 1)
                    proc.kill()
                    await proc.wait()
                    async with asyncio.timeout(8):
                        while client.gate.active:
                            await asyncio.sleep(0.01)
                    row = client.ledger.db.execute(
                        "select phase,local_closed,lease_expires-started,remote from attempts"
                    ).fetchone()
                    self.assertEqual(
                        (row[0], row[1], row[3]), ("closed", 1, "unconfirmed")
                    )
                    self.assertAlmostEqual(row[2], 2, delta=0.1)
                    self.assertEqual(client.status()["jobs"], {"unknown": 1})
                    async with httpx.AsyncClient(trust_env=False) as peer:
                        response = await peer.post(
                            addr + "/jobs",
                            json={"id": "next"},
                            headers={"Authorization": "Bearer fixture"},
                        )
                        self.assertEqual(response.json()["attempts"], 1)
                finally:
                    finish.set()
                    if proc.returncode is None:
                        proc.kill()
                        await proc.wait()
