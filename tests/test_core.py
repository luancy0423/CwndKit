import asyncio
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from pathlib import Path

import httpx

from cwndkit import (
    AdaptiveClient,
    Budget,
    Config,
    Job,
    ResourceKey,
    RetryPolicy,
    RequestResult,
)
from cwndkit.adapter import Adapter, events, retry_after
from cwndkit.control import Gate
from cwndkit.ledger import Ledger
from cwndkit.server import Simulator, broker, listen


def config(url="http://localhost", **kw):
    return Config(
        **dict(
            dict(
                base_url=url,
                database=":memory:",
                cooldown=0.01,
                interval=0.01,
                retry=RetryPolicy(1),
            ),
            **kw,
        )
    )


class ControlTests(unittest.IsolatedAsyncioTestCase):
    async def test_epoch_halving_probe_and_growth(self):
        db = Ledger(":memory:", Budget())
        self.addCleanup(db.close)
        now = [0.0]
        g = Gate(config(), db, lambda: now[0])
        j = Job("j")
        leases = [await g.acquire(j, 1) for _ in range(4)]
        waiting = asyncio.create_task(g.acquire(j, 1))
        await asyncio.sleep(0)
        now[0] = 1
        for lease in leases[:2]:
            g.release(j, lease, "business", 0.1)
        self.assertEqual(g.window("default/default/default").size, 5)
        for lease in leases[2:]:
            g.release(j, lease, "concurrency", 0.1)
        w = g.window("default/default/default")
        self.assertEqual((w.phase, w.size), ("cooldown", 2))
        now[0] += 1
        g.release(j, await waiting, "ok", 0.1)
        self.assertEqual(w.phase, "open")

    async def test_queue_fairness_and_overflow(self):
        async with AdaptiveClient(
            config(initial=1, strategy="fixed", queue=3)
        ) as client:
            order = []
            first = asyncio.Event()

            async def invoke(i, group):
                async def op():
                    order.append(i)
                    if i == 0:
                        await first.wait()
                    return i

                return await client.request(Job(str(i), group=group), operation=op)

            tasks = [
                asyncio.create_task(invoke(i, g))
                for i, g in enumerate(("a", "a", "a", "b"))
            ]
            await asyncio.sleep(0.025)
            self.assertEqual((await invoke(4, "a")).reason, "queue_full")
            first.set()
            await asyncio.gather(*tasks)
            self.assertLess(order.index(3), order.index(2))

    async def test_sse_framing(self):
        async def chunks():
            for byte in ": hb\r\ndata: 好\rdata: two\r\n\r\n".encode():
                yield bytes([byte])

        self.assertEqual(
            [v async for v in events(chunks(), 128)], [("message", "好\ntwo")]
        )

    def test_classifier(self):
        self.assertEqual(retry_after("7"), 7)
        self.assertGreater(
            retry_after(
                format_datetime(datetime.now(timezone.utc) + timedelta(seconds=10))
            ),
            8,
        )
        self.assertEqual(Adapter().classify(429, b"{}"), ("rate", "ambiguous 429"))


class TransportTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.sim = Simulator()
        self.url = await self.enterAsyncContext(listen(self.sim.app))

    async def test_json_invalid_and_redaction(self):
        async with AdaptiveClient(config(self.url)) as c:
            j = Job(
                "j",
                "/json?secret=DO_NOT_STORE",
                method="POST",
                body={"prompt": "DO_NOT_STORE"},
            )
            r = await c.request(j, validate=lambda _: False)
            self.assertEqual(r.reason, "business")
            self.assertEqual((await c.request(j)).attempts, 1)
            self.assertEqual(
                (await c.request(Job("bad", "/?fault=invalid"))).reason, "business"
            )
            self.assertNotIn("DO_NOT_STORE", "".join(c.ledger.db.iterdump()))

    async def test_headers_first_and_backpressure(self):
        async with AdaptiveClient(config(self.url, initial=1)) as c:
            first, release = asyncio.Event(), asyncio.Event()

            async def sink(_):
                first.set()
                await release.wait()
                return False

            t = asyncio.create_task(
                c.request(Job("s", "/sse?fault=detached", sse=True), on_event=sink)
            )
            await first.wait()
            row = c.ledger.db.execute(
                "select headers,first,ended from attempts"
            ).fetchone()
            self.assertTrue(row[0] <= row[1] and row[2] is None)
            t2 = asyncio.create_task(c.request(Job("json")))
            await asyncio.sleep(0.015)
            self.assertEqual((c.gate.active, len(c.gate.waiters)), (1, 1))
            release.set()
            r = await t
            self.assertTrue(r.partial)
            self.assertEqual((r.state, r.attempts), ("unknown", 1))
            self.assertGreater(self.sim.active, 0)
            self.assertEqual((await t2).state, "success")
            await asyncio.wait_for(self.sim.disconnected.wait(), 2)
            self.assertEqual(c.gate.active, 0)

    async def test_cancel_before_headers(self):
        async with AdaptiveClient(config(self.url)) as c:
            t = asyncio.create_task(c.request(Job("slow", "/?delay=.2")))
            while not self.sim.active:
                await asyncio.sleep(0.005)
            t.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t
            self.assertEqual(c.gate.active, 0)
            self.assertEqual(
                (await c.request(Job("slow", "/?delay=.2"))).state, "unknown"
            )

    async def test_sse_completion_and_faults(self):
        async with AdaptiveClient(config(self.url, deadline=0.35)) as c:
            self.assertIn(
                "你好", (await c.request(Job("ok", "/sse", sse=True))).data[0]
            )
            for fault in ("truncate", "heartbeat", "reset"):
                r = await c.request(Job(fault, "/sse?fault=" + fault, sse=True))
                self.assertEqual(r.state, "unknown")
            self.assertEqual(c.gate.active, 0)

    async def test_safe_retries_model_isolation(self):
        async with AdaptiveClient(config(self.url, retry=RetryPolicy(2, 0.01))) as c:
            a, b = ResourceKey(model="a"), ResourceKey(model="b")
            one, two = await asyncio.gather(
                c.request(Job("a", "/?fault=server", resource=a)),
                c.request(Job("b", resource=b)),
            )
            self.assertEqual((one.attempts, two.state), (2, "success"))
            r = await c.request(
                Job("post", "/?fault=server", method="POST", resource=b)
            )
            self.assertEqual((r.state, r.attempts), ("unknown", 1))

    async def test_auth_quota_resume(self):
        async with AdaptiveClient(config(self.url)) as c:
            for kind in ("auth", "quota"):
                r = await c.request(Job(kind, "/?fault=" + kind))
                self.assertTrue(r.reason.endswith("blocked"))
                self.assertEqual((await c.request(Job(kind + "2"))).attempts, 0)
                c.gate.resume("default/default")
                self.assertEqual((await c.request(Job(kind + "3"))).state, "success")

    async def test_broker_shared_budget_and_window(self):
        async with AdaptiveClient(
            config(self.url, initial=1, strategy="fixed", budget=Budget(3, 0))
        ) as c:
            async with listen(broker(c, "fixture")) as url:

                async def submit(i):
                    async with httpx.AsyncClient(base_url=url, trust_env=False) as peer:
                        resp = await peer.post(
                            "/jobs",
                            headers={"Authorization": "Bearer fixture"},
                            json={"id": str(i)},
                        )
                        return resp.json()

                rows = await asyncio.gather(*(submit(i) for i in (1, 1, 2, 3, 4, 5)))
                self.assertEqual(self.sim.calls, 3)
                self.assertEqual(self.sim.peak, 1)
                self.assertGreaterEqual(sum(r["reason"] == "budget" for r in rows), 2)
                self.assertEqual(c.status()["remaining_attempts"], 0)

    async def test_unresolved_callback(self):
        async with AdaptiveClient(config(deadline=0.03)) as c:
            release = asyncio.Event()

            async def op():
                try:
                    await asyncio.sleep(5)
                except asyncio.CancelledError:
                    await release.wait()

            r = await c.request(Job("custom"), operation=op)
            self.assertEqual((r.state, c.gate.active), ("unresolved", 1))
            release.set()
            await asyncio.gather(*c.background)
            self.assertEqual(
                (c.gate.active, (await c.request(Job("custom"))).state), (0, "unknown")
            )

    async def test_rate_and_token_budget(self):
        async with AdaptiveClient(
            config(self.url, rpm=1, queue_timeout=0.03, tpm=4, budget=Budget(tokens=4))
        ) as c:
            self.assertEqual(
                (await c.request(Job("ok", token_estimate=3))).state, "success"
            )
            self.assertEqual(
                (await c.request(Job("next", token_estimate=2))).reason, "queue_timeout"
            )
            self.assertEqual(
                (await c.request(Job("large", token_estimate=5))).reason,
                "token_estimate",
            )
            self.assertEqual(c.ledger.spend()["tokens"], 2)


class RecoveryTests(unittest.TestCase):
    def test_process_exit_boundaries(self):
        worker = """
import os,sys
from cwndkit import Budget, Job, RequestResult
from cwndkit.ledger import Ledger
db = Ledger(sys.argv[1],Budget(2,1))
j = Job('a')
db.register(j)
t,_ = db.reserve(j,2)
if sys.argv[2]!='reserved':
    db.mark(t,phase='sent')
if sys.argv[2]=='received':
    db.receipt(t,RequestResult('a','success','ok',1),'complete',3)
os._exit(19)
"""
        for phase, state in (
            ("reserved", "queued"),
            ("sent", "unknown"),
            ("received", "success"),
        ):
            with self.subTest(phase=phase), tempfile.TemporaryDirectory() as d:
                path = str(Path(d) / "ledger.sqlite")
                self.assertEqual(
                    subprocess.run(
                        [sys.executable, "-c", worker, path, phase]
                    ).returncode,
                    19,
                )
                db = Ledger(path, Budget(2, 1))
                try:
                    r = db.register(Job("a"))
                    self.assertEqual(r.state if r else "queued", state)
                    self.assertEqual(db.spend()["attempts"], int(phase != "reserved"))
                    token = db.db.execute("select token from attempts").fetchone()[0]
                    self.assertEqual(db.mark(token, reason="late"), 0)
                    with self.assertRaises(RuntimeError):
                        Ledger(path, Budget(2, 1))
                finally:
                    db.close()
