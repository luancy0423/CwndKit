import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cwndkit import AdaptiveClient, Budget, Config, Job, RetryPolicy
from cwndkit.adapter import Adapter
from cwndkit.server import Simulator, listen


class Boundaries(unittest.IsolatedAsyncioTestCase):
    async def test_ungated_payload_and_replay_flag_rejected(self):
        for bad in (
            {"path": "https://outside.invalid/json"},
            {"path": "//outside.invalid"},
            {"replay_safe": "false"},
            {"token_estimate": -3},
        ):
            with self.assertRaises(ValueError):
                Job("id", **bad)

    async def test_persisted_rate_usage_and_recovery(self):
        with tempfile.TemporaryDirectory() as directory:
            async with listen(Simulator().app) as url:
                cfg = Config(
                    base_url=url,
                    database=str(Path(directory) / "test.sqlite"),
                    rpm=1,
                    queue_timeout=0.05,
                )
                async with AdaptiveClient(cfg) as c:
                    self.assertEqual((await c.request(Job("first"))).state, "success")
                async with AdaptiveClient(cfg) as c:
                    self.assertEqual(
                        (await c.request(Job("next"))).reason, "queue_timeout"
                    )
                    self.assertEqual(c.status()["budget"]["attempts"], 1)

    async def test_token_contention_and_cost(self):
        async with listen(Simulator().app) as url:
            cfg = Config(
                base_url=url,
                database=":memory:",
                budget=Budget(tokens=4, prices_per_million={"default": 2}),
            )
            async with AdaptiveClient(cfg) as c:
                rows = await asyncio.gather(
                    *(c.request(Job(str(i), token_estimate=2)) for i in range(12))
                )
                self.assertEqual(sum(r.state == "success" for r in rows), 2)
                self.assertEqual(c.status()["estimated_cost"]["default"], 0.000008)
                self.assertEqual(c.status()["remaining_tokens"], 0)

    async def test_retry_after_suppresses_late_replay(self):
        async with listen(Simulator().app) as url:
            cfg = Config(
                base_url=url, database=":memory:", deadline=0.5, retry=RetryPolicy(4)
            )
            async with AdaptiveClient(cfg) as c:
                r = await c.request(Job("x", "/json?fault=rpm&retry_after=10"))
                self.assertEqual((r.reason, r.attempts), ("rate", 1))
                self.assertEqual(
                    c.status()["windows"]["default/default"]["phase"], "cooldown"
                )

    async def test_simulated_tpm_and_rpm(self):
        for sim, reason in (
            (Simulator(rpm=1), "provider rate code"),
            (Simulator(tpm=3), "provider rate code"),
        ):
            async with listen(sim.app) as url:
                async with AdaptiveClient(
                    Config(base_url=url, database=":memory:", retry=RetryPolicy(1))
                ) as c:
                    await c.request(Job("first"))
                    r = await c.request(Job("limit"))
                    self.assertEqual(r.reason, "rate")
                    self.assertEqual(
                        c.ledger.db.execute(
                            "select basis from attempts where http=429"
                        ).fetchone()[0],
                        reason,
                    )

    async def test_retention_and_secret_scrubbing(self):
        cfg = Config(
            database=":memory:", retain_results=True, credential_env="CWNDKIT_FIXTURE"
        )
        with patch.dict("os.environ", CWNDKIT_FIXTURE="test-value-not-a-key"):
            async with AdaptiveClient(cfg) as c:

                async def op():
                    return {
                        "authorization": "Bearer hidden",
                        "url": "https://example.invalid/?q=hidden",
                        "text": "test-value-not-a-key",
                    }

                j = Job("cached")
                live = await c.request(j, operation=op)
                self.assertIn("hidden", live.data["url"])
                self.assertNotIn("hidden", json.dumps((await c.request(j)).data))
                self.assertNotIn(
                    "test-value-not-a-key", "".join(c.ledger.db.iterdump())
                )

    async def test_body_and_header_timeouts(self):
        async with listen(Simulator().app) as url:
            for j, kw in (
                (Job("headers", "/?delay=.3"), {"headers_timeout": 0.07}),
                (Job("idle", "/sse?gap=.25", sse=True), {"idle_timeout": 0.1}),
                (Job("size", "/json"), {"max_bytes": 5}),
            ):
                async with AdaptiveClient(
                    Config(
                        database=":memory:", base_url=url, retry=RetryPolicy(1), **kw
                    )
                ) as c:
                    r = await c.request(j)
                    self.assertEqual(r.state, "unknown")
                    self.assertEqual(c.gate.active, 0)
                    self.assertEqual(
                        c.ledger.db.execute(
                            "select local_closed from attempts"
                        ).fetchone()[0],
                        1,
                    )

    async def test_raw_http_and_credential_provider(self):
        from aiohttp import web

        seen = []

        async def accept(request):
            seen.append(
                (
                    await request.text(),
                    request.headers["Content-Type"],
                    request.headers["Authorization"],
                )
            )
            return web.Response(text="accepted")

        app = web.Application()
        app.router.add_post("/text", accept)
        async with listen(app) as url:
            async with AdaptiveClient(
                Config(base_url=url, database=":memory:"),
                credential_provider=lambda _: "fixture",
            ) as c:
                r = await c.request(
                    Job(
                        "plain",
                        "/text",
                        "POST",
                        content="raw",
                        content_type="text/plain",
                    )
                )
                self.assertEqual(r.data, "accepted")
                self.assertEqual(seen, [("raw", "text/plain", "Bearer fixture")])
                self.assertNotIn("Bearer fixture", "".join(c.ledger.db.iterdump()))

    def test_first_content(self):
        adapter = Adapter()
        self.assertFalse(
            adapter.has_content({"choices": [{"delta": {"role": "assistant"}}]})
        )
        self.assertTrue(
            adapter.has_content({"choices": [{"delta": {"content": "hi"}}]})
        )
