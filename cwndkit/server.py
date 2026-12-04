"""Loopback-only broker and deterministic fault-injection service."""

import asyncio
import hmac
import json
import time
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import asdict

from aiohttp import web

from .types import Job


@asynccontextmanager
async def listen(app, port=0):
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    try:
        site = web.TCPSite(runner, "127.0.0.1", port)
        await site.start()
        yield f"http://127.0.0.1:{runner.addresses[0][1]}"
    finally:
        await runner.cleanup()


def broker(client, secret: str):
    if not secret or not secret.isascii():
        raise ValueError("set CWNDKIT_BROKER_TOKEN to an ASCII secret")

    @web.middleware
    async def auth(request, handler):
        if not hmac.compare_digest(
            request.headers.get("Authorization", "").encode(),
            ("Bearer " + secret).encode(),
        ):
            raise web.HTTPUnauthorized()
        return await handler(request)

    app = web.Application(middlewares=[auth], client_max_size=client.config.max_bytes)

    async def submit(request):
        try:
            job = Job(**await request.json())
            result = await client.request(job)
        except (TypeError, ValueError, AttributeError):
            raise web.HTTPBadRequest(text="invalid job or conflicting ID") from None
        return web.json_response(asdict(result))

    async def status(request):
        return web.json_response(client.status())

    app.router.add_post("/jobs", submit)
    app.router.add_get("/status", status)
    return app


class Simulator:
    def __init__(self, schedule=((0, 8),), rpm=None, tpm=None):
        self.schedule, self.rpm, self.tpm = schedule, rpm, tpm
        self.start = None
        self.active = self.peak = self.finished = self.calls = 0
        self.usage: deque[tuple[float, int]] = deque()
        self.disconnected = asyncio.Event()
        self.app = web.Application()
        self.app.router.add_route("*", "/{tail:.*}", self.handle)

    async def handle(self, req):
        now = time.monotonic()
        if self.start is None:
            self.start = now
        cap = max((t, c) for t, c in self.schedule if t <= now - self.start)[1]
        q = req.query
        mode = q.get("fault", "")
        self.calls += 1
        tokens = int(q.get("tokens", "2"))
        while self.usage and now - self.usage[0][0] >= 60:
            self.usage.popleft()
        if self.active >= cap:
            mode = "concurrency"
        elif self.rpm and len(self.usage) >= self.rpm:
            mode = "rpm"
        elif self.tpm and sum(n for _, n in self.usage) + tokens > self.tpm:
            mode = "tpm"
        status, code = {
            "concurrency": (429, "concurrency_limit"),
            "rpm": (429, "rpm"),
            "tpm": (429, "tpm"),
            "auth": (401, "invalid_key"),
            "quota": (429, "insufficient_quota"),
            "server": (503, "busy"),
            "parameter": (400, "context_length_exceeded"),
        }.get(mode, (200, ""))
        headers = {"x-request-id": f"mock-{self.calls}"}
        if "retry_after" in q:
            headers["Retry-After"] = q["retry_after"]
        if status != 200:
            return web.json_response(
                {"error": {"code": code}}, status=status, headers=headers
            )
        self.active += 1
        self.peak = max(self.active, self.peak)
        self.usage.append((now, tokens))
        try:
            await asyncio.sleep(float(q.get("delay", ".025")))
            if mode == "reset":
                req.transport.abort()
                return web.Response()
            if mode == "invalid":
                return web.Response(text="{", content_type="application/json")
            chat = (
                await req.json()
                if req.method == "POST" and req.path == "/v1/chat/completions"
                else {}
            )
            if (
                chat.get("stream")
                or req.path.endswith("/sse")
                or mode
                in (
                    "truncate",
                    "heartbeat",
                    "detached",
                )
            ):
                resp = web.StreamResponse(
                    headers={**headers, "Content-Type": "text/event-stream"}
                )
                await resp.prepare(req)
                if mode == "heartbeat":
                    for _ in range(100):
                        await resp.write(b": ping\n\n")
                        await asyncio.sleep(0.025)
                payload = 'data: {"text":"你好"}\n\n'.encode()
                if chat:
                    chunk = {
                        "object": "chat.completion.chunk",
                        "choices": [{"index": 0, "delta": {"content": "hello"}}],
                    }
                    payload = ("data: " + json.dumps(chunk) + "\n\n").encode()
                await resp.write(payload[:16])
                await asyncio.sleep(float(q.get("gap", ".015")))
                await resp.write(payload[16:])
                if mode == "truncate":
                    req.transport.abort()
                elif mode == "detached":
                    await asyncio.sleep(0.25)
                    await resp.write(b"data: [DONE]\n\n")
                else:
                    await resp.write(
                        b'data: {"usage":{"total_tokens":2}}\n\ndata: [DONE]\n\n'
                    )
                return resp
            if chat:
                return web.json_response(
                    {
                        "object": "chat.completion",
                        "choices": [
                            {
                                "index": 0,
                                "message": {"role": "assistant", "content": "hello"},
                            }
                        ],
                        "usage": {"total_tokens": tokens},
                    },
                    headers=headers,
                )
            return web.json_response(
                {"ok": True, "usage": {"total_tokens": tokens}}, headers=headers
            )
        except (ConnectionError, AttributeError):
            self.disconnected.set()
            return web.Response()
        finally:
            self.active -= 1
            self.finished += 1
