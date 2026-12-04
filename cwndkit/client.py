"""Async SDK. Event callbacks are awaited inline for bounded backpressure."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import random
import re
import time
from collections.abc import Awaitable, Callable
from dataclasses import replace
from typing import Any

import httpx

from .adapter import Adapter, events, retry_after
from .control import AdmissionError, Gate
from .ledger import Ledger
from .privacy import managed_send, scrub
from .types import Config, Job, RequestResult, ResourceKey


class Fault(Exception):
    def __init__(self, reason, basis, unknown=False, after=0.0):
        self.reason, self.basis, self.unknown, self.after = (
            reason,
            basis,
            unknown,
            after,
        )
        super().__init__(reason)


class AdaptiveClient:
    def __init__(
        self,
        config: Config | None = None,
        *,
        adapter: Adapter | None = None,
        credential_provider: Callable[[ResourceKey], str] | None = None,
        seed=None,
    ):
        self.config = config or Config()
        self.adapter = adapter or Adapter()
        self.credential_provider = credential_provider
        self.ledger = Ledger(self.config.database, self.config.budget)
        self.gate = Gate(self.config, self.ledger)
        self.http = httpx.AsyncClient(
            base_url=self.config.base_url,
            trust_env=False,
            limits=httpx.Limits(max_connections=self.gate.cap),
            timeout=httpx.Timeout(
                self.config.idle_timeout, connect=self.config.headers_timeout
            ),
        )
        self.random = random.Random(seed)
        self.running: dict[str, asyncio.Future[RequestResult]] = {}
        self.background: set[asyncio.Task[None]] = set()
        self.heartbeat: asyncio.Task[None] | None = None

    async def __aenter__(self):
        async def heartbeat():
            while True:
                self.ledger.beat()
                await asyncio.sleep(5)

        self.heartbeat = asyncio.create_task(heartbeat())
        return self

    async def __aexit__(self, *exc):
        if self.background:
            await asyncio.gather(*self.background, return_exceptions=True)
        if self.heartbeat:
            self.heartbeat.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.heartbeat
        await self.http.aclose()
        self.ledger.close()

    def status(self) -> dict:
        return dict(
            self.ledger.status(),
            in_flight=self.gate.active,
            waiting=len(self.gate.waiters),
        )

    async def request(
        self,
        job: Job,
        *,
        validate: Callable[[Any], bool] | None = None,
        on_event: Callable[[str], Awaitable[bool | None]] | None = None,
        operation: Callable[[], Awaitable[Any]] | None = None,
    ) -> RequestResult:
        existing = self.ledger.register(job)
        if existing:
            return existing
        if job.id in self.running:
            return await asyncio.shield(self.running[job.id])
        future = asyncio.get_running_loop().create_future()
        self.running[job.id] = future
        try:
            result = await self._run(job, validate, on_event, operation)
            future.set_result(result)
            return result
        finally:
            if not future.done():
                future.cancel()
            del self.running[job.id]

    async def _http(self, job, token, on_event, meta):
        cfg = self.config
        headers = {}
        if self.credential_provider or cfg.credential_env:
            try:
                key = (
                    self.credential_provider(job.resource)
                    if self.credential_provider
                    else os.environ.get(cfg.credential_env or "")
                )
            except Exception:
                raise Fault(
                    "credential_blocked", "credential provider failed"
                ) from None
            meta["credential"] = key
            if not key:
                raise Fault(
                    "credential_blocked", "credential environment variable missing"
                )
            headers["Authorization"] = "Bearer " + key
        if job.content_type:
            headers["Content-Type"] = job.content_type
        req = self.http.build_request(
            job.method, job.path, json=job.body, content=job.content, headers=headers
        )
        async with asyncio.timeout(cfg.headers_timeout):
            context = managed_send.set(True)
            try:
                response = await self.http.send(req, stream=True)
            finally:
                managed_send.reset(context)
        try:
            rid = response.headers.get("x-request-id", "")
            self.ledger.mark(
                token,
                headers=self.ledger.clock.now(),
                http=response.status_code,
                request_id=(
                    scrub(
                        rid,
                        meta.get("credential"),
                    )
                    if re.fullmatch(r"[\w.-]{1,100}", rid)
                    else None
                ),
            )
            chunks = response.aiter_bytes()
            if not response.is_success:
                body = bytearray()
                async for chunk in chunks:
                    body.extend(chunk[: 4096 - len(body)])
                    if len(body) >= 4096:
                        break
                reason, basis = self.adapter.classify(response.status_code, bytes(body))
                raise Fault(
                    reason,
                    basis,
                    reason == "server",
                    retry_after(
                        response.headers.get("retry-after"),
                        response.headers.get("retry-after-ms"),
                    ),
                )
            if job.sse:
                data: list[str] = []
                size = 0
                async for kind, event in events(chunks, cfg.max_bytes):
                    if kind == "error":
                        raise Fault("incomplete", "SSE error event", True)
                    if self.adapter.complete(event):
                        return data if on_event is None else None
                    try:
                        obj = json.loads(event)
                    except ValueError:
                        obj = None
                    if isinstance(obj, dict) and "error" in obj:
                        raise Fault("incomplete", "provider stream error", True)
                    self._usage(obj, meta)
                    if not meta["first"] and self.adapter.has_content(obj):
                        self.ledger.mark(token, first=self.ledger.clock.now())
                        meta["first"] = True
                    if on_event:
                        if not meta["partial"]:
                            self.ledger.mark(token, delivered=1)
                        meta["partial"] = True
                        if await on_event(event) is False:
                            raise Fault("incomplete", "consumer closed", True)
                    else:
                        size += len(event.encode()) + 1
                        if size > cfg.max_bytes:
                            raise Fault("incomplete", "buffer limit", True)
                        data.append(event)
                raise Fault("incomplete", "EOF before terminal event", True)
            body = bytearray()
            async for chunk in chunks:
                if len(body) + len(chunk) > cfg.max_bytes:
                    raise Fault("incomplete", "buffer limit", True)
                body.extend(chunk)
            if "json" in response.headers.get("content-type", ""):
                try:
                    obj = json.loads(body)
                except ValueError:
                    raise Fault("business", "invalid JSON") from None
                self._usage(obj, meta)
                return obj
            return body.decode(response.encoding or "utf8", errors="replace")
        finally:
            await response.aclose()

    @staticmethod
    def _usage(obj, meta):
        if isinstance(obj, dict) and isinstance(obj.get("usage"), dict):
            n = obj["usage"].get("total_tokens")
            if type(n) is int and n >= 0:
                meta["usage"] = n

    async def _run(self, job, validate, on_event, operation):
        cfg = self.config
        deadline = (
            time.monotonic()
            + self.ledger.deadline(job.id, cfg.deadline)
            - self.ledger.clock.now()
        )
        n = 0
        last = self.ledger.previous(job.id)
        eligible = self.ledger.db.execute(
            "select eligible from jobs where id=?", (job.id,)
        ).fetchone()[0]
        if eligible > self.ledger.clock.now():
            await asyncio.sleep(
                max(
                    0,
                    min(
                        eligible - self.ledger.clock.now(), deadline - time.monotonic()
                    ),
                )
            )
        while True:
            try:
                lease = await self.gate.acquire(
                    job, min(cfg.queue_timeout, deadline - time.monotonic())
                )
            except AdmissionError as exc:
                result = last or RequestResult(job.id, "failed", str(exc), n)
                if str(exc) != "queue_full":
                    self.ledger.terminal(result)
                return result
            start = time.monotonic()
            token, n = self.ledger.reserve(job, cfg.retry.attempts)
            if token is None:
                self.gate.release(job, lease, "budget", 0)
                result = last or RequestResult(job.id, "failed", "budget", n)
                self.ledger.terminal(result)
                return result
            task = None
            meta = dict(
                first=False,
                partial=False,
                usage=None,
                credential=(
                    os.environ.get(cfg.credential_env) if cfg.credential_env else None
                ),
            )
            fault = None
            data = None
            cancelled = False
            expires = (
                min(deadline, start + cfg.lease_ttl)
                if cfg.lease_ttl is not None
                else deadline
            )
            self.ledger.mark(
                token,
                phase="sent",
                lease_expires=self.ledger.clock.now()
                + max(0, expires - time.monotonic()),
            )
            managed = None
            try:
                async with asyncio.timeout_at(
                    asyncio.get_running_loop().time()
                    + max(0, expires - time.monotonic())
                ):
                    if operation:
                        task = asyncio.create_task(operation())
                        data = await asyncio.shield(task)
                        self._usage(data, meta)
                    else:
                        managed = asyncio.create_task(
                            self._http(job, token, on_event, meta)
                        )
                        data = await asyncio.shield(managed)
                    if validate:
                        try:
                            valid = validate(data)
                        except Exception:
                            valid = False
                        if not valid:
                            raise Fault("business", "application validator")
            except Fault as exc:
                fault = exc
            except asyncio.CancelledError:
                fault, cancelled = Fault("cancelled", "caller cancelled", True), True
            except (httpx.HTTPError, TimeoutError, UnicodeError, ValueError) as exc:
                fault = Fault(
                    "incomplete" if meta["first"] or job.sse else "network",
                    type(exc).__name__,
                    True,
                )
            except Exception as exc:
                fault = Fault("callback", type(exc).__name__, True)
            if managed and not managed.done():
                managed.cancel()
                await asyncio.gather(managed, return_exceptions=True)
            if task and not task.done():
                task.cancel()
                self.ledger.mark(
                    token, phase="unresolved", basis="callback cancellation pending"
                )
                result = RequestResult(job.id, "unresolved", "callback_pending", n)
                self.ledger.terminal(result)

                async def settle():
                    await asyncio.gather(task, return_exceptions=True)
                    self.ledger.finish(
                        token,
                        RequestResult(job.id, "unknown", "callback_ended", n),
                        "local coroutine ended",
                        None,
                    )
                    self.gate.release(job, lease, "cancelled", time.monotonic() - start)

                pending = asyncio.create_task(settle())
                self.background.add(pending)
                pending.add_done_callback(self.background.discard)
                if cancelled:
                    raise asyncio.CancelledError
                return result
            reason = fault.reason if fault else "ok"
            result = RequestResult(
                job.id,
                ("unknown" if fault.unknown else "failed") if fault else "success",
                reason,
                n,
                data,
                bool(meta["partial"]) if fault else False,
            )
            backoff = max(
                fault.after if fault else 0,
                self.random.uniform(
                    0, min(cfg.retry.cap, cfg.retry.base * 2 ** min(n - 1, 32))
                ),
            )
            safe = job.replay_safe or job.method in ("GET", "HEAD")
            retry = (
                fault
                and reason not in ("credential_blocked", "quota_blocked")
                and safe
                and reason in cfg.retry.retryable
                and not meta["partial"]
                and n < cfg.retry.attempts
                and time.monotonic() + backoff < deadline
            )
            durable = None
            if cfg.retain_results:
                try:
                    durable = scrub(
                        json.loads(json.dumps(result.data)),
                        meta.get("credential"),
                    )
                except (TypeError, ValueError):
                    durable = None
            self.ledger.finish(
                token,
                replace(result, data=durable),
                fault.basis if fault else "complete response",
                meta["usage"],
                retry,
                self.ledger.clock.now() + backoff if retry else 0,
            )
            self.gate.release(
                job,
                lease,
                reason,
                time.monotonic() - start,
                fault.after if fault else 0,
            )
            if cancelled:
                raise asyncio.CancelledError
            if not retry:
                return result
            last = replace(result, data=None)
            await asyncio.sleep(backoff)
