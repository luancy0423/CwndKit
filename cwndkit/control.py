"""Event-loop local hierarchical window controller."""

import asyncio
import json
import math
import time
import sys
from collections import deque
from dataclasses import dataclass, field


class AdmissionError(Exception):
    pass


@dataclass
class Window:
    size: int
    since: float
    active: int = 0
    generation: int = 0
    phase: str = "open"
    until: float = 0
    reason: str = "initial"
    successes: int = 0
    failures: int = 0
    delays: dict = field(default_factory=dict)
    previous: dict = field(default_factory=dict)
    throughput: float = 0
    peak: int = 0
    idle_since: float = 0
    waited: float = 0


def capacity(cfg):
    cap = min(cfg.pool, cfg.max_concurrency or cfg.pool)
    if sys.platform != "win32":
        try:
            import resource

            soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
            if soft > 0:
                cap = min(cap, max(1, (soft - 32) // 2))
        except ImportError:
            pass
        try:
            import os

            available = os.sysconf("SC_AVPHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
            cap = min(cap, max(1, available // (2 * cfg.max_bytes)))
        except (AttributeError, OSError, ValueError):
            pass
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes

        class MemoryStatus(ctypes.Structure):
            _fields_ = [("length", wintypes.DWORD), ("load", wintypes.DWORD)] + [
                (key, ctypes.c_ulonglong)
                for key in (
                    "total",
                    "available",
                    "page",
                    "free_page",
                    "virtual",
                    "free_virtual",
                    "extended",
                )
            ]

        status = MemoryStatus()
        status.length = ctypes.sizeof(status)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            cap = min(cap, max(1, status.available // (2 * cfg.max_bytes)))
    return cap


class Gate:
    def __init__(self, config, ledger, clock=time.monotonic):
        self.cfg, self.ledger, self.clock = config, ledger, clock
        self.cap = capacity(config)
        self.windows = {}
        self.waiters = []
        self.groups: deque[str] = deque()
        self.rates: dict[str, deque[tuple[float, int]]] = {}
        if config.rpm or config.tpm:
            for scope, started, estimate in ledger.db.execute(
                "select scope,started,estimate from attempts where phase!='unused' and started>? order by started",
                (self.ledger.clock.now() - 60,),
            ):
                self.rates.setdefault(scope, deque()).append(
                    (clock() - max(0, self.ledger.clock.now() - started), estimate)
                )
        self.active = 0
        self.timer = None

    def window(self, key):
        if key not in self.windows:
            w = Window(min(self.cfg.initial, self.cap), self.clock())
            row = self.ledger.db.execute(
                "select snapshot from windows where scope=?", (key,)
            ).fetchone()
            if row:
                old = json.loads(row[0])
                w.size, w.phase, w.reason = (
                    min(old["window"], self.cap),
                    old["phase"],
                    old["reason"],
                )
                w.until = self.clock() + max(
                    0, old.get("resume_at", 0) - self.ledger.clock.now()
                )
                w.idle_since = self.clock() - max(
                    0,
                    self.ledger.clock.now()
                    - old.get("last_activity", self.ledger.clock.now()),
                )
            else:
                w.idle_since = self.clock()
            self.windows[key] = w
        return self.windows[key]

    def save(self, key, change=False):
        w = self.windows[key]
        snapshot = dict(
            window=w.size,
            in_flight=w.active,
            phase=w.phase,
            reason=w.reason,
            last_activity=self.ledger.clock.now()
            - (max(0, self.clock() - w.idle_since) if w.active == 0 else 0),
            samples=w.successes + w.failures,
            queue_wait_seconds=w.waited,
            waiting=sum(key in j.resource.scopes() for _, j, _ in self.waiters),
            resume_at=self.ledger.clock.now() + max(0, w.until - self.clock()),
        )
        with self.ledger.db:
            self.ledger.db.execute(
                "insert or replace into windows values(?,?)",
                (key, json.dumps(snapshot)),
            )
            if change:
                self.ledger.db.execute(
                    "insert into changes values(?,?,?,?,?)",
                    (
                        self.ledger.clock.now(),
                        key,
                        w.size,
                        w.reason,
                        snapshot["samples"],
                    ),
                )

    def allowed(self, job):
        now = self.clock()
        keys = job.resource.scopes()
        for key in keys:
            w = self.window(key)
            if (
                not w.active
                and self.cfg.strategy != "fixed"
                and now - w.idle_since >= self.cfg.idle_decay
            ):
                w.size = min(w.size, self.cfg.initial)
                w.peak = w.successes = w.failures = 0
                w.since = w.idle_since = now
                w.previous.clear()
                w.delays.clear()
                w.throughput = w.waited = 0
                w.reason = "idle decay"
                self.save(key, True)
            if w.phase.endswith("blocked"):
                return True  # Wake and return a terminal admission decision.
            if w.phase == "cooldown" and now >= w.until:
                w.phase, w.reason = "probe", "half-open probe"
                self.save(key, True)
            if w.phase == "cooldown" or w.active >= (
                1 if w.phase == "probe" else w.size
            ):
                return False
        usage = self.rates.setdefault(keys[0], deque())
        while usage and now - usage[0][0] >= 60:
            usage.popleft()
        return (
            self.active < self.cap
            and (not self.cfg.rpm or len(usage) < self.cfg.rpm)
            and (
                not self.cfg.tpm
                or sum(n for _, n in usage) + job.token_estimate <= self.cfg.tpm
            )
        )

    def _remove(self, entry):
        self.waiters.remove(entry)
        group = entry[1].group
        if all(j.group != group for _, j, _ in self.waiters):
            self.groups.remove(group)

    def dispatch(self):
        if self.timer:
            self.timer.cancel()
            self.timer = None
        while self.waiters and self.active < self.cap:
            seen = set()
            chosen = None
            for group in self.groups:
                for entry in self.waiters:
                    future, job, _ = entry
                    signature = (job.resource, job.token_estimate)
                    if job.group != group or future.done() or signature in seen:
                        continue
                    seen.add(signature)
                    if self.allowed(job):
                        chosen = entry
                        break
                if chosen:
                    break
            if chosen is None:
                # A cooldown or rolling rate bucket can expire without another completion.
                self.timer = asyncio.get_running_loop().call_later(0.05, self.dispatch)
                return
            future, job, arrived = chosen
            self._remove(chosen)
            if job.group in self.groups:
                self.groups.remove(job.group)
                self.groups.append(job.group)
            keys = job.resource.scopes()
            blocked = next(
                (
                    self.window(k).phase
                    for k in keys
                    if self.window(k).phase.endswith("blocked")
                ),
                None,
            )
            if blocked:
                future.set_exception(AdmissionError(blocked))
                continue
            for key in keys:
                w = self.window(key)
                w.active += 1
                w.peak = max(w.peak, w.active)
                w.waited = max(w.waited, self.clock() - arrived)
                self.save(key)
            self.active += 1
            self.ledger.live(self.active, len(self.waiters))
            if self.cfg.rpm or self.cfg.tpm:
                self.rates[keys[0]].append((self.clock(), job.token_estimate))
            future.set_result({key: self.window(key).generation for key in keys})

    async def acquire(self, job, timeout):
        if self.cfg.tpm and not 0 < job.token_estimate <= self.cfg.tpm:
            raise AdmissionError("token_estimate")
        if len(self.waiters) >= self.cfg.queue:
            raise AdmissionError("queue_full")
        if timeout <= 0:
            raise AdmissionError("deadline")
        future = asyncio.get_running_loop().create_future()
        entry = (future, job, self.clock())
        self.waiters.append(entry)
        if job.group not in self.groups:
            self.groups.append(job.group)
        self.dispatch()
        self.ledger.live(self.active, len(self.waiters))
        try:
            async with asyncio.timeout(timeout):
                return await future
        except TimeoutError:
            if future.done() and not future.cancelled() and future.exception() is None:
                self.release(job, future.result(), "cancelled", 0)
            raise AdmissionError("queue_timeout") from None
        except asyncio.CancelledError:
            if future.done() and not future.cancelled() and future.exception() is None:
                self.release(job, future.result(), "cancelled", 0)
            raise
        finally:
            if entry in self.waiters:
                self._remove(entry)
                self.dispatch()
                self.ledger.live(self.active, len(self.waiters))

    def release(self, job, lease, reason, duration, delay=0):
        self.active -= 1
        self.ledger.live(self.active, len(self.waiters))
        now = self.clock()
        account, model = job.resource.scopes()
        for key, generation in lease.items():
            w = self.window(key)
            w.active -= 1
            if w.active == 0:
                w.idle_since = now
            if w.phase.endswith("blocked"):
                self.save(key)
                continue
            affected = (key == account and reason == "rate") or (
                key == model
                and reason in ("concurrency", "server", "incomplete", "network")
            )
            if affected and delay > 0:
                w.until = max(w.until, now + delay)
                w.phase = "cooldown"
            if reason in ("quota_blocked", "credential_blocked") and key == account:
                w.phase, w.reason = reason, reason
                self.save(key, True)
            elif (
                (
                    reason in ("concurrency", "network", "server", "incomplete")
                    and key == model
                )
                or (reason == "rate" and key == account)
            ) and generation == w.generation:
                if self.cfg.strategy != "fixed" or reason == "rate" or delay > 0:
                    if reason != "rate" and self.cfg.strategy != "fixed":
                        w.size = max(1, w.size // 2)
                    w.generation += 1
                    w.phase, w.reason, w.until = (
                        "cooldown",
                        reason,
                        max(w.until, now + self.cfg.cooldown),
                    )
                    self.save(key, True)
                    w.peak = w.active
                    w.since, w.successes, w.failures = now, 0, 0
            elif reason in ("ok", "business") and generation == w.generation:
                w.successes += 1
                samples = w.delays.setdefault(job.workload_class, deque(maxlen=256))
                samples.append(duration)
                if w.phase == "probe":
                    w.phase, w.reason = "open", "probe completed"
                    self.save(key, True)
                if (
                    now - w.since >= self.cfg.interval
                    and w.successes >= self.cfg.min_samples
                ):
                    tails = {
                        k: sorted(v)[math.ceil(0.95 * len(v)) - 1]
                        for k, v in w.delays.items()
                    }
                    rate = w.successes / max(0.000001, now - w.since)
                    saturated = (
                        any(v > 1.5 * w.previous.get(k, v) for k, v in tails.items())
                        and rate <= 1.05 * w.throughput
                    ) or w.failures > w.successes * 0.25
                    pending = sum(
                        key in j.resource.scopes() for _, j, _ in self.waiters
                    )
                    if (
                        self.cfg.strategy != "fixed"
                        and pending
                        and w.peak >= w.size
                        and not saturated
                    ):
                        step = w.size if self.cfg.strategy == "batch" else 1
                        remaining = (
                            self.cfg.budget.attempts - self.ledger.spend()["attempts"]
                        )
                        w.size = min(
                            w.size + step,
                            self.cap,
                            w.size + pending,
                            max(w.size, remaining),
                        )
                        w.reason = "healthy backlog"
                    else:
                        w.reason = "saturation" if saturated else "fixed or no backlog"
                    self.save(key, True)
                    w.previous, w.throughput, w.since = tails, rate, now
                    w.successes, w.failures, w.waited = 0, 0, 0
                    w.delays.clear()
                    w.peak = w.active
            elif reason not in ("budget", "ok", "business"):
                w.failures += 1
            self.save(key)
        if self.waiters:
            asyncio.get_running_loop().call_soon(self.dispatch)

    def resume(self, key):
        w = self.window(key)
        w.phase, w.until, w.reason = "probe", 0, "operator resume"
        self.ledger.unblock(key)
        self.save(key, True)
        if self.waiters:
            asyncio.get_running_loop().call_soon(self.dispatch)
