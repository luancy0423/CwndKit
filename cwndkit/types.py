"""Public request and policy types. IDs and grouping keys are public metadata."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit


def alias(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,96}", value):
        raise ValueError("expected a public identifier")
    return value


@dataclass(frozen=True)
class ResourceKey:
    endpoint: str = "default"
    account: str = "default"
    model: str = "default"

    def __post_init__(self):
        for value in (self.endpoint, self.account, self.model):
            alias(value)

    def scopes(self) -> tuple[str, str]:
        account = f"{self.endpoint}/{self.account}"
        return account, f"{account}/{self.model}"


@dataclass
class Job:
    id: str
    path: str = "/"
    method: str = "GET"
    body: Any = None
    resource: ResourceKey = field(default_factory=ResourceKey)
    group: str = "default"
    workload_class: str = "default"
    sse: bool = False
    replay_safe: bool = False
    token_estimate: int = 0
    content: str | None = None
    content_type: str | None = None

    def __post_init__(self):
        if self.content is not None and (
            not isinstance(self.content, str) or self.body is not None
        ):
            raise ValueError("content must be text and cannot accompany JSON body")
        if self.content_type is not None and (
            not isinstance(self.content_type, str)
            or not self.content_type.isascii()
            or not self.content_type.isprintable()
        ):
            raise ValueError("invalid content type")
        for value in (self.id, self.group, self.workload_class):
            alias(value)
        if isinstance(self.resource, dict):
            self.resource = ResourceKey(**self.resource)
        if (
            not self.path.startswith("/")
            or self.path.startswith("//")
            or "\\" in self.path
            or urlsplit(self.path).scheme
        ):
            raise ValueError("expected an origin-relative path")
        if (
            not isinstance(self.resource, ResourceKey)
            or type(self.sse) is not bool
            or type(self.replay_safe) is not bool
        ):
            raise ValueError("invalid resource or replay/stream flags")
        if (
            type(self.token_estimate) is not int
            or self.token_estimate < 0
            or self.method not in ("GET", "POST", "PUT", "DELETE", "PATCH", "HEAD")
        ):
            raise ValueError("invalid request")


@dataclass(frozen=True)
class RetryPolicy:
    attempts: int = 3
    base: float = 0.25
    cap: float = 15
    retryable: tuple[str, ...] = (
        "concurrency",
        "rate",
        "network",
        "server",
        "incomplete",
    )


@dataclass(frozen=True)
class Budget:
    attempts: int = 10000
    retries: int = 1000
    tokens: int | None = None
    prices_per_million: dict[str, float] = field(default_factory=dict)


@dataclass
class Config:
    base_url: str = "http://127.0.0.1:8766"
    database: str = "cwndkit.sqlite"
    credential_env: str | None = None
    strategy: str = "batch"
    initial: int = 4
    interval: float = 30
    min_samples: int = 2
    cooldown: float = 1
    max_concurrency: int | None = None
    pool: int = 100
    queue: int = 512
    rpm: int | None = None
    tpm: int | None = None
    deadline: float = 180
    queue_timeout: float = 60
    headers_timeout: float = 30
    idle_timeout: float = 30
    max_bytes: int = 8 * 1024 * 1024
    retain_results: bool = False
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    budget: Budget = field(default_factory=Budget)

    idle_decay: float = 300
    lease_ttl: float | None = None

    def __post_init__(self):
        if isinstance(self.retry, dict):
            self.retry = RetryPolicy(**self.retry)
        if isinstance(self.budget, dict):
            self.budget = Budget(**self.budget)
        parsed = urlsplit(self.base_url)
        if (
            parsed.scheme not in ("http", "https")
            or not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("expected HTTP(S) base URL without credentials or query")
        if self.strategy not in ("batch", "steady", "fixed"):
            raise ValueError("unknown strategy")
        if self.deadline is None:
            raise ValueError("a finite job deadline is required")
        for value in (
            self.initial,
            self.min_samples,
            self.interval,
            self.cooldown,
            self.pool,
            self.queue,
            self.deadline,
            self.idle_decay,
            self.lease_ttl,
            self.queue_timeout,
            self.headers_timeout,
            self.idle_timeout,
            self.max_bytes,
            self.retry.attempts,
            self.max_concurrency,
            self.rpm,
            self.tpm,
        ):
            if value is not None and (not math.isfinite(value) or value <= 0):
                raise ValueError("limits and timeouts must be positive")
        for value in (self.budget.attempts, self.budget.retries, self.budget.tokens):
            if value is not None and (type(value) is not int or value < 0):
                raise ValueError("budget limits must be nonnegative integers")
        if any(price < 0 for price in self.budget.prices_per_million.values()):
            raise ValueError("negative unit price")
        if (
            min(
                self.retry.base,
                self.retry.cap,
                self.budget.attempts,
                self.budget.retries,
            )
            < 0
        ):
            raise ValueError("negative budget or backoff")


@dataclass
class RequestResult:
    id: str
    state: str
    reason: str
    attempts: int = 0
    data: Any = None
    partial: bool = False
