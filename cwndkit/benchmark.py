"""Reproducible local workloads. Timings depend on host and scheduler."""

import asyncio
import csv
import json
import math
import random
import time
from pathlib import Path

from .client import AdaptiveClient
from .server import Simulator, listen
from .types import Budget, Config, Job, RetryPolicy


async def trial(policy, scenario, seed, count):
    rng = random.Random(seed)
    schedule = ((0, 16), (0.45, 3), (1.0, 12)) if scenario == "changing" else ((0, 16),)
    sim = Simulator(schedule)
    jobs = []
    for i in range(count):
        long = scenario == "mixed" and i % 4 == 0
        delay = rng.uniform(0.025, 0.055)
        path = ("/sse" if long else "/json") + f"?delay={delay:.6f}&gap=.12"
        jobs.append(
            Job(str(i), path, sse=long, workload_class="stream" if long else "short")
        )
    async with listen(sim.app) as url:
        initial = {
            "serial": 1,
            "fixed4": 4,
            "fixed16": 16,
            "backoff": 16,
            "adaptive": 4,
        }[policy]
        config = Config(
            base_url=url,
            database=":memory:",
            initial=initial,
            interval=0.12,
            cooldown=0.12,
            strategy="batch" if policy == "adaptive" else "fixed",
            retry=RetryPolicy(4, 0.08 if policy in ("adaptive", "backoff") else 0, 0.5),
            budget=Budget(count * 4, count * 3),
            queue=count,
        )
        async with AdaptiveClient(config, seed=seed) as client:
            start_ledger, start = client.ledger.clock.now(), time.monotonic()
            durations = []

            async def run(j):
                begin = time.monotonic()
                result = await client.request(j)
                durations.append(time.monotonic() - begin)
                return result

            results = await asyncio.gather(*(run(j) for j in jobs))
            elapsed = time.monotonic() - start
            attempts = client.ledger.spend()
            limited = client.ledger.db.execute(
                "select count(*) from attempts where http=429"
            ).fetchone()[0]
            curve = [
                (0, initial, "initial"),
                *(
                    (t - start_ledger, w, r)
                    for t, w, r in client.ledger.db.execute(
                        "select t,w,reason from changes where scope='default/default/default' order by rowid"
                    )
                ),
            ]
            successes = sum(r.state == "success" for r in results)
            return dict(
                seed=seed,
                scenario=scenario,
                policy=policy,
                tasks=count,
                seconds=elapsed,
                successes=successes,
                success_per_second=successes / elapsed,
                success_rate=successes / count,
                rate_429=limited / attempts["attempts"],
                retries=attempts["retries"],
                p95_seconds=sorted(durations)[math.ceil(0.95 * count) - 1],
                unknown=sum(r.state == "unknown" for r in results),
                attempts=attempts["attempts"],
                tokens=attempts["tokens"],
                curve=curve,
            )


async def benchmark(out, count=120, seeds=(7, 23, 41)):
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    rows = []
    for seed in seeds:
        for scenario in ("changing", "mixed"):
            for policy in ("serial", "fixed4", "fixed16", "backoff", "adaptive"):
                rows.append(await trial(policy, scenario, seed, count))
                (out / "raw.json").write_text(
                    json.dumps(rows, indent=2), encoding="utf8"
                )
    with (out / "raw.csv").open("w", newline="", encoding="utf8") as f:
        writer = csv.DictWriter(
            f, fieldnames=[k for k in rows[0] if k != "curve"], extrasaction="ignore"
        )
        writer.writeheader()
        writer.writerows(rows)
    return rows
