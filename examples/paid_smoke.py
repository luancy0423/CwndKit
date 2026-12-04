"""Explicit one-attempt upstream smoke, intended for a disposable ledger."""

import argparse
import asyncio
import os
from cwndkit import AdaptiveClient, Budget, Config, Job, RetryPolicy


async def run(args):
    print(
        "Budget: one POST, zero retries, max output tokens 8. Provider billing applies.",
        flush=True,
    )
    cfg = Config(
        base_url=args.url,
        database=args.database,
        credential_env="CWNDKIT_API_KEY",
        budget=Budget(1, 0),
        retry=RetryPolicy(1),
    )
    if not os.environ.get(cfg.credential_env):
        raise SystemExit("Set CWNDKIT_API_KEY")
    async with AdaptiveClient(cfg) as c:
        r = await c.request(
            Job(
                "smoke",
                "/chat/completions",
                "POST",
                {
                    "model": args.model,
                    "messages": [{"role": "user", "content": "Say OK"}],
                    "max_tokens": 8,
                },
            )
        )
        print(r.state, r.reason, r.attempts)
        return int(r.state != "success")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument(
        "--url",
        required=True,
        help="OpenAI-compatible base URL including version prefix",
    )
    p.add_argument("--model", required=True)
    p.add_argument("--database", default="paid-smoke.sqlite")
    p.add_argument("--send-one-paid-request", action="store_true", required=True)
    raise SystemExit(asyncio.run(run(p.parse_args())))
