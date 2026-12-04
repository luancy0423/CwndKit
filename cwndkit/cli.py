"""Command-line entry point."""

import argparse
import asyncio
import json
import os
import sqlite3
from dataclasses import asdict
from pathlib import Path

from .benchmark import benchmark, trial
from .client import AdaptiveClient
from .clock import LedgerClock
from .ledger import Ledger
from .server import Simulator, broker, listen
from .types import Budget, Config, Job


def emit(value):
    print(json.dumps(value, ensure_ascii=True), flush=True)


async def batch(client, filename, include_data=False):
    pending = set()

    async def one(job):
        result = await client.request(job)
        row = asdict(result)
        if not include_data:
            row.pop("data")
        emit(row)
        return result.state == "success"

    ok = True
    try:
        with open(filename, encoding="utf-8-sig") as f:
            for line in f:
                if not line.strip():
                    continue
                pending.add(asyncio.create_task(one(Job(**json.loads(line)))))
                if len(pending) >= client.config.queue:
                    done, pending = await asyncio.wait(
                        pending, return_when=asyncio.FIRST_COMPLETED
                    )
                    ok = all([t.result() for t in done]) and ok
        return all(await asyncio.gather(*pending)) and ok
    finally:
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)


def inspect_db(cfg, detailed=False):
    ledger = object.__new__(Ledger)
    ledger.db = sqlite3.connect(
        Path(cfg.database).resolve().as_uri() + "?mode=ro", uri=True
    )
    ledger.db.row_factory = sqlite3.Row
    try:
        ledger.clock = LedgerClock(ledger.db, writer=False)
        ledger.budget = Budget(
            **json.loads(
                ledger.db.execute("select v from meta where k='budget'").fetchone()[0]
            )
        )
        status = ledger.status()
        if detailed:
            fields = "id,n,phase,started,headers,first,ended,http,request_id,reason,basis,estimate,usage,remote,local_closed,delivered"
            status["attempt_log"] = [
                dict(r)
                for r in ledger.db.execute("select " + fields + " from attempts")
            ]
            status["window_changes"] = [
                dict(r) for r in ledger.db.execute("select * from changes")
            ]
        return status
    finally:
        ledger.db.close()


async def dispatch(args):
    path = Path(args.config)
    cmd = args.command
    if cmd == "init":
        with path.open("x", encoding="utf8") as f:
            json.dump(asdict(Config()), f, indent=2)
        return
    if cmd == "demo":
        result = await trial("adaptive", "changing", 7, 180)
        emit(result)
        return
    if cmd == "benchmark":
        await benchmark(args.out, args.count)
        return
    if cmd == "mock":
        async with listen(Simulator().app, args.port) as url:
            print(url, flush=True)
            await asyncio.Event().wait()
    cfg = Config(**json.loads(path.read_text(encoding="utf-8-sig")))
    if cmd in ("status", "diagnose"):
        status = inspect_db(cfg, cmd == "diagnose")
        if cmd == "diagnose":
            Path(args.out).write_text(json.dumps(status, indent=2), encoding="utf8")
        else:
            emit(status)
        return
    async with AdaptiveClient(cfg) as client:
        if cmd in ("run", "recover"):
            if not await batch(client, args.file, args.include_data):
                return 2
        elif cmd == "resume-resource":
            client.gate.resume(args.scope)
        elif cmd == "broker":
            async with listen(
                broker(client, os.getenv("CWNDKIT_BROKER_TOKEN", "")), args.port
            ) as url:
                print(url, flush=True)
                await asyncio.Event().wait()


def main():
    p = argparse.ArgumentParser(prog="cwndkit")
    p.add_argument("--config", default="cwndkit.json")
    sub = p.add_subparsers(dest="command", required=True)
    for cmd in ("init", "demo", "status"):
        sub.add_parser(cmd)
    for cmd in ("run", "recover"):
        runner = sub.add_parser(cmd)
        runner.add_argument("file")
        runner.add_argument(
            "--include-data",
            action="store_true",
            help="include business response bodies in stdout",
        )
    for cmd, port in (("broker", 8765), ("mock", 8766)):
        sub.add_parser(cmd).add_argument("--port", type=int, default=port)
    sub.add_parser("resume-resource").add_argument("scope")
    sub.add_parser("diagnose").add_argument("--out", default="diagnostics.json")
    b = sub.add_parser("benchmark")
    b.add_argument("--out", default="benchmark-results")
    b.add_argument("--count", type=int, default=120)
    try:
        return asyncio.run(dispatch(p.parse_args()))
    except (ValueError, TypeError, OSError):
        p.exit(2, "invalid input or unavailable local resource\n")
    except KeyboardInterrupt:
        return 130
