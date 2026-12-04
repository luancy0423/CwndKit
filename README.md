# CwndKit

Run an async HTTP batch through shared account and model windows, keep the slot until the response finishes, and find out which attempts may have reached the provider after an interruption.

Python 3.11+ · MIT · [中文](README.zh-CN.md)

## Quickstart

From the release checkout, in an activated virtual environment:

```sh
python -m pip install .
cwndkit demo
```

The demo starts a loopback HTTP service, queues 180 jobs and emits JSON. Read `curve` as (elapsed seconds, model window, reason). The simulator changes capacity during the run. A cooldown admits one half-open probe before normal admission resumes. Timing varies by machine.

For an unpacked release wheel:

```sh
python -m pip install ./dist/cwndkit-0.1.0-py3-none-any.whl
```

## Record a batch

Run `cwndkit mock` in one terminal. In another terminal, from this checkout:

```sh
cwndkit init
cwndkit run examples/jobs.jsonl
cwndkit status
cwndkit recover examples/jobs.jsonl
cwndkit diagnose --out diagnostics.json
```

The two input lines exercise JSON and SSE. Replaying the manifest reuses the logical IDs. An opted-in retained result includes its body on replay. The default ledger stores the outcome and returns `data=null` on later lookups. CLI stdout contains outcome metadata. Pass --include-data to explicitly emit business response bodies.

## Embed

```python
import asyncio
from cwndkit import AdaptiveClient, Config, Job, ResourceKey


async def main():
    cfg = Config(base_url="http://127.0.0.1:8766", database="example.sqlite")
    async with AdaptiveClient(cfg) as client:
        result = await client.request(
            Job("sample-1", "/json", resource=ResourceKey("local", "lab", "small")),
            validate=lambda data: data["ok"],
        )
        print(result.state, result.data)


asyncio.run(main())
```

Run `python examples/sdk.py` for a self-contained example with a stream consumer, two models and a custom coroutine. Run `python examples/processes.py --node` for independent Python and Node workers sharing one slot and a two-attempt budget. Run `python examples/recovery.py` to observe a worker exit after the upstream server accepts its POST.

## Reference

- [SDK, JSONL, CLI and broker protocol](docs/interfaces.md)
- [Scheduling algorithm and configuration](docs/controller.md)
- [Streaming, errors, persistence and recovery](docs/semantics.md)
- [Benchmark method, raw observations and plots](benchmarks/README.md)
- [Codex integration skill](skills/cwndkit/SKILL.md)
- [Related work and dependencies](RELATED_WORK.md)
- [Build, validate and publish](docs/release.md)

The project grew out of API batch work. The originating user's observation of completing 119 questions in several hours describes their workflow. All measured results in this repository come from the included loopback benchmark.
