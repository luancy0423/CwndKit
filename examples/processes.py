"""Independent client processes share one loopback broker. Pass --node for Node 18+."""

import asyncio
import json
import os
import secrets
import sys
from pathlib import Path
from urllib.request import Request, urlopen

from cwndkit import AdaptiveClient, Budget, Config
from cwndkit.server import Simulator, broker, listen


def peer(job_id):
    req = Request(
        os.environ["CWNDKIT_BROKER_URL"] + "/jobs",
        data=json.dumps({"id": job_id}).encode(),
        headers={
            "Authorization": "Bearer " + os.environ["CWNDKIT_BROKER_TOKEN"],
            "Content-Type": "application/json",
        },
    )
    with urlopen(req, timeout=15) as res:
        print(res.read().decode())


async def main():
    sim = Simulator()
    async with listen(sim.app) as url:
        cfg = Config(
            base_url=url,
            database=":memory:",
            initial=1,
            strategy="fixed",
            budget=Budget(2, 0),
        )
        async with AdaptiveClient(cfg) as c:
            secret = secrets.token_urlsafe()
            async with listen(broker(c, secret)) as addr:
                env = dict(
                    os.environ, CWNDKIT_BROKER_TOKEN=secret, CWNDKIT_BROKER_URL=addr
                )
                first = [sys.executable, __file__, "--peer", "first"]
                second = (
                    ["node", str(Path(__file__).with_name("broker.mjs")), "second"]
                    if "--node" in sys.argv
                    else [sys.executable, __file__, "--peer", "second"]
                )
                children = await asyncio.gather(
                    *(
                        asyncio.create_subprocess_exec(*args, env=env)
                        for args in (first, second)
                    )
                )
                if any(await asyncio.gather(*(p.wait() for p in children))):
                    raise RuntimeError("peer failed")
                assert sim.peak == 1 and c.status()["remaining_attempts"] == 0
                print(
                    "Two processes completed through one slot and two shared attempts."
                )


if __name__ == "__main__":
    if "--peer" in sys.argv:
        peer(sys.argv[-1])
    else:
        asyncio.run(main())
