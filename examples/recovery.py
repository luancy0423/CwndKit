"""Exit a disposable worker after dispatch and recover using the same input."""

import asyncio
import sys
import tempfile
from pathlib import Path

from cwndkit import AdaptiveClient, Config, Job
from cwndkit.server import Simulator, listen


async def worker(db, url):
    async with AdaptiveClient(Config(database=db, base_url=url)) as c:
        return await c.request(Job("once", "/json?delay=.5", "POST", {"n": 1}))


async def demo():
    sim = Simulator()
    with tempfile.TemporaryDirectory() as d:
        db = str(Path(d) / "batch.sqlite")
        async with listen(sim.app) as url:
            child = await asyncio.create_subprocess_exec(
                sys.executable, __file__, db, url
            )
            try:
                async with asyncio.timeout(15):
                    while not sim.active:
                        await asyncio.sleep(0.005)
            finally:
                if child.returncode is None:
                    child.kill()
                await child.wait()
            result = await worker(db, url)
            print(result)
            assert result.state == "unknown" and sim.calls == 1


if __name__ == "__main__":
    asyncio.run(worker(*sys.argv[1:]) if len(sys.argv) > 1 else demo())
