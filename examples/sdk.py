"""Run with python examples/sdk.py after installing CwndKit."""

import asyncio

from cwndkit import AdaptiveClient, Config, Job, ResourceKey
from cwndkit.server import Simulator, listen


async def main():
    async with listen(Simulator().app) as url:
        async with AdaptiveClient(Config(database=":memory:", base_url=url)) as c:
            print(await c.request(Job("json"), validate=lambda obj: obj["ok"]))

            async def consume(event):
                print(event.encode("unicode_escape").decode())

            stream = Job(
                "chat",
                "/v1/chat/completions",
                "POST",
                {
                    "model": "mock-chat",
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": True,
                },
                sse=True,
            )
            print(await c.request(stream, on_event=consume))
            a, b = ResourceKey(model="large"), ResourceKey(model="small")
            print(
                await asyncio.gather(
                    c.request(Job("busy", "/?fault=server", resource=a)),
                    c.request(Job("healthy", resource=b)),
                )
            )

            async def business_call():
                return {"ok": True}

            print(await c.request(Job("wrapped"), operation=business_call))
            print(c.status())


if __name__ == "__main__":
    asyncio.run(main())
