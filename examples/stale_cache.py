"""Ordinary asyncio code under seedloop: a cache that can serve a stale value forever.

get() reads the database and then stores what it read. A write() that lands between the two clears
the cache too early, and the old value is stored after it.
"""

from __future__ import annotations

import asyncio

import seedloop


class Database:
    def __init__(self, world: seedloop.World) -> None:
        self.world = world
        self.value = "old"

    async def latency(self) -> None:
        await asyncio.sleep(self.world.rng.uniform(0.001, 0.010))

    async def read(self) -> str:
        value = self.value
        await self.latency()  # the answer is on its way back
        return value

    async def write(self, value: str) -> None:
        await self.latency()
        self.value = value


class Cache:
    def __init__(self, db: Database) -> None:
        self.db = db
        self.value: str | None = None

    async def get(self) -> str:
        if self.value is None:
            self.value = await self.db.read()
        return self.value

    async def write(self, value: str) -> None:
        await self.db.write(value)
        self.value = None


async def scenario(world: seedloop.World) -> None:
    cache = Cache(Database(world))
    await asyncio.gather(cache.get(), cache.write("new"))
    assert await cache.get() == "new", "the cache still holds the old value"


if __name__ == "__main__":
    found = seedloop.check(scenario, seeds=100, on_failure="return")
    print(f"{found.error} (seed={found.failing_seed})")
    assert found.failing_seed is not None
    try:
        seedloop.replay(scenario, seed=found.failing_seed)
    except AssertionError:
        print(f"replay of seed={found.failing_seed}: the same failure")
