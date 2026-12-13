"""AnyIO memory stream: a send() that ends as cancelled although the item was delivered.

A producer gives each send() a time limit and retries when the limit runs out. That is only safe if
a cancelled send() delivered nothing. A consumer polls the stream with receive_nowait(). In AnyIO
4.16.0, when the limit runs out and a poll comes before the producer has resumed, the consumer takes
the item and send() is still cancelled, so the retry would deliver it a second time.

Yasser-Ameur found this AnyIO bug and proposed a fix in https://github.com/agronholm/anyio/pull/1465.
This example reproduces it and replays it from a seed.
It needs AnyIO installed, and shows the bug on 4.16.0.
"""

from __future__ import annotations

from importlib.metadata import version

import anyio

import seedloop

# Time limits and pauses are multiples of one tick, so they often expire together.
TICK = 1 / 64


async def scenario(world: seedloop.World) -> None:
    send, receive = anyio.create_memory_object_stream[int](0)
    received: list[int] = []
    broken: list[int] = []  # items that arrived although their send() was cancelled
    world.always(lambda: not broken, name="cancelled-send-delivers-nothing")

    async def pause() -> None:
        await anyio.sleep(world.rng.randrange(1, 4) * TICK)

    async def producer() -> None:
        with send:
            for item in range(3):
                while True:
                    await pause()
                    with anyio.move_on_after(2 * TICK):
                        await send.send(item)
                        break  # send() returned: delivered
                    if item in received:
                        broken.append(item)

    async def consumer() -> None:
        with receive:
            while True:
                await pause()
                try:
                    received.append(receive.receive_nowait())
                except anyio.WouldBlock:
                    continue
                except anyio.EndOfStream:
                    return

    async with anyio.create_task_group() as tasks:
        tasks.start_soon(producer)
        tasks.start_soon(consumer)


if __name__ == "__main__":
    found = seedloop.check(scenario, seeds=100, audit=True, on_failure="return")
    if found.failing_seed is None:
        print(f"anyio {version('anyio')}: no failure in {found.checked} seeds")
    else:
        print(f"anyio {version('anyio')}: {found.error!r} at seed={found.failing_seed}")
        try:
            seedloop.replay(scenario, seed=found.failing_seed, audit=True)
        except seedloop.InvariantError as error:
            print(f"replay of seed={found.failing_seed}: {error}")
