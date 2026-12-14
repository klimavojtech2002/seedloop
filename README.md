# seedloop

[![CI](https://github.com/klimavojtech2002/seedloop/actions/workflows/ci.yml/badge.svg)](https://github.com/klimavojtech2002/seedloop/actions/workflows/ci.yml)
[![Nightly](https://github.com/klimavojtech2002/seedloop/actions/workflows/nightly.yml/badge.svg)](https://github.com/klimavojtech2002/seedloop/actions/workflows/nightly.yml)
[![PyPI](https://img.shields.io/pypi/v/seedloop)](https://pypi.org/project/seedloop/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Deterministic simulation testing for Python `asyncio`. A test runs once per seed on a virtual
clock. When a seed fails, the same seed replays the same run, so you can debug it.

## A race in ordinary asyncio code

`pip install seedloop`, then run this:

```python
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


seedloop.check(scenario, seeds=100)
```

```
AssertionError: the cache still holds the old value
seedloop: failing seed=5 (replay with seedloop.replay)
```

On seed 5 the `write()` finishes while `get()` is still waiting for its read, and `get()` then
caches the old value. `seedloop.replay(scenario, seed=5)` runs exactly that again. The example is
small on purpose; the same file as a script is
[`examples/stale_cache.py`](examples/stale_cache.py).

`seedloop` does not shuffle ready tasks. A race shows only if something waits for a different time
from seed to seed: a delay your fake draws from `world.rng`, as `Database.latency()` does here, or
the latency and faults of the simulated network. Real drivers and sockets cannot run inside it; see
[Scope](#scope).

## Usage

For code that talks over a network, write it against an abstract transport ([sans-I/O](https://sans-io.readthedocs.io/)), and
`seedloop` runs it inside a world it fully controls. The example below is
[`examples/quickstart.py`](examples/quickstart.py) and runs as written: a client retries a request
after 30 ms, the simulated network can take up to 40 ms for a request and its acknowledgement
together, so on some seeds the client retries while the acknowledgement is still on its way, and a
server with no memory of what it has handled applies the request twice.

```python
from __future__ import annotations

import asyncio

import seedloop


class Server:
    def __init__(self, world: seedloop.World, *, remember: bool) -> None:
        self.endpoint = world.net.bind(1)
        self.remember = remember
        self.applied: list[int] = []  # request ids, in the order they were applied

    async def run(self) -> None:
        while True:
            sender, request_id = await self.endpoint.recv()
            assert isinstance(request_id, int)
            if not (self.remember and request_id in self.applied):
                self.applied.append(request_id)
            await self.endpoint.send(sender, request_id)  # acknowledge


class Client:
    def __init__(self, world: seedloop.World) -> None:
        self.endpoint = world.net.bind(0)

    async def run(self) -> None:
        while True:
            await self.endpoint.send(1, 7)
            try:
                await asyncio.wait_for(self.endpoint.recv(), timeout=0.03)
            except TimeoutError:
                continue  # no acknowledgement in time: send the request again
            return


def make_scenario(*, remember: bool) -> seedloop.Scenario:
    async def scenario(world: seedloop.World) -> None:
        server, client = Server(world, remember=remember), Client(world)
        world.start(server, client)
        world.always(
            lambda: len(server.applied) == len(set(server.applied)), name="applied-at-most-once"
        )
        await asyncio.sleep(1)

    return scenario


if __name__ == "__main__":
    broken = seedloop.check(make_scenario(remember=False), seeds=200, on_failure="return")
    print(f"server without memory: {broken.error!r} at seed={broken.failing_seed}")
    assert broken.failing_seed is not None
    try:
        seedloop.replay(make_scenario(remember=False), seed=broken.failing_seed)
    except seedloop.InvariantError:
        print(f"replay of seed={broken.failing_seed}: the same failure, every time")
    fixed = seedloop.check(make_scenario(remember=True), seeds=200, on_failure="return")
    print(
        f"server that remembers: {fixed.checked} seeds checked, failing seed: {fixed.failing_seed}"
    )
```

```
$ python examples/quickstart.py
server without memory: InvariantError("invariant 'applied-at-most-once' violated at t=0.045590860354622995") at seed=9
replay of seed=9: the same failure, every time
server that remembers: 200 seeds checked, failing seed: None
```

`seedloop.replay(scenario, seed=...)` re-runs that exact timeline as many times as needed to debug
it. Full API, including the seed-scheduled fault handles (`world.partition()`/`slow_link()`/`crash()`
passed to `world.run_for`), in [docs/api.md](docs/api.md).

## A Raft split-brain, found and replayed

A small Raft leader-election demo ships with a labelled flaw — a node that skips the
single-vote-per-term rule. A seed sweep finds the timing where two nodes win the same term
(split-brain) and replays it; the corrected election passes the same sweep clean.

```
$ python -m seedloop.demos.raft
seedloop Raft election demo - hunting for split-brain

buggy election: split-brain found at seed=7
  reproduce it:  seedloop.replay(election_scenario(buggy=True), seed=7)
  replay reproduces it: invariant 'at-most-one-leader-per-term' violated at t=0.22938685934439104

correct election (single-vote rule enforced): no violation over the same 200 seeds
-> the violation is the toggled flaw, not the harness.
```

Election only — log replication, persistence, and membership changes are out of scope. Code in
[`src/seedloop/demos/raft.py`](src/seedloop/demos/raft.py).

## What it does

- A deterministic event loop that makes `asyncio` scheduling reproducible.
- A virtual clock — `sleep` and timeouts advance instantly.
- Seeded randomness: draw from `world.rng`. `os.urandom` and `secrets` follow the seed too; the
  global `random` module does not.
- A simulated network with seeded latency, reordering, loss, and partitions.
- Fault injection driven by the seed, so chaos is reproducible.
- `world.always(...)` — a continuous safety-invariant check.
- A non-determinism auditor (`audit=True`) that makes a run fail when it reads a `time` clock,
  draws from the global `random` or starts a thread. It does not catch everything, for example
  `datetime.now()`.

## Scope

`seedloop` makes async *logic* deterministic, not *infrastructure*. Full boundary in [docs/scope.md](docs/scope.md).

- **For:** pure-Python async code against an abstract transport — consensus, replication, gossip,
  CRDTs, wire protocols, retry/backoff logic, rate limiters.
- **Not for:** real threads, `multiprocessing`, `uvloop`, C-extension drivers (`asyncpg`, `grpcio`) —
  their scheduling can't be controlled from Python.

## Design

`seedloop` subclasses `asyncio.BaseEventLoop` and replaces only the I/O-poll seam
(`_run_once`'s `select()`), rather than reimplementing scheduling from scratch: asyncio's own
`call_soon` FIFO ready queue and Task/Future machinery are already deterministic, so the loop
inherits them and only cuts the one seam that isn't (ADR-0013 in
[docs/decisions.md](docs/decisions.md)). The rest of the design log — every decision, each with
what was considered and rejected — is there too.

## Status

`seedloop 0.4.1` is on PyPI. CI runs lint, format, type and test checks on Linux, macOS and Windows
with Python 3.12 to 3.14, replays generated programs under this and the previous release and compares
the timelines, and runs the test suite from the built source distribution. A mutation sweep runs on Windows.

One known limitation: a task started with `world.start()` can violate an
`always()` invariant, uncaught, in a narrow one-scheduling-step window right after the scenario
coroutine returns and before teardown cancels it. Present since `v0.3.2`. Full detail in the
"Planned / deferred" section of
[docs/decisions.md](docs/decisions.md#planned--deferred-decisions).

Full API in [docs/api.md](docs/api.md), design in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Examples

- [`examples/stale_cache.py`](examples/stale_cache.py): a race in ordinary `asyncio` code.
- [`examples/quickstart.py`](examples/quickstart.py): a retried request applied twice, over the
  simulated network.
- [`examples/anyio_memory_stream.py`](examples/anyio_memory_stream.py): replays a bug in AnyIO 4.16.0
  memory streams, found by Yasser-Ameur
  ([pull request](https://github.com/agronholm/anyio/pull/1465)). Needs AnyIO.

## Documentation

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — how `asyncio` is made deterministic.
- [docs/api.md](docs/api.md) — the public API: `World`, `check`/`replay`, the transport, faults.
- [docs/internals.md](docs/internals.md) — the loop, virtual clock, entropy control, network and fault scheduling.
- [docs/network.md](docs/network.md) — the simulated transport and fault model.
- [docs/scope.md](docs/scope.md) — the determinism boundary: what is controlled and what is not.
- [docs/testing.md](docs/testing.md) — how determinism is proven by replay.
- [docs/decisions.md](docs/decisions.md) — the decision records (ADRs).
- [docs/glossary.md](docs/glossary.md) — the vocabulary.

## License

MIT — see [LICENSE](LICENSE).

[![klimavojtech2002/seedloop, explained in a one-minute video](https://gitdiagram.com/api/video/file?username=klimavojtech2002&repo=seedloop&format=poster)](https://gitdiagram.com/klimavojtech2002/seedloop/video)
