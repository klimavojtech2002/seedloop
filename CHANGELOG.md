# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project aims to follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.1] — 2026-12-18

No change in behaviour.

### Changed
- The README, the docs and the docstrings now say what the loop controls and what it does not:
  only the loop's own connect, listen, DNS, subprocess and executor calls raise `BoundaryError`,
  ready tasks are not reordered, and blocking calls, threads and `multiprocessing` are not
  stopped.
- Added `SECURITY.md`.

## [0.5.0] — 2026-12-14

### Added
- `examples/stale_cache.py`: a race between `get()` and `write()` that leaves a cache stale.
- `examples/anyio_memory_stream.py`: finds and replays a cancelled `send()` that still delivered,
  on an AnyIO 4.16.0 memory stream.
- `max_steps` on `check` and `replay` (default 10 000 000, `None` for no limit). A run that takes
  more steps raises the new `LivelockError`, naming the virtual time and the running tasks.
- `TeardownError`: cleanup after the scenario that does not end (a task that swallows
  cancellation, cancel handlers that keep starting tasks) is reported instead of hanging.
- `DeadlockError` lists up to 20 blocked tasks.

### Changed
- Teardown cancels in rounds, so a task started by a cancel handler is cancelled too instead of
  being left pending. There are at most 100 rounds, each limited to 100 000 steps plus 100 per
  task in it. `max_steps` does not change this; cleanup longer than that now raises
  `TeardownError`.
- `sleep(math.inf)` with nothing else scheduled is a `DeadlockError`; it used to end the run at
  `t=inf`.
- A scenario that is not a coroutine raises `SeedloopError` instead of `TypeError`.
- The same note is attached to a failure once, not repeatedly.
- Tasks that teardown gave up on are named by the error and no longer also logged by asyncio as
  "Task was destroyed but it is pending".

### Fixed
- A check registered by a task's cleanup while the remaining tasks are being cancelled no longer
  ends teardown early.
- A `loop.stop()` called during teardown no longer fails a scenario that passed.

## [0.4.1] — 2026-10-24

A run now starts, runs and ends in a defined way on every path, and the packaging and the documents match
what the code does.

### Added
- `examples/quickstart.py`: a runnable example that finds a retry bug with a seed sweep, replays it, and
  shows the fixed version passing. The README shows it as written, and the test suite runs it.

### Fixed
- `check` and `replay` called from inside a running event loop used to spin forever; they now raise
  an error before running anything, and it is not reported as a failing seed.
- A `KeyboardInterrupt` or `SystemExit` raised while a run winds down is no longer swallowed, and a
  later error no longer replaces the failure already in flight: it is attached to it as a note.
- The loop is closed on every path, including a scenario that raises before its first step.
- `loop.call_later(nan, ...)` raises `ValueError` instead of never firing.
- A check that fails, or an interrupt raised, in the last steps after the scenario returns is no
  longer swallowed.
- A run that ended with a pending task reported `InvalidStateError` instead of its real outcome.
- Runs started from different threads no longer leave `os.urandom` patched. They take turns, and the
  seeded source and the audit tripwires apply to the thread that started the run only, so
  `asyncio.to_thread(check, ..., audit=True)` leaves the host event loop working.
- `InvariantError` and `EntropyLeakError` can be pickled and copied, with their notes, so a failure
  can cross a process pool or a parallel sweep. Before, `pickle.loads` raised `TypeError`.
- The source distribution now carries the test helpers, the golden data, the scripts and the docs, so
  its own test suite runs from the unpacked archive. Before, it held only `tests/test_*.py` and failed
  on import.

### Changed
- The seeded `os.urandom`/`secrets` source and the audit tripwires now apply to the thread that started
  the run. A thread the scenario starts itself is no longer seeded or audited.
- The replay guarantee is stated per minor version (`0.4.x`) instead of per major version, which meant
  nothing for `0.x`, and it says what it does not cover: the interpreter, and the C-math-based draws
  (`gauss`, `expovariate`) across operating systems. The `loop_factory` attach mechanism that earlier
  docs described was never used and is no longer mentioned.

## [0.4.0] — 2026-08-09

### Added
- Time-advancing scenario primitives: `world.run_for(seconds=...)` advances virtual time by a fixed
  duration, and `world.run_until(predicate, deadline=...)` advances until a condition holds, raising
  `TimeoutError` if an optional virtual deadline elapses first (the predicate wins a same-step tie with
  the deadline; see ADR-0021).
- Seed-scheduled fault handles: `world.partition()`/`slow_link()`/`crash()` return a `Fault` consumed by
  `run_for(faults=[...])`. Any field left unset (which nodes; for `partition`/`slow_link`, also when and
  for how long) is drawn from the seed, so chaos is reproducible rather than random. `crash(node, at)`
  cuts a node off the network permanently from `at` onward (no restart, a crash-stop model); multiple
  scheduled faults, and a scenario's own `world.net.partition`/`heal`, compose independently of each
  other (ADR-0022).
- Replay-stability pin: a committed golden timeline (`scripts/pin_replay.py` →
  `tests/data/replay_golden.txt`) records one canonical scenario's exact events at a fixed seed and is
  checked byte-for-byte on the CI matrix, so a timeline-affecting change (ADR-0011) fails CI instead of
  silently invalidating recorded seeds.
- Optional Hypothesis integration (`pip install seedloop[hypothesis]`): `seedloop.hypothesis` adds a
  `seeds()` strategy and a `given_seed` decorator, so property-based exploration generates and shrinks
  scenario inputs while each run stays deterministic and replayable, with a `replay(...)` reproduction
  line on failure. The core keeps zero runtime dependencies (ADR-0020).

## [0.3.2] — 2026-07-05

### Added
- CI-tested support for CPython 3.14: the full gate matrix (lint, format, types, tests, demo) runs
  on 3.12–3.14 across Linux, Windows, and macOS, and the package declares the 3.14 classifier.

### Fixed
- **The README's leading example could not run.** It called the seed-scheduled fault API
  (`world.run_for`, fault handles) that is still a design target, so pasting it against the
  installed release died with `AttributeError`. The example now uses the implemented API —
  scenario-driven `world.net.partition`/`heal` with virtual-time sleeps — and runs as written;
  `run_for` stays an explicitly deferred item.
- **Teardown left crashed-node exceptions unretrieved.** When the scenario itself raised, or when a
  second started node failed behind the one surfaced, the extra task exceptions were never read and
  asyncio logged "Task exception was never retrieved" at garbage collection. Teardown now retrieves
  every non-cancelled started task's exception after cancellation; which exception a failing run
  raises is unchanged.

## [0.3.1] — 2026-06-30

Determinism and boundary-fidelity fixes found in a review. All three were silent: a
clean run looked correct while a guarantee leaked.

### Fixed
- **Teardown cancellation was nondeterministic.** Tasks still pending when a scenario returned were
  cancelled in `asyncio.all_tasks()` order — a set iterated in `id()`-hash order, which varies per
  process. A node that recorded in its cancel handler then produced a run-varying timeline, breaking
  "same seed → same timeline". The loop now stamps every task with a creation index and the World
  cancels in that deterministic order.
- **A network fault could shift other messages' latencies.** Latency was drawn only when a delivery
  was scheduled, so a dropped message skipped its `net` draw and a duplicate took an extra one,
  shifting every later message's latency. `send` now draws its `net` latency once, before any fault
  decision; a duplicate's extra delivery draws from the `faults` sub-stream. Enabling a fault no
  longer perturbs surviving messages — the independence the docs always claimed.
- **The audit-mode clock tripwires were incomplete.** `time.process_time`/`thread_time` (and their
  `_ns` forms) and current-time calendar reads (`gmtime`/`localtime`/`ctime`/`asctime`/`strftime`
  with no explicit timestamp) passed clean despite the docs claiming real time was closed. They now
  trip; the same functions given an explicit timestamp stay pure conversions and still work.

## [0.3.0] — 2026-06-28

Ergonomics and the worked proof — the invariant API, the Raft demo, and the enforced boundary.

### Added
- Invariant API: `world.always(predicate, *, name)` registers a continuous safety property checked after
  every step; the first step it is false raises `InvariantError(name)`, which `check` reports and `replay`
  reproduces. Checking is read-only — a run with a passing invariant has the same timeline as one without.
- The Raft demo (`python -m seedloop.demos.raft`): a small Raft leader election whose deliberate,
  toggled flaw (a missing single-vote rule) lets a seed sweep find a split-brain — two leaders in one
  term — and replay it from the seed; the corrected election passes the same sweep. The worked proof that
  seedloop finds and replays a real class of consensus bug.
- The non-determinism auditor: `check(scenario, ..., audit=True)` (and `seedloop.audit_mode()`) trips on
  uncontrolled entropy inside a run — real time, the unseeded global `random`, `os.urandom`/`secrets`,
  and a bare `threading.Thread` raise `EntropyLeakError`/`BoundaryError` instead of leaking silently, so
  the determinism boundary is enforced, not just stated.

## [0.2.0] — 2026-06-28

The simulated network and fault injection — the deterministic-simulation-testing payoff.

### Added
- Simulated datagram network (`world.net`): nodes `bind` an address and exchange messages through an
  addressed transport — no real socket. Delivery is a seeded timer, so message timing and reordering are
  a reproducible function of the seed, and send/deliver events join the timeline.
- Network faults: per-endpoint `loss` and `duplicate` probabilities (drawn from the seed), network
  `partition`/`heal`, and an opt-in `reliable=True` channel (no-loss, in-order). A partition- or
  loss-dependent bug can now be surfaced by `check` and replayed from the seed.

## [0.1.0] — 2026-06-26

The deterministic core — reproducible, instant `asyncio` runs.

### Added
- Project skeleton: packaging (`pyproject.toml`), the typed `seedloop` package, a test scaffold, and CI
  running the lint, format, type, and test gates across Linux, Windows, and macOS on CPython 3.12 and 3.13.
- Deterministic event loop core: a single-threaded `asyncio` loop that
  drains `call_soon` in faithful FIFO order and rejects real I/O, threads, and subprocesses, with a
  deadlock guard for a quiescent run.
- Virtual clock with autojump: `loop.time()` advances only by jumping to the next scheduled timer, so
  `asyncio.sleep` and timeouts resolve instantly with no real waiting; equal deadlines fire in scheduling
  order via a deterministic `(when, seq)` tie-break.
- Seeded entropy: independent per-component sub-streams derived from the run seed, a CSPRNG shim that
  routes `os.urandom` and `secrets` to the seed, and a launcher that pins `PYTHONHASHSEED` so set/dict
  iteration order is fixed.
- The public API: `World`, `seedloop.check(scenario, seeds=...)`, and `seedloop.replay(scenario,
  seed=...)`. A scenario runs against a seeded `World` (its `rng`, virtual clock, and timeline); `check`
  sweeps seeds and reports the first failing one; `replay` reproduces that seed's run identically.

[Unreleased]: https://github.com/klimavojtech2002/seedloop/compare/v0.5.1...HEAD
[0.5.1]: https://github.com/klimavojtech2002/seedloop/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/klimavojtech2002/seedloop/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/klimavojtech2002/seedloop/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/klimavojtech2002/seedloop/compare/v0.3.2...v0.4.0
[0.3.2]: https://github.com/klimavojtech2002/seedloop/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/klimavojtech2002/seedloop/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/klimavojtech2002/seedloop/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/klimavojtech2002/seedloop/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/klimavojtech2002/seedloop/releases/tag/v0.1.0
