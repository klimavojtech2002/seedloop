# Internals

How the deterministic core is built, in enough detail to implement it and to review it. The public
behaviour is in [api.md](api.md); the boundary is in [scope.md](scope.md); the *why* of each
non-obvious choice is in [decisions.md](decisions.md). Vocabulary is fixed in [glossary.md](glossary.md).

It covers the deterministic loop, the virtual clock and autojump, the seeded entropy primitives, their
assembly into a `World` with `check`/`replay`, the network with its faults (loss, duplication,
partition, reliable channel), the invariant API (`world.always`), the non-determinism auditor
(`audit=True`), the time-advancing primitives (`world.run_for`/`run_until`), and the seed-scheduled
fault handles (`world.partition`/`slow_link`/`crash`, ADR-0022). The CPython behaviour it relies on is
that of CPython 3.13, tested on 3.12 to 3.14; where a claim depends on a version, it says so.

## The loop and what it implements

`check` and `replay` create a fresh loop for every seed and drive it directly, so user code never calls
`asyncio.run`; inside the scenario it awaits as usual and the standard `asyncio` API runs on the
simulated loop. The loop is private: it is not a public extension point, and no factory is offered.

seedloop subclasses `asyncio.BaseEventLoop` and overrides `_run_once` to drop the I/O poll, plus the
clock and the timers (`time`, `call_at`, `call_later`), and numbers each task as it is created
(ADR-0013). The ready queue and the Task/Future machinery are asyncio's own, inherited unchanged.
`BaseEventLoop` declares dozens of methods (≈55 public on 3.13), most of them real-I/O entry points;
the effective surface that works is the part `Task` and coroutine execution actually drive:

- **Scheduling:** `call_soon`, `call_soon_threadsafe` (rejected — see boundary), `call_later`, `call_at`,
  `time`.
- **Tasks/futures:** `create_task`, `create_future`, `run_until_complete`, `run_forever`, `stop`,
  `is_running`, `close`.
- **Exceptions:** `call_exception_handler`, `set_exception_handler`, `default_exception_handler`,
  `get_debug`.

The real-I/O surface — `run_in_executor`/`call_soon_threadsafe` (threads), `sock_*` and
`add_reader`/`add_writer` (sockets), `getaddrinfo`/`getnameinfo` (DNS),
`create_connection`/`create_server`/`create_datagram_endpoint` (transports), subprocess and signal
hooks — is **not** implemented as working transport. The entry points that could otherwise act are
overridden to raise `BoundaryError` (ADR-0002); the rest inherit `BaseEventLoop`'s `NotImplementedError`.
Either way the loop itself does no real I/O — which is the whole reason a custom loop is tractable
here: the library implements the small cooperative core, not a real reactor. Code in the scenario
can still call blocking functions directly; the loop does not see them.

## Two structures, and what seedloop adds

seedloop reuses CPython's ready queue and runs its own timer heap:

- **Ready queue** — `BaseEventLoop`'s `collections.deque`; `call_soon` appends, the step drains it
  left-to-right (`popleft`), so callbacks run in registration order. seedloop **preserves** this order:
  `asyncio` documents `call_soon` as FIFO and correct code may rely on it, so reordering it would
  manufacture failures from code that is in fact correct (ADR-0012). Interleavings are explored through
  *when* tasks become ready — the network's seeded delivery timing — not by shuffling ready callbacks.
  O(1) append/pop.
- **Timer heap** — seedloop's own `heapq` (`_sl_timers`) of `(when, seq, handle)` tuples ordered by
  `(when, seq)`. CPython's `TimerHandle` orders by `_when` alone, so two timers with the *same* deadline
  fire in whatever order the heap happens to pop — not deterministic. seedloop cannot change that
  ordering, so it keys its own tuples: the monotonic `seq` makes equal-deadline timers fire in scheduling
  order, every run. `call_at`/`call_later` push here, not onto `BaseEventLoop._scheduled`. O(log n)
  push/pop.

The timer tie-break is the one ordering seedloop adds. The one nondeterministic seam it must *replace*
is the I/O poll — and that is where the seed enters: the simulated network's delivery timing decides
when tasks become ready, which is the lever that explores interleavings.

## The step loop (replacing `select()`)

CPython's `_run_once` drains ready callbacks, then blocks in `selector.select(timeout)` until the next
timer or an I/O event. seedloop has no I/O and no real waiting, so the poll becomes a clock move:

```
def _run_once(self):
    # 0. Count the step; past the allowance, raise the error the caller supplied (ADR-0025).
    # 1. When nothing is ready, jump the clock to the next live timer (autojump).
    if not self._ready:
        self._purge_cancelled_timers()                  # head becomes a live deadline
        if self._sl_timers and self._sl_timers[0][0] != math.inf:
            self._sl_time = max(self._sl_time, self._sl_timers[0][0])   # forward only; nobody sleeps
        elif not self._stopping:
            raise DeadlockError(...)                     # blocked, no timer to wake anyone

    # 2. Promote every timer now due (when <= clock) to ready, then run the batch FIFO.
    self._fire_due_timers()
    for _ in range(len(self._ready)):
        handle = self._ready.popleft()
        if not handle.cancelled():
            handle._run()                    # callbacks scheduled here run next step
```

The run ends when the top-level coroutine completes. When the ready queue and the timer heap are both
empty while tasks are still awaiting, nothing can ever wake them — a **deadlock in the simulated
world** — and seedloop raises rather than hanging, because a real `asyncio` program would hang there and
a test must surface it. The error lists the blocked tasks. A timer at infinity is not a wake-up.

A run that never blocks cannot deadlock, but it cannot finish either: a task that spins on
`await sleep(0)` keeps the ready queue busy and the clock still. The loop counts steps, and a run that
takes more than `max_steps` raises `LivelockError`.

This is the autojump of ADR-0005 / `trio`'s `MockClock`: time only moves when all work is blocked, and
then it moves straight to the next scheduled event. A 10-second `sleep` is a timer at `now+10`; when the
loop has nothing else to do it jumps there instantly.

## Driving one run

`World._drive` runs the scenario as a task with `DeterministicLoop.run_until_done`, which steps the loop
until the task is done and then runs exactly two more steps, so a task spawned in the last step still gets
its first moves. Those two steps never advance the clock, and the invariant checks are cleared between
them; one registered during the second step stays active, and once a failure is in flight the checks
are cleared again before teardown. The scenario task is then settled on its own, and every remaining
task is cancelled in creation order, in rounds: a task started by a cancel handler is cancelled in the
next round, and each round and the number of rounds are bounded (ADR-0025). The first failure of the
run is kept: a later error from settling or teardown is attached to it as a note, and an interrupt is
never replaced. The loop is closed on every path (ADR-0023). `check` and `replay` refuse to start inside a running event loop.

## Virtual clock

`loop.time()` returns `self._sl_time`, a float of simulated monotonic seconds starting at 0.
`call_later(d, cb)` schedules a timer at `self._sl_time + d`; `call_at(t, cb)` at absolute virtual `t`.
`asyncio.sleep`
is built on `call_later`, so it advances virtual time without waiting. No code in a run reads the OS
clock — `time.monotonic`/`time.time` inside a run are tripwires (ADR-0008), because a real-clock read is
an entropy leak that would make the run depend on wall time.

## Entropy: one seed, independent sub-streams

A run draws randomness from several places — network latency, delivery order, and loss; the fault
schedule; the CSPRNG shim; and the user's own `world.rng`. Drawing them all from one shared PRNG couples
them: the values one component sees would shift whenever another component changes how many values it
draws, breaking replay across refactors (ADR-0009).

Instead the root seed is **split into named sub-streams**, one per component:

```
def substream(root_seed: int, label: str) -> random.Random:
    material = f"{root_seed}:{label}".encode()           # canonical, width-independent
    digest = hashlib.blake2b(material, digest_size=32).digest()
    return random.Random(int.from_bytes(digest, "big"))
```

Each component (`"net"`, `"faults"`, `"user"`, and `"csprng"` for the CSPRNG shim below) gets
its own `random.Random`, independent of the others and stable for a given `(root_seed, label)`. Encoding
the seed canonically as text rather than fixed-width bytes means any `int` seed works — negative, or
larger than 64 bits. The derivation uses `hashlib`, never the builtin `hash()` — `hash()` is randomized
per process (the very thing ADR-0010 pins) and would make the split itself nondeterministic.

## Controlling the CSPRNG

`os.urandom`, `secrets`, and `random.SystemRandom` must yield from the seed during a run. A subtlety
worth knowing: shimming `os.urandom` alone is **not enough**. `random` binds the function at
import time (`from os import urandom as _urandom`), and `secrets` draws through `random.SystemRandom`, so
a later reassignment of `os.urandom` does not reach it: with only `os.urandom` patched,
`secrets.token_bytes` still returns unshimmed bytes, and patching `random._urandom` as well brings it under
control.

So the shim, installed for the duration of a run and removed after, patches **both** `os.urandom` and
`random._urandom`, routing each to the run's CSPRNG sub-stream. In audit mode the shim instead raises
`EntropyLeakError`, since CSPRNG use usually means the code wants real unpredictability — exactly what a
deterministic run cannot give.

The patches are process-wide, so they are guarded: runs on different threads take turns on a lock, the
shim and the tripwires act only on the thread that started the run, and a name is put back only if it
is still the one the run installed (ADR-0024).

## Pinning hash order

`PYTHONHASHSEED` randomizes `str`/`bytes` hashing, hence `set`/`dict` iteration order, per process. Any
such order that reaches scheduling or message handling is a silent entropy leak. It is the one source
fixed *before* interpreter start, so it cannot be shimmed from inside a run.

`check` and `replay` do not pin it (ADR-0015). A program whose own code depends on hash order calls
`seedloop.ensure_hash_seed(seed)` at its entry point, which **re-execs the interpreter** with
`PYTHONHASHSEED` set to a fixed value derived from the seed and carries on in the child. Two child processes
launched with the same `PYTHONHASHSEED` hash identically; a different value differs. The re-exec is a
one-time cost at the boundary and is invisible to user code. (The cleaner design keeps library code from
*depending* on hash order at all; the pin is the backstop for user code that does.)

## Network as scheduled events

The simulated transport (ADR-0006, full model in [network.md](network.md)) needs no new machinery — a
message in flight is a timer. `endpoint.send(dst, msg)` assigns the message a monotonic id, records a
`(now, "send", mid, src, dst)` event, draws a latency from the `"net"` sub-stream, and schedules a
delivery callback at `now + latency`. The callback records `(now, "deliver", mid, src, dst)`, appends
`(src, msg)` to `dst`'s receive queue, and wakes any `recv` waiting on it; a delivery to an unbound
address is dropped. The monotonic `mid` is the *stable* timeline identity — Python `id()`, `repr`, and
asyncio task names are not (see the timeline note below), so the network's send/deliver events make
replay-equivalence cover the network without leaking object identities. Reordering falls out for free:
two messages sent close together get independent latencies, so their arrival order can differ from send
order. Drop, duplicate, and partition are tweaks to whether and how many delivery timers a send
schedules (drawn from the `"faults"` sub-stream): a drop schedules nothing, a duplicate schedules a
second delivery, and a partition is a reachability check when the delivery fires. The reliable channel
schedules at a non-decreasing per-link delivery time so messages arrive in send order. Because every
delivery is an ordinary timer, network timing obeys the same deterministic heap as everything else.

## Faults as scheduled events

Faults are scheduled the same way (ADR-0022). `run_for` first calls `Transport._validate_fault` on every
entry in `faults` — cheap, entropy-free checks (a pinned value's shape, or whether enough bound addresses
exist to resolve one) — before committing any of them, so a later invalid fault can never leave an
earlier valid one already resolved and scheduled. Only once the whole list passes does it call
`Transport._commit_fault` on each, in list order: a `Fault` left unparameterized draws its target — and,
for `partition`/`slow_link`, its timing — from the `"faults"` sub-stream, so the order of `faults=[...]`
is itself part of the run's identity. Each commit registers timers that toggle state: a partition flips a
link's reachability at its start and clears it at its end (the resolved groups are recorded on the
timeline alongside the window, so a partition-dependent failure is diagnosable from the trace, not just
the seed); `slow_link` sets a latency multiplier for a window, fixed once at send time rather than
re-evaluated at delivery the way reachability is; `crash` adds the node to a permanently-crashed set at
its time (no clearing — a crash-stop model, not crash-recover), checked in `_deliver` ahead of the
reachability check so a crashed node's drop reason is never misattributed to a partition. Each scheduled
fault is keyed by its own monotonic id in a dedicated registry, kept separate from the scenario-driven
`world.net.partition`/`heal`'s single mutable slot, so one fault's end can never clobber a second,
independently-timed fault's still-active window; `_reachable` and the latency-multiplier lookup take the
union/product over every currently active entry. The fault schedule is therefore a deterministic function
of the seed, which is what makes "chaos" reproducible rather than random.

## Proving it: the timeline recorder

Determinism is *proven by replay*, not asserted. The **timeline** has two sources.
Scenario code adds entries itself: `world.record(event)` appends a `(virtual_time, event)` pair, so a
scenario logs the decisions whose reproducibility it cares about (its `rng` draws, its timed actions).
The network and fault scheduler add the rest automatically, stamped with the monotonic message and fault
ids described above (`send`, `deliver`, `drop`, `drop-partitioned`, `fault-partition-begin`, and so on) so
a partition- or timing-dependent bug shows up in the trace without a scenario having to record it by
hand. Two runs of the same seed must produce byte-identical timelines; a replay-equivalence test runs a
seed twice and asserts the traces are equal. This works because scheduling is deterministic (faithful
FIFO + virtual clock), so the two sources together capture everything that can vary. Python `id()`,
`repr`, and asyncio task names are not part of the contract; the monotonic ids are. The harness and the
rest of the verification strategy are in [testing.md](testing.md).
