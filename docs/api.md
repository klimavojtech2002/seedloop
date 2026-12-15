# Public API

The surface a user writes against, all of it implemented: `World` (its `seed`, `rng`, `now()`,
`start()`, `record()`, `timeline`), `check`, `replay`, `CheckResult`, `ensure_hash_seed`, and the error
types; the network port (`world.net`/`Transport`/`Endpoint`) with datagram delivery, reordering, loss,
duplication, partition/heal, and the reliable channel; the invariant API (`world.always`,
`InvariantError`) and the non-determinism auditor (`check(audit=True)` / `audit_mode`); the
time-advancing primitives `world.run_for(seconds=...)` and
`world.run_until(predicate, deadline=...)`, and the seed-scheduled fault handles
(`world.partition()`/`slow_link()`/`crash()`) consumed by `run_for(faults=[...])` (ADR-0022).
The shape follows the boundary in [scope.md](scope.md) and the decisions in
[decisions.md](decisions.md): user code is sans-I/O, talks to an addressed message port, and a run is a
pure function of its seed.


## The shape of a test

`RaftNode` and `at_most_one_leader` below stand in for your own protocol code and invariant; every
seedloop call shown runs on the current release.

```python
import seedloop


async def scenario(world: seedloop.World) -> None:
    # Build your nodes; each binds an address on the simulated network.
    nodes = [RaftNode(addr, world.net) for addr in range(5)]
    world.start(*nodes)

    # An invariant that must hold at every step, not just at the end.
    world.always(lambda: at_most_one_leader(nodes), name="at-most-one-leader")

    # Advance virtual time under faults the seed parameterizes.
    await world.run_for(seconds=10, faults=[world.partition(), world.slow_link()])


# Hunt across many seeded timelines; on failure, report the seed.
result = seedloop.check(scenario, seeds=10_000)
# A failure raises with:  seed=4823  → seedloop.replay(scenario, seed=4823)
```

`replay` re-runs that one seed, identically, as often as a debugger needs:

```python
seedloop.replay(scenario, seed=4823)
```

## Top-level functions

```python
Scenario: TypeAlias = Callable[[World], Awaitable[None]]


def check(
    scenario: Scenario,
    *,
    seeds: int | Iterable[int] = 1000,
    on_failure: Literal["raise", "return"] = "raise",
    audit: bool = False,  # run each seed under the non-determinism auditor (ADR-0008)
    max_steps: int | None = 10_000_000,  # fail a run that takes more loop steps (ADR-0025)
) -> CheckResult: ...


def replay(
    scenario: Scenario,
    *,
    seed: int,
    audit: bool = False,
    max_steps: int | None = 10_000_000,
) -> None: ...


@contextmanager
def audit_mode() -> Iterator[None]: ...  # trip on uncontrolled entropy; this thread only (ADR-0024)


def ensure_hash_seed(root_seed: int) -> None: ...
```

- **`check`** runs `scenario` once per seed. `seeds=N` runs seeds `0..N-1`; an iterable runs exactly
  those seeds. Each run is built from its seed alone (loop, clock, RNG, network, faults). The first seed
  whose run raises — an `assert`, a `SeedloopError`, or any exception from user code — is the failure.
  Calling `check` or `replay` from inside a running event loop is a usage error, raised at once
  and never reported as a failing seed. To run a sweep from async code, hand it to a worker thread:
  `await asyncio.to_thread(seedloop.check, scenario, seeds=...)`. If more than one thing goes wrong in
  a run (an invariant fails and the scenario's own cancel handler then raises, say), the first failure is
  the one reported and the others are attached to it as notes (`__notes__`); a `KeyboardInterrupt` or
  `SystemExit` is never swallowed or replaced.
  With `on_failure="raise"` (default) `check` re-raises it, tagged with the seed; with `"return"` it
  stops and returns the result for programmatic use. The optional Hypothesis extra offers
  `seedloop.hypothesis.seeds` and `given_seed` to explore seeds with Hypothesis (ADR-0020); `check`
  itself does not use it.
- **`replay`** rebuilds the exact World for one seed and runs it once. Same seed → same timeline → same
  outcome, within a minor version (ADR-0011).
- **`ensure_hash_seed`** pins `PYTHONHASHSEED` for the process by re-running the interpreter, for code
  that depends on `set`/`dict` iteration order. `check`/`replay` do not call it (re-execing a test runner
  is hostile); a user invokes it at their entry point before `check` (ADR-0015).

```python
@dataclass(frozen=True)
class CheckResult:
    checked: int  # how many seeds ran
    failing_seed: int | None  # first failing seed, or None if all passed
    error: Exception | None  # the exception that seed raised, or None
```

## `World`

Everything for one run, all derived from the seed. A user never constructs a `World`; `check`/`replay`
build it and pass it to the scenario.

```python
class World:
    seed: int  # this run's identity
    rng: random.Random  # seeded RNG for user code — use this, never the global random

    # --- core ---
    def now(self) -> float: ...  # current virtual time, seconds
    def start(
        self, *nodes: Node
    ) -> None: ...  # schedule each node's run(); a node that raises fails the run
    def record(
        self, event: object
    ) -> None: ...  # append (now, event) to the timeline (the determinism artifact)

    timeline: tuple[object, ...]  # read-only snapshot of recorded (virtual_time, event) pairs

    # --- network and faults ---
    net: Transport  # the simulated network (see below): delivery, loss/duplicate, partition, reliable

    # --- invariants ---
    def always(
        self, predicate: Callable[[], bool], *, name: str
    ) -> None: ...  # a continuous safety property

    # --- implemented ---
    async def run_for(self, *, seconds: float, faults: Sequence[Fault] = ()) -> None: ...
    async def run_until(
        self, predicate: Callable[[], bool], *, deadline: float | None = None
    ) -> None: ...
    def partition(self, *groups: Collection[Address]) -> Fault: ...
    def slow_link(
        self, a: Address | None = None, b: Address | None = None, *, factor: float | None = None
    ) -> Fault: ...
    def crash(self, node: Address | None = None, *, at: float | None = None) -> Fault: ...
```

- **`rng`** is the user's entropy. Calling the global `random`, `os.urandom`, or `secrets` inside a run
  is an entropy leak; the auditor (ADR-0008) turns it into an `EntropyLeakError` rather than letting it
  pass.
- **`now`** reads the virtual clock; it advances instantly via autojump (ADR-0005), so a 10-second
  scenario runs in milliseconds.
- **`always`** registers an invariant checked after every scheduling step. The first step where
  `predicate()` is false raises `InvariantError(name)` — which is what `check` catches and ties to the
  seed. Invariants are how a *continuous* property ("never two leaders") is enforced, versus an `assert`
  at the end that only checks the final state.
- **`run_for`** advances virtual time by `seconds`, resolving and scheduling each of `faults` as it does
  (ADR-0022). A fault left unparameterized (`world.partition()` with no groups, `slow_link()` with no
  endpoints, `crash()` with no node) lets the **seed** decide its details — which nodes, and (except
  `crash`'s `at`) when and for how long — so chaos is reproducible, not random. See Faults below.
- **`run_until`** advances until `predicate()` holds, checked after every scheduling step (the same
  cadence as `always()`). `deadline`, if given, is a **virtual duration from the call** (matching
  `run_for`'s `seconds`): if the predicate has not become true within it, `run_until` raises
  `TimeoutError`; if both become true in the same step, the predicate wins (ADR-0021). With no deadline
  and nothing left to make progress, the existing `DeadlockError` guard applies; if tasks keep the loop
  busy without the predicate ever holding, `max_steps` ends the run with `LivelockError`. Only one `run_until` may be active at a time; a nested or concurrent call raises
  `SeedloopError`. Useful for "run until the cluster converges".

## The network port

The sans-I/O seam. User code sends and receives typed messages through an **addressed endpoint**; it
never touches a socket. The `Endpoint` *is* the port — the small `Protocol` a node's logic depends on,
so a production user could back it with a real transport (ADR-0007). `Transport` is `world.net` itself,
seedloop's concrete deterministic network, whose `bind` hands out endpoints. One endpoint has one logical
receiver: concurrent `recv` on the same endpoint is not supported.

```python
Address: TypeAlias = int  # a node's address on the simulated network
Message: TypeAlias = object  # an opaque payload; seedloop never inspects it


class Endpoint(Protocol):  # the sans-I/O port a node holds
    address: Address

    async def send(self, dst: Address, msg: Message) -> None: ...
    async def recv(self) -> tuple[Address, Message]: ...  # (src, msg), blocks until one arrives


class Transport:  # the concrete simulated network (world.net)
    def bind(
        self, address: Address, *, reliable: bool = False, loss: float = 0.0, duplicate: float = 0.0
    ) -> Endpoint: ...
    def partition(self, *groups: set[Address]) -> None: ...  # split the network
    def heal(self) -> None: ...  # restore full connectivity
```

- **`bind`** gives a node its endpoint. `reliable=False` (default) is an unreliable datagram channel
  where the seed delays and reorders messages; `loss`/`duplicate` are per-message probabilities on the
  endpoint's outgoing links, and `reliable=True` gives no-loss, in-order delivery (ignoring
  loss/duplicate) for protocols that assume per-connection ordering (ADR-0006). All implemented.
- **`partition(*groups)` / `heal()`** split the network and restore it, immediately, right when the
  scenario calls them; a cross-group message is dropped at delivery while the split holds (ADR-0016).
  This is a different method from `world.partition()` below — that one returns a seed-*timed* `Fault`
  handle for `run_for(faults=[...])` rather than acting right away (ADR-0022).
- **`send`** enqueues a message for `dst`; it returns once enqueued, not on delivery (delivery is a
  later scheduled event whose timing the seed owns). **`recv`** yields the next message for this
  endpoint, blocking in virtual time until one is scheduled to arrive.
- **`Message` is opaque.** seedloop schedules and orders messages but never reads them, so the
  *content's* determinism is the user's responsibility (don't put an unordered `set` on the wire and
  rely on its iteration order); the *delivery's* determinism is the World's. Messages are delivered by
  reference, not copied — treat a sent message as immutable, since mutating it after `send` would change
  what a later delivery sees.

A **`Node`** is just user code: any object with `async def run(self) -> None`. `world.start(*nodes)`
schedules each `run()` as a task. There is no required base class.

```python
class Node(Protocol):
    async def run(self) -> None: ...
```

## Faults

`Fault` is a public union of three frozen dataclasses, produced by the `world.partition`/`slow_link`/
`crash` constructors (on `World`, not `world.net`) and consumed by `run_for(faults=[...])`. The
constructors are seed-parameterized: pin the arguments to force a specific fault, or leave them out to
let the seed choose within the run. A handle does nothing on its own — it is an inert, immutable record
of what was pinned until `run_for` resolves and schedules it; the concrete types are exported so a caller
can `isinstance`-narrow one out of a `faults=[...]` list.

```python
Fault: TypeAlias = "PartitionFault | SlowLinkFault | CrashFault"


@dataclass(frozen=True)
class PartitionFault:
    groups: tuple[frozenset[Address], ...] = ()


@dataclass(frozen=True)
class SlowLinkFault:
    a: Address | None = None
    b: Address | None = None
    factor: float | None = None


@dataclass(frozen=True)
class CrashFault:
    node: Address | None = None
    at: float | None = None
```

- **`partition(*groups)`** splits the network so messages cross group boundaries only after the
  partition heals. `partition(a, b)` splits the two given groups; `partition()` lets the seed pick a
  genuine two-way split of the addresses bound when `run_for` schedules it. Timing (when, for how long)
  is always seed-chosen — there is no parameter to pin it.
- **`slow_link(a, b, *, factor)`** multiplies latency on the `a↔b` link (or a seed-chosen link); a large
  `factor` is a near-stall short of a full partition. `factor=None` (default) lets the seed choose the
  multiplier (drawn from `[2.0, 50.0]`); pin it (must be `> 1.0`) to force a regime. Timing is always
  seed-chosen, same as `partition`.
- **`crash(node, *, at)`** cuts `node` off the network, both directions, from virtual time `at` onward
  for the rest of the run — no restart, no heal (a crash-stop model, ADR-0022). `at`, unlike
  `partition`/`slow_link`, can be pinned: a virtual duration from the `run_for` call that consumes this
  fault (matching `run_for`'s own `seconds`), left `None` to let the seed choose it.

## Errors

```python
class SeedloopError(Exception): ...  # base for everything seedloop raises


class DeadlockError(SeedloopError): ...  # the run is quiescent with tasks still awaiting


class LivelockError(SeedloopError): ...  # the run used up max_steps without finishing


class TeardownError(SeedloopError): ...  # cleanup after the scenario did not finish


class InvariantError(SeedloopError): ...  # an always(...) invariant was violated


class BoundaryError(SeedloopError): ...  # a call the loop rejects, or a real thread under audit


class EntropyLeakError(
    BoundaryError
): ...  # uncontrolled entropy touched under audit (carries .source)
```

`SeedloopError`, `DeadlockError`, `LivelockError`, `TeardownError`, `InvariantError`, `BoundaryError`,
and `EntropyLeakError` are all implemented; `EntropyLeakError` is raised by the non-determinism auditor under `check(..., audit=True)`.

- **`InvariantError`** carries the invariant `name` and the virtual `time` of the violation; an
  `always(...)` property that becomes false raises it, and `check` reports it as that seed's failure.
- **`DeadlockError`** is raised when no task can make progress and nothing is scheduled to wake one — a
  deadlock in the simulated world. seedloop raises it instead of hanging (as a real program would), so
  the deadlock surfaces as that seed's failure.
- **`LivelockError`** is raised when a run takes more than `max_steps` loop steps (default ten million)
  without finishing. A task that never waits, such as `while not done: await asyncio.sleep(0)`, keeps the
  ready queue busy, so the virtual clock cannot advance and a real loop would spin; the error names the
  virtual time and the running tasks. The limit counts the run and the two steps that follow the
  scenario; `max_steps=None` removes it. It must be a positive `int` or `None`, otherwise `check` and
  `replay` raise `SeedloopError` before running anything.
- **`TeardownError`** is raised when cleanup after the scenario does not end: a task swallows
  cancellation, or cancel handlers keep starting new tasks. Teardown cancels what is left in rounds
  (creation order), each round limited to 100 000 steps plus 100 per task, for at most 100 rounds. If a
  scenario failure is already in flight, that failure stays the error and the `TeardownError` becomes a
  note on it.
- `DeadlockError` lists up to 20 blocked tasks (creation index, coroutine, what each awaits). A
  `sleep(math.inf)` with nothing else scheduled is a deadlock, not a wake-up at `t=inf`.
- **`BoundaryError`** is raised when a run calls one of the loop's own I/O methods (`run_in_executor`,
  and its connect, listen, DNS and subprocess calls), and, with `audit=True`, when it starts a real
  thread (ADR-0002). A blocking call made directly, such as a plain `socket`, the `subprocess` module
  or `multiprocessing`, is not intercepted. The other low-level socket methods raise
  `NotImplementedError`.
- **`EntropyLeakError`** is the auditor's tripwire (ADR-0008): an uncontrolled `os.urandom`, `secrets`,
  real time, or unseeded `random` call surfaces as a loud, reproducible failure on the seed that hit it.

## Replay stability

With the same seed and the same **minor version**, a run reproduces the same timeline and outcome — this
is the contract `replay` rests on. It is enforced two ways: replay-equivalence tests prove a seed is stable
within a run, and a committed **golden timeline** (`scripts/pin_replay.py`, checked on the CI matrix)
fails on any silent drift of one canonical scenario versus the pinned commit (see
[testing.md](testing.md)). **Across minor versions it is not guaranteed:** a change to scheduling, the
fault model, or entropy derivation can move what a seed produces, and the changelog calls out any such
change; a patch release keeps it unless its entry says a bug fix changed an outcome. The hierarchical
seed-splitting of ADR-0009 is what keeps a seed stable under ordinary refactors. Practical consequence:
a seed you keep in a regression test is valid for the minor version you found it on; re-pin it after
a minor upgrade.

It is a statement about seedloop, not about CPython. The golden timeline and the scenario corpus are
checked on CPython 3.12 to 3.14 in every CI run, and the `random` functions seedloop draws from gave
identical bytes on 3.9, 3.11 and 3.13 when measured, but the interpreter does not promise it. Draws you
make yourself through functions that call the C math library (`gauss`, `expovariate`) are not promised
to match across operating systems.
