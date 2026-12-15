# Decision records

Short records of the non-obvious choices in `seedloop` and the reasoning behind them, so a reviewer
can see *why*, not just *what*. Several of these are scoping decisions, taken by looking for the
strongest argument against the project first — the boundary in [scope.md](scope.md) is their
consequence.

Format: **Context → Decision → Consequences.** Status is `Accepted` unless noted.

---

## ADR-0001 — Abstract transport (sans-I/O), not real sockets

**Status:** Accepted

**Context.** A DST tool could try to drive *real* network I/O through its custom event loop, so that
unmodified apps "just work." That path is a multi-person-year effort with leaks
even then: it requires implementing enough of CPython's private, unstable `BaseEventLoop` interface to
satisfy real drivers; building a faithful TCP/IP simulation (its own multi-month subsystem — `madsim`
had to fork `tokio` *and* `tokio-postgres`); and it still loses determinism wherever a C extension
reads the clock or OS RNG directly, invisibly to a Python-level shim. Whole-program determinism is why
Antithesis works at the hypervisor level, intercepting every syscall — not something a library can do.

**Decision.** `seedloop` does not drive real I/O. Users write their protocol against an **abstract
transport** (the sans-I/O pattern); `seedloop` supplies a simulated implementation. The controllable
seam is small, pure-Python, and tool-defined.

**Consequences.**
- Dodges the two open-ended hard parts (a correct custom loop over private APIs, and a faithful TCP
  stack), keeping the project small enough to verify.
- The determinism guarantee is real because the seam is fully controlled.
- Trade-off: code wired directly to real drivers must first be refactored to sans-I/O to be testable.
  That refactor is exactly what makes code testable *and* reusable — DST and sans-I/O are natural
  partners — so the constraint is a feature, stated plainly rather than hidden.

---

## ADR-0002 — Single-threaded `asyncio` only; threads and `multiprocessing` are out

**Status:** Accepted

**Context.** Determinism requires one cooperative thread of control. Real OS threads preempt at
unobservable points and the GIL does not make interleavings reproducible; `multiprocessing` has
separate memory and OS scheduling. This is the same wall that blocks DST in Go.

**Decision.** Target single-threaded `asyncio`. Inside a simulated run, the loop rejects
`run_in_executor` and its own connect, listen and subprocess calls, and `audit=True` rejects a real thread.
The rest is not intercepted, and it is not pretended to be controlled.

**Consequences.**
- The supported model is exactly the one where determinism is achievable; `asyncio`'s single-threaded,
  FIFO event loop is an unusually good substrate (better than Go, comparable to Rust).
- Trade-off: thread-pool-bound code is not covered. Acceptable — that code is not what DST is for, and
  claiming otherwise would break the guarantee.

---

## ADR-0003 — The seed is the reproduction

**Status:** Accepted

**Context.** The entire value of DST is turning an irreproducible failure into a reproducible one.

**Decision.** A run is a pure function of its seed: the loop, clock, RNG, network, and fault schedule
are all derived from it. The contract is **same seed → same timeline → same outcome.** A failing run
reports its seed; `replay(scenario, seed)` reproduces the exact timeline on demand.

**Consequences.**
- Debugging a concurrency bug becomes ordinary: replay the seed under a debugger as many times as
  needed.
- Requires total discipline about entropy — any uncontrolled source (see scope.md) breaks the
  contract, which is why the boundary is drawn so strictly and enforced by the non-determinism auditor
  (ADR-0008, implemented).

---

## ADR-0004 — Build the runtime; borrow the exploration engine (Hypothesis)

**Status:** Accepted

**Context.** DST has two halves: a deterministic *runtime* (the hard, missing piece in Python) and an
*explorer* that generates many cases and shrinks failures to a minimal one. Python already has a
mature explorer in Hypothesis (seeded generation + shrinking), but no deterministic runtime.

**Decision.** `seedloop` builds the runtime — the genuinely unbuilt part — and integrates with
Hypothesis as the seed-exploration and shrinking driver rather than reinventing it.

**Consequences.**
- Effort concentrates on the novel contribution; case generation and minimization come from a mature
  library.
- Trade-off: a dependency and an integration boundary to keep clean — worth it to avoid rebuilding a
  hard, solved problem.

---

## ADR-0005 — Virtual time with autojump, owned by the loop

**Status:** Accepted

**Context.** Tests of timing-sensitive logic must control time, and must not actually wait. Globally
freezing the clock (e.g. `freezegun`) breaks `asyncio`, which needs a working `monotonic()`.

**Decision.** The loop owns a virtual clock: `loop.time()` returns simulated monotonic time, and when
every task is blocked the clock jumps to the next scheduled timeout — the autojump design from `trio`'s
`MockClock`, ported onto `asyncio`.

**Consequences.**
- A ten-second scenario runs in milliseconds; time is fully deterministic and under the seed's control.
- Sidesteps the known `freezegun`/`asyncio` conflict by owning time inside the loop rather than
  patching it globally.

---

## ADR-0006 — Datagram transport by default; reliable, ordered delivery is opt-in

**Status:** Accepted

**Context.** The simulated transport could model anything from a bare message channel to a faithful
TCP stream (byte sequencing, connection lifecycle, flow control). Full TCP fidelity is a multi-month
subsystem on its own — it is why `madsim` had to fork both `tokio` and `tokio-postgres` — and it
re-opens the open-ended work ADR-0001 was drawn to avoid. The protocols seedloop targets (Raft, gossip,
CRDTs) are specified against an *unreliable* network and provide their own retries and ordering; the
faults DST exists to inject — loss, reordering, duplication, delay — are exactly the ones an unreliable
datagram channel exposes.

**Decision.** The default transport is an unreliable datagram channel: discrete messages, where the
seed decides latency, reordering, duplication, drop, and partitions. A **reliable, ordered** channel is
available per link as an opt-in policy for protocols that legitimately assume per-connection ordering —
implemented as a delivery policy over the same channel, not a TCP stack.

**Consequences.**
- The modeled surface stays small and pure-Python, keeping the determinism seam fully controlled.
- The default matches what consensus/replication code already assumes, so the demo is honest.
- Opt-in ordering covers TCP-assuming protocols without building TCP; the cost is one delivery-policy
  flag, not a stream implementation.
- Trade-off: byte-stream semantics (partial reads, Nagle, backpressure) are not modeled. Out of scope by
  the same reasoning as ADR-0001 — and stated, not hidden.

---

## ADR-0007 — User code talks to an addressed message-passing port, not a stream

**Status:** Accepted

**Context.** ADR-0001 fixes the *sans-I/O* boundary; this ADR fixes its shape. The options were a
byte-stream interface (simulated `StreamReader`/`StreamWriter`), explicit per-link channel objects, or
address-based message passing. A stream interface drags in the TCP fidelity ADR-0006 rejects and couples
the tool to `asyncio`'s stream internals; per-link channel objects add ceremony that node-addressed
protocols (Raft broadcasts to peers) do not want.

**Decision.** User code sends and receives **typed messages through an addressed transport port**: a node
binds an address (`endpoint = world.net.bind(addr)`), then `await endpoint.send(dst, msg)` enqueues a
message and `await endpoint.recv()` receives the next one. The port is a small abstract interface (a
`Protocol`); seedloop supplies the deterministic implementation, and a production user could supply a
real one.

**Consequences.**
- This is the ports-and-adapters boundary in its plainest form, which is exactly what makes the code
  both testable and reusable.
- It is consistent with the discrete-message model of ADR-0006 and with the README example, which the
  API spec (`api.md`) now treats as a commitment rather than an illustration.
- Trade-off: code written against `StreamReader`/`StreamWriter` must adapt to the message port to be
  tested — the same refactor ADR-0001 already requires.

---

## ADR-0008 — The non-determinism auditor uses runtime tripwires, not static scanning

**Status:** Accepted

**Context.** An auditor has to catch entropy leaking past the boundary (uncontrolled
`os.urandom`, real time, threads). It could scan user source statically, trip at runtime,
or both. Static analysis of arbitrary Python is unreliable — dynamic imports and `getattr` defeat it,
and it reports leaks that never execute.

**Decision.** The auditor works by **runtime tripwires**. The World already owns every entropy source;
in audit mode the same interception points raise a specific `EntropyLeakError` instead of
silently substituting a seeded source. A leak therefore surfaces as a loud, reproducible failure on the
seed that triggered it.

**Consequences.**
- Consistent with the project's rule that determinism is *proven*, not asserted: a leak fails a run.
- Near-free — it reuses the shims the World installs anyway.
- No false positives from unexecuted code.
- Trade-off: a leak on a path no test exercises is not caught. Accepted; the seed sweep is what drives
  paths, and static scanning is deferred (below) rather than relied upon.

**Implemented** as opt-in `check(..., audit=True)` / `replay(..., audit=True)` (and the `audit_mode()`
context manager). The tripwires cover real time (`time.*`), the unseeded global `random.*`,
`os.urandom`/`secrets`, and a bare `threading.Thread`; the loop already rejects its own
I/O calls (`run_in_executor`, and its connect, listen and DNS calls) in every mode. Interception is
by module attribute, so it catches the common call form (`time.monotonic()`) but not a name bound
before the audit started — the same caveat as the CSPRNG shim, stated in `scope.md`.

---

## ADR-0009 — Entropy is derived by hierarchical seed-splitting, not one shared stream

**Status:** Accepted

**Context.** Every component that needs randomness (network latency and delivery order, the fault
schedule, the CSPRNG shim, user RNG) draws from the run's seed. If they all pull from one shared PRNG
stream, the sequence each component sees depends on how many values every *other* component happened to
draw — so adding or reordering a draw anywhere silently changes every downstream timeline, and a recorded
seed stops reproducing across versions.

**Decision.** The root seed is **split into independent named sub-streams**, one per component, derived
deterministically from the root (e.g. by hashing the root seed with a stable component label). Each
component draws only from its own stream.

**Consequences.**
- Components are isolated: adding a draw in one does not perturb the others' sequences.
- Replay is far more stable across code changes, which ADR-0011 depends on.
- Trade-off: every entropy consumer must take its stream from the World rather than calling `random`
  directly — enforced by the boundary and the auditor (ADR-0008), so it is a discipline the design wants
  anyway.

---

## ADR-0010 — `PYTHONHASHSEED` is pinned by a re-exec launcher

**Status:** Accepted

**Context.** Hash randomization makes `set`/`dict` iteration order vary between processes. Iteration
order that reaches scheduling or message ordering is an entropy leak (the classic silent back-door noted
in the DST literature). Unlike every other source, this one is fixed by the interpreter *before* any
seedloop code runs, so it cannot be shimmed from inside the run. Verified during design: reassigning
`os.urandom` at runtime does **not** control `secrets`/`random`, because `random` binds `from os import
urandom as _urandom` at import — so the CSPRNG shim must patch `random._urandom` too, and hash order
must be fixed even earlier, at process start.

**Decision.** When a run needs a pinned hash seed, seedloop **re-runs the interpreter** with
`PYTHONHASHSEED` set to a fixed value derived from the run seed (confirmed: two child processes with the
same value hash identically; a different value differs). It re-runs `sys.orig_argv` — the full original
command, so a `-c`/`-m` invocation is reproduced, not just `python script.py`. POSIX replaces the process
in place (`os.execve`); Windows has no in-place `exec`, so it spawns the child and exits with the child's
return code (verified on Windows: in-place `execve` there loses output and the exit code). A guard env var
prevents infinite recursion. The CSPRNG shim separately patches both `os.urandom` and `random._urandom`.

**Consequences.**
- Hash-order entropy is removed at the only point it can be — before interpreter start.
- The primary guarantee is that seedloop's own library code never depends on hash order; the pin is a
  backstop for *user* code that does. A replayed seed re-derives the same `PYTHONHASHSEED` it had when
  found, so reproduction holds regardless of whether a sweep pins once per child or per seed — that
  execution detail is not a correctness question, precisely because library code
  does not rely on the value.
- Cost: a one-time process re-exec at the boundary; invisible to user code.
- Trade-off: a run that pins the hash seed starts a child process. Acceptable and bounded; the
  alternative is an uncontrollable leak.

---

## ADR-0011 — Replay is stable within a minor version, not across

**Status:** Accepted

**Context.** "The seed is the reproduction" (ADR-0003) is only useful if a recorded seed still
reproduces later. But any change to scheduling, the fault model, or entropy derivation can change the
timeline a seed produces. Promising cross-version stability would freeze the internals; promising nothing
would make recorded seeds worthless.

**Decision.** With the same seed and the same **minor version** of seedloop (`0.4.x`), a run yields the
same timeline and outcome; this is a supported contract, covered by replay tests. A patch release keeps
it except where its changelog entry says a bug fix changed an outcome. **Across minor versions** it is
not guaranteed — a changelog entry calls out any timeline-affecting change. The hierarchical
seed-splitting (ADR-0009) is what makes stability hold under ordinary refactors.

The contract does not extend to the interpreter. The `random` functions seedloop draws from gave
identical bytes on CPython 3.9, 3.11 and 3.13 when measured, but that is not a CPython guarantee. A
golden timeline and a scenario corpus pin the output on 3.12 to 3.14 in every CI run. Draws a user makes
through functions that call the C math library (`gauss`, `expovariate`) are not promised to match
across operating systems.

**Consequences.**
- Users can trust a recorded seed within the minor version they found it on, and know exactly when that
  trust resets.
- The internals stay free to improve across minor versions without a false stability promise.
- Trade-off: a long-lived seed must be re-pinned after a minor upgrade. Stated in `api.md`, not implied.

---

## ADR-0012 — Preserve asyncio's `call_soon` FIFO order; explore interleavings through I/O timing

**Status:** Accepted

**Context.** A DST loop could randomize the order in which already-ready callbacks run — as `madsim` does
on `tokio` — to explore more interleavings. But `asyncio` *documents* `call_soon` as running callbacks in
registration order, and correct code is allowed to rely on it. Permuting that order would manufacture
"failures" from code that is in fact correct, and make seedloop an unfaithful `asyncio` loop. `tokio` has
no equivalent documented cross-task ordering contract, so its model does not transfer.

**Decision.** seedloop preserves `call_soon` FIFO order and adds only the `(when, seq)` timer tie-break
for equal deadlines (ADR-0009 covers entropy derivation; this is a deterministic counter, not RNG). It
injects nondeterminism where a real deployment actually has it — the timing and order of I/O readiness,
modelled as the simulated network's seeded delivery (ADR-0006) — not by reordering ready callbacks.
Interleaving exploration therefore comes from the simulated network; the core loop on its own delivers
reproducible, instant runs.

**Consequences.**
- seedloop stays a faithful drop-in `asyncio` loop. A run that passes then fails across seeds reflects
  real I/O-timing nondeterminism, not a broken runtime contract — so no false positives from legitimate
  `call_soon` reliance.
- The exploration lever is the network model, where production async nondeterminism actually lives — the
  same stance as FoundationDB (simulate the network/disk, run the logic deterministically).
- Trade-off: interleavings reachable *only* by reordering same-instant ready callbacks are not explored.
  Accepted — a correct `asyncio` program is never exposed to that reordering, so exploring it would report
  non-bugs. A future opt-in "aggressive scheduling" mode could add it, carrying this caveat; deferred.

---

## ADR-0013 — Subclass `BaseEventLoop`; replace the `select()` poll, keep asyncio's scheduling core

**Status:** Accepted; the loop also keeps its own clock and timer heap (ADR-0005). What it inherits
is the ready queue and the Task/Future machinery.

**Context.** The deterministic loop could be written from scratch against `AbstractEventLoop`, or built
by subclassing `asyncio.BaseEventLoop` and overriding the parts that touch I/O. asyncio's scheduling
core — the `call_soon` FIFO ready queue, `run_until_complete`, Task/Future integration, and the
running-loop and async-generator bookkeeping — is already deterministic and is the same code every
asyncio program runs; the only nondeterministic seam is the I/O poll inside `_run_once`
(`selector.select()`).

**Decision.** seedloop subclasses `BaseEventLoop` and overrides `_run_once` to drop the poll (plus
`time()`, `call_at`/`call_later` with its own timer heap, and inert
`_process_events`/`_write_to_self`). The real-I/O entry points — `run_in_executor`, `sock_connect`/`sock_recv`/`sock_sendall`,
`getaddrinfo`, `add_reader`/`add_writer`, `create_connection`/`create_server`,
`call_soon_threadsafe` — are overridden to raise `BoundaryError`; the other low-level socket methods
raise `NotImplementedError`. `BaseEventLoop`, unlike
`BaseSelectorEventLoop`, creates no selector and no self-pipe, so no real socket exists in the loop.

**Consequences.**
- The scheduling semantics are CPython's own, tested semantics — the premise of the whole project
  ("asyncio's scheduling is already deterministic; we replace the poll and the clock"). Reimplementing them from
  scratch would risk diverging from asyncio and weakening the faithful-loop claim.
- The effective surface is the scheduling part; the I/O surface raises — matching `scope.md` by
  construction.
- Trade-off: the loop touches `BaseEventLoop` internals the type stubs do not expose — `_check_closed`,
  `_ready`, and `_stopping` — so a few localized `# type: ignore[attr-defined]` are needed; we are a
  `BaseEventLoop` subclass mirroring its own `_run_once`.

---

## ADR-0014 — `pytest-timeout` for hang-safe tests

**Status:** Accepted

**Context.** A bug in the event loop (a broken autojump, a missing timer promotion) can livelock a
simulated run — a real `asyncio` program would hang there too. Under plain `pytest` a hanging test blocks
the whole suite and CI indefinitely instead of failing. The deterministic core needs a real-time
safety net so a hang regression fails fast.

**Decision.** Add `pytest-timeout` as a **dev-only** dependency with a 30-second per-test cap
(`[tool.pytest.ini_options] timeout = 30`). It is test infrastructure, not a runtime dependency; the
shipped package still has zero third-party dependencies.

**Consequences.**
- A hang becomes a fast, visible test failure instead of an indefinite block (tested: a planted
  autojump bug trips the cap).
- No runtime impact — `pytest-timeout` is in the `dev` extra only.
- Trade-off: a legitimately slow test would trip the cap; a non-issue here, since the whole suite runs in
  virtual time and finishes in milliseconds.

---

## ADR-0015 — `check`/`replay` do not pin `PYTHONHASHSEED`; pinning is opt-in

**Status:** Accepted

**Context.** ADR-0010 gives a launcher that pins `PYTHONHASHSEED` by re-running the interpreter. An
earlier design leaned toward `check` re-execing once into a pinned child and sweeping there. That has a
problem: the launcher re-runs the *whole* process, and `check` typically runs under a test
runner — implicitly re-execing `pytest` from inside a test is hostile (it restarts the entire run).

**Decision.** `check`/`replay` do **not** pin the hash seed. The determinism guarantee rests on
ADR-0010's primary point: seedloop's own library code never depends on hash order. A user whose *own*
code depends on `set`/`dict` iteration order can call `seedloop.ensure_hash_seed(seed)` at their entry
point (before `check`), where re-execing the process is expected and safe.

**Consequences.**
- No surprise process restarts inside a test runner; `check` sweeps in-process, building a fresh `World`
  per seed with no shared state.
- The hash-seed backstop is available but explicit, matching where the cost (a re-exec) is acceptable.
- Trade-off: a user relying on hash-ordered iteration without calling `ensure_hash_seed` could see a
  cross-process replay diverge. Documented; the in-process replay within one run is unaffected.

---

## ADR-0016 — Scenario-driven partitions now; seed-scheduled faults deferred

**Status:** Accepted; the seed-scheduled faults it defers were implemented later (ADR-0022).

**Context.** The API document sketched a `world.run_for(seconds=..., faults=[world.partition(), ...])` API where
the *seed* chooses fault timing (which links partition, when, for how long). Building the fault model
showed that API couples fault injection with a time-advancing primitive (`run_for`) and a fault-handle
constructor set — a larger surface than the fault *mechanism* itself.

**Decision.** seedloop implements the fault mechanism with the seed driving all message-level chaos —
per-message loss and duplication drawn from the `"faults"` sub-stream, partition reachability evaluated
at delivery time — while the scenario drives *topology* explicitly: `world.net.partition(*groups)` and
`world.net.heal()`. A duplicate shares the original message's `mid` (it *is* the same message arriving
twice, so a dedup test can assert "same id seen twice"). The seed-scheduled `run_for(faults=[...])` API,
the fault-handle constructors (`partition()`/`slow_link()`/`crash()` as handles), and node crash stay
design.

**Consequences.**
- The DST payoff is reached now: message timing, loss, and duplication under a partition are a
  reproducible function of the seed, so a partition-dependent bug is surfaced by `check` and replayed by
  `replay` — demonstrated by a test.
- The fault *timing* a scenario sets is explicit rather than seed-chosen; a sweep still explores many
  message timings under it. Seed-scheduled fault timing is a clean later add (`run_for`), deferred
  honestly, not faked.
- Trade-off: per-endpoint `loss`/`duplicate` is a coarser model than a per-`(src, dst)` link matrix.
  Acceptable for the protocols seedloop targets; a finer model is a later refinement.

---

## ADR-0017 — Invariant API in the core; Hypothesis as an optional extra

**Status:** Accepted

**Context.** ADR-0004 plans Hypothesis as the seed-exploration and shrinking engine. The natural reading
is to wire it into `check`, but that makes Hypothesis a *runtime* dependency of every seedloop install —
and seedloop's core has, deliberately, zero runtime dependencies (a property reviewers and users value).
The invariant API (`world.always`) is separate: it is pure seedloop, no dependency, and it is what a
scenario needs to state a continuous safety property (the Raft demo's "at most one leader").

**Decision.** Ship the invariant API in the core now (`world.always(predicate, name=...)` →
`InvariantError`, checked after every step). Defer the Hypothesis integration to a later change, as an
**optional extra** (`pip install seedloop[hypothesis]`), so the core stays dependency-free and a user who
wants property-based input generation + shrinking opts in.

**Consequences.**
- The core remains zero-runtime-dependency; the demo-critical ergonomic ships without entangling a heavy
  dep into everyone's install.
- DST and property-based testing stay complementary (ADR-0004): the invariant API is the "what must
  always hold" half; the optional Hypothesis extra is the "explore and shrink inputs" half.
- Trade-off: the headline "integrates with Hypothesis" arrives separately. Worth it — the integration is
  cleaner as an opt-in extra than baked into `check`, and the invariant API is independently valuable.

---

## ADR-0018 — The Raft demo proves the framework with a toggled, labelled bug

**Status:** Accepted

**Context.** The project needs an end-to-end proof a reviewer can run: a real protocol under seedloop
where a concurrency bug is found and replayed. The risk is over-claiming —
presenting a *planted* bug as a *discovered* flaw in canonical Raft, or shipping a demo whose "bug" is
actually an unintended mistake in the harness.

**Decision.** The demo is a small Raft **leader election** (election safety only; log replication,
persistence, and membership changes are explicitly out of scope). It carries a `buggy` toggle: the
correct path enforces the single-vote-per-term rule, the buggy path omits it (a node can vote for two
candidates in one term). In a three-node cluster the buggy path lets two candidates each reach a majority
and lead the same term — split-brain. (Why the rule prevents it: the single shared third voter can break
the tie only once, so one candidate gets two votes and the other one — never two majorities.) A seed sweep finds a violating seed for the buggy path and `replay`
reproduces it; the **same sweep over the correct path finds no violation**. That two-sided result is the
proof and the honesty guard: the violation is the toggled flaw, not the harness. Election timeouts are
drawn from `world.rng`, so the seed owns the race.

**Consequences.**
- A runnable, honest centrepiece: the bug is real (a missing safety rule that causes the canonical
  split-brain the majority rule exists to prevent), labelled as a toggle, and the corrected control rules
  out a harness artefact.
- Building it validated the framework end to end (loop + clock + entropy + network + faults + invariants
  + check/replay composed against a non-trivial protocol) — and exposed a subtle bug in an early
  "correct" election (a same-term vote reset on heartbeat), exactly the class of bug DST catches.
- Trade-off: election-only is not full Raft. Stated plainly; election safety is *the* Raft safety
  property and split-brain is its canonical violation — enough to be real, log replication noted as a
  later extension.

---

## ADR-0019 — Mutation testing as a CI gate with a reviewed equivalent-mutant baseline

**Status:** Accepted

**Context.** A green suite proves the tests *run*, not that they would *catch a regression*. For a tool
whose whole value is the determinism guarantee, "the tests pass" must mean "a broken guarantee fails a
test" — measured, not asserted. Off-the-shelf runners were a poor fit: `mutmut` has no native Windows
support, and a bare survivor count is noise without a way to separate real gaps from equivalent mutants.

**Decision.** A small in-repo harness (`scripts/mutation_sweep.py`, libcst) applies one operator or
constant swap at a time to the library, runs the suite, and reports survivors. Survivors are compared to
a **reviewed baseline** (`scripts/mutation_baseline.txt`) of genuinely equivalent mutants — each line
carries the reason it changes no observable behaviour. The `mutation` CI job fails on any deviation: a
new survivor (a real gap — add a test), a baselined one that now dies (tighten the baseline), or a
baseline entry whose code has changed (stale; re-review it). The
`demos/` package is excluded: it is a worked example validated end to end by its Raft split-brain sweep,
not held to per-branch kills. The survivor set is stable per platform, but OS-branching code (the
hash-seed launcher, which re-execs the interpreter) is exercised differently per OS, so the gate runs
on the single platform the baseline was generated and reviewed on rather than baselining OS-specific
survivors as if equivalent.

**Consequences.**
- "No falsely-green test" becomes an enforced, reviewable claim: the baseline is a short, justified list
  (counter starts, measure-zero float comparisons, an unreachable default), and anything else fails CI.
- Adding libcst as a CI-only extra (`.[mutation]`), never a runtime dependency; the wheel stays zero-dep.
- Trade-off: the baseline is keyed by function, by the position of the mutation inside that function
  and by a hash of the original line, not by line number. An edit elsewhere in the file leaves the
  entries alone; an edit to a listed line, or a new mutation site earlier in the same function,
  makes the entry stale and needs a conscious `--update` and re-review: intended friction, not
  accidental drift. Mutations run in a temporary copy of `src/`, never in the working tree, and the
  list can be split into shards to keep the wall-clock time of the CI job down.

---

## ADR-0020 — The Hypothesis integration is a strategy plus a thin decorator, not baked into `check`

**Status:** Accepted

**Context.** ADR-0017 deferred the Hypothesis integration to its own opt-in extra; this decision settles
its *shape*. A raw `st.integers()` for seeds is too little (a naked alias), and wiring Hypothesis into
`check` is too much — it re-enters the ADR-0017 dependency problem and duplicates `check`'s own sweep.
The design must also stay inside the determinism boundary of [scope.md](scope.md).

**Decision.** Ship two things in `seedloop.hypothesis` (importable only with the extra; a clear
`ImportError` naming it otherwise): `seeds()`, a strategy that encodes the seed domain, and
`given_seed(**inputs)`, a thin decorator over `hypothesis.given(seed=seeds(), **inputs)` that attaches
a `seedloop.replay(..., seed=S)` reproduction line to a failing example. Hypothesis owns generation,
shrinking, and the example database (ADR-0004); seedloop owns the deterministic run.

**Consequences.**
- The core keeps zero runtime dependencies; only `pip install seedloop[hypothesis]` pulls Hypothesis.
- The boundary is testable and tested: the seed and inputs are drawn *outside* the run, so a run stays
  a pure function of its seed and replays identically even under the auditor (`audit=True`).
- Shrinking is meaningful on *inputs*, not the seed — a smaller integer is not a simpler bug; the seed
  is for exact reproduction, and the reproduction note carries the final shrunk seed.
- Deliberately out: a Hypothesis stateful (`RuleBasedStateMachine`) wrapper — higher value but larger,
  deferred until the plain strategy earns it.

---

## ADR-0021 — `run_until`'s deadline tie-break is owned code, not delegated to `asyncio.wait_for`

**Status:** Accepted

**Context.** `world.run_for(seconds=...)` and `world.run_until(predicate, deadline=...)` (ADR-0016's
deferred time-advance primitives, minus seed-scheduled fault handles, which stay deferred) needed a
mechanism for `run_until`'s optional `deadline`. `asyncio.wait_for`/`asyncio.timeout` would have worked
for the common case — both compute their deadline via `loop.time()`/`loop.call_at()`, so they already
respect this loop's virtual clock — but the *tie-break* when a predicate becomes true in the same step
a deadline elapses would then depend on undocumented internal ordering inside CPython's
`asyncio.timeouts.Timeout`, which is not part of its public contract and is exercised across three
minor versions on the CI matrix (3.12–3.14). This project already refuses to depend on unowned ordering
elsewhere (ADR-0012's faithful FIFO, ADR-0013's minimal `_run_once` override); the same standard applies
here. Registering an after-step hook also required generalizing the loop's single-slot hook
(`_sl_after_step`, installed exclusively by `world.always()`) into a list, since an active invariant
check and an active `run_until` predicate check both need to run every step without one replacing the
other.

**Decision.**
- `_loop.py`'s `_sl_after_step: Callable[[], None] | None` becomes `_sl_after_step_hooks: list[Callable[[], Exception | None]]`,
  run in append order after every step's ready batch. Empty-list/one-item-list behaviour matches the old
  `None`/single-callable cases, so `world.always()` (which installs its check once, guarded by a flag,
  rather than re-assigning a slot) is unaffected when it is the only hook in play.
- Hooks report failure one of two ways, and the difference is deliberate:
  - **Hard** — raise directly. `_check_invariants` does this unchanged: an invariant violation always
    ends the run at the step it breaks, and always wins if another hook also fails that step.
  - **Soft** — return an exception instead of raising. `run_until`'s predicate-check hook does this: a
    predicate that raises is delivered through `run_until`'s own `Future` (so a scenario's own
    `try/except` around `await world.run_until(...)` can catch it), which necessarily takes one more
    scheduling step than a synchronous raise — so it can never win a same-step race against a hard
    hook on its own. `_run_once` calls every hook in the batch even after a hard one raises (catching
    each via `try/except`, not stopping the loop), and if both a hard and a soft failure land in the
    same step, the soft one is attached to the hard one as a note (`Exception.add_note`, the same
    idiom `_run.py`'s `check()` already uses) rather than silently discarded. A soft failure with no
    competing hard one that step is not raised by `_run_once` at all — it has already been delivered
    through its own `Future`.
- `run_until` owns its own predicate-vs-deadline tie-break: a closure appended to the hook list checks
  `predicate()` first and the deadline second, every step. If both are true in the same step, the
  predicate wins. The deadline is not delegated to `asyncio.wait_for`; the future is resolved directly,
  from inside code this project owns and tests, matching this same step's evaluation order
  deterministically on every CPython version the matrix covers.
- `deadline` is a **virtual duration from the call** — symmetric with `run_for`'s `seconds` — not an
  absolute clock reading; `docs/api.md`'s prose did not fully settle this, so it is decided here.
- A deadline still schedules a real `TimerHandle` (a no-op callback) so the loop has something to
  autojump to even when nothing else is scheduled — otherwise the existing `DeadlockError` guard (which
  runs before after-step hooks) would fire before the deadline could ever be observed.
- `run_for`'s `seconds` and `run_until`'s `deadline` both reject non-finite values (`NaN`, `±inf`) with
  `SeedloopError`, checked before any state is touched. `NaN` specifically breaks `heapq`'s total
  ordering (it compares `False` against everything), so an unvalidated `NaN` deadline silently stops the
  virtual clock's autojump from ever advancing — an unbounded hang, not a clean failure, in a framework
  whose whole premise is bounded, reproducible runs.
- `run_for`'s `faults` parameter is accepted (the signature `docs/api.md` already commits to) but a
  non-empty sequence raises `SeedloopError` rather than being silently ignored — seed-scheduled fault
  handles remain ADR-0016's deferral, now solely the concern of the fault-handle work (ADR-0022).

**Consequences.**
- The tie-break is a single `if`/`elif` a reviewer reads in one glance, rather than three CPython minor
  versions being trusted to agree on internal cancellation ordering.
- `world.always()` and an active `run_until` compose: an invariant violated while a `run_until` call is
  pending still raises `InvariantError`, proven by a test that would instead see a stale `TimeoutError`
  if the hook-list generalization regressed to the old single-slot behaviour. If the invariant and the
  predicate both fail in the same step, the invariant is still what the run reports (a hard failure
  always wins), but the predicate's exception is now attached as a note rather than vanishing —
  regardless of which was registered first, since a soft hook never becomes the primary failure on its
  own.
- Nested or concurrent `run_until` calls are rejected outright (`SeedloopError`) — one scenario coroutine
  drives one `World`, so exactly one active call is the supported shape; a real need for more is a new
  ADR, not a silent allowance.
- `run_for(faults=(...))` had its guard loosened, not removed, when the fault handles landed (ADR-0022) —
  no caller could have relied on faults being silently accepted, because it never worked.
- A predicate raising a `NaN`/`±inf`-adjacent bug is unrelated to this validation — it is `deadline`
  and `seconds` themselves (the primitives' own inputs) that are checked, not arbitrary values a
  predicate might compute internally.

---

## ADR-0022 — Seed-scheduled fault handles: crash as network-isolation, per-fault registries

**Status:** Accepted

**Context.** ADR-0016 shipped message-level chaos (loss, duplication, scenario-driven partition) but
deferred the seed-*scheduled* half: `world.partition()`/`slow_link()`/`crash()` as `Fault` handles
consumed by `run_for(faults=[...])`, where the seed — not the scenario — picks targets and timing.
Three design questions had no answer in the existing docs: what "crash" means mechanically (clean stop
versus restart was left unsettled); how multiple, independently
timed faults should compose without one's cleanup undoing another's still-active effect; and whether
`partition`/`slow_link` timing can be pinned the way `crash`'s `at` can.

**Decision.**
- **`crash` is network-isolation (fail-stop), not task cancellation, and there is no restart.** `Transport`
  already decides reachability *at delivery time* (`_reachable`, ADR-0016); `crash` reuses that exact
  mechanism — a crashed address in a `_crashed: set[Address]` makes every delivery to or from it
  unreachable, permanently, for the rest of the run. The alternative (cancel the node's own task) needs
  an address→task mapping `World` does not have: `start(*nodes)` takes bare `Node` objects (just
  `async def run()`), and the address lives inside whatever `Endpoint` the node's own code happens to
  bind — there is no reliable handle to cancel. Network-isolation is also the strongest claim the World
  can truthfully make about "this node is gone": from every other node's perspective, a truly-dead
  process and one whose sockets all silently vanish are indistinguishable, which is the fidelity seedloop
  targets (protocol correctness under partial failure, not OS process semantics). The crashed node's own
  task keeps running (blocked on `recv()` forever, or retrying sends that all get dropped) — inert, not
  special-cased, cleaned up by teardown like any other pending task. A crash cuts the network at delivery
  time, so a message already delivered into the node's queue before `at` stays there, and the still-running
  task can go on consuming it — only what arrives *after* `at` is cut. Recovery/restart is out of scope:
  it needs a persistence/re-join contract the `Node` protocol does not have, and inventing one here would
  be a second feature wearing this feature's name.
- **Fault effects are tracked in per-fault-id registries, not the existing single mutable slot.**
  `Transport._partition`/`heal()` (ADR-0016) is correct for one scenario-driven partition at a time but
  wrong for N independently-timed fault-scheduled partitions whose windows can overlap — reusing that slot
  would let one fault's heal timer erase a second fault's still-active split. Instead `Transport` gains
  `_fault_partitions`/`_fault_slow_links: dict[int, ...]` keyed by a monotonic fault id, plus `_crashed:
  set[Address]`. `_reachable` is the union of the scenario partition and every active fault-partition (any
  one cutting a pair is enough); `_send`'s latency multiplier is the product of every active `slow_link`
  factor matching the pair. `world.net.partition()`/`heal()` only ever touches the scenario's own slot, so
  it stays fully independent of the fault registry in both directions — proven by test, not just asserted.
- **Timing is pinnable only on `crash`.** `docs/api.md`'s committed signatures have no timing keyword on
  `partition`/`slow_link` — the seed always chooses their window (drawn from `"faults"`, resolved once,
  when `run_for` hands the fault to the transport). `crash(..., at=...)` is the one fault whose timing can
  be pinned, as a virtual duration from the `run_for` call (symmetric with `run_for`'s own `seconds` and
  `run_until`'s `deadline`, ADR-0021), validated `0 <= at <= seconds` against that call's window.
- **Resolution draws stay on the existing `"faults"` sub-stream** (no new sub-stream; ADR-0009
  unaffected): target addresses are chosen from `sorted(bound addresses)` for reproducibility independent
  of dict order; an unresolved `partition()` bipartitions by an independent coin flip per address,
  re-drawn until both sides are non-empty; `slow_link`'s default factor range is `[2.0, 50.0]`
  (`docs/api.md`'s "a large factor is a near-stall short of a full partition," the same documented-default
  pattern as `_net.py`'s existing `_LAT_MIN`/`_LAT_MAX`); a partition/slow-link window is
  `start = uniform(0, seconds)`, `end = uniform(start, seconds)`, so it always resolves within the call
  that scheduled it — nothing leaks past `run_for`'s return.
- **`Fault` is a concrete sealed union (`PartitionFault | SlowLinkFault | CrashFault`), not the empty
  `Protocol` `docs/api.md` sketched.** An empty `runtime_checkable` `Protocol` matches any object
  structurally, so it could never actually reject a malformed `faults` entry at runtime. The three frozen
  dataclasses (in `_faults.py`) give `_validate_fault` a real `isinstance` dispatch and a defense-in-depth
  re-validation at the `Transport` boundary (they are public, so a caller could construct one directly,
  bypassing `World.partition`/`slow_link`/`crash`'s own eager checks) — including `PartitionFault.groups`,
  which `World.partition` itself never validates (it just wraps the arguments): a non-iterable or
  non-address element is rejected as `SeedloopError` rather than escaping as a bare `TypeError`, and
  overlapping groups are rejected outright, since `_cut` matches only the first group containing an
  address, so two addresses nominally "in the same" listed group could still end up cut from each other.
- **`world.partition()`/`world.net.partition()` keep their existing names, not renamed.** They are
  genuinely different (deferred/seed-timed handle-returning vs. immediate/scenario-timed, applied right
  away), and `docs/api.md` has committed to both spellings since before the fault handles — a public repo's already-
  published surface. Mitigated with an explicit cross-reference in both docstrings rather than a rename
  (an explicit choice, weighed against renaming one side to `schedule_partition`).
- **`run_for` validates every fault in `faults` before committing any of them** (`Transport._validate_fault`
  then `_commit_fault`, two full passes over the list), so an invalid fault later in the list can never
  leave an earlier, valid one already committed — its `"faults"` draw consumed, a timeline event recorded,
  a timer armed — despite the call raising, which a scenario catching the `SeedloopError` could observe.
  Every check in `_validate_fault` is cheap (pinned-value shape, or "enough bound addresses to resolve
  from") and draws no entropy, so validating the whole list up front costs nothing extra. The same
  boundary decides exactly how many bound addresses an unresolved side needs: `slow_link` with only one
  side pinned needs one candidate distinct from that side, not "two bound overall" — pinning a side that
  is not itself bound (the "born dead" case) still needs only one other bound address to resolve the rest.
- **The `faults` list order is part of a run's identity, and this is stated, not left implicit.**
  Resolution draws sequentially from the one shared `"faults"` stream in list order, so swapping two
  unresolved handles in `faults=[...]` at the same seed resolves completely different targets and timing —
  correct and unavoidable given ADR-0009's single-stream-per-component design, but a user reordering a list
  for readability would otherwise silently lose their reproduction.
- **`fault-partition-scheduled` records the resolved groups, not just the window** (`tuple(tuple(sorted(g))
  for g in groups)`, sorted for a stable repr) — partition is the one fault kind whose *target* is a whole
  topology from N coin flips rather than a single value, so recording only the window would leave it the
  one kind whose target never appears on the timeline, understating the "diagnosable from the trace" claim
  below. `fault-crash-scheduled`/`fault-crash` also carry a `fault_id`, for the same event-shape
  consistency `partition`/`slow_link` already had.
- **Resolving one side of `slow_link` must exclude the already-known other side, not just draw from every
  bound address.** With only `b` pinned, drawing `a` from the full bound set can land on `a == b` — a
  1-element `frozenset((a, b))` that never matches a real `(src, dst)` pair, so the fault is scheduled,
  its begin/end fire, and the timeline records a slow-link that silently never slows anything: the worst
  failure mode for a tool whose product is trace honesty, since the run looks like it worked. Resolution
  is order-sensitive by side, not just by fault: whichever of `a`/`b` is `None` draws from
  `bound_addresses - {the other side, once known}`, whether that other side was pinned or drawn moments
  earlier in the same commit.
- **`slow_link`'s multiplier is fixed at send time; partition/crash reachability is re-evaluated at delivery
  time.** Documented explicitly (here and at the call site) because it is a real, deterministic asymmetry a
  trace reader cannot derive from watching partition/crash behave the other way: a message already in
  flight when a slow-link window opens is not slowed, and one sent inside the window stays slowed even
  after the window has closed by the time it is delivered.
- **A crashed node's drop reason is checked ahead of the partition/reachability check in `_deliver`, and
  this is load-bearing, not incidental ordering.** A message that is both crossing an active partition and
  touching a crashed node must report `drop-crashed` — permanent, unlike a partition, which heals — so a
  debugger reading the trace is pointed at the right cause.

**Consequences.**
- A partition/slow-link/crash-dependent bug found by `check` is reproducible: the same seed resolves the
  same targets and timing, `replay` reproduces it, and the resolved parameters themselves are on the
  timeline (`fault-partition-scheduled`/`fault-slow-link-scheduled`/`fault-crash-scheduled`), so a failure
  is diagnosable from the trace, not just re-derivable by re-running.
- Two independently-scheduled faults never clobber each other's state, including a scenario-driven
  `world.net.partition()`/`heal()` running alongside a fault-scheduled one — proven directly (white-box)
  rather than only through statistical seed sweeps.
- A crashed node's own task is not stopped; documented plainly rather than silently implied to be "gone"
  in the OS sense. A future change wanting real task cancellation needs `start` to learn about addresses
  first — a bigger change than this one.
- `run_for(faults=[...])`'s public signature (`docs/api.md`) is now fully implemented; no further "design
  target" marker remains on the fault-handle surface.

## ADR-0023 — One run has one owner: refuse misuse early, keep the first failure, close the loop

**Status:** Accepted

**Context.** Driving a run used `run_until_complete` plus a retry loop that swallowed every
`BaseException` while it waited for the scenario task to settle. Three defects came from that. Calling
`check` or `replay` inside a running event loop made every wait raise at once, and the retry loop spun
forever. A `KeyboardInterrupt` raised while the run wound down was swallowed by the same loop, and a
later error (a deadlock in a cancel handler) could replace the failure already in flight. And a loop
was only closed on the happy path, so a scenario that raised before its first step, or was not a
coroutine, left an unclosed loop behind.

**Decision.**
- **`check` and `replay` refuse to run inside a running event loop, before the seed loop.** The refusal
  is a private usage error that `check` re-raises untagged: a misuse is not a failing seed, so it never
  becomes a `CheckResult`, and `given_seed` does not attach a reproduction note to it. The drive keeps
  its own guard (and closes the scenario coroutine) for callers that reach it directly.
- **The drive owns its stop steps.** `DeterministicLoop.run_until_done(fut, settle)` steps the loop
  until `fut` is done, then runs exactly two more steps: asyncio's own stop step and the extra step the
  drive has always run, so a task spawned in the last step still gets its first moves. Neither step
  advances the clock, and the after-step checks are cleared between them: invariants that are
  active during the run describe the logical run, not the cancellation that follows. No
  done-callback is registered, so nothing is left behind that could stop a later drive. If user code
  calls `loop.stop()` on or right after the step that finished the scenario, one more step still
  runs, as before.
- **The failure in flight wins.** An error raised while the scenario task settles or while teardown runs
  becomes a note on the failure already in flight, whatever the failure in flight is. An interrupt raised during
  settling still propagates, and is never replaced by a later error.
- **The loop is closed on every path**, including a scenario that raises synchronously or is not a
  coroutine.
- **`call_at` rejects NaN.** A NaN deadline never fires and kept the loop spinning.

**Consequences.** A run that finished on 0.4.0 gives the same timeline and outcome, with these
exceptions, all of which were defects:
- When a task is still pending at the end of teardown (one spawned while teardown was cancelling),
  0.4.0 replaced the run's real result with an `InvalidStateError`; the real result is now reported.
  (ADR-0025 now cancels such a task in a later round.)
- A `KeyboardInterrupt` or `SystemExit` raised by the scenario's cancel handler after a failed
  invariant used to be replaced by the `InvariantError`; it now propagates.
- A node failure, or an error from the scenario, followed by a deadlock in teardown used to report the
  `DeadlockError`; it now reports the first error with the deadlock as a note.
- User code that stops the loop before the scenario finishes, followed by a failed invariant while the
  run winds down: 0.4.0 reported the later error and cut teardown short; the first error (the stop) is
  now reported, the later one is a note, and teardown completes.
- Any first failure (an error from the scenario, a node, or a check) followed by user code stopping
  the loop while the run winds down: the first failure is reported, with the stop as a note, instead
  of the stop's `RuntimeError`. (A stop that lands while the remaining tasks are cancelled is no
  longer an error at all, ADR-0025.)
- A scenario or node error followed by a different error while the run winds down (a check that
  fires in the last steps, a failing cancel handler): the first error is reported and the later one
  is a note, where 0.4.0 reported the later one.
- The second stop step used to swallow every error. A check that fails there, or an interrupt raised
  there (`KeyboardInterrupt`, `SystemExit`), now ends the run.
- A scenario that schedules a NaN timer and returns used to pass; it now raises `ValueError`.
- A cancel handler that waits on something that never happens, after a failed invariant, now ends the
  run with the original failure and a note, instead of hanging. (A handler that swallows the
  cancellation and loops forever is now ended by ADR-0025.)

Outcome types are otherwise unchanged, but an error can now carry notes it did not have before.

Generated programs are compared with the previous release in `tests/test_differential.py`; that is the
evidence for the equality above.

---

## ADR-0024 — Process-wide patches are serialized, thread-scoped and restored only if still ours

**Status:** Accepted

**Context.** The CSPRNG shim and audit mode replace `os.urandom`, `random._urandom`, the `time.*` and
`random.*` entry points and `threading.Thread.start` for the whole process. Two runs on different
threads could overlap: the second saved the first run's wrapper as the "original", so when the first
finished and the second restored its saved value, `os.urandom` stayed patched for good. Reading the
originals before taking any lock had the same effect. The tripwires were also process-wide, so a check
run under `asyncio.to_thread(..., audit=True)` made the host's own event loop raise on its first clock
read.

**Decision.**
- **Runs that patch the process take a blocking, re-entrant lock** (`exclusive_patching`). A run on
  another thread waits for the first to finish, so the result never depends on thread timing.
  Nesting on one thread is allowed.
- **The originals are read after the lock is taken**, and the installs happen inside the `try`, so an
  interrupt between two installs still restores everything.
- **A name is restored only if it is still ours.** Code that replaced the function while a run was
  active keeps its replacement.
- **The shim and every tripwire act only on the thread that started the run.** Any other thread gets
  the real function, so a host event loop or a background thread is unaffected.

**Consequences.**
- Runs from threads are serialized, not parallel; a pool of threads calling `check` still produces
  the same results as running the seeds one after another.
- Declared change: `audit_mode()` and the CSPRNG shim now affect the calling thread only. A thread
  started by the scenario is no longer seeded or audited (a real thread is out of scope anyway,
  `docs/scope.md`).
- Out-of-order manual `__exit__` calls on these context managers are not supported.
- A thread waiting for the lock cannot be interrupted by Ctrl-C on Windows until the running run ends.
- A name that other code replaced during a run keeps that replacement. If the replacer later puts
  back the value it saw, which was the run's wrapper, the wrapper stays installed. This is the same
  shape as an undo from `monkeypatch`, so do not layer patches over a running check.
- A context manager that is entered and never exited holds the lock for as long as its thread lives.
  The runs in this library always exit; a hand-written one that does not blocks the next run.
- A run must not wait for another thread's run. A scenario that starts a thread which calls `check`
  and then joins it blocks until the first run ends, and a module that calls `check` at import time
  can deadlock against another thread that is importing it. Neither is something a deterministic
  run does; they are listed because the lock is blocking.

## ADR-0025 — A run and its teardown are bounded, and say what is stuck

**Status:** Accepted

**Context.** A scenario with a task that never waits, such as `while not done: await sleep(0)`,
keeps the ready queue busy, so the virtual clock never advances and the run never ends. Teardown had
no bound either: a task that swallows cancellation kept it running for ever, and a task started by a
cancel handler was left pending. A deadlock named no task, and `sleep(math.inf)` with nothing else
scheduled "passed" with the clock at infinity.

**Decision.**
- **The run has a step limit.** `check` and `replay` take `max_steps` (default 10 000 000, `None` for
  no limit). The limit counts every loop step of the run, including the two that follow the scenario.
  Reaching it raises `LivelockError` with the virtual time and the running tasks. The default is far
  above any measured scenario (a Raft cluster of nine nodes for 300 s takes about 108 000 steps) and is
  reached by a pure spin in tens of seconds, depending on the machine.
- **Teardown has its own bound, in rounds.** What is still running is cancelled in creation order and
  driven until the round's tasks are done; tasks started by cancel handlers are cancelled in the next
  round. A round may take 100 000 steps plus 100 per task, and there are at most 100 rounds. Beyond
  that, `TeardownError` names the tasks still running.
- **A failure already in flight stays the error.** A `TeardownError` that follows a scenario failure is
  attached to it as a note, as every other late error is (ADR-0023).
- **Invariants end with the run.** A property registered by a task's cleanup while the remaining tasks
  are being cancelled is ignored, because invariants describe the run and not what happens after it.
  The rule starts once the scenario task has settled; what happens to a property registered while it
  unwinds is unchanged.
- **A stray `loop.stop()` ends one pass of the loop, not the teardown.** Teardown keeps driving until
  its tasks are done, as the unwinding of the scenario task already did.
- **`DeadlockError` lists up to 20 blocked tasks**, by creation index and coroutine name, with the
  type of what each awaits and no memory addresses, so the text is the same on every run of a seed.
  A timer at infinity is not a wake-up: with nothing else scheduled, the run is a deadlock.
- **A scenario that is not a coroutine is a `SeedloopError`**, reported before anything runs.

**Consequences.**
- Declared change: a program that used to spin, or to leave work pending at the end, now fails with
  a named error instead of hanging or passing.
- Declared change: a `loop.stop()` that lands during teardown no longer fails the run. A real
  `asyncio.run` would raise there; a simulated run has nothing for a stop to mean.
- Steps are counted per run, so the same seed fails at the same step on every machine.
- A note whose text is already on a failure is not added again, and a task that teardown gave up on
  is not also logged by asyncio as "destroyed but it is pending": the error names it already. An
  interrupt does not name the tasks, so asyncio's own log line stays for that case.
- The step limit is a guard against runs that do not end, not a time limit: a run that is slow but
  keeps finishing steps is not stopped before `max_steps`.

---

## ADR-0026 — `anyio`, pinned, as a development dependency for one example

**Context.** The other examples run code with a flaw written into it. This one runs a library as
released: in AnyIO 4.16.0 a `send()` on a memory object stream can end as cancelled although the item
was delivered (agronholm/anyio#1465, found and patched by Yasser-Ameur).

**Decision.** `anyio==4.16.0` is part of the `dev` extra, because the test suite runs every file in
`examples/`. The library itself keeps no dependencies. AnyIO's pytest plugin is switched off, so the
suite runs as it did before.

**Consequences.**
- The pin is exact because the example and its test expect the bug. Moving the pin to a release
  that contains the fix makes the test fail; the pin then stays, or the example goes.
- With the change proposed in agronholm/anyio#1465 (commit 1103f86) the same scenario found no
  failure in its sweep.

---

## Planned / deferred decisions

- **Auditor static-scan depth** — whether to add static detection of leak patterns *on top of* the
  runtime tripwires of ADR-0008. Deferred: tripwires carry the guarantee; a static layer is an
  ergonomics add to settle once the auditor is in wide use, not before.
- **A `world.start()`-ed task can violate an `always()` invariant in the exact scheduling step after
  the scenario coroutine returns, uncaught.** `World._drive` stops evaluating invariant hooks the
  moment the scenario itself completes (documented on `always()`: "not during teardown"). A started
  task whose own next scheduled resumption is the one that would perform the violation races teardown's
  cancellation and wins, because that resumption was already in flight (scheduled via `call_soon`, not
  awaiting any cancellable future) the instant `task.cancel()` is issued. Measured precisely: this is a **one-scheduling-step-wide race**, not a broad window — a task whose violation is two
  or more steps away is cleanly cancelled first (no violation occurs at all), and a task whose violation
  is due this step or earlier is still caught by the active hooks. Only the exact one-step coincidence
  slips through. It is identical on `v0.3.2` across the full boundary, not just the one case
  first found, and it was not introduced by 0.4.0. Deferred because a correct fix needs a design
  decision first: how many further steps (if any) should still be checked before teardown begins, and
  how that interacts with the original reason invariants stop being checked at all (a node's own cancel
  handler mutating state must not manufacture a false violation). Worth taking seriously despite the
  narrow window: across a `check(seeds=N)` sweep where a node's own timing depends on seeded network
  latency, the step at which it would misbehave shifts by seed, so the one-step coincidence only has to
  land once.

**Reliable-channel fidelity** (ADR-0006 opt-in) is settled: in-order, no-loss, whole-message delivery
only; no flow control or backpressure, as those are TCP fidelity and out of scope by ADR-0001.
