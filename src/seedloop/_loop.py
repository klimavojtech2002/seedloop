"""The deterministic event loop.

``asyncio``'s loop is already single-threaded and its scheduling is deterministic by
construction; the one nondeterministic seam is the I/O poll (``selector.select()``). seedloop
subclasses :class:`asyncio.BaseEventLoop` and overrides ``_run_once`` to remove that poll, along
with the clock and the timers (ADR-0013): the ready queue is drained in faithful ``call_soon`` FIFO
order (ADR-0012), and the loop's own real-I/O calls are rejected rather than run
(``docs/scope.md``).

Time is virtual: ``loop.time()`` starts at 0 and never advances by waiting. When every task is
blocked, the loop jumps the clock to the next scheduled timer (the autojump of ADR-0005), so a
ten-second ``sleep`` resolves instantly. Timers live in a heap keyed ``(when, seq)``, so equal
deadlines fire in scheduling order — a deterministic tie-break CPython's ``TimerHandle`` (ordered by
deadline alone) lacks. ``BaseEventLoop`` (unlike ``BaseSelectorEventLoop``) creates no selector and
no self-pipe, so no real socket exists in the loop.
"""

from __future__ import annotations

import asyncio
import heapq
import math
from collections.abc import Callable, Iterable
from typing import Any, NoReturn

from seedloop.errors import BoundaryError, DeadlockError

_LISTED_TASKS = 20


def describe_tasks(tasks: Iterable[asyncio.Task[Any]], limit: int = _LISTED_TASKS) -> str:
    """Name the tasks: index, coroutine, and what each is waiting on, in creation order.

    Nothing here depends on memory addresses, so the text is the same on every run of a seed. A
    task the loop did not index (created directly, not through the loop) shows ``#?`` and is
    listed first, sorted by text.
    """
    live = [t for t in tasks if not t.done()]
    indexed = sorted((t for t in live if hasattr(t, "_sl_seq")), key=lambda t: t._sl_seq)
    # Without an index there is no creation order to use, and the set the tasks come from is in
    # memory-address order, so their lines are sorted by text instead.
    unindexed = sorted(_describe(t) for t in live if not hasattr(t, "_sl_seq"))
    parts = unindexed + [_describe(t) for t in indexed]
    shown = parts[:limit]
    if len(parts) > limit:
        shown.append(f"and {len(parts) - limit} more")
    return "; ".join(shown) if shown else "none"


def _describe(task: asyncio.Task[Any]) -> str:
    coro = task.get_coro()
    name = getattr(coro, "__qualname__", type(coro).__name__)
    index = getattr(task, "_sl_seq", "?")
    waiting = getattr(task, "_fut_waiter", None)
    waits = f" awaiting {type(waiting).__name__}" if waiting is not None else ""
    return f"#{index} {name}{waits}"


class DeterministicLoop(asyncio.BaseEventLoop):
    """A single-threaded ``asyncio`` loop with no real I/O and a virtual clock."""

    def __init__(self) -> None:
        super().__init__()
        self._sl_time = 0.0  # virtual monotonic time; advanced only by the autojump
        # Timer heap of (when, seq, handle); the monotonic seq is the deterministic tie-break,
        # so equal deadlines fire in scheduling order.
        self._sl_timers: list[tuple[float, int, asyncio.TimerHandle]] = []
        self._sl_timer_seq = 0
        self._sl_task_seq = 0  # monotonic creation index stamped on every task (see create_task)
        # Hooks the World runs after each step: invariant checks (World.always) and an active
        # run_until's predicate check. Empty by default, so a run using neither is unchanged. A hook
        # reports a *hard* failure by raising directly (e.g. an invariant violation — always wins
        # and always ends the run here); it reports a *soft* one by returning an exception (e.g.
        # run_until's predicate — already delivered through its own Future, so it must not force a
        # synchronous raise on its own, or it could never be caught by a scenario's own try/except
        # around `await world.run_until(...)`). Every hook still runs even if an earlier one raises,
        # so a soft failure is never silently erased by a hard one in the same step — it is attached
        # to whatever hard failure does end the run as a note instead (ADR-0021).
        self._sl_after_step_hooks: list[Callable[[], Exception | None]] = []
        # Step-driven completion (ADR-0023): the loop stops one step after the watched task is done,
        # where asyncio's own done-callback stop would land, without registering any callback that
        # could outlive the call and stop an unrelated drive.
        self._sl_watch: asyncio.Future[Any] | None = None
        self._sl_stop_in: int | None = None  # steps left once the watched future is done
        self._sl_settle: Callable[[], None] | None = None
        # A cap on the steps taken from now on; None means no cap. Reaching it raises the error the
        # caller supplied, so the run and each teardown round can report themselves differently.
        self._sl_steps_left: int | None = None
        self._sl_step_error: Callable[[], Exception] | None = None

    def limit_steps(self, steps: int | None, error: Callable[[], Exception] | None = None) -> None:
        """Allow ``steps`` more steps, then raise ``error()`` instead of taking another one."""
        self._sl_steps_left = steps
        self._sl_step_error = error

    def run_until_done(
        self, fut: asyncio.Future[Any], settle: Callable[[], None] | None = None
    ) -> None:
        """Step the loop until ``fut`` is done, then run exactly two more steps.

        The first extra step is where asyncio's own ``run_until_complete`` stops; the second lets
        work that the first one made ready (a spawned task's first step) run before teardown.
        Neither autojumps the clock (a done-callback is always ready). ``settle`` runs between the
        two; the drive uses it to clear the after-step hooks. Never raises ``fut``'s outcome;
        registers no callback on it, so nothing can fire later and stop an unrelated drive. If user
        code calls ``loop.stop()`` it returns early, ``fut`` possibly not done; the caller decides
        what that means.
        """
        self._sl_watch, self._sl_stop_in, self._sl_settle = fut, None, settle
        try:
            self.run_forever()
            if fut.done() and self._sl_stop_in in (1, 2):
                # User code called loop.stop() on or right after the step that finished ``fut``, so
                # the loop ended before its own stop steps. One more step still runs (both
                # completion callbacks would be ready then), as it always has.
                if self._sl_stop_in == 2 and settle is not None:
                    settle()
                self._sl_stop_in = 1
                self.run_forever()
        finally:
            self._sl_watch, self._sl_stop_in, self._sl_settle = None, None, None

    def run_one_more_step(self, fut: asyncio.Future[Any]) -> None:
        """Run a single step, without advancing the clock (used after a check ended a run)."""
        self._sl_watch, self._sl_stop_in, self._sl_settle = fut, 1, None
        try:
            self.run_forever()
        finally:
            self._sl_watch, self._sl_stop_in, self._sl_settle = None, None, None

    def time(self) -> float:
        return self._sl_time

    def create_task(self, coro: Any, *args: Any, **kwargs: Any) -> asyncio.Task[Any]:
        # Stamp every task with a monotonic creation index. Teardown cancels still-pending tasks,
        # and cancellation can be observable (a node that records in its cancel handler), so order
        # must be deterministic. asyncio.all_tasks() is a set in id()-hash order (varies per
        # process), so the World sorts by this index to cancel in creation order.
        task = super().create_task(coro, *args, **kwargs)
        task._sl_seq = self._sl_task_seq  # type: ignore[attr-defined]  # deterministic order key
        self._sl_task_seq += 1
        return task

    def call_at(  # type: ignore[override]
        self, when: float, callback: Any, *args: Any, context: Any = None
    ) -> asyncio.TimerHandle:
        self._check_closed()  # type: ignore[attr-defined]  # BaseEventLoop guard, not in the stubs
        if math.isnan(when):
            raise ValueError("Invalid delay: NaN (not a number)")
        timer = asyncio.TimerHandle(when, callback, args, self, context)
        heapq.heappush(self._sl_timers, (when, self._sl_timer_seq, timer))
        self._sl_timer_seq += 1
        return timer

    def call_later(  # type: ignore[override]
        self, delay: float, callback: Any, *args: Any, context: Any = None
    ) -> asyncio.TimerHandle:
        return self.call_at(self._sl_time + delay, callback, *args, context=context)

    def _timer_handle_cancelled(self, handle: asyncio.TimerHandle) -> None:
        # Cancelled timers are tombstoned and skipped when popped; no count bookkeeping needed.
        pass

    def _run_once(self) -> None:
        # Deterministic replacement for BaseEventLoop._run_once: no select(), no real I/O. When
        # nothing is ready, advance virtual time to the next timer (autojump); then promote every
        # timer now due and run the ready batch in faithful FIFO order (ADR-0012).
        if self._sl_steps_left is not None:
            if self._sl_steps_left == 0:
                assert self._sl_step_error is not None
                raise self._sl_step_error()
            self._sl_steps_left -= 1
        ready: Any = self._ready  # type: ignore[attr-defined]  # BaseEventLoop's ready deque
        if not ready and self._sl_stop_in is None:  # the two stop steps never autojump
            self._purge_cancelled_timers()
            # A timer at infinity never fires: jumping to it would end the run at t=inf with the
            # sleeper "woken", which is not what a sleep without an end means.
            if self._sl_timers and self._sl_timers[0][0] != math.inf:
                self._sl_time = max(self._sl_time, self._sl_timers[0][0])  # jump forward only
            elif not self._stopping:  # type: ignore[attr-defined]  # BaseEventLoop stop flag
                raise DeadlockError(
                    "the run is quiescent: every task is blocked and no timer is scheduled to "
                    "wake one. Blocked tasks: " + describe_tasks(asyncio.all_tasks(self))
                )
        self._fire_due_timers()
        # Run the batch ready at step start in registration order; callbacks scheduled mid-batch
        # run on the next step (the len() bound), matching CPython.
        for _ in range(len(ready)):
            handle = ready.popleft()
            if not handle.cancelled():
                handle._run()
        # Every hook runs even if an earlier one raises (hard failure), so a soft one after it still
        # gets a chance to report — a hard failure is what ends the run here; a soft one is a note.
        first: Exception | None = None
        notes: list[Exception] = []
        for hook in self._sl_after_step_hooks:
            try:
                soft = hook()
            except Exception as exc:
                if first is None:
                    first = exc
                else:
                    notes.append(exc)
                continue
            if soft is not None:
                notes.append(soft)
        if first is not None:
            for note in notes:
                first.add_note(f"another after-step check also failed this step: {note!r}")
            raise first
        watch = self._sl_watch
        if watch is not None:
            if self._sl_stop_in is None:
                if watch.done():
                    self._sl_stop_in = 2
            else:
                self._sl_stop_in -= 1
                if self._sl_stop_in == 1 and self._sl_settle is not None:
                    self._sl_settle()
                if self._sl_stop_in == 0:
                    self.stop()

    def _fire_due_timers(self) -> None:
        # Promote every timer whose deadline has arrived (<= the clock) to the ready queue.
        ready = self._ready  # type: ignore[attr-defined]
        while self._sl_timers and self._sl_timers[0][0] <= self._sl_time:
            handle = heapq.heappop(self._sl_timers)[2]
            if not handle.cancelled():
                ready.append(handle)

    def _purge_cancelled_timers(self) -> None:
        # Drop cancelled timers from the heap head so the earliest entry is a live deadline.
        while self._sl_timers and self._sl_timers[0][2].cancelled():
            heapq.heappop(self._sl_timers)

    # --- boundary: operations that cannot be made deterministic are rejected (ADR-0002) ---

    def _reject(self, what: str) -> NoReturn:
        raise BoundaryError(
            f"{what} cannot be made deterministic and is out of scope inside a simulated run "
            f"(see docs/scope.md)"
        )

    def run_in_executor(self, *args: Any, **kwargs: Any) -> NoReturn:  # type: ignore[override]
        self._reject("run_in_executor (real threads)")

    def call_soon_threadsafe(self, *args: Any, **kwargs: Any) -> NoReturn:  # type: ignore[override]
        self._reject("call_soon_threadsafe (another thread)")

    def add_reader(self, *args: Any, **kwargs: Any) -> NoReturn:  # type: ignore[override]
        self._reject("add_reader (real I/O)")

    def add_writer(self, *args: Any, **kwargs: Any) -> NoReturn:  # type: ignore[override]
        self._reject("add_writer (real I/O)")

    async def sock_recv(self, *args: Any, **kwargs: Any) -> NoReturn:
        self._reject("sock_recv (real socket)")

    async def sock_sendall(self, *args: Any, **kwargs: Any) -> NoReturn:
        self._reject("sock_sendall (real socket)")

    async def sock_connect(self, *args: Any, **kwargs: Any) -> NoReturn:
        self._reject("sock_connect (real socket)")

    async def getaddrinfo(self, *args: Any, **kwargs: Any) -> NoReturn:
        self._reject("getaddrinfo (real DNS)")

    async def getnameinfo(self, *args: Any, **kwargs: Any) -> NoReturn:
        self._reject("getnameinfo (real DNS)")

    async def create_connection(self, *args: Any, **kwargs: Any) -> NoReturn:
        self._reject("create_connection (real socket)")

    async def create_server(self, *args: Any, **kwargs: Any) -> NoReturn:
        self._reject("create_server (real socket)")

    async def create_datagram_endpoint(self, *args: Any, **kwargs: Any) -> NoReturn:
        # BaseEventLoop's version opens and binds a real UDP socket before failing; reject first.
        self._reject("create_datagram_endpoint (real socket)")

    async def connect_read_pipe(self, *args: Any, **kwargs: Any) -> NoReturn:
        self._reject("connect_read_pipe (real pipe)")

    async def connect_write_pipe(self, *args: Any, **kwargs: Any) -> NoReturn:
        self._reject("connect_write_pipe (real pipe)")

    async def subprocess_exec(self, *args: Any, **kwargs: Any) -> NoReturn:
        self._reject("subprocess_exec (real subprocess)")

    async def subprocess_shell(self, *args: Any, **kwargs: Any) -> NoReturn:
        self._reject("subprocess_shell (real subprocess)")

    def add_signal_handler(self, *args: Any, **kwargs: Any) -> NoReturn:  # type: ignore[override]
        self._reject("add_signal_handler (real signals)")

    # _process_events and _write_to_self are abstract on BaseEventLoop. We never poll and never
    # need a cross-thread wakeup, so both are inert.
    def _process_events(self, event_list: Any) -> None:
        pass

    def _write_to_self(self) -> None:
        pass
