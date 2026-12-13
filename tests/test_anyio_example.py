"""The AnyIO example finds the cancelled send that delivered, on the pinned AnyIO release."""

from __future__ import annotations

from pathlib import Path

from _support import run_isolated

EXAMPLE = Path(__file__).resolve().parent.parent / "examples" / "anyio_memory_stream.py"


def test_the_anyio_example_finds_the_bug_and_replays_it() -> None:
    result = run_isolated(
        f"import runpy; runpy.run_path({str(EXAMPLE)!r}, run_name='__main__')", timeout=20
    )
    assert result.returncode == 0, result.stderr[-600:]
    found, replayed = result.stdout.splitlines()
    assert found.startswith("anyio 4.16.0: InvariantError(")
    assert "'cancelled-send-delivers-nothing'" in found
    # The replay fails the same invariant at the same virtual time as the sweep did.
    message = found.split("InvariantError(", 1)[1].rsplit(") at seed=", 1)[0]
    assert replayed.endswith(message[1:-1])
