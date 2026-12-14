"""The stale cache example finds its race, replays it, and the README shows the same code."""

from __future__ import annotations

from pathlib import Path

from _support import run_isolated

ROOT = Path(__file__).resolve().parent.parent
EXAMPLE = ROOT / "examples" / "stale_cache.py"


def test_the_stale_cache_example_finds_the_race_and_replays_it() -> None:
    result = run_isolated(
        f"import runpy; runpy.run_path({str(EXAMPLE)!r}, run_name='__main__')", timeout=20
    )
    assert result.returncode == 0, result.stderr[-600:]
    found, replayed = result.stdout.splitlines()
    assert found == "the cache still holds the old value (seed=5)"
    assert replayed == "replay of seed=5: the same failure"


def test_the_readme_shows_the_example_as_written() -> None:
    source = EXAMPLE.read_text(encoding="utf-8")
    shown = source[source.index("import asyncio") : source.index("if __name__")].rstrip()
    assert shown in (ROOT / "README.md").read_text(encoding="utf-8")


def test_the_readme_shows_the_failure_its_snippet_produces() -> None:
    script = f"""
import runpy, seedloop
scenario = runpy.run_path({str(EXAMPLE)!r})["scenario"]
try:
    seedloop.check(scenario, seeds=100)
except AssertionError as error:
    print(f"AssertionError: {{error}}", *error.__notes__, sep="\\n")
"""
    result = run_isolated(script, timeout=20)
    assert result.returncode == 0, result.stderr[-600:]
    assert result.stdout.startswith("AssertionError")
    assert result.stdout.strip() in (ROOT / "README.md").read_text(encoding="utf-8")
