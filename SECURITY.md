# Security Policy

## Reporting a vulnerability

Please **do not open a public issue**. Report privately through GitHub:
[Report a vulnerability](https://github.com/klimavojtech2002/seedloop/security/advisories/new)
(Security tab → _Report a vulnerability_).

This is a solo-maintained project. I aim to acknowledge a report within a few days and to coordinate a fix and disclosure within 90 days.

## Scope

In scope: the `seedloop` package as published on PyPI, and the workflows that build and publish it
(`.github/workflows/`).

Not security issues, so please report them as ordinary issues: a run that is not reproducible from
its seed, and code that escapes the determinism boundary described in [docs/scope.md](docs/scope.md).
seedloop is a test tool; it is meant to run your own code, and it does not sandbox it.

## Supported versions

Only the latest release on PyPI is supported.
