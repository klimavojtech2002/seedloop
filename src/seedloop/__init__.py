"""seedloop — deterministic simulation testing for Python asyncio.

Write a scenario against a :class:`World`, then ``check`` it across many seeds; a failing seed is
the reproduction — ``replay`` it to debug. The deterministic core (loop, virtual clock, seeded
entropy), the simulated network with fault injection (loss, duplication, partitions), the invariant
API, and the non-determinism auditor are in place; a worked Raft demo ships in ``seedloop.demos``.
"""

from seedloop._audit import audit_mode
from seedloop._entropy import ensure_hash_seed
from seedloop._faults import CrashFault, Fault, PartitionFault, SlowLinkFault
from seedloop._net import Address, Endpoint, Message, Transport
from seedloop._run import CheckResult, Scenario, check, replay
from seedloop._world import Node, World
from seedloop.errors import (
    BoundaryError,
    DeadlockError,
    EntropyLeakError,
    InvariantError,
    LivelockError,
    SeedloopError,
    TeardownError,
)

__all__ = [
    "Address",
    "BoundaryError",
    "CheckResult",
    "CrashFault",
    "DeadlockError",
    "Endpoint",
    "EntropyLeakError",
    "Fault",
    "InvariantError",
    "LivelockError",
    "Message",
    "Node",
    "PartitionFault",
    "Scenario",
    "SeedloopError",
    "SlowLinkFault",
    "TeardownError",
    "Transport",
    "World",
    "audit_mode",
    "check",
    "ensure_hash_seed",
    "replay",
]
__version__ = "0.5.0rc1"
