"""Attempt/job states and CLI exit codes.

Only states with evidence are ever reported. A job's state is the state of its latest
attempt; attempts are immutable records, so reruns never rewrite history.
"""

from __future__ import annotations

WAITING = "waiting"  # not launched yet: waiting for dependencies or a free slot
STARTING = "starting"
RUNNING = "running"
STOPPING = "stopping"
RUNNING_UNSUPERVISED = "running_unsupervised"  # supervisor died, job processes still alive

SUCCEEDED = "succeeded"
FAILED = "failed"
CANCELLED = "cancelled"
TIMED_OUT = "timed_out"
FAILED_TO_START = "failed_to_start"
LOST = "lost"  # processes gone and no exit record (reboot, supervisor killed, ...)
UNKNOWN = "unknown"  # evidence could not be gathered; re-evaluated on every reconcile
DEPENDENCY_FAILED = "dependency_failed"  # something this job needed (ok(x)) did not succeed
SKIPPED = "skipped"  # condition became false otherwise: a branch not taken, a before() expired

LAUNCHED = frozenset({STARTING, RUNNING, STOPPING, RUNNING_UNSUPERVISED})
ACTIVE = LAUNCHED | {WAITING}
TERMINAL = frozenset({SUCCEEDED, FAILED, CANCELLED, TIMED_OUT, FAILED_TO_START, LOST, DEPENDENCY_FAILED, SKIPPED})
# Outcomes that make a flow fail. Skipped/dependency_failed tasks are consequences, not causes.
FAILURES = frozenset({FAILED, TIMED_OUT, FAILED_TO_START, LOST})
# States worth re-checking on every reconcile (UNKNOWN may become known later).
NEEDS_RECONCILE = ACTIVE | {UNKNOWN}

ALL = tuple(sorted(ACTIVE | TERMINAL | {UNKNOWN}))

# Exit codes of `nodus wait` / `nodus run --wait` for terminal states that have no exit code
# of their own (CLI-AND-API-PROPOSAL §2). succeeded/failed propagate the job's own code.
EXIT_CODES = {
    CANCELLED: 120,
    TIMED_OUT: 121,
    "stopped_by_policy": 122,
    DEPENDENCY_FAILED: 123,
    SKIPPED: 123,
    FAILED_TO_START: 124,
    LOST: 125,
    UNKNOWN: 126,
}

# Resolution overlay: what a user may assert about an attempt whose outcome is not known.
RESOLVABLE = frozenset({LOST, UNKNOWN, RUNNING_UNSUPERVISED})
RESOLVE_TARGETS = frozenset({SUCCEEDED, FAILED})

# Dependency edge types.
AFTER_OK = "after_ok"  # dependency must succeed (default)
AFTER_ANY = "after_any"  # dependency must reach any terminal state
AFTER_FAIL = "after_fail"  # dependency must end in a non-success terminal state
DEP_TYPES = (AFTER_OK, AFTER_ANY, AFTER_FAIL)


def dep_verdict(dep_type: str, dep_state: str) -> bool | None:
    """True: satisfied. False: can never be satisfied. None: not decided yet."""
    if dep_state not in TERMINAL:
        return None
    if dep_type == AFTER_ANY:
        return True
    ok = dep_state == SUCCEEDED
    return ok if dep_type == AFTER_OK else not ok
