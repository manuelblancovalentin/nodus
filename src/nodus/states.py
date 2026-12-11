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
# Outcomes of a task's own execution that count as failures.
FAILURES = frozenset({FAILED, TIMED_OUT, FAILED_TO_START, LOST})
# Task outcomes that make a flow fail: its own failures, and a mandatory prerequisite that was not
# met (dependency_failed: an ok()/failed() requirement that can no longer hold). `skipped` is a
# branch deliberately not taken (its condition became false without blaming a failure) and does
# not.
FLOW_FAILURES = FAILURES | {DEPENDENCY_FAILED}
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


def flow_state(counts: dict[str, int], cancel_requested: bool) -> str:
    """A flow's state from its tasks' states (``{state: how many}``). First rule that applies:

    ==========================================================  ===============
    some task starting, running, stopping, unsupervised         running
    some task waiting                                           waiting
    some task unknown                                           unknown
    the flow was cancelled and some task did not succeed        cancelled
    some task failed, timed out, failed to start, was lost,
    or could not run because a required job did not succeed     failed
    some task was cancelled (on its own)                        cancelled
    otherwise: every task succeeded or was skipped (or none)    succeeded
    ==========================================================  ===============
    """
    if any(counts.get(s) for s in LAUNCHED):
        return RUNNING
    if counts.get(WAITING):
        return WAITING
    if counts.get(UNKNOWN):
        return UNKNOWN
    unsuccessful = any(counts.get(s) for s in FLOW_FAILURES | {CANCELLED})
    if cancel_requested and unsuccessful:
        return CANCELLED
    if any(counts.get(s) for s in FLOW_FAILURES):
        return FAILED
    if counts.get(CANCELLED):
        return CANCELLED
    return SUCCEEDED


HELD_BY_NEWER = "submitted by a newer nodus"  # the scheduler's reason for a job it must leave alone


def wait_label(state: str, queue: str | None) -> str | None:
    """How to show a ready job that is not starting: 'held' when only a newer nodus may start it,
    'queued' when it waits for a slot, a resource or its flow; None otherwise."""
    if state != WAITING or not queue:
        return None
    return "held" if queue.startswith(HELD_BY_NEWER) else "queued"
