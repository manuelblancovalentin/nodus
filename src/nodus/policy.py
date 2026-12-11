"""What this process may do: inspect only (read-only), and whether it may open job output.

Set by the global CLI options or by the environment, so every part of nodus (CLI, panel, Python
API) honours them, including commands it runs itself:

* ``--read-only`` / ``NODUS_READ_ONLY=1``: inspection cannot affect execution. No admission
  (nothing is launched, ruled out or stopped by a window), no cancel, rerun, priority, archive,
  resolve, submit, slot or resource change. Status is still computed from the records and the OS
  (read-only too); the SQLite index, a rebuildable cache, is still kept up to date.
* ``--no-logs`` / ``NODUS_NO_LOGS=1``: no job's output (``output.log``) is ever opened, by any
  command or by the panel's refreshes. For blinded experiments.
* ``--progress-only`` / ``NODUS_PROGRESS_ONLY=1``: both of the above, and the fields that can
  carry results are hidden in every view (CLI text and JSON, the panel): progress *messages*,
  commands and their arguments, working directories, git details, environments, evidence lines,
  completion-record, log and output paths, and the live command lines of a job's processes
  (``redact``). Still shown: job, flow, milestone and step names, tags, states, exit codes,
  timings, progress numbers and resource usage. This hides known fields from a display; it is
  not an allowlist. For one, use ``nodus blinded``; to keep the data out of the store, adopt
  with ``--blind`` (docs/confidentiality.md).

Read-only (and so progress-only) also refuses writing progress records, from the CLI or Python.
"""

from __future__ import annotations

import os

READ_ONLY, NO_LOGS, PROGRESS_ONLY = "NODUS_READ_ONLY", "NODUS_NO_LOGS", "NODUS_PROGRESS_ONLY"


class ReadOnlyError(RuntimeError):
    pass


class LogsHiddenError(RuntimeError):
    pass


def _on(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() not in ("", "0", "false", "no")


def progress_only() -> bool:
    return _on(PROGRESS_ONLY)


def read_only() -> bool:
    return _on(READ_ONLY) or progress_only()


def no_logs() -> bool:
    return _on(NO_LOGS) or progress_only()


HIDDEN = "(hidden: progress-only)"
# fields that can carry a result or name one: hidden by progress-only in every view
REDACTED_KEYS = frozenset({"argv", "display", "cmd", "cwd", "git", "env", "env_names", "env_changed", "executable",
                           "evidence", "completion", "error", "log", "logs", "output", "stdout", "stderr", "path",
                           "message", "requested_by", "root", "dir", "also_logs"})


def redact(obj):
    """*obj* with every REDACTED_KEYS value replaced by HIDDEN (recursively), in progress-only
    mode; *obj* itself otherwise."""
    if not progress_only():
        return obj
    return _redact(obj)


def _redact(obj):
    if isinstance(obj, dict):
        return {k: (HIDDEN if k in REDACTED_KEYS and v not in (None, [], {}, "") else _redact(v))
                for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_redact(v) for v in obj]
    return obj


def guard(action: str) -> None:
    """Refuse *action* (something that affects execution) in read-only mode."""
    if read_only():
        raise ReadOnlyError(f"read-only mode: {action} would affect execution (unset {READ_ONLY} "
                            f"or drop --read-only to do it)")


def guard_logs() -> None:
    if no_logs():
        raise LogsHiddenError("no-logs mode: job output is not opened (unset NODUS_NO_LOGS / NODUS_PROGRESS_ONLY)")
