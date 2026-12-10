"""What this process may do: inspect only (read-only), and whether it may open job output.

Set by the global CLI options or by the environment, so every part of nodus (CLI, panel, Python
API) honours them, including commands it runs itself:

* ``--read-only`` / ``NODUS_READ_ONLY=1``: inspection cannot affect execution. No admission
  (nothing is launched, ruled out or stopped by a window), no cancel, rerun, priority, archive,
  resolve, submit, slot or resource change. Status is still computed from the records and the OS
  (read-only too); the SQLite index, a rebuildable cache, is still kept up to date.
* ``--no-logs`` / ``NODUS_NO_LOGS=1``: no job's output (``output.log``) is ever opened, by any
  command or by the panel's refreshes. For blinded experiments.
* ``--progress-only`` / ``NODUS_PROGRESS_ONLY=1``: both of the above, and progress *messages*
  (free text, which can carry results) are hidden; bars, counts and milestone names remain.
  Not hidden: commands and their arguments, job, flow, milestone and step names, tags, working
  directories, states, exit codes and evidence lines (which can quote a success check's output),
  timings and resource usage. Anything outcome-bearing must stay out of those.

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


def guard(action: str) -> None:
    """Refuse *action* (something that affects execution) in read-only mode."""
    if read_only():
        raise ReadOnlyError(f"read-only mode: {action} would affect execution (unset {READ_ONLY} "
                            f"or drop --read-only to do it)")


def guard_logs() -> None:
    if no_logs():
        raise LogsHiddenError("no-logs mode: job output is not opened (unset NODUS_NO_LOGS / NODUS_PROGRESS_ONLY)")
