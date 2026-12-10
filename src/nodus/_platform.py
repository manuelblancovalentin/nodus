"""Where nodus can run. Checked before anything touches a store, so that on an unsupported system
nothing is created, scheduled or changed; `--version`, `--help` and `doctor` still work."""

from __future__ import annotations

import os
import sys

REQUIREMENTS = (
    "nodus needs Linux: a kernel with /proc (process identity, accounting and supervision use it) "
    "and Python >= 3.10. A systemd user manager with cgroup v2 is optional (isolation tier A); "
    "without it jobs run under a detached supervisor (tier B). macOS, Windows and the BSDs are "
    "not supported. WSL 2 runs a Linux kernel but is untested."
)


class UnsupportedPlatformError(RuntimeError):
    pass


def problem() -> str | None:
    """Why this system cannot run nodus, or None."""
    if not sys.platform.startswith("linux"):
        return f"unsupported platform {sys.platform!r}. {REQUIREMENTS}"
    if not os.path.isfile("/proc/self/stat"):
        return f"/proc is not mounted. {REQUIREMENTS}"
    return None


def require() -> None:
    why = problem()
    if why:
        raise UnsupportedPlatformError(why)
