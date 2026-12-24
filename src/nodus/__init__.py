"""nodus: a project-oriented job manager and process monitor for shared Linux servers.

``import nodus`` is cheap and has no side effects (no logging setup, no RNG use, no output).

::

    import nodus
    from nodus import JobManager, Project, Scope

    with JobManager():
        with Project("demo"), Scope("sweep", time_limit="2h"):
            a = nodus.submit(["python", "prep.py"], name="prep")
            b = nodus.submit("python check.py", name="check")
            c = nodus.submit("python train.py", when=a & nodus.NOT(b))
            c.wait()

See ``nodus.session`` for the full API.
"""

__version__ = "0.4.0.dev0"  # the only place the version is set (packaging reads it)

_SESSION = ("JobManager", "Project", "Scope", "Job", "Cond", "submit", "flow", "job", "jobs", "wait",
            "cancel", "status", "ok", "failed", "done", "started", "after", "before", "delay", "NOT", "AND", "OR",
            "XOR", "set_slots", "slots", "set_project", "project_settings",
            "add_resource", "remove_resource", "resources", "progress", "steps", "track", "check", "state", "cycle", "beat", "gauge", "metric", "metric_spec", "adopt",
            "observations", "unobserve", "blinded_view", "notifications", "acknowledge")

__all__ = ["Store", "submit_flow", "UnsupportedPlatformError", "StoreVersionError", "__version__", *_SESSION]


def __getattr__(name):  # lazy: keep `import nodus` fast and side-effect free
    if name == "Store":
        from .store import Store

        return Store
    if name == "UnsupportedPlatformError":
        from ._platform import UnsupportedPlatformError

        return UnsupportedPlatformError
    if name == "StoreVersionError":
        from .store import StoreVersionError

        return StoreVersionError
    if name == "submit_flow":  # 0.2.0a0 name
        from .session import flow

        return flow
    if name in _SESSION:
        from . import session

        return getattr(session, name)
    raise AttributeError(f"module 'nodus' has no attribute {name!r}")
