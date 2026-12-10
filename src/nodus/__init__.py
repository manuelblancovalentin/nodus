"""nodus: a project-oriented job manager and process monitor for shared Linux servers.

``import nodus`` is cheap and has no side effects (no logging setup, no RNG use, no output).
The Python API mirrors the CLI::

    import nodus
    a = nodus.submit(["python", "prep.py"], project="demo")      # job id
    b = nodus.submit("python train.py --lr 0.1", when=f"ok({a})")
    nodus.wait([b])                                              # {id: status}
"""

__version__ = "0.2.0a0"

__all__ = ["Store", "submit", "submit_flow", "status", "wait", "cancel", "__version__"]


def __getattr__(name):  # lazy: keep `import nodus` fast
    if name == "Store":
        from .store import Store

        return Store
    if name in ("submit", "submit_flow", "status", "wait", "cancel"):
        from . import api

        return getattr(api, name)
    raise AttributeError(name)
