#!/usr/bin/env python3
"""Generate docs/reference/cli.md and docs/reference/python.md from the code itself.

    python tools/gen_reference.py          # rewrite both files
    python tools/gen_reference.py --check  # exit 1 if they are out of date (the tests run this)

The CLI reference is every command's --help, and the Python reference is the signature and
docstring of every public name. Nothing is written by hand, so the references cannot drift from
the code.
"""

from __future__ import annotations

import argparse
import inspect
import io
import os
import sys
from contextlib import redirect_stdout

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
OUT = os.path.join(ROOT, "docs", "reference")


def _help(p: argparse.ArgumentParser) -> str:
    buf = io.StringIO()
    with redirect_stdout(buf):
        p.print_help()
    return buf.getvalue().rstrip()


def cli_reference() -> str:
    os.environ["COLUMNS"] = "100"  # stable wrapping
    from nodus import __version__
    from nodus.cli import build_parser

    parser = build_parser()
    subs = next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction))
    seen, cmds = set(), []
    for name, sp in subs.choices.items():
        if id(sp) in seen:  # aliases
            continue
        seen.add(id(sp))
        cmds.append((name, sp))
    out = [f"# CLI reference (nodus {__version__})", "",
           "Generated from the code by `tools/gen_reference.py`; do not edit by hand. `man nodus` and",
           "`nodus COMMAND --help` give the same information.", "", "## nodus", "", "```text", _help(parser), "```"]
    out += ["", "Commands: " + ", ".join(f"[`{n}`](#nodus-{n})" for n, _ in cmds) + "."]
    for name, sp in cmds:
        out += ["", f"## nodus {name}", "", "```text", _help(sp), "```"]
    return "\n".join(out) + "\n"


def _doc(obj) -> str:
    return inspect.cleandoc(obj.__doc__ or "").strip() or "(undocumented)"


def _sig(obj) -> str:
    try:
        return str(inspect.signature(obj))
    except (TypeError, ValueError):
        return ""


LOW_LEVEL = {"Store": "Low level: the store's files and index. Its methods are internal and may change in any "
                      "release (see docs/compatibility.md); use the functions below instead.",
             "UnsupportedPlatformError": "", "StoreVersionError": ""}


def python_reference() -> str:
    import nodus
    from nodus import __version__

    out = [f"# Python API reference (nodus {__version__})", "",
           "Generated from the code by `tools/gen_reference.py`; do not edit by hand. Everything here",
           "is importable as `nodus.NAME`; the module docstring below is the overview.", "",
           "```text", inspect.cleandoc(nodus.__doc__ or ""), "```"]
    for name in nodus.__all__:
        if name == "__version__" or name == "submit_flow":
            continue
        obj = getattr(nodus, name)
        if inspect.isclass(obj):
            out += ["", f"## `nodus.{name}`", "", f"```python\nclass {name}{_sig(obj)}\n```", "", _doc(obj)]
            if name in LOW_LEVEL:
                out += ["", LOW_LEVEL[name]]
                continue
            for mname, member in sorted(vars(obj).items()):
                if mname.startswith("_"):
                    continue
                if isinstance(member, property):
                    out += ["", f"### `{name}.{mname}` (property)", "", _doc(member)]
                elif inspect.isfunction(member) or isinstance(member, (classmethod, staticmethod)):
                    fn = member.__func__ if isinstance(member, (classmethod, staticmethod)) else member
                    doc = _doc(fn)
                    if doc == "(undocumented)" and callable(getattr(nodus, mname, None)) and mname in nodus.__all__:
                        doc = f"Same as [`nodus.{mname}`](#nodus{mname.lower()}), on this manager's store and defaults."
                    out += ["", f"### `{name}.{mname}{_sig(fn)}`", "", doc]
        elif callable(obj):
            out += ["", f"## `nodus.{name}{_sig(obj)}`", "", _doc(obj)]
    return "\n".join(out) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    a = ap.parse_args()
    if sys.version_info < (3, 13):  # argparse lays out help differently before 3.13
        print("generate the references with Python 3.13 or newer (argparse's help layout changed)", file=sys.stderr)
        return 2
    files = {"cli.md": cli_reference(), "python.md": python_reference()}
    stale = []
    for name, text in files.items():
        path = os.path.join(OUT, name)
        old = open(path).read() if os.path.exists(path) else None
        if old != text:
            stale.append(name)
            if not a.check:
                os.makedirs(OUT, exist_ok=True)
                with open(path, "w") as f:
                    f.write(text)
    if a.check and stale:
        print(f"out of date: {', '.join(stale)} (run python tools/gen_reference.py)", file=sys.stderr)
        return 1
    print("up to date" if not stale else f"wrote {', '.join(stale)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
