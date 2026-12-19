#!/usr/bin/env python3
"""Build nodus' distribution files and check what users would actually install. Linux only.

    python tools/check_dist.py [--python PY]... [--legacy-wheel WHL] [--previous-wheel WHL] [--work DIR]

Everything happens in a throw-away work directory outside the source tree (stores, fake HOME,
virtual environments, pipx and uv tool dirs): nothing is installed for the user, and no real store
is touched. Network access is needed for build tools and dependencies (from PyPI) only.

1. Build the wheel and sdist (``python -m build``), ``twine check --strict``, inspect their files
   and metadata, print SHA-256.
2. For each interpreter given and each artifact: install it alone into an empty venv, then from
   outside the source tree check the import path, entry point, version, doctor, every --help, the
   man page, running commands, a small flow, rerun accounting, the panel (headless) and the
   Python API, on every isolation tier this machine has.
3. ``pipx install`` and ``uv tool install`` of the wheel (with their own homes in the work dir),
   and that a submitted job runs with the submitter's environment and interpreter, not nodus'.
4. With ``--legacy-wheel`` (nodus 0.1.1): side-by-side use and a clean upgrade in the legacy
   environment, with its ~/.nodus data left untouched; rollback to it.
5. With ``--previous-wheel`` (an earlier 0.2 build): upgrade with the store carried over, and
   rollback to the previous version with a backup of the store; then both versions side by side
   on one store, the way a managed upgrade leaves them (``mixed_version_checks``): work the old
   version started keeps running under its own supervisors and watchers while the new CLI submits,
   queues, reruns and acknowledges, and the old version then takes over again (rollback).

Writes ``report.json`` and ``report.md`` in the work directory; exits 1 if anything failed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import textwrap
import time
import zipfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS: list[dict] = []


def record(check: str, ok: bool | None, detail: str = "", **ctx) -> bool:
    status = "pass" if ok else ("untested" if ok is None else "FAIL")
    RESULTS.append({"check": check, "status": status, "detail": detail[-600:], **ctx})
    where = " ".join(f"{k}={v}" for k, v in ctx.items())
    print(f"  [{status:8}] {check}  {where}  {detail.splitlines()[0][:140] if detail else ''}", flush=True)
    return bool(ok)


def run(cmd, *, env=None, cwd=None, timeout=600, input=None, check=False) -> subprocess.CompletedProcess:
    r = subprocess.run(cmd, env=env, cwd=cwd, capture_output=True, text=True, timeout=timeout, input=input)
    if check and r.returncode != 0:
        raise RuntimeError(f"{' '.join(map(str, cmd))} -> {r.returncode}\n{r.stdout[-2000:]}\n{r.stderr[-2000:]}")
    return r


def clean_env(**extra) -> dict:
    """The caller's environment without anything that would leak the source tree or a venv in."""
    env = {k: v for k, v in os.environ.items()
           if k not in ("PYTHONPATH", "VIRTUAL_ENV", "PYTHONHOME", "PIP_REQUIRE_VIRTUALENV", "NODUS_HOME",
                        "NODUS_TIER", "NODUS_READ_ONLY", "NODUS_NO_LOGS", "NODUS_PROGRESS_ONLY", "CONDA_PREFIX")}
    env["PYTHONNOUSERSITE"] = "1"
    env["PIP_DISABLE_PIP_VERSION_CHECK"] = "1"
    env.update(extra)
    return env


def venv(path: str, python: str, *pkgs: str, env=None) -> str:
    run([python, "-m", "venv", path], check=True, env=env)
    py = os.path.join(path, "bin", "python")
    if pkgs:
        run([py, "-m", "pip", "install", "-q", *pkgs], check=True, env=env, timeout=1200)
    return py


def sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def tree_digest(path: str) -> str:
    """Content hash of a directory tree (names and bytes), to show it was not changed."""
    h = hashlib.sha256()
    for d, dirs, files in sorted(os.walk(path)):
        dirs.sort()
        for f in sorted(files):
            p = os.path.join(d, f)
            h.update(os.path.relpath(p, path).encode())
            with open(p, "rb") as fh:
                h.update(fh.read())
    return h.hexdigest()


def git_sha() -> str:
    r = run(["git", "-C", ROOT, "rev-parse", "HEAD"])
    dirty = run(["git", "-C", ROOT, "status", "--porcelain", "--untracked-files=no"]).stdout.strip()
    return r.stdout.strip() + ("+dirty" if dirty else "")


def expected_version() -> str:
    text = open(os.path.join(ROOT, "src", "nodus", "__init__.py")).read()
    return re.search(r'^__version__ = "([^"]+)"', text, re.M).group(1)


# --------------------------------------------------------------------------- 1. build and inspect


def build(work: str, tools_py: str) -> tuple[str, str]:
    out = os.path.join(work, "dist")
    run([tools_py, "-m", "build", "--outdir", out, ROOT], check=True, env=clean_env(), timeout=1200)
    whl = next(os.path.join(out, f) for f in os.listdir(out) if f.endswith(".whl"))
    sdist = next(os.path.join(out, f) for f in os.listdir(out) if f.endswith(".tar.gz"))
    return whl, sdist


def inspect_artifacts(whl: str, sdist: str, tools_py: str, version: str) -> dict:
    r = run([tools_py, "-m", "twine", "check", "--strict", whl, sdist], env=clean_env())
    record("twine check --strict", r.returncode == 0, re.sub(r"\x1b\[[0-9;]*m", "", r.stdout + r.stderr).replace(
        os.path.dirname(whl) + "/", ""))
    z = zipfile.ZipFile(whl)
    names = z.namelist()
    di = f"nodus-{version}.dist-info"
    need = ["nodus/__init__.py", "nodus/_shim.py", "nodus/cli.py", "nodus/tui.py", "nodus/py.typed",
            f"{di}/METADATA", f"{di}/entry_points.txt", f"{di}/licenses/LICENSE",
            f"nodus-{version}.data/data/share/man/man1/nodus.1", "_nodus_entry.py",
            f"nodus-{version}.data/data/share/nodus/tldr/nodus.md",
            f"nodus-{version}.data/data/share/nodus/skills/README.md"] + [
            f"nodus-{version}.data/data/share/nodus/skills/{k}/SKILL.md"
            for k in sorted(os.listdir(os.path.join(ROOT, "skills"))) if os.path.isdir(os.path.join(ROOT, "skills", k))]
    missing = [n for n in need if n not in names]
    junk = [n for n in names if re.search(r"(__pycache__|\.pyc$|^tests/|\.claude|\.github)", n)]
    record("wheel contents", not missing and not junk, f"missing={missing} junk={junk}; {len(names)} files")
    meta = z.read(f"{di}/METADATA").decode()
    fields: dict[str, list[str]] = {}
    for line in meta.split("\n\n", 1)[0].splitlines():
        if ": " in line:
            k, v = line.split(": ", 1)
            fields.setdefault(k, []).append(v)
    problems = []
    for k, want in (("Name", "nodus"), ("Version", version), ("Requires-Python", ">=3.10"),
                    ("License-Expression", "MIT")):
        if fields.get(k, [None])[0] != want:
            problems.append(f"{k}={fields.get(k)} (want {want})")
    urls = " ".join(fields.get("Project-URL", []))
    for label in ("Homepage", "Documentation", "Changelog", "Issues", "Source"):
        if label not in urls:
            problems.append(f"no Project-URL {label}")
    if "tui" not in fields.get("Provides-Extra", []):
        problems.append("no 'tui' extra (old instructions use nodus[tui])")
    if not any(d.startswith("textual") for d in fields.get("Requires-Dist", [])):
        problems.append("textual is not a dependency")
    if "Operating System :: POSIX :: Linux" not in fields.get("Classifier", []):
        problems.append("no Linux classifier")
    ep = z.read(f"{di}/entry_points.txt").decode()
    if "nodus = _nodus_entry:main" not in ep:
        problems.append("console script nodus = _nodus_entry:main missing (it isolates nodus' own interpreter)")
    if "Linux" not in meta.split("\n\n", 1)[1][:4000]:
        problems.append("the long description does not say Linux early on")
    record("wheel metadata", not problems, "; ".join(problems) or
           f"Requires-Dist={fields.get('Requires-Dist')}; extras={fields.get('Provides-Extra')}")
    with tarfile.open(sdist) as t:
        snames = t.getnames()
    top = f"nodus-{version}/"
    sneed = [top + n for n in ("pyproject.toml", "README.md", "LICENSE", "CHANGELOG.md", "man/nodus.1",
                               "src/nodus/__init__.py", "tests/conftest.py")]
    smissing = [n for n in sneed if n not in snames]
    sjunk = [n for n in snames if re.search(r"(__pycache__|\.pyc$|\.pytest_cache|\.ruff_cache|/\.claude/|"
                                            r"/docs/imgs/|/dist/|\.egg-info)", n)]
    record("sdist contents", not smissing and not sjunk, f"missing={smissing} junk={sjunk[:5]}; {len(snames)} files")
    return {"wheel": {"file": os.path.basename(whl), "bytes": os.path.getsize(whl), "sha256": sha256(whl)},
            "sdist": {"file": os.path.basename(sdist), "bytes": os.path.getsize(sdist), "sha256": sha256(sdist)}}


# --------------------------------------------------------------------------- 2. runtime checks

RUNTIME = r'''
import asyncio, json, os, subprocess, sys, time
venv, version, tier, src = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
bin_ = os.path.join(venv, "bin", "nodus")
res = []
def rec(name, ok, detail=""):
    res.append({"check": name, "ok": bool(ok), "detail": str(detail)[-500:]})
def nodus(*a, input=None, timeout=120):
    return subprocess.run([bin_, *a], capture_output=True, text=True, input=input, timeout=timeout)

import nodus as N
rec("import path is the installed package", N.__file__.startswith(venv) and not N.__file__.startswith(src), N.__file__)
head = open(bin_).read(1024).splitlines()
first = head[0].strip() if head else ""
# pip writes a /bin/sh launcher that execs the interpreter when its path is too long for a shebang
launcher = "'" * 3 + "exec' " + os.path.join(venv, "bin", "python")
trampoline = first == "#!/bin/sh" and len(head) > 1 and head[1].startswith(launcher)
rec("entry point uses the venv interpreter", first.startswith("#!" + venv) or trampoline, " | ".join(head[:2]))
r = nodus("--version"); rec("--version", r.stdout.strip() == f"nodus {version}", r.stdout + r.stderr)
r = subprocess.run([sys.executable, "-m", "nodus", "--version"], capture_output=True, text=True)
rec("python -m nodus --version", r.stdout.strip() == f"nodus {version}", r.stdout + r.stderr)
r = nodus("doctor"); rec("doctor", r.returncode in (0, 1) and "nodus " + version in r.stdout, r.stdout[-400:] + r.stderr)
d = json.loads(nodus("doctor", "--json").stdout)
rec("doctor --json", d["nodus"]["package"].startswith(venv), d["tier"])
r = nodus("--help"); subs = sorted(set(__import__("re").findall(r"^    (\w+)\s", r.stdout, __import__("re").M)))
bad = [s for s in subs if nodus(s, "--help").returncode != 0]
rec("--help and every subcommand --help", r.returncode == 0 and len(subs) > 15 and not bad, f"{len(subs)} commands; bad={bad}")
man = os.path.join(venv, "share", "man", "man1", "nodus.1")
ok = os.path.isfile(man) and f'"nodus {version}"' in open(man).readline()
if ok and subprocess.run(["sh", "-c", "command -v man"], capture_output=True).returncode == 0:
    m = subprocess.run(["man", "-l", man], capture_output=True, text=True, env=dict(os.environ, MANPAGER="cat", MANWIDTH="80"))
    ok = m.returncode == 0 and "SYNOPSIS" in m.stdout
rec("man page installed and renders", ok, man)
os.environ["NODUS_TIER"] = tier
r = nodus("run", "-p", "chk", "-n", "hello", "--", "sh", "-c", "echo hello-$((40+2))")
log = nodus("logs", "@chk/hello").stdout
rec("run a command", r.returncode == 0 and "hello-42" in log, r.stdout + r.stderr + log)
r = nodus("run", "-p", "chk", "--", "sh", "-c", "exit 3"); rec("exit code passed through", r.returncode == 3, r.returncode)
flow = """name = "mini"
[[task]]
name = "a"
cmd = "echo a > a.txt"
[[task]]
name = "b"
cmd = ["sh", "-c", "test -f a.txt && echo b"]
after = ["a"]
"""
os.makedirs("flowdir", exist_ok=True)
r = nodus("submit", "-p", "chk", "--cwd", os.path.abspath("flowdir"), input=flow)
w = nodus("wait", "--json", "@chk/mini", timeout=120)
try:
    st = json.loads(w.stdout)
    st = list(st.values())[0]["state"] if isinstance(st, dict) else st[0]["state"]
except Exception as e:
    st = f"{e}: {w.stdout} {w.stderr}"
rec("a small flow", r.returncode == 0 and st == "succeeded", f"{r.stdout} {r.stderr} -> {st}")
r = nodus("rerun", "--wait", "@chk/mini/b", timeout=120)
s = json.loads(nodus("show", "--json", "@chk/mini/b").stdout)
stats = json.loads(nodus("stats", "--json", "-p", "chk", "--by", "flow").stdout)
row = next((x for x in stats if x.get("flow") in ("mini", "@chk/mini") or "mini" in json.dumps(x)), {})
st = s.get("status") or {}
rec("rerun accounting", r.returncode == 0 and st.get("attempt") == 2 and len(s.get("attempts", [])) == 2
    and st.get("cpu_s_total", 0) >= st.get("cpu_s") and row.get("attempts", 0) >= 3,
    f"attempt={st.get('attempt')} cpu_s={st.get('cpu_s')} total={st.get('cpu_s_total')} flow stats={row}")
api = subprocess.run([sys.executable, "-c", "import nodus\n"
    "with nodus.JobManager(project='api'):\n"
    "    j = nodus.submit(['sh', '-c', 'echo api'], name='x')\n"
    "    print(j.wait(timeout=60)['state'])\n"], capture_output=True, text=True, timeout=120)
rec("Python API submit/wait", api.stdout.strip() == "succeeded", api.stdout + api.stderr)
from nodus.store import Store
from nodus.tui import NodusApp
out = {}
async def main():
    app = NodusApp(Store(), interval=0.3)
    async with app.run_test(size=(160, 40)) as pilot:
        await pilot.pause(1.0)
        out["rows"] = len(app.row_keys)
        await pilot.press("q")
asyncio.run(main())
rec("monitor panel (headless)", out.get("rows", 0) >= 4, out)
print(json.dumps(res))
'''


def runtime_checks(py: str, venv_dir: str, version: str, tiers: list[str], work: str, label: dict) -> None:
    script = os.path.join(work, "runtime_check.py")
    with open(script, "w") as f:
        f.write(RUNTIME)
    for tier in tiers:
        home = tempfile.mkdtemp(prefix=f"store-{tier}-", dir=work)
        cwd = tempfile.mkdtemp(prefix="cwd-", dir=work)
        env = clean_env(NODUS_HOME=home, PATH=os.path.join(venv_dir, "bin") + os.pathsep + os.environ["PATH"])
        r = run([py, script, venv_dir, version, tier, ROOT], env=env, cwd=cwd, timeout=900)
        try:
            items = json.loads(r.stdout.strip().splitlines()[-1])
        except (ValueError, IndexError):
            record("runtime checks", False, r.stdout[-800:] + r.stderr[-1500:], tier=tier, **label)
            continue
        for it in items:
            record(it["check"], it["ok"], it["detail"], tier=tier, **label)
        stop_everything(py, home, env)


def stop_everything(py: str, home: str, env: dict) -> None:
    """Cancel whatever a check left running in its own store (never anything else)."""
    code = ("import sys\nfrom nodus.store import Store\nfrom nodus import api, states as S\nst=Store(sys.argv[1])\n"
            "ids=[r['id'] for r in st.db.execute('SELECT id,state FROM jobs') if r['state'] in S.LAUNCHED|{S.WAITING}]\n"
            "ids and api.cancel(ids, st)\n")
    run([py, "-c", code, home], env=env, timeout=120)


def py_version(py: str) -> str:
    return run([py, "-c", "import platform; print(platform.python_version())"], check=True).stdout.strip()


# --------------------------------------------------------------------------- 3. tool installs, environment


def tool_installs(whl: str, work: str, base_py: str, version: str) -> str | None:
    """pipx and uv tool installs of the wheel; returns the pipx-installed nodus executable."""
    pipx_home = os.path.join(work, "pipx")
    env = clean_env(PIPX_HOME=os.path.join(pipx_home, "home"), PIPX_BIN_DIR=os.path.join(pipx_home, "bin"),
                    PIPX_MAN_DIR=os.path.join(pipx_home, "man"), NODUS_HOME=os.path.join(work, "store-pipx"))
    pipx_py = venv(os.path.join(work, "pipx-env"), base_py, "pipx", env=clean_env())
    pv = run([pipx_py, "-m", "pipx", "--version"]).stdout.strip()
    r = run([pipx_py, "-m", "pipx", "install", "--python", base_py, whl], env=env, timeout=1200)
    exe = os.path.join(pipx_home, "bin", "nodus")
    v = run([exe, "--version"], env=env).stdout.strip() if os.path.exists(exe) else r.stderr
    record("pipx install (wheel)", r.returncode == 0 and v == f"nodus {version}", f"pipx {pv}: {v}")
    man = os.path.join(pipx_home, "man", "man1", "nodus.1")
    record("pipx exposes the man page", os.path.exists(man), man if os.path.exists(man) else
           f"not linked by pipx {pv}; it is inside the pipx venv: {pipx_home}/home/venvs/nodus/share/man")
    d = json.loads(run([exe, "doctor", "--json"], env=env).stdout or "{}")
    record("pipx: doctor names the tool venv", "pipx" in (d.get("nodus") or {}).get("package", ""),
           (d.get("nodus") or {}).get("package", ""))
    uv = shutil.which("uv")
    if not uv:
        record("uv tool install (wheel)", None, "uv not found")
    else:
        uenv = clean_env(UV_TOOL_DIR=os.path.join(work, "uv", "tools"), UV_TOOL_BIN_DIR=os.path.join(work, "uv", "bin"),
                         UV_CACHE_DIR=os.path.join(work, "uv", "cache"), NODUS_HOME=os.path.join(work, "store-uv"),
                         UV_PYTHON_DOWNLOADS="never")
        r = run([uv, "tool", "install", "--python", base_py, whl], env=uenv, timeout=1200)
        uexe = os.path.join(work, "uv", "bin", "nodus")
        v = run([uexe, "--version"], env=uenv).stdout.strip() if os.path.exists(uexe) else r.stderr
        uvv = run([uv, "--version"]).stdout.strip()
        record("uv tool install (wheel)", r.returncode == 0 and v == f"nodus {version}", f"{uvv}: {v}")
        if os.path.exists(uexe):
            j = run([uexe, "run", "--", "true"], env=uenv)
            record("uv tool: run a command", j.returncode == 0, j.stderr)
            inside = os.path.join(work, "uv", "tools", "nodus", "share", "man", "man1", "nodus.1")
            record("uv tool: man page (inside the tool env; uv links executables only)", os.path.exists(inside),
                   f"man -l {inside}" if os.path.exists(inside) else "not found")
    return exe if os.path.exists(exe) else None


def environment_inheritance(exe: str, work: str, other_py: str) -> None:
    """A job runs with the submitter's environment and interpreter, not the tool's."""
    proj = os.path.join(work, "project-env")
    py = venv(proj, other_py)
    site = run([py, "-c", "import sysconfig; print(sysconfig.get_paths()['purelib'])"], check=True).stdout.strip()
    with open(os.path.join(site, "marker_pkg.py"), "w") as f:
        f.write("WHERE = 'project-env'\n")
    store = os.path.join(work, "store-env")
    env = clean_env(PATH=os.path.join(proj, "bin") + os.pathsep + os.environ["PATH"], VIRTUAL_ENV=proj,
                    NODUS_HOME=store, NODUS_CHECK_MARKER="from-the-shell", PYTHONNOUSERSITE="")
    env.pop("PYTHONNOUSERSITE")
    job = textwrap.dedent("""\
        import json, os, sys
        import marker_pkg
        try:
            import nodus  # the tool's own package must not leak into jobs
            leaked = nodus.__file__
        except ImportError:
            leaked = None
        print("RESULT " + json.dumps({"exe": sys.executable, "marker": os.environ.get("NODUS_CHECK_MARKER"),
              "venv": os.environ.get("VIRTUAL_ENV"), "pkg": marker_pkg.WHERE, "leaked": leaked,
              "version": sys.version.split()[0], "cwd": os.getcwd()}))
        """)
    cwd = tempfile.mkdtemp(prefix="jobcwd-", dir=work)
    with open(os.path.join(cwd, "job.py"), "w") as f:
        f.write(job)
    r = run([exe, "run", "-p", "env", "-n", "envcheck", "--", "python", "job.py"], env=env, cwd=cwd, timeout=180)
    log = run([exe, "logs", "@env/envcheck"], env=env).stdout
    m = re.search(r"^RESULT (.*)$", log, re.M)
    got = json.loads(m.group(1)) if m else {}
    tool_py = open(exe).readline()[2:].strip()
    ok = (r.returncode == 0 and got.get("exe", "").startswith(proj) and got.get("marker") == "from-the-shell"
          and got.get("venv") == proj and got.get("pkg") == "project-env" and got.get("leaked") is None
          and os.path.realpath(got.get("cwd", "")) == os.path.realpath(cwd))
    record("job uses the submitter's environment and interpreter", ok,
           f"tool python {tool_py}; job python {got.get('exe')} ({got.get('version')}); {got or log[-300:] + r.stderr}")


def isolation_and_paths(whl: str, work: str, base_py: str, version: str) -> None:
    """The command ignores a conflicting nodus/textual on PYTHONPATH or in the current directory,
    with the plainest launcher (pip's, no interpreter flag) and with pip --user; jobs still get the
    caller's PYTHONPATH; `nodus paths` finds the shared files wherever share/ is."""
    shadow = os.path.join(work, "shadow")
    for d in (os.path.join(shadow, "nodus"), os.path.join(shadow, "textual")):
        os.makedirs(d, exist_ok=True)
    with open(os.path.join(shadow, "nodus", "__init__.py"), "w") as f:
        f.write("__version__ = 'shadow'\n")
    with open(os.path.join(shadow, "nodus", "cli.py"), "w") as f:
        f.write("def main(argv=None):\n    print('HIJACKED')\n    return 9\n")
    with open(os.path.join(shadow, "textual", "__init__.py"), "w") as f:
        f.write("raise ImportError('HIJACKED textual')\n")
    targets = []
    d = os.path.join(work, "iso-venv")
    venv(d, base_py, whl, env=clean_env())
    targets.append(("venv (pip launcher)", os.path.join(d, "bin", "nodus"), {}))
    ub = os.path.join(work, "iso-userbase")
    r = run([base_py, "-m", "pip", "install", "--user", "--break-system-packages", "--no-warn-script-location", whl],
            env=clean_env(PYTHONUSERBASE=ub, PYTHONNOUSERSITE=""), timeout=1200)  # a private user base, not ~/.local
    if r.returncode == 0:
        targets.append(("pip --user", os.path.join(ub, "bin", "nodus"), {"PYTHONUSERBASE": ub, "PYTHONNOUSERSITE": ""}))
    else:
        record("isolation: pip --user", None, "pip --user refused here: " + r.stderr[-200:])
    for label, exe, extra in targets:
        env = clean_env(PYTHONPATH=shadow, NODUS_HOME=os.path.join(work, "store-iso"), **extra)
        v = run([exe, "--version"], env=env).stdout.strip()
        vc = run([exe, "--version"], env=clean_env(**extra), cwd=shadow).stdout.strip()
        p = json.loads(run([exe, "paths", "--json"], env=env).stdout or "{}")
        files = [p.get("man"), p.get("tldr")] + [os.path.join(p.get("skills") or "", k, "SKILL.md")
                                                  for k in p.get("skill_names") or []]
        ok_paths = len(p.get("skill_names") or []) >= 4 and all(f and os.path.isfile(f) for f in files)
        j = run([exe, "run", "-p", "iso", "--", "sh", "-c", 'echo "PP=$PYTHONPATH"'], env=env)
        out = run([exe, "ls", "-a", "-p", "iso", "--json"], env=env).stdout
        jid = json.loads(out)[-1]["id"] if out.strip().startswith("[") and json.loads(out) else None
        log = run([exe, "logs", str(jid)], env=env).stdout if jid else ""
        record("isolation: a conflicting nodus/textual on PYTHONPATH or in the cwd is ignored",
               v == vc == f"nodus {version}", f"{v!r} / {vc!r}", install=label)
        record("isolation: jobs still get the caller's PYTHONPATH", j.returncode == 0 and f"PP={shadow}" in log,
               log.strip()[-200:], install=label)
        record("nodus paths: man page, tldr page and skills are installed and found", ok_paths,
               json.dumps({k: p.get(k) for k in ("man", "tldr", "skills", "skill_names")}), install=label)


# --------------------------------------------------------------------------- 4/5. legacy and upgrades


def legacy_checks(legacy: str, whl: str, exe: str | None, work: str, base_py: str, version: str) -> None:
    home = os.path.join(work, "legacy-home")
    os.makedirs(home)
    env = clean_env(HOME=home)
    lpy = venv(os.path.join(work, "legacy-env"), base_py, legacy, "numpy", "rich", "textual", env=env)
    r = run([lpy, "-c", "import nodus, os; print('LEGACY', nodus.__version__, os.path.dirname(nodus.__file__))"],
            env=env)
    data = os.path.join(home, ".nodus")
    record("legacy 0.1.1 installs and creates ~/.nodus", "LEGACY 0.1.0" in r.stdout and os.path.isdir(data),
           r.stdout[-300:] + r.stderr[-300:])
    db = os.path.join(data, "nodus.db")
    run([lpy, "-c", "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('create table if not exists "
                    "legacy_marker(x)'); c.execute(\"insert into legacy_marker values ('keep me')\"); c.commit()",
         db], env=env, check=True)
    before = tree_digest(data)
    if exe:  # side by side: new nodus from pipx, legacy in its own environment
        senv = clean_env(HOME=home, NODUS_HOME=os.path.join(home, ".local", "state", "nodus"),
                         PIPX_HOME=os.path.join(work, "pipx", "home"))
        d = run([exe, "doctor"], env=senv).stdout
        j = run([exe, "run", "--", "true"], env=senv)
        record("side by side: new nodus works, reports and keeps legacy data",
               j.returncode == 0 and "legacy nodus 0.1.x" in d and tree_digest(data) == before, d[-300:])
        r = run([lpy, "-c", "import nodus; print('STILL', nodus.__version__)"], env=env)
        record("side by side: legacy package still imports", "STILL 0.1.0" in r.stdout, r.stdout[-200:])
        before = tree_digest(data)  # legacy import appends to its own log
    r = run([lpy, "-m", "pip", "install", whl], env=env, timeout=1200)
    site = run([lpy, "-c", "import sysconfig; print(sysconfig.get_paths()['purelib'])"]).stdout.strip()
    leftovers = [f for f in ("old_ui.py", "manager.py", "db.py", "job.py", "ui.py") if
                 os.path.exists(os.path.join(site, "nodus", f))]
    nb = os.path.join(work, "legacy-env", "bin", "nodus")
    v = run([nb, "--version"], env=env).stdout.strip()
    imp = run([lpy, "-c", "import nodus"], env=env)
    j = run([nb, "run", "--", "true"], env=clean_env(HOME=home, NODUS_HOME=os.path.join(home, "upgraded-store")))
    record("clean upgrade in the legacy environment",
           r.returncode == 0 and "Successfully uninstalled nodus-0.1.1" in r.stdout and not leftovers
           and v == f"nodus {version}" and imp.stdout == "" and j.returncode == 0 and tree_digest(data) == before,
           f"leftovers={leftovers}; {v}; import printed {imp.stdout[:60]!r}; ~/.nodus unchanged="
           f"{tree_digest(data) == before}")
    new_store = tree_digest(os.path.join(home, "upgraded-store"))
    r = run([lpy, "-m", "pip", "install", legacy], env=env, timeout=600)
    back = run([lpy, "-c", "import nodus, sqlite3, os; print('BACK', nodus.__version__, "
                           "sqlite3.connect(os.path.expanduser('~/.nodus/nodus.db')).execute("
                           "'select x from legacy_marker').fetchone()[0])"], env=env)
    record("rollback to legacy 0.1.1 keeps both data sets",
           "BACK 0.1.0 keep me" in back.stdout and tree_digest(os.path.join(home, "upgraded-store")) == new_store,
           back.stdout[-200:] + back.stderr[-300:])


def previous_checks(prev: str, whl: str, work: str, base_py: str, version: str) -> None:
    store = os.path.join(work, "store-upgrade")
    env = clean_env(NODUS_HOME=store)
    py = venv(os.path.join(work, "prev-env"), base_py, prev)
    nb = os.path.join(work, "prev-env", "bin", "nodus")
    pv = run([nb, "--version"], env=env).stdout.strip()
    run([nb, "run", "-p", "up", "-n", "before", "--", "true"], env=env, check=True)
    backup = os.path.join(work, "store-upgrade.backup.tar")
    with tarfile.open(backup, "w") as t:  # the documented backup: no jobs active, whole directory
        t.add(store, arcname="nodus")
    r = run([py, "-m", "pip", "install", whl], env=env, timeout=1200)
    v = run([nb, "--version"], env=env).stdout.strip()
    ls = run([nb, "ls", "--json", "-a"], env=env).stdout
    j = run([nb, "run", "-p", "up", "-n", "after", "--", "true"], env=env)
    record(f"upgrade {pv} -> {version} keeps the store", r.returncode == 0 and v == f"nodus {version}"
           and '"before"' in ls and j.returncode == 0, f"{pv} -> {v}")
    run([py, "-m", "pip", "install", prev], env=env, check=True, timeout=600)
    shutil.rmtree(store)
    with tarfile.open(backup) as t:
        t.extractall(os.path.dirname(store), filter="data") if sys.version_info >= (3, 12) else t.extractall(
            os.path.dirname(store))
    os.rename(os.path.join(os.path.dirname(store), "nodus"), store)
    v = run([nb, "--version"], env=env).stdout.strip()
    ls = run([nb, "ls", "--json", "-a"], env=env).stdout
    j = run([nb, "run", "-p", "up", "-n", "rolled", "--", "true"], env=env)
    record(f"rollback to {pv} with the store backup", v == pv and '"before"' in ls and '"after"' not in ls
           and j.returncode == 0, f"{v}; {ls[:200]}")


def mixed_version_checks(prev: str, whl: str, work: str, base_py: str, version: str, tiers: list[str]) -> None:
    """Two installations, one store, as in a managed upgrade (both environments kept, the default
    switched): what the old one started must finish under the old code, and either may admit, show,
    rerun and acknowledge what the other wrote (same store schema)."""
    store = os.path.join(work, "store-mixed")
    cwd = tempfile.mkdtemp(prefix="cwd-mixed-", dir=work)
    old_dir, new_dir = os.path.join(work, "mixed-old"), os.path.join(work, "mixed-new")
    venv(old_dir, base_py, prev)
    new_py = venv(new_dir, base_py, whl)
    env = clean_env(NODUS_HOME=store, NODUS_PROJECT="mix")
    observed = None

    def cli(side, *a, tier=None, timeout=180):
        e = dict(env, **({"NODUS_TIER": tier} if tier else {}))
        return run([os.path.join(old_dir if side == "old" else new_dir, "bin", "nodus"), *a], env=e, cwd=cwd,
                   timeout=timeout)

    def show(side, ref):
        r = cli(side, "show", "--json", ref)
        try:
            return json.loads(r.stdout)
        except ValueError:
            return {"error": r.stdout[-300:] + r.stderr[-300:]}

    def runs_under(ref, d):
        """Whether the supervisor of *ref*'s latest attempt runs this installation's interpreter."""
        atts = show("new", ref).get("attempts") or []
        pid = ((atts[-1].get("shim") or {}).get("shim") or {}).get("pid") if atts else None
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                return d in f.read().decode(errors="replace"), pid
        except (OSError, TypeError):
            return None, pid

    try:
        pv = cli("old", "--version").stdout.strip()
        label = {"previous": pv}
        cli("old", "notify", "on")
        for tier in tiers:
            cli("old", "submit", "-q", "-n", f"ok-{tier}", "--", "sh", "-c", "sleep 8", tier=tier)
            cli("old", "submit", "-q", "-n", f"fail-{tier}", "--", "sh", "-c", "sleep 8; exit 3", tier=tier)
        first = f"ok-{tiers[0]}"
        cli("old", "submit", "-q", "-n", "waits-old", "--after", first, "--", "true")
        cli("old", "run", "-q", "-n", "hist", "--", "true")
        observed = subprocess.Popen(["sh", "-c", "sleep 6; echo '{\"exit_code\": 0}' > done.json"], cwd=cwd,
                                    start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        cli("old", "adopt", str(observed.pid), "-n", "obs", "--completion-file", os.path.join(cwd, "done.json"))
        time.sleep(1.5)
        under = [runs_under(f"@mix/ok-{t}", old_dir) for t in tiers]
        record("old supervisors keep the old installation", all(u[0] for u in under), str(under), **label)

        # the new version, while the old work runs
        cli("new", "submit", "-q", "-n", "waits-new", "--after", first, "--", "true")
        cli("new", "submit", "-q", "-n", "future", "--after", first, "--", "true")
        bump = ("import json,os,sys\nfrom nodus.store import Store, JOB_SCHEMA\nst=Store(sys.argv[1])\n"
                "jid=[r['id'] for r in st.db.execute(\"SELECT id FROM jobs WHERE name='future'\")][0]\n"
                "p=os.path.join(st.job_dir(jid),'spec.json'); s=json.load(open(p)); s['schema']=JOB_SCHEMA+1\n"
                "from nodus.util import write_json_atomic; write_json_atomic(p,s)\n")
        run([new_py, "-c", bump, store], env=env, check=True)
        cli("new", "submit", "-q", "-n", "newrun", "--", "sleep", "4")
        time.sleep(1.5)
        u = runs_under("@mix/newrun", new_dir)
        record("new supervisors use the new installation", bool(u[0]), str(u), **label)
        r = cli("new", "rerun", "--wait", "hist")
        record("the new version reruns a job the old one ran", r.returncode == 0
               and len(show("new", "@mix/hist").get("attempts") or []) == 2, r.stderr[-300:], **label)

        names = [f"ok-{t}" for t in tiers] + [f"fail-{t}" for t in tiers] + ["waits-old", "waits-new", "obs", "newrun"]
        r = cli("new", "wait", "--json", *[f"@mix/{n}" for n in names], timeout=180)
        try:
            res = {show("new", f"@mix/{n}")["spec"]["name"]: show("new", f"@mix/{n}")["status"] for n in names}
        except (KeyError, TypeError):
            res = {}
        want = {**{f"ok-{t}": ("succeeded", 0) for t in tiers}, **{f"fail-{t}": ("failed", 3) for t in tiers}}
        got = {n: (res.get(n, {}).get("state"), res.get(n, {}).get("exit_code")) for n in want}
        record("old work ends correctly under the old supervisors", got == want, json.dumps(got), **label)
        waits = {n: res.get(n, {}).get("state") for n in ("waits-old", "waits-new", "newrun")}
        record("waiting jobs from either version start (same job schema)",
               set(waits.values()) == {"succeeded"}, json.dumps(waits), **label)
        record("an old watcher settles its observation from the completion record",
               res.get("obs", {}).get("state") == "succeeded", json.dumps(res.get("obs", {}).get("evidence")), **label)

        cli("new", "ls")  # an admission pass by the new version
        fut = show("new", "@mix/future").get("status") or {}
        held = fut.get("state") == "waiting"
        record("a job from a newer job schema is left waiting", held or None,
               "held" if held else f"{fut.get('state')}: {pv} predates the guard (documented: retire it before "
               "a release raises the job schema)", **label)

        ev = json.loads(cli("new", "notify", "ls", "--all", "--json").stdout or "[]")
        if ev:
            cli("new", "notify", "ack", ev[0]["id"])
            seen = json.loads(cli("old", "notify", "ls", "--all", "--json").stdout or "[]")
            acked = any(e["id"] == ev[0]["id"] and e.get("acknowledged") for e in seen)
        else:
            acked = False
        record("notifications are shared: an acknowledgement by the new version is seen by the old",
               acked, f"{len(ev)} events", **label)

        cli("old", "reindex")
        n_old = len(json.loads(cli("old", "ls", "-a", "--json").stdout or "[]"))
        cli("new", "reindex")
        n_new = len(json.loads(cli("new", "ls", "-a", "--json").stdout or "[]"))
        record("each version rebuilds the same index", n_old == n_new == len(names) + 2, f"{n_old} / {n_new}", **label)

        # rollback: the old version alone again
        cli("new", "cancel", "@mix/future")
        r = cli("old", "rerun", "--wait", "hist")
        atts = show("old", "@mix/hist").get("attempts") or []
        ls = cli("old", "ls", "-a", "--json").stdout
        record(f"rollback to {pv}: it shows and reruns what both versions wrote",
               r.returncode == 0 and len(atts) == 3 and '"newrun"' in ls, f"{len(atts)} attempts", **label)
    finally:
        if observed is not None and observed.poll() is None:
            observed.kill()
            observed.wait()
        stop_everything(new_py, store, env)


# --------------------------------------------------------------------------- main


def main() -> int:
    if not sys.platform.startswith("linux"):
        print("check_dist.py runs on Linux only (nodus is Linux-only)", file=sys.stderr)
        return 2
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--python", action="append", default=[], help="interpreter to test with (repeatable)")
    ap.add_argument("--legacy-wheel", help="nodus 0.1.1 wheel, for the side-by-side, upgrade and rollback checks")
    ap.add_argument("--previous-wheel", help="an earlier 0.2 wheel, for the upgrade and rollback checks")
    ap.add_argument("--work", help="work directory (default: a new temporary one)")
    ap.add_argument("--keep", action="store_true", help="keep the work directory")
    a = ap.parse_args()
    work = os.path.abspath(a.work or tempfile.mkdtemp(prefix="nodus-dist-"))
    os.makedirs(work, exist_ok=True)
    if os.path.commonpath([work, ROOT]) == ROOT:
        print("the work directory must be outside the source tree", file=sys.stderr)
        return 2
    version, sha = expected_version(), git_sha()
    pythons = a.python or [sys.executable]
    print(f"nodus {version} at {sha}; work dir {work}", flush=True)
    t0 = time.time()
    tools_py = venv(os.path.join(work, "tools-env"), pythons[0], "build", "twine", env=clean_env())
    whl, sdist = build(work, tools_py)
    arts = inspect_artifacts(whl, sdist, tools_py, version)
    for k, v in arts.items():
        print(f"  {k}: {v['file']}  {v['bytes']} bytes  sha256 {v['sha256']}")
    tiers = ["detached"]
    if run(["systemctl", "--user", "is-system-running"]).stdout.strip() in ("running", "degraded"):
        tiers.insert(0, "systemd")
    else:
        record("tier A (systemd) runtime checks", None, "no systemd user manager here")
    for py in pythons:
        pyv = py_version(py)
        for kind, art in (("wheel", whl), ("sdist", sdist)):
            label = {"artifact": kind, "python": pyv}
            d = os.path.join(work, f"env-{pyv}-{kind}")
            try:
                vpy = venv(d, py, art, env=clean_env())
            except RuntimeError as e:
                record("install into an empty venv", False, str(e), **label)
                continue
            record("install into an empty venv", True, d, **label)
            runtime_checks(vpy, d, version, tiers, work, label)
    exe = tool_installs(whl, work, pythons[0], version)
    other = next((p for p in pythons[1:] if py_version(p) != py_version(pythons[0])), pythons[0])
    if exe:
        environment_inheritance(exe, work, other)
    isolation_and_paths(whl, work, pythons[0], version)
    if a.legacy_wheel:
        legacy_checks(os.path.abspath(a.legacy_wheel), whl, exe, work, pythons[0], version)
    else:
        record("legacy 0.1.1 side-by-side / upgrade / rollback", None, "no --legacy-wheel given")
    if a.previous_wheel:
        previous_checks(os.path.abspath(a.previous_wheel), whl, work, pythons[0], version)
        mixed_version_checks(os.path.abspath(a.previous_wheel), whl, work, pythons[0], version, tiers)
    else:
        record("upgrade from an earlier 0.2 and rollback", None, "no --previous-wheel given")
    report = {"version": version, "git": sha, "artifacts": arts, "tiers": tiers, "seconds": round(time.time() - t0),
              "host": {"kernel": os.uname().release, "python": [py_version(p) for p in pythons]}, "results": RESULTS}
    with open(os.path.join(work, "report.json"), "w") as f:
        json.dump(report, f, indent=1)
    lines = [f"# nodus {version} distribution check ({sha})", "",
             *(f"- {k}: `{v['file']}` {v['bytes']} bytes, sha256 `{v['sha256']}`" for k, v in arts.items()), "",
             "| Check | Artifact | Python | Tier | Status | Detail |", "|---|---|---|---|---|---|"]
    for r in RESULTS:
        detail = r["detail"].replace("|", "/").replace("\n", " ")[:160]
        lines.append(f"| {r['check']} | {r.get('artifact', '')} | {r.get('python', '')} | {r.get('tier', '')} | "
                     f"{r['status']} | {detail} |")
    with open(os.path.join(work, "report.md"), "w") as f:
        f.write("\n".join(lines) + "\n")
    failed = [r for r in RESULTS if r["status"] == "FAIL"]
    print(f"\n{len(RESULTS)} checks: {len(failed)} failed; report: {work}/report.md")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
