"""The documentation stays true: generated references are current, the quick start runs as written,
and published docs contain no private or unverified material."""

import os
import re
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.mark.skipif(sys.version_info < (3, 13), reason="argparse's help layout changed in 3.13; CI checks it there")
def test_generated_references_are_current():
    r = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "gen_reference.py"), "--check"],
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stderr


def test_quick_start_runs_as_written(tmp_path):
    text = open(os.path.join(ROOT, "docs", "quickstart.md")).read()
    blocks = re.findall(r"```bash\n(.*?)```", text, re.S)
    assert len(blocks) >= 4
    env = dict(os.environ, NODUS_HOME=str(tmp_path / "store"), HOME=str(tmp_path),
               PATH=os.path.dirname(sys.executable) + os.pathsep + os.environ["PATH"],
               PYTHONPATH=os.path.join(ROOT, "src"))
    script = "set -e\ncd \"$HOME\"\n" + "\n".join(blocks).replace("python - <<", f"{sys.executable} - <<")
    r = subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True, timeout=180)
    assert r.returncode == 0, r.stdout[-3000:] + r.stderr[-3000:]
    assert "trained" in r.stdout and "failed succeeded" in r.stdout
    assert "succeeded" in r.stdout


def test_docs_name_no_private_hosts_or_projects():
    banned = re.compile(r"enabol|netsurf|legatum|/home/manu|\.local\.net", re.I)
    for d, _, files in os.walk(ROOT):
        if any(p in d for p in (".git", "__pycache__", ".pytest_cache", ".ruff_cache", ".claude")):
            continue
        for f in files:
            if f.endswith((".md", ".cff", ".yml", ".yaml", ".1")):
                path = os.path.join(d, f)
                hits = banned.findall(open(path, errors="replace").read())
                assert not hits, (path, hits)


def test_site_bundle_is_complete_and_its_links_resolve(tmp_path):
    import importlib.util
    import json

    spec = importlib.util.spec_from_file_location("export_docs", os.path.join(ROOT, "tools", "export_docs.py"))
    ex = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ex)
    out = tmp_path / "bundle"
    m = ex.build(str(out), "/nodus/docs/X", "vX")
    slugs = {p["slug"] for p in m["pages"]}
    assert json.load(open(out / "manifest.json"))["version"] == m["version"]
    assert {a["name"] for a in m["assets"]} >= {"logo.png", "watch.png", "demo-cli.gif", "demo-watch.gif"}
    for p in m["pages"]:
        text = open(out / "pages" / f"{p['slug']}.md").read()
        assert text.startswith("---\ntitle: ") and len(text) > 400, p["slug"]
        for target in re.findall(r"\]\(([^)\s]+)\)", text):
            if target.startswith("/nodus/docs/X/assets/"):
                assert (out / "assets" / target.rsplit("/", 1)[1]).exists(), target
            elif target.startswith("/nodus/docs/X/"):
                assert target.split("/")[4] in slugs, (p["slug"], target)
            else:
                assert target.startswith(("https://", "http://", "#", "mailto:")), (p["slug"], target)
    # every user-facing docs page is in the site (maintainer and site notes are not)
    exported = {s.split("#")[0] for _, _, srcs in ex.PAGES for s in srcs}  # whole, or section by section
    for f in os.listdir(os.path.join(ROOT, "docs")):
        if f.endswith(".md"):
            assert f"docs/{f}" in exported, f


def test_documented_test_files_exist():
    text = open(os.path.join(ROOT, "docs", "overview.md")).read()
    for f in set(re.findall(r"test_\w+\.py", text)):
        assert os.path.exists(os.path.join(ROOT, "tests", f)), f
