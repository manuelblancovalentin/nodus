"""The release workflow's structure, and tools/release_check.py's refusals. No network, no uploads."""

import hashlib
import importlib.util
import io
import json
import os
import re
import shutil
import subprocess
import tarfile
import zipfile

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
yaml = pytest.importorskip("yaml")


def load(name):
    with open(os.path.join(ROOT, ".github", "workflows", name)) as f:
        return yaml.load(f, Loader=yaml.BaseLoader)  # 'on' stays a string key


@pytest.fixture(scope="module")
def rc():
    spec = importlib.util.spec_from_file_location("release_check", os.path.join(ROOT, "tools", "release_check.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# --------------------------------------------------------------------------- the workflow


def test_every_action_is_pinned_to_a_commit():
    for name in ("release.yml", "ci.yml"):
        for job in load(name)["jobs"].values():
            for step in job["steps"]:
                if "uses" in step:
                    assert re.fullmatch(r"[\w.-]+/[\w.-]+@[0-9a-f]{40}", step["uses"]), (name, step["uses"])


def test_permissions_are_minimal_and_job_scoped():
    wf = load("release.yml")
    assert wf["permissions"] == {}
    assert load("ci.yml")["permissions"] == {"contents": "read"}
    for name, job in wf["jobs"].items():
        perms = job["permissions"]  # every job states its own
        if name == "locks-attest":  # signs the locks' provenance; uploads nothing
            assert perms == {"id-token": "write", "attestations": "write"} and "environment" not in job
        elif "id-token" in perms:
            assert perms == {"id-token": "write"}, name
            assert job["environment"]["name"] in ("pypi", "testpypi"), name
        assert "attestations" not in perms or name == "locks-attest", name
        assert perms.get("contents", "read") == "read" or name == "github-release", name
        assert "packages" not in perms and "pull-requests" not in perms, name


def test_upload_jobs_run_no_repository_code():
    for name, job in load("release.yml")["jobs"].items():
        if "id-token" not in job["permissions"]:
            assert not any("pypi-publish" in s.get("uses", "") for s in job["steps"]), name
            continue
        uses = [s.get("uses", "").split("@")[0] for s in job["steps"]]
        assert "actions/checkout" not in uses and "actions/setup-python" not in uses, name
        if name == "locks-attest":
            assert uses == ["actions/download-artifact", "actions/attest-build-provenance"], uses
            assert not any("run" in s for s in job["steps"])
            continue
        assert uses[-1] == "pypa/gh-action-pypi-publish", name
        runs = [s["run"] for s in job["steps"] if "run" in s]
        # the checksum check, and only waits between attempts: no other code runs beside the token
        assert runs == ["sha256sum --check --strict SHA256SUMS && rm SHA256SUMS candidate.json",
                        "sleep 90", "sleep 300"], name
        pubs = [s for s in job["steps"] if "pypi-publish" in s.get("uses", "")]
        assert len(pubs) == 3 and len({json.dumps(p["with"], sort_keys=True) for p in pubs}) == 1, name
        assert all(p["with"]["skip-existing"] == "true" for p in pubs), name  # a retry resumes
        # the first attempt always runs; each retry only after the previous attempt failed
        assert "if" not in pubs[0] and pubs[0]["id"] == "attempt1" and pubs[0]["continue-on-error"] == "true"
        assert pubs[1]["if"] == "steps.attempt1.outcome == 'failure'" and pubs[1]["continue-on-error"] == "true"
        assert pubs[2]["if"] == "steps.attempt2.outcome == 'failure'" and "continue-on-error" not in pubs[2]


def test_environments_match_their_refs_and_production_never_builds():
    wf = load("release.yml")
    jobs = wf["jobs"]
    assert set(wf["on"]) == {"workflow_dispatch", "push"} and wf["on"]["push"] == {"tags": ["v*"]}
    assert jobs["testpypi-publish"]["environment"]["name"] == "testpypi"
    assert jobs["pypi-publish"]["environment"]["name"] == "pypi"

    def reaches(job, start):  # does *job* depend (transitively) on *start*?
        needs = jobs[job].get("needs", [])
        needs = [needs] if isinstance(needs, str) else needs
        return start in needs or any(reaches(n, start) for n in needs)
    assert jobs["build"]["if"] == "github.event_name == 'workflow_dispatch'"
    assert jobs["promote"]["if"] == "github.event_name == 'push'"
    assert reaches("testpypi-publish", "build") and not reaches("testpypi-publish", "promote")
    assert reaches("pypi-publish", "promote") and not reaches("pypi-publish", "build")
    assert reaches("github-release", "pypi-verify")
    # the published locks come from what PyPI serves, after the upload, and are attested first
    assert reaches("locks", "pypi-verify") and reaches("github-release", "locks-attest")
    assert "--find-links" not in str(jobs["locks"]["steps"]) and "--pypi" in str(jobs["locks"]["steps"])
    assert "--find-links dist" in str(jobs["install"]["steps"])  # the rehearsal locks the candidate
    text = open(os.path.join(ROOT, ".github", "workflows", "release.yml")).read()
    prod = text[text.index("  promote:"):]
    assert "python -m build" not in prod and "find-rehearsal" in prod and "run-id:" in prod
    assert "--draft" in prod and "gh release edit" not in prod and "--latest" not in prod


# --------------------------------------------------------------------------- release_check.py


def released() -> str:
    """The version a release would carry: main's own, or between releases (main at X.Y.Z.devN)
    the last release's, which CITATION.cff and the newest CHANGELOG.md section still name."""
    from nodus import __version__

    if ".dev" not in __version__:
        return __version__
    with open(os.path.join(ROOT, "CITATION.cff")) as f:
        return str(yaml.safe_load(f)["version"])


def test_main_between_releases_is_a_dev_version_newer_than_the_last_release(rc, tmp_path, monkeypatch):
    from packaging.version import Version

    from nodus import __version__

    assert Version(__version__) >= Version(released())
    if ".dev" in __version__:
        assert Version(__version__) > Version(released()) and Version(__version__).is_devrelease
        (tmp_path / "src" / "nodus").mkdir(parents=True)
        shutil.copy(os.path.join(ROOT, "pyproject.toml"), tmp_path / "pyproject.toml")
        shutil.copy(os.path.join(ROOT, "src/nodus/__init__.py"), tmp_path / "src/nodus/__init__.py")
        monkeypatch.setattr(rc, "ROOT", str(tmp_path))
        with pytest.raises(rc.Refused, match="not of the form"):  # a dev version is never released
            rc.check_source(None, None)


@pytest.fixture
def tree(tmp_path, monkeypatch, rc):
    """A copy of the files release_check reads, in a git repo with a 'main' history (between
    releases, set back to the last release's version, so the checks see a releasable tree)."""
    from nodus import __version__

    for p in ("CHANGELOG.md", "README.md", "pyproject.toml", "man/nodus.1", "src/nodus/__init__.py", "CITATION.cff"):
        os.makedirs(tmp_path / os.path.dirname(p), exist_ok=True)
        shutil.copy(os.path.join(ROOT, p), tmp_path / p)
    if released() != __version__:
        for p in ("man/nodus.1", "src/nodus/__init__.py"):
            f = tmp_path / p
            f.write_text(f.read_text().replace(__version__, released()))

    def git(*a):
        return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", *a], cwd=tmp_path,
                              check=True, capture_output=True, text=True).stdout.strip()
    git("init", "-q", "-b", "main")
    git("add", "-A")
    git("commit", "-q", "-m", "base")
    monkeypatch.setattr(rc, "ROOT", str(tmp_path))
    monkeypatch.delenv("GITHUB_OUTPUT", raising=False)
    return tmp_path, git


def test_source_agreement(tree, rc):
    path, git = tree
    v = rc.source_version()
    git("tag", f"v{v}")
    assert rc.check_source(f"v{v}", "main") == v
    (path / "CODE_OF_CONDUCT.md").write_text("Report to CONDUCT_CONTACT.\n")
    with pytest.raises(rc.Refused, match="CONDUCT_CONTACT"):
        rc.check_source(None, None)
    (path / "CODE_OF_CONDUCT.md").unlink()
    with pytest.raises(rc.Refused, match="does not match the package version"):
        rc.check_source("v9.9.9", None)
    git("tag", "v9.9.9")
    with pytest.raises(rc.Refused, match="does not match"):
        rc.check_source("v9.9.9", None)

    git("checkout", "-q", "-b", "side")  # a commit main never reviewed
    (path / "README.md").write_text((path / "README.md").read_text() + "\nside\n")
    git("commit", "-qam", "side")
    with pytest.raises(rc.Refused, match="not in the history of main"):
        rc.check_source(None, "main")
    with pytest.raises(rc.Refused, match="points at"):  # the tag is on main's commit, not this one
        rc.check_source(f"v{v}", None)


@pytest.mark.parametrize("edit,why", [
    (lambda s, v: s.replace(f"## {v}\n", f"## {v} (unreleased)\n", 1), "still marks"),
    (lambda s, v: s.replace(f"## {v}\n", "## 9.9.9\n\n- x\n\n## " + v + "\n", 1), "newest CHANGELOG.md section"),
])
def test_changelog_must_be_final(tree, rc, edit, why):
    path, _ = tree
    v = rc.source_version()
    cl = path / "CHANGELOG.md"
    cl.write_text(edit(cl.read_text(), v))
    with pytest.raises(rc.Refused, match=why):
        rc.check_source(None, None)


def test_single_version_source(tree, rc):
    path, _ = tree
    pp = path / "pyproject.toml"
    pp.write_text(pp.read_text().replace('dynamic = ["version"]', 'version = "1.0"'))
    with pytest.raises(rc.Refused, match="dynamic"):
        rc.source_version()


def fake_dist(d, version, wheel_version=None, code_version=None):
    os.makedirs(d, exist_ok=True)
    whl = os.path.join(d, f"nodus-{version}-py3-none-any.whl")
    with zipfile.ZipFile(whl, "w") as z:
        z.writestr(f"nodus-{version}.dist-info/METADATA",
                   f"Metadata-Version: 2.4\nName: nodus\nVersion: {wheel_version or version}\n")
        z.writestr("nodus/__init__.py", f'__version__ = "{code_version or version}"\n')
    sd = os.path.join(d, f"nodus-{version}.tar.gz")
    with tarfile.open(sd, "w:gz") as t:
        data = f"Metadata-Version: 2.4\nName: nodus\nVersion: {version}\n".encode()
        info = tarfile.TarInfo(f"nodus-{version}/PKG-INFO")
        info.size = len(data)
        t.addfile(info, io.BytesIO(data))
    return whl, sd


def test_artifacts_hashes_and_tampering(tree, rc, tmp_path):
    v = rc.source_version()
    d = str(tmp_path / "dist")
    whl, _ = fake_dist(d, v)
    rc.check_artifacts(d, "a" * 40)
    cand = json.load(open(os.path.join(d, "candidate.json")))
    assert cand["version"] == v and cand["commit"] == "a" * 40
    assert cand["files"][os.path.basename(whl)] == hashlib.sha256(open(whl, "rb").read()).hexdigest()
    assert rc.verify(d, "a" * 40, v)["version"] == v
    with pytest.raises(rc.Refused, match="built from"):
        rc.verify(d, "b" * 40, None)
    with open(whl, "ab") as f:
        f.write(b"tampered")
    with pytest.raises(rc.Refused, match="does not match the recorded"):
        rc.verify(d, None, None)

    bad = str(tmp_path / "bad")
    fake_dist(bad, v, wheel_version="0.0.1")
    with pytest.raises(rc.Refused, match="wheel metadata says"):
        rc.check_artifacts(bad, None)
    bad2 = str(tmp_path / "bad2")
    fake_dist(bad2, v, code_version="0.0.1")
    with pytest.raises(rc.Refused, match="__version__"):
        rc.check_artifacts(bad2, None)
    extra = str(tmp_path / "extra")
    fake_dist(extra, v)
    fake_dist(extra, "0.0.1")
    with pytest.raises(rc.Refused, match="must hold exactly"):
        rc.check_artifacts(extra, None)


def test_index_state_resumes_or_refuses(tree, rc, tmp_path, monkeypatch):
    v = rc.source_version()
    d = str(tmp_path / "dist")
    fake_dist(d, v)
    rc.check_artifacts(d, None)
    ours = json.load(open(os.path.join(d, "candidate.json")))["files"]
    whl = next(n for n in ours if n.endswith(".whl"))
    for served, state in [(None, "absent"), ({whl: ours[whl]}, "partial"), (dict(ours), "complete")]:
        monkeypatch.setattr(rc, "index_files", lambda index, version, s=served: s)
        assert rc.index_state(d, "pypi") == state
    for served in ({whl: "0" * 64}, dict(ours, **{f"nodus-{v}-cp312-cp312-linux_x86_64.whl": "1" * 64})):
        monkeypatch.setattr(rc, "index_files", lambda index, version, s=served: s)
        with pytest.raises(rc.Refused, match="never be replaced"):
            rc.index_state(d, "pypi")
        with pytest.raises(rc.Refused, match="serves different files"):
            rc.index_verify(d, "pypi", 0)
    monkeypatch.setattr(rc, "index_files", lambda index, version: {whl: ours[whl]})
    with pytest.raises(rc.Refused, match="still lacks"):
        rc.index_verify(d, "pypi", 0)


def test_release_notes_come_from_the_changelog(rc):
    v = released()
    head, body = rc.changelog_section(v)
    assert head.split()[0] == v and "\n### " in body and "\n## " not in body  # this version's section only


def test_citation_metadata():
    with open(os.path.join(ROOT, "CITATION.cff")) as f:
        cff = yaml.safe_load(f)
    assert cff["cff-version"] == "1.2.0" and cff["type"] == "software"
    for key in ("message", "title", "authors", "license", "version", "repository-code"):
        assert cff.get(key), key
    assert all(a.get("family-names") and a.get("given-names") for a in cff["authors"])
    assert all(set(a) <= {"given-names", "family-names", "name-particle", "orcid", "affiliation", "email",
                          "website", "alias"} for a in cff["authors"])
    assert all(re.fullmatch(r"https://orcid\.org/\d{4}-\d{4}-\d{4}-\d{3}[\dX]", a["orcid"])
               for a in cff["authors"] if "orcid" in a)
    assert cff["version"] == released() and cff["license"] == "MIT"  # the last release, between releases
    dois = [cff.get("doi")] + [i["value"] for i in cff.get("identifiers", []) if i["type"] == "doi"]
    assert all(d and re.fullmatch(r"10\.5281/zenodo\.\d+", d) for d in dois)  # only DOIs Zenodo assigned
    assert not os.path.exists(os.path.join(ROOT, ".zenodo.json"))  # CITATION.cff is the one source


def test_citation_must_agree(tree, rc):
    path, _ = tree
    p = path / "CITATION.cff"
    p.write_text(p.read_text().replace(f"version: {rc.source_version()}", "version: 0.0.1"))
    with pytest.raises(rc.Refused, match="CITATION.cff"):
        rc.check_source(None, None)


def test_prerelease_badge_must_name_the_version(rc):
    v = "0.2.0a2"
    good = ('<a href="https://pypi.org/project/nodus/0.2.0a2/"><img src="https://img.shields.io/badge/'
            'PyPI-0.2.0a2%20%28alpha%29-blue" alt="PyPI 0.2.0a2 (alpha)"/></a>')
    rc.check_pypi_badge(good, v, prerelease=True)
    dynamic = '<a href="https://pypi.org/project/nodus/"><img src="https://img.shields.io/pypi/v/nodus" alt="PyPI"/></a>'
    for stale in (dynamic, good.replace("0.2.0a2", "0.2.0a1"),
                  '<a href="https://pypi.org/project/nodus/"><img src="https://img.shields.io/pypi/v/nodus?include_prereleases"/></a>'):
        with pytest.raises(rc.Refused, match="PyPI badge"):
            rc.check_pypi_badge(stale, v, prerelease=True)
    rc.check_pypi_badge(dynamic, "0.2.0", prerelease=False)  # a final release: back to the dynamic badge
    with pytest.raises(rc.Refused, match="dynamic one again"):
        rc.check_pypi_badge(good, "0.2.0", prerelease=False)
    rc.check_pypi_badge(good.replace("0.2.0a2", "0.2.0rc1").replace("alpha", "release%20candidate"),
                        "0.2.0rc1", prerelease=True)


# --------------------------------------------------------------------------- dependency locks


LOCK = """lock-version = "1.0"
created-by = "pip"
requires-python = "==3.12.*"
environments = ["python_version == '3.12' and sys_platform == 'linux'"]

[[packages]]
name = "nodus"
version = "1.2.3"

[[packages.wheels]]
name = "nodus-1.2.3-py3-none-any.whl"
url = "https://files.pythonhosted.org/packages/aa/bb/cc/nodus-1.2.3-py3-none-any.whl"

[packages.wheels.hashes]
sha256 = "%s"

[[packages]]
name = "rich"
version = "15.0.0"

[[packages.wheels]]
name = "rich-15.0.0-py3-none-any.whl"
url = "https://files.pythonhosted.org/packages/dd/ee/ff/rich-15.0.0-py3-none-any.whl"

[packages.wheels.hashes]
sha256 = "%s"
"""


def test_lock_checks(tmp_path, rc):
    good = LOCK % ("a" * 64, "b" * 64)
    path = tmp_path / "pylock.nodus-1-2-3-py312.toml"
    sums = tmp_path / "SHA256SUMS"
    sums.write_text(f"{'a' * 64}  nodus-1.2.3-py3-none-any.whl\n{'c' * 64}  nodus-1.2.3.tar.gz\n")
    path.write_text(good)
    pkgs = rc.check_lock(str(path), "1.2.3", str(sums))
    assert set(pkgs) == {"nodus", "rich"} and rc.lock_name("1.2.3", "3.12") == path.name

    def refused(text, name=path.name, version="1.2.3", match=""):
        p = tmp_path / name
        p.write_text(text)
        with pytest.raises(rc.Refused, match=match):
            rc.check_lock(str(p), version, str(sums))
        p.unlink()
    refused(good, version="1.2.4", match="expected 1.2.4")
    refused(LOCK % ("d" * 64, "b" * 64), match="the release records")       # not the released wheel
    refused(good.replace("==3.12.*", "==3.11.*"), match="requires-python")    # label disagrees with name
    refused(good.replace('sha256 = "' + "b" * 64 + '"', 'md5 = "x"'), match="no SHA-256")
    refused(good.replace("https://files.pythonhosted.org/packages/dd", "https://example.org/dd"), match="not https")
    refused(good.replace("rich-15.0.0-py3-none-any", "rich-15.0.0-cp312-cp312-linux_x86_64"),
            match="not a pure-Python wheel")
    refused(good.replace('[[packages.wheels]]\nname = "rich', '[packages.sdist]\nname = "rich'), match="sdist")
    refused(good, name="pylock.toml", match="expected a name like")
