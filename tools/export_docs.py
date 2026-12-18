#!/usr/bin/env python3
"""Export the documentation as a versioned, website-ready bundle (Markdown with Jekyll front matter).

    python tools/export_docs.py --out DIR [--base /nodus/docs/VERSION] [--ref vVERSION]

The repository is the only source. Pages come from docs/*.md, from sections of docs/guide.md (taken by
heading, so nothing is copied by hand), and from the generated references. The bundle has:

    DIR/pages/<slug>.md    front matter (title, nav_order, permalink, version, source) + body
    DIR/assets/*           images used by the pages
    DIR/manifest.json      version, commit, pages and assets with SHA-256

Links between pages are rewritten to the site's permalinks under --base, and links to other
repository files to GitHub at --ref (the release tag). docs/site/HANDOFF.md explains how the
website consumes it.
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

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = "https://github.com/manuelblancovalentin/nodus"
RAW = "https://raw.githubusercontent.com/manuelblancovalentin/nodus/main/"

# (slug, title, sources). A source is a repository file, or "docs/guide.md#Heading" for one section.
PAGES = [
    ("overview", "Overview", ["docs/overview.md"]),
    ("install", "Install, upgrade, roll back", ["docs/install.md"]),
    ("deploy", "Managed multi-user servers", ["docs/deploy.md"]),
    ("quickstart", "Quick start", ["docs/quickstart.md"]),
    ("dashboard", "The monitor panel", ["docs/guide.md#The monitor panel"]),
    ("jobs", "Jobs, names and dependencies", ["docs/guide.md#Referring to jobs", "docs/guide.md#Conditions: jobs that start on logic",
                                               "docs/guide.md#Flows: a whole graph as one job"]),
    ("scheduling", "Scheduling and resources", ["docs/guide.md#Slots and priorities",
                                                "docs/guide.md#Resources: GPUs, licences, boards, and time windows"]),
    ("progress", "Progress and milestones", ["docs/guide.md#Progress and milestones"]),
    ("states", "States, failures, recovery and reruns", ["docs/states.md"]),
    ("accounting", "Reruns and accounting", ["docs/guide.md#Reruns and accounting"]),
    ("observation", "Observing processes nodus did not start", ["docs/observation.md"]),
    ("notifications", "Local notifications", ["docs/notifications.md"]),
    ("confidentiality", "Confidentiality: what each mode hides, from whom", ["docs/confidentiality.md"]),
    ("monitoring", "Read-only and blinded monitoring", ["docs/guide.md#Read-only and blinded monitoring"]),
    ("how-it-works", "How it works", ["docs/guide.md#How it works (short version)"]),
    ("python", "Python API guide", ["docs/guide.md#Python API"]),
    ("agents", "Using nodus with AI agents", ["docs/agents.md"]),
    ("cli-reference", "CLI reference", ["docs/reference/cli.md"]),
    ("python-reference", "Python API reference", ["docs/reference/python.md"]),
    ("examples", "Synthetic examples", ["docs/examples.md"]),
    ("comparison", "How nodus compares", ["docs/comparison.md"]),
    ("troubleshooting", "Troubleshooting and known limitations", ["docs/troubleshooting.md"]),
    ("compatibility", "Versions and compatibility", ["docs/compatibility.md"]),
    ("design", "Design notes", ["docs/design.md"]),
    ("changelog", "Changelog", ["CHANGELOG.md"]),
    ("citation", "Citing nodus", ["docs/citation.md"]),
]


def gh_anchor(heading: str) -> str:
    """GitHub's anchor for a heading."""
    a = heading.strip().lower()
    a = re.sub(r"[^\w\- ]", "", a)
    return a.replace(" ", "-")


def sections(path: str = "docs/guide.md") -> dict[str, str]:
    text = open(os.path.join(ROOT, path)).read()
    heads = list(re.finditer(r"^## (.+)$", text, re.M))
    return {m.group(1): text[m.start():heads[i + 1].start() if i + 1 < len(heads) else len(text)].strip()
            for i, m in enumerate(heads)}


def load(source: str, single: bool) -> tuple[str, str]:
    """(markdown, the source file) for one source, with its own top heading removed when it is the
    page's only source (the page title replaces it)."""
    if "#" in source:
        path, heading = source.split("#", 1)
        body = sections(path)[heading]
        if single:
            body = body.split("\n", 1)[1].strip()
        return body, path
    body = open(os.path.join(ROOT, source)).read().strip()
    if single and body.startswith("# "):
        body = body.split("\n", 1)[1].strip() if "\n" in body else ""
    else:
        body = re.sub(r"^# ", "## ", body, flags=re.M)
    return body, source


def build(out: str, base: str, ref: str) -> dict:
    sys.path.insert(0, os.path.join(ROOT, "src"))
    from nodus import __version__

    base = base.rstrip("/")
    file_page = {}  # repository file -> slug (for files that are whole pages)
    anchor_page = {}  # anchor in a file split into pages (the guide) -> slug
    sectioned: set[str] = set()
    for slug, _, sources in PAGES:
        for s in sources:
            if "#" in s:
                path, heading = s.split("#", 1)
                sectioned.add(path)
                sec = sections(path)[heading]
                for h in re.findall(r"^#{2,4} (.+)$", sec, re.M):
                    anchor_page.setdefault(gh_anchor(h), slug)
            else:
                file_page[os.path.normpath(s)] = slug
    shutil.rmtree(out, ignore_errors=True)
    os.makedirs(os.path.join(out, "pages"))
    os.makedirs(os.path.join(out, "assets"))
    assets: set[str] = set()

    def rewrite(md: str, src: str, here: str) -> str:
        def link(m):
            text, target = m.group(1), m.group(2)
            if target.startswith(RAW):
                path = target[len(RAW):]
                if path.startswith("docs/imgs/"):
                    assets.add(path)
                    return f"{text}({base}/assets/{os.path.basename(path)})"
                return f"{text}({REPO}/blob/{ref}/{path})"
            m2 = re.match(re.escape(REPO) + r"(?:/blob/[^/]+/(.+?))?(?:#(.+))?$", target)
            if m2 and (m2.group(1) or m2.group(2)):
                path, anchor = m2.group(1), m2.group(2)
                if path is None and anchor in anchor_page:
                    return f"{text}({base}/{anchor_page[anchor]}/#{anchor})"
                if path and os.path.normpath(path) in sectioned and anchor in anchor_page:
                    return f"{text}({base}/{anchor_page[anchor]}/#{anchor})"
                if path and os.path.normpath(path) in file_page:
                    return f"{text}({base}/{file_page[os.path.normpath(path)]}/" + (f"#{anchor})" if anchor else ")")
                if path:
                    return f"{text}({REPO}/blob/{ref}/{path}" + (f"#{anchor})" if anchor else ")")
                return m.group(0)
            if target.startswith("#") and src in sectioned:  # an anchor of a split file may be on another page
                anchor = target[1:]
                if anchor in anchor_page and anchor_page[anchor] != here:
                    return f"{text}({base}/{anchor_page[anchor]}/#{anchor})"
                return m.group(0)
            if re.match(r"^[a-z]+:", target) or target.startswith("#"):
                return m.group(0)
            path, _, anchor = target.partition("#")
            full = os.path.normpath(os.path.join(os.path.dirname(src), path))
            if full in sectioned and anchor in anchor_page:
                return f"{text}({base}/{anchor_page[anchor]}/#{anchor})"
            if full in file_page:
                return f"{text}({base}/{file_page[full]}/" + (f"#{anchor})" if anchor else ")")
            if full.startswith("docs/imgs/"):
                assets.add(full)
                return f"{text}({base}/assets/{os.path.basename(full)})"
            return f"{text}({REPO}/blob/{ref}/{full}" + (f"#{anchor})" if anchor else ")")
        md = re.sub(r"(!?\[[^\]]*\])\(([^)\s]+)\)", link, md)
        return re.sub(r'(<img [^>]*src=")' + re.escape(RAW) + r'(docs/imgs/[^"]+)"',
                      lambda m: (assets.add(m.group(2)) or f'{m.group(1)}{base}/assets/{os.path.basename(m.group(2))}"'),
                      md)

    pages = []
    for order, (slug, title, sources) in enumerate(PAGES, 1):
        parts = []
        for s in sources:
            body, path = load(s, single=len(sources) == 1)
            parts.append(rewrite(body, path, slug))
        srcs = [f"{REPO}/blob/{ref}/{s.split('#')[0]}" + (f"#{gh_anchor(s.split('#')[1])}" if "#" in s else "")
                for s in sources]
        front = {"title": title, "nav_order": order, "permalink": f"{base}/{slug}/", "nodus_version": __version__,
                 "source": srcs, "generated": "tools/export_docs.py: edit the source, not this file"}
        text = "---\n" + "".join(f"{k}: {json.dumps(v)}\n" for k, v in front.items()) + "---\n\n" \
            + "\n\n".join(parts) + "\n"
        with open(os.path.join(out, "pages", f"{slug}.md"), "w") as f:
            f.write(text)
        pages.append({"slug": slug, "title": title, "nav_order": order, "sources": sources,
                      "sha256": hashlib.sha256(text.encode()).hexdigest()})
    for a in sorted(assets):
        shutil.copy(os.path.join(ROOT, a), os.path.join(out, "assets", os.path.basename(a)))
    for name in os.listdir(os.path.join(ROOT, "docs", "imgs")):  # every reusable image: logo, panel, demos
        shutil.copy(os.path.join(ROOT, "docs", "imgs", name), os.path.join(out, "assets", name))
    try:
        commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True,
                                check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        commit = None
    manifest = {"name": "nodus", "version": __version__, "commit": commit, "ref": ref, "base": base,
                "pages": pages,
                "assets": [{"name": n, "sha256": hashlib.sha256(open(os.path.join(out, "assets", n), "rb").read())
                            .hexdigest()} for n in sorted(os.listdir(os.path.join(out, "assets")))]}
    with open(os.path.join(out, "manifest.json"), "w") as f:
        json.dump(manifest, f, indent=1)
        f.write("\n")
    return manifest


def main() -> int:
    sys.path.insert(0, os.path.join(ROOT, "src"))
    from nodus import __version__

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    ap.add_argument("--base", default=f"/nodus/docs/{__version__}")
    ap.add_argument("--ref", default=f"v{__version__}")
    a = ap.parse_args()
    m = build(os.path.abspath(a.out), a.base, a.ref)
    print(f"{len(m['pages'])} pages, {len(m['assets'])} assets -> {a.out} (nodus {m['version']}, {m['ref']})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
