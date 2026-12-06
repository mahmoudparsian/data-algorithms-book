#!/usr/bin/env python3
"""
prepare_site.py: collect the pages of the repository into build/docs/, the
input folder of MkDocs (see mkdocs.yml). Only files known to git are copied
(tracked, or new and not ignored: never ignored local files), and only pages
and images: links to anything else (source code, data, PDFs) point to GitHub.

GitHub shows a folder's README.md for a link to the folder (`./chap01/`);
a web site needs the page itself, so such links are rewritten in the
copies: to the folder's README.md, or else to the folder on GitHub. The
pages in the repository are not changed.

usage: python tools/prepare_site.py && mkdocs build --strict
"""
import os
import re
import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "build" / "docs"
SKIP = (".github/", "tools/", "build/")
PUBLISH = (".md", ".png", ".jpg", ".jpeg", ".gif", ".svg")
GITHUB = "https://github.com/mahmoudparsian/data-algorithms-book/tree/master/"
LINK = re.compile(r"(\]\()(?!https?:|mailto:|#)([^)\s]+?)(\))")


def fix_links(md, text, published):
    def sub(m):
        target, _, anchor = m.group(2).partition("#")
        path = (ROOT / md).parent / target
        rel = os.path.relpath(path.resolve(), ROOT)
        if path.is_file():
            if rel in published:
                return m.group(0)
            new = GITHUB.replace("/tree/", "/blob/") + rel  # a repository file that is not on the site
        elif not path.is_dir():
            return m.group(0)
        elif rel + "/README.md" in published:
            new = target.rstrip("/") + "/README.md"
        else:
            new = GITHUB + rel
        return m.group(1) + new + ("#" + anchor if anchor else "") + m.group(3)
    return LINK.sub(sub, text)


files = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard"],
                       cwd=ROOT, capture_output=True, text=True, check=True).stdout.split()
published = {f for f in files if not f.startswith(SKIP) and f.lower().endswith(PUBLISH) and (ROOT / f).is_file()}
shutil.rmtree(DOCS, ignore_errors=True)
for f in sorted(published):
    dst = DOCS / f
    dst.parent.mkdir(parents=True, exist_ok=True)
    if f.endswith(".md"):
        dst.write_text(fix_links(f, (ROOT / f).read_text(errors="replace"), published))
    else:
        shutil.copy2(ROOT / f, dst)
print(f"copied {len(published)} files into {DOCS.relative_to(ROOT)}")
