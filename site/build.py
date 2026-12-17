"""Check and build the dependency-free public Fabrica site.

    python3 site/build.py --check   verify the files and write nothing
    python3 site/build.py --sync    refresh each page's inline setup brief from its agents.md
    python3 site/build.py           verify, then copy the site to site/dist/

To deploy on Vercel, set the project's root directory to `site`. vercel.json runs this
script there and serves site/dist/.
"""

from __future__ import annotations

import argparse
import html
import json
import re
import shutil
import sys
from pathlib import Path

# Folders that hold a page, relative to this directory.
PAGES = (".",)
SHARED = ("style.css", "site.js", "favicon.ico", "robots.txt", "sitemap.xml")
PER_PAGE = ("index.html", "agents.md", "logo.svg", "favicon.svg", "favicon.png")
CONFIG = "vercel.json"  # read by the host from this directory, so it is checked but not published

BRIEF_RE = re.compile(r'(<textarea id="agent-instructions"[^>]*>)(.*?)(</textarea>)', re.DOTALL)
LINK_RE = re.compile(r'\b(?:href|src)="([^"#][^"]*)"')
CANONICAL_RE = re.compile(r'<link rel="canonical" href="([^"]+)">')


def assets() -> list[str]:
    names = list(SHARED)
    for page in PAGES:
        names += [(Path(page) / name).as_posix() for name in PER_PAGE]
    return names


def check_page(root: Path, page: str, sync: bool) -> list[str]:
    """Return what is wrong with one page folder."""
    folder = root / page
    index = folder / "index.html"
    label = index.relative_to(root).as_posix()
    source = index.read_text(encoding="utf-8")
    problems = []

    # "Copy setup brief" copies the inline copy of agents.md, so the two must match.
    brief = html.escape((folder / "agents.md").read_text(encoding="utf-8"), quote=False)
    found = list(BRIEF_RE.finditer(source))
    if len(found) != 1:
        problems.append(f"{label}: expected exactly one #agent-instructions textarea")
    elif found[0].group(2) != brief:
        if sync:
            source = source[: found[0].start(2)] + brief + source[found[0].end(2) :]
            index.write_text(source, encoding="utf-8")
            print(f"Synced the setup brief in {label}")
        else:
            problems.append(f"{label}: the inline setup brief differs from agents.md (run with --sync)")

    # Local links must point at files that ship with the site. Other links must use https.
    for target in LINK_RE.findall(source):
        if target.startswith("https://"):
            continue
        path = (folder / target).resolve()
        if path.is_dir():
            path = path / "index.html"
        if root not in path.parents or not path.is_file():
            problems.append(f"{label}: broken local link {target}")

    # The page's address must be the same everywhere it is written down.
    canonical = CANONICAL_RE.findall(source)
    if len(canonical) != 1:
        problems.append(f"{label}: expected exactly one canonical link")
    else:
        url = canonical[0]
        sitemap = (root / "sitemap.xml").read_text(encoding="utf-8")
        if f'<meta property="og:url" content="{url}">' not in source:
            problems.append(f"{label}: og:url differs from the canonical link")
        for loc in (url, url + "agents.md"):
            if f"<loc>{loc}</loc>" not in sitemap:
                problems.append(f"sitemap.xml: missing {loc}")
        if page == "." and f"Sitemap: {url}sitemap.xml" not in (root / "robots.txt").read_text(encoding="utf-8"):
            problems.append(f"robots.txt: the sitemap line does not start with {url}")
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--sync", action="store_true", help="rewrite each inline setup brief from its agents.md")
    parser.add_argument("--check", action="store_true", help="verify the files without writing dist/")
    args = parser.parse_args()

    root = Path(__file__).resolve().parent
    names = assets()
    missing = [name for name in [*names, CONFIG] if not (root / name).is_file() or (root / name).stat().st_size == 0]
    if missing:
        print(f"error: missing or empty site files: {', '.join(missing)}", file=sys.stderr)
        return 1

    json.loads((root / CONFIG).read_text(encoding="utf-8"))
    problems = [problem for page in PAGES for problem in check_page(root, page, args.sync)]
    for problem in problems:
        print(f"error: {problem}", file=sys.stderr)
    if problems:
        return 1

    if args.check:
        print(f"OK ({len(names)} files verified)")
        return 0

    out = root / "dist"
    if out.exists():
        shutil.rmtree(out)
    for name in names:
        (out / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(root / name, out / name)
    print(f"Built {out} ({len(names)} files)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
