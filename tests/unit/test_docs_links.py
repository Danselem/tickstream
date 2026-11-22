"""Documentation guard: relative links resolve and anchors match a heading.

Cheap and offline. Catches the common rot after renaming a doc or an ADR heading:
a link that points at a file or anchor that no longer exists.
"""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
MARKDOWN_FILES = sorted(
    [path for path in ROOT.glob("*.md")] + [path for path in (ROOT / "docs").glob("*.md")]
)
LINK = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")
HEADING = re.compile(r"^#{1,6}\s+(.+?)\s*$", re.MULTILINE)
EXTERNAL = ("http://", "https://", "mailto:")


def _slug(heading: str) -> str:
    """Approximate GitHub's heading anchor: lowercase, drop punctuation, spaces → '-'."""
    lowered = heading.strip().lower()
    cleaned = re.sub(r"[^\w\- ]", "", lowered, flags=re.UNICODE)
    return cleaned.replace(" ", "-")


def _anchors(path: Path) -> set[str]:
    return {_slug(match) for match in HEADING.findall(path.read_text(encoding="utf-8"))}


@pytest.mark.parametrize("path", MARKDOWN_FILES, ids=lambda path: path.name)
def test_relative_links_and_anchors_resolve(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    for raw_target in LINK.findall(text):
        if raw_target.startswith(EXTERNAL):
            continue
        file_part, _, anchor = raw_target.partition("#")
        dest = path if not file_part else (path.parent / file_part).resolve()
        assert dest.exists(), f"{path.relative_to(ROOT)} links to missing {raw_target}"
        if anchor and dest.suffix == ".md":
            assert anchor in _anchors(dest), (
                f"{path.relative_to(ROOT)} links to missing anchor {raw_target}"
            )
