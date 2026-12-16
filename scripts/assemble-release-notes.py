#!/usr/bin/env python3
"""Assemble ticket fragments without overwriting published releases."""

from __future__ import annotations

import argparse
import datetime
import re
import sys
from pathlib import Path

from release_notes import FRAGMENT_DIRECTORY, NOTE_DIRECTORY, render_release


def assemble(repo: Path, date: str, stem: str, letter: str) -> Path:
    """Create one dated candidate and remove its consumed fragments.

    Args:
        repo: Root of the release-owner checkout.
        date: Calendar date in YYYY-MM-DD form, with the year for validation.
        stem: Release stem whose month and day match date.
        letter: Explicit lower-case release suffix chosen by the release owner.

    Returns:
        Path to the newly created candidate.

    Raises:
        ValueError: Invalid inputs, fragments or symlink repository paths.
        OSError: The candidate exists or a filesystem operation fails.
    """
    release_date = datetime.date.fromisoformat(date)
    if release_date.isoformat() != date:
        raise ValueError("Date must use YYYY-MM-DD")
    if re.fullmatch(r"[0-9]{2}\.[0-9]{2}\.[0-9]{2}", stem) is None:
        raise ValueError("Stem must use NN.MM.DD")
    if not stem.endswith(release_date.strftime(".%m.%d")):
        raise ValueError("Stem month/day must match the release date")
    if re.fullmatch(r"[a-z]+", letter) is None:
        raise ValueError("Letter must be a lower-case alphabetic suffix")
    repo = repo.resolve(strict=True)
    source = repo / FRAGMENT_DIRECTORY
    destination = repo / NOTE_DIRECTORY / f"release-{stem}{letter}.md"
    for directory in (source, *source.parents):
        if directory == repo:
            break
        if directory.is_symlink():
            raise ValueError(f"Symlink release directory: {directory}")
    fragments = {}
    for path in sorted(source.iterdir()):
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"Fragment must be a regular file: {path}")
        fragments[path.name] = path.read_text(encoding="utf-8")
    content = render_release(f"{stem}{letter}", fragments)
    # Exclusive creation protects published and concurrently chosen versions.
    with destination.open("x", encoding="utf-8", newline="\n") as output:
        output.write(content)
    removed = []
    try:
        for name in fragments:
            (source / name).unlink()
            removed.append(name)
    except OSError:
        for name in removed:
            (source / name).write_text(fragments[name], encoding="utf-8")
        destination.unlink()
        raise
    return destination


def main() -> int:
    """Parse release-owner arguments and report success or a validation error.

    Returns:
        Zero on success, one on validation or filesystem failure.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, type=Path)
    parser.add_argument("--date", required=True)
    parser.add_argument("--stem", required=True)
    parser.add_argument("--letter", required=True)
    args = parser.parse_args()
    try:
        destination = assemble(args.repo, args.date, args.stem, args.letter)
    except (ValueError, OSError) as error:
        print(f"REFUSE: {error}", file=sys.stderr)
        return 1
    print(f"Assembled {destination.relative_to(args.repo.resolve())}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
