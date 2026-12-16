#!/usr/bin/env python3
"""Reject direct dated-note edits, except verified release-assembly PRs."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from release_notes import check_pr


def main() -> int:
    """Check the exact PR head against its base using explicit CI metadata.

    Returns:
        Zero on success, one on validation or Git failure.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, type=Path)
    parser.add_argument("--base", required=True)
    parser.add_argument("--head", required=True)
    parser.add_argument("--branch", required=True)
    parser.add_argument(
        "--release-refs", required=True,
        help="for-each-ref pattern of the protected release lines that a "
             "carried dated note must come from")
    args = parser.parse_args()
    try:
        print(check_pr(args.repo, args.base, args.head, args.branch,
                       args.release_refs))
    except (ValueError, OSError, UnicodeError) as error:
        print(f"REFUSE: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
