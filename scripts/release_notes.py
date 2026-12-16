"""Release-note format and Git validation shared by the release CLIs.

Repository paths, Markdown headings and the branch prefix below define the
release-note storage protocol. They are invariants, not runtime configuration.
"""

from __future__ import annotations

import datetime
import re
import subprocess
from pathlib import Path

FRAGMENT_DIRECTORY = Path("docs/releases/unreleased")
NOTE_DIRECTORY = Path("docs")
ASSEMBLY_PREFIX = "release-assembly/"
FRAGMENT_NAME = re.compile(r"([1-9][0-9]*)-([a-z0-9]+(?:-[a-z0-9]+)*)\.md")
VERSION = re.compile(r"[0-9]{2}\.[0-9]{2}\.[0-9]{2}[a-z]+")


def validate_version(version: str) -> None:
    """Require release syntax and a possible Gregorian month/day.

    Args:
        version: Release stem and lower-case alphabetic suffix.

    Raises:
        ValueError: Invalid syntax or impossible calendar date.
    """
    if VERSION.fullmatch(version) is None:
        raise ValueError(f"Invalid release version: {version}")
    _, month, day_suffix = version.split(".")
    day = day_suffix.rstrip("abcdefghijklmnopqrstuvwxyz")
    try:
        # Versions omit the year. The Gregorian leap year 2000 is an invariant
        # validation reference so February 29 remains a possible release date.
        datetime.date(2000, int(month), int(day))
    except ValueError as error:
        raise ValueError(
            f"Release version has an impossible calendar date: {version}"
        ) from error


def fragment_body(name: str, content: str) -> str:
    """Validate a fragment and return its heading and narrative.

    Args:
        name: Ticket-prefixed fragment filename.
        content: UTF-8 Markdown text.

    Returns:
        Normalized Markdown with trailing blank lines removed.

    Raises:
        ValueError: The name, heading or narrative is invalid.
    """
    match = FRAGMENT_NAME.fullmatch(name)
    if match is None:
        raise ValueError(f"Invalid fragment filename: {name}")
    text = content.replace("\r\n", "\n").rstrip()
    heading, separator, body = text.partition("\n\n")
    if not heading.startswith(f"# Change {match[1]} — "):
        raise ValueError(
            f"Expected '# Change {match[1]} — <summary>' in {name}"
        )
    if not heading.removeprefix(f"# Change {match[1]} — ").strip():
        raise ValueError(f"Empty fragment summary: {name}")
    if not separator or not body.strip() or "\x00" in text:
        raise ValueError(f"Expected Markdown narrative after heading: {name}")
    return text


def render_release(version: str, fragments: dict[str, str]) -> str:
    """Render a candidate deterministically in filename order.

    Args:
        version: Validated release version.
        fragments: Filename-to-Markdown mapping of consumed fragments.

    Returns:
        Complete dated candidate Markdown with one final newline.

    Raises:
        ValueError: Invalid version, invalid fragment or empty fragment set.
    """
    validate_version(version)
    if not fragments:
        raise ValueError("No unreleased fragments to assemble")
    sections = [f"# Release {version} — candidate"]
    for name in sorted(fragments):
        sections.append("#" + fragment_body(name, fragments[name]))
    return "\n\n".join(sections) + "\n"


def git(repo: Path, *arguments: str) -> bytes:
    """Run a read-only Git command without a shell.

    Args:
        repo: Repository root.
        arguments: Separate Git arguments.

    Returns:
        Raw stdout, preserving NUL-delimited filenames.

    Raises:
        ValueError: Git rejects the command or a referenced object is missing.
    """
    result = subprocess.run(
        ["git", "-C", str(repo), *arguments],
        capture_output=True,
        check=False,
    )
    if result.returncode:
        message = result.stderr.decode("utf-8", errors="replace").strip()
        raise ValueError(message)
    return result.stdout


def regular_entries(repo: Path, commit: str,
                    paths: list[str]) -> dict[str, tuple[str, str]]:
    """Read the regular-file tree entries of paths in one commit.

    Args:
        repo: Repository root.
        commit: Commit whose tree is read.
        paths: Repository paths to look up.

    Returns:
        Path-to-(mode, blob id) mapping for regular files. Missing paths,
        symlinks and submodules are absent.

    Raises:
        ValueError: Git rejects the commit.
    """
    listing = git(repo, "--literal-pathspecs", "ls-tree", "-z", commit, "--",
                  *paths).decode()
    entries = {}
    for record in filter(None, listing.split("\x00")):
        meta, _, path = record.partition("\t")
        mode, kind, blob = meta.split()
        # Git's regular-file modes are storage protocol invariants, not settings.
        if kind == "blob" and mode in ("100644", "100755"):
            entries[path] = (mode, blob)
    return entries


RELEASE_REFS_UNAVAILABLE = "RELEASE_REFS_UNAVAILABLE"


def release_refs_containing(repo: Path, commit: str,
                            release_refs: str) -> set[str]:
    """List the release refs whose history contains a commit.

    Args:
        repo: Repository root.
        commit: Commit to look up.
        release_refs: for-each-ref pattern of the protected release lines.

    Returns:
        Names of the matching refs.

    Raises:
        ValueError: Git rejects the commit or the pattern.
    """
    return set(git(repo, "for-each-ref", "--format=%(refname)", "--contains",
                   commit, release_refs).decode().split())


def published_release_refs(repo: Path, release_refs: str | None,
                           head_sha: str, branch: str) -> set[str]:
    """Return the visible release refs that are not the PR's own head.

    Args:
        repo: Repository root.
        release_refs: for-each-ref pattern of the protected release lines,
            from the caller's configuration. None trusts no ref.
        head_sha: Exact PR head commit.
        branch: PR source branch.

    Returns:
        Names of the release refs a carried note may come from.

    Raises:
        ValueError: RELEASE_REFS_UNAVAILABLE when no such ref is visible.
    """
    listing = git(repo, "for-each-ref", "--format=%(refname) %(objectname)",
                  release_refs).decode().splitlines() if release_refs else []
    refs = set()
    for line in listing:
        name, _, tip = line.partition(" ")
        if tip != head_sha and not name.endswith(f"/{branch}"):
            refs.add(name)
    if not refs:
        raise ValueError(
            f"{RELEASE_REFS_UNAVAILABLE}: no release ref matches "
            f"{release_refs or '(none given)'} besides the PR head; fetch "
            "the release branches to verify carried dated notes"
        )
    return refs


def carried_dated_notes(repo: Path, ancestor: str, head_sha: str,
                        paths: list[str], release_refs: str | None = None,
                        branch: str = "") -> set[str]:
    """Find added dated notes carried byte for byte from a release line.

    A release-line merge brings the other line's published notes. Such a
    note is carried when a merge commit in ancestor..head has a non-first
    parent whose tree holds the same mode and blob as the head, and that
    parent is in the history of a protected release ref other than the PR's
    own head. A note from a self-made side branch is not carried.

    Args:
        repo: Repository root.
        ancestor: Merge base of the PR base and head.
        head_sha: Exact PR head commit.
        paths: Added dated-note paths.
        release_refs: for-each-ref pattern of the protected release lines.
            None trusts no ref: an added note fails with
            RELEASE_REFS_UNAVAILABLE.
        branch: PR source branch; its own ref never counts.

    Returns:
        The subset of paths that equal a published parent's blob.

    Raises:
        ValueError: Git rejects a commit, or RELEASE_REFS_UNAVAILABLE.
    """
    if not paths:
        return set()
    refs = published_release_refs(repo, release_refs, head_sha, branch)
    head_entries = regular_entries(repo, head_sha, paths)
    merges = git(repo, "rev-list", "--merges", "--parents",
                 f"{ancestor}..{head_sha}").decode().splitlines()
    carried: set[str] = set()
    published: dict[str, bool] = {}
    for line in merges:
        for parent in line.split()[2:]:
            matches = {path for path, entry in
                       regular_entries(repo, parent, paths).items()
                       if head_entries.get(path) == entry} - carried
            if not matches:
                continue
            if parent not in published:
                published[parent] = bool(release_refs_containing(
                    repo, parent, release_refs or "") & refs)
            if published[parent]:
                carried |= matches
    return carried


def check_pr(repo: Path, base: str, head: str, branch: str,
             release_refs: str | None = None) -> str:
    """Validate a PR diff, including the exact content of assembly PRs.

    Outside assembly PRs, an added dated note passes only when a merge
    commit carries it byte for byte from a protected release line.

    Args:
        repo: Repository containing both PR commits and their merge base.
        base: Target commit or ref.
        head: Exact PR head commit or ref, not a synthetic merge commit.
        branch: PR source branch, used as the explicit assembly marker.
        release_refs: for-each-ref pattern of the protected release lines
            (CI configuration). None trusts no ref: an added dated note
            then fails with RELEASE_REFS_UNAVAILABLE.

    Returns:
        Human-readable validation result.

    Raises:
        ValueError: Invalid release changes or missing Git data.
    """
    base_sha = git(repo, "rev-parse", "--verify", "--end-of-options",
                   f"{base}^{{commit}}").decode().strip()
    head_sha = git(repo, "rev-parse", "--verify", "--end-of-options",
                   f"{head}^{{commit}}").decode().strip()
    ancestor = git(repo, "merge-base", base_sha, head_sha).decode().strip()
    fields = git(repo, "diff", "--name-status", "-z", "--no-renames",
                 ancestor, head_sha, "--").decode().split("\x00")
    changes = dict(zip(fields[1::2], fields[0::2]))
    dated = {
        path: status for path, status in changes.items()
        if path.startswith("docs/release-") and path.endswith(".md")
        and "/" not in path.removeprefix("docs/")
    }
    if not branch.startswith(ASSEMBLY_PREFIX):
        added = sorted(path for path, status in dated.items() if status == "A")
        carried = carried_dated_notes(repo, ancestor, head_sha, added,
                                      release_refs, branch)
        direct = sorted(set(dated) - carried)
        if direct:
            raise ValueError(
                "Direct dated-note changes require a release-assembly/"
                "<version> PR: " + ", ".join(direct)
            )
        for path, status in changes.items():
            if path.startswith(f"{FRAGMENT_DIRECTORY.as_posix()}/"):
                if status != "A":
                    raise ValueError(f"PRs may only add fragments: {path}")
                tree = git(repo, "ls-tree", head_sha, "--", path).decode()
                mode = tree.split()[0]
                if mode not in ("100644", "100755"):
                    raise ValueError(f"Not a regular fragment file: {path}")
                fragment_body(Path(path).name,
                              git(repo, "show", f"{head_sha}:{path}").decode())
                if Path(path).parent != FRAGMENT_DIRECTORY:
                    raise ValueError(
                        f"Fragments must be directly in {FRAGMENT_DIRECTORY}"
                    )
        if carried:
            return ("PASS: no direct dated-note changes; "
                    f"{len(carried)} carried by merge")
        return "PASS: no direct dated-note changes"

    if ancestor != base_sha:
        raise ValueError("Assembly PR must be rebased onto the current target")
    version = branch.removeprefix(ASSEMBLY_PREFIX)
    validate_version(version)
    note = (NOTE_DIRECTORY / f"release-{version}.md").as_posix()
    if dated != {note: "A"}:
        raise ValueError("Assembly must add exactly its named candidate; "
                         "existing dated notes are immutable")
    paths = git(repo, "ls-tree", "-r", "--name-only", "-z", ancestor, "--",
                FRAGMENT_DIRECTORY.as_posix()).decode().split("\x00")
    fragments = {}
    expected = {note: "A"}
    for path in filter(None, paths):
        if Path(path).parent != FRAGMENT_DIRECTORY:
            raise ValueError(f"Nested fragment is invalid: {path}")
        mode = git(repo, "ls-tree", ancestor, "--", path).decode().split()[0]
        if mode != "100644" and mode != "100755":
            raise ValueError(f"Fragment must be a regular file: {path}")
        content = git(repo, "show", f"{ancestor}:{path}").decode()
        fragments[Path(path).name] = content
        expected[path] = "D"
    if changes != expected:
        raise ValueError(
            "Assembly PR must only add its candidate and consume all "
            "base fragments; rebase and reassemble if the base changed"
        )
    mode = git(repo, "ls-tree", head_sha, "--", note).decode().split()[0]
    # Git's regular-file modes are storage protocol invariants, not settings.
    if mode not in ("100644", "100755"):
        raise ValueError(f"Not a regular candidate file: {note}")
    actual = git(repo, "show", f"{head_sha}:{note}").decode()
    if actual != render_release(version, fragments):
        raise ValueError("Dated note differs from deterministic assembly")
    return f"PASS: assembled {len(fragments)} fragments into {note}"
