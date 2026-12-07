#!/usr/bin/env python3
"""Deletes superseded GitHub Actions cache entries on one ref (#6699).

A main-cache run saves a new entry whose key ends in a run-specific suffix, and a
restore uses only the newest entry that matches the restore prefix. Older entries
with the same prefix are never restored again but still count toward the
repository cache limit. For each given prefix this keeps the newest entry on the
ref and deletes the rest. Entries on other refs or under other prefixes are not
touched.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys


def select_superseded(caches: list[dict], ref: str, prefixes: list[str]) -> tuple[list[dict], list[dict]]:
    """Returns (kept, superseded) entries; one kept entry per prefix that has any."""
    for prefix in prefixes:
        for other in prefixes:
            if prefix != other and other.startswith(prefix):
                raise ValueError(f"prefix {prefix!r} also matches prefix {other!r}")
    kept: list[dict] = []
    superseded: list[dict] = []
    for prefix in prefixes:
        matching = sorted(
            (cache for cache in caches if cache["ref"] == ref and cache["key"].startswith(prefix)),
            key=lambda cache: (cache["created_at"], cache["id"]),
            reverse=True,
        )
        kept.extend(matching[:1])
        superseded.extend(matching[1:])
    return kept, superseded


def gh_api(*args: str) -> str:
    return subprocess.run(["gh", "api", *args], check=True, capture_output=True, text=True).stdout


def list_caches(repo: str, ref: str) -> list[dict]:
    lines = gh_api("--paginate", f"repos/{repo}/actions/caches?per_page=100&ref={ref}",
                   "--jq", ".actions_caches[]")
    return [json.loads(line) for line in lines.splitlines() if line.strip()]


def describe(action: str, cache: dict) -> str:
    return (f"{action} id={cache['id']} created={cache['created_at']} "
            f"size_mib={cache['size_in_bytes'] // 1048576} key={cache['key']}")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True)
    parser.add_argument("--ref", required=True)
    parser.add_argument("--prefix", action="append", required=True)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    kept, superseded = select_superseded(list_caches(args.repo, args.ref), args.ref, args.prefix)
    for cache in kept:
        print(describe("keep", cache))
    for cache in superseded:
        print(describe("would-delete" if args.dry_run else "delete", cache))
        if not args.dry_run:
            gh_api("-X", "DELETE", f"repos/{args.repo}/actions/caches/{cache['id']}")
    freed = sum(cache["size_in_bytes"] for cache in superseded)
    print(f"{'would free' if args.dry_run else 'freed'} {freed // 1048576} MiB in {len(superseded)} entries")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
