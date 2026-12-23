#!/usr/bin/env python3
"""Deletes superseded GitHub Actions cache entries on one ref (#6699).

A saving run stores a new entry whose key ends in a run-specific suffix, and a
restore uses only the newest entry whose key matches the restore prefix and whose
cache version (a hash of the cached paths and compression) matches. Older entries
of the same prefix and version are never restored again but still count toward
the repository cache limit. For each given prefix this keeps the newest entry of
each version on the ref and deletes the rest. Entries on other refs or under
other prefixes are not touched.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys


def select_superseded(caches: list[dict], ref: str, prefixes: list[str]) -> tuple[list[dict], list[dict]]:
    """Returns (kept, superseded) entries; one kept entry per (prefix, version) that has any."""
    if len(set(prefixes)) != len(prefixes):
        raise ValueError("a prefix is given twice")
    for prefix in prefixes:
        for other in prefixes:
            if prefix != other and other.startswith(prefix):
                raise ValueError(f"prefix {prefix!r} also matches prefix {other!r}")
    kept: list[dict] = []
    superseded: list[dict] = []
    for prefix in prefixes:
        groups: dict[str, list[dict]] = {}
        for cache in caches:
            if cache["ref"] == ref and cache["key"].startswith(prefix):
                groups.setdefault(cache["version"], []).append(cache)
        for version in sorted(groups):
            newest_first = sorted(groups[version], key=lambda cache: (cache["created_at"], cache["id"]),
                                  reverse=True)
            kept.extend(newest_first[:1])
            superseded.extend(newest_first[1:])
    return kept, superseded


def gh_api(*args: str) -> subprocess.CompletedProcess:
    # stderr is left on the job log so a 403 or 404 shows its cause.
    return subprocess.run(["gh", "api", *args], check=False, stdout=subprocess.PIPE, text=True)


def list_caches(repo: str, ref: str) -> list[dict]:
    result = gh_api("--paginate", f"repos/{repo}/actions/caches?per_page=100&ref={ref}",
                    "--jq", ".actions_caches[]")
    result.check_returncode()
    caches = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    # An entry saved while the pages are read can move another one onto the next page as well. A
    # repeated newest entry would be both kept and deleted.
    return list({cache["id"]: cache for cache in caches}.values())


def describe(action: str, cache: dict) -> str:
    return (f"{action} id={cache['id']} created={cache['created_at']} version={cache['version'][:12]} "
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
    rejected = []
    for cache in superseded:
        print(describe("would-delete" if args.dry_run else "delete", cache))
        if not args.dry_run and gh_api("-X", "DELETE", f"repos/{args.repo}/actions/caches/{cache['id']}").returncode:
            rejected.append(cache["id"])
    # A concurrent prune or GitHub's own eviction may already have removed a rejected entry.
    remaining = {cache["id"] for cache in list_caches(args.repo, args.ref)} if rejected else set()
    failed = [cache_id for cache_id in rejected if cache_id in remaining]
    freed = sum(cache["size_in_bytes"] for cache in superseded if cache["id"] not in failed)
    print(f"{'would free' if args.dry_run else 'freed'} {freed // 1048576} MiB"
          + (f"; still present after DELETE: {failed}" if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
