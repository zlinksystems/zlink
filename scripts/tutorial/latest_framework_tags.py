#!/usr/bin/env python3
"""Resolve the highest stable framework tag for each examples language."""
from __future__ import annotations

import json
import re
import sys
from collections.abc import Iterable

from export_examples import LANGUAGES

# Prerelease tags (for example -rc.1) are intentionally excluded.
_TAG = re.compile(r"^framework-(" + "|".join(lang for lang in LANGUAGES if lang != "kotlin")
                  + r")/v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-([0-9A-Za-z.-]+))?$")


def latest_framework_tags(tag_names: Iterable[str]) -> dict[str, str]:
    """Return stable semver maxima; Kotlin examples use the shared Java tree."""
    latest: dict[str, tuple[tuple[int, int, int], str]] = {}
    for tag in tag_names:
        match = _TAG.fullmatch(tag.strip())
        if match is None or match.group(5) is not None:
            continue
        source_lang, major, minor, patch = match.group(1, 2, 3, 4)
        version = (int(major), int(minor), int(patch))
        for lang in ("java", "kotlin") if source_lang == "java" else (source_lang,):
            if lang not in latest or version > latest[lang][0]:
                latest[lang] = (version, tag.strip())
    return {lang: latest[lang][1] for lang in LANGUAGES if lang in latest}


def main() -> int:
    tags = latest_framework_tags(sys.stdin)
    print(json.dumps(tags, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
