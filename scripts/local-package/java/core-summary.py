#!/usr/bin/env python3
"""Prints ZLINK_CORE_PACKAGE_SUMMARY for bindings/java/build.gradle: what identifies each Core package.

Usage: core-summary.py <prefix>[:<prefix>...]
"""

import hashlib
import json
import sys
from pathlib import Path


def summary(prefix):
    manifest = (prefix / "share/zlink/core-package-provenance.json").read_bytes()
    metadata = json.loads(manifest)
    return {
        "version": metadata["version"],
        "prefix": str(prefix),
        "provenanceSha256": hashlib.sha256(manifest).hexdigest(),
        "runtime": metadata["runtime"],
    }


if len(sys.argv) != 2:
    sys.exit(__doc__)
print(json.dumps([summary(Path(prefix).resolve(strict=True)) for prefix in sys.argv[1].split(":")],
                 separators=(",", ":")))
