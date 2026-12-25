"""Checks where the published Java binding is fetched from and that every file is verified (#1285)."""

import hashlib
import json
import os
import re
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("java-published-binding.sh")
CATALOG = SCRIPT.parents[2] / "framework/languages/java/gradle/libs.versions.toml"
VERSION = re.search(r'^zlinkBindings = "(.*)"$', CATALOG.read_text(encoding="utf-8"), re.M)[1]
CENTRAL = f"https://repo1.maven.org/maven2/systems/zlink/zlink/{VERSION}/"
MIRROR = f"https://maven-central.storage-download.googleapis.com/maven2/systems/zlink/zlink/{VERSION}/"
RELEASE = f"https://github.com/zlinksystems/zlink/releases/download/java/v{VERSION}/"

POM = f"zlink-{VERSION}.pom"
API = f"repos/zlinksystems/zlink/releases/tags/java/v{VERSION}"

JARS = {f"zlink-{VERSION}.jar": b"classes", f"zlink-{VERSION}-sources.jar": b"sources"}
MODULE = {"variants": [{"files": [{"url": name, "sha256": hashlib.sha256(data).hexdigest()}]}
                       for name, data in JARS.items()]}
FILES = {f"zlink-{VERSION}.pom": b"<project/>",
         f"zlink-{VERSION}.module": json.dumps(MODULE).encode(), **JARS}

CURL = """#!/usr/bin/env python3
import json, os, sys
site = json.load(open(os.environ["SITE"]))
url, out = sys.argv[-1], sys.argv[sys.argv.index("-o") + 1] if "-o" in sys.argv else None
open(os.environ["LOG"], "a").write(url + "\\n")
if url not in site:
    sys.exit("curl: (22) The requested URL returned error: 429")
data = bytes.fromhex(site[url])
open(out, "wb").write(data) if out else sys.stdout.buffer.write(data)
"""
GH = """#!/usr/bin/env python3
import json, os, re, sys
open(os.environ["LOG"], "a").write(sys.argv[2] + "\\n")
digests = json.load(open(os.environ["DIGESTS"]))
print(digests.get(re.search(r'name == "([^"]+)"', sys.argv[-1])[1], ""))
"""
SLEEP = """#!/bin/sh
echo sleep >>"$LOG"
"""


def maven(base):
    site = {}
    for name, data in FILES.items():
        site[base + name] = data
        site[base + name + ".sha1"] = hashlib.sha1(data).hexdigest().encode()
    return site


def asset(name):
    return name.replace("zlink-", "zlink-java-", 1)


class JavaPublishedBindingTest(unittest.TestCase):
    def run_script(self, site, digests=None):
        work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (work / "bin").mkdir()
        for name, text in (("curl", CURL), ("gh", GH), ("sleep", SLEEP)):
            command = work / "bin" / name
            command.write_text(text, encoding="utf-8")
            command.chmod(command.stat().st_mode | stat.S_IXUSR)
        (work / "site").write_text(json.dumps({url: data.hex() for url, data in site.items()}))
        (work / "digests").write_text(json.dumps(digests or {}))
        (work / "log").touch()
        env = {**os.environ, "PATH": f"{work / 'bin'}{os.pathsep}{os.environ['PATH']}",
               "SITE": str(work / "site"), "DIGESTS": str(work / "digests"),
               "LOG": str(work / "log"), "GITHUB_REPOSITORY": "zlinksystems/zlink"}
        result = subprocess.run(["bash", str(SCRIPT), str(work / "maven")], env=env,
                                capture_output=True, text=True)
        target = work / "maven/systems/zlink/zlink" / VERSION
        files = {path.name: path.read_bytes() for path in target.iterdir()} if target.is_dir() else {}
        return result, files, (work / "log").read_text().split()

    def release(self):
        return ({RELEASE + asset(name): data for name, data in FILES.items()},
                {asset(name): "sha256:" + hashlib.sha256(data).hexdigest()
                 for name, data in FILES.items()})

    def test_central_is_enough(self):
        result, files, log = self.run_script(maven(CENTRAL))
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(FILES, files)
        self.assertTrue(all(url.startswith(CENTRAL) for url in log), log)

    def test_a_file_without_a_plain_sha1_is_refused(self):
        site = maven(CENTRAL)
        site[CENTRAL + POM + ".sha1"] = hashlib.sha1(b"").hexdigest().encode() + b"  /dev/null\nother"
        result, files, _ = self.run_script(site)
        self.assertNotEqual(0, result.returncode)
        self.assertIn(f"{POM} does not match its published SHA-1", result.stderr)
        self.assertEqual({}, files)

    def test_the_mirror_follows_central(self):
        result, files, log = self.run_script(maven(MIRROR))
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(FILES, files)
        self.assertEqual([CENTRAL + POM, MIRROR + POM], log[:2])
        self.assertNotIn("sleep", log)

    def test_the_release_follows_the_mirror_without_waiting(self):
        site, digests = self.release()
        result, files, log = self.run_script(site, digests)
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(FILES, files)
        self.assertEqual([CENTRAL + POM, MIRROR + POM, API, RELEASE + asset(POM)], log[:4])
        self.assertNotIn("sleep", log)

    def test_a_release_file_with_another_digest_is_refused(self):
        site, digests = self.release()
        site[RELEASE + asset(f"zlink-{VERSION}.pom")] = b"other"
        result, files, _ = self.run_script(site, digests)
        self.assertNotEqual(0, result.returncode)
        self.assertIn("does not match the SHA-256 of release", result.stderr)
        self.assertEqual({}, files)

    def test_a_jar_that_differs_from_the_module_metadata_is_refused(self):
        site, digests = self.release()
        name = asset(f"zlink-{VERSION}.jar")
        site[RELEASE + name] = b"other"
        digests[name] = "sha256:" + hashlib.sha256(b"other").hexdigest()
        result, files, _ = self.run_script(site, digests)
        self.assertNotEqual(0, result.returncode)
        self.assertIn(f"in zlink-{VERSION}.module", result.stderr)
        self.assertEqual({}, files)

    def test_a_missing_binding_ends_with_an_error(self):
        result, files, log = self.run_script({})
        self.assertNotEqual(0, result.returncode)
        self.assertIn(f"::error::zlink-{VERSION}.pom is not available from Maven Central, its mirror"
                      f" or GitHub release java/v{VERSION} after 10 attempts", result.stderr)
        self.assertEqual({}, files)
        self.assertEqual(9, log.count("sleep"))


if __name__ == "__main__":
    unittest.main()
