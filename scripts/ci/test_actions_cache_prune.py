"""Checks that cache pruning deletes only superseded entries of the given prefixes (#6699)."""

import importlib.util
import io
import re
import subprocess
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

SCRIPT = Path(__file__).with_name("actions-cache-prune.py")
REPO = Path(__file__).resolve().parents[2]
WORKFLOWS = REPO / ".github" / "workflows"
spec = importlib.util.spec_from_file_location("actions_cache_prune", SCRIPT)
prune = importlib.util.module_from_spec(spec)
spec.loader.exec_module(prune)

MAIN = "refs/heads/main"
SCCACHE = "framework-cpp-sccache-Linux-X64-ubuntu24-gcc-sccache019-v1-"
VCPKG = "framework-cpp-vcpkg-Linux-X64-"
HOSTED = "a" * 64
SELF_HOSTED = "b" * 64


def cache(cache_id, key, created, ref=MAIN, version=HOSTED, size=1048576):
    return {"id": cache_id, "key": key, "created_at": created, "ref": ref, "version": version,
            "size_in_bytes": size}


CACHES = [
    cache(1, SCCACHE + "100-1", "2026-12-07T03:02:00.000000Z"),
    cache(2, SCCACHE + "200-1", "2026-12-07T06:28:00.000000Z"),
    cache(3, SCCACHE + "150-1", "2026-12-07T05:00:00.000000Z"),
    # Same prefix, other cache version (other runner paths): its newest entry is kept.
    cache(9, SCCACHE + "120-1", "2026-12-07T04:00:00.000000Z", version=SELF_HOSTED),
    # Same prefix on another ref: never touched.
    cache(4, SCCACHE + "300-1", "2026-12-07T09:00:00.000000Z", ref="refs/pull/6700/merge"),
    # Prefixes that were not asked for: never touched, even when older.
    cache(5, "framework-cpp-sccache-Windows-X64-msvc2022-sccache019-v1-100-1", "2026-12-06T00:00:00.000000Z"),
    cache(6, "framework-java-gradle-Linux-X64-jdk25-aaa-v1", "2026-12-06T00:00:00.000000Z"),
    cache(10, "framework-cpp-sanitizer-vcpkg-Linux-X64-rev-hash0-v5", "2026-12-01T00:00:00.000000Z"),
    cache(7, VCPKG + "rev-hash1-v5", "2026-12-07T07:32:00.000000Z"),
    cache(8, VCPKG + "rev-hash2-v5", "2026-12-07T20:29:00.000000Z"),
]


class SelectSupersededTest(unittest.TestCase):
    def test_keeps_newest_per_prefix_and_version_and_deletes_only_older_same_ones_on_the_ref(self):
        kept, superseded = prune.select_superseded(CACHES, MAIN, [SCCACHE, VCPKG])
        self.assertEqual([2, 9, 8], [entry["id"] for entry in kept])
        self.assertEqual([3, 1, 7], [entry["id"] for entry in superseded])

    def test_a_single_entry_is_kept(self):
        kept, superseded = prune.select_superseded(CACHES, MAIN, ["framework-java-gradle-Linux-X64-jdk25-"])
        self.assertEqual([6], [entry["id"] for entry in kept])
        self.assertEqual([], superseded)

    def test_overlapping_or_repeated_prefixes_are_rejected(self):
        for prefixes in (["framework-cpp-", SCCACHE], [SCCACHE, SCCACHE]):
            with self.subTest(prefixes=prefixes), self.assertRaises(ValueError):
                prune.select_superseded(CACHES, MAIN, prefixes)


def completed(returncode=0, stdout=""):
    return subprocess.CompletedProcess(args=[], returncode=returncode, stdout=stdout)


class MainTest(unittest.TestCase):
    def run_main(self, *extra, delete_codes=None, listings=None):
        calls = []
        listings = list(listings or [CACHES])

        def fake_gh(*args):
            calls.append(args)
            return completed((delete_codes or {}).get(args[-1], 0))

        with patch.object(prune, "list_caches", side_effect=lambda *_: listings.pop(0)), \
                patch.object(prune, "gh_api", side_effect=fake_gh), \
                redirect_stdout(io.StringIO()) as output:
            code = prune.main(["--repo", "o/r", "--ref", MAIN, "--prefix", SCCACHE, *extra])
        return code, calls, output.getvalue()

    def test_dry_run_deletes_nothing(self):
        code, calls, output = self.run_main("--dry-run")
        self.assertEqual(0, code)
        self.assertEqual([], calls)
        self.assertIn("would-delete id=3", output)
        self.assertIn("would-delete id=1", output)
        self.assertIn("keep id=2", output)
        self.assertIn("keep id=9", output)

    def test_deletes_exactly_the_superseded_ids(self):
        code, calls, _ = self.run_main()
        self.assertEqual(0, code)
        self.assertEqual([("-X", "DELETE", "repos/o/r/actions/caches/3"),
                          ("-X", "DELETE", "repos/o/r/actions/caches/1")], calls)

    def test_an_entry_already_gone_is_not_a_failure(self):
        after = [entry for entry in CACHES if entry["id"] not in (1, 3)]
        code, _, output = self.run_main(delete_codes={"repos/o/r/actions/caches/3": 1}, listings=[CACHES, after])
        self.assertEqual(0, code, output)

    def test_an_entry_still_present_after_a_rejected_delete_fails_the_job(self):
        after = [entry for entry in CACHES if entry["id"] != 1]
        code, _, output = self.run_main(delete_codes={"repos/o/r/actions/caches/3": 1}, listings=[CACHES, after])
        self.assertEqual(1, code)
        self.assertIn("still present after DELETE: [3]", output)


class WorkflowTest(unittest.TestCase):
    PRUNE = WORKFLOWS / "actions-cache-prune.yml"

    def test_every_pruned_prefix_is_a_restore_prefix_of_a_saving_workflow(self):
        # A prefix that drifted from restore-keys would delete nothing or the wrong family.
        pruned = re.findall(r"--prefix (\S+)", self.PRUNE.read_text(encoding="utf-8"))
        self.assertTrue(pruned)
        restore = set()
        for saver in ("framework-cpp.yml", "framework-java.yml"):
            text = (WORKFLOWS / saver).read_text(encoding="utf-8")
            for line in re.findall(r"restore-keys: (.+?)\s*$", text, re.M):
                for os_name in ("Linux", "Windows"):
                    restore.add(line.replace("${{ runner.os }}", os_name).replace("${{ runner.arch }}", "X64"))
        for prefix in pruned:
            with self.subTest(prefix=prefix):
                self.assertIn(prefix, restore)

    def test_every_triggering_workflow_name_exists(self):
        text = self.PRUNE.read_text(encoding="utf-8")
        listed = re.search(r"workflows:\n((?:\s+- .+\n)+)", text).group(1)
        # Names are filter patterns: quoted, with "+" escaped.
        names = {name.strip().strip("'").replace(r"\+", "+") for name in re.findall(r"- (.+)", listed)}
        existing = {match.group(1).strip()
                    for path in WORKFLOWS.glob("*.yml")
                    if (match := re.search(r"^name: (.+)$", path.read_text(encoding="utf-8"), re.M))}
        self.assertEqual(6, len(names))
        self.assertLessEqual(names, existing)


if __name__ == "__main__":
    unittest.main()
