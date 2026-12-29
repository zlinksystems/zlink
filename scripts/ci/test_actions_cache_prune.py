"""Checks that cache pruning deletes only superseded entries of the given prefixes (#6699)."""

import importlib.util
import io
import json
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
SCCACHE = "framework-cpp-sccache-Linux-X64-ubuntu24-gcc-sccache022-v1-"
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
    cache(5, "framework-cpp-sccache-Windows-X64-msvc2022-sccache022-v1-100-1", "2026-12-06T00:00:00.000000Z"),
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


class ListCachesTest(unittest.TestCase):
    def test_an_entry_repeated_across_pages_is_listed_once(self):
        lines = "\n".join(json.dumps(entry) for entry in (CACHES[1], CACHES[2], CACHES[1]))
        with patch.object(prune, "gh_api", return_value=completed(stdout=lines)):
            self.assertEqual([2, 3], [entry["id"] for entry in prune.list_caches("o/r", MAIN)])


class WorkflowTest(unittest.TestCase):
    def test_each_restore_prefix_is_pruned_by_exactly_one_workflow(self):
        # A prefix that drifted from restore-keys would delete nothing or the wrong family.
        expected = []
        for saver in ("framework-cpp.yml", "framework-java.yml", "pr-verify.yml"):
            text = (WORKFLOWS / saver).read_text(encoding="utf-8")
            for family in set(re.findall(r"restore-keys: (.+?)\s*$", text, re.M)):
                # Cache restore keys use each runner's actual OS and architecture.
                if "gcc" in family:
                    systems, architectures = ("Linux",), ("X64",)
                elif "msvc" in family:
                    systems, architectures = ("Windows",), ("X64",)
                elif "framework-cpp-conan-" in family:
                    systems, architectures = ("macOS",), ("ARM64",)
                else:
                    systems, architectures = ("Linux", "Windows"), ("X64",)
                expected += [
                    family.replace("${{ runner.os }}", system).replace("${{ runner.arch }}", architecture)
                    for system in systems
                    for architecture in architectures
                ]
        pruned = [prefix for pruner in ("framework-cpp.yml", "actions-cache-prune.yml")
                  for prefix in re.findall(r"--prefix (\S+)", (WORKFLOWS / pruner).read_text(encoding="utf-8"))]
        self.assertEqual(sorted(expected), sorted(pruned))

    def test_every_caller_of_the_pruning_workflow_grants_the_permission(self):
        # GitHub refuses to start a caller that grants less than a called job asks for.
        callers = 0
        for path in WORKFLOWS.glob("*.yml"):
            for job in re.split(r"^  (?=\S)", path.read_text(encoding="utf-8"), flags=re.M):
                if "uses: ./.github/workflows/framework-cpp.yml" in job:
                    callers += 1
                    with self.subTest(caller=path.name):
                        self.assertIn("      actions: write\n", job)
        self.assertGreater(callers, 0)


if __name__ == "__main__":
    unittest.main()
