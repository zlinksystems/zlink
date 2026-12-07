"""Checks that cache pruning deletes only superseded entries of the given prefixes (#6699)."""

import importlib.util
import io
import re
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

SCRIPT = Path(__file__).with_name("actions-cache-prune.py")
REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("actions_cache_prune", SCRIPT)
prune = importlib.util.module_from_spec(spec)
spec.loader.exec_module(prune)

MAIN = "refs/heads/main"
SCCACHE = "framework-cpp-sccache-Linux-X64-ubuntu24-gcc-sccache019-v1-"
VCPKG = "framework-cpp-vcpkg-Linux-X64-"


def cache(cache_id, key, created, ref=MAIN, size=1048576):
    return {"id": cache_id, "key": key, "created_at": created, "ref": ref, "size_in_bytes": size}


CACHES = [
    cache(1, SCCACHE + "100-1", "2026-12-07T03:02:00Z"),
    cache(2, SCCACHE + "200-1", "2026-12-07T06:28:00Z"),
    cache(3, SCCACHE + "150-1", "2026-12-07T05:00:00Z"),
    # Same prefix on another ref: never touched.
    cache(4, SCCACHE + "300-1", "2026-12-07T09:00:00Z", ref="refs/pull/6700/merge"),
    # Prefixes that were not asked for: never touched, even when older.
    cache(5, "framework-cpp-sccache-Windows-X64-msvc2022-sccache019-v1-100-1", "2026-12-06T00:00:00Z"),
    cache(6, "framework-java-gradle-Linux-X64-jdk25-aaa-v1", "2026-12-06T00:00:00Z"),
    cache(7, VCPKG + "rev-hash1-v1", "2026-12-07T07:32:00Z"),
    cache(8, VCPKG + "rev-hash2-v1", "2026-12-07T20:29:00Z"),
]


class SelectSupersededTest(unittest.TestCase):
    def test_keeps_newest_per_prefix_and_deletes_only_older_same_prefix_entries_on_the_ref(self):
        kept, superseded = prune.select_superseded(CACHES, MAIN, [SCCACHE, VCPKG])
        self.assertEqual([2, 8], [entry["id"] for entry in kept])
        self.assertEqual([3, 1, 7], [entry["id"] for entry in superseded])

    def test_a_single_entry_is_kept(self):
        kept, superseded = prune.select_superseded(CACHES, MAIN, ["framework-java-gradle-Linux-X64-jdk25-"])
        self.assertEqual([6], [entry["id"] for entry in kept])
        self.assertEqual([], superseded)

    def test_overlapping_prefixes_are_rejected(self):
        with self.assertRaises(ValueError):
            prune.select_superseded(CACHES, MAIN, ["framework-cpp-", SCCACHE])


class MainTest(unittest.TestCase):
    def run_main(self, *extra):
        calls = []
        with patch.object(prune, "list_caches", return_value=CACHES), \
                patch.object(prune, "gh_api", side_effect=lambda *args: calls.append(args) or ""), \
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

    def test_deletes_exactly_the_superseded_ids(self):
        code, calls, _ = self.run_main()
        self.assertEqual(0, code)
        self.assertEqual([("-X", "DELETE", "repos/o/r/actions/caches/3"),
                          ("-X", "DELETE", "repos/o/r/actions/caches/1")], calls)


class WorkflowPrefixTest(unittest.TestCase):
    def test_every_pruned_prefix_is_a_restore_prefix_of_the_saving_workflow(self):
        # A prefix that drifted from restore-keys would delete nothing or the wrong family.
        pairs = {
            "framework-cpp-main-cache.yml": "framework-cpp.yml",
            "framework-java-main-cache.yml": "framework-java.yml",
        }
        workflows = REPO / ".github" / "workflows"
        for main_cache, saver in pairs.items():
            pruned = re.findall(r"--prefix (\S+)", (workflows / main_cache).read_text(encoding="utf-8"))
            self.assertTrue(pruned, main_cache)
            restore = set()
            for line in re.findall(r"restore-keys: (.+?)\s*$", (workflows / saver).read_text(encoding="utf-8"), re.M):
                for os_name in ("Linux", "Windows"):
                    restore.add(line.replace("${{ runner.os }}", os_name).replace("${{ runner.arch }}", "X64"))
            for prefix in pruned:
                with self.subTest(workflow=main_cache, prefix=prefix):
                    self.assertIn(prefix, restore)


if __name__ == "__main__":
    unittest.main()
