#!/usr/bin/env python3
from __future__ import annotations

import importlib.util
import re
import tempfile
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location("dotnet_test_parts", Path(__file__).with_name("dotnet-test-parts.py"))
parts = importlib.util.module_from_spec(spec)
spec.loader.exec_module(parts)


def selects(expression: str, name: str) -> bool:
    """Evaluates the part of the vstest filter syntax that make_filters uses."""
    python = expression.replace("(base)", "True").replace("&", " and ").replace("|", " or ")
    operators = {"~": "{0!r} in name", "=": "{0!r} == name", "!=": "{0!r} != name"}
    python = re.sub(r"FullyQualifiedName(~|!?=)([\w.+]+)", lambda m: operators[m[1]].format(m[2]), python)
    return eval(python, {"__builtins__": {}}, {"name": name})


class DotnetTestPartsTests(unittest.TestCase):
    def test_every_test_is_selected_once_and_timed_tests_only_alone(self):
        timed = sorted(parts.ALONE)
        listed = [f"A.Class{index}.Test" for index in range(40)] + ["A.Class1.Theory(x: 1)", "A.Class1+Nested.Test", *timed]
        filters = parts.make_filters(listed, 3, "base")
        self.assertEqual({"1", "2", "3", "alone"}, filters.keys())
        for name in map(parts.method, listed):
            self.assertEqual(1, sum(selects(f, name) for f in filters.values()), name)
            self.assertEqual(name in timed, selects(filters["alone"], name), name)
        with self.assertRaisesRegex(ValueError, "renamed"):
            parts.make_filters([name for name in listed if name != timed[0]], 3, "base")

    def test_check_accepts_a_complete_run_and_a_theory_with_unserializable_rows(self):
        listed = ["A.T.one", "A.T.two(x: 1)", "A.T.two(x: 2)", "B.U.rows"]
        ran = {"1": listed[:3], "2": ["B.U.rows(a: 1)", "B.U.rows(a: 2)"]}
        self.assertEqual([], parts.check(listed, ran))

    def test_check_reports_missing_doubled_unknown_and_short_tests(self):
        listed = ["A.T.one", "A.T.two(x: 1)", "A.T.two(x: 2)"]
        for ran in ({"1": listed[1:], "2": []}, {"1": listed, "2": listed[:1]},
                    {"1": listed, "2": ["A.T.other"]}, {"1": listed[:2]}, {}):
            self.assertNotEqual([], parts.check(listed, ran))
        self.assertNotEqual([], parts.check([], {"1": []}))

    def test_a_listed_name_that_cannot_be_read_fails(self):
        with tempfile.TemporaryDirectory() as folder:
            listed = Path(folder) / "listed.txt"
            listed.write_text("Available:\n    A.T.one\n    A.T.two(x: 1)\n", encoding="utf-8")
            self.assertEqual(["A.T.one", "A.T.two(x: 1)"], parts.read_listed(Path(folder)))
            listed.write_text("Available:\n    A.T.one\n    custom name\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "custom name"):
                parts.read_listed(Path(folder))


if __name__ == "__main__":
    unittest.main()
