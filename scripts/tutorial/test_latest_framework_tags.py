import importlib.util
import pathlib
import unittest


MODULE_PATH = pathlib.Path(__file__).with_name("latest_framework_tags.py")
SPEC = importlib.util.spec_from_file_location("latest_framework_tags", MODULE_PATH)
module = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(module)


class LatestFrameworkTagsTests(unittest.TestCase):
    def test_semver_is_numeric_and_input_order_independent(self):
        tags = ["framework-cpp/v0.34.2", "framework-cpp/v0.34.10"]
        expected = {"cpp": "framework-cpp/v0.34.10"}
        self.assertEqual(module.latest_framework_tags(tags), expected)
        self.assertEqual(module.latest_framework_tags(reversed(tags)), expected)

    def test_exact_prefix_excludes_javascript_and_prereleases(self):
        tags = ["framework-java/v1.0.0-rc.1", "framework-javascript/v99.0.0",
                "framework-java/v0.9.0"]
        self.assertEqual(module.latest_framework_tags(tags), {"java": "framework-java/v0.9.0", "kotlin": "framework-java/v0.9.0"})

    def test_missing_languages_are_omitted_and_kotlin_uses_java(self):
        self.assertEqual(module.latest_framework_tags(["framework-java/v0.34.1"]),
                         {"java": "framework-java/v0.34.1", "kotlin": "framework-java/v0.34.1"})


if __name__ == "__main__":
    unittest.main()
