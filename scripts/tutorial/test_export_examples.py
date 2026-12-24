"""Tests of where export_examples.py finds the published C++ recipes."""

import contextlib
import io
import pathlib
import tarfile
import tempfile
import unittest
import urllib.error
from unittest import mock

import export_examples

OWN, SHARED = "framework-cpp/v1.2.3", "framework/v1.2.3"


def recipes(tag):
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode="w:gz") as archive:
        member = tarfile.TarInfo("./vcpkg/zlink-framework/portfile.cmake")
        member.size = len(tag)
        archive.addfile(member, io.BytesIO(tag.encode()))
    return data.getvalue()


class PublishedRecipesTests(unittest.TestCase):
    def exported(self, ref, releases):
        """The tag whose recipes are in the tree exported at ref, None for a tree without recipes."""
        files = {f"https://github.com/zlinksystems/zlink/releases/download/{tag}/"
                 "zlink-framework-cpp-1.2.3-recipes.tar.gz": recipes(tag) for tag in releases}

        def urlopen(url, timeout):
            if url not in files:
                raise urllib.error.HTTPError(url, 404, "Not Found", None, None)
            return io.BytesIO(files[url])

        with tempfile.TemporaryDirectory() as root, \
                mock.patch.object(export_examples, "run", return_value=b"ZLINK_FRAMEWORK_VERSION=1.2.3\n"), \
                mock.patch.object(export_examples.urllib.request, "urlopen", urlopen), \
                contextlib.redirect_stdout(io.StringIO()):
            export_examples.export_cpp_recipes(ref, pathlib.Path(root), None)
            port = pathlib.Path(root, "packages/vcpkg/zlink-framework/portfile.cmake")
            return port.read_text(encoding="utf-8") if port.exists() else None

    def test_a_tag_takes_the_recipes_of_its_own_release(self):
        for tag, other in ((OWN, SHARED), (SHARED, OWN)):
            with self.subTest(tag=tag):
                self.assertEqual(self.exported(tag, [OWN, SHARED]), tag)
                self.assertIsNone(self.exported(tag, [other]))

    def test_main_takes_the_recipes_of_the_release_that_exists(self):
        for tag in (OWN, SHARED):
            with self.subTest(tag=tag):
                self.assertEqual(self.exported("main", [tag]), tag)
        self.assertIsNone(self.exported("main", []))


if __name__ == "__main__":
    unittest.main()
