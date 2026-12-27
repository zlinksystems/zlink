#!/usr/bin/env python3
"""The samples and the templates take the Location server version from framework/location-server/VERSION."""
import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

SCRIPT = Path(__file__).resolve().parents[1] / "sync-version.py"
spec = importlib.util.spec_from_file_location("sync_version", SCRIPT)
sync_version = importlib.util.module_from_spec(spec)
# dataclasses resolves annotations through sys.modules.
sys.modules[spec.name] = sync_version
spec.loader.exec_module(sync_version)

IMAGE = "framework/languages/java/location-server-image.txt"
SERVER_IMAGE = "framework/languages/engines/Server/location-server-image.txt"
TEMPLATES = "framework/languages/java/templates/TEMPLATE_VERSIONS"
OTHER_TEMPLATES = "framework/languages/cpp/templates/TEMPLATE_VERSIONS"


class LocationServerVersionTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.write("framework/location-server/VERSION", "ZLINK_LOCATION_SERVER_VERSION=1.2.3\n")
        self.write(IMAGE, "ghcr.io/zlinksystems/zlink-location:1.2.3\n")
        self.write(SERVER_IMAGE, "ghcr.io/zlinksystems/zlink-location:1.2.3\n")
        self.write(TEMPLATES, "ZLINK_TEMPLATE_FRAMEWORK_VERSION=1.0.0\nZLINK_TEMPLATE_LOCATION_SERVER_VERSION=1.2.3\n")
        self.write(OTHER_TEMPLATES, "ZLINK_TEMPLATE_FRAMEWORK_VERSION=1.0.0\n")
        patch = mock.patch.object(sync_version, "REPO_ROOT", self.root)
        patch.start()
        self.addCleanup(patch.stop)

    def write(self, relative, text):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8", newline="\n")

    def changed(self, write=False):
        sync = sync_version.Synchronizer(write)
        sync_version.synchronize_location_server(sync, sync_version.location_server_version())
        return [path.relative_to(self.root).as_posix() for path in sync.changed]

    def test_equal_versions_pass(self):
        self.assertEqual([], self.changed())

    def test_a_sample_or_template_with_another_version_is_reported_and_rewritten(self):
        for relative in (IMAGE, SERVER_IMAGE, TEMPLATES):
            with self.subTest(relative):
                path = self.root / relative
                expected = path.read_text(encoding="utf-8")
                self.write(relative, expected.replace("1.2.3", "1.2.4"))
                self.assertEqual([relative], self.changed())
                self.assertEqual([relative], self.changed(write=True))
                self.assertEqual(expected, path.read_text(encoding="utf-8"))

    def test_a_template_value_that_is_no_version_is_rewritten(self):
        expected = (self.root / TEMPLATES).read_text(encoding="utf-8")
        for value in ("dev", '"1.2.3"', ""):
            with self.subTest(value):
                self.write(TEMPLATES, expected.replace("SERVER_VERSION=1.2.3", "SERVER_VERSION=" + value))
                self.assertEqual([TEMPLATES], self.changed(write=True))
                self.assertEqual(expected, (self.root / TEMPLATES).read_text(encoding="utf-8"))

    def test_another_image_name_is_refused(self):
        for relative in (IMAGE, SERVER_IMAGE):
            with self.subTest(relative):
                self.write(IMAGE, "ghcr.io/zlinksystems/zlink-location:1.2.3\n")
                self.write(SERVER_IMAGE, "ghcr.io/zlinksystems/zlink-location:1.2.3\n")
                self.write(relative, "ghcr.io/example/location:1.2.3\n")
                with self.assertRaises(sync_version.SyncError):
                    self.changed()


if __name__ == "__main__":
    unittest.main()
