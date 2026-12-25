#!/usr/bin/env python3
"""Cover release-owned Unity and Node lock version checks offline."""
import importlib.util
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch


SOURCE = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location(
    "sync_version_release_precheck", SOURCE / "scripts/local-package/sync-version.py"
)
sync_version = importlib.util.module_from_spec(spec)
import sys
sys.modules[spec.name] = sync_version
spec.loader.exec_module(sync_version)


class ReleasePrecheckTests(unittest.TestCase):
    def test_unity_webgl_bundle_check_rejects_stale_version(self):
        node = shutil.which("node")
        if node is None:
            self.skipTest("node is unavailable")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            scripts = root / "framework/languages/node/scripts"
            scripts.mkdir(parents=True)
            shutil.copy2(
                SOURCE / "framework/languages/node/scripts/sync-unity-webgl-package.mjs",
                scripts / "sync-unity-webgl-package.mjs",
            )
            bundle = root / "framework/languages/node/packages/stream-connector/dist/browser/index.global.js"
            bundle.parent.mkdir(parents=True)
            bundle.write_text("var ZlinkStreamConnectorBundle = {};\n")
            package = root / "framework/languages/unity/com.zlink.stream-connector.webgl"
            package.mkdir(parents=True)
            (package / "package.json").write_text('{"version":"0.35.1"}\n')
            (package / "package.json.meta").touch()
            webgl = package / "Plugins/WebGL"
            webgl.mkdir(parents=True)
            (package / "Plugins.meta").touch()
            (package / "Plugins/WebGL.meta").touch()
            target = webgl / "zlink-stream-connector.jspre"
            (webgl / "zlink-stream-connector.jspre.meta").touch()
            command = [node, str(scripts / "sync-unity-webgl-package.mjs")]
            subprocess.run(command, check=True, capture_output=True, text=True)
            current = target.read_text()
            target.write_text(current.replace("Package version: 0.35.1", "Package version: 0.34.0"))
            stale = subprocess.run(command + ["--check"], capture_output=True, text=True)
            self.assertNotEqual(stale.returncode, 0)
            self.assertIn("is stale", stale.stderr)
            target.write_text(current)
            matching = subprocess.run(command + ["--check"], capture_output=True, text=True)
            self.assertEqual(matching.returncode, 0, matching.stderr)

    def test_unity_upm_version_is_managed_and_detects_mismatch(self):
        field = next(
            item for item in sync_version.FRAMEWORK_SCALAR_FIELDS
            if item.owner == "dotnet" and "network-sync/connector/unity" in item.relative
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            package = root / field.relative
            package.parent.mkdir(parents=True)
            package.write_text('{"name":"com.zlink.network-sync","version":"0.35.0"}\n')
            server_version = root / "framework/location-server/VERSION"
            server_version.parent.mkdir(parents=True)
            server_version.write_text("ZLINK_LOCATION_SERVER_VERSION=0.35.1\n")
            with patch.object(sync_version, "REPO_ROOT", root):
                check = sync_version.Synchronizer(write=False)
                check.regex(field.relative, field.pattern, lambda m: sync_version.replace_version_group(m, "0.35.1"), 1)
                self.assertEqual(check.changed, [package])
                with patch.object(
                    sync_version, "synchronize",
                    return_value=("0.35.0", {}, {"dotnet": "0.35.1"}, {}, [], [package], []),
                ):
                    with patch.object(sys, "argv", ["sync-version.py", "--check"]):
                        self.assertEqual(sync_version.main(), 1)
                write = sync_version.Synchronizer(write=True)
                write.regex(field.relative, field.pattern, lambda m: sync_version.replace_version_group(m, "0.35.1"), 1)
                self.assertIn('"version":"0.35.1"', package.read_text())

    def test_release_node_lock_roots_match_manifests_and_reject_old_pin(self):
        self.assertEqual(
            sync_version.NODE_REGISTRY_CONSUMER_LOCKS,
            (
                "framework/languages/node/tutorial/StreamClient/package-lock.json",
                "framework/languages/node/quickstart/package-lock.json",
            ),
        )
        consumer_lock = {
            "packages": {
                "": {"dependencies": {"@zlink-systems/framework": "0.34.0"}},
                "node_modules/@zlink-systems/framework": {"version": "0.34.0"},
            }
        }
        updated = json.loads(sync_version.update_node_registry_consumer_lock(json.dumps(consumer_lock), "0.35.1"))
        self.assertEqual(updated["packages"][""]["dependencies"]["@zlink-systems/framework"], "0.35.1")
        self.assertEqual(updated["packages"]["node_modules/@zlink-systems/framework"]["version"], "0.34.0")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(sync_version, "REPO_ROOT", root):
                for relative, _ in sync_version.FRAMEWORK_RELEASE_NODE_LOCKS:
                    package_path = root / relative.removesuffix("package-lock.json") / "package.json"
                    lock_path = root / relative
                    package_path.parent.mkdir(parents=True)
                    manifest = {"dependencies": {"@zlink-systems/framework": "0.35.1"}}
                    package_path.write_text(json.dumps(manifest))
                    lock_path.write_text(json.dumps({"packages": {"": {"dependencies": manifest["dependencies"]}}}))
                sync_version.check_framework_release_node_locks(True)

                stale = root / sync_version.FRAMEWORK_RELEASE_NODE_LOCKS[1][0]
                lock = json.loads(stale.read_text())
                lock["packages"][""]["dependencies"]["@zlink-systems/framework"] = "0.34.0"
                stale.write_text(json.dumps(lock))
                sync_version.check_framework_release_node_locks(False)
                with self.assertRaisesRegex(sync_version.SyncError, "0.35.1.*0.34.0"):
                    sync_version.check_framework_release_node_locks(True)

                def synchronize_with_stale_lock(write, local_packages, check_node_locks):
                    self.assertFalse(write)
                    self.assertFalse(local_packages)
                    sync_version.check_framework_release_node_locks(check_node_locks)
                    return ("0.35.0", {}, {}, {}, [], [], [])

                with patch.object(sync_version, "synchronize", side_effect=synchronize_with_stale_lock):
                    with patch.object(sys, "argv", ["sync-version.py", "--check", "--check-node-locks"]):
                        self.assertEqual(sync_version.main(), 1)

    def test_check_node_locks_is_opt_in(self):
        result = ("0.35.0", {}, {}, {}, [], [], [])
        with patch.object(sync_version, "synchronize", return_value=result) as synchronize:
            with patch.object(sys, "argv", ["sync-version.py", "--check"]):
                self.assertEqual(sync_version.main(), 0)
            synchronize.assert_called_once_with(False, False, False)

        with patch.object(sync_version, "synchronize", return_value=result) as synchronize:
            with patch.object(sys, "argv", ["sync-version.py", "--check", "--check-node-locks"]):
                self.assertEqual(sync_version.main(), 0)
            synchronize.assert_called_once_with(False, False, True)


if __name__ == "__main__":
    unittest.main()
