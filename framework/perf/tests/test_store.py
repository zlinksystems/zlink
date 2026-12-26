#!/usr/bin/env python3
"""Unit tests for dual-backend perf Store lifecycle (Location Server etcd and Redis)."""
from __future__ import annotations

import contextlib
import errno
import io
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "runner"))

from runner import cell_run, run_exit_code
from store import (
    LOCATION_NAMESPACE,
    RunStore,
    location_image,
    location_namespace,
    store_provider,
)

FAKE_ID_1 = "a" * 64
FAKE_ID_2 = "b" * 64
IMAGE_JSON = json.dumps({"Id": "sha256:img", "RepoDigests": ["ghcr.io/zlinksystems/zlink-location@sha256:digest"]})
REDIS_IMAGE_JSON = json.dumps({"Id": "sha256:redis", "RepoDigests": ["redis@sha256:rdigest"]})
READY_LINE = '{"version":"0.37.0","listen":"0.0.0.0:2379"}'


class StoreBackendSelectionTests(unittest.TestCase):
    def test_provider_mapping_matches_each_language(self):
        for language in ("java", "kotlin", "node"):
            self.assertEqual(store_provider(language), "etcd")
        for language in ("dotnet", "cpp"):
            self.assertEqual(store_provider(language), "redis")
        with self.assertRaises(ValueError):
            store_provider("unknown")

    def test_location_image_reads_repo_pin(self):
        java_image = location_image("java")
        kotlin_image = location_image("kotlin")
        node_image = location_image("node")
        self.assertTrue(java_image.startswith("ghcr.io/zlinksystems/zlink-location:"))
        self.assertEqual(kotlin_image, java_image)
        self.assertEqual(node_image, java_image)
        with self.assertRaises(ValueError):
            location_image("dotnet")

    def test_location_namespace_is_bounded_and_unique(self):
        ns1 = location_namespace("run-1", "111111111111aaaa")
        ns2 = location_namespace("run-1", "222222222222bbbb")
        self.assertRegex(ns1, LOCATION_NAMESPACE)
        self.assertRegex(ns2, LOCATION_NAMESPACE)
        self.assertNotEqual(ns1, ns2)
        long_a = location_namespace("x" * 40 + "-a", "111111111111aaaa")
        long_b = location_namespace("x" * 40 + "-b", "111111111111aaaa")
        self.assertLessEqual(len(long_a), 64)
        self.assertLessEqual(len(long_b), 64)
        self.assertRegex(long_a, LOCATION_NAMESPACE)
        self.assertNotEqual(long_a, long_b)


class LocationServerStoreTests(unittest.TestCase):
    def test_java_kotlin_node_start_location_server_with_http_endpoint_and_namespace(self):
        for language in ("java", "kotlin", "node"):
            with self.subTest(language=language), tempfile.TemporaryDirectory() as folder:
                output = Path(folder)
                cell = output / "cell"
                cell.mkdir()
                commands = []
                copied_config = {}

                def fake_docker(*command, **_kwargs):
                    commands.append(command)
                    if command[:2] == ("image", "inspect"):
                        return IMAGE_JSON
                    if command[0] == "create":
                        return FAKE_ID_1
                    if command[0] == "cp":
                        cfg = Path(command[1])
                        copied_config.update(json.loads(cfg.read_text(encoding="utf-8")))
                        self.assertEqual(cfg.stat().st_mode & 0o777, 0o644)
                        return ""
                    if command[0] == "start":
                        return FAKE_ID_1
                    if command[0] == "port":
                        return "127.0.0.1:42379"
                    if command[0] == "inspect":
                        return "2026-12-26T12:00:00Z" if "StartedAt" in command[2] else "true"
                    if command[0] == "logs":
                        return READY_LINE
                    if command[0] == "rm":
                        return FAKE_ID_1
                    raise AssertionError(f"unexpected docker command: {command}")

                store = RunStore("run-loc", output, language)
                with patch("store.docker", side_effect=fake_docker), \
                        patch("store._tcp_reachable", return_value=True), \
                        patch("store.time.sleep"):
                    info = store.acquire("abcd1234ef567890", cell_dir=cell)
                    cfg = store.config("abcd1234ef567890")
                    self.assertEqual(info["provider"], "etcd")
                    self.assertEqual(info["endpoint"], "http://127.0.0.1:42379")
                    self.assertEqual(info["version"], "0.37.0")
                    self.assertEqual(cfg["provider"], "etcd")
                    self.assertEqual(cfg["endpoint"], "http://127.0.0.1:42379")
                    self.assertEqual(cfg["containerId"], FAKE_ID_1)
                    self.assertEqual(cfg["namespace"], info["namespace"])
                    self.assertEqual(copied_config["namespace"], info["namespace"])
                    self.assertEqual(copied_config["data"], "/data/store")
                    self.assertTrue(copied_config["allowPlaintext"])
                    create_cmd = next(c for c in commands if c[0] == "create")
                    self.assertIn("--name", create_cmd)
                    self.assertIn("--label", create_cmd)
                    self.assertIn("127.0.0.1::2379", create_cmd)
                    self.assertIn(location_image(language), create_cmd)
                    self.assertEqual(store.release_cell("abcd1234ef567890"), [])
                    store.release()

                self.assertEqual(store.removal["removed"], True)
                cell_record = json.loads((cell / "store.json").read_text(encoding="utf-8"))
                self.assertEqual(cell_record["endpoint"], "http://127.0.0.1:42379")
                self.assertTrue(cell_record["removal"]["removed"])
                run_record = json.loads((output / "store.json").read_text(encoding="utf-8"))
                self.assertEqual(run_record["provider"], "etcd")
                self.assertEqual(len(run_record["stores"]), 1)

    def test_location_server_exiting_during_readiness_fails_immediately_with_logs(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            cell = output / "cell"
            cell.mkdir()
            removed = []

            def fake_docker(*command, **_kwargs):
                if command[:2] == ("image", "inspect"):
                    return IMAGE_JSON
                if command[0] == "create":
                    return FAKE_ID_1
                if command[0] in ("cp", "start"):
                    return ""
                if command[0] == "port":
                    return "127.0.0.1:42379"
                if command[0] == "inspect":
                    return "2026-12-26T12:00:00Z" if "StartedAt" in command[2] else "false"
                if command[0] == "logs":
                    return "fatal: corrupt store"
                if command[0] == "rm":
                    removed.append(command[-1])
                    return FAKE_ID_1
                raise AssertionError(f"unexpected docker command: {command}")

            store = RunStore("run-crash", output, "node")
            with patch("store.docker", side_effect=fake_docker), \
                    patch("store.time.sleep") as sleep:
                with self.assertRaisesRegex(RuntimeError, r"exited before becoming ready[\s\S]*fatal: corrupt store"):
                    store.acquire("abcd1234ef567890", cell_dir=cell)
                sleep.assert_not_called()
            self.assertEqual(removed, [FAKE_ID_1])
            self.assertTrue(store.removal["removed"])

    def test_location_server_ready_line_with_stopped_container_fails_immediately(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)

            def fake_docker(*command, **_kwargs):
                if command[:2] == ("image", "inspect"):
                    return IMAGE_JSON
                if command[0] == "create":
                    return FAKE_ID_1
                if command[0] in ("cp", "start", "rm"):
                    return FAKE_ID_1
                if command[0] == "port":
                    return "127.0.0.1:42379"
                if command[0] == "inspect":
                    return "2026-12-26T12:00:00Z" if "StartedAt" in command[2] else "false"
                if command[0] == "logs":
                    return READY_LINE + "\npanic: exited after listen"
                raise AssertionError(f"unexpected docker command: {command}")

            store = RunStore("run-race", output, "java")
            with patch("store.docker", side_effect=fake_docker):
                with self.assertRaisesRegex(RuntimeError, "panic: exited after listen"):
                    store.acquire("abcd1234ef567890")

    def test_multi_cell_location_servers_are_isolated_per_cell(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            cell_a = output / "a"
            cell_b = output / "b"
            cell_a.mkdir()
            cell_b.mkdir()
            created = iter([FAKE_ID_1, FAKE_ID_2])
            ports = iter(["127.0.0.1:42001", "127.0.0.1:42002"])
            removed = []

            def fake_docker(*command, **_kwargs):
                if command[:2] == ("image", "inspect"):
                    return IMAGE_JSON
                if command[0] == "create":
                    return next(created)
                if command[0] in ("cp", "start"):
                    return ""
                if command[0] == "port":
                    return next(ports)
                if command[0] == "inspect":
                    return "2026-12-26T12:00:00Z" if "StartedAt" in command[2] else "true"
                if command[0] == "logs":
                    return READY_LINE
                if command[0] == "rm":
                    removed.append(command[-1])
                    return command[-1]
                raise AssertionError(f"unexpected docker command: {command}")

            store = RunStore("run-multi", output, "node")
            with patch("store.docker", side_effect=fake_docker), \
                    patch("store._tcp_reachable", return_value=True):
                first = store.acquire("111111111111aaaa", cell_dir=cell_a)
                self.assertEqual(store.release_cell("111111111111aaaa"), [])
                self.assertEqual(removed, [FAKE_ID_1])
                second = store.acquire("222222222222bbbb", cell_dir=cell_b)
                self.assertEqual(store.release_cell("222222222222bbbb"), [])
                self.assertEqual(removed, [FAKE_ID_1, FAKE_ID_2])
                store.release()

            self.assertNotEqual(first["containerId"], second["containerId"])
            self.assertNotEqual(first["namespace"], second["namespace"])
            self.assertNotEqual(first["endpoint"], second["endpoint"])
            self.assertTrue(store.removal["removed"])

    def test_lost_create_id_cleans_up_by_pretracked_name(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            seen = []
            tracked_name = None

            def fake_docker(*command, **_kwargs):
                nonlocal tracked_name
                seen.append(command)
                if command[:2] == ("image", "inspect"):
                    return IMAGE_JSON
                if command[0] == "create":
                    tracked_name = command[command.index("--name") + 1]
                    raise RuntimeError("docker create timed out")
                if command[0] == "inspect" and "--type" in command:
                    return json.dumps({"id": FAKE_ID_1, "labels": {"zlink.perf.store": tracked_name}})
                if command[0] == "rm":
                    return FAKE_ID_1
                raise AssertionError(f"unexpected docker command: {command}")

            store = RunStore("run-lost", output, "node")
            with patch("store.docker", side_effect=fake_docker):
                with self.assertRaisesRegex(RuntimeError, "docker create timed out"):
                    store.acquire("abcd1234ef567890")
            inspect_cmd = next(c for c in seen if c[0] == "inspect")
            self.assertEqual(inspect_cmd[-1], tracked_name)
            self.assertIn("Config.Labels", inspect_cmd[inspect_cmd.index("-f") + 1])
            self.assertIn(("rm", "-fv", FAKE_ID_1), seen)
            self.assertTrue(store.removal["removed"])

    def test_lost_create_id_label_mismatch_refuses_to_remove(self):
        for labels in ({"zlink.perf.store": "other-run-container"}, None):
            with self.subTest(labels=labels), tempfile.TemporaryDirectory() as folder:
                output = Path(folder)
                seen = []

                def fake_docker(*command, **_kwargs):
                    seen.append(command)
                    if command[:2] == ("image", "inspect"):
                        return IMAGE_JSON
                    if command[0] == "create":
                        raise RuntimeError("docker create timed out")
                    if command[0] == "inspect" and "--type" in command:
                        return json.dumps({"id": FAKE_ID_1, "labels": labels})
                    raise AssertionError(f"unexpected docker command: {command}")

                store = RunStore("run-mismatch", output, "node")
                with patch("store.docker", side_effect=fake_docker):
                    with self.assertRaisesRegex(RuntimeError, "docker create timed out"):
                        store.acquire("abcd1234ef567890")
                    self.assertFalse(store.removal["removed"])
                    self.assertIn("ownership label mismatch", store.removal["error"])
                    self.assertEqual(run_exit_code([{"status": "valid"}], store), 1)
                    store.release()

                self.assertFalse(any(cmd[0] == "rm" for cmd in seen))
                self.assertFalse(store.removal["removed"])
                self.assertIn("ownership label mismatch", store.removal["error"])
                self.assertIsNone(store._history[0].container_id)

    def test_store_json_write_failure_preserves_original_error_and_continues_cleanup(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            cell = output / "cell"
            cell.mkdir()
            removed = []

            def fake_docker(*command, **_kwargs):
                if command[:2] == ("image", "inspect"):
                    return IMAGE_JSON
                if command[0] == "create":
                    return FAKE_ID_1
                if command[0] == "cp":
                    raise RuntimeError("original cp failure")
                if command[0] == "rm":
                    removed.append(command[-1])
                    return command[-1]
                raise AssertionError(f"unexpected docker command: {command}")

            store = RunStore("run-write-fail", output, "node")
            original_write_text = Path.write_text

            def fail_store_json(path_self, *args, **kwargs):
                if path_self.name == "store.json":
                    raise OSError("disk full")
                return original_write_text(path_self, *args, **kwargs)

            with patch("store.docker", side_effect=fake_docker), \
                    patch.object(Path, "write_text", new=fail_store_json), \
                    contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaisesRegex(RuntimeError, "original cp failure"):
                    store.acquire("abcd1234ef567890", cell_dir=cell)

            self.assertEqual(removed, [FAKE_ID_1])
            self.assertTrue(store.removal["removed"])
            self.assertEqual(len(store.record_errors), 1)
            self.assertIn("disk full", store.record_errors[0])
            self.assertEqual(store.removal["recordErrors"], store.record_errors)

        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            cell_1 = output / "cell-1"
            cell_2 = output / "cell-2"
            created = iter([FAKE_ID_1, FAKE_ID_2])
            ports = iter(["127.0.0.1:42001", "127.0.0.1:42002"])
            removed = []

            def fake_docker(*command, **_kwargs):
                if command[:2] == ("image", "inspect"):
                    return IMAGE_JSON
                if command[0] == "create":
                    return next(created)
                if command[0] in ("cp", "start"):
                    return ""
                if command[0] == "port":
                    return next(ports)
                if command[0] == "inspect":
                    return "2026-12-26T12:00:00Z" if "StartedAt" in command[2] else "true"
                if command[0] == "logs":
                    return READY_LINE
                if command[0] == "rm":
                    removed.append(command[-1])
                    return command[-1]
                raise AssertionError(f"unexpected docker command: {command}")

            store = RunStore("run-multi-write-fail", output, "node")
            with patch("store.docker", side_effect=fake_docker), \
                    patch("store._tcp_reachable", return_value=True):
                store.acquire("111111111111aaaa", cell_dir=cell_1)
                store.acquire("222222222222bbbb", cell_dir=cell_2)

            original_mkdir = Path.mkdir

            def failing_mkdir(path_self, *args, **kwargs):
                if path_self in (cell_1, output):
                    raise OSError(f"read-only filesystem: {path_self}")
                return original_mkdir(path_self, *args, **kwargs)

            with patch("store.docker", side_effect=fake_docker), \
                    patch.object(Path, "mkdir", new=failing_mkdir), \
                    contextlib.redirect_stderr(io.StringIO()):
                store.release()

            self.assertEqual(removed, [FAKE_ID_1, FAKE_ID_2])
            self.assertTrue(store.removal["removed"])
            self.assertTrue((cell_2 / "store.json").is_file())
            self.assertEqual(len(store.record_errors), 2)
            self.assertTrue(all("read-only filesystem" in err for err in store.record_errors))
            self.assertEqual(store.removal["recordErrors"], store.record_errors)

        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            cell = output / "cell"

            def fake_docker(*command, **_kwargs):
                if command[:2] == ("image", "inspect"):
                    return IMAGE_JSON
                if command[0] == "create":
                    return FAKE_ID_1
                if command[0] in ("cp", "start"):
                    return ""
                if command[0] == "port":
                    return "127.0.0.1:42001"
                if command[0] == "inspect":
                    return "2026-12-26T12:00:00Z" if "StartedAt" in command[2] else "true"
                if command[0] == "logs":
                    return READY_LINE
                if command[0] == "rm":
                    return FAKE_ID_1
                raise AssertionError(f"unexpected docker command: {command}")

            store = RunStore("run-cell-write-fail", output, "node")
            with patch("store.docker", side_effect=fake_docker), \
                    patch("store._tcp_reachable", return_value=True):
                store.acquire("111111111111aaaa", cell_dir=cell)

            original_mkdir = Path.mkdir

            def failing_cell_mkdir(path_self, *args, **kwargs):
                if path_self == cell:
                    raise OSError("cell dir read-only")
                return original_mkdir(path_self, *args, **kwargs)

            with patch("store.docker", side_effect=fake_docker), \
                    patch.object(Path, "mkdir", new=failing_cell_mkdir), \
                    contextlib.redirect_stderr(io.StringIO()):
                issues = store.release_cell("111111111111aaaa")

            self.assertEqual([issue["code"] for issue in issues], ["StoreRecordFailure"])
            self.assertIn("cell dir read-only", issues[0]["message"])
            self.assertTrue(store.removal["removed"])
            self.assertEqual(store.removal["recordErrors"], store.record_errors)

    def test_published_port_failure_and_empty_output_report_state_and_logs(self):
        cases = (
            ("node", "port-error", "false", "exited before publishing a port", "location crash log"),
            ("node", "empty", "false", "exited before publishing a port", "location empty port log"),
            ("cpp", "port-error", "false", "exited before publishing a port", "redis crash log"),
            ("cpp", "empty", "false", "exited before publishing a port", "redis empty port log"),
            ("cpp", "invalid", "true", "running without a valid published port", "redis bad port log"),
        )
        for language, mode, running, expected_state, log_text in cases:
            with self.subTest(language=language, mode=mode), tempfile.TemporaryDirectory() as folder:
                output = Path(folder)
                removed = []

                def fake_docker(*command, **_kwargs):
                    if command[:2] == ("image", "inspect"):
                        return IMAGE_JSON
                    if command[0] in ("create", "run"):
                        return FAKE_ID_1
                    if command[0] in ("cp", "start"):
                        return ""
                    if command[0] == "port":
                        if mode == "port-error":
                            raise RuntimeError("docker port failed: no public port")
                        if mode == "empty":
                            return ""
                        return "127.0.0.1:notaport"
                    if command[0] == "inspect":
                        return running
                    if command[0] == "logs":
                        return log_text
                    if command[0] == "rm":
                        removed.append(command[-1])
                        return FAKE_ID_1
                    raise AssertionError(f"unexpected docker command: {command}")

                store = RunStore(f"run-{language}-{mode}", output, language)
                with patch("store.docker", side_effect=fake_docker):
                    pattern = rf"{expected_state}[\s\S]*{log_text}"
                    with self.assertRaisesRegex(RuntimeError, pattern):
                        store.acquire("abcd1234ef567890" if language == "node" else None)
                self.assertEqual(removed, [FAKE_ID_1])
                self.assertTrue(store.removal["removed"])

    def test_lost_create_id_missing_container_confirms_absent(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)

            def fake_docker(*command, **_kwargs):
                if command[:2] == ("image", "inspect"):
                    return IMAGE_JSON
                if command[0] == "create":
                    raise RuntimeError("docker create failed: boom")
                if command[0] == "inspect" and "--type" in command:
                    raise RuntimeError("docker inspect failed: Error: No such container: zlink-perf-run")
                raise AssertionError(f"unexpected docker command: {command}")

            store = RunStore("run-absent", output, "java")
            with patch("store.docker", side_effect=fake_docker):
                with self.assertRaisesRegex(RuntimeError, "docker create failed: boom"):
                    store.acquire("abcd1234ef567890")
            self.assertTrue(store.removal["removed"])
            self.assertTrue(store.removal["absent"])

    def test_rm_failure_retains_tracking_retries_and_does_not_mask_original_error(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            cell = output / "cell"
            cell.mkdir()
            rm_calls = []

            def fake_docker(*command, **_kwargs):
                if command[:2] == ("image", "inspect"):
                    return IMAGE_JSON
                if command[0] == "create":
                    return FAKE_ID_1
                if command[0] == "cp":
                    raise RuntimeError("original cp failure")
                if command[0] == "rm":
                    rm_calls.append(command[-1])
                    if len(rm_calls) < 3:
                        raise RuntimeError("docker rm failed: permission denied")
                    return FAKE_ID_1
                raise AssertionError(f"unexpected docker command: {command}")

            store = RunStore("run-rm-retry", output, "node")
            with patch("store.docker", side_effect=fake_docker):
                with self.assertRaisesRegex(RuntimeError, "original cp failure"):
                    store.acquire("abcd1234ef567890", cell_dir=cell)
                self.assertFalse(store.removal["removed"])
                self.assertEqual(run_exit_code([{"status": "valid"}], store), 1)

                issues = store.release_cell("abcd1234ef567890")
                self.assertEqual([issue["code"] for issue in issues], ["StoreCleanupFailure"])
                self.assertFalse(store.removal["removed"])
                self.assertEqual(len(rm_calls), 2)

                store.release()
                self.assertEqual(rm_calls, [FAKE_ID_1, FAKE_ID_1, FAKE_ID_1])
                self.assertTrue(store.removal["removed"])
                self.assertEqual(run_exit_code([{"status": "valid"}], store), 0)

    def test_rm_missing_container_clears_tracking(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)

            def fake_docker(*command, **_kwargs):
                if command[:2] == ("image", "inspect"):
                    return IMAGE_JSON
                if command[0] == "create":
                    return FAKE_ID_1
                if command[0] in ("cp", "start"):
                    return ""
                if command[0] == "port":
                    return "127.0.0.1:42379"
                if command[0] == "inspect":
                    return "2026-12-26T12:00:00Z" if "StartedAt" in command[2] else "true"
                if command[0] == "logs":
                    return READY_LINE
                if command[0] == "rm":
                    raise RuntimeError("docker rm failed: Error response from daemon: No such container: " + FAKE_ID_1)
                raise AssertionError(f"unexpected docker command: {command}")

            store = RunStore("run-gone", output, "java")
            with patch("store.docker", side_effect=fake_docker), \
                    patch("store._tcp_reachable", return_value=True):
                store.acquire("abcd1234ef567890")
                self.assertEqual(store.release_cell("abcd1234ef567890"), [])
            self.assertTrue(store.removal["removed"])
            self.assertTrue(store.removal["absent"])

    def test_cell_run_preserves_original_error_when_location_cleanup_fails(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            scenario = SimpleNamespace(store=True, aggregation="echo", comparison=False)
            cell = SimpleNamespace(scenario=scenario, subscriber_count=None,
                                   cell_id=lambda _: "store-cell")
            args = SimpleNamespace(output=output, run_id="test", language="node",
                                   perf_dir=output, binding_input=None)
            comparable = {"workload": {"clientCount": 0, "adminTimeoutMs": 1000},
                          "worker": None, "diagnostics": "Off"}
            env = {"commit": "test", "serializer": "json"}
            store = RunStore("test", output, "node")

            def fake_docker(*command, **_kwargs):
                if command[:2] == ("image", "inspect"):
                    return IMAGE_JSON
                if command[0] == "create":
                    return FAKE_ID_1
                if command[0] in ("cp", "start"):
                    return ""
                if command[0] == "port":
                    return "127.0.0.1:42379"
                if command[0] == "inspect":
                    return "2026-12-26T12:00:00Z" if "StartedAt" in command[2] else "true"
                if command[0] == "logs":
                    return READY_LINE
                if command[0] == "rm":
                    raise RuntimeError("docker rm failed: busy")
                raise AssertionError(f"unexpected docker command: {command}")

            with patch("store.docker", side_effect=fake_docker), \
                    patch("store._tcp_reachable", return_value=True), \
                    patch("runner.comparison", return_value=(comparable, "hash-1234567890ab")), \
                    patch("runner.cell_configuration", return_value={
                        "runId": "test", "cellId": "store-cell", "configHash": "a" * 64, **comparable}), \
                    patch("runner.values", return_value={}), \
                    patch("runner.owner_files", return_value=[]), \
                    patch("runner.plan_roles", side_effect=RuntimeError("plan failed")), \
                    patch("runner.launcher", return_value=SimpleNamespace(stream_scheme="ws", command=lambda *_: [])), \
                    patch("runner.aggregate", return_value={"status": "failed"}) as agg:
                result = cell_run(args, cell, env, store)

            self.assertEqual(result["status"], "failed")
            failures = json.loads((output / "store-cell" / "failure.json").read_text(encoding="utf-8"))
            self.assertEqual(failures[0]["message"], "RuntimeError: plan failed")
            issues = agg.call_args.args[4]
            self.assertIn("StoreCleanupFailure", [issue["code"] for issue in issues])
            self.assertFalse(store.removal["removed"])


class RedisStoreTests(unittest.TestCase):
    def test_dotnet_and_cpp_keep_redis_endpoint_and_reuse_container(self):
        for language in ("dotnet", "cpp"):
            with self.subTest(language=language), tempfile.TemporaryDirectory() as folder:
                output = Path(folder)
                runs = []

                def fake_docker(*command, **_kwargs):
                    if command[0] == "run":
                        runs.append(command)
                        return FAKE_ID_1
                    if command[0] == "port":
                        return "127.0.0.1:56379"
                    if command[0] == "inspect":
                        return "true"
                    if command[0] == "image":
                        return REDIS_IMAGE_JSON
                    if command[0] == "exec":
                        return "PONG" if command[-1] == "ping" else "Redis server v=7"
                    if command[0] == "rm":
                        return FAKE_ID_1
                    raise AssertionError(f"unexpected docker command: {command}")

                store = RunStore("run-redis", output, language)
                with patch("store.docker", side_effect=fake_docker), \
                        patch("store._tcp_reachable", return_value=True):
                    c1 = store.config("111111111111aaaa")
                    c2 = store.config("222222222222bbbb")
                    self.assertEqual(store.release_cell("111111111111aaaa"), [])
                    self.assertEqual(len(runs), 1)
                    store.release()

                self.assertEqual(c1["provider"], "redis")
                self.assertEqual(c1["endpoint"], "127.0.0.1:56379")
                self.assertEqual(c1["namespace"], "zlink-perf:run-redis:111111111111")
                self.assertEqual(c2["namespace"], "zlink-perf:run-redis:222222222222")
                self.assertEqual(c1["containerId"], c2["containerId"])
                self.assertIn("--label", runs[0])
                self.assertTrue(store.removal["removed"])
                saved = json.loads((output / "store.json").read_text(encoding="utf-8"))
                self.assertEqual(saved["provider"], "redis")
                self.assertEqual(saved["endpoint"], "127.0.0.1:56379")

    def test_redis_exiting_during_readiness_fails_immediately_with_logs(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)

            def fake_docker(*command, **_kwargs):
                if command[0] == "run":
                    return FAKE_ID_1
                if command[0] == "port":
                    return "127.0.0.1:56379"
                if command[0] == "inspect":
                    return "false"
                if command[0] == "logs":
                    return "redis fatal error"
                if command[0] == "rm":
                    return FAKE_ID_1
                raise AssertionError(f"unexpected docker command: {command}")

            store = RunStore("run-redis-crash", output, "cpp")
            with patch("store.docker", side_effect=fake_docker), \
                    patch("store.time.sleep") as sleep:
                with self.assertRaisesRegex(RuntimeError, r"exited before becoming ready[\s\S]*redis fatal error"):
                    store.acquire()
                sleep.assert_not_called()
            self.assertTrue(store.removal["removed"])

    def test_redis_unreachable_timeout_includes_logs_and_cleans_up(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)

            def fake_docker(*command, **_kwargs):
                if command[0] == "run":
                    return FAKE_ID_1
                if command[0] == "port":
                    return "127.0.0.1:56379"
                if command[0] == "inspect":
                    return "true"
                if command[0] == "logs":
                    return "redis waiting"
                if command[0] == "rm":
                    return FAKE_ID_1
                raise AssertionError(f"unexpected docker command: {command}")

            store = RunStore("run-redis-timeout", output, "dotnet")
            with patch("store.docker", side_effect=fake_docker), \
                    patch("store.time.monotonic", side_effect=[0, 60]), \
                    patch("store._tcp_reachable", return_value=False):
                with self.assertRaisesRegex(RuntimeError, r"did not become ready within 60s[\s\S]*redis waiting"):
                    store.acquire()
            self.assertTrue(store.removal["removed"])

    def test_redis_connect_refused_retries_until_ready(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)

            def fake_docker(*command, **_kwargs):
                if command[0] == "run":
                    return FAKE_ID_1
                if command[0] == "port":
                    return "127.0.0.1:56379"
                if command[0] == "inspect":
                    return "true"
                if command[0] == "image":
                    return REDIS_IMAGE_JSON
                if command[0] == "exec":
                    return "PONG" if command[-1] == "ping" else "Redis server v=7"
                if command[0] == "rm":
                    return FAKE_ID_1
                raise AssertionError(f"unexpected docker command: {command}")

            store = RunStore("run-redis-retry", output, "dotnet")
            with patch("store.docker", side_effect=fake_docker), \
                    patch("store.time.sleep") as wait, \
                    patch("socket.socket") as socket_factory:
                conn = socket_factory.return_value.__enter__.return_value
                conn.connect_ex.side_effect = [errno.ECONNREFUSED, 0]
                info = store.acquire()
                self.assertEqual(info["endpoint"], "127.0.0.1:56379")
                wait.assert_called_once_with(0.5)
                store.release()
            self.assertTrue(store.removal["removed"])


if __name__ == "__main__":
    unittest.main()
