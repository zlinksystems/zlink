import asyncio
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
PERF_DIR = ROOT / "perf"
sys.path.insert(0, str(PERF_DIR))
sys.path.insert(0, str(PERF_DIR / "multi"))

from perf_metrics import (
    active_message_latency_ns,
    LatencySampler,
    new_payload,
    pattern_direction_label,
    result_metrics,
    stamp_payload,
    throughput_unit,
)
from perf_report import multi_auto_hwm_lines
from perf_runtime import _require_fresh_native_extension, require_binding_runtime
from perf_multi_common import (
    PERF_MULTI_AUX_POLL_WAIT_MS,
    PYTHON_MULTI_DEFAULT_IO_THREADS,
    RELAY_SCHEDULER_QUANTUM,
    MultiSendTurnCoordinator,
    RelaySchedulerQuantum,
    RoutedReplySender,
    STOP_TOKEN,
    benchmark_endpoint,
    make_relay_send_done_callback,
    received_has_stop_token,
    scoped_relay_eager_task_factory,
    send_routed,
    track_relay_send_task,
    wait_monitor_event,
)
from perf_multi_dealer_dealer_server import (
    dealer_dealer_active_poll_timeout_ms,
)
from perf_multi_measurement import PHASE_ACTIVE, metric_header
from perf_multi_reqrep_client import submit_managed_request
from perf_multi_reqrep_server import submit_reqrep_reply
from perf_multi_stream_server import classify_control_line, wait_connection_ready_count
from run_benchmarks import (
    DEFAULT_PATTERNS,
    POLICY_TRANSPORTS,
    STREAM_CLIENT_RESOLVER,
    _build_options,
    _clients_for_pattern,
    _normalize_pattern,
    _options_clients_display,
    _parse_patterns,
    _release_stream_start,
    _result_pattern,
    _run_pattern_captured,
    _validate_python_build_options,
    parse_args,
    pattern_direction,
)

import zlink


class PerfMultiRunnerTests(unittest.TestCase):
    def test_metric_header_returns_only_validated_fields(self):
        payload = stamp_payload(
            new_payload(64),
            phase=PHASE_ACTIVE,
            run_id=7,
            seq=11,
            sent_ts_ns=13,
        )

        self.assertEqual(metric_header(payload, 64, 7), (PHASE_ACTIVE, 11, 13))
        self.assertIsNone(metric_header(payload, 64, 8))
        self.assertIsNone(metric_header(payload, 65, 7))

    def test_routed_reply_sender_closes_forwarded_received_envelope(self):
        async def scenario():
            with zlink.create_context() as context:
                with zlink.create_router_socket(context) as router:
                    with zlink.create_dealer_socket(context) as dealer:
                        endpoint = benchmark_endpoint("tcp", "python-perf-relay")
                        router.bind(endpoint)
                        with dealer.monitor_open(
                            zlink.MonitorEventMask.CONNECTION_READY, 4096
                        ) as monitor:
                            dealer.connect(endpoint)
                            wait_monitor_event(
                                monitor,
                                zlink.MonitorEventMask.CONNECTION_READY,
                                timeout_ms=1000,
                            )
                        context.recalculate_auto_hwm()
                        submission = dealer.send().messages(b"payload", b"").submit()
                        await submission.admitted

                        received = zlink.create_received()
                        with zlink.create_poller() as request_poller:
                            request_events = zlink.create_poll_events(1)
                            request_poller.add_socket(
                                router, zlink.PollEventFlag.POLLIN, 0
                            )
                            self.assertEqual(
                                request_poller.wait(request_events, 1000), 1
                            )
                        self.assertTrue(router.recv_into(received))
                        with zlink.create_poller() as completion_poller:
                            completion_events = zlink.create_poll_events(1)
                            completion_poller.add_socket(
                                router,
                                zlink.PollEventFlag.POLLCOMPLETION,
                                0,
                            )
                            sender = RoutedReplySender(
                                completion_poller, completion_events
                            )
                            sender.enqueue(received)
                            await sender.drain()

                        self.assertEqual(received.parts, ())
                        self.assertIs(sender.acquire_storage(), received)
                        received.close()
                        with zlink.create_received() as echoed:
                            with zlink.create_poller() as reply_poller:
                                reply_events = zlink.create_poll_events(1)
                                reply_poller.add_socket(
                                    dealer, zlink.PollEventFlag.POLLIN, 0
                                )
                                self.assertEqual(
                                    reply_poller.wait(reply_events, 1000), 1
                                )
                            self.assertTrue(dealer.recv_into(echoed))
                            self.assertEqual(echoed.to_bytes_list(), [b"payload", b""])

        asyncio.run(scenario())

    def test_routed_reply_sender_submits_received_parts_directly(self):
        first = object()
        second = object()

        class SendOperation:
            def __init__(self, owner):
                self.owner = owner
                self.parts = ()

            def messages(self, *parts):
                self.parts = parts
                return self

            def submit(self):
                self.owner.submitted = self.parts
                admitted = asyncio.get_running_loop().create_future()
                admitted.set_result(None)
                return zlink.SendSubmission(zlink.SubmitResult.OK, admitted)

        class Received:
            def __init__(self):
                self.parts = (first, second)
                self.submitted = None
                self.close_count = 0

            def send(self):
                return SendOperation(self)

            def close(self):
                self.close_count += 1

        received = Received()

        async def scenario():
            sender = RoutedReplySender(object(), object())
            sender.enqueue(received)
            await sender.drain()

        asyncio.run(scenario())
        self.assertIs(received.submitted[0], first)
        self.assertIs(received.submitted[1], second)
        self.assertEqual(received.close_count, 1)

    def test_runner_does_not_treat_partial_results_from_failed_case_as_success(self):
        partial = (
            "RESULT,current,PUBSUB,tcp,1024,throughput,1.000\n"
            "server shutdown timed out"
        )
        with mock.patch("run_benchmarks._run_pattern", side_effect=SystemExit(partial)):
            output, failed = _run_pattern_captured(
                object(), {}, "PUBSUB", "tcp", "1024", "8"
            )
        self.assertTrue(failed)
        self.assertEqual(output, partial)

    def test_multi_clients_default_to_one_hundred_for_every_pattern(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(_clients_for_pattern("DEALER_DEALER", None), "100")
            self.assertEqual(_clients_for_pattern("STREAM", None), "100")
            clients = _options_clients_display(list(DEFAULT_PATTERNS), None)
            # C resolve_clients_meta (bindings/c/perf/run_comparison.py:3830-3845)
            # returns the plain general default unless the whole selection is
            # STREAM; it never annotates the row with a stream sub-value.
            self.assertEqual(clients, "100")
            options = _build_options(
                parse_args([]),
                list(DEFAULT_PATTERNS),
                list(POLICY_TRANSPORTS),
                [],
                clients,
                {"PERF_MULTI_MONITOR_HWM_BYTES": "100000"},
            )
            self.assertEqual(options["default_clients"], "100")
            self.assertEqual(options["default_stream_clients"], "100")

    def test_python_runner_rejects_build_options_it_does_not_own(self):
        for argv, option in (
            (["--build-dir", "/tmp/python-perf"], "--build-dir"),
            (["--clean-build"], "--clean-build"),
        ):
            with self.subTest(option=option):
                with self.assertRaisesRegex(SystemExit, option):
                    _validate_python_build_options(parse_args(argv))

    def test_python_runner_accepts_reuse_as_validation_only(self):
        args = parse_args(["--reuse-build"])
        _validate_python_build_options(args)
        self.assertTrue(args.reuse_build)

    def test_python_runner_loads_source_tree_binding(self):
        if "zlink._native._zlink_native" in sys.modules:
            require_binding_runtime(ROOT / "src")
        else:
            with self.assertRaisesRegex(SystemExit, "zlink native extension"):
                require_binding_runtime(ROOT / "src")

    def test_python_runner_rejects_stale_native_extension(self):
        with tempfile.TemporaryDirectory() as tmp:
            native_dir = Path(tmp)
            built = native_dir / "_zlink_native.cpython-312-x86_64-linux-gnu.so"
            source = native_dir / "_zlink_native.c"
            built.write_bytes(b"")
            source.write_text("")
            os.utime(built, ns=(1_000_000_000, 1_000_000_000))
            os.utime(source, ns=(2_000_000_000, 2_000_000_000))
            with self.assertRaisesRegex(RuntimeError, "older than its source"):
                _require_fresh_native_extension(native_dir)
            os.utime(built, ns=(3_000_000_000, 3_000_000_000))
            _require_fresh_native_extension(native_dir)
            source.unlink()
            with self.assertRaisesRegex(RuntimeError, "source is missing"):
                _require_fresh_native_extension(native_dir)

    def test_python_runner_rejects_binding_outside_source_tree(self):
        with mock.patch.object(zlink, "__file__", str(ROOT / "zlink" / "__init__.py")):
            with self.assertRaisesRegex(SystemExit, "outside the source package"):
                require_binding_runtime(ROOT / "src")

    def test_shared_stream_client_resolution_order_and_build_failure(self):
        cases = (
            ("override", True, True, [], "override"),
            ("invalid_override", False, True, [], None),
            ("build", None, False, ["configure", "build"], "canonical"),
            ("configured", None, True, ["build"], "canonical"),
            ("failure", None, True, ["build"], None),
            ("foreign", None, "foreign", [], None),
        )
        for name, override_executable, configured, commands, selected in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                binding = root / "bindings" / "c"
                client_dir = binding / "perf" / "common" / "streamclient"
                client_dir.mkdir(parents=True)
                resolver = client_dir / "resolve.sh"
                shutil.copyfile(STREAM_CLIENT_RESOLVER, resolver)
                build_dir = binding / "build"
                canonical = build_dir / "perf" / "perf_stream_client"
                canonical.parent.mkdir(parents=True)
                override = root / "custom client"
                if override_executable is not None:
                    override.touch(mode=0o755 if override_executable else 0o644)
                if configured == "foreign":
                    (build_dir / "CMakeCache.txt").write_text("ZLINK_C_BUILD_BENCHMARKS:BOOL=OFF\n")
                elif configured:
                    (build_dir / "CMakeCache.txt").write_text("ZLINK_C_BUILD_BENCHMARKS:BOOL=ON\n")
                    canonical.touch(mode=0o755)
                cmake = root / "cmake"
                cmake.write_text(
                    '#!/usr/bin/env bash\n'
                    'set -eu\n'
                    'if [[ "$1" == "-S" ]]; then\n'
                    '  [[ "$2" == "$BINDING" && "$3" == "-B" && "$4" == "$BUILD_DIR" ]]\n'
                    '  [[ "$5" == "-DCMAKE_BUILD_TYPE=Release" && "$6" == "-DENABLE_LTO=OFF" ]]\n'
                    '  [[ "$7" == "-DZLINK_C_BUILD_STREAM_CLIENT_ONLY=ON" && "$#" == 7 ]]\n'
                    '  echo configure >> "$ATTEMPTS"\n'
                    'else\n'
                    '  [[ "$*" == "--build $BUILD_DIR --target perf_stream_client" ]]\n'
                    '  echo build >> "$ATTEMPTS"\n'
                    '  [[ "$FAIL_BUILD" == 0 ]]\n'
                    '  touch "$BUILD_DIR/perf/perf_stream_client"\n'
                    '  chmod +x "$BUILD_DIR/perf/perf_stream_client"\n'
                    '  echo build output\n'
                    'fi\n'
                )
                cmake.chmod(0o755)
                attempts = root / "attempts"
                env = dict(os.environ, PATH=f"{root}:{os.environ['PATH']}",
                           BINDING=str(binding), BUILD_DIR=str(build_dir),
                           ATTEMPTS=str(attempts), FAIL_BUILD=str(int(name == "failure")))
                result = subprocess.run(
                    ["bash", str(resolver), override.name if override_executable is not None else ""],
                    env=env, cwd=root, capture_output=True, text=True,
                )
                self.assertEqual(attempts.read_text().splitlines() if attempts.exists() else [],
                                 commands)
                if selected is None:
                    self.assertEqual(result.returncode, 1)
                    self.assertEqual(result.stdout, "")
                    if name == "failure":
                        self.assertIn("could not build the CMake target perf_stream_client", result.stderr)
                        self.assertIn(str(build_dir), result.stderr)
                    elif name == "foreign":
                        self.assertIn("is a C build without perf targets", result.stderr)
                        self.assertIn(str(build_dir), result.stderr)
                    else:
                        self.assertIn("PERF_STREAM_CLIENT is not an executable file", result.stderr)
                        self.assertIn(override.name, result.stderr)
                else:
                    self.assertEqual(result.returncode, 0, result.stderr)
                    expected = override if selected == "override" else canonical
                    self.assertEqual(result.stdout.splitlines(), [str(expected)])
                    self.assertIn(f"Perf STREAM client: {expected}", result.stderr)

    def test_stream_start_barrier_waits_for_server_ack_before_client_start(self):
        events = []

        class ControlInput:
            def __init__(self, owner):
                self.owner = owner

            def write(self, value):
                events.append(f"{self.owner}:write:{value.strip()}")

            def flush(self):
                events.append(f"{self.owner}:flush")

        server = mock.Mock(stdin=ControlInput("server"))
        client = mock.Mock(stdin=ControlInput("client"))

        def wait_for_line(proc, *_args, **_kwargs):
            if proc is client:
                events.append("wait:client-ready")
                return "CLIENT_READY,1024"
            events.append("wait:server-start-ready")
            return "SERVER_START_READY,1024"

        with mock.patch("run_benchmarks._wait_for_control_line", side_effect=wait_for_line):
            _release_stream_start(
                server,
                client,
                "1024",
                timeout_s=1,
                stdout_chunks=[],
            )

        self.assertEqual(
            events,
            [
                "wait:client-ready",
                "server:write:START,1024",
                "server:flush",
                "wait:server-start-ready",
                "client:write:START,1024",
                "client:flush",
            ],
        )

    def test_stream_server_control_requires_exact_start_size(self):
        self.assertEqual(classify_control_line("START,1024", 1024), "start")
        self.assertIsNone(classify_control_line("START,256", 1024))
        self.assertEqual(classify_control_line("STOP", 1024), "stop")

    def test_stream_server_waits_for_target_connection_count(self):
        monitor = object()
        with mock.patch(
            "perf_multi_stream_server.wait_monitor_event"
        ) as wait_event:
            wait_connection_ready_count(monitor, 3, 1000)
        self.assertEqual(wait_event.call_count, 3)

    def test_python_multi_default_io_threads_match_the_c_reference(self):
        # PERF_POLICY.md multi defaults: every binding, Python included, uses 4.
        self.assertEqual(PYTHON_MULTI_DEFAULT_IO_THREADS, 4)

    def test_routed_sendsend_clients_recalculate_hwm_before_active_phase(self):
        multi_dir = PERF_DIR / "multi"
        for filename in (
            "perf_multi_dealer_router_client.py",
            "perf_multi_router_router_client.py",
        ):
            with self.subTest(filename=filename):
                source = (multi_dir / filename).read_text(encoding="utf-8")
                ready_wait = source.index("for monitor in monitors:")
                readiness_close = source.index("stack.close()", ready_wait)
                recalculate = source.index("ctx.recalculate_auto_hwm()")
                active_phase = source.index("active_deadline =")
                self.assertLess(ready_wait, readiness_close)
                self.assertLess(readiness_close, recalculate)
                self.assertLess(recalculate, active_phase)

    def test_dealer_dealer_releases_readiness_monitors_before_measurement(self):
        source = (
            PERF_DIR / "multi" / "perf_multi_dealer_dealer_client.py"
        ).read_text(encoding="utf-8")
        ready_wait = source.index("for monitor in monitors:")
        readiness_close = source.index("stack.close()", ready_wait)
        active_phase = source.index("active_deadline =")

        self.assertLess(ready_wait, readiness_close)
        self.assertLess(readiness_close, active_phase)

    def test_reqrep_client_drives_submission_stages_with_completion_poller(self):
        source = (
            PERF_DIR / "multi" / "perf_multi_reqrep_client.py"
        ).read_text(encoding="utf-8")
        reply_stage = source.index("submission.reply")
        backpressure = source.index(
            "zlink.SubmitResult.BACKPRESSURED", reply_stage
        )
        admitted_stage = source.index(
            "admissions[index] = submission.admitted", backpressure
        )
        completion_registration = source.index("PollEventFlag.POLLCOMPLETION")
        completion_wait = source.index("completion_poller.wait")

        self.assertLess(completion_registration, reply_stage)
        self.assertLess(reply_stage, backpressure)
        self.assertLess(backpressure, admitted_stage)
        self.assertLess(admitted_stage, completion_wait)
        self.assertNotIn("await submission.admitted", source)

    def test_dealer_dealer_stop_token_has_raw_message_shape(self):
        class Part:
            def __init__(self, data):
                self.data = data

        class Received:
            parts = [Part(STOP_TOKEN)]

            def __iter__(self):
                return iter(self.parts)

        self.assertTrue(received_has_stop_token(Received()))

        Received.parts = [Part(STOP_TOKEN), Part(b"")]
        self.assertFalse(received_has_stop_token(Received()))

    def test_multi_aux_poll_wait_matches_canonical_interval(self):
        self.assertEqual(PERF_MULTI_AUX_POLL_WAIT_MS, 100)

    def test_relay_scheduler_quantum_is_a_yield_interval(self):
        self.assertEqual(RELAY_SCHEDULER_QUANTUM, 32)
        scheduler = RelaySchedulerQuantum()

        self.assertFalse(any(scheduler.received() for _ in range(31)))
        self.assertTrue(scheduler.received())
        self.assertFalse(scheduler.received())
        scheduler.reset()
        self.assertFalse(any(scheduler.received() for _ in range(31)))
        self.assertTrue(scheduler.received())

    def test_relay_eager_task_factory_restores_previous_factory(self):
        previous_factory = object()
        eager_factory = object()

        class Loop:
            def __init__(self):
                self.factory = previous_factory

            def get_task_factory(self):
                return self.factory

            def set_task_factory(self, factory):
                self.factory = factory

        loop = Loop()
        with mock.patch.object(
            asyncio, "eager_task_factory", eager_factory, create=True
        ):
            with self.assertRaisesRegex(RuntimeError, "restore"):
                with scoped_relay_eager_task_factory(loop) as eager_enabled:
                    self.assertTrue(eager_enabled)
                    self.assertIs(loop.factory, eager_factory)
                    raise RuntimeError("restore")

        self.assertIs(loop.factory, previous_factory)

    def test_relay_task_factory_falls_back_without_python_312_eager_api(self):
        previous_factory = object()

        class Loop:
            def __init__(self):
                self.factory = previous_factory

            def get_task_factory(self):
                return self.factory

            def set_task_factory(self, factory):
                self.factory = factory

        loop = Loop()
        with mock.patch.object(asyncio, "eager_task_factory", None, create=True):
            with scoped_relay_eager_task_factory(loop) as eager_enabled:
                self.assertFalse(eager_enabled)
                self.assertIs(loop.factory, previous_factory)

        self.assertIs(loop.factory, previous_factory)

    @unittest.skipUnless(
        hasattr(asyncio, "eager_task_factory"), "requires Python 3.12 eager tasks"
    )
    def test_relay_eager_tasks_classify_done_pending_and_error_paths(self):
        async def scenario():
            pending_tasks = set()
            send_errors = []
            on_send_done = make_relay_send_done_callback(
                pending_tasks, send_errors
            )

            async def complete_inline():
                return None

            gate = asyncio.Event()

            async def complete_later():
                await gate.wait()

            async def ignored_error():
                raise zlink.SubmitError(zlink.SubmitResult.NOT_FOUND, 2)

            expected_error = RuntimeError("relay failure")

            async def visible_error():
                raise expected_error

            with scoped_relay_eager_task_factory() as eager_enabled:
                self.assertTrue(eager_enabled)

                inline_task = asyncio.create_task(complete_inline())
                self.assertTrue(inline_task.done())
                self.assertFalse(
                    track_relay_send_task(
                        inline_task, pending_tasks, on_send_done
                    )
                )

                ignored_task = asyncio.create_task(ignored_error())
                self.assertTrue(ignored_task.done())
                self.assertFalse(
                    track_relay_send_task(
                        ignored_task, pending_tasks, on_send_done
                    )
                )

                error_task = asyncio.create_task(visible_error())
                self.assertTrue(error_task.done())
                self.assertFalse(
                    track_relay_send_task(
                        error_task, pending_tasks, on_send_done
                    )
                )

                pending_task = asyncio.create_task(complete_later())
                self.assertFalse(pending_task.done())
                self.assertTrue(
                    track_relay_send_task(
                        pending_task, pending_tasks, on_send_done
                    )
                )
                self.assertEqual(pending_tasks, {pending_task})
                gate.set()
                await pending_task
                await asyncio.sleep(0)

            self.assertFalse(pending_tasks)
            self.assertEqual(send_errors, [expected_error])

        asyncio.run(scenario())

    def test_dealer_dealer_poll_becomes_bounded_only_after_stop_token(self):
        active_deadline = 12.5

        self.assertEqual(
            dealer_dealer_active_poll_timeout_ms(
                False, active_deadline, now=12.0
            ),
            -1,
        )
        self.assertEqual(
            dealer_dealer_active_poll_timeout_ms(
                True, active_deadline, now=12.0
            ),
            500,
        )

    def test_reqrep_reply_drains_vanished_route_without_retry(self):
        class ReplyOperation:
            def __init__(self, owner):
                self.owner = owner

            def messages(self, *parts):
                self.owner.parts = parts
                return self

            def submit(self):
                self.owner.attempts += 1
                raise zlink.SubmitError(
                    zlink.SubmitResult.NOT_CONNECTED, 107
                )

        class Request:
            def __init__(self):
                self.attempts = 0
                self.parts = ()

            def reply(self):
                return ReplyOperation(self)

        request = Request()
        self.assertFalse(submit_reqrep_reply(request, (b"payload", b"")))
        self.assertEqual(request.attempts, 1)
        self.assertEqual(request.parts, (b"payload", b""))

    def test_reqrep_reply_does_not_invent_backpressure_retry(self):
        class ReplyOperation:
            def __init__(self, owner):
                self.owner = owner

            def messages(self, *parts):
                return self

            def submit(self):
                self.owner.attempts += 1
                raise zlink.SubmitError(
                    zlink.SubmitResult.BACKPRESSURED, 110
                )

        class Request:
            def __init__(self):
                self.attempts = 0

            def reply(self):
                return ReplyOperation(self)

        request = Request()
        with self.assertRaises(zlink.SubmitError):
            submit_reqrep_reply(request, (b"payload", b""))
        self.assertEqual(request.attempts, 1)

    def test_request_submit_uses_binding_managed_terminal_once(self):
        reply = object()

        class RequestOperation:
            def __init__(self, owner):
                self.owner = owner
                self.parts = ()

            def messages(self, *parts):
                self.parts = parts
                return self

            def timeout(self, timeout_s):
                self.timeout_s = timeout_s
                return self

            def submit(self):
                self.owner.attempts.append((self.parts, self.timeout_s))
                loop = asyncio.get_running_loop()
                admitted = loop.create_future()
                admitted.set_result(None)
                reply_stage = loop.create_future()
                reply_stage.set_result(reply)
                return zlink.RequestSubmission(
                    zlink.SubmitResult.OK, admitted, reply_stage
                )

        class Socket:
            def __init__(self):
                self.attempts = []

            def request(self):
                return RequestOperation(self)

        socket = Socket()
        logical_payload = b"payload"

        async def scenario():
            submission = submit_managed_request(socket, logical_payload, timeout_s=0.2)
            self.assertIs(await submission.reply, reply)

        asyncio.run(scenario())
        self.assertEqual(
            socket.attempts,
            [((b"payload", b""), 0.2)],
        )

    def test_request_submit_does_not_add_external_backpressure_retry(self):
        class RequestOperation:
            def messages(self, *_parts):
                return self

            def timeout(self, _timeout_s):
                return self

            def submit(self):
                raise zlink.SubmitError(zlink.SubmitResult.BACKPRESSURED, 11)

        class Socket:
            def request(self):
                return RequestOperation()

        with self.assertRaises(zlink.SubmitError):
            submit_managed_request(Socket(), b"payload", timeout_s=0.2)

    def test_routed_send_waits_for_backpressured_admission_without_retry(self):
        class CompletionPoller:
            def __init__(self):
                self.wait_count = 0

            def wait(self, events, timeout_ms):
                self.wait_count += 1
                socket.admission.set_result(None)
                return 1

        class SendOperation:
            def __init__(self, owner):
                self.owner = owner
                self.parts = []

            def messages(self, *parts):
                self.parts.extend(parts)
                return self

            def message(self, part):
                self.parts.append(part)
                return self

            def submit(self):
                self.owner.attempts.append(tuple(self.parts))
                admitted = asyncio.get_running_loop().create_future()
                self.owner.admission = admitted
                return zlink.SendSubmission(
                    zlink.SubmitResult.BACKPRESSURED, admitted
                )

        class Socket:
            def __init__(self):
                self.attempts = []
                self.admission = None

            def send(self):
                return SendOperation(self)

        socket = Socket()
        completion_poller = CompletionPoller()
        asyncio.run(
            send_routed(
                socket,
                b"payload",
                completion_poller=completion_poller,
                completion_events=object(),
            )
        )
        self.assertEqual(socket.attempts, [(b"payload", b"")])
        self.assertEqual(completion_poller.wait_count, 1)

    def test_multi_send_turn_coordinator_polls_once_for_all_waiters(self):
        admissions = []

        class CompletionPoller:
            def __init__(self):
                self.wait_count = 0

            def wait(self, events, timeout_ms):
                self.wait_count += 1
                self.timeout_ms = timeout_ms
                for admission in admissions:
                    admission.set_result(None)
                return len(admissions)

        def submit(_index):
            admission = asyncio.get_running_loop().create_future()
            admissions.append(admission)
            return zlink.SendSubmission(
                zlink.SubmitResult.BACKPRESSURED, admission
            )

        async def scenario():
            poller = CompletionPoller()
            coordinator = MultiSendTurnCoordinator(poller, object(), 100)
            self.assertEqual(coordinator._submit_round(float("inf"), submit), 100)
            self.assertTrue(coordinator.has_pending())
            dispatched = []
            self.assertEqual(coordinator.poll_once(dispatched.append), 100)
            self.assertFalse(coordinator.has_pending())
            self.assertEqual(poller.wait_count, 1)
            self.assertEqual(poller.timeout_ms, 0)
            self.assertEqual(dispatched, [100])

        asyncio.run(scenario())

    def test_immediate_routed_admission_does_not_add_scheduler_pacing(self):
        events = []

        class SendOperation:
            def messages(self, *parts):
                return self

            def submit(self):
                events.append("submit")
                admitted = asyncio.get_running_loop().create_future()
                admitted.set_result(None)
                return zlink.SendSubmission(zlink.SubmitResult.OK, admitted)

        class Socket:
            def send(self):
                return SendOperation()

        class CompletionPoller:
            def wait(self, events, timeout_ms):
                events.append("completion-wait")
                return 0

        async def scenario():
            async def send_once():
                await send_routed(
                    Socket(),
                    b"payload",
                    completion_poller=CompletionPoller(),
                    completion_events=events,
                )
                events.append("send-done")

            async def receive_progress():
                events.append("receive-progress")

            await asyncio.gather(send_once(), receive_progress())

        asyncio.run(scenario())
        self.assertEqual(events, ["submit", "send-done", "receive-progress"])

    def test_one_shot_routed_reply_waits_for_backpressured_admission(self):
        events = []

        class CompletionPoller:
            def wait(self, poll_events, timeout_ms):
                events.append("completion-wait")
                socket.admission.set_result(None)
                return 1

        class SendOperation:
            def __init__(self, owner):
                self.owner = owner

            def messages(self, *parts):
                return self

            def submit(self):
                self.owner.attempts += 1
                events.append(f"submit-{self.owner.attempts}")
                loop = asyncio.get_running_loop()
                admitted = loop.create_future()
                self.owner.admission = admitted
                return zlink.SendSubmission(
                    zlink.SubmitResult.BACKPRESSURED, admitted
                )

        class Socket:
            def __init__(self):
                self.attempts = 0
                self.admission = None

            def send(self):
                return SendOperation(self)

        socket = Socket()
        asyncio.run(
            send_routed(
                socket,
                b"payload",
                completion_poller=CompletionPoller(),
                completion_events=object(),
            )
        )
        self.assertEqual(socket.attempts, 1)
        self.assertEqual(events, ["submit-1", "completion-wait"])

    def test_active_message_latency_validates_and_decodes_once(self):
        payload = stamp_payload(new_payload(64), phase=1, run_id=7, seq=11)

        active, latency = active_message_latency_ns(
            payload,
            expected_msg_size=64,
            run_id=7,
        )

        self.assertTrue(active)
        self.assertIsNotNone(latency)
        self.assertEqual(
            active_message_latency_ns(payload, expected_msg_size=256, run_id=7),
            (False, None),
        )

    def test_canonical_routed_echo_names(self):
        self.assertEqual(
            _normalize_pattern("DEALER_ROUTER_SENDSEND"), "DEALER_ROUTER"
        )
        self.assertEqual(
            _normalize_pattern("ROUTER_ROUTER_SENDSEND"), "ROUTER_ROUTER"
        )
        self.assertEqual(
            _result_pattern("DEALER_ROUTER"), "DEALER_ROUTER_SENDSEND"
        )
        self.assertEqual(
            _result_pattern("ROUTER_ROUTER"), "ROUTER_ROUTER_SENDSEND"
        )

    def test_old_multi_prefixed_pattern_is_rejected(self):
        with self.assertRaisesRegex(
            SystemExit, "unsupported pattern: MULTI_ROUTER_ROUTER"
        ):
            _parse_patterns("MULTI_ROUTER_ROUTER")

    def test_shared_direction_uses_suite_context(self):
        self.assertEqual(
            pattern_direction_label("ROUTER_ROUTER", suite="single"), "one-way"
        )
        self.assertEqual(
            pattern_direction_label("ROUTER_ROUTER", suite="multi"), "echo"
        )
        self.assertEqual(
            throughput_unit("ROUTER_ROUTER", suite="single"), "Kmsg/s"
        )
        self.assertEqual(
            throughput_unit("ROUTER_ROUTER", suite="multi"), "Kops/s"
        )

    def test_multi_auto_hwm_table_omits_msg_unit_column(self):
        row = {
            "pattern": "ROUTER_ROUTER_SENDSEND",
            "msg_size": "64",
            "component": "client",
            "owner": "binding",
            "socket": "endpoint",
            "socket_type": "router",
            "role": "routed",
            "sndhwm": "1024",
            "rcvhwm": "2048",
            "effective_sndbuf": "4096",
            "effective_rcvbuf": "8192",
            "effective_message_bytes": "777",
            "socket_message_slots": "32",
        }
        multi_text = "\n".join(
            multi_auto_hwm_lines("ROUTER_ROUTER_SENDSEND", [64], [row])
        )
        self.assertNotIn("MsgUnit", multi_text)
        self.assertNotIn("777", multi_text)

    def test_all_registers_the_same_seven_canonical_multi_patterns(self):
        self.assertEqual(
            DEFAULT_PATTERNS,
            (
                "DEALER_DEALER",
                "DEALER_ROUTER",
                "ROUTER_ROUTER",
                "DEALER_ROUTER_REQREP",
                "ROUTER_ROUTER_REQREP",
                "PUBSUB",
                "STREAM",
            ),
        )
        self.assertEqual(_parse_patterns("ALL"), list(DEFAULT_PATTERNS))
        self.assertEqual(
            _result_pattern("DEALER_ROUTER_REQREP"),
            "DEALER_ROUTER_REQREP",
        )
        self.assertEqual(
            _result_pattern("ROUTER_ROUTER_REQREP"),
            "ROUTER_ROUTER_REQREP",
        )
        self.assertEqual(
            pattern_direction("DEALER_ROUTER_REQREP"), "request-reply"
        )
        self.assertIn("ipc", POLICY_TRANSPORTS["ROUTER_ROUTER_REQREP"])

    def test_router_router_supports_ipc_with_unique_bind_endpoint(self):
        self.assertIn("ipc", POLICY_TRANSPORTS["ROUTER_ROUTER"])
        first = benchmark_endpoint("ipc", "multi-router-router")
        second = benchmark_endpoint("ipc", "multi-router-router")
        self.assertRegex(
            first,
            r"^ipc:///tmp/zlink-python-perf-multi-router-router-\d+-\d+\.ipc$",
        )
        self.assertNotEqual(first, second)

    def test_latency_sampler_keeps_exact_mean_with_bounded_percentiles(self):
        sampler = LatencySampler(sample_cap=2)
        for value in (1_000_000, 2_000_000, 9_000_000):
            sampler.add(value)

        metrics = result_metrics(
            count=3,
            msg_size=64,
            elapsed_s=1.0,
            latency_sampler=sampler,
        )

        self.assertEqual(sampler.count, 3)
        self.assertEqual(len(sampler.samples), 2)
        self.assertAlmostEqual(metrics["latency"], 4.0)

    def test_latency_sampler_without_reservoir_uses_exact_mean_for_percentiles(self):
        sampler = LatencySampler(sample_cap=0)
        sampler.add(1_000_000)
        sampler.add(3_000_000)

        metrics = result_metrics(
            count=2,
            msg_size=64,
            elapsed_s=1.0,
            latency_sampler=sampler,
        )

        self.assertAlmostEqual(metrics["latency"], 2.0)
        self.assertAlmostEqual(metrics["latency_p95"], 2.0)
        self.assertAlmostEqual(metrics["latency_p99"], 2.0)

    def test_top_level_multi_wrapper_help(self):
        runner = (
            PERF_DIR / "multi" / "run_benchmarks.py"
            if sys.platform == "win32"
            else PERF_DIR / "run_benchmarks_multi.sh"
        )
        result = subprocess.run(
            [sys.executable, str(runner), "--help"]
            if sys.platform == "win32"
            else [str(runner), "--help"],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0)
        self.assertRegex(result.stdout, r"usage: run_benchmarks_multi\.(sh|py)")
        self.assertIn("--clients", result.stdout)
        self.assertIn("--msg-sizes", result.stdout)

    def test_multi_runner_help(self):
        runner = (
            PERF_DIR / "multi" / "run_benchmarks.py"
            if sys.platform == "win32"
            else PERF_DIR / "multi" / "run_benchmarks.sh"
        )
        result = subprocess.run(
            [sys.executable, str(runner), "--help"]
            if sys.platform == "win32"
            else [str(runner), "--help"],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0)
        self.assertRegex(result.stdout, r"usage: run_benchmarks_multi\.(sh|py)")
        self.assertIn("--clients", result.stdout)
        self.assertIn("--results-dir", result.stdout)
