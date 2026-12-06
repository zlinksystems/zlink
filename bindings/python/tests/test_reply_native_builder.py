"""The ROUTER reply builder runs natively for plain byte parts."""

import concurrent.futures
import sys
import unittest
import uuid

import zlink
from zlink._runtime.sockets import socket_base_impl as impl


class ReplyNativeBuilderTests(unittest.TestCase):
    def python_frames_of_reply_builder(self, parts):
        """Profile reply().messages(*parts).submit(); parts None replies with the received parts."""
        frames = []

        def profiler(frame, event, arg):
            if event == "call":
                frames.append(frame.f_code.co_name)

        with zlink.create_context() as context:
            with zlink.create_router_socket(context) as server:
                with zlink.create_dealer_socket(context) as client:
                    endpoint = "inproc://reply-native-builder-" + uuid.uuid4().hex
                    server.bind(endpoint)
                    client.connect(endpoint)
                    with concurrent.futures.ThreadPoolExecutor(1) as executor:
                        pending = executor.submit(
                            lambda: client.request().message(b"ping")
                            .timeout(2).submit_sync()
                        )
                        with zlink.create_received() as received:
                            self.assertTrue(server.recv_into(received))
                            operation = received.reply()
                            reply_parts = tuple(received) if parts is None else parts
                            sys.setprofile(profiler)
                            try:
                                operation.messages(*reply_parts).submit()
                            finally:
                                sys.setprofile(None)
                        for part in pending.result(timeout=3):
                            part.close()
        return frames

    def test_reply_builder_and_submit_create_no_python_frames(self):
        for parts in ((b"pong",), (b"a" * 64, b""), (bytearray(b"x"), b"y", b"")):
            with self.subTest(parts=len(parts)):
                self.assertEqual(self.python_frames_of_reply_builder(parts), [])

    def test_reply_with_received_parts_creates_no_python_frames(self):
        self.assertEqual(self.python_frames_of_reply_builder(None), [])


# Behaviour-preserving tests: they must pass on the Python-only path (base) and
# on the native builder. Only the two frame-count tests above are native-only.
def _outcome(call):
    try:
        call()
    except Exception as error:  # compared across both paths, not asserted per type
        return (type(error), getattr(error, "result", None), error.args)
    return None


class ReplyBehaviourPreservedTests(unittest.TestCase):
    def modes(self):
        """Run with the native builder and with the Python reply path forced."""
        yield "native", getattr(impl, "_managed_reply_op", None)
        yield "python", None

    def exchange(self, mode_builder, request, reply):
        """DEALER request -> ROUTER reply(received) -> DEALER parts as bytes."""
        saved = getattr(impl, "_managed_reply_op", None)
        impl._managed_reply_op = mode_builder
        try:
            with zlink.create_context() as context:
                with zlink.create_router_socket(context) as server:
                    with zlink.create_dealer_socket(context) as client:
                        endpoint = "inproc://reply-behaviour-" + uuid.uuid4().hex
                        server.bind(endpoint)
                        client.connect(endpoint)
                        with concurrent.futures.ThreadPoolExecutor(1) as executor:
                            pending = executor.submit(
                                lambda: client.request().messages(*request)
                                .timeout(2).submit_sync()
                            )
                            with zlink.create_received() as received:
                                self.assertTrue(server.recv_into(received))
                                reply(server, received)
                            parts = pending.result(timeout=3)
                            try:
                                return [part.to_bytes() for part in parts]
                            finally:
                                for part in parts:
                                    part.close()
        finally:
            impl._managed_reply_op = saved

    def test_reply_content_matches_sent_bytes(self):
        cases = {
            "bytes": ([b"req"], lambda r: [b"pong" * 5], [b"pong" * 5]),
            "bytearray": ([b"req"], lambda r: [bytearray(b"xyz")], [b"xyz"]),
            "three parts": (
                [b"req"],
                lambda r: [b"a", b"", b"c" * 70000],
                [b"a", b"", b"c" * 70000],
            ),
            "received parts": (
                [b"one", b"", b"three" * 100],
                lambda r: list(r),
                [b"one", b"", b"three" * 100],
            ),
        }
        for name, (request, make, expected) in cases.items():
            for mode, builder in self.modes():
                with self.subTest(case=name, mode=mode):
                    def reply(server, received):
                        received.reply().messages(*make(received)).submit()

                    self.assertEqual(self.exchange(builder, request, reply), expected)

    def test_received_parts_stay_open_and_unchanged_after_reply(self):
        request = [b"alpha", b"", b"gamma" * 50]
        for mode, builder in self.modes():
            with self.subTest(mode=mode):
                seen = []

                def reply(server, received):
                    parts = tuple(received)
                    received.reply().messages(*parts).submit()
                    seen.extend(part.to_bytes() for part in parts)
                    seen.extend(len(part) for part in parts)

                self.assertEqual(self.exchange(builder, request, reply), request)
                self.assertEqual(seen, request + [len(part) for part in request])

    def error_outcomes(self, scenario):
        outcomes = {}
        for mode, builder in self.modes():
            holder = []

            def reply(server, received):
                holder.append(scenario(server, received))

            try:
                self.exchange(builder, [b"req"], reply)
            except Exception as error:
                # The requester only fails when no reply was sent; the reply
                # side outcome is what is compared.
                holder.append(("requester", type(error)))
            outcomes[mode] = holder[0]
        return outcomes

    def test_error_outcomes_equal_on_both_paths(self):
        def foreign_token(server, received):
            with zlink.create_context() as context:
                with zlink.create_router_socket(context) as other:
                    result = _outcome(
                        lambda: other.reply(received.routing_id, received.reply_token)
                    )
            received.reply().message(b"ok").submit()
            return result

        def token_twice(server, received):
            operation = received.reply()
            first = _outcome(lambda: operation.message(b"one").submit())
            second = _outcome(lambda: received.reply().message(b"two").submit())
            return first, second

        def routing_length(size):
            def scenario(server, received):
                result = _outcome(
                    lambda: server.reply(b"x" * size, received.reply_token)
                    .message(b"z").submit()
                )
                received.reply().message(b"ok").submit()
                return result
            return scenario

        def closed_socket(server, received):
            operation = received.reply().message(b"late")
            server.close()
            return _outcome(operation.submit)

        def empty_payload(server, received):
            result = _outcome(received.reply().submit)
            received.reply().message(b"ok").submit()
            return result

        scenarios = {
            "foreign token": foreign_token,
            "token twice": token_twice,
            "routing id length 0": routing_length(0),
            "routing id length 256": routing_length(256),
            "closed socket": closed_socket,
            "empty payload": empty_payload,
        }
        results = {}
        for name, scenario in scenarios.items():
            with self.subTest(case=name):
                outcomes = self.error_outcomes(scenario)
                results[name] = outcomes["native"]
                self.assertEqual(outcomes["native"], outcomes["python"])

        # Contract-defined results; the closed-socket type is only compared.
        invalid = (zlink.SubmitError, zlink.SubmitResult.INVALID_ARGUMENT)
        self.assertEqual(results["foreign token"][:2], invalid)
        self.assertEqual(results["empty payload"][:2], invalid)
        self.assertIsNone(results["token twice"][0])
        self.assertIs(results["token twice"][1][0], zlink.SubmitError)
        for name in ("routing id length 0", "routing id length 256"):
            self.assertIs(results[name][0], ValueError)


if __name__ == "__main__":
    unittest.main()
