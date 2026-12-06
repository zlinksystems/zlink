"""The ROUTER reply builder runs natively for plain byte parts."""

import concurrent.futures
import sys
import unittest
import uuid

import zlink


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


if __name__ == "__main__":
    unittest.main()
