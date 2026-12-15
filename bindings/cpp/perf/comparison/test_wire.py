#!/usr/bin/env python3
"""Exercise the comparison executables over their TCP frame boundary."""
import argparse
import base64
from contextlib import contextmanager
import json
import select
import socket
import struct
import subprocess
import time
import unittest


HEADER = struct.Struct("!HI")
TIMEOUT = 5
IDENTITY_MUTATIONS = {
    "runId": "other-run",
    "cellId": "request-4096",
    "resetSeq": "0",
    "phase": "warmup",
    "clientId": 1,
    "sequence": "2",
    "correlationId": "request-1024/measured/0/2",
}


def json_bytes(value):
    return json.dumps(value, separators=(",", ":")).encode()


def payload_pattern(size):
    data = bytes((31 * n + 17 * (n // 251) + 29) % 256 for n in range(size))
    return base64.b64encode(data).decode()


def frame(body):
    return HEADER.pack(0, len(body)) + body


@contextmanager
def process(command):
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.kill()


class ComparisonWire(unittest.TestCase):
    def read_frame(self, stream):
        header = stream.read(HEADER.size)
        self.assertEqual(len(header), HEADER.size)
        flags, length = HEADER.unpack(header)
        self.assertEqual(flags, 0)
        body = stream.read(length)
        self.assertEqual(len(body), length)
        return body

    def send_fragmented(self, connection, body):
        wire = frame(body)
        for chunk in (wire[:3], wire[3:13]):
            connection.sendall(chunk)
            self.assertFalse(select.select([connection], [], [], 0.03)[0],
                             "received data before the complete frame")
        connection.sendall(wire[13:])

    def mutations(self):
        return {**IDENTITY_MUTATIONS, "payload": "!" + payload_pattern(1024)[1:]}

    def request(self, sequence):
        return dict(
            runId="binding-comparison", cellId="request-1024", resetSeq="1",
            phase="measured", clientId=0, sequence=str(sequence),
            correlationId=f"request-1024/measured/0/{sequence}", sentTicks="1",
            clockDomainId="test", returnSpotId=None, returnChannel=None,
            payload=payload_pattern(1024),
        )

    def echo(self, request):
        return dict(
            **{key: request[key] for key in IDENTITY_MUTATIONS},
            receivedTicks="1", clockDomainId="test", payload=request["payload"],
        )

    @contextmanager
    def peer_connection(self):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.settimeout(TIMEOUT)
            port = listener.getsockname()[1]
            with process([ARGS.peer, str(port), "request", "1024", "5", "1"]) as child:
                with listener.accept()[0] as connection, connection.makefile("rb") as stream:
                    connection.settimeout(TIMEOUT)
                    self.assertEqual(self.read_frame(stream), b"READY")
                    yield child, connection, stream

    @contextmanager
    def runner_connection(self):
        with process([ARGS.runner, "request", "1024", "1", "0", "1", "2000"]) as child:
            self.assertTrue(select.select([child.stdout], [], [], TIMEOUT)[0])
            endpoint = child.stdout.readline().strip()
            self.assertTrue(endpoint.startswith("tcp://127.0.0.1:"), endpoint)
            port = int(endpoint.rsplit(":", 1)[1])
            with socket.create_connection(("127.0.0.1", port), TIMEOUT) as connection:
                with connection.makefile("rb") as stream:
                    connection.sendall(frame(b"READY"))
                    yield child, connection, stream

    def test_peer_fragmented_frames_and_ascii_escapes(self):
        def alternate(body):
            return (body.replace(b"+", br"\u002b").replace(b"/", br"\u002F")
                    .replace(b"=", br"\u003d").replace(b'"runId"', br'"\u0072unId"'))

        with self.peer_connection() as (child, connection, stream):
            requests = [self.request(i) for i in range(1, 5)]
            encodings = (json_bytes(requests[0]), json_bytes(requests[1]).replace(b"+", br"\u002B"),
                         alternate(json_bytes(requests[2])), json_bytes(requests[3]))
            self.assertIn(br"\u002B", encodings[1])
            self.assertIn(br"\u002b", encodings[2])
            self.assertIn(br"\u002F", encodings[2])
            self.assertIn(br"\u003d", encodings[2])
            for request, body in zip(requests, encodings):
                self.send_fragmented(connection, body)
                reply = json.loads(self.read_frame(stream))
                for key in (*IDENTITY_MUTATIONS, "payload"):
                    self.assertEqual(reply[key], request[key])
            connection.sendall(frame(b'{"stop":true}'))
            output, error = child.communicate(timeout=TIMEOUT)
            self.assertEqual(child.returncode, 0, error)
            self.assertEqual(json.loads(output)["peerFramesTotal"], len(requests))

    def test_peer_rejects_each_mutation(self):
        for field, value in self.mutations().items():
            for spelling in (b"+", br"\u002B", br"\u002b"):
                with self.subTest(field=field, spelling=spelling):
                    with self.peer_connection() as (child, connection, _):
                        request = self.request(1)
                        request[field] = value
                        body = json_bytes(request).replace(b"+", spelling)
                        connection.sendall(frame(body))
                        _output, error = child.communicate(timeout=TIMEOUT)
                        self.assertEqual(child.returncode, 2, error)
                        self.assertIn("invalid peer request identity or payload", error)

    def test_runner_fragmented_echo_counts_completion(self):
        with self.runner_connection() as (child, connection, stream):
            request = json.loads(self.read_frame(stream))
            self.assertEqual(request["payload"], payload_pattern(1024))
            self.send_fragmented(connection, json_bytes(self.echo(request)))
            next_request = json.loads(self.read_frame(stream))
            self.assertEqual(next_request["clientId"], request["clientId"])
            self.assertEqual(int(next_request["sequence"]), int(request["sequence"]) + 1)
            time.sleep(1)
            connection.sendall(frame(json_bytes(self.echo(next_request))))
            self.assertEqual(json.loads(self.read_frame(stream)), {"stop": True})
            output, error = child.communicate(timeout=TIMEOUT)
            self.assertEqual(child.returncode, 0, error)
            result = json.loads(output)
            self.assertEqual(result["completed"], 1, result)
            self.assertEqual(result["errors"], 0, result)

    def test_runner_rejects_each_mutation_before_completion(self):
        for field, value in self.mutations().items():
            with self.subTest(field=field), self.runner_connection() as (child, connection, stream):
                request = json.loads(self.read_frame(stream))
                reply = self.echo(request)
                reply[field] = value
                connection.sendall(frame(json_bytes(reply)))
                self.assertEqual(json.loads(self.read_frame(stream)), {"stop": True})
                output, error = child.communicate(timeout=TIMEOUT)
                result = json.loads(output)
                self.assertEqual(child.returncode, 1, (result, error))
                self.assertEqual(result["completed"], 0, result)
                self.assertEqual(result["errors"], 1, result)
                self.assertIn("echo", result["firstError"], result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--peer", required=True)
    parser.add_argument("--runner", required=True)
    ARGS = parser.parse_args()
    unittest.main(argv=[__file__, "-v"])
