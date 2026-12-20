"""Connect the public fixtures through an observed loopback byte relay."""

import asyncio
from contextlib import AsyncExitStack
from dataclasses import dataclass
import errno
import json
import os
from pathlib import Path
import socket
import struct
import sys
import time
import uuid

from kind6_contract import BURST, CHANNELS, RELIABLE, packet


PADDING = 8 * 1024 * 1024
LIMIT = 32 * 1024 * 1024
TIMEOUT = 25
# framework/doc/framework/common/spec/stream-connector/32-stream-connector.ko.md:330-339
CONTROL_FRAME_KINDS = frozenset({5})


@dataclass
class Write:
    start: int
    finish: int
    requested: int
    result: int
    error: int
    offset: int

    @property
    def end(self):
        return self.offset + max(self.result, 0)


def writes(path):
    offset = 0
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        write = Write(*map(int, line.split()), offset)
        offset = write.end
        yield write


def zero_window_send_queue(server_port, relay_port):
    # Linux /proc/net/tcp writes IPv4 addresses in host byte order.
    loopback = int.from_bytes(socket.inet_aton("127.0.0.1"), sys.byteorder)
    local = f"{loopback:08X}:{server_port:04X}"
    remote = f"{loopback:08X}:{relay_port:04X}"
    for line in Path("/proc/net/tcp").read_text().splitlines()[1:]:
        _, source, destination, state, queues, timer, *_ = line.split()
        if (source, destination, state) == (local, remote, "01"):
            # Timer 04 is the zero-window probe for an established connection.
            return int(queues.split(":")[0], 16) if timer.startswith("04:") else 0
    return 0


def unpack_value(value):
    prefix = "R/-/0"
    if value.startswith(prefix) and value != prefix:
        if value != prefix + "x" * PADDING:
            raise ValueError("R/0 padding differs")
        value = prefix
    elif value == prefix:
        raise ValueError("R/0 arrived without padding")
    stream, token, seq = value.split("/")
    return {"stream": stream, "seq": int(seq),
            "channel": None if token == "-" else int(token), "value": value}


def stream_bytes(data, transport):
    """Return STREAM bytes and their mapping to offsets in the TCP capture."""
    if transport == "tcp":
        return data, [(0, len(data), 0)]
    handshake = data.find(b"\r\n\r\n")
    if handshake == -1:
        raise ValueError("missing WebSocket upgrade")
    cursor = handshake + 4
    chunks = []
    offsets = []
    offset = 0
    while cursor < len(data):
        opcode, size = data[cursor:cursor + 2]
        cursor += 2
        if opcode & 0x70 or size & 0x80:
            raise ValueError("unexpected server WebSocket flags")
        if size in (126, 127):
            width = 2 if size == 126 else 8
            size = int.from_bytes(data[cursor:cursor + width], "big")
            cursor += width
        if cursor + size > len(data):
            raise ValueError("truncated WebSocket frame")
        if opcode & 0x0F in (0, 2):
            chunks.append(data[cursor:cursor + size])
            offsets.append((offset, offset + size, cursor))
            offset += size
        elif opcode & 0x0F not in (8, 9, 10):
            raise ValueError("unexpected WebSocket opcode")
        cursor += size
    return b"".join(chunks), offsets


def decode_wire(raw, transport):
    data, locations = stream_bytes(raw, transport)
    cursor = 0
    frames = []
    held = None
    # Core alternates its reliable and unreliable queues, not packet names: a
    # control frame (server heartbeat ping, echo reply) takes a reliable turn too.
    queue_order = []

    def raw_at(position):
        return next(raw_offset + position - start for start, end, raw_offset in locations
                    if start < position <= end)

    while cursor < len(data):
        frame_at = cursor
        header_size, payload_size = struct.unpack_from("!HI", data, cursor)
        header_at = cursor + 6
        payload_at = header_at + header_size
        cursor = payload_at + payload_size
        if header_size < 5 or cursor > len(data):
            raise ValueError("truncated STREAM frame")
        header = data[header_at:payload_at]
        marker, kind, codec, flags = header[:4]
        channel, generation = struct.unpack_from("!BH", header, 4) if kind == 6 else (None, None)
        name_at = 4 + (3 if kind == 6 else 0) + (8 if flags & 1 else 0)
        name = header[name_at + 1:name_at + 1 + header[name_at]].decode()
        if name != "Kind6Probe":
            # Kind 3 with an empty name is the reply to the fixture's echo request.
            if kind not in CONTROL_FRAME_KINDS and (kind != 3 or name):
                raise ValueError(f"unexpected control frame: kind {kind}, name {name!r}")
            if held is not None and queue_order[-1:] != ["END"]:
                queue_order.append("R")
            continue
        value = unpack_value(json.loads(data[payload_at:cursor])["value"])
        if value["stream"] == "END" or (held is None and value != packet("R", 0)):
            if held is not None and queue_order[-1:] != ["END"]:
                queue_order.append("END")
        else:
            queue_order.append("U" if kind == 6 else "R")
        if value == packet("R", 0):
            if held is not None:
                raise ValueError("repeated R/0")
            held = raw_at(frame_at + 1) - 1, raw_at(cursor)
        frames.append(dict(packet=value, format_marker=marker, kind=kind, codec=codec,
                           compressed=bool(flags & 4), has_actor_slot=bool(flags & 32),
                           has_request_seq=bool(flags & 1), channel=channel,
                           generation=generation, body_bytes=header_size + payload_size))
    if held is None:
        raise ValueError("R/0 absent from the wire")
    return frames, held, "".join(item for item in queue_order if item != "END")


def prove_barrier(trace, blocked, blocked_at, send_queue, first_submit, last_submit,
                  release, held, capture_size, reliable_pending):
    held_start, held_end = held
    pre_release = [write for write in trace if write.start < release and write.end > held_start]
    completion = next((write for write in trace if write.end >= held_end), None)
    unaccepted = blocked.offset + blocked.requested - blocked.end
    if not (held_start <= blocked.offset and held_start < blocked.end
            and 0 < unaccepted and blocked.end + unaccepted <= held_end
            and blocked.finish <= blocked_at < first_submit):
        raise ValueError("blocked socket write did not belong entirely to R/0")
    if (not pre_release
            or any(write.offset + write.requested > held_end or write.end > blocked.end
                   for write in pre_release)
            or completion is None or completion.start <= release or trace[-1].end != capture_size):
        raise ValueError("write trace does not prove R/0 remained blocked until relay release")
    return dict(held_seq=0, write_started=pre_release[0].start,
                write_blocked=blocked_at, first_submit=first_submit, last_submit=last_submit,
                write_released=release, write_completed=completion.finish,
                reliable_pending_before_release=reliable_pending,
                blocked_write_offset=blocked.end, blocked_write_size=unaccepted,
                zero_window_send_queue=send_queue,
                held_start=held_start, held_end=held_end, socket_total=trace[-1].end)


class Adapter:
    def __init__(self, process):
        self.process = process
        self.received = []
        self.errors = []
        self.closed = []
        self.events = asyncio.Queue()
        self.reader = asyncio.create_task(self.read())

    async def read(self):
        try:
            await self.read_events()
        except (UnicodeError, ValueError) as error:
            await self.events.put(("ERROR", str(error)))
            raise

    async def read_events(self):
        while data := await self.process.stdout.readline():
            event, _, value = data.decode().rstrip("\r\n").partition("\t")
            if event == "PUSH":
                self.received.append(unpack_value(value))
            elif event == "ERROR":
                self.errors.append((time.monotonic_ns(), value))
            elif event == "CLOSED":
                self.closed.append(value)
            await self.events.put((event, value))
        await self.events.put(("EOF", ""))

    async def command(self, *fields):
        self.process.stdin.write(("\t".join(map(str, fields)) + "\n").encode())
        await self.process.stdin.drain()

    async def expect(self, event, value=None):
        while True:
            got, observed = await asyncio.wait_for(self.events.get(), TIMEOUT)
            if got in ("EOF", "ERROR"):
                raise ValueError(f"fixture ended while waiting for {event}: {got} {observed}")
            if got == event and (value is None or observed == value):
                return
            if got not in ("PUSH", "CLOSED"):
                raise ValueError(f"unexpected fixture event {got}, expected {event}")

    async def finish(self):
        await asyncio.wait_for(self.reader, TIMEOUT)
        if await asyncio.wait_for(self.process.wait(), TIMEOUT):
            raise ValueError("fixture process failed")

    async def stop(self):
        if self.process.returncode is None:
            self.process.terminate()
            try:
                await asyncio.wait_for(self.process.wait(), 3)
            except asyncio.TimeoutError:
                self.process.kill()
                await self.process.wait()
        self.reader.cancel()
        await asyncio.gather(self.reader, return_exceptions=True)


def commands(language, role, endpoint):
    source = Path(os.environ["XLANG_SOURCE"])
    run = Path(os.environ["XLANG_RUN_DIR"])
    base = source / "framework/languages"
    if language == "dotnet":
        return ["dotnet", str(run / "driver-dotnet/Kind6.dll"), role, endpoint]
    if language == "java":
        launcher = base / "java/cross-language/Host/build/install/zlink-cross-language-host/bin/zlink-cross-language-host"
        return [str(launcher), role, endpoint]
    if language == "cpp":
        return [str(run / "cpp/zlink_kind6"), role, endpoint]
    script = "kind6-browser.mjs" if language == "ts" else "kind6-server.cjs"
    return ["node", str(base / "node/cross-language" / script), endpoint]


async def launch(stack, language, role, endpoint, cell, env):
    log = stack.enter_context((cell / f"{role}.log").open("wb"))
    log.write((env.get("XLANG_LOG_HEADER", "HEAD unknown") + "\n").encode())
    log.flush()
    process = await asyncio.create_subprocess_exec(
        *commands(language, role, endpoint), env=env, limit=LIMIT, cwd=cell,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=log)
    adapter = Adapter(process)
    stack.push_async_callback(adapter.stop)
    await adapter.expect("READY")
    return adapter


async def relay(reader, writer, capture=None):
    while chunk := await reader.read(65536):
        if capture is not None:
            capture.write(chunk)
        writer.write(chunk)
        await writer.drain()
    if writer.can_write_eof():
        writer.write_eof()


def port(sock):
    return sock.getsockname()[1]


async def scenario(server_lang, connector_lang, transport, cell):
    if transport not in ("tcp", "ws"):
        raise ValueError("TLS/WSS need a plaintext observation point")
    run = Path(os.environ["XLANG_RUN_DIR"])
    env = dict(os.environ)
    observation = cell / "write.trace"
    async with AsyncExitStack() as stack:
        backend = stack.enter_context(socket.socket())
        backend.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
        backend.bind(("127.0.0.1", 0))
        relay_port = port(backend)
        backend.setblocking(False)
        # Reserve the server's address until immediately before its bind.
        with socket.socket() as server_address:
            server_address.bind(("127.0.0.1", 0))
            server_port = port(server_address)
        interposed = dict(env, LD_PRELOAD=str(run / "observe-write.so"),
                          XLANG_WRITE_TRACE=str(observation), XLANG_TRACE_PEER=str(relay_port))
        server = await launch(stack, server_lang, "server",
                              f"{transport}://127.0.0.1:{server_port}", cell, interposed)
        loop = asyncio.get_running_loop()
        await loop.sock_connect(backend, ("127.0.0.1", server_port))
        up_reader, up_writer = await asyncio.open_connection(sock=backend)
        stack.callback(up_writer.close)
        connected = loop.create_future()

        def accept(reader, writer):
            if not connected.done():
                connected.set_result((reader, writer))
            else:
                writer.close()

        listener = await asyncio.start_server(accept, "127.0.0.1", 0)
        await stack.enter_async_context(listener)
        client_launch = asyncio.create_task(launch(
            stack, connector_lang, "client",
            f"{transport}://127.0.0.1:{port(listener.sockets[0])}", cell, env))
        stack.callback(client_launch.cancel)
        completed, _ = await asyncio.wait((client_launch, connected), timeout=TIMEOUT,
                                          return_when=asyncio.FIRST_COMPLETED)
        if client_launch in completed:
            client_launch.result()
        elif not completed:
            raise TimeoutError("connector never opened the relay connection")
        down_reader, down_writer = await asyncio.wait_for(connected, TIMEOUT)
        stack.callback(down_writer.close)
        capture = stack.enter_context((cell / "server.bin").open("w+b"))
        client_probe = (server_lang, connector_lang, transport) == ("cpp", "cpp", "tcp")
        client_capture = (stack.enter_context((cell / "client.bin").open("w+b"))
                          if client_probe else None)
        downstream = asyncio.create_task(relay(up_reader, down_writer, capture))
        upstream = asyncio.create_task(relay(down_reader, up_writer, client_capture))
        stack.callback(downstream.cancel)
        stack.callback(upstream.cancel)
        client = await client_launch

        async def echo(label):
            nonce = f"{label}-{uuid.uuid4().hex}"
            await client.command("ECHO", nonce)
            await client.expect("ECHO", nonce)

        async def submit(value, padding=0):
            channel = value["channel"]
            await server.command("SEND", "-" if channel is None else channel, value["value"], padding)
            await server.expect("ACCEPT", value["value"])
            return time.monotonic_ns()

        if client_probe:
            await client.command("SEND_UNRELIABLE", "cpp-client")
            await server.expect("CLIENT_PUSH", "cpp-client")
            client_capture.seek(0)
            header_size, body_size = struct.unpack("!HI", client_capture.read(6))
            header = client_capture.read(header_size)
            if (header != b"\xf2\x06\x01\x00\xff\x00\x00\x10Kind6ClientProbe"
                    or json.loads(client_capture.read(body_size)) != {"value": "cpp-client"}):
                raise ValueError("C++ connector did not send the expected kind 6 packet")
            client_capture.seek(0, os.SEEK_END)
        await echo("hello")
        mark = time.monotonic_ns()
        up_writer.transport.pause_reading()
        reliable = [packet("R", seq) for seq in range(RELIABLE)]
        await submit(reliable[0], PADDING)

        async def wait_for_block():
            while True:
                queue = zero_window_send_queue(server_port, relay_port)
                if queue:
                    trace = list(writes(observation))
                    if trace:
                        last = trace[-1]
                        if last.start > mark and (last.error == errno.EAGAIN
                                                  or 0 < last.result < last.requested):
                            return last, time.monotonic_ns(), queue
                await asyncio.sleep(0.01)

        blocked, blocked_at, send_queue = await asyncio.wait_for(wait_for_block(), TIMEOUT)
        for value in reliable[1:]:
            await submit(value)
        offered = [packet("U", seq, channel) for seq in range(BURST) for channel in CHANNELS]
        times = [await submit(value) for value in offered]
        release = time.monotonic_ns()
        up_writer.transport.resume_reading()
        for index in range(RELIABLE + len(CHANNELS)):
            await client.expect("PUSH")
        await echo("ack")
        end = packet("END", 0)
        await submit(end)
        await client.expect("PUSH", end["value"])
        await echo("drain")
        # The connector closes itself once the ordered drain reply has arrived.
        close_started = time.monotonic_ns()
        await client.command("CLOSE")
        await client.finish()
        await server.command("CLOSE")
        await server.finish()
        await asyncio.wait_for(asyncio.gather(upstream, downstream), TIMEOUT)
        capture.seek(0)
        raw = capture.read()
        frames, held, queue_order = decode_wire(raw, transport)
        barrier = prove_barrier(list(writes(observation)), blocked, blocked_at, send_queue,
                                times[0], times[-1], release, held, len(raw), len(reliable) - 1)
        return dict(run=env["XLANG_RUN"], sha=env["XLANG_SHA"], server=server_lang,
                    connector=connector_lang, transport=transport, submitted=offered,
                    reliable_submitted=reliable, barrier=barrier, wire=frames,
                    queue_order=queue_order,
                    received=client.received,
                    connector_errors=[error for _, error in client.errors],
                    connector_close_reasons=client.closed,
                    server_errors=[error for when, error in server.errors if when < close_started],
                    server_teardown_events=[error for when, error in server.errors if when >= close_started],
                    closed_cleanly=len(client.closed) == 1 and
                    client.closed[0].replace("_", "").lower() == "clientclose")


if __name__ == "__main__":
    server, connector, transport, path = sys.argv[1:]
    cell_dir = Path(path)
    result = asyncio.run(scenario(server, connector, transport, cell_dir))
    (cell_dir / "evidence.json").write_text(json.dumps(result, indent=2) + "\n")
