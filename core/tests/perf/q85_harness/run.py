#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import uuid


PORT = 45183
PROFILES = {
    "base": ("delay", "0ms"),
    "l1": ("loss", "1%"),
    "l5": ("loss", "5%"),
    "d": ("delay", "20ms", "5ms"),
    "l1d": ("delay", "20ms", "5ms", "loss", "1%"),
    "l5d": ("delay", "20ms", "5ms", "loss", "5%"),
}
DIRECTIONS = {"server": ("10:", "src_port"), "client": ("20:", "dst_port")}


def command(*args, **kwargs):
    return subprocess.run(args, check=True, text=True, **kwargs)


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def digest(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def monotonic_us():
    return time.monotonic_ns() // 1000


def wait_until_us(deadline):
    while (remaining := deadline - monotonic_us()) > 0:
        time.sleep(remaining / 1_000_000)


def wait_files(output, names, processes, timeout):
    deadline = time.monotonic() + timeout
    while not all((output / name).exists() for name in names):
        for role, process in processes.items():
            if (code := process.poll()) is not None:
                raise RuntimeError(f"{role} exited with {code}; see {output / (role + '.log')}")
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{output}: waiting for {names}")
        time.sleep(0.005)


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def configure_netem():
    command("ethtool", "-K", "lo", "gro", "off", "gso", "off", "tso", "off",
            "tx-udp-segmentation", "off")
    command("tc", "qdisc", "add", "dev", "lo", "root", "handle", "1:", "prio",
            "bands", "3", "priomap", *(["2"] * 16))
    for band, (handle, port_match) in enumerate(DIRECTIONS.values(), start=1):
        classid = f"1:{band}"
        command("tc", "qdisc", "add", "dev", "lo", "parent", classid,
                "handle", handle, "netem", *PROFILES["base"])
        command("tc", "filter", "add", "dev", "lo", "parent", "1:", "protocol", "ip",
                "prio", str(band), "flower", "ip_proto", "udp", port_match, str(PORT),
                "classid", classid)


def apply_profile(profile):
    for band, (handle, _) in enumerate(DIRECTIONS.values(), start=1):
        command("tc", "qdisc", "change", "dev", "lo", "parent", f"1:{band}",
                "handle", handle, "netem", *PROFILES[profile])


def snapshot(output, name):
    before = monotonic_us()
    result = command("tc", "-s", "-j", "qdisc", "show", "dev", "lo", capture_output=True)
    timestamp = (before + monotonic_us()) // 2
    counters = json.loads(result.stdout)
    write_json(output / f"tc-{name}.json", {"monotonic_us": timestamp, "qdisc": counters})
    return timestamp, {row["handle"]: row for row in counters}


def run_round(args):
    # Round mode is launched only inside a private container network namespace.
    output = args.output
    configure_netem()
    (output / "filters.json").write_text(command(
        "tc", "-s", "-j", "filter", "show", "dev", "lo", "parent", "1:",
        capture_output=True).stdout)
    (output / "offloads.txt").write_text(command("ethtool", "-k", "lo", capture_output=True).stdout)
    binaries = args.binaries / args.system
    hashes = {name: digest(binaries / name) for name in ("q85_server", "q85_client", "libzlink.so.0")}
    with tempfile.TemporaryDirectory(prefix="q85-tls-") as temporary, ExitStack() as stack:
        cert = str(Path(temporary, "cert.pem"))
        key = str(Path(temporary, "key.pem"))
        if args.system == "quic":
            command("openssl", "req", "-new", "-x509", "-newkey", "ec",
                    "-pkeyopt", "ec_paramgen_curve:P-256", "-noenc", "-days", "1",
                    "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
                    "-keyout", key, "-out", cert, capture_output=True)
        processes = {}
        for role, cpu in (("server", "8"), ("client", "16")):
            log = stack.enter_context((output / f"{role}.log").open("w"))
            process = subprocess.Popen(
                ["taskset", "-c", cpu, str(binaries / f"q85_{role}"), str(PORT),
                 str(args.hz), str(args.seconds), str(output), cert, key],
                stdout=log, stderr=subprocess.STDOUT)
            stack.callback(stop, process)
            processes[role] = process
            if role == "server":
                wait_files(output, ["server.bound"], processes, 5)
        wait_files(output, ["server.ready", "client.ready"], processes, 13)
        # V3 and V4 measure established traffic. Wait for the reliable probe
        # before introducing loss and delay, and leave its ACKs off the send window.
        apply_profile(args.profile)
        # Use the same counter sampling offset at both window edges.
        start = monotonic_us() + 350_000
        end = start + args.seconds * 1_000_000
        temporary_gate = output / "start-us.tmp"
        temporary_gate.write_text(str(start) + "\n")
        temporary_gate.replace(output / "start-us")
        wait_until_us(start - 2_000)
        before_us, before = snapshot(output, "start")
        wait_until_us(end - 2_000)
        after_us, after = snapshot(output, "end")
        wait_files(output, ["server.done", "client.done"], processes, 6)
        snapshot(output, "drained")
        (output / "close").touch()
        for role, process in processes.items():
            if (code := process.wait(timeout=6)) != 0:
                raise RuntimeError(f"{role} exited with {code}; see {output / (role + '.log')}")

    write_json(output / "run.json", {
        "system": args.system, "profile": args.profile, "round": args.number,
        "hz": args.hz, "seconds": args.seconds, "start_us": start, "end_us": end,
        "counter_start_us": before_us, "counter_end_us": after_us,
        "source_sha": (binaries / "source-sha").read_text().strip(),
        "binary_sha256": hashes,
        "directions": {
            side: {key: after[handle][key] - before[handle][key] for key in ("packets", "drops")}
            for side, (handle, _) in DIRECTIONS.items()
        },
    })


def run_matrix(args):
    args.output.mkdir(parents=True)
    image = command("docker", "image", "inspect", "--format", "{{.Id}}", args.image,
                    capture_output=True).stdout.strip()
    (args.output / "image-id").write_text(image + "\n")
    profiles = args.profiles or list(PROFILES)
    if args.matrix == "pilot":
        rounds = [("v3", 1, 60, p) for p in ("base", "l5", "l5d")]
        rounds += [("v4", 1, hz, "base") for hz in (20, 60)]
        seconds = 10
    else:
        if args.seconds <= 0 or args.rounds <= 0:
            raise ValueError("seconds and rounds must be positive")
        if args.matrix == "v4":
            # V4 varies one input at a time: send rate only, base profile.
            rounds = [("v4", n, hz, "base") for n in range(1, args.rounds + 1) for hz in (20, 60)]
        else:
            rounds = [("v3", n, 60, p) for n in range(1, args.rounds + 1) for p in profiles]
        seconds = args.seconds

    script = Path(__file__).resolve()
    matrix_start = time.monotonic()
    with (args.output / "timing.csv").open("w", buffering=1) as timings:
        timings.write("round_dir,wall_seconds\n")
        for index, (check, number, hz, profile) in enumerate(rounds):
            systems = args.systems if index % 2 == 0 else args.systems[::-1]
            for system in systems:
                name = f"{check}-{number:02d}-{profile}-{hz}hz-{system}"
                print(name, flush=True)
                output = args.output / name
                output.mkdir()
                container = f"q85v3h-{uuid.uuid4().hex[:12]}"
                (output / "uptime-before.txt").write_text(command("uptime", capture_output=True).stdout)
                before = time.monotonic()
                try:
                    with (output / "round.log").open("w") as log:
                        command("docker", "run", "--rm", "--init", "--name", container,
                                "--network", "none", "--cap-add", "NET_ADMIN",
                                "--user", "0:0",
                                "--mount", f"type=bind,src={output},dst=/out",
                                "--mount", f"type=bind,src={args.binaries},dst=/binaries,readonly",
                                "--mount", f"type=bind,src={script},dst=/run.py,readonly",
                                image, "python3", "/run.py", "round", "--binaries", "/binaries",
                                "--output", "/out", "--system", system, "--profile", profile,
                                "--number", str(number), "--hz", str(hz), "--seconds", str(seconds),
                                timeout=seconds + 40, stdout=log, stderr=subprocess.STDOUT)
                finally:
                    if subprocess.run(["docker", "container", "inspect", container],
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
                        command("docker", "rm", "-f", container, stdout=subprocess.DEVNULL)
                    timings.write(f"{name},{time.monotonic() - before:.3f}\n")
                    (output / "uptime-after.txt").write_text(command("uptime", capture_output=True).stdout)
    (args.output / "wall-seconds").write_text(f"{time.monotonic() - matrix_start:.3f}\n")


def absolute_path(text):
    value = Path(text)
    if not value.is_absolute():
        raise argparse.ArgumentTypeError("expected absolute path")
    return value


def main():
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="action", required=True)
    matrix = subparsers.add_parser("matrix")
    matrix.add_argument("--matrix", choices=("pilot", "v3", "v4"), required=True)
    matrix.add_argument("--image", default="q85v3h-runner")
    matrix.add_argument("--seconds", type=int, default=60)
    matrix.add_argument("--rounds", type=int, default=10)
    matrix.add_argument("--profiles", nargs="+", choices=PROFILES)
    matrix.add_argument("--systems", nargs="+", choices=("yojimbo", "quic"), default=["yojimbo", "quic"])
    trial = subparsers.add_parser("round", help=argparse.SUPPRESS)
    trial.add_argument("--system", choices=("yojimbo", "quic"), required=True)
    trial.add_argument("--profile", choices=PROFILES, required=True)
    for name in ("hz", "seconds", "number"):
        trial.add_argument("--" + name, type=int, required=True)
    for subparser in (matrix, trial):
        subparser.add_argument("--binaries", type=absolute_path, required=True)
        subparser.add_argument("--output", type=absolute_path, required=True)
    args = parser.parse_args()
    if args.action == "round":
        # A normal host invocation must never install qdiscs on its loopback.
        if not Path("/.dockerenv").is_file() or set(os.listdir("/sys/class/net")) != {"lo"}:
            parser.error("round requires a Docker container with --network none")
        run_round(args)
    else:
        run_matrix(args)


if __name__ == "__main__":
    main()
