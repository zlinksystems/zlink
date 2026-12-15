#!/usr/bin/env python3
"""Check out one revision, build its targets and check the evidence from each cell."""

import argparse
import itertools
import json
import os
from pathlib import Path
import re
import signal
import sys
import subprocess
import tempfile

from kind6_contract import BURST, CHANNELS, RELIABLE, packet


SERVERS = ("dotnet", "java", "node", "cpp")
CONNECTORS = ("dotnet", "java", "ts", "cpp")


def cases(extended):
    for server, connector in itertools.product(SERVERS, CONNECTORS):
        yield server, connector, "tcp", connector != "ts"
        if connector == "ts":
            yield server, connector, "ws", True
        if extended and connector != "ts":
            yield server, connector, "ws", True


def check_evidence(doc, run_id, sha, server, connector, transport):
    for field, value in zip(("run", "sha", "server", "connector", "transport"),
                            (run_id, sha, server, connector, transport)):
        if doc.get(field) != value:
            raise ValueError(f"evidence identity mismatch: {field}")

    offered = [packet("U", seq, channel)
               for seq in range(BURST) for channel in CHANNELS]
    reliable = [packet("R", seq) for seq in range(RELIABLE)]
    if doc.get("submitted") != offered:
        raise ValueError("server did not accept the complete unreliable burst")
    if doc.get("reliable_submitted") != reliable:
        raise ValueError("server did not accept the complete reliable sequence")
    barrier = doc["barrier"]
    if not (
        barrier["held_seq"] == 0
        and barrier["write_started"] <= barrier["write_blocked"] < barrier["first_submit"]
        <= barrier["last_submit"] < barrier["write_released"] <= barrier["write_completed"]
        and barrier["reliable_pending_before_release"] == RELIABLE - 1
        and barrier["zero_window_send_queue"] > 0
        and 0 <= barrier["held_start"] < barrier["blocked_write_offset"]
        and 0 < barrier["blocked_write_size"]
        and barrier["blocked_write_offset"] + barrier["blocked_write_size"]
            <= barrier["held_end"] <= barrier["socket_total"]
    ):
        raise ValueError("R/0 was not held through the Core submissions with R/1 through R/5 queued")
    if doc.get("closed_cleanly") is not True or doc.get("connector_errors") != []:
        raise ValueError("connector did not finish the round trip cleanly")

    reasons = doc.get("connector_close_reasons")
    if reasons is not None and [reason.replace("_", "").lower() for reason in reasons] != ["clientclose"]:
        raise ValueError("connector did not report the explicit client close")
    if doc.get("server_errors") != []:
        raise ValueError("server reported an error before the connector closed")

    frames = doc["wire"]
    if not frames or frames[-1]["packet"] != packet("END", 0):
        raise ValueError("wire trace did not end with the reliable drain marker")
    readable = []
    for frame in frames:
        value = frame["packet"]
        if (frame["format_marker"] != 0xF2 or frame["codec"] != 1
                or frame["has_actor_slot"] is not False
                or frame["has_request_seq"] is not False):
            raise ValueError(f"unexpected marker, codec or actor slot for {value}")
        if value["stream"] == "U":
            expected = (6, value["channel"], 0, False)
            if not 0 < frame["body_bytes"] <= 890:
                raise ValueError(f"unreliable body outside 890-byte limit for {value}")
        else:
            expected = (1, None, None, False)
        observed = (frame["kind"], frame["channel"], frame["generation"], frame["compressed"])
        if expected != observed:
            raise ValueError(f"unexpected STREAM header for {value}: {observed}")
        readable.append(value)

    if readable.count(packet("END", 0)) != 1 or any(
        value["stream"] not in {"R", "U", "END"} for value in readable
    ):
        raise ValueError("unexpected frame or repeated drain marker")
    if [value for value in readable if value["stream"] == "R"] != reliable:
        raise ValueError("reliable FIFO, count or payload mismatch")
    actual = [value for value in readable if value["stream"] == "U"]
    expected = [packet("U", BURST - 1, channel) for channel in CHANNELS]
    if sorted(actual, key=lambda item: item["channel"]) != expected:
        raise ValueError("unreliable latest value, count or payload mismatch")

    # R/0 was selected before the burst; either queue may come next. While both
    # queues hold data the engine takes one from each in turn, so from there to
    # the last unreliable frame no queue appears twice in a row. Every frame on
    # the reliable queue counts, including control frames such as a server
    # heartbeat ping that the probe list above leaves out.
    order = doc["queue_order"]
    if (not order.startswith("R")
            or order.count("U") != len(CHANNELS)
            or order.count("R") < len(reliable)):
        raise ValueError(f"queue order does not hold R/0, the probes and the burst: {order}")
    window = order[1:order.rindex("U") + 1]
    if any(left == right for left, right in zip(window, window[1:])):
        raise ValueError(f"Core did not alternate the two nonempty queues: {order}")

    if doc.get("received") != readable:
        raise ValueError("connector callback order, count or decoded payload differs from wire")


def invoke(command, cwd, env, log_path, timeout):
    with log_path.open("w", encoding="utf-8") as log:
        log.write(env.get("XLANG_LOG_HEADER", "HEAD unknown") + "\n")
        log.flush()
        process = subprocess.Popen(command, cwd=cwd, env=env, start_new_session=True,
                                   stdout=log, stderr=subprocess.STDOUT)
        try:
            return process.wait(timeout)
        except (subprocess.TimeoutExpired, KeyboardInterrupt) as error:
            try:
                os.killpg(process.pid, signal.SIGTERM)
                process.wait(5)
            except subprocess.TimeoutExpired:
                pass
            except ProcessLookupError:
                pass
            finally:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()
            if isinstance(error, KeyboardInterrupt):
                raise
            return 124


def checkout(git_command, sha, source, env):
    objects = subprocess.check_output(
        [*git_command, "rev-parse", "--path-format=absolute", "--git-path", "objects"],
        text=True,
    ).strip()
    subprocess.run(["git", "init", "--quiet", "--template=", source], env=env, check=True)
    (source / ".git/objects/info/alternates").write_text(objects + "\n", encoding="utf-8")
    git = ["git", "-C", source]
    # Keep HEAD detached in the snapshot and leave the invoking worktree alone.
    for command in (["update-ref", "--no-deref", "HEAD", sha],
                    ["read-tree", "HEAD"], ["checkout-index", "--all"]):
        subprocess.run([*git, *command], env=env, check=True)


def main():
    here = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sha", nargs="?", help="local commit SHA (default: HEAD)")
    parser.add_argument("--plan", action="store_true", help="print the matrix without building")
    parser.add_argument("--extended", action="store_true", help="also exercise native connectors over WS")
    parser.add_argument("--build-only", action="store_true")
    parser.add_argument("--cell", action="append", help="select a server/connector/transport cell; may be repeated")
    parser.add_argument("--driver", type=Path, help="executable scenario adapter")
    args = parser.parse_args()
    if args.sha and not re.fullmatch(r"[0-9a-fA-F]{7,40}", args.sha):
        parser.error("sha must be a hexadecimal commit ID")

    selected = set(args.cell or ())
    rows = [row for row in cases(args.extended)
            if not selected or "/".join(row[:3]) in selected]
    if not rows:
        parser.error("cell is outside the selected matrix")
    print("| 서버 | Connector | 전송 | 결과 |", flush=True)
    print("|---|---|---|---|", flush=True)

    def output(row, result):
        print(f"| {row[0]} | {row[1]} | {row[2]} | {result} |", flush=True)

    if args.plan:
        for row in rows:
            output(row, "대상" if row[3] else "N/A (TS는 WebSocket 전용)")
        return 0

    if not any(row[3] for row in rows):
        for row in rows:
            output(row, "N/A (TS는 WebSocket 전용)")
        return 0

    driver = args.driver.resolve() if args.driver else None
    if driver and not (driver.is_file() and os.access(driver, os.X_OK)):
        parser.error("driver must be executable")
    if driver is None:
        driver = here / "kind6-driver"
    if sys.platform != "linux":
        parser.error("build and live modes require Linux or WSL")

    repo = here.parents[3]
    git_command = ["git", "-C", repo]
    git_env_keys = subprocess.check_output(
        [*git_command, "rev-parse", "--local-env-vars"], text=True
    ).splitlines()
    sha = subprocess.check_output(
        [*git_command, "rev-parse", "--verify", f"{args.sha or 'HEAD'}^{{commit}}"],
        text=True,
    ).strip()
    harness_diff = subprocess.check_output([
        *git_command, "diff", "--no-ext-diff", "--binary", sha, "--",
        ":(glob)framework/languages/*/cross-language/**",
    ])
    output_root = os.environ.get("XLANG_OUTPUT_DIR")
    if output_root:
        output_root = Path(output_root).resolve()
        output_root.mkdir(parents=True, exist_ok=True)
    run_dir = Path(tempfile.mkdtemp(prefix=f"xlang-{sha[:10]}-", dir=output_root))
    source = run_dir / "src"
    log_header = f"HEAD {sha}"
    if harness_diff:
        log_header += " + worktree diff"
        (run_dir / "worktree.diff").write_bytes(harness_diff)
    print(f"SHA {sha}\nLogs {run_dir}", file=sys.stderr, flush=True)

    env = dict(os.environ)
    for key in (*git_env_keys, "ZLINK_LIBRARY_PATH"):
        env.pop(key, None)
    checkout(git_command, sha, source, env)
    env.update(XLANG_SHA=sha, XLANG_RUN=run_dir.name, XLANG_SOURCE=str(source),
               XLANG_RUN_DIR=str(run_dir), PLAYWRIGHT_BROWSERS_PATH=str(run_dir / "chromium"),
               XLANG_LOG_HEADER=log_header)
    active = [row for row in rows if row[3]]
    needed = {server for server, _, _, _ in active}
    needed.update("node" if connector == "ts" else connector
                   for _, connector, _, _ in active)
    build = here / "build-xlang.sh"
    build_timeout = int(os.environ.get("XLANG_BUILD_TIMEOUT", "7200"))
    common = invoke(["bash", str(build), "common"], source, env, run_dir / "build-common.log", build_timeout)
    results = {}
    if common == 0:
        for language in SERVERS:
            if language in needed:
                results[language] = invoke(["bash", str(build), language], source, env,
                                           run_dir / f"build-{language}.log", build_timeout)

    incomplete = False
    for row in rows:
        server, connector, transport, supported = row
        if not supported:
            output(row, "N/A (TS는 WebSocket 전용)")
            continue
        client_build = "node" if connector == "ts" else connector
        if common or results[server] or results[client_build]:
            output(row, "BLOCKED (빌드 로그 참조)")
            incomplete = True
            continue
        if args.build_only:
            output(row, "BUILT (왕복 미실행)")
            continue
        cell_dir = run_dir / "-".join(row[:3])
        cell_dir.mkdir()
        code = invoke([str(driver), server, connector, transport, str(cell_dir)],
                      source, env, cell_dir / "driver.log",
                      int(os.environ.get("XLANG_CELL_TIMEOUT", "120")))
        try:
            if code:
                raise ValueError(f"adapter exit {code}")
            evidence = json.loads((cell_dir / "evidence.json").read_text(encoding="utf-8"))
            check_evidence(evidence, run_dir.name, sha, server, connector, transport)
        except (OSError, ValueError, KeyError, TypeError) as error:
            output(row, "FAIL (verdict.txt 참조)")
            (cell_dir / "verdict.txt").write_text(f"{error}\n", encoding="utf-8")
            incomplete = True
        else:
            output(row, "PASS")
    return int(incomplete)


if __name__ == "__main__":
    raise SystemExit(main())
