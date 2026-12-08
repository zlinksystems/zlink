import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import perf_report


SOCKET_OPTIONS_CSV = """PAIR,tcp,64,1,SOCKET_OPTIONS,sender,0,0,1024
PAIR,tcp,64,1,SOCKET_OPTIONS,receiver,0,0,1024
PAIR,tcp,64,2,SOCKET_OPTIONS,sender,0,0,1024
PAIR,tcp,64,2,SOCKET_OPTIONS,receiver,0,0,1024
DEALER_ROUTER_REQREP,inproc,4096,1,SOCKET_OPTIONS,sender,12,24,466
"""

SOCKET_OPTIONS_HEADER = """## Socket Options

| Pattern | Transport | Size(B) | Run | Role | SNDHWM | RCVHWM | Batch |
| --- | --- | --- | --- | --- | --- | --- | --- |"""

SOCKET_OPTIONS_SECTION = f"""{SOCKET_OPTIONS_HEADER}
| PAIR | tcp | 64 | 1 | sender | 0 | 0 | 1024 |
| PAIR | tcp | 64 | 1 | receiver | 0 | 0 | 1024 |
| PAIR | tcp | 64 | 2 | sender | 0 | 0 | 1024 |
| PAIR | tcp | 64 | 2 | receiver | 0 | 0 | 1024 |
| DEALER_ROUTER_REQREP | inproc | 4096 | 1 | sender | 12 | 24 | 466 |"""

SOCKET_OPTIONS_DIAGNOSTIC = SOCKET_OPTIONS_SECTION.replace(
    "## Socket Options\n\n",
    "## Socket Options\n\n- diagnostic: manual socket overrides allowed\n\n",
)

EFFECTIVE_OPTIONS = """- lang: rust
- suite: single
- runs: 2
- duration_seconds: 5
- timeout_seconds: 30
- io_threads: 1
- hwm: 0
- sndhwm: 0
- rcvhwm: 0
- sndbuf: -1
- rcvbuf: -1
- sndtimeo_ms: 200
- rcvtimeo_ms: 200
- batch: §1.1.3
- warmup_ms: 1234
- pin_cpu: 0
- patterns: PAIR,DEALER_ROUTER_REQREP
- transports: tcp,inproc
- msg_sizes: 64,4096"""


@pytest.fixture
def single_report_inputs(tmp_path):
    socket_options = tmp_path / "socket-options.csv"
    socket_options.write_text(SOCKET_OPTIONS_CSV, encoding="utf-8")
    metrics = tmp_path / "metrics.csv"
    metrics.write_text(
        "".join(
            f"PAIR,tcp,64,{run},{metric},1.0\n"
            for run in (1, 2)
            for metric in perf_report.REQUIRED_METRICS
        ),
        encoding="utf-8",
    )
    cases = tmp_path / "cases.csv"
    cases.write_text(
        "PAIR,tcp,64,success,\nDEALER_ROUTER_REQREP,inproc,4096,fail,timeout\n",
        encoding="utf-8",
    )
    report = tmp_path / "report.txt"
    args = [
        "render-single",
        "--metrics", str(metrics),
        "--cases", str(cases),
        "--report", str(report),
        "--patterns", "PAIR,DEALER_ROUTER_REQREP",
        "--transports", "tcp,inproc",
        "--msg-sizes", "64,4096",
        "--runs", "2",
        "--duration", "5",
        "--warmup-ms", "1234",
        "--socket-options", str(socket_options),
        "--lang", "rust",
        "--sndtimeo-ms", "200",
        "--rcvtimeo-ms", "200",
    ]
    return args, report, socket_options


def test_render_single_report_v3_golden(single_report_inputs, capsys):
    args, report, _ = single_report_inputs
    with pytest.raises(SystemExit) as result:
        perf_report.main(args + ["--allow-manual-socket-overrides"])
    assert result.value.code == 1

    rendered = report.read_text(encoding="utf-8")
    assert capsys.readouterr().out == rendered
    assert rendered.split("## Effective Options (start)\n", 1)[1].split(
        "\n## PATTERN:", 1
    )[0] == EFFECTIVE_OPTIONS
    assert rendered.split("## Failures\n", 1)[1].split("\n## Result Data", 1)[0] == (
        "- DEALER_ROUTER_REQREP current inproc 4096B: timeout\n\n"
        f"{SOCKET_OPTIONS_DIAGNOSTIC}\n\n"
        f"## Effective Options (result)\n{EFFECTIVE_OPTIONS}\n"
    )
    assert "auto-hwm" not in rendered.lower()


def test_render_single_socket_options_section(single_report_inputs, capsys):
    _, _, socket_options = single_report_inputs
    perf_report.main([
        "single-socket-options",
        "--socket-options", str(socket_options),
        "--allow-manual-socket-overrides",
    ])
    assert capsys.readouterr().out == SOCKET_OPTIONS_DIAGNOSTIC + "\n"


def test_render_single_report_accepts_effective_overrides(
    single_report_inputs,
):
    args, report, _ = single_report_inputs
    with pytest.raises(SystemExit) as result:
        perf_report.main(args + [
            "--allow-manual-socket-overrides",
            "--batch", "8",
            "--hwm", "30",
            "--send-hwm", "0",
            "--buf", "4096",
            "--rcvbuf", "8192",
            "--pin-cpu", "1",
        ])
    assert result.value.code == 1

    rendered = report.read_text(encoding="utf-8")
    assert f"{SOCKET_OPTIONS_DIAGNOSTIC}\n\n## Effective Options (result)" in rendered
    for item in (
        "- batch: 8",
        "- hwm: 30",
        "- sndhwm: 0",
        "- rcvhwm: 30",
        "- sndbuf: 4096",
        "- rcvbuf: 8192",
        "- pin_cpu: 1",
    ):
        assert rendered.splitlines().count(item) == 2


@pytest.mark.parametrize("sndhwm,rcvhwm", [(12, 0), (0, 24)])
@pytest.mark.parametrize("command", ["render-single", "single-socket-options"])
def test_rejects_nonzero_hwm(single_report_inputs, capsys, command, sndhwm, rcvhwm):
    args, report, socket_options = single_report_inputs
    socket_options.write_text(
        SOCKET_OPTIONS_CSV.replace("sender,12,24,466", f"sender,{sndhwm},{rcvhwm},466"),
        encoding="utf-8",
    )
    if command == "single-socket-options":
        args = [command, "--socket-options", str(socket_options)]
    with pytest.raises(SystemExit) as result:
        perf_report.main(args)
    assert result.value.code == 2
    captured = capsys.readouterr()
    assert "nonzero HWM" in captured.err
    assert not captured.out
    assert not report.exists()


@pytest.mark.parametrize("status", ["success", "ok", "complete"])
@pytest.mark.parametrize("missing", ["run", "role", "combination"])
def test_rejects_missing_socket_options(single_report_inputs, capsys, status, missing):
    args, report, socket_options = single_report_inputs
    cases = Path(args[args.index("--cases") + 1])
    cases.write_text(f"PAIR,tcp,64,{status},\n", encoding="utf-8")
    present = {
        "run": ["PAIR,tcp,64,1,SOCKET_OPTIONS,sender,0,0,1024",
                "PAIR,tcp,64,1,SOCKET_OPTIONS,receiver,0,0,1024"],
        "role": SOCKET_OPTIONS_CSV.splitlines()[:3],
        "combination": ["PAIR,inproc,64,1,SOCKET_OPTIONS,sender,0,0,1024"],
    }
    socket_options.write_text("\n".join(present[missing]) + "\n", encoding="utf-8")
    with pytest.raises(SystemExit) as result:
        perf_report.main(args + ["--allow-manual-socket-overrides"])
    assert result.value.code == 2
    captured = capsys.readouterr()
    assert "missing SOCKET_OPTIONS" in captured.err
    assert "PAIR,tcp,64" in captured.err
    assert not captured.out
    assert not report.exists()


@pytest.mark.parametrize("target", ["cases", "socket-options", "standalone"])
def test_rejects_empty_input(single_report_inputs, capsys, target):
    args, report, socket_options = single_report_inputs
    if target == "cases":
        Path(args[args.index("--cases") + 1]).write_text("", encoding="utf-8")
    else:
        socket_options.write_text("\n", encoding="utf-8")
    if target == "standalone":
        args = ["single-socket-options", "--socket-options", str(socket_options)]
    with pytest.raises(SystemExit) as result:
        perf_report.main(args)
    assert result.value.code == 2
    captured = capsys.readouterr()
    assert "empty" in captured.err
    assert not captured.out
    assert not report.exists()


@pytest.mark.parametrize("status,exit_code", [("UNSUPPORTED", 0), ("fail", 1)])
def test_unsuccessful_cases_may_have_no_socket_rows(single_report_inputs, status, exit_code):
    args, report, socket_options = single_report_inputs
    Path(args[args.index("--cases") + 1]).write_text(
        f"PAIR,tcp,64,{status},reason\n", encoding="utf-8"
    )
    Path(args[args.index("--metrics") + 1]).write_text("", encoding="utf-8")
    socket_options.write_text("", encoding="utf-8")
    with pytest.raises(SystemExit) as result:
        perf_report.main(args)
    assert result.value.code == exit_code
    rendered = report.read_text(encoding="utf-8")
    assert f"{SOCKET_OPTIONS_HEADER}\n\n## Effective Options (result)" in rendered


def test_socket_options_escapes_pipes(single_report_inputs, capsys):
    _, _, socket_options = single_report_inputs
    socket_options.write_text(
        "PAIR|TEST,tcp|test,64,1,SOCKET_OPTIONS,sender,0,0,1024\n", encoding="utf-8"
    )
    perf_report.main(["single-socket-options", "--socket-options", str(socket_options)])
    assert capsys.readouterr().out.splitlines()[-1] == (
        r"| PAIR\|TEST | tcp\|test | 64 | 1 | sender | 0 | 0 | 1024 |"
    )


def test_legacy_single_auto_hwm_keeps_empty_table(capsys):
    perf_report.main(["single-auto-hwm", "--patterns", "PAIR", "--msg-sizes", "64"])
    assert capsys.readouterr().out == SOCKET_OPTIONS_HEADER + "\n"
    assert "\n".join(perf_report.single_auto_hwm_detail_lines([], [])) == SOCKET_OPTIONS_HEADER
