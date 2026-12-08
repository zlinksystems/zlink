import pytest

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
- batch: size-based
- warmup_ms: 1000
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
        "--lang", "rust",
        "--sndtimeo-ms", "200",
        "--rcvtimeo-ms", "200",
    ]
    return args, report, socket_options


def test_render_single_report_v3_golden(single_report_inputs, capsys):
    args, report, socket_options = single_report_inputs
    with pytest.raises(SystemExit) as result:
        perf_report.main(args + ["--socket-options", str(socket_options)])
    assert result.value.code == 1

    rendered = report.read_text(encoding="utf-8")
    assert capsys.readouterr().out == rendered
    assert rendered.split("## Effective Options (start)\n", 1)[1].split(
        "\n\n## PATTERN:", 1
    )[0] == EFFECTIVE_OPTIONS
    assert rendered.split("## Failures\n", 1)[1].split("\n## Result Data", 1)[0] == (
        "- DEALER_ROUTER_REQREP current inproc 4096B: timeout\n\n"
        f"{SOCKET_OPTIONS_SECTION}\n\n"
        f"## Effective Options (result)\n{EFFECTIVE_OPTIONS}\n"
    )
    assert "auto-hwm" not in rendered.lower()


def test_render_single_socket_options_section(single_report_inputs, capsys):
    _, _, socket_options = single_report_inputs
    perf_report.main(["single-socket-options", "--socket-options", str(socket_options)])
    assert capsys.readouterr().out == SOCKET_OPTIONS_SECTION + "\n"


def test_render_single_report_accepts_effective_overrides_without_socket_input(
    single_report_inputs,
):
    args, report, _ = single_report_inputs
    with pytest.raises(SystemExit) as result:
        perf_report.main(args + [
            "--batch", "8",
            "--hwm", "30",
            "--send-hwm", "0",
            "--buf", "4096",
            "--rcvbuf", "8192",
            "--pin-cpu", "1",
        ])
    assert result.value.code == 1

    rendered = report.read_text(encoding="utf-8")
    assert f"{SOCKET_OPTIONS_HEADER}\n\n## Effective Options (result)" in rendered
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
