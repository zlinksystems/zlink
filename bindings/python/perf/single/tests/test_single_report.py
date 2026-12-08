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
- timeout_seconds: 77
- io_threads: 1
- hwm: 0
- sndhwm: 0
- rcvhwm: 0
- sndbuf: -1
- rcvbuf: -1
- sndtimeo_ms: 200
- rcvtimeo_ms: 200
- pubsub_rcvtimeo_ms: 300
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
        "--timeout-seconds", "77",
        "--core-revision", "abc123-dirty",
        "--build-type", "Debug",
        "--socket-options", str(socket_options),
        "--lang", "rust",
        "--sndtimeo-ms", "200",
        "--rcvtimeo-ms", "200",
        "--pubsub-rcvtimeo-ms", "300",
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
    assert "META,build,Debug" in rendered.splitlines()
    assert "META,core_revision,abc123-dirty" in rendered.splitlines()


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
def test_standalone_rejects_nonzero_hwm(single_report_inputs, capsys, sndhwm, rcvhwm):
    _, _, socket_options = single_report_inputs
    socket_options.write_text(
        SOCKET_OPTIONS_CSV.replace("sender,12,24,466", f"sender,{sndhwm},{rcvhwm},466"),
        encoding="utf-8",
    )
    with pytest.raises(SystemExit) as result:
        perf_report.main(["single-socket-options", "--socket-options", str(socket_options)])
    assert result.value.code == 2
    captured = capsys.readouterr()
    assert "nonzero HWM" in captured.err
    assert not captured.out


@pytest.mark.parametrize("sndhwm,rcvhwm", [(12, 0), (0, 24)])
def test_report_records_nonzero_hwm(single_report_inputs, capsys, sndhwm, rcvhwm):
    args, report, socket_options = single_report_inputs
    socket_options.write_text(
        SOCKET_OPTIONS_CSV.replace("sender,0,0,1024", f"sender,{sndhwm},{rcvhwm},1024", 1),
        encoding="utf-8",
    )
    with pytest.raises(SystemExit) as result:
        perf_report.main(args)
    assert result.value.code == 1
    rendered = report.read_text(encoding="utf-8")
    captured = capsys.readouterr()
    assert captured.out == rendered
    assert not captured.err
    failures = rendered.split("## Failures\n", 1)[1].split("\n\n", 1)[0].splitlines()
    hwm = f"nonzero HWM (SNDHWM={sndhwm}, RCVHWM={rcvhwm})"
    assert f"- PAIR current tcp 64B: run 1, sender: {hwm}" in failures
    assert any(
        line.startswith("- DEALER_ROUTER_REQREP current inproc 4096B: ")
        and "timeout" in line
        and "run 1, sender: nonzero HWM (SNDHWM=12, RCVHWM=24)" in line
        for line in failures
    )
    assert f"| PAIR | tcp | 64 | 1 | sender | {sndhwm} | {rcvhwm} | 1024 |" in rendered
    assert "## Result Data" not in rendered
    assert "- status: partial\n- expected_result_lines: 10\n- actual_result_lines: 0" in rendered


@pytest.mark.parametrize("status", ["success", "ok", "complete", "fail"])
@pytest.mark.parametrize("missing", ["run", "role", "combination", "empty"])
def test_report_records_missing_socket_options(single_report_inputs, capsys, status, missing):
    args, report, socket_options = single_report_inputs
    cases = Path(args[args.index("--cases") + 1])
    cases.write_text(f"PAIR,tcp,64,{status},\nPAIR,tcp,128,success,\n", encoding="utf-8")
    metrics = Path(args[args.index("--metrics") + 1])
    metric_rows = metrics.read_text(encoding="utf-8")
    metrics.write_text(metric_rows + metric_rows.replace(",64,", ",128,"), encoding="utf-8")
    present = {
        "run": SOCKET_OPTIONS_CSV.splitlines()[:2],
        "role": SOCKET_OPTIONS_CSV.splitlines()[:3],
        "combination": ["PAIR,inproc,64,1,SOCKET_OPTIONS,sender,0,0,1024"],
        "empty": [],
    }
    socket_rows = present[missing]
    if missing != "empty":
        socket_rows += [line.replace(",64,", ",128,") for line in SOCKET_OPTIONS_CSV.splitlines()[:4]]
    socket_options.write_text("\n".join(socket_rows) + "\n", encoding="utf-8")
    with pytest.raises(SystemExit) as result:
        perf_report.main(args)
    assert result.value.code == 1
    rendered = report.read_text(encoding="utf-8")
    captured = capsys.readouterr()
    assert captured.out == rendered
    assert not captured.err
    failures = rendered.split("## Failures\n", 1)[1].split("\n\n", 1)[0].splitlines()
    missing_roles = {
        "run": "run 2, sender; run 2, receiver",
        "role": "run 2, receiver",
        "combination": "run 1, sender; run 1, receiver; run 2, sender; run 2, receiver",
        "empty": "run 1, sender; run 1, receiver; run 2, sender; run 2, receiver",
    }[missing]
    assert failures[0] == f"- PAIR current tcp 64B: missing SOCKET_OPTIONS for {missing_roles}"
    assert "RESULT,current,PAIR,tcp,64," not in rendered
    assert "- status: partial\n- expected_result_lines: 10\n" in rendered
    if missing == "empty":
        assert len(failures) == 2
        assert "- actual_result_lines: 0\n" in rendered
    else:
        assert len(failures) == 1
        assert rendered.count("RESULT,current,PAIR,tcp,128,") == 5
        assert "- actual_result_lines: 5\n" in rendered


@pytest.mark.parametrize("target", ["cases", "standalone"])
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


@pytest.mark.parametrize("row,error", [
    ("PAIR,tcp,64,1,SOCKET_OPTIONS,sender,0,0", "invalid SOCKET_OPTIONS row"),
    ("PAIR,tcp,64,1,WRONG_TAG,sender,0,0,1024", "invalid SOCKET_OPTIONS row"),
    ("PAIR,tcp,64,1,SOCKET_OPTIONS,sender,bad,0,1024", "must be integers"),
    ("PAIR,tcp,64,0,SOCKET_OPTIONS,sender,0,0,1024", "expected a positive run"),
    ("PAIR,tcp,64,1,SOCKET_OPTIONS,other,0,0,1024", "sender or receiver role"),
])
def test_report_rejects_malformed_socket_options(single_report_inputs, capsys, row, error):
    args, report, socket_options = single_report_inputs
    socket_rows = SOCKET_OPTIONS_CSV.replace("sender,12,24,466", "sender,0,0,466")
    socket_options.write_text(f"{socket_rows}{row}\n", encoding="utf-8")
    with pytest.raises(SystemExit) as result:
        perf_report.main(args)
    assert result.value.code == 2
    captured = capsys.readouterr()
    assert f"{socket_options}:6:" in captured.err
    assert error in captured.err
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


def test_render_single_report_marks_skip_cases(single_report_inputs, tmp_path):
    args, report, _ = single_report_inputs
    cases = tmp_path / "cases_skip.csv"
    cases.write_text(
        "PAIR,tcp,64,success,\nDEALER_ROUTER_REQREP,inproc,4096,skip,windows ipc\n",
        encoding="utf-8",
    )
    index = args.index("--cases")
    args = args[: index + 1] + [str(cases)] + args[index + 2 :]
    with pytest.raises(SystemExit):
        perf_report.main(args + ["--allow-manual-socket-overrides"])
    rendered = report.read_text(encoding="utf-8")
    assert "| 4096B | SKIP | SKIP | SKIP | SKIP | SKIP |" in rendered
    assert "DEALER_ROUTER_REQREP current inproc 4096B" not in rendered.split("## Failures", 1)[-1].split("## Socket Options", 1)[0]


def test_render_single_report_keeps_hwm_and_missing_metric_reasons(single_report_inputs, tmp_path):
    args, report, _ = single_report_inputs
    cases = tmp_path / "cases_both.csv"
    cases.write_text(
        "PAIR,tcp,64,success,\nDEALER_ROUTER_REQREP,inproc,4096,success,\n",
        encoding="utf-8",
    )
    index = args.index("--cases")
    args = args[: index + 1] + [str(cases)] + args[index + 2 :]
    with pytest.raises(SystemExit) as result:
        perf_report.main(args)
    assert result.value.code == 1
    failures = report.read_text(encoding="utf-8").split("## Failures", 1)[1].split("## Socket Options", 1)[0]
    reqrep = [line for line in failures.splitlines() if "DEALER_ROUTER_REQREP" in line]
    assert reqrep, failures
    joined = " ".join(reqrep)
    assert "nonzero HWM (SNDHWM=12, RCVHWM=24)" in joined
    assert "missing_result_lines" in joined
