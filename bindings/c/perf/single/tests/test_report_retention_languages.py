import importlib.util
import os
import pathlib
import re
import subprocess
import sys

import pytest


WORKTREE = pathlib.Path(__file__).resolve().parents[5]


def load_runner(relative_path, monkeypatch):
    runner_dir = (WORKTREE / relative_path).parent
    monkeypatch.setattr(sys, "path", [str(runner_dir), str(runner_dir.parent), *sys.path])
    name = "perf_retention_runner"
    spec = importlib.util.spec_from_file_location(name, WORKTREE / relative_path)
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, module)
    spec.loader.exec_module(module)
    return module


def seed_reports(report_dir, lang, suite, keep):
    own = [
        f"perf_{lang}_{suite}_linux_20261129_{index:06d}.txt"
        for index in range(keep + 2)
    ]
    foreign = [
        f"perf_{other}_{suite}_linux_20261129_000000.txt"
        for other in ("c", "cpp", "python")
        if other != lang
    ]
    foreign.append("notes.txt")
    for name in own + foreign:
        (report_dir / name).write_text(name, encoding="utf-8")
    return sorted(own[-keep:] + foreign)


@pytest.mark.parametrize(
    "relative_path, lang, suite, function, keep, args",
    [
        pytest.param("bindings/c/perf/single/run_comparison.py", "c", "single",
                     "enforce_file_retention", 3, (3,), id="c-single"),
        pytest.param("bindings/c/perf/run_comparison.py", "c", "multi",
                     "prune_result_files", 3, (3,), id="c-multi"),
        pytest.param("bindings/cpp/perf/single/run_comparison.py", "cpp", "single",
                     "enforce_file_retention", 3, (3,), id="cpp-single"),
        pytest.param("bindings/cpp/perf/run_comparison.py", "cpp", "multi",
                     "prune_result_files", 3, (3,), id="cpp-multi"),
        pytest.param("bindings/dotnet/perf/single/run_emit.py", "dotnet", "single",
                     "enforce_file_retention", 100, (), id="dotnet-emitter"),
    ],
)
def test_python_runner_retention(relative_path, lang, suite, function, keep, args,
                                 tmp_path, monkeypatch):
    expected = seed_reports(tmp_path, lang, suite, keep)
    runner = load_runner(relative_path, monkeypatch)

    getattr(runner, function)(str(tmp_path), *args)

    assert sorted(path.name for path in tmp_path.iterdir()) == expected


def test_python_metrics_retention(tmp_path, monkeypatch):
    report_dir = tmp_path / "single" / "report"
    report_dir.mkdir(parents=True)
    expected = seed_reports(report_dir, "python", "single", 100)
    metrics = load_runner("bindings/python/perf/perf_metrics.py", monkeypatch)

    metrics.build_report_path(lang="python", suite="single", results_dir=tmp_path)

    assert sorted(path.name for path in report_dir.iterdir()) == expected


def bash_function(script, name):
    definition = re.search(rf"^{name}\(\) \{{\n.*?^\}}$", script, re.MULTILINE | re.DOTALL)
    assert definition is not None, f"Could not find {name}()"
    return definition.group()


@pytest.mark.parametrize(
    "relative_path, lang, suite, function, dependencies",
    [
        pytest.param("bindings/rust/perf/run_benchmarks.sh", "rust", "single",
                     "prune_reports", (), id="rust-single"),
        pytest.param("bindings/rust/perf/run_benchmarks_multi.sh", "rust", "multi",
                     "prune_reports", (), id="rust-multi"),
        pytest.param("bindings/java/perf/single/run_benchmarks.sh", "java", "single",
                     "prune_reports", (), id="java-single"),
        pytest.param("bindings/java/perf/multi/run_benchmarks.sh", "java", "multi",
                     "prune_reports", ("is_uint",), id="java-multi"),
        pytest.param("bindings/dotnet/perf/single/run_benchmarks.sh", "dotnet", "single",
                     "prune_report_dir", (), id="dotnet-single"),
        pytest.param("bindings/dotnet/perf/multi/run_benchmarks.sh", "dotnet", "multi",
                     "prune_report_dir", (), id="dotnet-multi"),
    ],
)
def test_shell_runner_retention(relative_path, lang, suite, function, dependencies, tmp_path):
    expected = seed_reports(tmp_path, lang, suite, 100)
    script = (WORKTREE / relative_path).read_text(encoding="utf-8")
    # The runner names its report and prunes with the same REPORT_PREFIX assignment.
    prefix = re.search(r'^REPORT_PREFIX="[^"]*"$', script, re.MULTILINE)
    assert prefix is not None, "Could not find REPORT_PREFIX"
    definitions = [bash_function(script, name) for name in (*dependencies, function)]
    command = "\n".join([prefix.group(), *definitions, f'{function} "$1"'])

    subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", command, "retention-test", str(tmp_path)],
        check=True,
        env={**os.environ, "LC_ALL": "C", "PERF_RESULTS_MAX_FILES": "100"},
    )

    assert sorted(path.name for path in tmp_path.iterdir()) == expected
