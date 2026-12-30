#!/usr/bin/env python3
"""Verify cross-language sample runner isolation contracts."""

from __future__ import annotations

import itertools
import re
import sys
from dataclasses import dataclass
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class RangeSource:
    language: str
    suite: str
    purpose: str
    path: str
    minimum_pattern: str
    maximum_pattern: str


@dataclass(frozen=True)
class SampleRunnerInventory:
    language: str
    root: str
    directory_suffix: str
    powershell_samples: tuple[str, ...]


@dataclass(frozen=True)
class ShellRedisHelper:
    path: str
    start_function: str
    attempt_function: str
    cleanup_function: str


RANGES = (
    RangeSource("cpp", "sample", "redis", "framework/languages/cpp/samples/redis-common.sh",
                r"^ZLINK_CPP_SAMPLE_REDIS_PORT_MIN=(\d+)$",
                r"^ZLINK_CPP_SAMPLE_REDIS_PORT_MAX=(\d+)$"),
    RangeSource("cpp", "sample", "application", "framework/languages/cpp/samples/redis-common.sh",
                r"^ZLINK_CPP_SAMPLE_APP_PORT_MIN=(\d+)$",
                r"^ZLINK_CPP_SAMPLE_APP_PORT_MAX=(\d+)$"),
    RangeSource("dotnet", "sample", "redis", "framework/languages/dotnet/samples/sample_runner.ps1",
                r"^\s*\$redisMinimumPort\s*=\s*(\d+)$",
                r"^\s*\$redisMaximumPort\s*=\s*(\d+)$"),
    RangeSource("dotnet", "sample", "application", "framework/languages/dotnet/samples/sample_runner.ps1",
                r"^\s*\$applicationMinimumPort\s*=\s*(\d+)$",
                r"^\s*\$applicationMaximumPort\s*=\s*(\d+)$"),
    RangeSource("java", "sample", "redis", "framework/languages/java/samples/runner-common.sh",
                r"^\s*ZLINK_SAMPLE_LOCATION_PORT_MIN=(24000)$",
                r"^\s*ZLINK_SAMPLE_LOCATION_PORT_MAX=(24099)$"),
    RangeSource("java", "sample", "application", "framework/languages/java/samples/runner-common.sh",
                r"^\s*ZLINK_SAMPLE_APP_PORT_MIN=(24100)$",
                r"^\s*ZLINK_SAMPLE_APP_PORT_MAX=(25999)$"),
    RangeSource("kotlin", "sample", "redis", "framework/languages/java/samples/runner-common.sh",
                r"^\s*ZLINK_SAMPLE_LOCATION_PORT_MIN=(26000)$",
                r"^\s*ZLINK_SAMPLE_LOCATION_PORT_MAX=(26099)$"),
    RangeSource("kotlin", "sample", "application", "framework/languages/java/samples/runner-common.sh",
                r"^\s*ZLINK_SAMPLE_APP_PORT_MIN=(26100)$",
                r"^\s*ZLINK_SAMPLE_APP_PORT_MAX=(27999)$"),
    RangeSource("node", "sample", "redis", "framework/languages/node/samples/port-lease.mjs",
                r"^export const redisPortRange = \{ min: (\d+), max: \d+ \};$",
                r"^export const redisPortRange = \{ min: \d+, max: (\d+) \};$"),
    RangeSource("node", "sample", "application", "framework/languages/node/samples/port-lease.mjs",
                r"^export const applicationPortRange = \{ min: (\d+), max: \d+ \};$",
                r"^export const applicationPortRange = \{ min: \d+, max: (\d+) \};$"),
)

SAMPLE_NAMES = (
    "Bingo",
    "DeliveryDispatch",
    "GameQuest",
    "ShoppingMall",
    "SupportChat",
    "TicTacToe",
    "ZoneWorld",
)

SAMPLE_RUNNER_INVENTORIES = (
    SampleRunnerInventory(
        "cpp",
        "framework/languages/cpp/samples",
        "",
        # ZoneWorld gained run_sample.ps1 in f9906673b2 (Windows framework and
        # sample builds); every C++ sample now ships a PowerShell runner.
        SAMPLE_NAMES,
    ),
    SampleRunnerInventory(
        "dotnet",
        "framework/languages/dotnet/samples",
        "",
        SAMPLE_NAMES,
    ),
    SampleRunnerInventory(
        "java",
        "framework/languages/java/samples/java",
        "",
        # Java ZoneWorld gained run_sample.ps1 in cbe9bcd094 (Windows sample pass).
        ("Bingo", "DeliveryDispatch", "GameQuest", "ShoppingMall",
         "SupportChat", "TicTacToe", "ZoneWorld"),
    ),
    SampleRunnerInventory(
        "kotlin",
        "framework/languages/java/samples/kotlin",
        "",
        # Kotlin ZoneWorld gained run_sample.ps1 in cbe9bcd094 (Windows sample pass).
        ("Bingo", "DeliveryDispatch", "GameQuest", "ShoppingMall",
         "SupportChat", "TicTacToe", "ZoneWorld"),
    ),
    SampleRunnerInventory(
        "node",
        "framework/languages/node/samples",
        ".Ts",
        SAMPLE_NAMES,
    ),
)

SHELL_REDIS_HELPERS = (
    ShellRedisHelper(
        "framework/languages/cpp/samples/redis-common.sh",
        "zlink_redis_start_scoped",
        "zlink_redis_remove_attempt",
        "zlink_redis_remove_by_id",
    ),
    ShellRedisHelper(
        "framework/languages/dotnet/samples/redis-common.sh",
        "zlink_redis_start_scoped",
        "zlink_redis_remove_attempt",
        "zlink_redis_remove_by_id",
    ),
    ShellRedisHelper(
        "framework/languages/java/samples/runner-common.sh",
        "zlink_redis_start_scoped",
        "zlink_redis_remove_attempt",
        "zlink_redis_remove_by_id",
    ),
)

LANGUAGE_LABELS = {
    "cpp": "C++",
    "dotnet": ".NET",
    "java": "Java",
    "kotlin": "Kotlin",
    "node": "Node.js",
}

README_PATHS = {
    "sample": (
        "framework/doc/framework/common/sample/README.ko.md",
        "framework/doc/framework/common/sample/README.en.md",
    ),
}

TEMPLATE_PAIRS = (
    (
        "framework/doc/framework/common/sample/runner-templates/location-common.template.sh",
        "framework/doc/framework/common/sample/runner-templates/run_sample.template.sh",
    ),
    (
        "framework/doc/framework/common/e2e/runner-templates/location-common.template.sh",
        "framework/doc/framework/common/e2e/runner-templates/run_e2e.template.sh",
    ),
)


def exact_match(path: Path, pattern: str) -> str:
    matches = re.findall(pattern, path.read_text(encoding="utf-8"), re.MULTILINE)
    if len(matches) != 1:
        raise ValueError(
            f"{path.relative_to(ROOT)}: expected one match for {pattern!r}, "
            f"found {len(matches)}"
        )
    return matches[0]


def require_once(path: Path, text: str) -> None:
    count = path.read_text(encoding="utf-8").count(text)
    if count != 1:
        raise ValueError(
            f"{path.relative_to(ROOT)}: expected one occurrence of {text!r}, "
            f"found {count}"
        )


def require_text(path: Path, text: str) -> None:
    if text not in path.read_text(encoding="utf-8"):
        raise ValueError(f"{path.relative_to(ROOT)}: missing {text!r}")


def require_absent(path: Path, pattern: str, description: str) -> None:
    source = path.read_text(encoding="utf-8")
    if re.search(pattern, source, re.MULTILINE):
        raise ValueError(f"{path.relative_to(ROOT)}: {description}")


def integer_matches(path: Path, pattern: str) -> list[int]:
    return [
        int(value)
        for value in re.findall(pattern, path.read_text(encoding="utf-8"), re.MULTILINE)
    ]


def shell_function(path: Path, name: str) -> str:
    source = path.read_text(encoding="utf-8")
    start = re.search(
        rf"(?m)^{re.escape(name)}\(\)\s*\{{\s*$",
        source,
    )
    if start is None:
        raise ValueError(f"{path.relative_to(ROOT)}: missing shell function {name}")
    following = re.search(r"(?m)^[a-zA-Z_][a-zA-Z0-9_]*\(\)\s*\{\s*$", source[start.end():])
    end = len(source) if following is None else start.end() + following.start()
    return source[start.start():end]


def verify_mirrored_ranges(
    resolved_ranges: dict[tuple[str, str, str], tuple[int, int]],
) -> None:
    mirrors = (
        RangeSource(
            "cpp", "sample", "redis",
            "framework/languages/cpp/samples/redis-common.ps1",
            r"^\$script:ZlinkCppSampleRedisPortMin\s*=\s*(\d+)$",
            r"^\$script:ZlinkCppSampleRedisPortMax\s*=\s*(\d+)$",
        ),
        RangeSource(
            "cpp", "sample", "application",
            "framework/languages/cpp/samples/redis-common.ps1",
            r"^\$script:ZlinkCppSampleAppPortMin\s*=\s*(\d+)$",
            r"^\$script:ZlinkCppSampleAppPortMax\s*=\s*(\d+)$",
        ),
        RangeSource(
            "dotnet", "sample", "redis",
            "framework/languages/dotnet/samples/redis-common.sh",
            r"^\s*local redis_min_port=(\d+)$",
            r"^\s*local redis_max_port=(\d+)$",
        ),
        RangeSource(
            "dotnet", "sample", "application",
            "framework/languages/dotnet/samples/redis-common.sh",
            r"^\s*local min_port=(\d+)$",
            r"^\s*local max_port=(\d+)$",
        ),
    )
    for mirror in mirrors:
        actual = (
            int(exact_match(ROOT / mirror.path, mirror.minimum_pattern)),
            int(exact_match(ROOT / mirror.path, mirror.maximum_pattern)),
        )
        expected = resolved_ranges[(mirror.language, mirror.suite, mirror.purpose)]
        if actual != expected:
            raise ValueError(
                f"{mirror.path}: mirrored {mirror.language} {mirror.suite} "
                f"{mirror.purpose} range is {actual[0]}-{actual[1]}, expected "
                f"{expected[0]}-{expected[1]}"
            )

    # #673 moved application port selection into redis-common.sh (mirrored above);
    # each runner must take its ports from that helper rather than its own range.
    dotnet_sample_root = ROOT / "framework/languages/dotnet/samples"
    dotnet_shell_runners = sorted(dotnet_sample_root.glob("*/run_sample.sh"))
    if len(dotnet_shell_runners) != 7:
        raise ValueError(
            "framework/languages/dotnet/samples: expected seven Bash sample "
            f"runners, found {len(dotnet_shell_runners)}"
        )
    for runner in dotnet_shell_runners:
        text = runner.read_text(encoding="utf-8")
        if "zlink_sample_pick_ports" not in text or re.search(r"random\.randint\(", text):
            raise ValueError(
                f"{runner.relative_to(ROOT)}: expected application ports from "
                "zlink_sample_pick_ports and no runner-local port range"
            )

    jvm_powershell = ROOT / "framework/languages/java/samples/redis-common.ps1"
    jvm_fields = {
        "redis": (
            integer_matches(jvm_powershell, r"^\s*LocationMinimum\s*=\s*(\d+)$"),
            integer_matches(jvm_powershell, r"^\s*LocationMaximum\s*=\s*(\d+)$"),
        ),
        "application": (
            integer_matches(jvm_powershell, r"^\s*ApplicationMinimum\s*=\s*(\d+)$"),
            integer_matches(jvm_powershell, r"^\s*ApplicationMaximum\s*=\s*(\d+)$"),
        ),
    }
    for purpose, (minimums, maximums) in jvm_fields.items():
        actual = list(zip(minimums, maximums))
        expected = [
            resolved_ranges[(language, "sample", purpose)]
            for language in ("java", "kotlin")
        ]
        if actual != expected:
            raise ValueError(
                f"{jvm_powershell.relative_to(ROOT)}: mirrored JVM {purpose} "
                f"ranges are {actual}, expected {expected}"
            )


def verify_explicit_bash_runner_launches(path: Path, source: str) -> None:
    """Reject shell-runner launches that depend on the executable mode bit."""
    collapsed = re.sub(r"\\\s*\n\s*", " ", source)
    command_prefix = (
        r"^\s*(?:(?:if|elif|while|until)\s+)?(?:!\s+)?(?:exec\s+)?"
        r"(?:[A-Za-z_][A-Za-z0-9_]*=(?:\"[^\"]*\"|'[^']*'|[^\s;]+)\s+)*"
        r"(?:timeout\s+(?:\"[^\"]*\"|'[^']*'|[^\s;]+)\s+)?"
        r"(?:env\s+(?:[A-Za-z_][A-Za-z0-9_]*="
        r"(?:\"[^\"]*\"|'[^']*'|[^\s;]+)\s+)*)?"
    )
    runner_target = (
        r"(?:\"\$0\"|\"\$\{BASH_SOURCE\[0\]\}\"|"
        r"\"\$\{(?:SCRIPT_PATH|LEGACY_RUNNER)\}\"|"
        r"\"[^\"\n]*run_(?:e2e|sample)\.sh\"|"
        r"'[^'\n]*run_(?:e2e|sample)\.sh'|"
        r"[^\s;]*run_(?:e2e|sample)\.sh)"
    )
    direct_launch = re.compile(command_prefix + runner_target + r"(?=\s|;|$)")
    for line_number, line in enumerate(collapsed.splitlines(), start=1):
        if direct_launch.search(line):
            raise ValueError(
                f"{path.relative_to(ROOT)}:{line_number}: direct shell-runner "
                "launch must use explicit bash"
            )


def verify_no_unowned_redis_operations(path: Path, source: str) -> None:
    forbidden = (
        (r"(?:127\.0\.0\.1|localhost):(?::)?6379\b",
         "default Redis port 6379 bypasses per-run ownership"),
        (r"ZLINK_TEST_REDIS_ENDPOINT",
         "external Redis endpoint fallback bypasses per-run ownership"),
        (r"\$\{[A-Za-z0-9_]*REDIS[A-Za-z0-9_]*ENDPOINT(?::-|-)",
         "Redis endpoint environment fallback bypasses per-run ownership"),
        (r"\$env:[A-Za-z0-9_]*REDIS[A-Za-z0-9_]*ENDPOINT\b",
         "PowerShell Redis endpoint fallback bypasses per-run ownership"),
        (r"process\.env\.[A-Za-z0-9_]*REDIS[A-Za-z0-9_]*ENDPOINT\b",
         "Node Redis endpoint fallback bypasses per-run ownership"),
    )
    for pattern, description in forbidden:
        if re.search(pattern, source, re.MULTILINE | re.IGNORECASE):
            raise ValueError(f"{path.relative_to(ROOT)}: {description}")

    collapsed = re.sub(r"\\\s*\n\s*", " ", source)
    if re.search(r"\bdocker(?:\.exe)?\s+(?:rm|container\s+rm)\b", collapsed,
                 re.IGNORECASE):
        raise ValueError(
            f"{path.relative_to(ROOT)}: Redis cleanup must use the shared "
            "exact-ID helper"
        )
    for line in collapsed.splitlines():
        if re.search(
            r"\bredis-cli\b.*\b(?:DEL|UNLINK|FLUSHDB|FLUSHALL)\b",
            line,
            re.IGNORECASE,
        ):
            raise ValueError(
                f"{path.relative_to(ROOT)}: broad Redis key cleanup must not "
                "run from a sample runner"
            )
        if re.search(
            r"\bdocker(?:\.exe)?\s+ps\b.*(?:--filter\s+)?name=",
            line,
            re.IGNORECASE,
        ):
            raise ValueError(
                f"{path.relative_to(ROOT)}: container name/prefix lookup must "
                "not be used for cleanup"
            )


def verify_sample_runner_helper(
    inventory: SampleRunnerInventory,
    path: Path,
    source: str,
) -> None:
    if path.suffix == ".sh":
        required = {
            "cpp": ("redis-common.sh", "zlink_redis_start_scoped_assign"),
            "dotnet": ("redis-common.sh", "zlink_redis_start_scoped_assign"),
            "java": ("runner-common.sh", "zlink_sample_start_location"),
            "kotlin": ("runner-common.sh", "zlink_sample_start_location"),
            "node": ("run-sample.mjs", "Runner/sample-runner.mjs"),
        }[inventory.language]
    elif inventory.language == "node":
        required = ("run-sample.mjs", "Runner/sample-runner.mjs")
    elif inventory.language == "dotnet" and "run_sample.sh" in source:
        required = ("Get-Command bash", "run_sample.sh")
    elif inventory.language == "dotnet":
        required = ("sample_runner.ps1", "Start-SampleRedisContainer")
    else:
        required = (
            "redis-common.ps1",
            "Start-ZlinkSampleLocation"
            if inventory.language in ("java", "kotlin")
            else "Start-ZlinkSampleRedis",
        )
    for marker in required:
        if marker not in source:
            raise ValueError(
                f"{path.relative_to(ROOT)}: sample runner omits shared "
                f"lifecycle helper marker {marker!r}"
            )


def verify_cpp_sample_run_dir_close_helper() -> None:
    helper_path = ROOT / "framework/languages/cpp/samples/redis-common.sh"
    close_function = shell_function(helper_path, "zlink_sample_close_run_dir")
    failure_guard = re.search(
        r'(?m)^\s*if \[\[ "\$\{status\}" -ne 0 \]\]; then\s*$',
        close_function,
    )
    removal = re.search(
        r'(?m)^\s*rm -rf "\$\{run_dir\}"\s*$',
        close_function,
    )
    failure_return = (
        None
        if failure_guard is None or removal is None
        else re.search(
            r"(?m)^\s*return 0\s*$",
            close_function[failure_guard.end():removal.start()],
        )
    )
    if failure_guard is None or removal is None or failure_return is None:
        raise ValueError(
            f"{helper_path.relative_to(ROOT)}: run directory helper must "
            "preserve failed-run evidence and remove the directory after success"
        )


def verify_sample_runner_inventories() -> tuple[int, list[Path]]:
    total = 0
    bash_runners: list[Path] = []
    fixed_runner_log = (
        r"(?im)^\s*[A-Za-z_][A-Za-z0-9_]*LOG[A-Za-z0-9_]*\s*=\s*"
        r"[\"']?\$\{?(?:SCRIPT_DIR|ROOT_DIR)\}?[/\\]"
        r"(?:logs|sample-logs|flow-logs)(?:[/\\]|[\"']|$)"
    )
    fixed_powershell_log = (
        r"(?im)^\s*\$[A-Za-z_][A-Za-z0-9_]*Log[A-Za-z0-9_]*\s*=\s*"
        r"Join-Path\s+\$(?:ScriptDir|SampleDir|PSScriptRoot)\s+"
        r"[\"'](?:logs|sample-logs|flow-logs)[\"']"
    )

    verify_cpp_sample_run_dir_close_helper()

    for inventory in SAMPLE_RUNNER_INVENTORIES:
        root = ROOT / inventory.root
        expected = []
        for sample in SAMPLE_NAMES:
            directory = (
                sample
                if inventory.language == "node" and sample == "ZoneWorld"
                else f"{sample}{inventory.directory_suffix}"
            )
            expected.append(f"{directory}/run_sample.sh")
            if sample in inventory.powershell_samples:
                expected.append(f"{directory}/run_sample.ps1")
        discovered = sorted(
            path.relative_to(root).as_posix()
            for path in root.glob("*/run_sample.*")
            if path.name in ("run_sample.sh", "run_sample.ps1")
        )
        expected = sorted(expected)
        if discovered != expected:
            missing = sorted(set(expected) - set(discovered))
            unexpected = sorted(set(discovered) - set(expected))
            raise ValueError(
                f"{inventory.root}: {inventory.language} sample runner "
                f"inventory changed; missing={missing}, unexpected={unexpected}"
            )

        for relative in expected:
            path = root / relative
            source = path.read_text(encoding="utf-8")
            if path.suffix == ".sh":
                if not source.startswith("#!/usr/bin/env bash\n"):
                    raise ValueError(
                        f"{path.relative_to(ROOT)}: sample runner must declare Bash"
                    )
                verify_explicit_bash_runner_launches(path, source)
                bash_runners.append(path)
            verify_sample_runner_helper(inventory, path, source)
            verify_no_unowned_redis_operations(path, source)
            if inventory.language == "cpp" and (
                re.search(fixed_runner_log, source)
                or re.search(fixed_powershell_log, source)
            ):
                raise ValueError(
                    f"{path.relative_to(ROOT)}: sample logs must use a per-run "
                    "temporary directory"
                )
            if inventory.language == "cpp" and "FLOW_LOG_DIR" in source:
                assignments = re.findall(
                    r'(?m)^FLOW_LOG_DIR="([^"]+)"$', source
                )
                if assignments != ["$RUN_DIR/flow-logs"]:
                    raise ValueError(
                        f"{path.relative_to(ROOT)}: C++ flow logs must be owned "
                        f"by RUN_DIR, found {assignments}"
                    )
                cleanup = shell_function(path, "cleanup")
                if not re.search(
                    r'(?m)^\s*zlink_sample_close_run_dir "\$RUN_DIR" '
                    r'"\$[A-Za-z_][A-Za-z0-9_]*" "[^"]+"\s*$',
                    cleanup,
                ):
                    raise ValueError(
                        f"{path.relative_to(ROOT)}: cleanup must delegate "
                        "RUN_DIR lifetime to zlink_sample_close_run_dir"
                    )
            total += 1
    return total, bash_runners


def verify_jvm_build_lock() -> None:
    sample_helper = ROOT / "framework/languages/java/samples/runner-common.sh"
    key_function = shell_function(sample_helper, "zlink_sample_gradle_lock_path")
    for marker in (
        'git -C "${here}" rev-parse --show-toplevel',
        "tr -d '\\r\\n' | sha256sum | cut -c1-16",
        "/tmp/zlink-framework-java-kotlin-sample-gradle-%s.lock",
    ):
        if marker not in key_function:
            raise ValueError(f"{sample_helper.relative_to(ROOT)}: checkout key omits {marker!r}")
    build_function = shell_function(sample_helper, "zlink_sample_gradle_locked")
    for marker in (
        'lock_path="$(zlink_sample_gradle_lock_path)"',
        'exec 9>"${lock_path}"',
        "flock --exclusive --nonblock 9",
        "flock --exclusive 9",
        '"$@" 9>&-',
    ):
        if marker not in build_function:
            raise ValueError(f"{sample_helper.relative_to(ROOT)}: build lock omits {marker!r}")
    if not re.search(r'(?s)\n  \(\n.*?\n  \)\n}', build_function) or "exec flock" in build_function:
        raise ValueError(
            f"{sample_helper.relative_to(ROOT)}: build-only lock must close FD9 "
            "in the child and release its subshell before servers start"
        )
    for name in ("gradle_run", "zlink_sample_build_framework_jars_if_available"):
        if "zlink_sample_gradle_locked ./gradlew" not in shell_function(sample_helper, name):
            raise ValueError(f"{sample_helper.relative_to(ROOT)}: {name} bypasses shared output lock")

    powershell = ROOT / "framework/languages/java/samples/redis-common.ps1"
    source = powershell.read_text(encoding="utf-8")
    require_once(powershell, "function Invoke-ZlinkSampleGradleBuild {")
    build = source.split("function Invoke-ZlinkSampleGradleBuild {", 1)[1].split("\nfunction ", 1)[0]
    for marker in (
        "git -C $PSScriptRoot rev-parse --show-toplevel",
        "[System.Security.Cryptography.SHA256]::Create()",
        "[System.Text.Encoding]::UTF8.GetBytes($checkoutRoot.Trim())",
        'Select-Object -First 8 | ForEach-Object { $_.ToString("x2") }',
        "zlink-framework-java-kotlin-sample-gradle-$checkoutKey.lock",
        "[System.IO.FileShare]::None",
        "& $GradleExecutable @buildArguments",
    ):
        if marker not in build:
            raise ValueError(f"{powershell.relative_to(ROOT)}: exclusive checkout build omits {marker!r}")
    if not re.search(
        r"(?s)& \$GradleExecutable @buildArguments.*?} finally \{\s*"
        r"if \(\$buildRoot\) \{ Pop-Location }\s*\$lockStream\.Dispose\(\)",
        build,
    ):
        raise ValueError(f"{powershell.relative_to(ROOT)}: build must dispose lock in finally")

    # Templates share the checkout/output key and close the descriptor in children.
    for suite in ("sample", "e2e"):
        path = ROOT / f"framework/doc/framework/common/{suite}/runner-templates/run_{suite}.template.sh"
        function = shell_function(path, "run_build")
        for marker in (
            "flock --exclusive --close",
            '/tmp/zlink-framework-java-kotlin-sample-gradle-$(git -C "${SCRIPT_DIR}" '
            "rev-parse --show-toplevel | tr -d '\\r\\n' | sha256sum | cut -c1-16).lock",
            '"$@"',
            "return",
        ):
            if marker not in function:
                raise ValueError(f"{path.relative_to(ROOT)}: build-only checkout lock omits {marker!r}")

    for language in ("java", "kotlin"):
        for path in (ROOT / f"framework/languages/java/samples/{language}").glob("*/run_sample.*"):
            source = path.read_text(encoding="utf-8")
            if path.suffix == ".sh":
                forbidden = r"(?m)^\s*(?!zlink_sample_gradle_locked\b)(?:\.\.?/)*gradlew\b"
                wrapper = "gradle_run"
            elif path.suffix == ".ps1":
                forbidden = (
                    r"(?im)^\s*&\s+(?:\$Gradle|\./gradlew)"
                    r"(?:[^\n]*`\n)*[^\n]*(?:installDist|frameworkJar|contractTest|fakeBackendTest|:jar)"
                )
                wrapper = "Invoke-ZlinkSampleGradleBuild"
            else:
                continue
            if wrapper not in source or re.search(forbidden, source):
                raise ValueError(f"{path.relative_to(ROOT)}: build must use the shared output lock")


def verify_shell_redis_helpers() -> int:
    for helper in SHELL_REDIS_HELPERS:
        path = ROOT / helper.path
        source = path.read_text(encoding="utf-8")
        start = shell_function(path, helper.start_function)
        attempt = shell_function(path, helper.attempt_function)
        cleanup = shell_function(path, helper.cleanup_function)
        collapsed_start = re.sub(r"\\\s*\n\s*", " ", start)
        collapsed_cleanup = re.sub(r"\\\s*\n\s*", " ", cleanup)

        for command in ("create", "start"):
            occurrences = list(re.finditer(rf"\bdocker\s+{command}\b", collapsed_start))
            if not occurrences:
                raise ValueError(
                    f"{path.relative_to(ROOT)}: Redis helper does not run docker {command}"
                )
            for occurrence in occurrences:
                line_start = collapsed_start.rfind("\n", 0, occurrence.start()) + 1
                if "timeout" not in collapsed_start[line_start:occurrence.start()]:
                    raise ValueError(
                        f"{path.relative_to(ROOT)}: docker {command} is not bounded"
                    )
        for marker in (
            ".State.Running", ".NetworkSettings.Ports", "6379/tcp",
        ):
            if marker not in start:
                raise ValueError(
                    f"{path.relative_to(ROOT)}: Redis start verification is "
                    f"missing {marker!r}"
                )
        if not re.search(r"running[^\n]*(?:==|!=)[^\n]*true", start, re.IGNORECASE):
            raise ValueError(
                f"{path.relative_to(ROOT)}: Redis helper does not verify running state"
            )
        if not re.search(
            r"(?:host_port|published_port|selected_port)[^\n]*(?:==|!=)[^\n]*"
            r"(?:port|host_port|selected_port)",
            start,
        ):
            raise ValueError(
                f"{path.relative_to(ROOT)}: Redis helper does not compare the "
                "published port with the selected port"
            )
        if "127.0.0.1::6379" in source:
            raise ValueError(
                f"{path.relative_to(ROOT)}: dynamic Docker Redis port bypasses "
                "the language pool"
            )
        if "docker inspect --type container" not in re.sub(
            r"\\\s*\n\s*", " ", attempt
        ):
            raise ValueError(
                f"{path.relative_to(ROOT)}: failed create cleanup cannot resolve "
                "the exact container ID from its unique attempt name"
            )
        if "^[0-9a-f]{12,64}$" not in attempt + cleanup:
            raise ValueError(
                f"{path.relative_to(ROOT)}: Redis cleanup does not validate an exact ID"
            )
        rm_occurrences = list(re.finditer(r"\bdocker\s+rm\s+-fv\b", collapsed_cleanup))
        if not rm_occurrences:
            raise ValueError(
                f"{path.relative_to(ROOT)}: exact-ID Redis cleanup is missing"
            )
        for occurrence in rm_occurrences:
            line_start = collapsed_cleanup.rfind("\n", 0, occurrence.start()) + 1
            if "timeout" not in collapsed_cleanup[line_start:occurrence.start()]:
                raise ValueError(
                    f"{path.relative_to(ROOT)}: docker rm cleanup is not bounded"
                )
    return len(SHELL_REDIS_HELPERS)


def verify_non_shell_sample_redis_helpers() -> None:
    powershell_helpers = (
        ROOT / "framework/languages/cpp/samples/redis-common.ps1",
        ROOT / "framework/languages/dotnet/samples/sample_runner.ps1",
        ROOT / "framework/languages/java/samples/redis-common.ps1",
    )
    required = (
        "WaitForExit($TimeoutSeconds * 1000)", "Kill($true)",
        '"create"', '"start"', "{{.State.Running}}",
        ".NetworkSettings.Ports", "^[0-9a-f]{12,64}$", '"rm", "-fv"',
    )
    for path in powershell_helpers:
        source = path.read_text(encoding="utf-8")
        for text in required:
            if text not in source:
                raise ValueError(
                    f"{path.relative_to(ROOT)}: bounded exact-ID Redis lifecycle "
                    f"is missing {text!r}"
                )
        if "127.0.0.1::6379" in source:
            raise ValueError(
                f"{path.relative_to(ROOT)}: dynamic Docker Redis port bypasses "
                "the language pool"
            )

    node_helper = ROOT / "framework/languages/node/samples/run-sample.mjs"
    for text in (
        "dockerCommandTimeoutMs", "timeout: dockerCommandTimeoutMs",
        "'create'", "'start'", "{{.State.Running}}",
        ".NetworkSettings.Ports", "/^[0-9a-f]{12,64}$/",
        "'inspect', '--type', 'container'", "['rm', '-fv', exactId]",
    ):
        require_text(node_helper, text)
    require_absent(
        node_helper,
        r"127\.0\.0\.1::6379",
        "dynamic Docker Redis port bypasses the language pool",
    )


def container_setup_limits(sync: bool) -> None:
    # The examples are also shipped without scripts/. Keep their embedded limits
    # in sync with the repository runners without requiring Python at sample runtime.
    seconds = (ROOT / "scripts/container-setup-seconds").read_text().strip()
    if not re.fullmatch(r"[1-9][0-9]*", seconds):
        raise ValueError("invalid container setup limit")
    languages = ROOT / "framework/languages"
    paths = [
        languages / name for name in (
            "cpp/samples/redis-common.sh", "cpp/samples/redis-common.ps1",
            "dotnet/samples/redis-common.sh", "dotnet/samples/sample_runner.ps1",
            "dotnet/tests/Zlink.Framework.Locations.Postgresql.Tests/PostgresqlFailoverTests.cs",
            "java/samples/runner-common.sh", "java/samples/redis-common.ps1",
            "engines/Server/run_sample.sh", "engines/Server/run_sample.ps1",
            "node/samples/run-sample.mjs",
        )
    ]
    paths.extend(languages.glob("node/samples/*/scripts/run-sample.mjs"))
    pattern = re.compile(rb"((?:ZLINK_CONTAINER_SETUP_SECONDS|[Cc]ontainerSetupSeconds) *= *)[0-9]+")
    for path in paths:
        original = path.read_bytes()
        updated, count = pattern.subn(lambda m: m[1] + seconds.encode(), original)
        if count != 1:
            raise ValueError(f"{path}: expected one container setup limit")
        if updated != original:
            if not sync:
                raise ValueError(f"{path}: run {Path(__file__).name} --sync-container-timeout")
            path.write_bytes(updated)


def main() -> int:
    if sys.argv[1:] not in ([], ["--check"], ["--sync-container-timeout"]):
        raise ValueError("usage: verify-framework-runner-isolation.py [--check|--sync-container-timeout]")
    container_setup_limits(sys.argv[1:] == ["--sync-container-timeout"])
    resolved: list[tuple[RangeSource, int, int]] = []
    language_order = ("cpp", "dotnet", "java", "kotlin", "node")
    for source in RANGES:
        path = ROOT / source.path
        minimum = int(exact_match(path, source.minimum_pattern))
        maximum = int(exact_match(path, source.maximum_pattern))
        if not 1 <= minimum <= maximum <= 65535:
            raise ValueError(
                f"{source.language} {source.suite} {source.purpose}: "
                f"invalid range {minimum}-{maximum}"
            )
        suite_minimum, suite_maximum = 20000, 29999
        if minimum < suite_minimum or maximum > suite_maximum:
            raise ValueError(
                f"{source.language} {source.suite} {source.purpose}: "
                f"{minimum}-{maximum} is outside {suite_minimum}-{suite_maximum}"
            )
        language_base = suite_minimum + language_order.index(source.language) * 2000
        expected = (
            (language_base, language_base + 99)
            if source.purpose == "redis"
            else (language_base + 100, language_base + 1999)
        )
        if (minimum, maximum) != expected:
            raise ValueError(
                f"{source.language} {source.suite} {source.purpose}: "
                f"expected {expected[0]}-{expected[1]}, got {minimum}-{maximum}"
            )
        resolved.append((source, minimum, maximum))

    for left, right in itertools.combinations(resolved, 2):
        left_source, left_minimum, left_maximum = left
        right_source, right_minimum, right_maximum = right
        if max(left_minimum, right_minimum) <= min(left_maximum, right_maximum):
            raise ValueError(
                "runner port ranges overlap: "
                f"{left_source.language}/{left_source.suite}/{left_source.purpose} "
                f"{left_minimum}-{left_maximum} and "
                f"{right_source.language}/{right_source.suite}/{right_source.purpose} "
                f"{right_minimum}-{right_maximum}"
            )

    by_suite_language = {
        (source.suite, source.language): {
            purpose: (minimum, maximum)
            for current_source, minimum, maximum in resolved
            if current_source.suite == source.suite
            and current_source.language == source.language
            for purpose in (current_source.purpose,)
        }
        for source, _, _ in resolved
    }
    for (suite, language), purposes in by_suite_language.items():
        redis_minimum, redis_maximum = purposes["redis"]
        app_minimum, app_maximum = purposes["application"]
        row = (
            f'| {LANGUAGE_LABELS[language]} | '
            f'`{redis_minimum}-{redis_maximum}` | '
            f'`{app_minimum}-{app_maximum}` |'
        )
        for readme_path in README_PATHS[suite]:
            require_once(ROOT / readme_path, row)

    for helper_path, runner_path in TEMPLATE_PAIRS:
        helper = ROOT / helper_path
        runner = ROOT / runner_path
        require_once(helper, "zlink_location_remove_by_id() {")
        require_once(
            helper,
            '[[ "${container_id}" =~ ^[0-9a-f]{12,64}$ ]] || return 1',
        )
        require_once(
            runner,
            'zlink_location_remove_by_id "${LOCATION_CONTAINER_ID}" || true',
        )
        if "docker rm" in runner.read_text(encoding="utf-8"):
            raise ValueError(
                f"{runner.relative_to(ROOT)}: cleanup must use the shared helper"
            )

    resolved_ranges = {
        (source.language, source.suite, source.purpose): (minimum, maximum)
        for source, minimum, maximum in resolved
    }
    verify_mirrored_ranges(resolved_ranges)
    sample_runner_count, _ = verify_sample_runner_inventories()
    verify_jvm_build_lock()
    redis_helper_count = verify_shell_redis_helpers()
    verify_non_shell_sample_redis_helpers()

    print(
        "FRAMEWORK RUNNER ISOLATION CLEAN "
        f"ranges={len(resolved)} sample_runners={sample_runner_count} "
        f"redis_helpers={redis_helper_count}"
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError) as error:
        print(f"FRAMEWORK RUNNER ISOLATION FAILED: {error}", file=sys.stderr)
        raise SystemExit(1)
