#!/usr/bin/env python3
"""Select a Linux runner for GitHub Actions workflows.

Defaults to GitHub-hosted ``ubuntu-24.04`` and routes non-PR repository runs
to a configured self-hosted overflow runner only when queued workflow runs
meet the threshold AND at least one repository-accessible matching runner is
online and idle. Always falls back to ``ubuntu-24.04`` on errors, missing
tokens, or offline/busy runners so jobs never hang in a self-hosted queue.

Uses only the Python standard library.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Callable, Optional

DEFAULT_RUNNER = "ubuntu-24.04"
ALLOWED_REPOSITORY = "zlinksystems/zlink"
BLOCKED_EVENTS = frozenset({"pull_request", "pull_request_target"})
KNOWN_HOSTED_RUNNERS = frozenset({
    "ubuntu-latest",
    "ubuntu-24.04",
    "ubuntu-22.04",
    "ubuntu-20.04",
    "ubuntu-24.04-arm",
    "ubuntu-22.04-arm",
    "windows-latest",
    "windows-2022",
    "windows-2025",
    "windows-11-arm",
})
DEFAULT_API_URL = "https://api.github.com"
DEFAULT_TIMEOUT_SECONDS = 10.0
DEFAULT_QUEUED_THRESHOLD = 1
MAX_PAGINATION_PAGES = 10

HttpGetFn = Callable[[str, str, float], tuple[Optional[int], Optional[dict], Optional[str]]]


def parse_bool(value: Optional[str]) -> bool:
    return (value or "").strip().lower() in ("1", "true", "yes", "on")


def parse_threshold(value: Optional[str], default: int = DEFAULT_QUEUED_THRESHOLD) -> int:
    raw = (value or "").strip()
    if not raw:
        return default
    try:
        parsed = int(raw)
    except ValueError:
        return default
    return parsed if parsed >= 0 else default


def parse_runner_spec(raw: Optional[str]) -> Optional[str | list[str]]:
    text = (raw or "").strip()
    if not text:
        return None
    if text[0] in ('[', '"'):
        try:
            data = json.loads(text)
        except json.JSONDecodeError:
            return None
        if isinstance(data, str):
            stripped = data.strip()
            return stripped or None
        if isinstance(data, list) and data and all(isinstance(item, str) and item.strip() for item in data):
            return [item.strip() for item in data]
        return None
    return text


def runner_labels(spec: str | list[str]) -> list[str]:
    if isinstance(spec, str):
        return [spec]
    return list(spec)


def is_known_hosted_runner(spec: str | list[str]) -> bool:
    labels = runner_labels(spec)
    return len(labels) == 1 and labels[0].lower() in KNOWN_HOSTED_RUNNERS


def matches_labels(runner_obj: dict, required_labels: list[str]) -> bool:
    labels = runner_obj.get("labels")
    if not isinstance(labels, list):
        return False
    present = {
        str(item.get("name", "")).strip().lower()
        for item in labels
        if isinstance(item, dict)
    }
    return all(req.lower() in present for req in required_labels)


def with_query_params(url: str, **params: object) -> str:
    parsed = urllib.parse.urlsplit(url)
    query = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    existing_keys = {k for k, _ in query}
    for key, value in params.items():
        if key not in existing_keys:
            query.append((key, str(value)))
    new_query = urllib.parse.urlencode(query)
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, new_query, parsed.fragment))


def http_get_json(url: str, token: str, timeout: float = DEFAULT_TIMEOUT_SECONDS) -> tuple[Optional[int], Optional[dict], Optional[str]]:
    req = urllib.request.Request(
        url,
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "zlink-select-linux-runner",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = resp.status
            body = resp.read().decode("utf-8")
            payload = json.loads(body)
            if not isinstance(payload, dict):
                return status, None, "non_object_json"
            return status, payload, None
    except urllib.error.HTTPError as exc:
        return exc.code, None, f"http_{exc.code}"
    except (
        http.client.HTTPException,
        urllib.error.URLError,
        TimeoutError,
        OSError,
        json.JSONDecodeError,
        ValueError,
    ) as exc:
        return None, None, type(exc).__name__


def fetch_paginated_list(
    url: str,
    key: str,
    token: str,
    http_get: HttpGetFn,
    timeout: float,
) -> tuple[Optional[int], Optional[list[dict]], Optional[str]]:
    collected: list[dict] = []
    for page in range(1, MAX_PAGINATION_PAGES + 1):
        page_url = with_query_params(url, per_page=100) if page == 1 else with_query_params(url, per_page=100, page=page)
        status, payload, err = http_get(page_url, token, timeout)
        if err is not None or payload is None:
            return status, None, err or f"http_{status}"
        items = payload.get(key)
        if not isinstance(items, list):
            return status, None, f"invalid_{key}_payload"
        collected.extend(item for item in items if isinstance(item, dict))
        if len(items) < 100:
            break
    return 200, collected, None


def group_allows_repository(
    group: dict,
    repository: str,
    token: str,
    http_get: HttpGetFn,
    timeout: float,
) -> tuple[bool, Optional[str]]:
    # zlinksystems/zlink is a public repository; require explicit public access.
    if group.get("allows_public_repositories") is not True:
        return False, None
    visibility = str(group.get("visibility", "")).strip().lower()
    if visibility == "all":
        return True, None
    if visibility == "selected":
        selected_url = group.get("selected_repositories_url")
        if not isinstance(selected_url, str) or not selected_url.strip():
            return False, None
        status, repos, err = fetch_paginated_list(selected_url.strip(), "repositories", token, http_get, timeout)
        if err is not None or repos is None:
            return False, err or f"http_{status}"
        target = repository.strip().lower()
        return any(str(repo.get("full_name", "")).strip().lower() == target for repo in repos), None
    return False, None


def merge_runners(target: list[dict], seen_ids: set[object], incoming: list[dict]) -> None:
    for runner in incoming:
        if not isinstance(runner, dict):
            continue
        runner_id = runner.get("id")
        if runner_id is not None:
            if runner_id in seen_ids:
                continue
            seen_ids.add(runner_id)
        target.append(runner)


def fetch_accessible_runners(
    api_url: str,
    repository: str,
    token: str,
    http_get: HttpGetFn = http_get_json,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> tuple[Optional[list[dict]], Optional[str]]:
    base = api_url.rstrip("/")
    org = repository.split("/", 1)[0]
    repo_runners_url = f"{base}/repos/{repository}/actions/runners"
    groups_url = f"{base}/orgs/{org}/actions/runner-groups"

    status, groups, err = fetch_paginated_list(groups_url, "runner_groups", token, http_get, timeout)
    if err is not None or groups is None:
        if status in (403, 404):
            repo_status, repo_runners, repo_err = fetch_paginated_list(
                repo_runners_url, "runners", token, http_get, timeout
            )
            if repo_err is None and repo_runners is not None:
                return repo_runners, None
            return None, repo_err or f"http_{repo_status}"
        return None, err or f"http_{status}"

    accessible_runners: list[dict] = []
    seen_ids: set[object] = set()

    for group in groups:
        allowed, allow_err = group_allows_repository(group, repository, token, http_get, timeout)
        if allow_err is not None:
            return None, allow_err
        if not allowed:
            continue
        runners_url = group.get("runners_url")
        if not isinstance(runners_url, str) or not runners_url.strip():
            continue
        g_status, group_runners, g_err = fetch_paginated_list(
            runners_url.strip(), "runners", token, http_get, timeout
        )
        if g_err is not None or group_runners is None:
            return None, g_err or f"http_{g_status}"
        merge_runners(accessible_runners, seen_ids, group_runners)

    # Also include repository-level self-hosted runners when permitted by token scope.
    # 403/404 is expected for org-scoped tokens; transient/5xx/truncated failures fail closed.
    repo_status, repo_runners, repo_err = fetch_paginated_list(
        repo_runners_url, "runners", token, http_get, timeout
    )
    if repo_err is None and repo_runners is not None:
        merge_runners(accessible_runners, seen_ids, repo_runners)
    elif repo_status not in (403, 404):
        return None, repo_err or f"http_{repo_status}"

    return accessible_runners, None


def count_queued_runs(
    api_url: str,
    repository: str,
    token: str,
    current_run_id: str,
    http_get: HttpGetFn = http_get_json,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> tuple[Optional[int], Optional[str]]:
    if not token:
        return None, "missing_gh_token"
    base = api_url.rstrip("/")
    url = f"{base}/repos/{repository}/actions/runs?status=queued&per_page=20"
    status, payload, err = http_get(url, token, timeout)
    if err is not None or payload is None:
        return None, err or f"http_{status}"
    runs = payload.get("workflow_runs")
    if not isinstance(runs, list):
        return None, "invalid_runs_payload"
    current_id = str(current_run_id or "").strip()
    count = sum(
        1
        for run in runs
        if isinstance(run, dict) and str(run.get("id", "")).strip() != current_id
    )
    return count, None


def select_eligible_runner(
    candidate: str | list[str],
    *,
    fallback_runner: str = DEFAULT_RUNNER,
    api_url: str,
    repository: str,
    runner_status_token: str,
    http_get: HttpGetFn,
    timeout: float,
    reason_prefix: str,
) -> tuple[str | list[str], str]:
    status_token = (runner_status_token or "").strip()
    if not status_token:
        return fallback_runner, f"{reason_prefix}_no_runner_status_token"

    runners, err = fetch_accessible_runners(
        api_url,
        repository,
        status_token,
        http_get=http_get,
        timeout=timeout,
    )
    if err is not None or runners is None:
        return fallback_runner, f"{reason_prefix}_runner_status_error:{err}"

    req_labels = runner_labels(candidate)
    matching = [r for r in runners if isinstance(r, dict) and matches_labels(r, req_labels)]
    online = [r for r in matching if r.get("status") == "online"]
    idle = [r for r in online if r.get("busy") is False]
    if idle:
        return candidate, f"{reason_prefix}_runner_idle"
    if online:
        return fallback_runner, f"{reason_prefix}_runners_busy"
    return fallback_runner, f"{reason_prefix}_runners_offline"


def select_runner(
    *,
    event_name: str,
    repository: str,
    run_id: str = "",
    single_worker: bool = False,
    explicit_runner_raw: str = "",
    overflow_runner_raw: str = "",
    gh_token: str = "",
    runner_status_token: str = "",
    queued_threshold: int = DEFAULT_QUEUED_THRESHOLD,
    default_runner: str = DEFAULT_RUNNER,
    api_url: str = DEFAULT_API_URL,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    http_get: HttpGetFn = http_get_json,
) -> tuple[str | list[str], str]:
    normalized_default = (default_runner or "").strip()
    fallback_runner = (
        normalized_default
        if normalized_default.lower() in KNOWN_HOSTED_RUNNERS
        else DEFAULT_RUNNER
    )

    # 1. Security boundary: pull requests and forks never touch self-hosted runners.
    normalized_event = (event_name or "").strip().lower()
    if normalized_event in BLOCKED_EVENTS:
        return fallback_runner, f"security_boundary_event:{normalized_event}"
    normalized_repo = (repository or "").strip()
    if normalized_repo != ALLOWED_REPOSITORY:
        return fallback_runner, "security_boundary_repo"

    # 2. single_worker runs always stay on the default GitHub-hosted runner.
    if single_worker:
        return fallback_runner, "single_worker"

    # 3. Explicit runner override (non-PR, non-fork, non-single_worker).
    if (explicit_runner_raw or "").strip():
        explicit = parse_runner_spec(explicit_runner_raw)
        if explicit is None:
            return fallback_runner, "invalid_explicit_runner_fallback"
        if is_known_hosted_runner(explicit):
            return explicit, "explicit_override_hosted"
        return select_eligible_runner(
            explicit,
            fallback_runner=fallback_runner,
            api_url=api_url,
            repository=normalized_repo,
            runner_status_token=runner_status_token,
            http_get=http_get,
            timeout=timeout,
            reason_prefix="explicit_override",
        )

    # 4. Automatic overflow routing when GitHub Actions queue is backed up.
    if not (overflow_runner_raw or "").strip():
        return fallback_runner, "no_overflow_runner_configured"
    overflow = parse_runner_spec(overflow_runner_raw)
    if overflow is None:
        return fallback_runner, "invalid_overflow_runner_fallback"

    queued_count, err = count_queued_runs(
        api_url,
        normalized_repo,
        (gh_token or "").strip(),
        run_id,
        http_get=http_get,
        timeout=timeout,
    )
    if err is not None or queued_count is None:
        return fallback_runner, f"queue_check_error:{err}"
    if queued_count < queued_threshold:
        return fallback_runner, f"queue_below_threshold:{queued_count}<{queued_threshold}"

    # 5. Repository-accessible online/idle check to prevent 24-hour stalls.
    return select_eligible_runner(
        overflow,
        fallback_runner=fallback_runner,
        api_url=api_url,
        repository=normalized_repo,
        runner_status_token=runner_status_token,
        http_get=http_get,
        timeout=timeout,
        reason_prefix=f"overflow_queued_{queued_count}",
    )


def write_github_output(output_path: str, runner: str | list[str], reason: str) -> None:
    clean_reason = reason.replace("\r", " ").replace("\n", " ").strip()
    with open(output_path, "a", encoding="utf-8") as handle:
        handle.write(f"runner={json.dumps(runner)}\n")
        handle.write(f"reason={clean_reason}\n")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Select a Linux runner for GitHub Actions jobs.")
    parser.add_argument("--event-name", default=os.environ.get("EVENT_NAME", os.environ.get("GITHUB_EVENT_NAME", "")))
    parser.add_argument("--repository", default=os.environ.get("REPOSITORY", os.environ.get("GITHUB_REPOSITORY", "")))
    parser.add_argument("--run-id", default=os.environ.get("RUN_ID", os.environ.get("GITHUB_RUN_ID", "")))
    parser.add_argument("--single-worker", action="store_true", default=parse_bool(os.environ.get("SINGLE_WORKER")))
    parser.add_argument("--explicit-runner", default=os.environ.get("ZLINK_LINUX_RUNNER", ""))
    parser.add_argument("--overflow-runner", default=os.environ.get("ZLINK_LINUX_OVERFLOW_RUNNER", ""))
    parser.add_argument(
        "--queued-threshold",
        type=int,
        default=parse_threshold(os.environ.get("ZLINK_LINUX_QUEUED_THRESHOLD"), DEFAULT_QUEUED_THRESHOLD),
    )
    parser.add_argument("--default-runner", default=os.environ.get("DEFAULT_RUNNER", DEFAULT_RUNNER))
    parser.add_argument("--api-url", default=os.environ.get("GITHUB_API_URL", DEFAULT_API_URL))
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_SECONDS)
    parser.add_argument("--github-output", default=os.environ.get("GITHUB_OUTPUT", ""))
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    runner, reason = select_runner(
        event_name=args.event_name,
        repository=args.repository,
        run_id=args.run_id,
        single_worker=args.single_worker,
        explicit_runner_raw=args.explicit_runner,
        overflow_runner_raw=args.overflow_runner,
        gh_token=os.environ.get("GH_TOKEN", ""),
        runner_status_token=os.environ.get("RUNNER_STATUS_TOKEN", ""),
        queued_threshold=args.queued_threshold,
        default_runner=args.default_runner,
        api_url=args.api_url,
        timeout=args.timeout,
    )
    if args.github_output:
        write_github_output(args.github_output, runner, reason)
    print(f"runner={json.dumps(runner)} reason={reason}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
