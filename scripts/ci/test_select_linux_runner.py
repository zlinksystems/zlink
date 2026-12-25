"""Unit and workflow static checks for scripts/ci/select_linux_runner.py."""

from __future__ import annotations

import http.client
import io
import json
import os
import re
import tempfile
import unittest
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

import select_linux_runner as selector

REPO = Path(__file__).resolve().parents[2]
WORKFLOWS = REPO / ".github" / "workflows"

ALLOWED_REPO = "zlinksystems/zlink"
OVERFLOW_LIST = ["self-hosted", "linux", "x64", "custom-overflow"]
OVERFLOW_JSON = json.dumps(OVERFLOW_LIST)

API = "https://api.github.com"
RUNS_URL = f"{API}/repos/{ALLOWED_REPO}/actions/runs"
GROUPS_URL = f"{API}/orgs/zlinksystems/actions/runner-groups"
REPO_RUNNERS_URL = f"{API}/repos/{ALLOWED_REPO}/actions/runners"

TARGET_WORKFLOWS = (
    "core-release-check.yml",
    "framework-cpp.yml",
    "framework-dotnet.yml",
    "framework-format.yml",
    "framework-java.yml",
    "framework-node.yml",
    "scheduled-failure-guard.yml",
)

REUSABLE_WORKFLOWS = tuple(name for name in TARGET_WORKFLOWS if name != "scheduled-failure-guard.yml")


def make_runner(labels: list[str], status: str = "online", busy: bool = False, runner_id: int = 1) -> dict:
    return {
        "id": runner_id,
        "name": f"test-runner-{runner_id}",
        "status": status,
        "busy": busy,
        "labels": [{"name": label} for label in labels],
    }


def make_group(
    group_id: int,
    *,
    visibility: str = "all",
    allows_public: bool = True,
    runners_url: str | None = None,
    selected_repos_url: str | None = None,
) -> dict:
    return {
        "id": group_id,
        "name": f"group-{group_id}",
        "visibility": visibility,
        "allows_public_repositories": allows_public,
        "runners_url": runners_url or f"{GROUPS_URL}/{group_id}/runners",
        "selected_repositories_url": selected_repos_url or f"{GROUPS_URL}/{group_id}/repositories",
    }


def make_http(responses: dict[str, tuple[int | None, dict | None, str | None]]):
    calls: list[tuple[str, str]] = []

    def fake_get(url: str, token: str, timeout: float):
        calls.append((url, token))
        for prefix, resp in responses.items():
            if url.split("?", 1)[0] == prefix:
                return resp
        return 404, None, "http_404"

    return fake_get, calls


def single_group_responses(runners: list[dict], *, queued_runs: list[dict] | None = None) -> dict:
    group = make_group(1, visibility="all", allows_public=True)
    res: dict[str, tuple[int | None, dict | None, str | None]] = {
        GROUPS_URL: (200, {"runner_groups": [group]}, None),
        group["runners_url"]: (200, {"runners": runners}, None),
    }
    if queued_runs is not None:
        res[RUNS_URL] = (200, {"workflow_runs": queued_runs}, None)
    return res


class SecurityBoundaryTest(unittest.TestCase):
    def test_pull_request_events_always_use_hosted_runner_without_api_calls(self):
        fake_get, calls = make_http({})
        for event in ("pull_request", "pull_request_target", "PULL_REQUEST"):
            with self.subTest(event=event):
                runner, reason = selector.select_runner(
                    event_name=event,
                    repository=ALLOWED_REPO,
                    run_id="100",
                    single_worker=False,
                    explicit_runner_raw=OVERFLOW_JSON,
                    overflow_runner_raw=OVERFLOW_JSON,
                    gh_token="gh-tok",
                    runner_status_token="status-tok",
                    http_get=fake_get,
                )
                self.assertEqual("ubuntu-24.04", runner)
                self.assertTrue(reason.startswith("security_boundary_event:"))
                self.assertEqual([], calls)

    def test_fork_or_other_repository_always_uses_hosted_runner_without_api_calls(self):
        fake_get, calls = make_http({})
        for repo in ("someone/zlink", "", "zlinksystems/other"):
            with self.subTest(repo=repo):
                runner, reason = selector.select_runner(
                    event_name="workflow_dispatch",
                    repository=repo,
                    explicit_runner_raw=OVERFLOW_JSON,
                    overflow_runner_raw=OVERFLOW_JSON,
                    gh_token="gh-tok",
                    runner_status_token="status-tok",
                    http_get=fake_get,
                )
                self.assertEqual("ubuntu-24.04", runner)
                self.assertEqual("security_boundary_repo", reason)
                self.assertEqual([], calls)

    def test_single_worker_always_uses_hosted_runner(self):
        fake_get, calls = make_http({})
        runner, reason = selector.select_runner(
            event_name="workflow_dispatch",
            repository=ALLOWED_REPO,
            single_worker=True,
            explicit_runner_raw=OVERFLOW_JSON,
            overflow_runner_raw=OVERFLOW_JSON,
            gh_token="gh-tok",
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("single_worker", reason)
        self.assertEqual([], calls)


class ExplicitOverrideTest(unittest.TestCase):
    def test_known_hosted_linux_override_used_directly(self):
        fake_get, calls = make_http({})
        for raw, expected in (
            ('"ubuntu-24.04-arm"', "ubuntu-24.04-arm"),
            ("ubuntu-22.04", "ubuntu-22.04"),
            ('["ubuntu-latest"]', ["ubuntu-latest"]),
        ):
            with self.subTest(raw=raw):
                runner, reason = selector.select_runner(
                    event_name="workflow_dispatch",
                    repository=ALLOWED_REPO,
                    explicit_runner_raw=raw,
                    gh_token="gh-tok",
                    runner_status_token="",
                    http_get=fake_get,
                )
                self.assertEqual(expected, runner)
                self.assertEqual("explicit_override_hosted", reason)
                self.assertEqual([], calls)

    def test_self_hosted_override_without_status_token_falls_back_to_hosted(self):
        fake_get, calls = make_http({})
        runner, reason = selector.select_runner(
            event_name="workflow_dispatch",
            repository=ALLOWED_REPO,
            explicit_runner_raw=OVERFLOW_JSON,
            gh_token="gh-tok",
            runner_status_token="",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("explicit_override_no_runner_status_token", reason)
        self.assertEqual([], calls)

    def test_self_hosted_override_with_all_busy_runners_falls_back_to_hosted(self):
        fake_get, _ = make_http(
            single_group_responses([make_runner(OVERFLOW_LIST, status="online", busy=True)])
        )
        runner, reason = selector.select_runner(
            event_name="workflow_dispatch",
            repository=ALLOWED_REPO,
            explicit_runner_raw=OVERFLOW_JSON,
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("explicit_override_runners_busy", reason)

    def test_self_hosted_override_with_online_idle_runner_uses_override(self):
        fake_get, _ = make_http(
            single_group_responses([make_runner(OVERFLOW_LIST, status="online", busy=False)])
        )
        runner, reason = selector.select_runner(
            event_name="workflow_dispatch",
            repository=ALLOWED_REPO,
            explicit_runner_raw=OVERFLOW_JSON,
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual(OVERFLOW_LIST, runner)
        self.assertEqual("explicit_override_runner_idle", reason)

    def test_custom_single_label_without_self_hosted_requires_verified_idle_runner(self):
        fake_get, calls = make_http({})
        runner, reason = selector.select_runner(
            event_name="workflow_dispatch",
            repository=ALLOWED_REPO,
            explicit_runner_raw="my-custom-linux",
            runner_status_token="",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("explicit_override_no_runner_status_token", reason)
        self.assertEqual([], calls)

        fake_get, _ = make_http(
            single_group_responses([make_runner(["my-custom-linux"], status="online", busy=True)])
        )
        runner, reason = selector.select_runner(
            event_name="workflow_dispatch",
            repository=ALLOWED_REPO,
            explicit_runner_raw="my-custom-linux",
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("explicit_override_runners_busy", reason)

        fake_get, _ = make_http(
            single_group_responses([make_runner(["my-custom-linux"], status="online", busy=False)])
        )
        runner, reason = selector.select_runner(
            event_name="workflow_dispatch",
            repository=ALLOWED_REPO,
            explicit_runner_raw="my-custom-linux",
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual("my-custom-linux", runner)
        self.assertEqual("explicit_override_runner_idle", reason)

    def test_self_hosted_override_with_offline_runner_falls_back(self):
        fake_get, _ = make_http(
            single_group_responses([make_runner(OVERFLOW_LIST, status="offline", busy=False)])
        )
        runner, reason = selector.select_runner(
            event_name="workflow_dispatch",
            repository=ALLOWED_REPO,
            explicit_runner_raw=OVERFLOW_JSON,
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("explicit_override_runners_offline", reason)

    def test_self_hosted_override_with_api_error_falls_back(self):
        fake_get, _ = make_http({
            GROUPS_URL: (None, None, "TimeoutError"),
        })
        runner, reason = selector.select_runner(
            event_name="workflow_dispatch",
            repository=ALLOWED_REPO,
            explicit_runner_raw=OVERFLOW_JSON,
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("explicit_override_runner_status_error:TimeoutError", reason)

    def test_invalid_explicit_override_falls_back(self):
        runner, reason = selector.select_runner(
            event_name="workflow_dispatch",
            repository=ALLOWED_REPO,
            explicit_runner_raw="[not-json",
            runner_status_token="status-tok",
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("invalid_explicit_runner_fallback", reason)


class RunnerGroupScopeTest(unittest.TestCase):
    def test_ignores_disallowed_group_and_private_only_group_with_same_labels(self):
        other_selected = make_group(10, visibility="selected", allows_public=True)
        no_public = make_group(11, visibility="all", allows_public=False)
        fake_get, _ = make_http({
            RUNS_URL: (200, {"workflow_runs": [{"id": 999}]}, None),
            GROUPS_URL: (200, {"runner_groups": [other_selected, no_public]}, None),
            other_selected["selected_repositories_url"]: (
                200,
                {"repositories": [{"full_name": "zlinksystems/other-repo"}]},
                None,
            ),
            other_selected["runners_url"]: (
                200,
                {"runners": [make_runner(OVERFLOW_LIST, status="online", busy=False, runner_id=10)]},
                None,
            ),
            no_public["runners_url"]: (
                200,
                {"runners": [make_runner(OVERFLOW_LIST, status="online", busy=False, runner_id=11)]},
                None,
            ),
        })
        runner, reason = selector.select_runner(
            event_name="schedule",
            repository=ALLOWED_REPO,
            run_id="1",
            overflow_runner_raw=OVERFLOW_JSON,
            gh_token="gh-tok",
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("overflow_queued_1_runners_offline", reason)

    def test_selects_idle_runner_only_from_group_allowing_this_public_repo(self):
        other_selected = make_group(10, visibility="selected", allows_public=True)
        allowed_selected = make_group(20, visibility="selected", allows_public=True)
        fake_get, _ = make_http({
            RUNS_URL: (200, {"workflow_runs": [{"id": 999}]}, None),
            GROUPS_URL: (200, {"runner_groups": [other_selected, allowed_selected]}, None),
            other_selected["selected_repositories_url"]: (
                200,
                {"repositories": [{"full_name": "zlinksystems/other-repo"}]},
                None,
            ),
            other_selected["runners_url"]: (
                200,
                {"runners": [make_runner(OVERFLOW_LIST, status="online", busy=False, runner_id=10)]},
                None,
            ),
            allowed_selected["selected_repositories_url"]: (
                200,
                {"repositories": [{"full_name": ALLOWED_REPO}]},
                None,
            ),
            allowed_selected["runners_url"]: (
                200,
                {"runners": [make_runner(OVERFLOW_LIST, status="online", busy=False, runner_id=20)]},
                None,
            ),
        })
        runner, reason = selector.select_runner(
            event_name="schedule",
            repository=ALLOWED_REPO,
            run_id="1",
            overflow_runner_raw=OVERFLOW_JSON,
            gh_token="gh-tok",
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual(OVERFLOW_LIST, runner)
        self.assertEqual("overflow_queued_1_runner_idle", reason)

    def test_selected_group_with_busy_runner_does_not_use_other_groups_idle_runner(self):
        other_selected = make_group(10, visibility="selected", allows_public=True)
        allowed_selected = make_group(20, visibility="selected", allows_public=True)
        fake_get, _ = make_http({
            RUNS_URL: (200, {"workflow_runs": [{"id": 999}]}, None),
            GROUPS_URL: (200, {"runner_groups": [other_selected, allowed_selected]}, None),
            other_selected["selected_repositories_url"]: (
                200,
                {"repositories": [{"full_name": "zlinksystems/other-repo"}]},
                None,
            ),
            other_selected["runners_url"]: (
                200,
                {"runners": [make_runner(OVERFLOW_LIST, status="online", busy=False, runner_id=10)]},
                None,
            ),
            allowed_selected["selected_repositories_url"]: (
                200,
                {"repositories": [{"full_name": ALLOWED_REPO}]},
                None,
            ),
            allowed_selected["runners_url"]: (
                200,
                {"runners": [make_runner(OVERFLOW_LIST, status="online", busy=True, runner_id=20)]},
                None,
            ),
        })
        runner, reason = selector.select_runner(
            event_name="schedule",
            repository=ALLOWED_REPO,
            run_id="1",
            overflow_runner_raw=OVERFLOW_JSON,
            gh_token="gh-tok",
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("overflow_queued_1_runners_busy", reason)

    def test_org_groups_403_or_404_falls_back_to_repo_runners(self):
        for org_code in (403, 404):
            with self.subTest(org_code=org_code):
                fake_get, calls = make_http({
                    RUNS_URL: (200, {"workflow_runs": [{"id": 999}]}, None),
                    GROUPS_URL: (org_code, None, f"http_{org_code}"),
                    REPO_RUNNERS_URL: (
                        200,
                        {"runners": [make_runner(OVERFLOW_LIST, status="online", busy=False)]},
                        None,
                    ),
                })
                runner, reason = selector.select_runner(
                    event_name="schedule",
                    repository=ALLOWED_REPO,
                    run_id="1",
                    overflow_runner_raw=OVERFLOW_JSON,
                    gh_token="gh-tok",
                    runner_status_token="status-tok",
                    http_get=fake_get,
                )
                self.assertEqual(OVERFLOW_LIST, runner)
                self.assertEqual("overflow_queued_1_runner_idle", reason)
                self.assertTrue(any(url.startswith(REPO_RUNNERS_URL) for url, _ in calls))

    def test_partial_failure_repo_timeout_after_org_idle_falls_back_to_hosted(self):
        group = make_group(1, visibility="all", allows_public=True)
        fake_get, _ = make_http({
            RUNS_URL: (200, {"workflow_runs": [{"id": 999}]}, None),
            GROUPS_URL: (200, {"runner_groups": [group]}, None),
            group["runners_url"]: (
                200,
                {"runners": [make_runner(OVERFLOW_LIST, status="online", busy=False, runner_id=1)]},
                None,
            ),
            REPO_RUNNERS_URL: (None, None, "TimeoutError"),
        })
        runner, reason = selector.select_runner(
            event_name="schedule",
            repository=ALLOWED_REPO,
            run_id="1",
            overflow_runner_raw=OVERFLOW_JSON,
            gh_token="gh-tok",
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("overflow_queued_1_runner_status_error:TimeoutError", reason)

    def test_partial_failure_group_query_error_with_repo_idle_falls_back_to_hosted(self):
        group = make_group(1, visibility="selected", allows_public=True)
        for fail_key in ("selected_repositories_url", "runners_url"):
            with self.subTest(fail_key=fail_key):
                responses = {
                    RUNS_URL: (200, {"workflow_runs": [{"id": 999}]}, None),
                    GROUPS_URL: (200, {"runner_groups": [group]}, None),
                    group["selected_repositories_url"]: (
                        200,
                        {"repositories": [{"full_name": ALLOWED_REPO}]},
                        None,
                    ),
                    group["runners_url"]: (
                        200,
                        {"runners": [make_runner(OVERFLOW_LIST, status="online", busy=False, runner_id=1)]},
                        None,
                    ),
                    REPO_RUNNERS_URL: (
                        200,
                        {"runners": [make_runner(OVERFLOW_LIST, status="online", busy=False, runner_id=2)]},
                        None,
                    ),
                }
                responses[group[fail_key]] = (None, None, "IncompleteRead")
                fake_get, _ = make_http(responses)
                runner, reason = selector.select_runner(
                    event_name="schedule",
                    repository=ALLOWED_REPO,
                    run_id="1",
                    overflow_runner_raw=OVERFLOW_JSON,
                    gh_token="gh-tok",
                    runner_status_token="status-tok",
                    http_get=fake_get,
                )
                self.assertEqual("ubuntu-24.04", runner)
                self.assertEqual("overflow_queued_1_runner_status_error:IncompleteRead", reason)

    def test_paginated_runner_match_on_second_page(self):
        group = make_group(1, visibility="all", allows_public=True)
        page1_runners = [
            make_runner(OVERFLOW_LIST, status="online", busy=True, runner_id=i)
            for i in range(1, 101)
        ]
        page2_runners = [make_runner(OVERFLOW_LIST, status="online", busy=False, runner_id=101)]

        def paged_get(url, _token, _timeout):
            if url.startswith(RUNS_URL):
                return 200, {"workflow_runs": [{"id": 999}]}, None
            if url.startswith(group["runners_url"]):
                if "page=2" in url:
                    return 200, {"runners": page2_runners}, None
                return 200, {"runners": page1_runners}, None
            if url.startswith(GROUPS_URL):
                return 200, {"runner_groups": [group]}, None
            if url.startswith(REPO_RUNNERS_URL):
                return 403, None, "http_403"
            return 404, None, "http_404"

        runner, reason = selector.select_runner(
            event_name="schedule",
            repository=ALLOWED_REPO,
            run_id="1",
            overflow_runner_raw=OVERFLOW_JSON,
            gh_token="gh-tok",
            runner_status_token="status-tok",
            http_get=paged_get,
        )
        self.assertEqual(OVERFLOW_LIST, runner)
        self.assertEqual("overflow_queued_1_runner_idle", reason)


class OverflowRoutingTest(unittest.TestCase):
    def test_no_overflow_runner_configured_uses_hosted(self):
        fake_get, calls = make_http({})
        runner, reason = selector.select_runner(
            event_name="schedule",
            repository=ALLOWED_REPO,
            overflow_runner_raw="",
            gh_token="gh-tok",
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("no_overflow_runner_configured", reason)
        self.assertEqual([], calls)

    def test_queued_zero_or_only_current_run_uses_hosted(self):
        for runs, expected_reason in (
            ([], "queue_below_threshold:0<1"),
            ([{"id": 12345}], "queue_below_threshold:0<1"),
        ):
            with self.subTest(runs=runs):
                fake_get, calls = make_http({
                    RUNS_URL: (200, {"workflow_runs": runs}, None),
                })
                runner, reason = selector.select_runner(
                    event_name="schedule",
                    repository=ALLOWED_REPO,
                    run_id="12345",
                    overflow_runner_raw=OVERFLOW_JSON,
                    gh_token="gh-tok",
                    runner_status_token="status-tok",
                    http_get=fake_get,
                )
                self.assertEqual("ubuntu-24.04", runner)
                self.assertEqual(expected_reason, reason)
                self.assertEqual(1, len(calls))

    def test_queued_and_idle_online_runner_routes_to_overflow(self):
        fake_get, calls = make_http(
            single_group_responses(
                [make_runner(OVERFLOW_LIST, status="online", busy=False)],
                queued_runs=[{"id": 12345}, {"id": 99999}],
            )
        )
        runner, reason = selector.select_runner(
            event_name="workflow_dispatch",
            repository=ALLOWED_REPO,
            run_id="12345",
            overflow_runner_raw=OVERFLOW_JSON,
            gh_token="gh-tok",
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual(OVERFLOW_LIST, runner)
        self.assertEqual("overflow_queued_1_runner_idle", reason)
        self.assertEqual("gh-tok", calls[0][1])
        self.assertEqual("status-tok", calls[1][1])

    def test_queued_threshold_respected(self):
        fake_get, _ = make_http(
            single_group_responses(
                [make_runner(OVERFLOW_LIST, status="online", busy=False)],
                queued_runs=[{"id": 1}],
            )
        )
        runner, reason = selector.select_runner(
            event_name="schedule",
            repository=ALLOWED_REPO,
            run_id="2",
            overflow_runner_raw=OVERFLOW_JSON,
            gh_token="gh-tok",
            runner_status_token="status-tok",
            queued_threshold=2,
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("queue_below_threshold:1<2", reason)

    def test_offline_runner_falls_back_to_hosted(self):
        fake_get, _ = make_http(
            single_group_responses(
                [make_runner(OVERFLOW_LIST, status="offline", busy=False)],
                queued_runs=[{"id": 999}],
            )
        )
        runner, reason = selector.select_runner(
            event_name="schedule",
            repository=ALLOWED_REPO,
            run_id="1",
            overflow_runner_raw=OVERFLOW_JSON,
            gh_token="gh-tok",
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("overflow_queued_1_runners_offline", reason)

    def test_busy_runner_falls_back_to_hosted(self):
        fake_get, _ = make_http(
            single_group_responses(
                [make_runner(OVERFLOW_LIST, status="online", busy=True)],
                queued_runs=[{"id": 999}],
            )
        )
        runner, reason = selector.select_runner(
            event_name="schedule",
            repository=ALLOWED_REPO,
            run_id="1",
            overflow_runner_raw=OVERFLOW_JSON,
            gh_token="gh-tok",
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("overflow_queued_1_runners_busy", reason)

    def test_label_mismatch_falls_back_to_hosted(self):
        fake_get, _ = make_http(
            single_group_responses(
                [make_runner(["self-hosted", "linux", "x64"], status="online", busy=False)],
                queued_runs=[{"id": 999}],
            )
        )
        runner, reason = selector.select_runner(
            event_name="schedule",
            repository=ALLOWED_REPO,
            run_id="1",
            overflow_runner_raw=OVERFLOW_JSON,
            gh_token="gh-tok",
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("overflow_queued_1_runners_offline", reason)

    def test_missing_runner_status_token_falls_back_to_hosted(self):
        fake_get, calls = make_http({
            RUNS_URL: (200, {"workflow_runs": [{"id": 999}]}, None),
        })
        runner, reason = selector.select_runner(
            event_name="schedule",
            repository=ALLOWED_REPO,
            run_id="1",
            overflow_runner_raw=OVERFLOW_JSON,
            gh_token="gh-tok",
            runner_status_token="",
            http_get=fake_get,
        )
        self.assertEqual("ubuntu-24.04", runner)
        self.assertEqual("overflow_queued_1_no_runner_status_token", reason)
        self.assertEqual(1, len(calls))

    def test_api_errors_and_timeouts_fall_back_to_hosted(self):
        for responses, expected in (
            ({RUNS_URL: (500, None, "http_500")}, "queue_check_error:http_500"),
            ({RUNS_URL: (None, None, "TimeoutError")}, "queue_check_error:TimeoutError"),
            (
                {
                    RUNS_URL: (200, {"workflow_runs": [{"id": 999}]}, None),
                    GROUPS_URL: (502, None, "http_502"),
                },
                "overflow_queued_1_runner_status_error:http_502",
            ),
            (
                {
                    RUNS_URL: (200, {"workflow_runs": [{"id": 999}]}, None),
                    GROUPS_URL: (None, None, "URLError"),
                },
                "overflow_queued_1_runner_status_error:URLError",
            ),
            (
                {
                    RUNS_URL: (200, {"workflow_runs": [{"id": 999}]}, None),
                    GROUPS_URL: (403, None, "http_403"),
                    REPO_RUNNERS_URL: (500, None, "http_500"),
                },
                "overflow_queued_1_runner_status_error:http_500",
            ),
        ):
            with self.subTest(expected=expected):
                fake_get, _ = make_http(responses)
                runner, reason = selector.select_runner(
                    event_name="schedule",
                    repository=ALLOWED_REPO,
                    run_id="1",
                    overflow_runner_raw=OVERFLOW_JSON,
                    gh_token="gh-tok",
                    runner_status_token="status-tok",
                    http_get=fake_get,
                )
                self.assertEqual("ubuntu-24.04", runner)
                self.assertEqual(expected, reason)


class WindowsDefaultRunnerTest(unittest.TestCase):
    WIN_OVERFLOW_LIST = ["self-hosted", "windows", "x64", "win-overflow"]
    WIN_OVERFLOW_JSON = json.dumps(WIN_OVERFLOW_LIST)

    def test_unset_variables_return_windows_2022(self):
        fake_get, calls = make_http({})
        runner, reason = selector.select_runner(
            event_name="workflow_dispatch",
            repository=ALLOWED_REPO,
            default_runner="windows-2022",
            http_get=fake_get,
        )
        self.assertEqual("windows-2022", runner)
        self.assertEqual("no_overflow_runner_configured", reason)
        self.assertEqual([], calls)

    def test_pull_request_and_fork_always_return_windows_2022(self):
        fake_get, calls = make_http({})
        for event, repo in (
            ("pull_request", ALLOWED_REPO),
            ("pull_request_target", ALLOWED_REPO),
            ("workflow_dispatch", "someone/zlink"),
        ):
            with self.subTest(event=event, repo=repo):
                runner, reason = selector.select_runner(
                    event_name=event,
                    repository=repo,
                    default_runner="windows-2022",
                    explicit_runner_raw=self.WIN_OVERFLOW_JSON,
                    overflow_runner_raw=self.WIN_OVERFLOW_JSON,
                    gh_token="gh-tok",
                    runner_status_token="status-tok",
                    http_get=fake_get,
                )
                self.assertEqual("windows-2022", runner)
                self.assertTrue(reason.startswith("security_boundary_"))
                self.assertEqual([], calls)

    def test_known_hosted_windows_override_used_directly(self):
        fake_get, calls = make_http({})
        for raw in ("windows-latest", "windows-2025", "windows-11-arm"):
            with self.subTest(raw=raw):
                runner, reason = selector.select_runner(
                    event_name="workflow_dispatch",
                    repository=ALLOWED_REPO,
                    default_runner="windows-2022",
                    explicit_runner_raw=raw,
                    http_get=fake_get,
                )
                self.assertEqual(raw, runner)
                self.assertEqual("explicit_override_hosted", reason)
                self.assertEqual([], calls)

    def test_queued_and_idle_online_windows_runner_routes_to_overflow(self):
        fake_get, _ = make_http(
            single_group_responses(
                [make_runner(self.WIN_OVERFLOW_LIST, status="online", busy=False)],
                queued_runs=[{"id": 999}],
            )
        )
        runner, reason = selector.select_runner(
            event_name="workflow_dispatch",
            repository=ALLOWED_REPO,
            run_id="1",
            default_runner="windows-2022",
            overflow_runner_raw=self.WIN_OVERFLOW_JSON,
            gh_token="gh-tok",
            runner_status_token="status-tok",
            http_get=fake_get,
        )
        self.assertEqual(self.WIN_OVERFLOW_LIST, runner)
        self.assertEqual("overflow_queued_1_runner_idle", reason)

    def test_offline_busy_error_and_incomplete_read_fall_back_to_windows_2022(self):
        cases = (
            (
                single_group_responses(
                    [make_runner(self.WIN_OVERFLOW_LIST, status="offline", busy=False)],
                    queued_runs=[{"id": 999}],
                ),
                "status-tok",
                "overflow_queued_1_runners_offline",
            ),
            (
                single_group_responses(
                    [make_runner(self.WIN_OVERFLOW_LIST, status="online", busy=True)],
                    queued_runs=[{"id": 999}],
                ),
                "status-tok",
                "overflow_queued_1_runners_busy",
            ),
            (
                {RUNS_URL: (200, {"workflow_runs": [{"id": 999}]}, None)},
                "",
                "overflow_queued_1_no_runner_status_token",
            ),
            (
                {
                    RUNS_URL: (200, {"workflow_runs": [{"id": 999}]}, None),
                    GROUPS_URL: (502, None, "http_502"),
                },
                "status-tok",
                "overflow_queued_1_runner_status_error:http_502",
            ),
            (
                {
                    RUNS_URL: (200, {"workflow_runs": [{"id": 999}]}, None),
                    GROUPS_URL: (None, None, "IncompleteRead"),
                },
                "status-tok",
                "overflow_queued_1_runner_status_error:IncompleteRead",
            ),
        )
        for responses, status_token, expected_reason in cases:
            with self.subTest(expected_reason=expected_reason):
                fake_get, _ = make_http(responses)
                runner, reason = selector.select_runner(
                    event_name="schedule",
                    repository=ALLOWED_REPO,
                    run_id="1",
                    default_runner="windows-2022",
                    overflow_runner_raw=self.WIN_OVERFLOW_JSON,
                    gh_token="gh-tok",
                    runner_status_token=status_token,
                    http_get=fake_get,
                )
                self.assertEqual("windows-2022", runner)
                self.assertEqual(expected_reason, reason)

    def test_cli_default_runner_windows_2022_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "github_output"
            env = {
                "EVENT_NAME": "workflow_dispatch",
                "REPOSITORY": ALLOWED_REPO,
                "GITHUB_OUTPUT": str(out_path),
            }
            with patch.dict(os.environ, env, clear=True), redirect_stdout(io.StringIO()):
                code = selector.main(["--default-runner", "windows-2022"])
            self.assertEqual(0, code)
            kv = dict(line.split("=", 1) for line in out_path.read_text(encoding="utf-8").splitlines())
            self.assertEqual("windows-2022", json.loads(kv["runner"]))
            self.assertEqual("no_overflow_runner_configured", kv["reason"])

    def test_untrusted_default_runner_falls_back_to_ubuntu_24_04(self):
        runner, _ = selector.select_runner(
            event_name="pull_request",
            repository=ALLOWED_REPO,
            default_runner="self-hosted",
        )
        self.assertEqual("ubuntu-24.04", runner)


class HttpAndMainTest(unittest.TestCase):
    def test_incomplete_read_is_caught_and_falls_back_with_exit_zero(self):
        def raise_incomplete(*args, **kwargs):
            raise http.client.IncompleteRead(b'{"runners":', 10)

        with patch.object(urllib.request, "urlopen", side_effect=raise_incomplete):
            status, payload, err = selector.http_get_json(GROUPS_URL, "tok", 5.0)
        self.assertEqual((None, None, "IncompleteRead"), (status, payload, err))

        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "github_output"
            env = {
                "EVENT_NAME": "workflow_dispatch",
                "REPOSITORY": ALLOWED_REPO,
                "GITHUB_OUTPUT": str(out_path),
                "ZLINK_LINUX_RUNNER": OVERFLOW_JSON,
                "RUNNER_STATUS_TOKEN": "status-tok",
            }
            with patch.dict(os.environ, env, clear=True), \
                    patch.object(urllib.request, "urlopen", side_effect=raise_incomplete), \
                    redirect_stdout(io.StringIO()):
                code = selector.main([])
            self.assertEqual(0, code)
            kv = dict(line.split("=", 1) for line in out_path.read_text(encoding="utf-8").splitlines())
            self.assertEqual("ubuntu-24.04", json.loads(kv["runner"]))
            self.assertEqual("explicit_override_runner_status_error:IncompleteRead", kv["reason"])

    def test_writes_json_runner_and_reason_to_github_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "github_output"
            env = {
                "EVENT_NAME": "pull_request",
                "REPOSITORY": ALLOWED_REPO,
                "GITHUB_OUTPUT": str(out_path),
                "ZLINK_LINUX_RUNNER": OVERFLOW_JSON,
                "ZLINK_LINUX_OVERFLOW_RUNNER": OVERFLOW_JSON,
            }
            with patch.dict(os.environ, env, clear=True), redirect_stdout(io.StringIO()):
                code = selector.main([])
            self.assertEqual(0, code)
            lines = out_path.read_text(encoding="utf-8").splitlines()
            kv = dict(line.split("=", 1) for line in lines)
            self.assertEqual("ubuntu-24.04", json.loads(kv["runner"]))
            self.assertEqual("security_boundary_event:pull_request", kv["reason"])


class WorkflowStaticTest(unittest.TestCase):
    def job_bodies(self, text: str) -> dict[str, str]:
        parts = re.split(r"^  ([\w-]+):\n", text.split("\njobs:\n", 1)[1], flags=re.M)
        return dict(zip(parts[1::2], parts[2::2]))

    def test_all_target_workflows_use_select_runner_without_hardcoded_self_hosted(self):
        for name in TARGET_WORKFLOWS:
            text = (WORKFLOWS / name).read_text(encoding="utf-8")
            jobs = self.job_bodies(text)
            with self.subTest(workflow=name):
                self.assertIn("select-runner", jobs)
                sel = jobs["select-runner"]
                self.assertIn("runs-on: ubuntu-24.04\n", sel)
                self.assertIn("      actions: read\n", sel)
                self.assertIn("      contents: read\n", sel)
                self.assertIn("python3 scripts/ci/select_linux_runner.py", sel)
                self.assertIn("EVENT_NAME: ${{ github.event_name }}", sel)
                self.assertIn("REPOSITORY: ${{ github.repository }}", sel)
                self.assertNotIn("zlink-ws", text)

                for job_name, body in jobs.items():
                    if job_name == "select-runner":
                        continue
                    runs_on = re.search(r"^    runs-on: (.+)$", body, re.M)
                    if runs_on:
                        line = runs_on.group(1)
                        self.assertNotIn("vars.ZLINK_LINUX_RUNNER", line, f"{name}:{job_name}")
                        self.assertNotIn("self-hosted", line, f"{name}:{job_name}")
                        if "needs.select-runner.outputs.runner" in line:
                            self.assertIsNotNone(
                                re.search(
                                    r"^    needs:\s*(\[[^\]]*select-runner[^\]]*\]|select-runner|\n(?:      - .+\n)*      - select-runner)",
                                    body,
                                    re.M,
                                ),
                                f"{name}:{job_name} missing needs: select-runner",
                            )

    def test_framework_cpp_windows_uses_select_runner_and_caps_parallelism_at_8(self):
        text = (WORKFLOWS / "framework-cpp.yml").read_text(encoding="utf-8")
        jobs = self.job_bodies(text)
        sel = jobs["select-runner"]
        # Must run even when inputs.windows_only is true.
        self.assertIsNone(re.search(r"^    if:", sel, re.M))
        self.assertIn("windows_runner: ${{ steps.select-windows.outputs.runner }}", sel)
        self.assertIn("ZLINK_LINUX_RUNNER: ${{ vars.ZLINK_CPP_WINDOWS_RUNNER }}", sel)
        self.assertIn("ZLINK_LINUX_OVERFLOW_RUNNER: ${{ vars.ZLINK_CPP_WINDOWS_OVERFLOW_RUNNER }}", sel)
        self.assertIn("python3 scripts/ci/select_linux_runner.py --default-runner windows-2022", sel)

        win = jobs["framework-cpp-windows"]
        self.assertIsNotNone(re.search(r"^    needs: select-runner$", win, re.M))
        runs_on = re.search(r"^    runs-on: (.+)$", win, re.M)
        self.assertIsNotNone(runs_on)
        self.assertEqual("${{ fromJSON(needs.select-runner.outputs.windows_runner) }}", runs_on.group(1))
        self.assertNotIn("vars.ZLINK_CPP_WINDOWS_RUNNER", runs_on.group(1))
        self.assertIn("$cap = [math]::Min(8, $configured)", win)
        self.assertIn("$value = [math]::Max(1, [math]::Min($cap, $byMemory))", win)
        self.assertIn("$value = [math]::Max(1, $cap)", win)

    def test_framework_java_skips_select_runner_when_skip_tests_is_true(self):
        text = (WORKFLOWS / "framework-java.yml").read_text(encoding="utf-8")
        jobs = self.job_bodies(text)
        self.assertIn("    if: ${{ !inputs.skip_tests }}\n", jobs["select-runner"])
        self.assertIn(
            "    if: ${{ always() && !cancelled() && (inputs.skip_tests || needs.select-runner.result == 'success') }}\n",
            jobs["framework-java"],
        )

    def test_reusable_workflows_declare_optional_status_token_secret(self):
        for name in REUSABLE_WORKFLOWS:
            text = (WORKFLOWS / name).read_text(encoding="utf-8")
            with self.subTest(workflow=name):
                self.assertRegex(
                    text,
                    r"workflow_call:\n[\s\S]*?    secrets:\n      ZLINK_RUNNER_STATUS_TOKEN:\n        required: false",
                )

    def test_every_caller_grants_effective_actions_permission_and_passes_status_token(self):
        checked = 0
        for path in sorted(WORKFLOWS.glob("*.yml")):
            text = path.read_text(encoding="utf-8")
            if "\njobs:\n" not in text:
                continue
            top_header = text.split("\njobs:\n", 1)[0]
            top_perm = re.search(r"^permissions:\n((?:  .+\n)+)", top_header, re.M)
            top_actions = None
            if top_perm:
                m = re.search(r"^  actions: (read|write)\n", top_perm.group(1), re.M)
                top_actions = m.group(1) if m else None
            for job_name, body in self.job_bodies(text).items():
                for wf in REUSABLE_WORKFLOWS:
                    if f"uses: ./.github/workflows/{wf}" in body:
                        checked += 1
                        with self.subTest(caller=path.name, job=job_name, target=wf):
                            # Job-level permissions override (do not merge with) workflow-level permissions.
                            job_perm = re.search(r"^    permissions:\n((?:      .+\n)+)", body, re.M)
                            if job_perm:
                                m = re.search(r"^      actions: (read|write)\n", job_perm.group(1), re.M)
                                effective_actions = m.group(1) if m else None
                            else:
                                effective_actions = top_actions
                            if wf == "framework-cpp.yml":
                                self.assertEqual("write", effective_actions, f"{path.name}:{job_name} must grant actions: write")
                            else:
                                self.assertIn(effective_actions, ("read", "write"), f"{path.name}:{job_name} missing effective actions permission")
                            self.assertIn("ZLINK_RUNNER_STATUS_TOKEN", body)
        self.assertGreater(checked, 0)

    def step_bodies(self, job_body: str) -> dict[str, str]:
        steps_section = job_body.split("\n    steps:\n", 1)[1]
        raw_steps = re.split(r"(?m)^      - ", steps_section)
        result: dict[str, str] = {}
        for block in raw_steps[1:]:
            match = re.search(r"(?m)^        id:\s*([\w-]+)\s*$", block)
            if match:
                result[match.group(1)] = block
        return result

    def test_framework_cpp_linux_uses_dedicated_overflow_runner_var(self):
        cpp_text = (WORKFLOWS / "framework-cpp.yml").read_text(encoding="utf-8")
        sel = self.job_bodies(cpp_text)["select-runner"]
        steps = self.step_bodies(sel)
        self.assertIn("select", steps)
        self.assertIn("select-windows", steps)
        self.assertRegex(
            steps["select"],
            r"(?m)^          ZLINK_LINUX_OVERFLOW_RUNNER:\s*\$\{\{\s*vars\.ZLINK_CPP_LINUX_OVERFLOW_RUNNER\s*\}\}\s*$",
        )
        self.assertNotIn("vars.ZLINK_CPP_WINDOWS_OVERFLOW_RUNNER", steps["select"])
        self.assertRegex(
            steps["select-windows"],
            r"(?m)^          ZLINK_LINUX_OVERFLOW_RUNNER:\s*\$\{\{\s*vars\.ZLINK_CPP_WINDOWS_OVERFLOW_RUNNER\s*\}\}\s*$",
        )
        self.assertNotIn("vars.ZLINK_CPP_LINUX_OVERFLOW_RUNNER", steps["select-windows"])
        self.assertNotIn("vars.ZLINK_LINUX_OVERFLOW_RUNNER", cpp_text)
        for path in sorted(WORKFLOWS.glob("*.yml")):
            if path.name == "framework-cpp.yml":
                continue
            with self.subTest(workflow=path.name):
                self.assertNotIn(
                    "ZLINK_CPP_LINUX_OVERFLOW_RUNNER",
                    path.read_text(encoding="utf-8"),
                    f"{path.name} must not read ZLINK_CPP_LINUX_OVERFLOW_RUNNER",
                )

    def test_no_workflow_or_template_readme_references_legacy_linux_runner_var(self):
        checked_paths = sorted(WORKFLOWS.glob("*.yml")) + [
            REPO / "scripts/templates/README.md",
            REPO / "scripts/templates/README.ko.md",
        ]
        for path in checked_paths:
            with self.subTest(path=str(path.relative_to(REPO))):
                self.assertNotIn(
                    "ZLINK_CPP_LINUX_RUNNER",
                    path.read_text(encoding="utf-8"),
                    f"{path.relative_to(REPO)} still references ZLINK_CPP_LINUX_RUNNER",
                )


if __name__ == "__main__":
    unittest.main()
