#!/usr/bin/env python3
"""Tests for post-submit Bazel failure detection."""

from datetime import datetime, timezone
import unittest
import io
import json
import sys
import urllib.parse
import urllib.error
from unittest import mock

from post_submit_failure_tracker import (
    cloud_logging_filter,
    detect_failures,
    failed_test_targets,
    get_access_token,
    get_build_logs,
    get_builds,
    is_failed_post_submit_build,
    issue_title,
    main,
    plan_issue_actions,
    report_marker,
    run_detection,
    run_scan,
    scan_builds,
    scan_start_time,
)


class FailedTestTargetsTest(unittest.TestCase):

    def test_failed_target(self):
        log = "//tests/integration:table_type_changes.spec FAILED in 11.1s"
        self.assertEqual(
            failed_test_targets(log),
            ["//tests/integration:table_type_changes.spec"],
        )

    def test_timeout(self):
        log = "//tests/integration:jit.spec TIMEOUT in 60.0s"
        self.assertEqual(
            failed_test_targets(log),
            ["//tests/integration:jit.spec"],
        )

    def test_passed_and_flaky_are_ignored(self):
        log = (
            "//cli:passed_test PASSED in 1.0s\n"
            "//cli:flaky_test FLAKY in 2.0s"
        )
        self.assertEqual(failed_test_targets(log), [])

    def test_duplicate_targets(self):
        log = (
            "//cli:failed_test FAILED in 1.0s\n"
            "//cli:failed_test FAILED in 1.0s"
        )
        self.assertEqual(
            failed_test_targets(log),
            ["//cli:failed_test"],
        )

    def test_unrelated_logs_are_ignored(self):
        log = "Build started\nDownloading dependencies\nBuild completed"
        self.assertEqual(failed_test_targets(log), [])

    def test_cloud_build_step_prefix(self):
        log = (
            'Step #2 - "tests": '
            '//tests/integration:table_type_changes.spec '
            'FAILED in 11.1s'
        )

        self.assertEqual(
            failed_test_targets(log),
            ["//tests/integration:table_type_changes.spec"],
        )

class IssuePlanningTest(unittest.TestCase):

    TARGET = "//tests/integration:table_type_changes.spec"

    def test_issue_title(self):
        self.assertEqual(
            issue_title(self.TARGET),
            f"[Post-submit failure] {self.TARGET}",
        )

    def test_create_when_no_issue_exists(self):
        self.assertEqual(
            plan_issue_actions([self.TARGET], []),
            [{
                "action": "create",
                "target": self.TARGET,
                "title": issue_title(self.TARGET),
                "component_id": 2240089,
            }],
        )

    def test_update_existing_open_issue(self):
        existing = [{
            "id": 123,
            "title": issue_title(self.TARGET),
            "status": "OPEN",
            "component_id": 2240089,
        }]

        self.assertEqual(
            plan_issue_actions([self.TARGET], existing),
            [{
                "action": "update",
                "target": self.TARGET,
                "issue_id": 123,
            }],
        )

    def test_closed_issue_does_not_block_creation(self):
        existing = [{
            "id": 123,
            "title": issue_title(self.TARGET),
            "status": "CLOSED",
            "component_id": 2240089,
        }]

        self.assertEqual(
            plan_issue_actions([self.TARGET], existing)[0]["action"],
            "create",
        )

    def test_duplicate_targets_create_one_action(self):
        actions = plan_issue_actions(
            [self.TARGET, self.TARGET], []
        )
        self.assertEqual(len(actions), 1)

    def test_issue_from_other_component_is_ignored(self):
        existing = [{
            "id": 123,
            "title": issue_title(self.TARGET),
            "status": "OPEN",
            "component_id": 1193995,
        }]

        actions = plan_issue_actions([self.TARGET], existing)

        self.assertEqual(len(actions), 1)
        self.assertEqual(actions[0]["action"], "create")

    def test_multiple_targets(self):
        other = "//tests/integration:jit.spec"

        actions = plan_issue_actions(
            [self.TARGET, other], []
        )

        self.assertEqual(len(actions), 2)
        self.assertEqual(
            {action["target"] for action in actions},
            {self.TARGET, other},
        )
        self.assertTrue(
            all(action["action"] == "create" for action in actions)
        )

    def test_skips_already_reported_build(self):
        marker = report_marker("build-123", self.TARGET)

        existing = [{
            "id": 123,
            "title": issue_title(self.TARGET),
            "status": "OPEN",
            "component_id": 2240089,
            "reported_markers": [marker],
        }]

        actions = plan_issue_actions(
            [self.TARGET], existing, build_id="build-123"
        )

        self.assertEqual(actions, [])

    def test_new_build_updates_existing_issue(self):
        existing = [{
            "id": 123,
            "title": issue_title(self.TARGET),
            "status": "OPEN",
            "component_id": 2240089,
            "reported_markers": [
                report_marker("build-123", self.TARGET),
            ],
        }]

        actions = plan_issue_actions(
            [self.TARGET], existing, build_id="build-456"
        )

        self.assertEqual(actions, [{
            "action": "update",
            "target": self.TARGET,
            "issue_id": 123,
        }])

class CloudLoggingFilterTest(unittest.TestCase):

    def test_valid_build_id(self):
        build_id = "12345678-1234-1234-1234-123456789abc"

        result = cloud_logging_filter(build_id)

        self.assertIn(
            f'resource.labels.build_id="{build_id}"',
            result,
        )
        self.assertIn('resource.type="build"', result)
        self.assertIn(
            "projects/dataform-open-source/logs/cloudbuild",
            result,
        )

    def test_invalid_build_id(self):
        with self.assertRaisesRegex(ValueError, "Invalid Cloud Build ID"):
            cloud_logging_filter('invalid" OR severity>=ERROR')

class GetBuildLogsTest(unittest.TestCase):

    BUILD_ID = "12345678-1234-1234-1234-123456789abc"

    def test_single_page(self):
        payload = {
            "entries": [{
                "timestamp": "2026-12-14T10:00:00Z",
                "textPayload": (
                    "//tests/integration:table_type_changes.spec "
                    "FAILED in 11.1s"
                ),
            }]
        }

        response = io.BytesIO(json.dumps(payload).encode("utf-8"))

        with mock.patch(
            "post_submit_failure_tracker.urllib.request.urlopen",
            return_value=response,
        ) as urlopen:
            result = get_build_logs(self.BUILD_ID, "test-token")

        self.assertIn("table_type_changes.spec FAILED", result)
        urlopen.assert_called_once()

    def test_multiple_pages(self):
        pages = [
            {
                "entries": [{
                    "timestamp": "2026-12-14T10:00:00Z",
                    "textPayload": "//cli:first_test FAILED in 1.0s",
                }],
                "nextPageToken": "page-2",
            },
            {
                "entries": [{
                    "timestamp": "2026-12-14T10:01:00Z",
                    "textPayload": "//cli:second_test FAILED in 2.0s",
                }],
            },
        ]

        responses = [
            io.BytesIO(json.dumps(page).encode("utf-8"))
            for page in pages
        ]

        with mock.patch(
            "post_submit_failure_tracker.urllib.request.urlopen",
            side_effect=responses,
        ) as urlopen:
            result = get_build_logs(self.BUILD_ID, "test-token")

        self.assertIn("//cli:first_test FAILED", result)
        self.assertIn("//cli:second_test FAILED", result)
        self.assertEqual(urlopen.call_count, 2)

        second_request = urlopen.call_args_list[1].args[0]
        second_body = json.loads(second_request.data)
        self.assertEqual(second_body["pageToken"], "page-2")

    def test_empty_response(self):
        response = io.BytesIO(b'{"entries": []}')

        with mock.patch(
            "post_submit_failure_tracker.urllib.request.urlopen",
            return_value=response,
        ):
            result = get_build_logs(self.BUILD_ID, "test-token")

        self.assertEqual(result, "")

    def test_api_error_is_propagated(self):
        with mock.patch(
            "post_submit_failure_tracker.urllib.request.urlopen",
            side_effect=OSError("Cloud Logging unavailable"),
        ):
            with self.assertRaisesRegex(
                OSError, "Cloud Logging unavailable"
            ):
                get_build_logs(self.BUILD_ID, "test-token")

    def test_repeated_page_token(self):
        page = {
            "entries": [{"textPayload": "//cli:test FAILED in 1.0s"}],
            "nextPageToken": "same-token",
        }

        def fake_urlopen(request, timeout=60):
            return io.BytesIO(json.dumps(page).encode("utf-8"))

        with mock.patch(
            "post_submit_failure_tracker.urllib.request.urlopen",
            side_effect=fake_urlopen,
        ) as urlopen:
            with self.assertRaisesRegex(
                RuntimeError, "Repeated Cloud Logging page token"
            ):
                get_build_logs(self.BUILD_ID, "test-token")

        self.assertEqual(urlopen.call_count, 2)

    def test_pagination_limit(self):
        counter = 0

        def fake_urlopen(request, timeout=60):
            nonlocal counter
            counter += 1
            page = {
                "entries": [
                    {"textPayload": f"Log entry {counter}"}
                ],
                "nextPageToken": f"page-{counter}",
            }
            return io.BytesIO(json.dumps(page).encode("utf-8"))

        with mock.patch(
            "post_submit_failure_tracker.urllib.request.urlopen",
            side_effect=fake_urlopen,
        ) as urlopen:
            with self.assertRaisesRegex(
                RuntimeError,
                "Cloud Logging pagination limit exceeded",
            ):
                get_build_logs(self.BUILD_ID, "test-token")

        self.assertEqual(urlopen.call_count, 50)

    def test_invalid_entries_response(self):
        response = io.BytesIO(b'{"entries": null}')
        build_id = "12345678-1234-1234-1234-123456789abc"

        with mock.patch(
            "post_submit_failure_tracker.urllib.request.urlopen",
            return_value=response,
        ) as urlopen:
            with self.assertRaisesRegex(
                ValueError, "Invalid Cloud Logging API response"
            ):
                get_build_logs(build_id, "test-token")

        urlopen.assert_called_once()

class FailedPostSubmitBuildTest(unittest.TestCase):

    TRIGGER_ID = "test-trigger-123"

    def test_failed_tests_on_main(self):
        build = {
            "buildTriggerId": self.TRIGGER_ID,
            "substitutions": {"BRANCH_NAME": "main"},
            "status": "FAILURE",
            "steps": [
                {"id": "tests", "status": "FAILURE"},
            ],
        }

        self.assertTrue(
            is_failed_post_submit_build(build, self.TRIGGER_ID)
        )

    def test_ignores_unrelated_failures(self):
        base = {
            "buildTriggerId": self.TRIGGER_ID,
            "substitutions": {"BRANCH_NAME": "main"},
            "status": "FAILURE",
            "steps": [{"id": "tests", "status": "FAILURE"}],
        }

        cases = [
            {"buildTriggerId": "other-trigger"},
            {"substitutions": {"BRANCH_NAME": "main_v1"}},
            {"status": "SUCCESS"},
            {"steps": [{"id": "tests", "status": "SUCCESS"}]},
            {"steps": [
                {"id": "verify-npm-from-ci-registry", "status": "FAILURE"}
            ]},
        ]

        for changes in cases:
            with self.subTest(changes=changes):
                build = {**base, **changes}
                self.assertFalse(
                    is_failed_post_submit_build(build, self.TRIGGER_ID)
                )

class GetBuildsTest(unittest.TestCase):

    def test_single_page(self):
        payload = {
            "builds": [
                {"id": "build-1", "status": "FAILURE"},
                {"id": "build-2", "status": "SUCCESS"},
            ]
        }

        response = io.BytesIO(json.dumps(payload).encode("utf-8"))

        with mock.patch(
            "post_submit_failure_tracker.urllib.request.urlopen",
            return_value=response,
        ) as urlopen:
            result = get_builds("test-token")

        self.assertEqual(len(result), 2)
        self.assertEqual(result[0]["id"], "build-1")
        self.assertEqual(result[1]["id"], "build-2")
        urlopen.assert_called_once()

    def test_multiple_pages(self):
        pages = [
            {
                "builds": [{"id": "build-1"}],
                "nextPageToken": "page-2",
            },
            {
                "builds": [{"id": "build-2"}],
            },
        ]

        responses = [
            io.BytesIO(json.dumps(page).encode("utf-8"))
            for page in pages
        ]

        with mock.patch(
            "post_submit_failure_tracker.urllib.request.urlopen",
            side_effect=responses,
        ) as urlopen:
            result = get_builds("test-token")

        self.assertEqual(
            [build["id"] for build in result],
            ["build-1", "build-2"],
        )
        self.assertEqual(urlopen.call_count, 2)

        second_request = urlopen.call_args_list[1].args[0]
        self.assertIn("pageToken=page-2", second_request.full_url)

    def test_time_filter(self):
        since = datetime(2026, 12, 14, 10, 0, tzinfo=timezone.utc)
        response = io.BytesIO(b'{"builds": []}')

        with mock.patch(
            "post_submit_failure_tracker.urllib.request.urlopen",
            return_value=response,
        ) as urlopen:
            get_builds("test-token", since=since)

        request = urlopen.call_args.args[0]
        params = urllib.parse.parse_qs(
            urllib.parse.urlparse(request.full_url).query
        )

        self.assertEqual(
            params["filter"][0],
            'create_time > "2026-12-14T10:00:00Z"',
        )

    def test_repeated_page_token(self):
        page = {
            "builds": [{"id": "build-1"}],
            "nextPageToken": "same-token",
        }

        def fake_urlopen(request, timeout=60):
            return io.BytesIO(json.dumps(page).encode("utf-8"))

        with mock.patch(
            "post_submit_failure_tracker.urllib.request.urlopen",
            side_effect=fake_urlopen,
        ) as urlopen:
            with self.assertRaisesRegex(
                RuntimeError, "Repeated Cloud Build page token"
            ):
                get_builds("test-token")

        self.assertEqual(urlopen.call_count, 2)

    def test_pagination_limit(self):
        counter = 0

        def fake_urlopen(request, timeout=60):
            nonlocal counter
            counter += 1
            page = {
                "builds": [{"id": f"build-{counter}"}],
                "nextPageToken": f"page-{counter}",
            }
            return io.BytesIO(json.dumps(page).encode("utf-8"))

        with mock.patch(
            "post_submit_failure_tracker.urllib.request.urlopen",
            side_effect=fake_urlopen,
        ) as urlopen:
            with self.assertRaisesRegex(
                RuntimeError, "Cloud Build pagination limit exceeded"
            ):
                get_builds("test-token")

        self.assertEqual(urlopen.call_count, 50)

    def test_api_error_is_propagated(self):
        with mock.patch(
            "post_submit_failure_tracker.urllib.request.urlopen",
            side_effect=urllib.error.HTTPError(
                url="https://cloudbuild.googleapis.com",
                code=403,
                msg="Forbidden",
                hdrs={},
                fp=None,
            ),
        ) as urlopen:
            with self.assertRaises(urllib.error.HTTPError) as error:
                get_builds("test-token")

        self.assertEqual(error.exception.code, 403)
        urlopen.assert_called_once()

    def test_invalid_builds_response(self):
        response = io.BytesIO(b'{"builds": null}')

        with mock.patch(
            "post_submit_failure_tracker.urllib.request.urlopen",
            return_value=response,
        ):
            with self.assertRaisesRegex(
                ValueError, "Invalid Cloud Build API response"
            ):
                get_builds("test-token")

class ReportMarkerTest(unittest.TestCase):

    TARGET = "//tests/integration:table_type_changes.spec"

    def test_same_build_and_target(self):
        first = report_marker("build-123", self.TARGET)
        second = report_marker("build-123", self.TARGET)

        self.assertEqual(first, second)

    def test_different_builds(self):
        first = report_marker("build-123", self.TARGET)
        second = report_marker("build-456", self.TARGET)

        self.assertNotEqual(first, second)

    def test_different_targets(self):
        first = report_marker("build-123", self.TARGET)
        second = report_marker("build-123", "//cli:failed_test")

        self.assertNotEqual(first, second)

class ScanBuildsTest(unittest.TestCase):

    def test_failed_build_creates_action(self):
        build_id = "12345678-1234-1234-1234-123456789abc"
        target = "//tests/integration:table_type_changes.spec"

        builds = [{
            "id": build_id,
            "buildTriggerId": "trigger-123",
            "substitutions": {"BRANCH_NAME": "main"},
            "status": "FAILURE",
            "steps": [{"id": "tests", "status": "FAILURE"}],
        }]

        fetch_logs = mock.Mock(
            return_value=f"{target} FAILED in 11.1s"
        )
        fetch_issues = mock.Mock(return_value=[])

        actions = scan_builds(
            builds, "trigger-123", fetch_logs, fetch_issues
        )

        self.assertEqual(len(actions), 1)
        self.assertEqual(actions[0]["action"], "create")
        self.assertEqual(actions[0]["target"], target)
        self.assertEqual(actions[0]["build_id"], build_id)
        self.assertEqual(
            actions[0]["marker"],
            report_marker(build_id, target),
        )

        fetch_logs.assert_called_once_with(build_id)
        fetch_issues.assert_called_once_with([target])

    def test_ignores_successful_build(self):
        builds = [{
            "id": "12345678-1234-1234-1234-123456789abc",
            "buildTriggerId": "trigger-123",
            "substitutions": {"BRANCH_NAME": "main"},
            "status": "SUCCESS",
            "steps": [{"id": "tests", "status": "SUCCESS"}],
        }]

        fetch_logs = mock.Mock()
        fetch_issues = mock.Mock()

        actions = scan_builds(
            builds, "trigger-123", fetch_logs, fetch_issues
        )

        self.assertEqual(actions, [])
        fetch_logs.assert_not_called()
        fetch_issues.assert_not_called()

    def test_ignores_non_main_branch(self):
        builds = [{
            "id": "12345678-1234-1234-1234-123456789abc",
            "buildTriggerId": "trigger-123",
            "substitutions": {"BRANCH_NAME": "main_v1"},
            "status": "FAILURE",
            "steps": [{"id": "tests", "status": "FAILURE"}],
        }]

        fetch_logs = mock.Mock()
        fetch_issues = mock.Mock()

        actions = scan_builds(
            builds, "trigger-123", fetch_logs, fetch_issues
        )

        self.assertEqual(actions, [])
        fetch_logs.assert_not_called()
        fetch_issues.assert_not_called()

    def test_missing_logs_do_not_create_actions(self):
        builds = [{
            "id": "12345678-1234-1234-1234-123456789abc",
            "buildTriggerId": "trigger-123",
            "substitutions": {"BRANCH_NAME": "main"},
            "status": "FAILURE",
            "steps": [{"id": "tests", "status": "FAILURE"}],
        }]

        fetch_logs = mock.Mock(return_value="")
        fetch_issues = mock.Mock()

        actions = scan_builds(
            builds, "trigger-123", fetch_logs, fetch_issues
        )

        self.assertEqual(actions, [])
        fetch_logs.assert_called_once()
        fetch_issues.assert_not_called()

    def test_duplicate_build_ids_are_processed_once(self):
        build_id = "12345678-1234-1234-1234-123456789abc"
        target = "//tests/integration:table_type_changes.spec"

        build = {
            "id": build_id,
            "buildTriggerId": "trigger-123",
            "substitutions": {"BRANCH_NAME": "main"},
            "status": "FAILURE",
            "steps": [{"id": "tests", "status": "FAILURE"}],
        }

        fetch_logs = mock.Mock(
            return_value=f"{target} FAILED in 11.1s"
        )
        fetch_issues = mock.Mock(return_value=[])

        actions = scan_builds(
            [build, build],
            "trigger-123",
            fetch_logs,
            fetch_issues,
        )

        self.assertEqual(len(actions), 1)
        self.assertEqual(actions[0]["build_id"], build_id)
        fetch_logs.assert_called_once_with(build_id)
        fetch_issues.assert_called_once_with([target])

    def test_unresolved_build_does_not_create_issue(self):
        build_id = "12345678-1234-1234-1234-123456789abc"

        builds = [{
            "id": build_id,
            "buildTriggerId": "trigger-123",
            "substitutions": {"BRANCH_NAME": "main"},
            "status": "FAILURE",
            "steps": [{"id": "tests", "status": "FAILURE"}],
        }]

        fetch_logs = mock.Mock(return_value="")
        fetch_issues = mock.Mock()

        with self.assertLogs(level="WARNING"):
            actions = scan_builds(
                builds, "trigger-123", fetch_logs, fetch_issues
            )

        self.assertEqual(actions, [])
        fetch_logs.assert_called_once_with(build_id)
        fetch_issues.assert_not_called()

    def test_multiple_failed_targets_in_one_build(self):
        build_id = "12345678-1234-1234-1234-123456789abc"
        targets = [
            "//tests/integration:table_type_changes.spec",
            "//tests/integration:view_type_changes.spec",
        ]

        builds = [{
            "id": build_id,
            "buildTriggerId": "trigger-123",
            "substitutions": {"BRANCH_NAME": "main"},
            "status": "FAILURE",
            "steps": [{"id": "tests", "status": "FAILURE"}],
        }]

        fetch_logs = mock.Mock(return_value="\n".join(
            f"{target} FAILED in 11.1s" for target in targets
        ))
        fetch_issues = mock.Mock(return_value=[])

        actions = scan_builds(
            builds, "trigger-123", fetch_logs, fetch_issues
        )

        self.assertEqual(len(actions), 2)
        self.assertEqual(
            {action["target"] for action in actions},
            set(targets),
        )
        self.assertEqual(
            {action["marker"] for action in actions},
            {report_marker(build_id, target) for target in targets},
        )
        fetch_logs.assert_called_once_with(build_id)
        fetch_issues.assert_called_once_with(targets)

class ScanStartTimeTest(unittest.TestCase):

    def test_default_24_hours(self):
        now = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)

        result = scan_start_time(now=now)

        self.assertEqual(
            result,
            datetime(2026, 12, 13, 12, 0, tzinfo=timezone.utc),
        )

    def test_custom_48_hours(self):
        now = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)

        result = scan_start_time(hours=48, now=now)

        self.assertEqual(
            result,
            datetime(2026, 12, 12, 12, 0, tzinfo=timezone.utc),
        )

    def test_invalid_scan_windows(self):
        now = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)

        for hours in (0, -1, 169, 1.5, True):
            with self.subTest(hours=hours):
                with self.assertRaisesRegex(
                    ValueError, "Scan window must be between"
                ):
                    scan_start_time(hours=hours, now=now)

class RunScanTest(unittest.TestCase):

    def test_run_scan_passes_time_window(self):
        since = datetime(2026, 12, 13, 12, 0, tzinfo=timezone.utc)

        with mock.patch(
            "post_submit_failure_tracker.scan_start_time",
            return_value=since,
        ) as start_time, mock.patch(
            "post_submit_failure_tracker.get_builds",
            return_value=[],
        ) as get_builds:
            result = run_scan(
                "test-token",
                "trigger-123",
                fetch_issues=mock.Mock(),
                hours=24,
            )

        self.assertEqual(result, [])
        start_time.assert_called_once_with(hours=24)
        get_builds.assert_called_once_with("test-token", since=since)

    def test_run_scan_prepares_failure_action(self):
        build_id = "12345678-1234-1234-1234-123456789abc"
        target = "//tests/integration:table_type_changes.spec"

        build = {
            "id": build_id,
            "buildTriggerId": "trigger-123",
            "substitutions": {"BRANCH_NAME": "main"},
            "status": "FAILURE",
            "steps": [{"id": "tests", "status": "FAILURE"}],
        }

        with mock.patch(
            "post_submit_failure_tracker.get_builds",
            return_value=[build],
        ), mock.patch(
            "post_submit_failure_tracker.get_build_logs",
            return_value=f"{target} FAILED in 11.1s",
        ) as get_logs:
            actions = run_scan(
                "test-token",
                "trigger-123",
                fetch_issues=lambda targets: [],
            )

        self.assertEqual(len(actions), 1)
        self.assertEqual(actions[0]["action"], "create")
        self.assertEqual(actions[0]["target"], target)
        self.assertEqual(actions[0]["build_id"], build_id)
        self.assertEqual(
            actions[0]["marker"],
            report_marker(build_id, target),
        )
        get_logs.assert_called_once_with(build_id, "test-token")

class DetectFailuresTest(unittest.TestCase):

    def test_detects_failed_target(self):
        build_id = "12345678-1234-1234-1234-123456789abc"
        target = "//tests/integration:table_type_changes.spec"

        builds = [{
            "id": build_id,
            "buildTriggerId": "trigger-123",
            "substitutions": {"BRANCH_NAME": "main"},
            "status": "FAILURE",
            "steps": [{"id": "tests", "status": "FAILURE"}],
        }]

        fetch_logs = mock.Mock(
            return_value=f"{target} FAILED in 11.1s"
        )

        failures = detect_failures(
            builds, "trigger-123", fetch_logs
        )

        self.assertEqual(failures, [{
            "build_id": build_id,
            "target": target,
            "marker": report_marker(build_id, target),
        }])

        fetch_logs.assert_called_once_with(build_id)

    def test_unresolved_when_no_failed_targets(self):
        build_id = "12345678-1234-1234-1234-123456789abc"

        builds = [{
            "id": build_id,
            "buildTriggerId": "trigger-123",
            "substitutions": {"BRANCH_NAME": "main"},
            "status": "FAILURE",
            "steps": [{"id": "tests", "status": "FAILURE"}],
        }]

        fetch_logs = mock.Mock(return_value="")

        with self.assertLogs(level="WARNING") as logs:
            failures = detect_failures(
                builds, "trigger-123", fetch_logs
            )

        self.assertEqual(failures, [{
            "build_id": build_id,
            "status": "unresolved",
            "reason": "no_failed_targets_detected",
        }])

        fetch_logs.assert_called_once_with(build_id)
        self.assertIn(build_id, logs.output[0])

    def test_duplicate_build_ids_are_processed_once(self):
        build_id = "12345678-1234-1234-1234-123456789abc"
        target = "//tests/integration:table_type_changes.spec"

        build = {
            "id": build_id,
            "buildTriggerId": "trigger-123",
            "substitutions": {"BRANCH_NAME": "main"},
            "status": "FAILURE",
            "steps": [{"id": "tests", "status": "FAILURE"}],
        }

        fetch_logs = mock.Mock(
            return_value=f"{target} FAILED in 11.1s"
        )

        failures = detect_failures(
            [build, build], "trigger-123", fetch_logs
        )

        self.assertEqual(len(failures), 1)
        self.assertEqual(failures[0]["build_id"], build_id)
        self.assertEqual(failures[0]["target"], target)
        fetch_logs.assert_called_once_with(build_id)

    def test_duplicate_unresolved_build_is_reported_once(self):
        build_id = "12345678-1234-1234-1234-123456789abc"

        build = {
            "id": build_id,
            "buildTriggerId": "trigger-123",
            "substitutions": {"BRANCH_NAME": "main"},
            "status": "FAILURE",
            "steps": [{"id": "tests", "status": "FAILURE"}],
        }

        fetch_logs = mock.Mock(return_value="")

        with self.assertLogs(level="WARNING"):
            failures = detect_failures(
                [build, build], "trigger-123", fetch_logs
            )

        self.assertEqual(failures, [{
            "build_id": build_id,
            "status": "unresolved",
            "reason": "no_failed_targets_detected",
        }])
        fetch_logs.assert_called_once_with(build_id)


class RunDetectionTest(unittest.TestCase):

    def test_detects_failure_without_publishing(self):
        build_id = "12345678-1234-1234-1234-123456789abc"
        target = "//tests/integration:table_type_changes.spec"

        build = {
            "id": build_id,
            "buildTriggerId": "trigger-123",
            "substitutions": {"BRANCH_NAME": "main"},
            "status": "FAILURE",
            "steps": [{"id": "tests", "status": "FAILURE"}],
        }

        with mock.patch(
            "post_submit_failure_tracker.get_builds",
            return_value=[build],
        ) as get_builds, mock.patch(
            "post_submit_failure_tracker.get_build_logs",
            return_value=f"{target} FAILED in 11.1s",
        ) as get_logs:
            failures = run_detection(
                "test-token", "trigger-123", hours=24
            )

        self.assertEqual(len(failures), 1)
        self.assertEqual(failures[0]["target"], target)
        self.assertEqual(failures[0]["build_id"], build_id)

        get_builds.assert_called_once()
        get_logs.assert_called_once_with(build_id, "test-token")

class AccessTokenTest(unittest.TestCase):

    def test_get_access_token(self):
        with mock.patch.dict(
            "os.environ",
            {"CLOUD_BUILD_ACCESS_TOKEN": "fake-token"},
        ):
            token = get_access_token()

        self.assertEqual(token, "fake-token")

    def test_missing_access_token(self):
        with mock.patch.dict("os.environ", {}, clear=True):
            with self.assertRaisesRegex(
                RuntimeError,
                "Cloud Build access token is unavailable",
            ):
                get_access_token()


class MainCliTest(unittest.TestCase):

    def test_scan_outputs_json_without_publishing(self):
        failures = [{
            "build_id": "build-123",
            "target": "//cli:test",
            "marker": "post-submit:build-123://cli:test",
        }]

        with mock.patch.object(
            sys, "argv",
            ["tracker", "--trigger-id", "trigger-123", "--scan"],
        ), mock.patch(
            "post_submit_failure_tracker.get_access_token",
            return_value="fake-token",
        ) as get_token, mock.patch(
            "post_submit_failure_tracker.run_detection",
            return_value=failures,
        ) as detect, mock.patch(
            "sys.stdout", new_callable=io.StringIO,
        ) as output:
            main()

        self.assertEqual(json.loads(output.getvalue()), failures)
        get_token.assert_called_once()
        detect.assert_called_once_with(
            "fake-token", "trigger-123", hours=24
        )

    def test_dry_run_does_not_access_apis(self):
        with mock.patch.object(
            sys, "argv",
            ["tracker", "--trigger-id", "trigger-123", "--dry-run"],
        ), mock.patch(
            "post_submit_failure_tracker.get_access_token",
        ) as get_token, mock.patch(
            "post_submit_failure_tracker.run_detection",
        ) as detect, mock.patch(
            "sys.stdout", new_callable=io.StringIO,
        ) as output:
            main()

        self.assertIn(
            "Dry-run configuration validated.",
            output.getvalue(),
        )
        get_token.assert_not_called()
        detect.assert_not_called()

    def test_scan_auth_failure(self):
        with mock.patch.object(
            sys, "argv",
            ["tracker", "--trigger-id", "trigger-123", "--scan"],
        ), mock.patch(
            "post_submit_failure_tracker.get_access_token",
            side_effect=RuntimeError("ADC unavailable"),
        ), mock.patch(
            "post_submit_failure_tracker.run_detection",
        ) as detect, mock.patch(
            "post_submit_failure_tracker.logging.error",
        ) as log_error:
            with self.assertRaises(SystemExit) as exit_context:
                main()

        self.assertEqual(exit_context.exception.code, 1)
        detect.assert_not_called()
        log_error.assert_called_once_with(
            "Read-only scan failed. Check API access and service permissions."
        )

    def test_scan_api_failure(self):
        with mock.patch.object(
            sys, "argv",
            ["tracker", "--trigger-id", "trigger-123", "--scan"],
        ), mock.patch(
            "post_submit_failure_tracker.get_access_token",
            return_value="fake-token",
        ), mock.patch(
            "post_submit_failure_tracker.run_detection",
            side_effect=OSError("Cloud Build unavailable"),
        ), mock.patch(
            "post_submit_failure_tracker.logging.error",
        ) as log_error:
            with self.assertRaises(SystemExit) as exit_context:
                main()

        self.assertEqual(exit_context.exception.code, 1)
        log_error.assert_called_once_with(
            "Read-only scan failed. Check API access and service permissions."
        )


if __name__ == "__main__":
    unittest.main()