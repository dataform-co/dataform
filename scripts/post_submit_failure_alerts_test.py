#!/usr/bin/env python3
"""Tests for scripts/post_submit_failure_alerts.py."""

import importlib.machinery
import importlib.util
import io
from unittest import mock
import json
import os
import tempfile
import unittest

SCRIPTS = os.path.dirname(os.path.abspath(__file__))
_loader = importlib.machinery.SourceFileLoader(
    "post_submit_failure_alerts",
    os.path.join(SCRIPTS, "post_submit_failure_alerts.py"),
)
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
alerts = importlib.util.module_from_spec(_spec)
_loader.exec_module(alerts)


class FailedTestTargetsTest(unittest.TestCase):

    def parse_events(self, events):
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", suffix=".json"
        ) as f:
            for event in events:
                f.write(json.dumps(event) + "\n")
            f.flush()
            return alerts.failed_test_targets(f.name)

    def summary(self, label, status):
        return {
            "id": {"testSummary": {"label": label}},
            "testSummary": {"overallStatus": status},
        }

    def test_passed_test_is_ignored(self):
        events = [self.summary("//cli:passed_test", "PASSED")]
        self.assertEqual(self.parse_events(events), [])

    def test_failed_test(self):
        events = [self.summary("//cli:failed_test", "FAILED")]
        self.assertEqual(
            self.parse_events(events),
            ["//cli:failed_test"],
        )

    def test_timeout(self):
        events = [self.summary("//cli:timeout_test", "TIMEOUT")]
        self.assertEqual(
            self.parse_events(events),
            ["//cli:timeout_test"],
        )

    def test_flaky(self):
        events = [self.summary("//cli:flaky_test", "FLAKY")]
        self.assertEqual(self.parse_events(events), [])

    def test_multiple_failures(self):
        events = [
            self.summary("//cli:passed_test", "PASSED"),
            self.summary("//cli:failed_b", "FAILED"),
            self.summary("//cli:failed_a", "FAILED"),
            self.summary("//cli:failed_b", "FAILED"),
        ]
        self.assertEqual(
            self.parse_events(events),
            ["//cli:failed_a", "//cli:failed_b"],
        )

    def test_unrelated_events_are_ignored(self):
        events = [
            {"id": {"started": {}}, "started": {}},
            self.summary("//cli:passed_test", "PASSED"),
        ]
        self.assertEqual(self.parse_events(events), [])

    def test_jit_integration_failure(self):
        events = [
            self.summary("//tests/integration:jit.spec", "FAILED"),
            self.summary("//tests/integration:other.spec", "PASSED"),
        ]

        self.assertEqual(
            self.parse_events(events),
            ["//tests/integration:jit.spec"],
        )

    def test_other_failure_statuses(self):
        statuses = (
            "FAILED_TO_BUILD",
            "INCOMPLETE",
            "REMOTE_FAILURE",
            "TOOL_HALTED_BEFORE_TESTING",
        )

        events = [
            self.summary("//cli:test_" + status.lower(), status)
            for status in statuses
        ]

        expected = sorted(
            "//cli:test_" + status.lower()
            for status in statuses
        )

        self.assertEqual(self.parse_events(events), expected)

class FormatFailureAlertTest(unittest.TestCase):

    DETAILS = {
        "commit_sha": "abc123",
        "build_id": "build-123",
        "build_url": "https://example.com/build-123",
    }

    def test_alert_contains_unique_marker(self):
        result = alerts.format_failure_alert(self.DETAILS, [])

        self.assertIn(
            "<!-- post-submit-failure:build-123 -->",
            result,
        )

    def test_different_builds_have_different_markers(self):
        first = alerts.alert_marker("build-123")
        second = alerts.alert_marker("build-456")

        self.assertNotEqual(first, second)

    def test_alert_contains_build_metadata(self):
        result = alerts.format_failure_alert(self.DETAILS, [])

        self.assertIn("abc123", result)
        self.assertIn("build-123", result)
        self.assertIn("https://example.com/build-123", result)

    def test_alert_contains_failed_targets(self):
        result = alerts.format_failure_alert(
            self.DETAILS,
            ["//cli:failed_test", "//core:another_failed_test"],
        )

        self.assertIn("//cli:failed_test", result)
        self.assertIn("//core:another_failed_test", result)

    def test_alert_without_failed_targets(self):
        result = alerts.format_failure_alert(self.DETAILS, [])

        self.assertIn("No failing test targets identified", result)

    def test_affected_targets_heading(self):
        result = alerts.format_failure_alert(
            self.DETAILS,
            ["//tests/integration:jit.spec"],
        )

        self.assertIn("### Affected test targets", result)
        self.assertNotIn("### Failing test targets", result)

class GitHubApiTest(unittest.TestCase):

    def test_missing_token(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(ValueError, "GITHUB_TOKEN must be set"):
                alerts.github_api("GET", "/repos/dataform-co/dataform/issues")

    def test_get_request(self):
        response = mock.MagicMock()
        response.read.return_value = b'{"number": 123}'
        response.__enter__.return_value = response

        with mock.patch.dict(os.environ, {"GITHUB_TOKEN": "test-token"}):
            with mock.patch.object(
                alerts.urllib.request, "urlopen", return_value=response
            ) as urlopen:
                result = alerts.github_api(
                    "GET", "/repos/dataform-co/dataform/issues/123"
                )

        self.assertEqual(result, {"number": 123})

        request = urlopen.call_args.args[0]
        self.assertEqual(request.get_method(), "GET")
        self.assertEqual(
            request.get_header("Authorization"), "Bearer test-token"
        )

    def test_post_request(self):
        response = mock.MagicMock()
        response.read.return_value = b'{"id": 456}'
        response.__enter__.return_value = response

        with mock.patch.dict(os.environ, {"GITHUB_TOKEN": "test-token"}):
            with mock.patch.object(
                alerts.urllib.request, "urlopen", return_value=response
            ) as urlopen:
                result = alerts.github_api(
                    "POST",
                    "/repos/dataform-co/dataform/issues/123/comments",
                    {"body": "Test alert"},
                )

        self.assertEqual(result, {"id": 456})

        request = urlopen.call_args.args[0]
        self.assertEqual(request.get_method(), "POST")
        self.assertEqual(
            json.loads(request.data.decode("utf-8")),
            {"body": "Test alert"},
        )

    def test_empty_response(self):
        response = mock.MagicMock()
        response.read.return_value = b""
        response.__enter__.return_value = response

        with mock.patch.dict(os.environ, {"GITHUB_TOKEN": "test-token"}):
            with mock.patch.object(
                alerts.urllib.request, "urlopen", return_value=response
            ):
                result = alerts.github_api("GET", "/test")

        self.assertIsNone(result)

class FindAlertIssueTest(unittest.TestCase):

    def issue(self, author="github-actions[bot]", marker=True,
              state="open", label="post-submit-failure"):
        return {
            "number": 123,
            "user": {"login": author},
            "labels": [{"name": label}],
            "body": alerts.ISSUE_MARKER if marker else "Other issue",
            "state": state,
        }

    def test_finds_matching_issue(self):
        issue = self.issue()

        self.assertEqual(
            alerts.find_alert_issue([issue]),
            issue,
        )

    def test_wrong_author_is_ignored(self):
        self.assertIsNone(
            alerts.find_alert_issue([self.issue(author="someone-else")])
        )

    def test_missing_marker_is_ignored(self):
        self.assertIsNone(
            alerts.find_alert_issue([self.issue(marker=False)])
        )

    def test_closed_issue_is_ignored(self):
        self.assertIsNone(
            alerts.find_alert_issue([self.issue(state="closed")])
        )

    def test_wrong_label_is_ignored(self):
        self.assertIsNone(
            alerts.find_alert_issue([self.issue(label="other-label")])
        )

    def test_pull_request_is_ignored(self):
        issue = self.issue()
        issue["pull_request"] = {"url": "https://example.com/pr"}

        self.assertIsNone(
            alerts.find_alert_issue([issue])
        )

    def test_no_matching_issue(self):
        self.assertIsNone(alerts.find_alert_issue([]))

class GitHubApiPagesTest(unittest.TestCase):

    def test_single_page(self):
        items = [{"id": 1}, {"id": 2}]

        with mock.patch.object(
            alerts, "github_api", return_value=items
        ) as api:
            result = alerts.github_api_pages("/repos/test/issues")

        self.assertEqual(result, items)
        api.assert_called_once_with(
            "GET", "/repos/test/issues?per_page=100&page=1"
        )

    def test_multiple_pages(self):
        first_page = [{"id": i} for i in range(100)]
        second_page = [{"id": 100}]

        with mock.patch.object(
            alerts, "github_api",
            side_effect=[first_page, second_page]
        ) as api:
            result = alerts.github_api_pages("/repos/test/issues")

        self.assertEqual(len(result), 101)
        self.assertEqual(result[-1], {"id": 100})
        self.assertEqual(api.call_count, 2)
        self.assertEqual(
            api.call_args_list[1].args,
            ("GET", "/repos/test/issues?per_page=100&page=2"),
        )

    def test_invalid_response(self):
        with mock.patch.object(
            alerts, "github_api", return_value={"message": "Error"}
        ):
            with self.assertRaisesRegex(ValueError, "Expected a list"):
                alerts.github_api_pages("/repos/test/issues")

class GetIssueCommentsTest(unittest.TestCase):

    def test_get_issue_comments(self):
        comments = [
            {"id": 1, "body": "First alert"},
            {"id": 2, "body": "Second alert"},
        ]

        with mock.patch.object(
            alerts, "github_api_pages", return_value=comments
        ) as pages:
            result = alerts.get_issue_comments(123)

        self.assertEqual(result, comments)
        pages.assert_called_once_with(
            "/repos/dataform-co/dataform/issues/123/comments"
        )

    def test_empty_comments(self):
        with mock.patch.object(
            alerts, "github_api_pages", return_value=[]
        ):
            result = alerts.get_issue_comments(123)

        self.assertEqual(result, [])

    def test_api_error_is_propagated(self):
        with mock.patch.object(
            alerts, "github_api_pages",
            side_effect=RuntimeError("GitHub API unavailable")
        ):
            with self.assertRaisesRegex(
                RuntimeError, "GitHub API unavailable"
            ):
                alerts.get_issue_comments(123)

class IsBuildReportedTest(unittest.TestCase):

    def test_build_already_reported(self):
        comments = [
            {"body": "<!-- post-submit-failure:build-123 -->"}
        ]

        with mock.patch.object(
            alerts, "get_issue_comments", return_value=comments
        ) as get_comments:
            result = alerts.is_build_reported(123, "build-123")

        self.assertTrue(result)
        get_comments.assert_called_once_with(123)

    def test_new_build(self):
        comments = [
            {"body": "<!-- post-submit-failure:build-456 -->"}
        ]

        with mock.patch.object(
            alerts, "get_issue_comments", return_value=comments
        ):
            result = alerts.is_build_reported(123, "build-123")

        self.assertFalse(result)

    def test_api_error_is_propagated(self):
        with mock.patch.object(
            alerts, "get_issue_comments",
            side_effect=RuntimeError("GitHub API unavailable")
        ):
            with self.assertRaisesRegex(
                RuntimeError, "GitHub API unavailable"
            ):
                alerts.is_build_reported(123, "build-123")

class PublishFailureAlertTest(unittest.TestCase):

    DETAILS = {
        "commit_sha": "abc123",
        "build_id": "build-123",
        "build_url": "https://example.com/build-123",
    }

    TARGETS = ["//cli:failed_test"]

    def test_publishes_new_alert(self):
        with mock.patch.object(
            alerts, "is_build_reported", return_value=False
        ), mock.patch.object(alerts, "github_api") as api:
            result = alerts.publish_failure_alert(
                123, self.DETAILS, self.TARGETS
            )

        self.assertTrue(result)
        api.assert_called_once_with(
            "POST",
            "/repos/dataform-co/dataform/issues/123/comments",
            {"body": alerts.format_failure_alert(
                self.DETAILS, self.TARGETS
            )},
        )

    def test_skips_already_reported_build(self):
        with mock.patch.object(
            alerts, "is_build_reported", return_value=True
        ), mock.patch.object(alerts, "github_api") as api:
            result = alerts.publish_failure_alert(
                123, self.DETAILS, self.TARGETS
            )

        self.assertFalse(result)
        api.assert_not_called()

    def test_dry_run_does_not_publish(self):
        with mock.patch.object(
            alerts, "is_build_reported", return_value=False
        ), mock.patch.object(alerts, "github_api") as api:
            result = alerts.publish_failure_alert(
                123, self.DETAILS, self.TARGETS, dry_run=True
            )

        self.assertFalse(result)
        api.assert_not_called()

    def test_api_error_is_propagated(self):
        with mock.patch.object(
            alerts, "is_build_reported", return_value=False
        ), mock.patch.object(
            alerts, "github_api",
            side_effect=RuntimeError("GitHub API unavailable")
        ):
            with self.assertRaisesRegex(
                RuntimeError, "GitHub API unavailable"
            ):
                alerts.publish_failure_alert(
                    123, self.DETAILS, self.TARGETS
                )

class GetAlertIssueTest(unittest.TestCase):

    def test_finds_alert_issue(self):
        issue = {
            "number": 123,
            "user": {"login": alerts.GITHUB_ALERT_AUTHOR},
            "labels": [{"name": alerts.ALERT_LABEL}],
            "body": alerts.ISSUE_MARKER,
            "state": "open",
        }

        with mock.patch.object(
            alerts, "github_api_pages", return_value=[issue]
        ) as pages:
            result = alerts.get_alert_issue()

        self.assertEqual(result, issue)
        pages.assert_called_once_with(
            "/repos/dataform-co/dataform/issues"
            "?state=open&labels=post-submit-failure"
        )

    def test_no_matching_issue(self):
        with mock.patch.object(
            alerts, "github_api_pages", return_value=[]
        ):
            result = alerts.get_alert_issue()

        self.assertIsNone(result)

    def test_api_error_is_propagated(self):
        with mock.patch.object(
            alerts, "github_api_pages",
            side_effect=RuntimeError("GitHub API unavailable")
        ):
            with self.assertRaisesRegex(
                RuntimeError, "GitHub API unavailable"
            ):
                alerts.get_alert_issue()

class ReportToGitHubTest(unittest.TestCase):

    DETAILS = {
        "commit_sha": "abc123",
        "build_id": "build-123",
        "build_url": "https://example.com/build-123",
    }

    TARGETS = ["//cli:failed_test"]

    def test_reports_to_existing_issue(self):
        with mock.patch.object(
            alerts, "get_alert_issue", return_value={"number": 123}
        ), mock.patch.object(
            alerts, "publish_failure_alert", return_value=True
        ) as publish:
            result = alerts.report_to_github(
                self.DETAILS, self.TARGETS
            )

        self.assertTrue(result)
        publish.assert_called_once_with(
            123, self.DETAILS, self.TARGETS, dry_run=False
        )

    def test_creates_issue_when_missing(self):
        with mock.patch.object(
            alerts, "get_alert_issue", return_value=None
        ), mock.patch.object(
            alerts, "create_alert_issue", return_value={"number": 123}
        ) as create, mock.patch.object(
            alerts, "publish_failure_alert", return_value=True
        ) as publish:
            result = alerts.report_to_github(
                self.DETAILS, self.TARGETS
            )

        self.assertTrue(result)
        create.assert_called_once_with()
        publish.assert_called_once_with(
            123, self.DETAILS, self.TARGETS, dry_run=False
        )

    def test_dry_run(self):
        with mock.patch.object(
            alerts, "get_alert_issue", return_value={"number": 123}
        ), mock.patch.object(
            alerts, "publish_failure_alert", return_value=False
        ) as publish:
            result = alerts.report_to_github(
                self.DETAILS, self.TARGETS, dry_run=True
            )

        self.assertFalse(result)
        publish.assert_called_once_with(
            123, self.DETAILS, self.TARGETS, dry_run=True
        )

    def test_api_error_is_propagated(self):
        with mock.patch.object(
            alerts, "get_alert_issue",
            side_effect=RuntimeError("GitHub API unavailable")
        ):
            with self.assertRaisesRegex(
                RuntimeError, "GitHub API unavailable"
            ):
                alerts.report_to_github(
                    self.DETAILS, self.TARGETS
                )

    def test_dry_run_without_issue(self):
        with mock.patch.object(
            alerts, "get_alert_issue", return_value=None
        ), mock.patch.object(
            alerts, "create_alert_issue"
        ) as create, mock.patch.object(
            alerts, "publish_failure_alert"
        ) as publish:
            result = alerts.report_to_github(
                self.DETAILS, self.TARGETS, dry_run=True
            )

        self.assertFalse(result)
        create.assert_not_called()
        publish.assert_not_called()

class CloudBuildFailureBepTest(unittest.TestCase):

    def test_integration_failure(self):
        with tempfile.TemporaryDirectory() as workspace:
            with open(os.path.join(workspace, "test-exit-code"), "w") as f:
                f.write("43\n")
            with open(os.path.join(workspace, "failed-test-group"), "w") as f:
                f.write("integration\n")

            self.assertEqual(
                alerts.cloudbuild_failure_bep(workspace),
                os.path.join(workspace, "integration-tests-bep.json"),
            )

    def test_unit_failure(self):
        with tempfile.TemporaryDirectory() as workspace:
            with open(os.path.join(workspace, "test-exit-code"), "w") as f:
                f.write("42\n")
            with open(os.path.join(workspace, "failed-test-group"), "w") as f:
                f.write("unit\n")

            self.assertEqual(
                alerts.cloudbuild_failure_bep(workspace),
                os.path.join(workspace, "unit-tests-bep.json"),
            )

    def test_success(self):
        with tempfile.TemporaryDirectory() as workspace:
            with open(os.path.join(workspace, "test-exit-code"), "w") as f:
                f.write("0\n")

            self.assertIsNone(alerts.cloudbuild_failure_bep(workspace))

    def test_missing_status(self):
        with tempfile.TemporaryDirectory() as workspace:
            with self.assertRaisesRegex(
                ValueError, "Missing or invalid test-exit-code"
            ):
                alerts.cloudbuild_failure_bep(workspace)

    def test_missing_group(self):
        with tempfile.TemporaryDirectory() as workspace:
            with open(os.path.join(workspace, "test-exit-code"), "w") as f:
                f.write("1\n")

            self.assertEqual(
                alerts.cloudbuild_failure_bep(workspace),
                os.path.join(workspace, "missing-test-results.json"),
            )

class CreateAlertIssueTest(unittest.TestCase):

    def test_creates_dedicated_issue(self):
        with mock.patch.object(
            alerts, "github_api", return_value={"number": 123}
        ) as api:
            result = alerts.create_alert_issue()

        self.assertEqual(result, {"number": 123})

        api.assert_called_once()
        method, path, body = api.call_args.args

        self.assertEqual(method, "POST")
        self.assertEqual(path, "/repos/dataform-co/dataform/issues")
        self.assertEqual(body["title"], alerts.ISSUE_TITLE)
        self.assertEqual(body["labels"], [alerts.ALERT_LABEL])
        self.assertIn(alerts.ISSUE_MARKER, body["body"])

    def test_api_error_is_propagated(self):
        with mock.patch.object(
            alerts, "github_api",
            side_effect=RuntimeError("GitHub API unavailable")
        ):
            with self.assertRaisesRegex(
                RuntimeError, "GitHub API unavailable"
            ):
                alerts.create_alert_issue()

class MainBranchFilterTest(unittest.TestCase):

    def test_main_branch_reports_failure(self):
        with mock.patch.dict(os.environ, {"BRANCH_NAME": "main"}), \
             mock.patch.object(
                 alerts, "cloudbuild_failure_bep",
                 return_value="test-bep.json"
             ) as bep, \
             mock.patch.object(alerts, "failed_test_targets", return_value=[]), \
             mock.patch.object(alerts, "report_to_github") as report:

            env = {
                "BUILD_ID": "build-123",
                "COMMIT_SHA": "abc123",
                "PROJECT_ID": "dataform-open-source",
                "LOCATION": "us-central1",
            }

            with mock.patch.dict(os.environ, env):
                alerts.main(["--cloudbuild"])

        bep.assert_called_once()
        report.assert_called_once()

    def test_other_branch_is_ignored(self):
        with mock.patch.dict(os.environ, {"BRANCH_NAME": "main_v1"}), \
             mock.patch.object(alerts, "cloudbuild_failure_bep") as bep, \
             mock.patch.object(alerts, "report_to_github") as report:

            alerts.main(["--cloudbuild"])

        bep.assert_not_called()
        report.assert_not_called()

    def test_missing_branch_is_ignored(self):
        with mock.patch.dict(os.environ, {}, clear=True), \
             mock.patch.object(alerts, "cloudbuild_failure_bep") as bep, \
             mock.patch.object(alerts, "report_to_github") as report:

            alerts.main(["--cloudbuild"])

        bep.assert_not_called()
        report.assert_not_called()

if __name__ == "__main__":
    unittest.main()
