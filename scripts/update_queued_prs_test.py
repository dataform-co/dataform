#!/usr/bin/env python3
"""Tests for scripts/update_queued_prs.

Usage: ./scripts/update_queued_prs_test.py
"""

import contextlib
import importlib.machinery
import importlib.util
import io
import json
import os
import sys
import unittest
from unittest import mock
import urllib.error

SCRIPTS = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True

with mock.patch.dict(os.environ, {}, clear=False):
    for _k in ("GITHUB_REPO", "GITHUB_REPOSITORY", "APP_SLUG", "DRY_RUN"):
        os.environ.pop(_k, None)
    _loader = importlib.machinery.SourceFileLoader(
        "update_queued_prs", os.path.join(SCRIPTS, "update_queued_prs"))
    _spec = importlib.util.spec_from_loader(_loader.name, _loader)
    queue = importlib.util.module_from_spec(_spec)
    _loader.exec_module(queue)


def make_check(
    name,
    *,
    db_id=1,
    status="COMPLETED",
    conclusion="SUCCESS",
    required=True,
):
    return {
        "__typename": "CheckRun",
        "databaseId": db_id,
        "name": name,
        "status": status,
        "conclusion": conclusion,
        "isRequired": required,
    }


def make_status(context, *, state="SUCCESS", created_at="2026-12-02T10:00:00Z", required=True):
    return {
        "__typename": "StatusContext",
        "context": context,
        "state": state,
        "createdAt": created_at,
        "isRequired": required,
    }


def make_pr(
    number,
    *,
    title="Test PR",
    base="main",
    head="feat/test",
    head_oid="abc123",
    author="alice",
    draft=False,
    cross_repo=False,
    auto_merge_at="2026-12-02T10:00:00Z",
    mergeable="MERGEABLE",
    merge_state="BEHIND",
    review_decision="APPROVED",
    unresolved_threads=0,
    checks=None,
):
    threads = [{"isResolved": False}] * unresolved_threads + [{"isResolved": True}]
    contexts = checks if checks is not None else [make_check("Lint")]
    return {
        "number": number,
        "title": title,
        "isDraft": draft,
        "isCrossRepository": cross_repo,
        "baseRefName": base,
        "headRefName": head,
        "headRefOid": head_oid,
        "mergeable": mergeable,
        "mergeStateStatus": merge_state,
        "reviewDecision": review_decision,
        "author": {"login": author} if author is not None else None,
        "autoMergeRequest": {"enabledAt": auto_merge_at} if auto_merge_at is not None else None,
        "reviewThreads": {"nodes": threads},
        "commits": {"nodes": [{
            "commit": {"statusCheckRollup": {"contexts": {"nodes": contexts}}},
        }]},
    }


def make_http_error(code, payload):
    body = payload.encode() if isinstance(payload, str) else payload
    return urllib.error.HTTPError("https://api.github.com/...", code, "err", {}, io.BytesIO(body))


class EligibilityTest(unittest.TestCase):

    def test_accepts_same_repo_approved_auto_merge_pr(self):
        self.assertTrue(queue.is_eligible(make_pr(1), "main", "dataform-automation"))

    def test_skips_pr_without_auto_merge(self):
        self.assertFalse(queue.is_eligible(
            make_pr(1, auto_merge_at=None), "main", "dataform-automation"))

    def test_skips_draft_and_fork_and_non_default_base(self):
        self.assertFalse(queue.is_eligible(make_pr(1, draft=True), "main", "dataform-automation"))
        self.assertFalse(queue.is_eligible(
            make_pr(2, cross_repo=True), "main", "dataform-automation"))
        self.assertFalse(queue.is_eligible(
            make_pr(3, base="release-v3"), "main", "dataform-automation"))

    def test_skips_bot_prs_only_for_bot_authors_on_bot_branches(self):
        for author, head in (
            ("dependabot", "dependabot/npm_and_yarn/foo"),
            ("dependabot[bot]", "dependabot/bazel/bar"),
            ("dataform-automation", "deps/security-updates"),
            ("dataform-automation[bot]", "deps/toolchain-updates"),
        ):
            self.assertFalse(queue.is_eligible(
                make_pr(1, author=author, head=head), "main", "dataform-automation"))

        for author, head in (
            (None, "feat/test"),
            ("dataform-automation", "feat/other"),
            ("alice", "dependabot/npm_and_yarn/foo"),
            ("alice", "deps/security-updates"),
        ):
            self.assertFalse(queue.is_bot_pr(
                make_pr(2, author=author, head=head), "dataform-automation"))

    def test_requires_approved_review_decision(self):
        for decision in ("REVIEW_REQUIRED", "CHANGES_REQUESTED", None):
            self.assertFalse(queue.is_eligible(
                make_pr(1, review_decision=decision), "main", "dataform-automation"))

    def test_skips_pr_with_unresolved_threads(self):
        self.assertFalse(queue.is_eligible(
            make_pr(1, unresolved_threads=1), "main", "dataform-automation"))
        pr = make_pr(2)
        pr["reviewThreads"]["nodes"].append(None)
        self.assertTrue(queue.is_eligible(pr, "main", "dataform-automation"))


class ChecksStateTest(unittest.TestCase):

    def test_ignores_self_workflow_and_optional_checks(self):
        pr = make_pr(1, checks=[
            make_check("Lint", db_id=1, conclusion="SUCCESS", required=True),
            make_check("CodeQL", db_id=2, conclusion="FAILURE", required=False),
            make_check("Optional", db_id=3, status="IN_PROGRESS", conclusion=None, required=False),
            make_check(queue.SELF_CHECK_NAME, db_id=4, status="IN_PROGRESS",
                       conclusion=None, required=True),
            make_status("optional/status", state="FAILURE", required=False),
        ])
        self.assertEqual(queue.required_checks_state(pr), (False, False))

    def test_deduplicates_check_runs_by_highest_database_id_and_handles_none_id(self):
        self.assertEqual(queue.required_checks_state(make_pr(1, checks=[
            make_check("Lint", db_id=100, conclusion="FAILURE"),
            make_check("Lint", db_id=200, conclusion="SUCCESS"),
        ])), (False, False))
        self.assertEqual(queue.required_checks_state(make_pr(2, checks=[
            make_check("Lint", db_id=200, status="IN_PROGRESS", conclusion=None),
            make_check("Lint", db_id=100, status="COMPLETED", conclusion="FAILURE"),
        ])), (False, True))
        self.assertEqual(queue.required_checks_state(make_pr(3, checks=[
            make_check("Lint", db_id=100, conclusion="SUCCESS"),
            make_check("Lint", db_id=200, conclusion="FAILURE"),
        ])), (True, False))
        # Missing databaseId falls back to list order; real databaseId beats None.
        self.assertEqual(queue.required_checks_state(make_pr(4, checks=[
            make_check("Lint", db_id=None, conclusion="FAILURE"),
            make_check("Lint", db_id=None, conclusion="SUCCESS"),
        ])), (False, False))
        self.assertEqual(queue.required_checks_state(make_pr(5, checks=[
            make_check("Lint", db_id=10, conclusion="FAILURE"),
            make_check("Lint", db_id=None, conclusion="SUCCESS"),
        ])), (True, False))

    def test_treats_stale_and_action_required_as_failed(self):
        for conclusion in ("STALE", "ACTION_REQUIRED", "TIMED_OUT", "CANCELLED"):
            pr = make_pr(1, checks=[make_check("Lint", conclusion=conclusion)])
            self.assertEqual(queue.required_checks_state(pr), (True, False))

    def test_deduplicates_status_contexts_by_created_at_regardless_of_order(self):
        # Newer SUCCESS listed before older FAILURE -> createdAt wins over list order.
        pr_reverse = make_pr(1, checks=[
            make_status("cla/google", state="SUCCESS", created_at="2026-12-02T10:00:00Z"),
            make_status("cla/google", state="FAILURE", created_at="2026-12-02T09:00:00Z"),
            make_status("ci/ext", state="PENDING", created_at="2026-12-02T10:00:00Z"),
        ])
        self.assertEqual(queue.required_checks_state(pr_reverse), (False, True))

        for bad_state in ("FAILURE", "ERROR"):
            failed = make_pr(2, checks=[make_status("cla/google", state=bad_state)])
            self.assertEqual(queue.required_checks_state(failed), (True, False))

    def test_handles_missing_rollup_and_empty_commits(self):
        pr_empty = make_pr(1)
        pr_empty["commits"] = {"nodes": []}
        self.assertEqual(queue.required_checks_state(pr_empty), (False, False))

        pr_none_rollup = make_pr(2)
        pr_none_rollup["commits"] = {"nodes": [{"commit": {"statusCheckRollup": None}}]}
        self.assertEqual(queue.required_checks_state(pr_none_rollup), (False, False))


class QueueAdvancementTest(unittest.TestCase):

    def test_updates_first_behind_pr_in_fifo_order(self):
        prs = [
            make_pr(20, auto_merge_at="2026-12-02T10:05:00Z"),
            make_pr(10, auto_merge_at="2026-12-02T10:01:00Z"),
            make_pr(15, auto_merge_at="2026-12-02T10:01:00Z"),
        ]
        updated = []
        outcome, number = queue.advance_queue(
            prs, "main", "dataform-automation", lambda pr: updated.append(pr["number"]))
        self.assertEqual((outcome, number), ("updated", 10))
        self.assertEqual(updated, [10])

    def test_waits_when_front_pr_is_up_to_date_and_in_flight(self):
        prs = [
            make_pr(10, auto_merge_at="2026-12-02T10:01:00Z", merge_state="BLOCKED", checks=[
                make_check("test-pull-request-trigger", status="IN_PROGRESS", conclusion=None),
            ]),
            make_pr(20, auto_merge_at="2026-12-02T10:05:00Z", merge_state="BEHIND"),
        ]
        updated = []
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            outcome, number = queue.advance_queue(
                prs, "main", "dataform-automation", lambda pr: updated.append(pr["number"]))
        self.assertEqual((outcome, number), ("wait", 10))
        self.assertEqual(updated, [])
        self.assertIn("blocked with required checks in progress; waiting", buf.getvalue())
        self.assertNotIn("::warning::", buf.getvalue())

    def test_warns_when_front_pr_is_blocked_without_pending_required_checks(self):
        cases = (
            [make_check("Lint", conclusion="SUCCESS", required=True)],
            [make_check("CodeQL", status="IN_PROGRESS", conclusion=None, required=False)],
            [],
        )
        for checks in cases:
            prs = [
                make_pr(10, title="Stalled\nPR", auto_merge_at="2026-12-02T10:01:00Z",
                        merge_state="BLOCKED", checks=checks),
                make_pr(20, auto_merge_at="2026-12-02T10:05:00Z", merge_state="BEHIND"),
            ]
            updated = []
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                outcome, number = queue.advance_queue(
                    prs, "main", "dataform-automation", lambda pr: updated.append(pr["number"]))
            self.assertEqual((outcome, number), ("wait", 10))
            self.assertEqual(updated, [])
            self.assertIn(
                "::warning::PR #10 (Stalled PR): blocked with no required checks in progress; "
                "waiting",
                buf.getvalue())

    def test_waits_for_clean_unstable_has_hooks_and_unknown_front_pr(self):
        for state, mergeable, checks in (
            ("CLEAN", "MERGEABLE", [make_check("Lint")]),
            ("UNSTABLE", "MERGEABLE", [
                make_check("Lint", required=True),
                make_check("CodeQL", conclusion="FAILURE", required=False),
            ]),
            ("HAS_HOOKS", "MERGEABLE", [make_check("Lint")]),
            ("UNKNOWN", "UNKNOWN", [make_check("Lint")]),
        ):
            prs = [
                make_pr(10, auto_merge_at="2026-12-02T10:01:00Z",
                        mergeable=mergeable, merge_state=state, checks=checks),
                make_pr(20, auto_merge_at="2026-12-02T10:05:00Z", merge_state="BEHIND"),
            ]
            updated = []
            outcome, number = queue.advance_queue(
                prs, "main", "dataform-automation", lambda pr: updated.append(pr["number"]))
            self.assertEqual((outcome, number), ("wait", 10), msg=state)
            self.assertEqual(updated, [], msg=state)

    def test_skips_unrecognized_merge_state_fallback(self):
        action, reason = queue.classify_queued_pr(make_pr(10, merge_state="UNEXPECTED_STATE"))
        self.assertEqual((action, reason), ("skip", "merge state UNEXPECTED_STATE"))

    def test_skips_conflicting_and_failed_front_prs_even_when_unknown_or_pending(self):
        prs = [
            make_pr(10, auto_merge_at="2026-12-02T10:01:00Z",
                    mergeable="CONFLICTING", merge_state="DIRTY"),
            make_pr(11, auto_merge_at="2026-12-02T10:02:00Z",
                    mergeable="UNKNOWN", merge_state="UNKNOWN",
                    checks=[make_check("Lint", conclusion="FAILURE")]),
            make_pr(12, auto_merge_at="2026-12-02T10:03:00Z", merge_state="BLOCKED", checks=[
                make_check("Lint", conclusion="FAILURE"),
                make_check("Cloud Build", status="IN_PROGRESS", conclusion=None),
            ]),
            make_pr(13, auto_merge_at="2026-12-02T10:04:00Z", merge_state="BEHIND", checks=[
                make_check("Lint", conclusion="FAILURE"),
                make_check("Cloud Build", status="IN_PROGRESS", conclusion=None),
            ]),
            make_pr(14, auto_merge_at="2026-12-02T10:05:00Z", merge_state="BEHIND", checks=[
                make_check("Lint", conclusion="SUCCESS", required=True),
                make_check("CodeQL", conclusion="FAILURE", required=False),
            ]),
        ]
        updated = []
        outcome, number = queue.advance_queue(
            prs, "main", "dataform-automation", lambda pr: updated.append(pr["number"]))
        self.assertEqual((outcome, number), ("updated", 14))
        self.assertEqual(updated, [14])

    def test_advances_to_next_pr_on_update_skipped_error_and_flattens_warning(self):
        prs = [
            make_pr(10, title="Line1\nLine2", auto_merge_at="2026-12-02T10:01:00Z"),
            make_pr(20, auto_merge_at="2026-12-02T10:02:00Z"),
        ]
        attempts = []

        def update_fn(pr):
            attempts.append(pr["number"])
            if pr["number"] == 10:
                raise queue.UpdateSkippedError("HTTP 422: merge conflict\nline two")

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            outcome, number = queue.advance_queue(prs, "main", "dataform-automation", update_fn)
        self.assertEqual((outcome, number), ("updated", 20))
        self.assertEqual(attempts, [10, 20])
        self.assertIn(
            "::warning::PR #10 (Line1 Line2): skipping (HTTP 422: merge conflict line two)",
            buf.getvalue())

        # When the only eligible BEHIND PR raises UpdateSkippedError, returns ("none", None).
        outcome, number = queue.advance_queue(
            [make_pr(10)], "main", "dataform-automation",
            lambda _pr: (_ for _ in ()).throw(queue.UpdateSkippedError("conflict")))
        self.assertEqual((outcome, number), ("none", None))

    def test_waits_on_update_race_error_without_updating_next_pr(self):
        prs = [
            make_pr(10, title="Title\nWithBreak", auto_merge_at="2026-12-02T10:01:00Z"),
            make_pr(20, auto_merge_at="2026-12-02T10:02:00Z"),
        ]
        attempts = []

        def update_fn(pr):
            attempts.append(pr["number"])
            raise queue.UpdateRaceError("HTTP 422: Expected head sha didn't match")

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            outcome, number = queue.advance_queue(prs, "main", "dataform-automation", update_fn)
        self.assertEqual((outcome, number), ("wait", 10))
        self.assertEqual(attempts, [10])
        self.assertIn(
            "::warning::PR #10 (Title WithBreak): "
            "HTTP 422: Expected head sha didn't match; waiting",
            buf.getvalue())

    def test_dry_run_does_not_call_update(self):
        prs = [make_pr(10)]
        updated = []
        outcome, number = queue.advance_queue(
            prs, "main", "dataform-automation", lambda pr: updated.append(pr["number"]),
            dry_run=True)
        self.assertEqual((outcome, number), ("dry_run", 10))
        self.assertEqual(updated, [])


class RetryAndApiTest(unittest.TestCase):

    def test_retries_while_front_pr_is_unknown_and_stops_when_exhausted(self):
        responses = [
            ("main", [make_pr(10, mergeable="UNKNOWN", merge_state="UNKNOWN")]),
            ("main", [make_pr(10, mergeable="MERGEABLE", merge_state="BEHIND")]),
        ]
        sleeps = []
        default_branch, prs = queue.fetch_with_retries(
            lambda: responses.pop(0), "dataform-automation",
            sleep_fn=sleeps.append, retries=3, delay=5)
        self.assertEqual(default_branch, "main")
        self.assertEqual(prs[0]["mergeStateStatus"], "BEHIND")
        self.assertEqual(sleeps, [5])

        exhausted_sleeps = []
        calls = [0]

        def always_unknown():
            calls[0] += 1
            return "main", [make_pr(10, mergeable="UNKNOWN", merge_state="UNKNOWN")]

        _, prs = queue.fetch_with_retries(
            always_unknown, "dataform-automation",
            sleep_fn=exhausted_sleeps.append, retries=2, delay=3)
        self.assertEqual(calls[0], 3)
        self.assertEqual(exhausted_sleeps, [3, 3])
        self.assertEqual(prs[0]["mergeStateStatus"], "UNKNOWN")

    def test_retry_skips_conflicting_or_failed_unknown_and_trailing_unknown(self):
        self.assertFalse(queue.needs_merge_state_retry([
            make_pr(10, mergeable="CONFLICTING", merge_state="UNKNOWN"),
            make_pr(20, mergeable="MERGEABLE", merge_state="BEHIND"),
        ]))
        self.assertFalse(queue.needs_merge_state_retry([
            make_pr(10, mergeable="UNKNOWN", merge_state="CLEAN"),
            make_pr(20, mergeable="MERGEABLE", merge_state="BEHIND"),
        ]))
        self.assertFalse(queue.needs_merge_state_retry([
            make_pr(10, mergeable="UNKNOWN", merge_state="UNKNOWN",
                    checks=[make_check("Lint", conclusion="FAILURE")]),
            make_pr(20, mergeable="MERGEABLE", merge_state="BEHIND"),
        ]))

        sleeps = []
        queue.fetch_with_retries(
            lambda: ("main", [
                make_pr(10, auto_merge_at="2026-12-02T10:01:00Z", merge_state="CLEAN"),
                make_pr(20, auto_merge_at="2026-12-02T10:02:00Z",
                        mergeable="UNKNOWN", merge_state="UNKNOWN"),
            ]),
            "dataform-automation", sleep_fn=sleeps.append, retries=3, delay=5)
        self.assertEqual(sleeps, [])

        queue.fetch_with_retries(
            lambda: ("main", [make_pr(10, auto_merge_at=None,
                                      mergeable="UNKNOWN", merge_state="UNKNOWN")]),
            "dataform-automation", sleep_fn=sleeps.append, retries=3, delay=5)
        self.assertEqual(sleeps, [])

        responses = [
            ("main", [
                make_pr(10, auto_merge_at="2026-12-02T10:01:00Z",
                        mergeable="CONFLICTING", merge_state="DIRTY"),
                make_pr(20, auto_merge_at="2026-12-02T10:02:00Z",
                        mergeable="UNKNOWN", merge_state="UNKNOWN"),
            ]),
            ("main", [
                make_pr(10, auto_merge_at="2026-12-02T10:01:00Z",
                        mergeable="CONFLICTING", merge_state="DIRTY"),
                make_pr(20, auto_merge_at="2026-12-02T10:02:00Z",
                        mergeable="MERGEABLE", merge_state="BEHIND"),
            ]),
        ]
        queue.fetch_with_retries(
            lambda: responses.pop(0), "dataform-automation",
            sleep_fn=sleeps.append, retries=3, delay=5)
        self.assertEqual(sleeps, [5])

    def test_update_branch_happy_path(self):
        with mock.patch.dict(os.environ, {"GITHUB_TOKEN": "write-tok"}), \
                mock.patch.object(queue, "request") as mock_req:
            queue.update_branch(make_pr(42, head_oid="deadbeef"))
            mock_req.assert_called_once_with(
                "PUT",
                "https://api.github.com/repos/%s/pulls/42/update-branch" % queue.REPO,
                {"expected_head_sha": "deadbeef"},
                token="write-tok",
            )

    def test_update_branch_error_classification(self):
        validation_sha_err = json.dumps({
            "message": "Validation Failed",
            "errors": [{"resource": "PullRequest", "field": "expected_head_sha",
                        "code": "invalid"}],
        })
        cases = [
            (422, '{"message": "merge conflict between base and head"}',
             queue.UpdateSkippedError, "merge conflict"),
            (422, '{"message": "Expected head sha abc didn\'t match def"}',
             queue.UpdateRaceError, "Expected head sha"),
            (422, validation_sha_err, queue.UpdateRaceError, "expected_head_sha"),
            (422, '{"message": "There are no new commits between base branch and head branch"}',
             queue.UpdateRaceError, "no new commits"),
            (403, '{"message": "Refusing to update workflow file"}',
             queue.UpdateSkippedError, "workflow"),
            (403, '{"message": "API rate limit exceeded"}',
             RuntimeError, "HTTP 403 updating PR #42: API rate limit exceeded"),
            (500, "Internal Server Error",
             RuntimeError, "HTTP 500 updating PR #42: Internal Server Error"),
        ]
        for code, payload, exc_type, expected_text in cases:
            with mock.patch.object(queue, "request",
                                   side_effect=make_http_error(code, payload)):
                with self.assertRaises(exc_type) as ctx:
                    queue.update_branch(make_pr(42))
                self.assertIn(expected_text, str(ctx.exception))

    def test_error_message_handles_various_payloads(self):
        self.assertEqual(queue.error_message(make_http_error(422, '{"message": "bad"}')), "bad")
        self.assertEqual(
            queue.error_message(make_http_error(422, json.dumps({
                "message": "Validation Failed",
                "errors": [{"field": "expected_head_sha", "code": "invalid"}],
            }))),
            "Validation Failed (expected_head_sha: invalid)",
        )
        self.assertEqual(queue.error_message(make_http_error(422, '["not", "dict"]')),
                         '["not", "dict"]')
        self.assertEqual(queue.error_message(make_http_error(502, "<html>502</html>")),
                         "<html>502</html>")
        self.assertIn("HTTP Error 500", queue.error_message(make_http_error(500, "")))

    def test_graphql_uses_read_token_and_validates_response(self):
        with mock.patch.dict(os.environ, {"READ_TOKEN": "read-tok", "GITHUB_TOKEN": "write-tok"}), \
                mock.patch.object(queue, "request", return_value={"data": {"ok": True}}) as m_req:
            self.assertEqual(queue.graphql("query { ok }"), {"ok": True})
            self.assertEqual(m_req.call_args.kwargs["token"], "read-tok")

        with mock.patch.dict(os.environ, {"GITHUB_TOKEN": "write-tok"}), \
                mock.patch.object(queue, "request", return_value={"data": {"ok": True}}) as m_req:
            os.environ.pop("READ_TOKEN", None)
            self.assertEqual(queue.graphql("query { ok }"), {"ok": True})
            self.assertEqual(m_req.call_args.kwargs["token"], "write-tok")

        with mock.patch.object(queue, "request", return_value={"errors": [{"message": "boom"}]}):
            with self.assertRaises(RuntimeError):
                queue.graphql("query { viewer { login } }")

        with mock.patch.object(queue, "request", return_value={"data": None}):
            with self.assertRaises(RuntimeError):
                queue.graphql("query { viewer { login } }")

    def test_fetch_open_prs_paginates_and_skips_none_nodes(self):
        pages = [
            {"repository": {
                "defaultBranchRef": {"name": "main"},
                "pullRequests": {
                    "pageInfo": {"hasNextPage": True, "endCursor": "c1"},
                    "nodes": [make_pr(1), None],
                },
            }},
            {"repository": {
                "defaultBranchRef": {"name": "main"},
                "pullRequests": {
                    "pageInfo": {"hasNextPage": False, "endCursor": None},
                    "nodes": [make_pr(2)],
                },
            }},
        ]
        with mock.patch.object(queue, "graphql", side_effect=pages) as m_gql:
            branch, prs = queue.fetch_open_prs()
        self.assertEqual(branch, "main")
        self.assertEqual([p["number"] for p in prs], [1, 2])
        self.assertEqual([c.kwargs["cursor"] for c in m_gql.call_args_list], [None, "c1"])

    def test_fetch_pr_details_paginates_threads_and_contexts_and_handles_closed(self):
        detail_pages = [
            {"repository": {"pullRequest": {
                "state": "OPEN",
                "isDraft": False,
                "baseRefName": "main",
                "headRefOid": "sha2",
                "mergeable": "MERGEABLE",
                "mergeStateStatus": "BEHIND",
                "reviewDecision": "APPROVED",
                "autoMergeRequest": {"enabledAt": "2026-12-02T10:00:00Z"},
                "reviewThreads": {
                    "pageInfo": {"hasNextPage": True, "endCursor": "t1"},
                    "nodes": [{"isResolved": True}],
                },
                "commits": {"nodes": [{"commit": {"statusCheckRollup": {
                    "contexts": {
                        "pageInfo": {"hasNextPage": True, "endCursor": "k1"},
                        "nodes": [make_check("Lint", db_id=1, conclusion="FAILURE")],
                    },
                }}}]},
            }}},
            {"repository": {"pullRequest": {
                "reviewThreads": {
                    "pageInfo": {"hasNextPage": False, "endCursor": None},
                    "nodes": [{"isResolved": False}],
                },
            }}},
            {"repository": {"object": {
                "statusCheckRollup": {
                    "contexts": {
                        "pageInfo": {"hasNextPage": False, "endCursor": None},
                        "nodes": [make_check("Lint", db_id=2, conclusion="SUCCESS")],
                    },
                },
            }}},
        ]
        with mock.patch.object(queue, "graphql", side_effect=detail_pages) as m_gql:
            details = queue.fetch_pr_details("dataform-co", "dataform", 10)
        self.assertEqual(m_gql.call_count, 3)
        self.assertEqual(m_gql.call_args_list[0].args[0], queue.PR_DETAILS_QUERY)
        self.assertEqual(m_gql.call_args_list[1], mock.call(
            queue.PR_REVIEW_THREADS_QUERY,
            owner="dataform-co", name="dataform", number=10, cursor="t1",
        ))
        self.assertEqual(m_gql.call_args_list[2], mock.call(
            queue.PR_CHECK_CONTEXTS_QUERY,
            owner="dataform-co", name="dataform", number=10, oid="sha2", cursor="k1",
        ))
        self.assertTrue(queue.has_unresolved_threads(details))
        self.assertEqual(queue.required_checks_state(details), (False, False))

        with mock.patch.object(queue, "graphql",
                               return_value={"repository": {"pullRequest": {"state": "MERGED"}}}):
            self.assertIsNone(queue.fetch_pr_details("dataform-co", "dataform", 10))

    def test_fetch_queued_prs_hydrates_only_candidates_and_filters_stale_eligibility(self):
        open_prs = [
            make_pr(1, auto_merge_at=None),
            make_pr(2, author="dependabot", head="dependabot/npm_and_yarn/x"),
            make_pr(3, auto_merge_at="2026-12-02T10:02:00Z"),
            make_pr(4, auto_merge_at="2026-12-02T10:01:00Z"),
            make_pr(5, auto_merge_at="2026-12-02T10:03:00Z"),
        ]

        def fake_details(_owner, _name, number):
            if number == 4:
                return None  # Closed between Stage 1 and Stage 2.
            if number == 5:
                # Auto-merge disabled and base retargeted during hydration.
                return {
                    "isDraft": False,
                    "baseRefName": "release-v3",
                    "headRefOid": "sha5",
                    "mergeable": "MERGEABLE",
                    "mergeStateStatus": "BEHIND",
                    "reviewDecision": "CHANGES_REQUESTED",
                    "autoMergeRequest": None,
                    "reviewThreads": {"nodes": []},
                    "commits": {"nodes": []},
                }
            return {
                "isDraft": False,
                "baseRefName": "main",
                "headRefOid": "newsha",
                "mergeable": "MERGEABLE",
                "mergeStateStatus": "BEHIND",
                "reviewDecision": "APPROVED",
                "autoMergeRequest": {"enabledAt": "2026-12-02T10:02:00Z"},
                "reviewThreads": {"nodes": []},
                "commits": {"nodes": [{"commit": {"statusCheckRollup": {
                    "contexts": {"nodes": [make_check("Lint")]},
                }}}]},
            }

        with mock.patch.object(queue, "fetch_open_prs", return_value=("main", open_prs)), \
                mock.patch.object(queue, "fetch_pr_details", side_effect=fake_details) as m_det:
            branch, prs = queue.fetch_queued_prs("dataform-automation")
        self.assertEqual(branch, "main")
        self.assertEqual([c.args[2] for c in m_det.call_args_list], [4, 3, 5])
        queued = queue.queue_order(prs, branch, "dataform-automation")
        self.assertEqual([p["number"] for p in queued], [3])
        self.assertEqual(queued[0]["headRefOid"], "newsha")

    def test_request_sets_content_type_only_with_body(self):
        seen = []

        class FakeResp:
            def __enter__(self):
                return self

            def __exit__(self, *_a):
                return False

            def read(self):
                return json.dumps({"ok": True}).encode()

        def fake_urlopen(req, timeout=None):
            seen.append((req.get_method(), req.get_header("Content-type"),
                         req.get_header("Authorization")))
            return FakeResp()

        with mock.patch.dict(os.environ, {"GITHUB_TOKEN": "tok"}), \
                mock.patch.object(queue.urllib.request, "urlopen", side_effect=fake_urlopen):
            queue.request("GET", "https://api.github.com/test", token="r-tok")
            queue.request("PUT", "https://api.github.com/test", {"expected_head_sha": "abc"})
        self.assertEqual(seen, [
            ("GET", None, "Bearer r-tok"),
            ("PUT", "application/json", "Bearer tok"),
        ])

    def test_main_token_checks_and_http_error_formatting(self):
        with mock.patch.dict(os.environ, {}, clear=True), \
                mock.patch.object(queue, "DRY_RUN", False):
            with self.assertRaises(SystemExit) as ctx:
                queue.main()
            self.assertIn("READ_TOKEN or GITHUB_TOKEN", str(ctx.exception))

        with mock.patch.dict(os.environ, {"READ_TOKEN": "read-only"}, clear=True), \
                mock.patch.object(queue, "DRY_RUN", False):
            with self.assertRaises(SystemExit) as ctx:
                queue.main()
            self.assertIn("GITHUB_TOKEN must be set", str(ctx.exception))

        with mock.patch.dict(os.environ, {"READ_TOKEN": "read-only"}, clear=True), \
                mock.patch.object(queue, "DRY_RUN", True), \
                mock.patch.object(queue, "fetch_queued_prs", return_value=("main", [])):
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                queue.main()
            self.assertIn("0 eligible queued PR(s) (dry run)", buf.getvalue())

        http_err = make_http_error(403, '{"message": "Resource not accessible by integration"}')
        with mock.patch.dict(os.environ, {"READ_TOKEN": "read-only"}, clear=True), \
                mock.patch.object(queue, "DRY_RUN", True), \
                mock.patch.object(queue, "fetch_queued_prs", side_effect=http_err):
            with self.assertRaises(SystemExit) as ctx:
                queue.main()
            self.assertIn("HTTP 403: Resource not accessible by integration", str(ctx.exception))

        with mock.patch.dict(os.environ, {"READ_TOKEN": "read-only"}, clear=True), \
                mock.patch.object(queue, "DRY_RUN", True), \
                mock.patch.object(queue, "fetch_queued_prs", side_effect=RuntimeError("boom")):
            with self.assertRaises(SystemExit) as ctx:
                queue.main()
            self.assertIn("Failed to advance PR queue: boom", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
