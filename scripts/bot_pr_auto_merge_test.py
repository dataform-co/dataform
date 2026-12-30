#!/usr/bin/env python3
"""Tests for scripts/bot_pr_auto_merge.

Usage: ./scripts/bot_pr_auto_merge_test.py
"""

import importlib.machinery
import importlib.util
import os
import sys
import unittest

SCRIPTS = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
os.environ.setdefault("GITHUB_REPO", "dataform-co/dataform")
_loader = importlib.machinery.SourceFileLoader(
    "bot_pr_auto_merge", os.path.join(SCRIPTS, "bot_pr_auto_merge"))
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
tool = importlib.util.module_from_spec(_spec)
_loader.exec_module(tool)

HEAD = "h" * 40
OLD = "o" * 40


def pr(ref="dependabot/npm_and_yarn/x", author="dependabot[bot]", repo=None, auto_merge=False):
    return {"number": 1, "title": "t", "node_id": "PR_1",
            "user": {"login": author},
            "head": {"ref": ref, "sha": HEAD, "repo": {"full_name": repo or tool.REPO}},
            "auto_merge": {"merge_method": "squash"} if auto_merge else None}


def review(user, state, commit=HEAD, at="2026-11-30T10:00:00Z", id="R_1", writer=True):
    """A GraphQL PullRequestReview node."""
    return {"id": id, "author": {"login": user}, "state": state, "commit": {"oid": commit},
            "submittedAt": at, "authorCanPushToRepository": writer}


class IsBotPrTest(unittest.TestCase):

    def test_dependabot(self):
        self.assertTrue(tool.is_bot_pr(pr()))
        self.assertTrue(tool.is_bot_pr(pr(ref="dependabot/github_actions/group-1")))

    def test_app_branches(self):
        for ref in ("deps/security-updates", "deps/toolchain-updates"):
            self.assertTrue(tool.is_bot_pr(pr(ref=ref, author=tool.APP_LOGIN)), ref)

    def test_others(self):
        self.assertFalse(tool.is_bot_pr(pr(author="someone")))
        self.assertFalse(tool.is_bot_pr(pr(ref="deps/other", author=tool.APP_LOGIN)))
        self.assertFalse(tool.is_bot_pr(pr(ref="deps/security-updates", author="someone")))
        self.assertFalse(tool.is_bot_pr(pr(ref="my-branch")))
        self.assertFalse(tool.is_bot_pr(pr(repo="someone/dataform")))


class PlanTest(unittest.TestCase):

    def test_not_approved(self):
        self.assertEqual(tool.plan(pr(), []), [])
        self.assertEqual(tool.plan(pr(), [review("a", "COMMENTED")]), [])

    def test_approved_at_head_enables(self):
        self.assertEqual(tool.plan(pr(), [review("a", "APPROVED")]), [("enable",)])

    def test_already_enabled(self):
        self.assertEqual(tool.plan(pr(auto_merge=True), [review("a", "APPROVED")]), [])

    def test_push_after_approval_dismisses_and_disables(self):
        actions = tool.plan(pr(auto_merge=True), [review("a", "APPROVED", commit=OLD, id="R_7")])
        self.assertEqual(actions, [("dismiss", "R_7"), ("disable",)])

    def test_stale_approval_without_auto_merge(self):
        self.assertEqual(tool.plan(pr(), [review("a", "APPROVED", commit=OLD, id="R_7")]),
                         [("dismiss", "R_7")])

    def test_stale_and_current_approvals(self):
        reviews = [review("a", "APPROVED", commit=OLD, id="R_7"), review("b", "APPROVED", id="R_8")]
        self.assertEqual(tool.plan(pr(), reviews), [("dismiss", "R_7"), ("enable",)])

    def test_reapproval_replaces_stale_one(self):
        reviews = [review("a", "APPROVED", commit=OLD, at="2026-11-30T09:00:00Z", id="R_7"),
                   review("a", "APPROVED", at="2026-11-30T11:00:00Z", id="R_8")]
        self.assertEqual(tool.plan(pr(), reviews), [("enable",)])

    def test_comment_after_approval_keeps_it(self):
        reviews = [review("a", "APPROVED", at="2026-11-30T09:00:00Z"),
                   review("a", "COMMENTED", at="2026-11-30T11:00:00Z")]
        self.assertEqual(tool.plan(pr(), reviews), [("enable",)])

    def test_changes_requested_blocks(self):
        reviews = [review("a", "APPROVED"), review("b", "CHANGES_REQUESTED")]
        self.assertEqual(tool.plan(pr(auto_merge=True), reviews), [("disable",)])

    def test_dismissed_approval(self):
        reviews = [review("a", "APPROVED", at="2026-11-30T09:00:00Z"),
                   review("a", "DISMISSED", at="2026-11-30T11:00:00Z")]
        self.assertEqual(tool.plan(pr(auto_merge=True), reviews), [("disable",)])

    def test_external_approval_ignored(self):
        self.assertEqual(tool.plan(pr(), [review("x", "APPROVED", writer=False)]), [])
        self.assertEqual(
            tool.plan(pr(), [review("x", "APPROVED", commit=OLD, id="R_9", writer=False)]), [])

    def test_external_changes_requested_ignored(self):
        reviews = [review("a", "APPROVED"), review("x", "CHANGES_REQUESTED", writer=False)]
        self.assertEqual(tool.plan(pr(auto_merge=True), reviews), [])

    def test_changes_requested_after_approval(self):
        reviews = [review("a", "APPROVED", at="2026-11-30T09:00:00Z"),
                   review("a", "CHANGES_REQUESTED", at="2026-11-30T11:00:00Z")]
        self.assertEqual(tool.plan(pr(auto_merge=True), reviews), [("disable",)])



def check(name, conclusion="success", status="completed", id=1):
    return {"name": name, "status": status, "conclusion": conclusion, "id": id}


class BlockingChecksTest(unittest.TestCase):

    def test_passing(self):
        runs = [check("Lint"), check("CodeQL", "neutral"), check("zizmor", "skipped")]
        self.assertEqual(tool.blocking_checks(runs, [{"context": "cla", "state": "success"}]),
                         ([], []))

    def test_failing_and_pending(self):
        runs = [check("Windows", "failure"), check("Linux", None, "in_progress"),
                check("Cloud Build", "action_required")]
        statuses = [{"context": "a", "state": "error"}, {"context": "b", "state": "pending"}]
        self.assertEqual(tool.blocking_checks(runs, statuses),
                         (["Cloud Build", "Windows", "a"], ["Linux", "b"]))

    def test_latest_run_of_each_check_counts(self):
        # e.g. a check that wasn't started at first, then its build.
        runs = [check("Cloud Build", "action_required", id=1), check("Cloud Build", id=2)]
        self.assertEqual(tool.blocking_checks(runs, []), ([], []))

    def test_own_check_is_ignored(self):
        runs = [check(tool.SELF_CHECK, "failure", id=1),
                check(tool.SELF_CHECK, None, "in_progress", id=2)]
        self.assertEqual(tool.blocking_checks(runs, []), ([], []))


class EnableAutoMergeTest(unittest.TestCase):

    def run_enable(self, error=None, runs=(), statuses=()):
        calls = []

        def graphql(query, **variables):
            calls.append(("graphql", variables))
            if error:
                raise RuntimeError(error)
            return {}

        def api(method, path, body=None, token=None):
            if method == "GET":
                calls.append(("read-token", token))
                return ({"check_runs": list(runs)} if "check-runs" in path
                        else {"statuses": list(statuses)})
            calls.append((method, path, body))

        old = tool.graphql, tool.api
        tool.graphql, tool.api = graphql, api
        try:
            tool.enable_auto_merge(pr())
        finally:
            tool.graphql, tool.api = old
        return calls

    MERGE = ("PUT", "/repos/%s/pulls/1/merge" % tool.REPO, {"merge_method": "squash", "sha": HEAD})

    def test_enables_auto_merge(self):
        self.assertEqual(self.run_enable(), [("graphql", {"id": "PR_1", "head": HEAD})])

    def test_merges_when_clean(self):
        calls = self.run_enable("Pull request Pull request is in clean status")
        self.assertEqual(calls[-1], self.MERGE)

    def test_merges_unstable_with_only_neutral_checks(self):
        for state in ("unstable", "has_hooks"):
            calls = self.run_enable("Pull request Pull request is in %s status" % state,
                                    runs=[check("Lint"), check("CodeQL", "neutral")])
            self.assertEqual(calls[-1], self.MERGE, state)

    def test_does_not_merge_unstable_with_a_failed_check(self):
        calls = self.run_enable("Pull request Pull request is in unstable status",
                                runs=[check("Lint"), check("Windows", "failure")])
        self.assertNotIn(self.MERGE, calls)

    def test_does_not_merge_unstable_with_a_pending_check(self):
        calls = self.run_enable("Pull request Pull request is in unstable status",
                                runs=[check("Windows", None, "queued")])
        self.assertNotIn(self.MERGE, calls)

    def test_checks_are_read_with_read_token(self):
        os.environ["READ_TOKEN"] = "read-token-value"
        try:
            calls = self.run_enable("Pull request Pull request is in unstable status",
                                    runs=[check("CodeQL", "neutral")])
        finally:
            del os.environ["READ_TOKEN"]
        self.assertIn(("read-token", "read-token-value"), calls)

    def test_other_errors_are_raised(self):
        with self.assertRaises(RuntimeError):
            self.run_enable("Pull request Pull request is in blocked status")


if __name__ == "__main__":
    unittest.main()
