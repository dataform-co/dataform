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


if __name__ == "__main__":
    unittest.main()
