#!/usr/bin/env python3
"""Tests for scripts/run_fork_pr_tests.

Usage: ./scripts/run_fork_pr_tests_test.py
"""

import importlib.machinery
import importlib.util
import os
import subprocess
import sys
import unittest
from unittest import mock

SCRIPTS = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
os.environ.setdefault("GITHUB_REPO", "dataform-co/dataform")
_loader = importlib.machinery.SourceFileLoader(
    "run_fork_pr_tests", os.path.join(SCRIPTS, "run_fork_pr_tests"))
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
tool = importlib.util.module_from_spec(_spec)
_loader.exec_module(tool)

REPO = tool.REPO
FORK = "someone/dataform"
TESTS = "test-push-trigger"
CANARY = "canary-test-push-trigger"
HEAD = "a" * 40
OLD = "b" * 40
COMMENT_AT = "2026-12-15T10:00:00Z"


def pull(repo=FORK, number=5, sha=HEAD, state="open"):
    return {"number": number, "title": "t", "state": state, "base": {"ref": "main"},
            "head": {"sha": sha, "repo": {"full_name": repo} if repo else None}}


def review(state="APPROVED", commit=HEAD, writer=True):
    return {"state": state, "authorCanPushToRepository": writer, "commit": {"oid": commit}}


def check_run(trigger, at="2026-12-15T10:05:00Z"):
    return {"name": trigger + " (dataform-open-source)", "started_at": at}


def comment(body="/test " + HEAD, login="maintainer", id=11, number=5, at=COMMENT_AT,
            issue=False):
    kind = "issues" if issue else "pull"
    return {"id": id, "body": body, "user": {"login": login} if login else None,
            "updated_at": at,
            "html_url": "https://github.com/%s/%s/%d#issuecomment-%d" % (REPO, kind, number, id),
            "issue_url": "https://api.github.com/repos/%s/issues/%d" % (REPO, number)}


class ForkOfTest(unittest.TestCase):

    def test_fork(self):
        self.assertEqual(tool.fork_of(pull()), FORK)

    def test_same_repo_and_deleted_fork(self):
        self.assertIsNone(tool.fork_of(pull(repo=REPO)))
        self.assertIsNone(tool.fork_of(pull(repo=None)))


class CheckRunsTest(unittest.TestCase):
    since = tool.parse_time(COMMENT_AT)

    def test_has_run(self):
        self.assertTrue(tool.has_run([check_run(TESTS)], TESTS))
        self.assertFalse(tool.has_run([check_run(CANARY)], TESTS))

    def test_prefix_of_another_trigger(self):
        self.assertFalse(tool.has_run([check_run("canary-" + TESTS)], TESTS))

    def test_ran_after(self):
        self.assertTrue(tool.ran_after([check_run(TESTS, "2026-12-15T10:02:00Z")], TESTS,
                                       self.since))
        runs = [check_run(TESTS, "2026-12-15T09:00:00Z"), check_run(CANARY)]
        self.assertFalse(tool.ran_after(runs, TESTS, self.since))


class ApprovalsTest(unittest.TestCase):

    def test_counts_writers_at_the_commit(self):
        reviews = [review(), review(), review(commit=OLD), review(writer=False),
                   review("CHANGES_REQUESTED"), review("DISMISSED"), review("COMMENTED")]
        self.assertEqual(tool.approvals(reviews, HEAD), 2)
        self.assertEqual(tool.approvals(reviews, OLD), 1)

    def test_review_without_a_commit(self):
        self.assertEqual(tool.approvals([dict(review(), commit=None)], HEAD), 0)

    def test_changes_requested_by_writers_only(self):
        self.assertTrue(tool.changes_requested([review(), review("CHANGES_REQUESTED", OLD)]))
        self.assertFalse(tool.changes_requested([review("CHANGES_REQUESTED", writer=False)]))


class ProcessApprovedTest(unittest.TestCase):
    """process_approved() with the GitHub API and gcloud replaced by fakes."""

    def setUp(self):
        tool._started.clear()

    def process(self, reviews, runs=(), min_approvals=1, run_ok=True):
        self.started = []
        self.checks_fetched = False

        def fetch_check_runs(sha):
            self.assertEqual(sha, HEAD)
            self.checks_fetched = True
            return list(runs)

        def run_trigger(trigger, sha):
            self.assertEqual(sha, HEAD)
            self.started.append(trigger)
            return run_ok

        with mock.patch.object(tool, "MIN_APPROVALS", min_approvals), \
                mock.patch.object(tool, "fetch_reviews", return_value=list(reviews)), \
                mock.patch.object(tool, "fetch_check_runs", side_effect=fetch_check_runs), \
                mock.patch.object(tool, "run_trigger", side_effect=run_trigger):
            return tool.process_approved(pull(), [TESTS, CANARY])

    def test_approved_at_head_starts_both_triggers(self):
        status = self.process([review()])
        self.assertEqual(self.started, [TESTS, CANARY])
        self.assertEqual(status, "approved; started %s, %s on aaaaaaa" % (TESTS, CANARY))

    def test_not_approved(self):
        for reviews in ([], [review(writer=False)], [review("COMMENTED")], [review("DISMISSED")]):
            self.assertEqual(self.process(reviews), "0 of 1 approval(s) at its head commit aaaaaaa")
            self.assertEqual(self.started, [])
            self.assertFalse(self.checks_fetched)

    def test_approval_at_an_older_commit(self):
        # New commits changed the diff after the approval, so GitHub left the
        # review at the old commit.
        status = self.process([review(commit=OLD)])
        self.assertEqual(status, "0 of 1 approval(s) at its head commit aaaaaaa")
        self.assertEqual(self.started, [])

    def test_changes_requested(self):
        self.assertEqual(self.process([review(), review("CHANGES_REQUESTED", OLD)]),
                         "changes requested")
        self.assertEqual(self.started, [])

    def test_changes_requested_without_write_access_ignored(self):
        self.process([review(), review("CHANGES_REQUESTED", writer=False)])
        self.assertEqual(self.started, [TESTS, CANARY])

    def test_min_approvals(self):
        self.assertEqual(self.process([review(), review(commit=OLD)], min_approvals=2),
                         "1 of 2 approval(s) at its head commit aaaaaaa")
        self.assertEqual(self.started, [])
        self.process([review(), review()], min_approvals=2)
        self.assertEqual(self.started, [TESTS, CANARY])

    def test_tests_already_ran(self):
        status = self.process([review()], runs=[check_run(TESTS), check_run(CANARY)])
        self.assertEqual(status, "approved; the tests already ran on aaaaaaa")
        self.assertEqual(self.started, [])

    def test_failed_tests_are_not_started_again(self):
        runs = [dict(check_run(TESTS), conclusion="failure"), check_run(CANARY)]
        self.process([review()], runs=runs)
        self.assertEqual(self.started, [])

    def test_only_the_missing_trigger_is_started(self):
        self.process([review()], runs=[check_run(TESTS)])
        self.assertEqual(self.started, [CANARY])

    def test_trigger_failed_to_start(self):
        status = self.process([review()], run_ok=False)
        self.assertEqual(status, "approved; could not start %s, %s (trying again in the next "
                                 "run)" % (TESTS, CANARY))
        # Not remembered as started, so the next run tries again.
        self.assertEqual(tool._started, set())

    def test_not_started_twice_in_one_run(self):
        # E.g. started by a `/test` comment earlier in the same run, when the
        # check runs aren't there yet.
        self.process([review()])
        self.assertEqual(self.process([review()]), "approved; the tests already ran on aaaaaaa")
        self.assertEqual(self.started, [])


class CommandTest(unittest.TestCase):

    def test_command_lines(self):
        for body in ["/test", "/test " + HEAD, "Looks good.\n  /test\t" + HEAD + "  \n", "/test abc"]:
            self.assertTrue(tool.is_command(body), body)

    def test_not_a_command(self):
        for body in ["/testing", "please /test", "`/test`", "/gcbrun", "/test a b", "", None]:
            self.assertFalse(tool.is_command(body), body)

    def test_sha(self):
        self.assertEqual(tool.command_sha("/test " + HEAD), HEAD)
        self.assertEqual(tool.command_sha("Checked.\n/test " + HEAD.upper() + "\n"), HEAD)

    def test_no_full_sha(self):
        # A short SHA isn't enough: a commit can be crafted to match it.
        for body in ["/test", "/test " + HEAD[:7], "/test " + HEAD[:39], "/test " + HEAD + "0",
                     "/test " + "g" * 40, "/test main", None]:
            self.assertIsNone(tool.command_sha(body), body)

    def test_first_command_line_counts(self):
        self.assertIsNone(tool.command_sha("/test\n/test " + HEAD))


class PrNumberTest(unittest.TestCase):

    def test_pr(self):
        self.assertEqual(tool.pr_number(comment(number=2492)), 2492)

    def test_issue(self):
        self.assertIsNone(tool.pr_number(comment(issue=True)))


class HandledTest(unittest.TestCase):

    def handled(self, comments, trusted=("automation",)):
        return tool.handled(11, comments, lambda login: login in trusted)

    def reply(self, id=11, login="automation"):
        return {"body": "Started...\n\n<!-- test-command:%d -->" % id,
                "user": {"login": login} if login else None}

    def test_marker_from_a_trusted_author(self):
        self.assertTrue(self.handled([{"body": None, "user": None}, self.reply()]))

    def test_other_comment_ids(self):
        self.assertFalse(self.handled([self.reply(id=12), self.reply(id=1)]))

    def test_marker_copied_by_somebody_else_doesnt_count(self):
        self.assertFalse(self.handled([self.reply(login="someone"), self.reply(login=None)]))


class FetchCheckRunsTest(unittest.TestCase):

    def test_latest_runs_from_all_pages(self):
        pages = {1: [{"name": "c%d" % i} for i in range(100)], 2: [{"name": "last"}]}
        paths = []

        def request(method, path, body=None):
            paths.append(path)
            return {"check_runs": pages[int(path.rsplit("page=", 1)[1])]}

        with mock.patch.object(tool, "request", side_effect=request):
            runs = tool.fetch_check_runs(HEAD)
        self.assertEqual(len(runs), 101)
        self.assertEqual(runs[-1], {"name": "last"})
        self.assertEqual(len(paths), 2)
        for path in paths:
            self.assertIn("/commits/%s/check-runs?filter=latest&per_page=100" % HEAD, path)


class RunTriggerTest(unittest.TestCase):
    env = {"PROJECT_ID": "project", "REGION": "region"}

    def run_trigger(self, **kwargs):
        with mock.patch.dict(os.environ, self.env), \
                mock.patch.object(tool.subprocess, "run", **kwargs) as self.run, \
                mock.patch("builtins.print") as self.printed:
            return tool.run_trigger(CANARY, HEAD)

    def test_started(self):
        result = subprocess.CompletedProcess([], 0, stdout="build-1\n", stderr="")
        self.assertTrue(self.run_trigger(return_value=result))
        command = self.run.call_args[0][0]
        self.assertEqual(command[:5], ["gcloud", "builds", "triggers", "run", CANARY])
        self.assertIn("--sha=" + HEAD, command)
        self.assertEqual(self.run.call_args[1]["timeout"], tool.TRIGGER_TIMEOUT)
        self.assertEqual(self.printed.call_args, mock.call("  %s: started build build-1" % CANARY))

    def test_failed(self):
        result = subprocess.CompletedProcess([], 1, stdout="", stderr="PERMISSION_DENIED\n")
        self.assertFalse(self.run_trigger(return_value=result))
        self.assertIn("could not run %s: PERMISSION_DENIED" % CANARY, self.printed.call_args[0][0])

    def test_gcloud_hangs(self):
        hang = subprocess.TimeoutExpired("gcloud", tool.TRIGGER_TIMEOUT)
        self.assertFalse(self.run_trigger(side_effect=hang))
        self.assertIn("could not run %s: gcloud didn't finish" % CANARY,
                      self.printed.call_args[0][0])


class ProcessCommandTest(unittest.TestCase):
    """process_command() with the GitHub API and gcloud replaced by fakes."""

    def setUp(self):
        tool._permissions.clear()
        tool._started.clear()

    def process(self, c=None, repo=FORK, state="open", permissions=None, pr_comments=(),
                head=HEAD, runs=(), run_ok=True):
        c = c or comment()
        permissions = {"maintainer": "write", "automation": "write", **(permissions or {})}
        self.replies, self.started, self.paths = [], [], []

        def request(method, path, body=None):
            self.paths.append(path)
            if method == "POST":
                self.replies.append((path, body["body"]))
                return {}
            if path.startswith("/repos/%s/pulls/" % REPO):
                return pull(repo=repo, state=state, sha=head)
            if "/collaborators/" in path:
                login = path.split("/collaborators/")[1].split("/")[0]
                return {"permission": permissions.get(login, "read")}
            if "/check-runs" in path:
                return {"check_runs": list(runs)}
            raise AssertionError(path)

        def paged(path):
            self.assertTrue(path.endswith("/issues/5/comments"), path)
            return list(pr_comments)

        def run_trigger(trigger, sha):
            self.started.append((trigger, sha))
            return run_ok

        with mock.patch.object(tool, "request", side_effect=request), \
                mock.patch.object(tool, "paged", side_effect=paged), \
                mock.patch.object(tool, "run_trigger", side_effect=run_trigger):
            return tool.process_command(c, [TESTS, CANARY])

    def test_starts_both_triggers_and_replies(self):
        status = self.process()
        self.assertEqual(self.started, [(TESTS, HEAD), (CANARY, HEAD)])
        self.assertEqual(status, "started %s, %s on aaaaaaa" % (TESTS, CANARY))
        self.assertEqual(len(self.replies), 1)
        path, body = self.replies[0]
        self.assertEqual(path, "/repos/%s/issues/5/comments" % REPO)
        self.assertIn("on aaaaaaa, requested by @maintainer", body)
        self.assertIn("<!-- test-command:11 -->", body)
        # The reply itself isn't a command.
        self.assertFalse(tool.is_command(body))

    def test_no_write_access_ignored(self):
        for permission in ("read", "triage", "none"):
            tool._permissions.clear()
            status = self.process(permissions={"maintainer": permission})
            self.assertEqual(status, "the author has no write access; ignored")
            self.assertEqual((self.started, self.replies), ([], []))

    def test_maintain_and_admin_allowed(self):
        for permission in ("maintain", "admin"):
            tool._permissions.clear()
            tool._started.clear()
            self.process(permissions={"maintainer": permission})
            self.assertEqual(len(self.started), 2)

    def test_comment_of_a_deleted_account_ignored(self):
        status = self.process(c=comment(login=None))
        self.assertEqual(status, "the author has no write access; ignored")
        self.assertEqual((self.started, self.replies), ([], []))

    def test_same_repo_pr_and_deleted_fork_skipped(self):
        for repo in (REPO, None):
            self.assertEqual(self.process(repo=repo), "not a PR from a fork")
            self.assertFalse(any("/collaborators/" in p for p in self.paths))
            self.assertEqual(self.started, [])

    def test_closed_pr_skipped(self):
        self.assertEqual(self.process(state="closed"), "PR is closed")
        self.assertEqual(self.started, [])

    def test_already_handled(self):
        reply = {"body": "x <!-- test-command:11 -->", "user": {"login": "automation"}}
        self.assertEqual(self.process(pr_comments=[reply]), "already handled")
        self.assertEqual((self.started, self.replies), ([], []))

    def test_marker_copied_by_the_fork_author_doesnt_block_the_command(self):
        fake = {"body": "<!-- test-command:11 -->", "user": {"login": "someone"}}
        self.assertTrue(self.process(pr_comments=[fake]).startswith("started"))
        self.assertEqual(len(self.started), 2)

    def test_no_sha_asks_for_one(self):
        for body in ("/test", "/test " + HEAD[:7]):
            status = self.process(c=comment(body=body))
            self.assertEqual(status, "no full commit SHA; asked for one")
            self.assertEqual(self.started, [])
            self.assertIn("comment `/test <sha>` with the full SHA", self.replies[0][1])
            self.assertIn("<!-- test-command:11 -->", self.replies[0][1])
            self.assertFalse(tool.is_command(self.replies[0][1]))

    def test_head_moved_after_the_comment(self):
        # Whatever the new head's history or timestamps are: only the commit
        # named in the comment is ever tested.
        status = self.process(head=OLD)
        self.assertEqual(status, "aaaaaaa is not the head commit (bbbbbbb); asked for a new "
                                 "comment")
        self.assertEqual(self.started, [])
        self.assertIn("aaaaaaa is not the head commit of this PR (it's bbbbbbb now)",
                      self.replies[0][1])
        self.assertIn("<!-- test-command:11 -->", self.replies[0][1])
        self.assertFalse(any("/check-runs" in p for p in self.paths))

    def test_trigger_already_ran_after_comment(self):
        self.process(runs=[check_run(TESTS)])
        self.assertEqual(self.started, [(CANARY, HEAD)])
        self.assertIn("(`%s`)" % CANARY, self.replies[0][1])

    def test_runs_again_after_earlier_runs(self):
        # E.g. the tests ran when the PR was approved; `/test` runs them again.
        self.process(runs=[check_run(TESTS, "2026-12-15T09:30:00Z"),
                           check_run(CANARY, "2026-12-15T09:30:00Z")])
        self.assertEqual(len(self.started), 2)

    def test_both_already_ran(self):
        runs = [check_run(TESTS), check_run(CANARY)]
        self.assertEqual(self.process(runs=runs), "the tests already ran on aaaaaaa")
        self.assertEqual(self.replies, [])

    def test_trigger_failed_to_start_no_reply(self):
        status = self.process(run_ok=False)
        self.assertEqual(status, "could not start %s, %s (trying again in the next run)"
                         % (TESTS, CANARY))
        # Without a reply the comment isn't marked as handled.
        self.assertEqual(self.replies, [])


class CanWriteTest(unittest.TestCase):

    def setUp(self):
        tool._permissions.clear()

    def test_cached(self):
        with mock.patch.object(tool, "request", return_value={"permission": "write"}) as request:
            self.assertTrue(tool.can_write("x"))
            self.assertTrue(tool.can_write("x"))
        self.assertEqual(request.call_count, 1)

    def test_not_a_user(self):
        error = tool.ApiError("not found", 404)
        with mock.patch.object(tool, "request", side_effect=error):
            self.assertFalse(tool.can_write("some-app[bot]"))
        self.assertFalse(tool.can_write(None))

    def test_other_errors_are_raised(self):
        with mock.patch.object(tool, "request", side_effect=tool.ApiError("boom", 500)):
            with self.assertRaises(tool.ApiError):
                tool.can_write("x")


class MainTest(unittest.TestCase):
    env = {"GITHUB_TOKEN": "t", "PROJECT_ID": "p", "REGION": "r", "TEST_TRIGGERS": TESTS}

    def run_main(self, comments=(), prs=(), command=None, approved=None):
        def paged(path):
            return list(comments if "/issues/comments" in path else prs)

        with mock.patch.dict(os.environ, self.env), \
                mock.patch.object(tool, "paged", side_effect=paged) as self.paged, \
                mock.patch.object(tool, "process_command", side_effect=command,
                                  return_value="ok") as self.command, \
                mock.patch.object(tool, "process_approved", side_effect=approved,
                                  return_value="ok") as self.approved, \
                mock.patch("builtins.print"):
            tool.main()

    def test_requires_triggers(self):
        with mock.patch.dict(os.environ, dict(self.env, TEST_TRIGGERS=" , ")), \
                self.assertRaises(SystemExit):
            tool.main()

    def test_requires_at_least_one_approval(self):
        for value in (0, -1):
            with mock.patch.dict(os.environ, self.env), \
                    mock.patch.object(tool, "MIN_APPROVALS", value), \
                    mock.patch.object(tool, "paged") as paged, \
                    self.assertRaises(SystemExit) as raised:
                tool.main()
            self.assertEqual(raised.exception.code, "MIN_APPROVALS must be at least 1")
            paged.assert_not_called()

    def test_only_commands_on_prs_are_processed(self):
        self.run_main(comments=[comment(id=1), comment(id=2, body="LGTM"),
                                comment(id=3, issue=True)])
        self.assertIn("/issues/comments?since=", self.paged.call_args_list[0][0][0])
        self.assertEqual([c[0][0]["id"] for c in self.command.call_args_list], [1])

    def test_only_fork_prs_are_checked_for_approval(self):
        self.run_main(prs=[pull(number=1), pull(number=2, repo=REPO), pull(number=3, repo=None)])
        self.assertEqual([c[0][0]["number"] for c in self.approved.call_args_list], [1])

    def test_comment_of_a_deleted_account(self):
        self.run_main(comments=[comment(id=1, login=None)])
        self.assertEqual(self.command.call_count, 1)

    def test_an_error_doesnt_stop_the_others(self):
        with self.assertRaises(SystemExit):
            self.run_main(comments=[comment(id=1), comment(id=2, number=6)],
                          prs=[pull(number=1), pull(number=2)],
                          command=[TypeError("boom"), "ok"],
                          approved=[TimeoutError("boom"), "ok"])
        self.assertEqual(self.command.call_count, 2)
        self.assertEqual(self.approved.call_count, 2)


if __name__ == "__main__":
    unittest.main()
