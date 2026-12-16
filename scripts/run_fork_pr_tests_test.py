#!/usr/bin/env python3
"""Tests for scripts/run_fork_pr_tests.

Usage: ./scripts/run_fork_pr_tests_test.py
"""

import importlib.machinery
import importlib.util
import os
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


def comment(body="/test", login="maintainer", id=11, number=5, at=COMMENT_AT, issue=False):
    kind = "issues" if issue else "pull"
    return {"id": id, "body": body, "user": {"login": login}, "updated_at": at,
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


class IsCommandTest(unittest.TestCase):

    def test_exact_line(self):
        self.assertTrue(tool.is_command("/test"))
        self.assertTrue(tool.is_command("Looks good.\n  /test  \n"))

    def test_not_a_command(self):
        for body in ["/testing", "please /test", "`/test`", "/gcbrun", "", None]:
            self.assertFalse(tool.is_command(body), body)


class PrNumberTest(unittest.TestCase):

    def test_pr(self):
        self.assertEqual(tool.pr_number(comment(number=2492)), 2492)

    def test_issue(self):
        self.assertIsNone(tool.pr_number(comment(issue=True)))


class ArrivalTest(unittest.TestCase):

    def test_earliest_check_suite(self):
        suites = [{"created_at": "2026-12-15T09:00:05Z"}, {"created_at": "2026-12-15T09:00:01Z"},
                  {"created_at": None}]
        self.assertEqual(tool.arrival(suites), tool.parse_time("2026-12-15T09:00:01Z"))

    def test_none(self):
        self.assertIsNone(tool.arrival([]))


class ForcePushedAfterTest(unittest.TestCase):
    since = tool.parse_time(COMMENT_AT)

    def test_force_push_after(self):
        events = [{"event": "head_ref_force_pushed", "created_at": "2026-12-15T10:01:00Z"}]
        self.assertTrue(tool.force_pushed_after(events, self.since))

    def test_force_push_before_or_other_events(self):
        events = [{"event": "head_ref_force_pushed", "created_at": "2026-12-15T09:59:00Z"},
                  {"event": "labeled", "created_at": "2026-12-15T10:05:00Z"}]
        self.assertFalse(tool.force_pushed_after(events, self.since))


class HandledTest(unittest.TestCase):

    def test_marker(self):
        self.assertTrue(tool.handled(11, [{"body": "Started...\n\n<!-- test-command:11 -->"}]))
        self.assertFalse(tool.handled(11, [{"body": "<!-- test-command:12 -->"}, {"body": None}]))


class ProcessCommandTest(unittest.TestCase):
    """process_command() with the GitHub API and gcloud replaced by fakes."""

    def setUp(self):
        tool._permissions.clear()
        tool._started.clear()

    def process(self, c=None, repo=FORK, state="open", permission="write", pr_comments=(),
                suites=("2026-12-15T09:00:00Z",), events=(), runs=(), run_ok=True):
        c = c or comment()
        self.replies, self.started = [], []

        def request(method, path, body=None):
            if method == "POST":
                self.replies.append((path, body["body"]))
                return {}
            if path.startswith("/repos/%s/pulls/" % REPO):
                return pull(repo=repo, state=state)
            if "/collaborators/" in path:
                self.permission_checked = True
                return {"permission": permission}
            if "/check-suites" in path:
                return {"check_suites": [{"created_at": t} for t in suites]}
            if "/check-runs" in path:
                return {"check_runs": list(runs)}
            raise AssertionError(path)

        def paged(path):
            if path.endswith("/comments"):
                return list(pr_comments)
            if path.endswith("/events"):
                return list(events)
            raise AssertionError(path)

        def run_trigger(trigger, sha):
            self.assertEqual(sha, HEAD)
            self.started.append(trigger)
            return run_ok

        self.permission_checked = False
        with mock.patch.object(tool, "request", side_effect=request), \
                mock.patch.object(tool, "paged", side_effect=paged), \
                mock.patch.object(tool, "run_trigger", side_effect=run_trigger):
            return tool.process_command(c, [TESTS, CANARY])

    def test_starts_both_triggers_and_replies(self):
        status = self.process()
        self.assertEqual(self.started, [TESTS, CANARY])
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
            status = self.process(permission=permission)
            self.assertEqual(status, "@maintainer has no write access; ignored")
            self.assertEqual((self.started, self.replies), ([], []))

    def test_maintain_and_admin_allowed(self):
        for permission in ("maintain", "admin"):
            tool._permissions.clear()
            tool._started.clear()
            self.process(permission=permission)
            self.assertEqual(self.started, [TESTS, CANARY])

    def test_same_repo_pr_and_deleted_fork_skipped(self):
        for repo in (REPO, None):
            self.assertEqual(self.process(repo=repo), "not a PR from a fork")
            self.assertFalse(self.permission_checked)
            self.assertEqual(self.started, [])

    def test_closed_pr_skipped(self):
        self.assertEqual(self.process(state="closed"), "PR is closed")
        self.assertEqual(self.started, [])

    def test_already_handled(self):
        status = self.process(pr_comments=[{"body": "x <!-- test-command:11 -->"}])
        self.assertEqual(status, "already handled")
        self.assertEqual((self.started, self.replies), ([], []))

    def test_new_commits_after_comment(self):
        status = self.process(suites=["2026-12-15T10:00:01Z"])
        self.assertEqual(status, "the branch changed after the comment; asked for a new one")
        self.assertEqual(self.started, [])
        self.assertIn("comment `/test` again", self.replies[0][1])
        self.assertIn("<!-- test-command:11 -->", self.replies[0][1])

    def test_force_push_to_older_commit_after_comment(self):
        status = self.process(events=[{"event": "head_ref_force_pushed",
                                       "created_at": "2026-12-15T10:03:00Z"}])
        self.assertEqual(status, "the branch changed after the comment; asked for a new one")
        self.assertEqual(self.started, [])

    def test_edited_comment_counts_from_the_edit(self):
        # The command was added in an edit after the commit arrived.
        status = self.process(c=comment(at="2026-12-15T11:00:00Z"),
                              suites=["2026-12-15T10:30:00Z"])
        self.assertTrue(status.startswith("started"))

    def test_no_check_suites_yet(self):
        status = self.process(suites=[])
        self.assertIn("no check suites yet", status)
        self.assertEqual((self.started, self.replies), ([], []))

    def test_trigger_already_ran_after_comment(self):
        self.process(runs=[check_run(TESTS)])
        self.assertEqual(self.started, [CANARY])
        self.assertIn("(`%s`)" % CANARY, self.replies[0][1])

    def test_runs_again_after_earlier_runs(self):
        # E.g. the tests ran when the PR was approved; `/test` runs them again.
        self.process(runs=[check_run(TESTS, "2026-12-15T09:30:00Z"),
                           check_run(CANARY, "2026-12-15T09:30:00Z")])
        self.assertEqual(self.started, [TESTS, CANARY])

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

    def test_only_commands_on_prs_are_processed(self):
        self.run_main(comments=[comment(id=1), comment(id=2, body="LGTM"),
                                comment(id=3, issue=True)])
        self.assertIn("/issues/comments?since=", self.paged.call_args_list[0][0][0])
        self.assertEqual([c[0][0]["id"] for c in self.command.call_args_list], [1])

    def test_only_fork_prs_are_checked_for_approval(self):
        self.run_main(prs=[pull(number=1), pull(number=2, repo=REPO), pull(number=3, repo=None)])
        self.assertEqual([c[0][0]["number"] for c in self.approved.call_args_list], [1])

    def test_an_error_doesnt_stop_the_others(self):
        with self.assertRaises(SystemExit):
            self.run_main(comments=[comment(id=1), comment(id=2, number=6)],
                          prs=[pull(number=1), pull(number=2)],
                          command=[RuntimeError("boom"), "ok"],
                          approved=[RuntimeError("boom"), "ok"])
        self.assertEqual(self.command.call_count, 2)
        self.assertEqual(self.approved.call_count, 2)


if __name__ == "__main__":
    unittest.main()
