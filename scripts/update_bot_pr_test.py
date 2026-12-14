#!/usr/bin/env python3
"""Tests for scripts/update_bot_pr.

Usage: ./scripts/update_bot_pr_test.py
"""

import base64
import importlib.machinery
import importlib.util
import io
import os
import subprocess
import sys
import tempfile
import unittest
import urllib.error
from unittest import mock

SCRIPTS = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
_loader = importlib.machinery.SourceFileLoader(
    "update_bot_pr", os.path.join(SCRIPTS, "update_bot_pr"))
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
tool = importlib.util.module_from_spec(_spec)
_loader.exec_module(tool)

REPO = "dataform-co/dataform"
SLUG = "dataform-automation"
HEAD = "h" * 40
OLD = "o" * 40


def pr(number=7, repo=REPO, login=SLUG + "[bot]"):
    return {"number": number, "head": {"repo": {"full_name": repo} if repo else None},
            "user": {"login": login}}


def review(state, commit=HEAD, writer=True):
    return {"state": state, "commit": {"oid": commit}, "authorCanPushToRepository": writer}


def pull_request(*reviews):
    return {"headRefOid": HEAD, "latestOpinionatedReviews": {"nodes": list(reviews)}}


class FindOwnPrTest(unittest.TestCase):

    def test_own_pr(self):
        self.assertEqual(tool.find_own_pr([pr()], REPO, SLUG), 7)

    def test_ignores_fork_with_same_branch(self):
        self.assertIsNone(tool.find_own_pr([pr(repo="someone/dataform")], REPO, SLUG))

    def test_ignores_deleted_fork(self):
        self.assertIsNone(tool.find_own_pr([pr(repo=None)], REPO, SLUG))

    def test_ignores_pr_opened_by_somebody_else(self):
        self.assertIsNone(tool.find_own_pr([pr(login="mallory")], REPO, SLUG))

    def test_picks_own_pr_among_others(self):
        prs = [pr(1, repo="someone/dataform"), pr(2, login="mallory"), pr(3)]
        self.assertEqual(tool.find_own_pr(prs, REPO, SLUG), 3)


class ApprovedAtHeadTest(unittest.TestCase):

    def test_approved_at_head(self):
        self.assertEqual(tool.approved_at_head(pull_request(review("APPROVED"))), HEAD)

    def test_approved_at_older_commit(self):
        self.assertIsNone(tool.approved_at_head(pull_request(review("APPROVED", OLD))))

    def test_approval_without_write_access_ignored(self):
        self.assertIsNone(tool.approved_at_head(pull_request(review("APPROVED", writer=False))))

    def test_changes_requested_by_writer_wins(self):
        self.assertIsNone(tool.approved_at_head(
            pull_request(review("APPROVED"), review("CHANGES_REQUESTED", OLD))))

    def test_changes_requested_without_write_access_ignored(self):
        self.assertEqual(tool.approved_at_head(
            pull_request(review("APPROVED"), review("CHANGES_REQUESTED", writer=False))), HEAD)

    def test_no_reviews(self):
        self.assertIsNone(tool.approved_at_head(pull_request()))


class PlanTest(unittest.TestCase):

    def test_no_changes_no_pr(self):
        self.assertEqual(tool.plan(False, None, False, None), "nothing")

    def test_no_changes_closes_pr(self):
        self.assertEqual(tool.plan(False, 7, False, None), "close")

    def test_branch_up_to_date_only_describes(self):
        self.assertEqual(tool.plan(True, 7, True, HEAD), "describe")

    def test_approved_pr_kept(self):
        self.assertEqual(tool.plan(True, 7, False, HEAD), "keep")

    def test_unapproved_pr_updated(self):
        self.assertEqual(tool.plan(True, 7, False, None), "push")

    def test_new_pr(self):
        self.assertEqual(tool.plan(True, None, False, None), "push")


class AuthEnvTest(unittest.TestCase):

    def test_token_in_header_not_argv(self):
        with mock.patch("builtins.print") as printed:
            env = tool.auth_env("test-token")
        self.assertEqual(env["GIT_CONFIG_COUNT"], "1")
        self.assertEqual(env["GIT_CONFIG_KEY_0"], "http.https://github.com/.extraheader")
        scheme, encoded = env["GIT_CONFIG_VALUE_0"].rsplit(" ", 1)
        self.assertEqual(scheme, "AUTHORIZATION: basic")
        self.assertEqual(base64.b64decode(encoded).decode(), "x-access-token:test-token")
        # Masked, and flushed before git can print anything.
        printed.assert_called_once_with("::add-mask::" + encoded, flush=True)


class RequestTest(unittest.TestCase):

    def sent(self, body):
        response = mock.MagicMock()
        response.__enter__.return_value.read.return_value = b""
        with mock.patch.dict(os.environ, {"GH_TOKEN": "t"}), \
                mock.patch.object(tool.urllib.request, "urlopen",
                                  return_value=response) as urlopen:
            tool.request("POST" if body is not None else "GET", "/x", body)
        return urlopen.call_args[0][0]

    def test_json_body_has_content_type(self):
        req = self.sent({"a": 1})
        self.assertEqual(req.get_header("Content-type"), "application/json")
        self.assertEqual(req.data, b'{"a": 1}')

    def test_no_body_no_content_type(self):
        self.assertIsNone(self.sent(None).get_header("Content-type"))

    def test_http_error_includes_response_body(self):
        error = urllib.error.HTTPError(
            "https://api.github.com/x", 422, "Unprocessable Entity", {},
            io.BytesIO(b'{"message": "Validation Failed"}'))
        with mock.patch.dict(os.environ, {"GH_TOKEN": "t"}), \
                mock.patch.object(tool.urllib.request, "urlopen", side_effect=error):
            with self.assertRaises(RuntimeError) as raised:
                tool.request("POST", "/x", {"a": 1})
        self.assertEqual(str(raised.exception),
                         'POST /x failed: HTTP 422 Unprocessable Entity: '
                         '{"message": "Validation Failed"}')
        self.assertIs(raised.exception.__cause__, error)


class MainTest(unittest.TestCase):
    """main() with the GitHub API and git replaced by fakes."""

    def setUp(self):
        self.body = tempfile.NamedTemporaryFile("w", suffix=".md", delete=False)
        self.body.write("summary")
        self.body.close()
        self.addCleanup(os.unlink, self.body.name)
        env = {"GITHUB_REPOSITORY": REPO, "APP_SLUG": SLUG, "GH_TOKEN": "app",
               "LABEL_TOKEN": "label", "GITHUB_REF_NAME": "main"}
        patcher = mock.patch.dict(os.environ, env)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.calls = []

    def run_main(self, prs, changed, branch_same=False, reviews=(), labels=(), branch="deps/x"):
        def request(method, path, body=None, token=None):
            self.calls.append((method, path.split("?")[0], body, token))
            if method == "GET" and "/pulls" in path:
                return prs
            if method == "GET" and path.startswith("/users/"):
                return {"id": 42}
            if method == "POST" and path.endswith("/pulls"):
                return {"number": 9}
            return None

        def graphql(query, **variables):
            self.calls.append(("GRAPHQL", variables["number"]))
            return {"repository": {"pullRequest": pull_request(*reviews)}}

        argv = ["--branch", branch, "--title", "Update x", "--body-file", self.body.name,
                "--close-comment", "Nothing to update; closing."]
        for label in labels:
            argv += ["--label", label]
        argv += ["a.json", "b.yaml"]
        with mock.patch.object(tool, "request", side_effect=request), \
                mock.patch.object(tool, "graphql", side_effect=graphql), \
                mock.patch.object(tool, "files_changed", return_value=changed), \
                mock.patch.object(tool, "branch_has_changes", return_value=branch_same), \
                mock.patch.object(tool, "commit_and_push") as push, \
                mock.patch("builtins.print"):
            tool.main(argv)
        self.pushed = push.called
        if push.called:
            self.assertEqual(push.call_args[0],
                             (branch, "Update x", ["a.json", "b.yaml"], SLUG, "app"))
        return [c for c in self.calls if c[0] != "GET"]

    def test_nothing_to_do(self):
        self.assertEqual(self.run_main([], changed=False), [])
        self.assertFalse(self.pushed)

    def test_closes_own_pr_and_deletes_branch(self):
        calls = self.run_main([pr()], changed=False)
        self.assertEqual(calls, [
            ("POST", "/repos/%s/issues/7/comments" % REPO,
             {"body": "Nothing to update; closing."}, None),
            ("PATCH", "/repos/%s/pulls/7" % REPO, {"state": "closed"}, None),
            ("DELETE", "/repos/%s/git/refs/heads/deps/x" % REPO, None, None),
        ])
        self.assertFalse(self.pushed)

    def test_branch_quoted_when_deleted(self):
        calls = self.run_main([pr()], changed=False, branch="deps/a#b")
        self.assertEqual(calls[-1][:2], ("DELETE", "/repos/%s/git/refs/heads/deps/a%%23b" % REPO))

    def test_does_not_close_fork_pr(self):
        self.assertEqual(self.run_main([pr(repo="someone/dataform")], changed=False), [])

    def test_opens_new_pr_with_labels(self):
        calls = self.run_main([], changed=True, labels=["dependencies", "toolchain"])
        self.assertTrue(self.pushed)
        self.assertEqual(calls, [
            ("POST", "/repos/%s/pulls" % REPO,
             {"title": "Update x", "body": "summary", "head": "deps/x", "base": "main"}, None),
            ("POST", "/repos/%s/issues/9/labels" % REPO,
             {"labels": ["dependencies", "toolchain"]}, "label"),
        ])

    def test_opens_new_pr_without_labels(self):
        calls = self.run_main([], changed=True)
        self.assertEqual([c[:2] for c in calls], [("POST", "/repos/%s/pulls" % REPO)])

    def test_fork_pr_with_same_branch_gets_a_new_pr(self):
        calls = self.run_main([pr(repo="someone/dataform")], changed=True)
        self.assertTrue(self.pushed)
        self.assertEqual([c[:2] for c in calls], [("POST", "/repos/%s/pulls" % REPO)])

    def test_up_to_date_branch_only_refreshes_description(self):
        calls = self.run_main([pr()], changed=True, branch_same=True, labels=["toolchain"])
        self.assertFalse(self.pushed)
        self.assertEqual(calls, [
            ("PATCH", "/repos/%s/pulls/7" % REPO, {"body": "summary"}, None),
            ("POST", "/repos/%s/issues/7/labels" % REPO, {"labels": ["toolchain"]}, "label"),
        ])

    def test_approved_pr_left_alone(self):
        calls = self.run_main([pr()], changed=True, reviews=[review("APPROVED")])
        self.assertFalse(self.pushed)
        self.assertEqual(calls, [("GRAPHQL", 7)])

    def test_pr_approved_at_older_commit_updated(self):
        calls = self.run_main([pr()], changed=True, reviews=[review("APPROVED", OLD)])
        self.assertTrue(self.pushed)
        self.assertEqual(calls, [
            ("GRAPHQL", 7),
            ("PATCH", "/repos/%s/pulls/7" % REPO, {"title": "Update x", "body": "summary"}, None),
        ])


class GitTest(unittest.TestCase):
    """The git helpers on a real repo whose origin is a local bare repo."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        # Independent of the user's and the system's git config (e.g. signing).
        patcher = mock.patch.dict(os.environ, {"GIT_CONFIG_GLOBAL": os.devnull,
                                               "GIT_CONFIG_NOSYSTEM": "1"})
        patcher.start()
        self.addCleanup(patcher.stop)
        origin, work = os.path.join(tmp.name, "origin.git"), os.path.join(tmp.name, "work")
        quiet = {"stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL, "check": True}
        subprocess.run(["git", "init", "-q", "--bare", "-b", "main", origin], **quiet)
        subprocess.run(["git", "clone", "-q", origin, work], **quiet)
        cwd = os.getcwd()
        os.chdir(work)
        self.addCleanup(os.chdir, cwd)
        for args in (["config", "user.name", "t"], ["config", "user.email", "t@example.com"],
                     ["checkout", "-q", "-b", "main"]):
            subprocess.run(["git"] + args, **quiet)
        self.write("a.json", "1")
        self.write("other.txt", "x")
        subprocess.run(["git", "add", "."], **quiet)
        subprocess.run(["git", "commit", "-q", "-m", "init"], **quiet)
        subprocess.run(["git", "push", "-q", "origin", "main"], **quiet)
        self.origin = origin
        patcher = mock.patch("builtins.print")
        patcher.start()
        self.addCleanup(patcher.stop)

    def write(self, path, content):
        with open(path, "w") as f:
            f.write(content)

    def origin_file(self, ref, path):
        return subprocess.run(["git", "--git-dir", self.origin, "show", ref + ":" + path],
                              capture_output=True, text=True).stdout

    def test_files_changed_only_looks_at_files(self):
        self.write("other.txt", "y")
        self.assertFalse(tool.files_changed(["a.json"]))
        self.write("a.json", "2")
        self.assertTrue(tool.files_changed(["a.json"]))

    def test_git_killed_by_signal_is_not_a_change(self):
        killed = subprocess.CompletedProcess(["git"], -9)
        with mock.patch.object(tool, "git", return_value=killed):
            with self.assertRaises(subprocess.CalledProcessError):
                tool.files_changed(["a.json"])

    def test_git_error_is_not_a_change(self):
        with self.assertRaises(subprocess.CalledProcessError):
            tool.files_changed(["a.json"], "no-such-ref")

    def test_branch_missing(self):
        self.write("a.json", "2")
        self.assertFalse(tool.branch_has_changes("deps/x", ["a.json"]))

    def test_commit_push_and_compare(self):
        self.write("a.json", "2")
        self.write("other.txt", "y")
        with mock.patch.object(tool, "request", return_value={"id": 42}):
            tool.commit_and_push("deps/x", "Update x", ["a.json"], SLUG, "token")
        self.assertEqual(self.origin_file("deps/x", "a.json"), "2")
        # Only the listed files are committed.
        self.assertEqual(self.origin_file("deps/x", "other.txt"), "x")
        log = subprocess.run(["git", "--git-dir", self.origin, "log", "-1",
                              "--format=%an <%ae>|%s", "deps/x"],
                             capture_output=True, text=True).stdout.strip()
        self.assertEqual(log, "%s[bot] <42+%s[bot]@users.noreply.github.com>|Update x"
                         % (SLUG, SLUG))
        self.assertTrue(tool.branch_has_changes("deps/x", ["a.json"]))
        self.write("a.json", "3")
        self.assertFalse(tool.branch_has_changes("deps/x", ["a.json"]))


if __name__ == "__main__":
    unittest.main()
