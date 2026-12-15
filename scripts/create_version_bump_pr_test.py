#!/usr/bin/env python3
"""Tests for scripts/create_version_bump_pr.

Usage: ./scripts/create_version_bump_pr_test.py
"""

import base64
import contextlib
import importlib.machinery
import importlib.util
import io
import os
import re
import sys
import unittest
import urllib.error
from unittest import mock

SCRIPTS = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
_loader = importlib.machinery.SourceFileLoader(
    "create_version_bump_pr", os.path.join(SCRIPTS, "create_version_bump_pr"))
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
bump = importlib.util.module_from_spec(_spec)
_loader.exec_module(bump)

REPO = "dataform-co/dataform"
USER = "dataform-team"
EMAIL = "dataform-team@google.com"
BASE_SHA = "base-sha"


def make_pr(number, branch, user=USER, repo=REPO, auto_merge=None, body=None):
    pr = {
        "number": number,
        "node_id": "node-%d" % number,
        "user": {"login": user},
        "head": {"ref": branch, "sha": "head-%d" % number, "repo": {"full_name": repo}},
        "auto_merge": auto_merge,
    }
    if body is not None:
        pr["body"] = body
    return pr


def make_commit(sha, message):
    return {"sha": sha, "commit": {"message": message}}


class FakeGitHub:
    """Answers the GitHub API calls of the script and records the mutations."""

    def __init__(self, version="3.1.10", prs=(), last_bump_sha="older-sha",
                 behind_by=0, existing_branches=(), commits=(), total_commits=None):
        self.version = version
        self.prs = list(prs)
        self.last_bump_sha = last_bump_sha
        self.behind_by = behind_by
        self.existing_branches = set(existing_branches)
        self.commits = list(commits)
        self.total_commits = total_commits
        self.branch_prs = []
        self.pr_files = ["version.bzl"]
        self.gets = []
        self.auto_merge_disabled = []
        self.failures = {}
        self.calls = []
        self.events = []
        self.auto_merge = []
        self.auto_merge_heads = []
        self.auto_merge_error = None

    def api(self, method, path, body=None):
        if method == "GET":
            return self._get(path)
        self.calls.append((method, path, body))
        self.events.append("%s %s" % (method, path))
        if (method, path) in self.failures:
            raise urllib.error.HTTPError(path, self.failures[(method, path)], "Failed", {}, None)
        if (method, path) == ("POST", "/git/refs"):
            if body["ref"].replace("refs/heads/", "") in self.existing_branches:
                raise urllib.error.HTTPError(path, 422, "Reference already exists", {}, None)
        if (method, path) == ("POST", "/pulls"):
            return make_pr(900, body["head"])
        return None

    def _get(self, path):
        self.gets.append(path)
        if re.fullmatch(r"/pulls/\d+/files\?per_page=100", path):
            return [{"filename": name} for name in self.pr_files]
        if path.startswith("/commits?") and "path=" in path:
            return [{"sha": self.last_bump_sha}]
        if path.startswith("/commits?"):
            return [{"sha": BASE_SHA}]
        if path.startswith("/contents/version.bzl"):
            text = 'DF_VERSION = "%s"\n' % self.version
            return {"content": base64.b64encode(text.encode()).decode(), "sha": "blob-sha"}
        if path.startswith("/pulls?") and "head=" in path:
            return self.branch_prs
        if path.startswith("/pulls?"):
            page = int(re.search(r"[?&]page=(\d+)", path).group(1))
            return self.prs[(page - 1) * 100:page * 100]
        compare_prefix = "/compare/%s...%s?" % (self.last_bump_sha, BASE_SHA)
        if path.startswith(compare_prefix):
            page = int(re.search(r"[?&]page=(\d+)", path).group(1))
            total = len(self.commits) if self.total_commits is None else self.total_commits
            return {
                "commits": self.commits[(page - 1) * 100:page * 100],
                "total_commits": total,
            }
        if path.startswith("/compare/main..."):
            return {"behind_by": self.behind_by}
        raise AssertionError("Unexpected GET " + path)

    def graphql(self, query, variables):
        if "disablePullRequestAutoMerge" in query:
            self.events.append("disable auto-merge")
            self.auto_merge_disabled.append(variables["id"])
            return
        if self.auto_merge_error:
            raise RuntimeError(self.auto_merge_error)
        self.events.append("enable auto-merge")
        self.auto_merge.append(variables["id"])
        self.auto_merge_heads.append(variables["head"])

    def mutations(self, method=None):
        return [(m, p) for m, p, _ in self.calls if method in (None, m)]

    def body(self, method, path):
        return next(b for m, p, b in self.calls if (m, p) == (method, path))


class NextVersionTest(unittest.TestCase):
    def test_increments_patch(self):
        self.assertEqual(bump.next_version("3.1.9"), "3.1.10")
        self.assertEqual(bump.next_version("3.1.10"), "3.1.11")

    def test_keeps_label(self):
        self.assertEqual(bump.next_version("3.0.0-alpha.1"), "3.0.1-alpha.1")

    def test_increments_minor_and_resets_patch_on_breaking(self):
        self.assertEqual(bump.next_version("3.2.1", breaking=True), "3.3.0")
        self.assertEqual(bump.next_version("3.9.12", breaking=True), "3.10.0")
        self.assertEqual(bump.next_version("3.0.5-alpha.1", breaking=True), "3.1.0-alpha.1")

    def test_rejects_other_formats(self):
        for version in ("3.1", "3.1.x", "v3.1.1", "3.1.1\n"):
            with self.assertRaises(ValueError):
                bump.next_version(version)


class BreakingCommitTest(unittest.TestCase):
    def test_detects_breaking_subject(self):
        for message in (
            "feat!: drop Node 20",
            "chore(deps)!: upgrade protobufjs to 8 (#2568)",
            "fix(core/api)!: remove legacy field\n\nDetails",
        ):
            with self.subTest(message=message):
                self.assertTrue(bump.is_breaking_commit(message))

    def test_detects_breaking_footer(self):
        for message in (
            "chore: update deps\n\nBREAKING CHANGE: proto3 defaults omitted",
            "feat(cli): change output\n\nBREAKING-CHANGE: removed flag",
            "chore: update deps\r\n\r\nBREAKING CHANGE: CRLF line endings",
            "chore: update deps\n\n\nBREAKING CHANGE: extra blank lines",
            "chore: update deps\n\nSome summary.\n\nRefs #123\nBREAKING CHANGE: after trailer\nCo-authored-by: Alice <a@b.c>",
        ):
            with self.subTest(message=message):
                self.assertTrue(bump.is_breaking_commit(message))

    def test_ignores_non_breaking_commits(self):
        for message in (
            "",
            "feat(cli): support 4-part Lakehouse targets (#2445)",
            "fix: handle ! in SQL comments",
            "docs: mention BREAKING CHANGE: in guide",
            "chore: no blank line\nBREAKING CHANGE: missing separator",
            "chore: wrapped prose\n\nThis commit mentions\nBREAKING CHANGE: mid-paragraph",
            "chore: missing space\n\nBREAKING CHANGE:no-space",
        ):
            with self.subTest(message=message):
                self.assertFalse(bump.is_breaking_commit(message))


class GraphqlTest(unittest.TestCase):
    def test_raises_on_errors_in_the_response(self):
        response = {"data": None, "errors": [{"message": "first"}, {"message": "second"}]}
        with mock.patch.object(bump, "request", return_value=response):
            with self.assertRaisesRegex(RuntimeError, "first; second"):
                bump.graphql("mutation", {})

    def test_returns_the_response(self):
        response = {"data": {"ok": True}}
        with mock.patch.object(bump, "request", return_value=response):
            self.assertEqual(bump.graphql("mutation", {}), response)


class DescribeTest(unittest.TestCase):
    def test_includes_the_response_body(self):
        error = urllib.error.HTTPError("/pulls", 403, "Forbidden", {}, None)
        error.details = "Resource not accessible"
        self.assertEqual(
            bump.describe(error), "HTTP Error 403: Forbidden: Resource not accessible")

    def test_without_a_response_body(self):
        self.assertEqual(bump.describe(RuntimeError("failed")), "failed")


class RequestTest(unittest.TestCase):
    def test_keeps_the_response_body_of_a_failed_request(self):
        error = urllib.error.HTTPError(
            "/pulls", 422, "Unprocessable Entity", {}, io.BytesIO(b'{"message": "No commits"}'))
        with mock.patch.dict(os.environ, {"GITHUB_TOKEN": "token"}), \
                mock.patch.object(bump.urllib.request, "urlopen", side_effect=error):
            with self.assertRaises(urllib.error.HTTPError) as raised:
                bump.request("POST", "https://api.github.com/repos/o/r/pulls", {})

        self.assertEqual(raised.exception.details, '{"message": "No commits"}')

    def test_sends_the_token_and_the_api_version(self):
        response = mock.MagicMock()
        response.__enter__.return_value.read.return_value = b'{"ok": true}'
        with mock.patch.dict(os.environ, {"GITHUB_TOKEN": "token"}), \
                mock.patch.object(bump.urllib.request, "urlopen", return_value=response) as urlopen:
            result = bump.request("GET", "https://api.github.com/repos/o/r/pulls")

        self.assertEqual(result, {"ok": True})
        sent = urlopen.call_args[0][0]
        self.assertEqual(sent.get_header("Authorization"), "Bearer token")
        self.assertEqual(sent.get_header("X-github-api-version"), "2022-11-28")


class MainTest(unittest.TestCase):
    def test_failure_is_reported_with_the_response_body(self):
        error = urllib.error.HTTPError("/pulls", 403, "Forbidden", {}, None)
        error.details = "Resource not accessible"
        output = io.StringIO()
        with mock.patch.object(bump, "run", side_effect=error), \
                contextlib.redirect_stderr(output):
            self.assertEqual(bump.main(), 1)

        self.assertIn("ERROR: HTTP Error 403: Forbidden: Resource not accessible",
                      output.getvalue())

    def test_success(self):
        with mock.patch.object(bump, "run", return_value="skipped"):
            self.assertEqual(bump.main(), 0)


class RunTest(unittest.TestCase):
    def run_job(self, github, dry_run=False, environ_overrides=None):
        environ = {"GITHUB_USER": USER, "GITHUB_EMAIL": EMAIL, "GITHUB_TOKEN": "token"}
        environ.update(environ_overrides or {})
        output = io.StringIO()
        with mock.patch.dict(os.environ, environ), \
                mock.patch.object(bump, "api", github.api), \
                mock.patch.object(bump, "graphql", github.graphql), \
                mock.patch.object(bump, "DRY_RUN", dry_run), \
                contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            status = bump.run()
        return status, output.getvalue()

    def test_creates_pr_with_auto_merge(self):
        github = FakeGitHub()
        status, _ = self.run_job(github)

        self.assertEqual(status, "created")
        self.assertEqual(github.mutations(), [
            ("POST", "/git/refs"),
            ("PUT", "/contents/version.bzl"),
            ("POST", "/pulls"),
        ])
        self.assertEqual(github.body("POST", "/git/refs"),
                         {"ref": "refs/heads/npm_version_3.1.11", "sha": BASE_SHA})
        commit = github.body("PUT", "/contents/version.bzl")
        self.assertEqual(base64.b64decode(commit["content"]).decode(), 'DF_VERSION = "3.1.11"\n')
        self.assertEqual(commit["branch"], "npm_version_3.1.11")
        self.assertEqual(commit["sha"], "blob-sha")
        self.assertEqual(commit["author"], {"name": USER, "email": EMAIL})
        self.assertEqual(commit["committer"], {"name": USER, "email": EMAIL})
        pr = github.body("POST", "/pulls")
        self.assertEqual(pr["title"], "chore: bump DF_VERSION from 3.1.10 to 3.1.11 (automated)")
        self.assertEqual(commit["message"], pr["title"])
        self.assertEqual((pr["head"], pr["base"]), ("npm_version_3.1.11", "main"))
        self.assertEqual(github.auto_merge, ["node-900"])
        self.assertEqual(github.auto_merge_heads, ["head-900"])

    def test_skips_when_no_commits_since_last_bump(self):
        github = FakeGitHub(last_bump_sha=BASE_SHA)
        status, output = self.run_job(github)

        self.assertEqual(status, "skipped")
        self.assertEqual(github.mutations(), [])
        self.assertEqual(github.auto_merge, [])
        self.assertIn("nothing to release", output)

    def test_keeps_open_pr_for_the_next_version(self):
        github = FakeGitHub(prs=[make_pr(7, "npm_version_3.1.11", auto_merge={"x": 1})])
        status, _ = self.run_job(github)

        self.assertEqual(status, "kept")
        self.assertEqual(github.mutations(), [])
        self.assertEqual(github.auto_merge, [])

    def test_kept_pr_is_updated_when_behind_and_gets_auto_merge(self):
        github = FakeGitHub(prs=[make_pr(7, "npm_version_3.1.11")], behind_by=3)
        status, _ = self.run_job(github)

        self.assertEqual(status, "kept")
        self.assertEqual(github.mutations(), [("PUT", "/pulls/7/update-branch")])
        self.assertEqual(github.auto_merge, ["node-7"])
        self.assertEqual(github.auto_merge_heads, ["head-7"])
        self.assertEqual(github.events, ["enable auto-merge", "PUT /pulls/7/update-branch"])
        self.assertEqual(github.body("PUT", "/pulls/7/update-branch"),
                         {"expected_head_sha": "head-7"})

    def test_kept_pr_with_other_changes_loses_auto_merge_and_is_left_alone(self):
        github = FakeGitHub(
            prs=[make_pr(7, "npm_version_3.1.11", auto_merge={"x": 1})], behind_by=3)
        github.pr_files = ["version.bzl", "cli/index.ts"]
        status, output = self.run_job(github)

        self.assertEqual(status, "kept")
        self.assertEqual(github.mutations(), [])
        self.assertEqual(github.auto_merge, [])
        self.assertEqual(github.auto_merge_disabled, ["node-7"])
        self.assertIn("WARNING: PR #7 changes more than version.bzl", output)

    def test_kept_pr_with_other_changes_does_not_get_auto_merge(self):
        github = FakeGitHub(prs=[make_pr(7, "npm_version_3.1.11")], behind_by=3)
        github.pr_files = ["cli/index.ts"]
        status, _ = self.run_job(github)

        self.assertEqual(status, "kept")
        self.assertEqual(github.mutations(), [])
        self.assertEqual(github.auto_merge, [])
        self.assertEqual(github.auto_merge_disabled, [])

    def test_dry_run_does_not_change_a_kept_pr(self):
        github = FakeGitHub(prs=[make_pr(7, "npm_version_3.1.11")], behind_by=3)
        status, output = self.run_job(github, dry_run=True)

        self.assertEqual(status, "kept")
        self.assertEqual(github.mutations(), [])
        self.assertEqual(github.auto_merge, [])
        self.assertIn("Updating the branch of PR #7", output)

    def test_required_environment(self):
        for name in ("GITHUB_TOKEN", "GITHUB_USER", "GITHUB_EMAIL"):
            with self.subTest(name=name):
                github = FakeGitHub()
                with self.assertRaisesRegex(ValueError, "are required"):
                    self.run_job(github, environ_overrides={name: ""})

                self.assertEqual(github.gets, [])
                self.assertEqual(github.mutations(), [])

    def test_failed_branch_update_of_kept_pr_is_only_a_warning(self):
        github = FakeGitHub(prs=[make_pr(7, "npm_version_3.1.11")], behind_by=3)
        github.failures[("PUT", "/pulls/7/update-branch")] = 422
        status, output = self.run_job(github)

        self.assertEqual(status, "kept")
        self.assertEqual(github.auto_merge, ["node-7"])
        self.assertIn("WARNING: could not update the branch of PR #7", output)

    def test_keeps_pr_from_legacy_branch_name(self):
        github = FakeGitHub(prs=[make_pr(7, "npm_veriosn_3.1.11", auto_merge={"x": 1})])
        status, _ = self.run_job(github)

        self.assertEqual(status, "kept")
        self.assertEqual(github.mutations(), [])

    def test_kept_pr_wins_over_no_new_commits(self):
        github = FakeGitHub(
            prs=[make_pr(7, "npm_version_3.1.11", auto_merge={"x": 1})], last_bump_sha=BASE_SHA)
        status, _ = self.run_job(github)

        self.assertEqual(status, "kept")
        self.assertEqual(github.mutations(), [])

    def test_closes_stale_pr_and_keeps_current_one(self):
        github = FakeGitHub(prs=[
            make_pr(6, "npm_version_3.1.10"),
            make_pr(7, "npm_version_3.1.11", auto_merge={"x": 1}),
        ])
        status, _ = self.run_job(github)

        self.assertEqual(status, "kept")
        self.assertEqual(github.mutations(), [
            ("PATCH", "/pulls/6"),
            ("POST", "/issues/6/comments"),
            ("DELETE", "/git/refs/heads/npm_version_3.1.10"),
        ])

    def test_finds_automated_pr_on_a_later_page(self):
        others = [make_pr(number, "feature-%d" % number, user="someone")
                  for number in range(1, 101)]
        github = FakeGitHub(prs=others + [make_pr(200, "npm_version_3.1.11", auto_merge={"x": 1})])
        status, _ = self.run_job(github)

        self.assertEqual(status, "kept")
        self.assertEqual(github.mutations(), [])

    def test_stops_after_a_full_last_page(self):
        others = [make_pr(number, "feature-%d" % number, user="someone")
                  for number in range(1, 101)]
        github = FakeGitHub(prs=others)
        status, _ = self.run_job(github)

        self.assertEqual(status, "created")

    def test_matches_the_account_case_insensitively(self):
        github = FakeGitHub(
            prs=[make_pr(7, "npm_version_3.1.11", user="Dataform-Team", auto_merge={"x": 1})])
        status, _ = self.run_job(github)

        self.assertEqual(status, "kept")

    def test_closes_stale_pr_and_opens_new_one(self):
        github = FakeGitHub(prs=[make_pr(7, "npm_veriosn_3.1.10")])
        status, _ = self.run_job(github)

        self.assertEqual(status, "created")
        self.assertEqual(github.mutations(), [
            ("PATCH", "/pulls/7"),
            ("POST", "/issues/7/comments"),
            ("DELETE", "/git/refs/heads/npm_veriosn_3.1.10"),
            ("POST", "/git/refs"),
            ("PUT", "/contents/version.bzl"),
            ("POST", "/pulls"),
        ])
        self.assertEqual(github.body("PATCH", "/pulls/7"), {"state": "closed"})
        self.assertIn("3.1.11", github.body("POST", "/issues/7/comments")["body"])

    def test_closes_stale_pr_even_when_nothing_to_release(self):
        github = FakeGitHub(prs=[make_pr(7, "npm_version_3.1.10")], last_bump_sha=BASE_SHA)
        status, _ = self.run_job(github)

        self.assertEqual(status, "skipped")
        self.assertEqual(github.mutations(), [
            ("PATCH", "/pulls/7"),
            ("POST", "/issues/7/comments"),
            ("DELETE", "/git/refs/heads/npm_version_3.1.10"),
        ])

    def test_failed_comment_and_branch_delete_of_stale_pr_are_only_warnings(self):
        github = FakeGitHub(prs=[make_pr(7, "npm_version_3.1.10")])
        github.failures[("POST", "/issues/7/comments")] = 403
        github.failures[("DELETE", "/git/refs/heads/npm_version_3.1.10")] = 422
        status, output = self.run_job(github)

        self.assertEqual(status, "created")
        self.assertIn("WARNING: could not comment on PR #7", output)
        self.assertIn("WARNING: could not delete the branch npm_version_3.1.10", output)

    def test_failed_close_of_stale_pr_aborts(self):
        github = FakeGitHub(prs=[make_pr(7, "npm_version_3.1.10")])
        github.failures[("PATCH", "/pulls/7")] = 403
        with self.assertRaises(urllib.error.HTTPError):
            self.run_job(github)

        self.assertEqual(github.mutations(), [("PATCH", "/pulls/7")])

    def test_ignores_prs_of_other_authors_forks_and_branches(self):
        github = FakeGitHub(prs=[
            make_pr(1, "npm_version_3.1.10", user="someone"),
            make_pr(2, "npm_version_3.1.10", repo="someone/dataform"),
            make_pr(3, "bump-df-version-3.1.11"),
        ])
        status, _ = self.run_job(github)

        self.assertEqual(status, "created")
        self.assertEqual(github.mutations("PATCH"), [])
        self.assertEqual(github.mutations("DELETE"), [])

    def test_resets_leftover_branch(self):
        github = FakeGitHub(existing_branches=["npm_version_3.1.11"])
        status, _ = self.run_job(github)

        self.assertEqual(status, "created")
        self.assertEqual(github.mutations(), [
            ("POST", "/git/refs"),
            ("PATCH", "/git/refs/heads/npm_version_3.1.11"),
            ("PUT", "/contents/version.bzl"),
            ("POST", "/pulls"),
        ])
        self.assertEqual(github.body("PATCH", "/git/refs/heads/npm_version_3.1.11"),
                         {"sha": BASE_SHA, "force": True})

    def test_does_not_reset_branch_used_by_an_open_pr(self):
        github = FakeGitHub(existing_branches=["npm_version_3.1.11"])
        github.branch_prs = [make_pr(8, "npm_version_3.1.11", user="someone")]
        with self.assertRaisesRegex(RuntimeError, "used by the open PR #8"):
            self.run_job(github)

        self.assertEqual(github.mutations(), [("POST", "/git/refs")])
        self.assertIn("/pulls?state=open&head=dataform-co:npm_version_3.1.11", github.gets)

    def test_other_branch_creation_errors_are_raised(self):
        github = FakeGitHub()
        github.failures[("POST", "/git/refs")] = 403
        with self.assertRaises(urllib.error.HTTPError):
            self.run_job(github)

        self.assertEqual(github.mutations(), [("POST", "/git/refs")])

    def test_missing_version_is_an_error(self):
        github = FakeGitHub()
        with mock.patch.object(bump, "VERSION_LINE", re.compile("NO_SUCH_VERSION = (.*)")):
            with self.assertRaisesRegex(ValueError, "DF_VERSION not found"):
                self.run_job(github)

        self.assertEqual(github.mutations(), [])

    def test_auto_merge_failure_is_only_a_warning(self):
        github = FakeGitHub()
        github.auto_merge_error = "Auto merge is not allowed"
        status, output = self.run_job(github)

        self.assertEqual(status, "created")
        self.assertIn("WARNING: could not enable auto-merge on PR #900", output)

    def test_dry_run_changes_nothing(self):
        github = FakeGitHub(prs=[make_pr(7, "npm_version_3.1.10")])
        status, output = self.run_job(github, dry_run=True)

        self.assertEqual(status, "created")
        self.assertEqual(github.mutations(), [])
        self.assertEqual(github.auto_merge, [])
        self.assertIn("Closing stale PR #7", output)
        self.assertIn("chore: bump DF_VERSION from 3.1.10 to 3.1.11 (automated)", output)

    def test_bumps_minor_on_breaking_commit_subject(self):
        github = FakeGitHub(
            version="3.2.1",
            commits=[
                make_commit("d5db2b2d1234", "feat(cli): support 4-part targets (#2445)"),
                make_commit("a60ec8371234", "chore(deps)!: upgrade protobufjs to 8 (#2568)"),
            ],
        )
        status, _ = self.run_job(github)

        self.assertEqual(status, "created")
        self.assertEqual(github.body("POST", "/git/refs"),
                         {"ref": "refs/heads/npm_version_3.3.0", "sha": BASE_SHA})
        commit = github.body("PUT", "/contents/version.bzl")
        self.assertEqual(base64.b64decode(commit["content"]).decode(), 'DF_VERSION = "3.3.0"\n')
        pr = github.body("POST", "/pulls")
        self.assertEqual(pr["title"], "chore: bump DF_VERSION from 3.2.1 to 3.3.0 (automated)")
        self.assertIn("Bumped minor version because unreleased commits include breaking changes:",
                      pr["body"])
        self.assertIn("- a60ec837 chore(deps)!: upgrade protobufjs to 8 (#2568)", pr["body"])

    def test_bumps_minor_on_breaking_change_footer(self):
        github = FakeGitHub(
            version="3.2.1",
            commits=[
                make_commit("12345678abcd", "chore: upgrade parser\n\nBREAKING CHANGE: output changed"),
            ],
        )
        status, _ = self.run_job(github)

        self.assertEqual(status, "created")
        pr = github.body("POST", "/pulls")
        self.assertEqual(pr["head"], "npm_version_3.3.0")
        self.assertIn("- 12345678 chore: upgrade parser", pr["body"])

    def test_replaces_open_patch_pr_when_breaking_commit_lands(self):
        github = FakeGitHub(
            version="3.2.1",
            prs=[make_pr(2603, "npm_version_3.2.2")],
            commits=[make_commit("a60ec8371234", "chore(deps)!: upgrade protobufjs to 8 (#2568)")],
        )
        status, _ = self.run_job(github)

        self.assertEqual(status, "created")
        self.assertEqual(github.mutations(), [
            ("PATCH", "/pulls/2603"),
            ("POST", "/issues/2603/comments"),
            ("DELETE", "/git/refs/heads/npm_version_3.2.2"),
            ("POST", "/git/refs"),
            ("PUT", "/contents/version.bzl"),
            ("POST", "/pulls"),
        ])
        self.assertIn("3.3.0", github.body("POST", "/issues/2603/comments")["body"])
        self.assertEqual(github.body("POST", "/pulls")["head"], "npm_version_3.3.0")

    def test_keeps_patch_bump_for_non_breaking_feat_commits(self):
        github = FakeGitHub(
            version="3.2.1",
            commits=[
                make_commit("d5db2b2d1234", "feat(cli): support 4-part targets (#2445)"),
                make_commit("afcf81d01234", "feat(core): validate default dataset names (#2558)"),
            ],
        )
        status, _ = self.run_job(github)

        self.assertEqual(status, "created")
        pr = github.body("POST", "/pulls")
        self.assertEqual(pr["head"], "npm_version_3.2.2")
        self.assertNotIn("breaking changes", pr["body"])

    def test_updates_kept_minor_pr_body_when_second_breaking_commit_lands(self):
        first = make_commit("a60ec8371234", "chore(deps)!: upgrade protobufjs to 8 (#2568)")
        second = make_commit("b71fd9485678", "feat(cli)!: drop legacy flag (#2620)")
        old_body = bump.pr_body("3.2.1", "3.3.0", [first])
        github = FakeGitHub(
            version="3.2.1",
            prs=[make_pr(2603, "npm_version_3.3.0", auto_merge={"x": 1}, body=old_body)],
            behind_by=1,
            commits=[first, second],
        )
        status, _ = self.run_job(github)

        self.assertEqual(status, "kept")
        self.assertEqual(github.mutations(), [
            ("PATCH", "/pulls/2603"),
            ("PUT", "/pulls/2603/update-branch"),
        ])
        updated_body = github.body("PATCH", "/pulls/2603")["body"]
        self.assertIn("- a60ec837 chore(deps)!: upgrade protobufjs to 8 (#2568)", updated_body)
        self.assertIn("- b71fd948 feat(cli)!: drop legacy flag (#2620)", updated_body)

    def test_skips_body_patch_when_kept_minor_pr_body_is_up_to_date(self):
        first = make_commit("a60ec8371234", "chore(deps)!: upgrade protobufjs to 8 (#2568)")
        current_body = bump.pr_body("3.2.1", "3.3.0", [first])
        github = FakeGitHub(
            version="3.2.1",
            prs=[make_pr(2603, "npm_version_3.3.0", auto_merge={"x": 1}, body=current_body)],
            commits=[first],
        )
        status, _ = self.run_job(github)

        self.assertEqual(status, "kept")
        self.assertEqual(github.mutations(), [])

    def test_paginates_compare_commits_and_finds_breaking_on_later_page(self):
        commits = [make_commit("c%07d" % i, "fix: change %d" % i) for i in range(100)]
        commits.append(make_commit("deadbeef1234", "feat!: breaking on page 2"))
        github = FakeGitHub(version="3.2.1", commits=commits)
        status, _ = self.run_job(github)

        self.assertEqual(status, "created")
        self.assertEqual(github.body("POST", "/pulls")["head"], "npm_version_3.3.0")
        self.assertIn("/compare/older-sha...base-sha?per_page=100&page=1", github.gets)
        self.assertIn("/compare/older-sha...base-sha?per_page=100&page=2", github.gets)

    def test_warns_when_compare_commits_are_truncated(self):
        github = FakeGitHub(
            version="3.2.1",
            commits=[make_commit("c0000001", "fix: small change")],
            total_commits=260,
        )
        status, output = self.run_job(github)

        self.assertEqual(status, "created")
        self.assertIn("WARNING: compare older-sh...base-sha returned 1 of 260 commits", output)


if __name__ == "__main__":
    unittest.main()
