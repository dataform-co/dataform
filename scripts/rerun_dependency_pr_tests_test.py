#!/usr/bin/env python3
"""Tests for scripts/rerun_dependency_pr_tests.

Usage: ./scripts/rerun_dependency_pr_tests_test.py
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
_loader = importlib.machinery.SourceFileLoader(
    "rerun_dependency_pr_tests", os.path.join(SCRIPTS, "rerun_dependency_pr_tests"))
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
tool = importlib.util.module_from_spec(_spec)
_loader.exec_module(tool)

TESTS = "test-push-trigger"
CANARY = "canary-test-push-trigger"
PR = {"number": 1, "title": "t", "head": {"sha": "head"}, "base": {"sha": "base"}}


def run(trigger, conclusion="failure", status="completed", at="2026-12-14T10:00:00Z"):
    return {"name": trigger + " (dataform-open-source)", "status": status,
            "conclusion": conclusion if status == "completed" else None, "started_at": at}


class ParseTriggersTest(unittest.TestCase):

    def test_one(self):
        self.assertEqual(tool.parse_triggers(TESTS), [TESTS])

    def test_several_with_spaces(self):
        self.assertEqual(tool.parse_triggers(" %s , %s ," % (TESTS, CANARY)), [TESTS, CANARY])

    def test_empty(self):
        self.assertEqual(tool.parse_triggers(""), [])


class TriggerRunsTest(unittest.TestCase):

    def test_matches_name_with_project_suffix_newest_first(self):
        old, new = run(TESTS, at="2026-12-14T09:00:00Z"), run(TESTS, at="2026-12-14T10:00:00Z")
        runs = [old, run(CANARY), new, {"name": "Lint", "started_at": "x"}]
        self.assertEqual(tool.trigger_runs(runs, TESTS), [new, old])

    def test_prefix_of_another_trigger_doesnt_match(self):
        self.assertEqual(tool.trigger_runs([run("canary-" + TESTS)], TESTS), [])


class RunTriggerTest(unittest.TestCase):
    """run_trigger() with gcloud replaced by a fake."""

    def run_trigger(self, returncode=0, stdout="", stderr="", dry_run=False):
        result = subprocess.CompletedProcess([], returncode, stdout=stdout, stderr=stderr)
        env = {"PROJECT_ID": "project", "REGION": "region"}
        with mock.patch.dict(os.environ, env), \
                mock.patch.object(tool, "DRY_RUN", dry_run), \
                mock.patch.object(tool.subprocess, "run", return_value=result) as run, \
                mock.patch("builtins.print") as printed:
            ok = tool.run_trigger(CANARY, "abc123")
        self.command = run.call_args[0][0] if run.called else None
        return ok, printed.call_args

    def test_started_build_is_logged_with_the_trigger(self):
        ok, logged = self.run_trigger(stdout="build-1\n")
        self.assertTrue(ok)
        self.assertEqual(logged, mock.call("  %s: started build build-1" % CANARY))
        self.assertEqual(self.command[:5], ["gcloud", "builds", "triggers", "run", CANARY])
        self.assertIn("--sha=abc123", self.command)

    def test_failure_is_logged_with_the_trigger(self):
        ok, logged = self.run_trigger(returncode=1, stderr="PERMISSION_DENIED\n")
        self.assertFalse(ok)
        self.assertEqual(logged, mock.call(
            "  WARNING: could not run %s: PERMISSION_DENIED" % CANARY, file=sys.stderr))

    def test_dry_run_doesnt_call_gcloud(self):
        ok, logged = self.run_trigger(dry_run=True)
        self.assertTrue(ok)
        self.assertIsNone(self.command)
        self.assertIn("[dry run] gcloud builds triggers run " + CANARY, logged[0][0])


class ProcessTest(unittest.TestCase):
    """process() with GitHub, the registry and gcloud replaced by fakes."""

    def process(self, runs, new=(("a", "1.0.0"),), missing=(), run_ok=True):
        self.started = []

        def lockfile(sha):
            return set(new) if sha == "head" else set()

        def run_trigger(trigger, sha):
            self.started.append(trigger)
            return run_ok

        self.available = mock.Mock(side_effect=lambda n, v: (n, v) not in missing)
        with mock.patch.object(tool, "check_runs", return_value=runs), \
                mock.patch.object(tool, "lockfile_packages", side_effect=lockfile), \
                mock.patch.object(tool, "available", self.available), \
                mock.patch.object(tool, "run_trigger", side_effect=run_trigger):
            return tool.process(PR, [TESTS, CANARY])

    def test_reruns_only_the_failed_trigger(self):
        status = self.process([run(TESTS, "success"), run(CANARY, "failure")])
        self.assertEqual(self.started, [CANARY])
        self.assertEqual(status, "%s: tests passed; %s: all 1 new version(s) available; "
                                 "re-running failed tests" % (TESTS, CANARY))

    def test_reruns_both_failed_triggers_and_checks_versions_once(self):
        self.process([run(TESTS), run(CANARY)])
        self.assertEqual(self.started, [TESTS, CANARY])
        self.assertEqual(self.available.call_count, 1)

    def test_waits_for_missing_versions(self):
        status = self.process([run(TESTS), run(CANARY)], new=[("a", "1.0.0"), ("b", "2.0.0")],
                              missing=[("b", "2.0.0")])
        self.assertEqual(self.started, [])
        self.assertIn("%s: waiting for 1 of 2 version(s): b@2.0.0" % TESTS, status)
        self.assertIn("%s: waiting for 1 of 2 version(s): b@2.0.0" % CANARY, status)

    def test_running_trigger_left_alone(self):
        status = self.process([run(TESTS, status="in_progress"), run(CANARY)])
        self.assertEqual(self.started, [CANARY])
        self.assertTrue(status.startswith("%s: tests are running; " % TESTS))

    def test_max_runs_per_trigger(self):
        runs = [run(TESTS, at="2026-12-14T0%d:00:00Z" % i) for i in range(tool.MAX_RUNS)]
        status = self.process(runs + [run(CANARY)])
        self.assertEqual(self.started, [CANARY])
        self.assertIn("%s: tested %d times already" % (TESTS, tool.MAX_RUNS), status)

    def test_latest_run_counts(self):
        runs = [run(TESTS, "failure", at="2026-12-14T09:00:00Z"),
                run(TESTS, "success", at="2026-12-14T10:00:00Z"), run(CANARY, "success")]
        self.assertEqual(self.process(runs), "%s: tests passed; %s: tests passed" % (TESTS, CANARY))
        self.assertEqual(self.started, [])

    def test_no_new_versions_not_rerun(self):
        status = self.process([run(TESTS), run(CANARY)], new=())
        self.assertEqual(self.started, [])
        self.assertIn("%s: no new dependency versions; not re-running" % TESTS, status)

    def test_not_run_yet_is_started(self):
        status = self.process([run(TESTS, "success")])
        self.assertEqual(self.started, [CANARY])
        self.assertIn("%s: all 1 new version(s) available; tests not run yet; running" % CANARY,
                      status)

    def test_nothing_fetched_when_all_passed(self):
        with mock.patch.object(tool, "lockfile_packages") as lockfile:
            with mock.patch.object(tool, "check_runs",
                                   return_value=[run(TESTS, "success"), run(CANARY, "success")]):
                tool.process(PR, [TESTS, CANARY])
        lockfile.assert_not_called()

    def test_trigger_that_cant_be_run(self):
        status = self.process([run(TESTS, "success"), run(CANARY)], run_ok=False)
        self.assertIn("%s: could not run the trigger" % CANARY, status)


class CheckRunsTest(unittest.TestCase):

    def check_runs(self, pages):
        with mock.patch.object(tool, "github",
                               side_effect=[{"check_runs": p} for p in pages]) as github:
            return tool.check_runs("head"), [c.args[0] for c in github.call_args_list]

    def test_single_page(self):
        runs, paths = self.check_runs([[run(TESTS)]])
        self.assertEqual(len(runs), 1)
        self.assertEqual(len(paths), 1)
        self.assertIn("filter=all&per_page=100&page=1", paths[0])

    def test_reads_every_page(self):
        other = [{"name": "Lint", "status": "completed", "conclusion": "success"}] * 100
        runs, paths = self.check_runs([other, other, [run(TESTS), run(CANARY)]])
        self.assertEqual(len(runs), 202)
        self.assertEqual([p.rsplit("&", 1)[1] for p in paths], ["page=1", "page=2", "page=3"])
        self.assertEqual(len(tool.trigger_runs(runs, TESTS)), 1)
        self.assertEqual(len(tool.trigger_runs(runs, CANARY)), 1)

    def test_full_last_page_is_followed_by_an_empty_one(self):
        runs, paths = self.check_runs([[run(TESTS)] * 100, []])
        self.assertEqual(len(runs), 100)
        self.assertEqual(len(paths), 2)


class MainTest(unittest.TestCase):

    def test_reads_every_page_of_open_prs(self):
        def pr(number, ref, repo=tool.REPO):
            return {"number": number, "title": "t",
                    "head": {"ref": ref, "sha": "s%d" % number, "repo": {"full_name": repo}},
                    "base": {"sha": "base"}}
        pages = [[pr(n, "feature-%d" % n) for n in range(100)],
                 [pr(200, "dependabot/npm_and_yarn/a"), pr(201, "deps/security-updates"),
                  pr(202, "dependabot/npm_and_yarn/b", repo="someone/fork")]]
        env = {"RERUN_TRIGGER": TESTS, "PROJECT_ID": "p", "REGION": "r",
               "CI_REGISTRY": "host/path/", "REGISTRY_TOKEN": "token"}
        with mock.patch.dict(os.environ, env), \
                mock.patch.object(tool, "github", side_effect=pages) as github, \
                mock.patch.object(tool, "process", return_value="ok") as process, \
                mock.patch("builtins.print"):
            tool.main()
        self.assertEqual([c.args[0].split("?")[1] for c in github.call_args_list],
                         ["state=open&per_page=100&page=1", "state=open&per_page=100&page=2"])
        self.assertEqual([c.args[0]["number"] for c in process.call_args_list], [200, 201])

    def test_not_set_does_nothing(self):
        with mock.patch.dict(os.environ, {"RERUN_TRIGGER": " , "}), \
                mock.patch.object(tool, "github") as github, \
                mock.patch("builtins.print"):
            tool.main()
        github.assert_not_called()


if __name__ == "__main__":
    unittest.main()
