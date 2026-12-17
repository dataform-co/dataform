#!/usr/bin/env python3
"""Tests for scripts/dependabot_pr_note.

Usage: ./scripts/dependabot_pr_note_test.py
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
    "dependabot_pr_note", os.path.join(SCRIPTS, "dependabot_pr_note"))
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
tool = importlib.util.module_from_spec(_spec)
_loader.exec_module(tool)

REPO = tool.REPO
BLOCK = "%s\n%s\n%s\n" % (tool.START, tool.NOTE, tool.END)
DEPENDABOT_BODY = "Bumps the npm-runtime group with 2 updates.\n\n<details>...</details>"


def pr(body=DEPENDABOT_BODY, ref="dependabot/npm_and_yarn/npm-runtime-1", author="dependabot[bot]",
       repo=None, number=7, state="open"):
    return {"number": number, "title": "t", "state": state, "body": body,
            "user": {"login": author},
            "head": {"ref": ref, "repo": {"full_name": repo or REPO}}}


class IsDependabotPrTest(unittest.TestCase):

    def test_dependabot_pr(self):
        self.assertTrue(tool.is_dependabot_pr(pr()))

    def test_other_prs(self):
        for other in [pr(author="someone"),  # A person's branch named like Dependabot's.
                      pr(ref="deps/toolchain-updates", author="dataform-automation[bot]"),
                      pr(ref="deps/security-updates"),
                      pr(repo="someone/dataform"),
                      dict(pr(), head={"ref": "dependabot/x", "repo": None})]:
            self.assertFalse(tool.is_dependabot_pr(other), other)


class WithNoteTest(unittest.TestCase):

    def test_note_goes_to_the_top(self):
        self.assertEqual(tool.with_note(DEPENDABOT_BODY), BLOCK + "\n" + DEPENDABOT_BODY)

    def test_note_mentions_the_commands(self):
        for text in ("@dependabot rebase", "Update branch", "@dependabot recreate",
                     "thumbs-up reaction"):
            self.assertIn(text, tool.NOTE)

    def test_unchanged_when_the_note_is_there(self):
        body = tool.with_note(DEPENDABOT_BODY)
        self.assertEqual(tool.with_note(body), body)

    def test_empty_description(self):
        for body in (None, "", "\n"):
            self.assertEqual(tool.with_note(body), BLOCK)
        self.assertEqual(tool.with_note(BLOCK), BLOCK)

    def test_older_note_is_replaced_and_moved_to_the_top(self):
        old = "%s\n> An older text.\n%s" % (tool.START, tool.END)
        self.assertEqual(tool.with_note("Intro.\n\n" + old + "\n\nRest."),
                         BLOCK + "\nIntro.\n\nRest.")

    def test_description_saved_with_crlf(self):
        body = tool.with_note(DEPENDABOT_BODY).replace("\n", "\r\n")
        self.assertTrue(tool.same_text(tool.with_note(body), body))

    def test_same_text(self):
        self.assertTrue(tool.same_text("a\r\nb", "a\nb"))
        self.assertTrue(tool.same_text(None, ""))
        self.assertFalse(tool.same_text("a", "b"))


class ProcessTest(unittest.TestCase):

    def process(self, pull, dry_run=False):
        with mock.patch.object(tool, "api") as self.api, \
                mock.patch.object(tool, "DRY_RUN", dry_run):
            return tool.process(pull)

    def test_adds_the_note(self):
        self.assertEqual(self.process(pr()), "added the note")
        self.api.assert_called_once_with("PATCH", "/pulls/7",
                                         {"body": BLOCK + "\n" + DEPENDABOT_BODY})

    def test_adds_the_note_again_after_dependabot_rewrote_the_description(self):
        # Dependabot's new description doesn't have the note.
        self.process(pr(body="Bumps the npm-runtime group with 3 updates."))
        self.assertEqual(self.api.call_args[0][2]["body"],
                         BLOCK + "\nBumps the npm-runtime group with 3 updates.")

    def test_nothing_to_do(self):
        self.assertEqual(self.process(pr(body=tool.with_note(DEPENDABOT_BODY))), "has the note")
        self.api.assert_not_called()

    def test_crlf_description_with_the_note_is_left_alone(self):
        body = tool.with_note(DEPENDABOT_BODY).replace("\n", "\r\n")
        self.assertEqual(self.process(pr(body=body)), "has the note")
        self.api.assert_not_called()

    def test_too_long(self):
        status = self.process(pr(body="x" * tool.MAX_BODY))
        self.assertIn("too long", status)
        self.api.assert_not_called()

    def test_longest_description_that_fits(self):
        body = "x" * (tool.MAX_BODY - len(BLOCK) - 1)
        self.assertEqual(self.process(pr(body=body)), "added the note")
        self.assertEqual(len(self.api.call_args[0][2]["body"]), tool.MAX_BODY)

    def test_dry_run(self):
        self.assertEqual(self.process(pr(), dry_run=True), "added the note")
        self.api.assert_not_called()


class MainTest(unittest.TestCase):

    def run_main(self, prs, env=None, process=None):
        def api(method, path, body=None):
            self.calls.append((method, path))
            if path.startswith("/pulls/"):
                return prs[0]
            return prs

        self.calls = []
        with mock.patch.dict(os.environ, dict({"GITHUB_TOKEN": "t"}, **(env or {}))), \
                mock.patch.object(tool, "api", side_effect=api), \
                mock.patch.object(tool, "process", side_effect=process,
                                  return_value="has the note") as self.process, \
                mock.patch("builtins.print"):
            tool.main()

    def test_only_dependabot_prs(self):
        self.run_main([pr(number=1), pr(number=2, author="someone"),
                       pr(number=3, ref="deps/toolchain-updates",
                          author="dataform-automation[bot]")])
        self.assertEqual([c[0][0]["number"] for c in self.process.call_args_list], [1])

    def test_one_pr(self):
        self.run_main([pr(number=5)], env={"PR_NUMBER": "5"})
        self.assertEqual(self.calls, [("GET", "/pulls/5")])
        self.assertEqual(self.process.call_count, 1)

    def test_closed_pr_is_skipped(self):
        self.run_main([pr(number=5, state="closed")], env={"PR_NUMBER": "5"})
        self.process.assert_not_called()

    def test_an_error_doesnt_stop_the_others(self):
        with self.assertRaises(SystemExit):
            self.run_main([pr(number=1), pr(number=2)],
                          process=[RuntimeError("boom"), "added the note"])
        self.assertEqual(self.process.call_count, 2)

    def test_requires_a_token(self):
        with mock.patch.dict(os.environ, {"GITHUB_TOKEN": ""}), self.assertRaises(SystemExit):
            tool.main()


if __name__ == "__main__":
    unittest.main()
