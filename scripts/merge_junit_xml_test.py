#!/usr/bin/env python3
"""Tests for scripts/merge_junit_xml.

Usage: ./scripts/merge_junit_xml_test.py
"""

import importlib.machinery
import importlib.util
import os
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET

SCRIPTS = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
_loader = importlib.machinery.SourceFileLoader(
    "merge_junit_xml", os.path.join(SCRIPTS, "merge_junit_xml"))
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
merger = importlib.util.module_from_spec(_spec)
_loader.exec_module(merger)


def write_file(path, content):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(content)


class MergeJunitXmlTest(unittest.TestCase):

    def test_merges_multiple_files_and_strips_logs(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = os.path.join(tmp, "bazel-testlogs")
            out = os.path.join(tmp, "test-results", "junit.xml")
            write_file(
                os.path.join(logs, "pkg/a/test.xml"),
                """<?xml version="1.0" encoding="UTF-8"?>
<testsuites tests="2" failures="0" errors="0" skipped="0">
  <testsuite name="//pkg/a:test" tests="2" failures="0" errors="0" skipped="0" time="1.25">
    <testcase name="one" classname="A" time="0.5">
      <system-out>noisy testcase stdout</system-out>
      <system-err>noisy testcase stderr</system-err>
    </testcase>
    <testcase name="two" classname="A" time="0.75" />
    <system-out>noisy suite stdout</system-out>
    <system-err>noisy suite stderr</system-err>
  </testsuite>
</testsuites>
""",
            )
            write_file(
                os.path.join(logs, "pkg/b/test.xml"),
                """<testsuite name="//pkg/b:test" tests="1" failures="0" errors="0" skipped="0" time="0.5">
  <testcase name="three" classname="B" time="0.5" />
  <system-out>more stdout</system-out>
</testsuite>
""",
            )
            # Non-test.xml files must be ignored.
            write_file(os.path.join(logs, "pkg/a/test.log"), "not xml")

            counts = merger.merge_junit_xml(logs, out)
            self.assertEqual(counts, (2, 2, 3))

            root = ET.parse(out).getroot()
            self.assertEqual(root.tag, "testsuites")
            self.assertEqual(root.attrib["tests"], "3")
            self.assertEqual(root.attrib["failures"], "0")
            self.assertEqual(root.attrib["errors"], "0")
            self.assertEqual(root.attrib["skipped"], "0")
            self.assertEqual(root.attrib["time"], "1.750")
            suites = root.findall("testsuite")
            self.assertEqual([s.attrib["name"] for s in suites], ["//pkg/a:test", "//pkg/b:test"])
            self.assertEqual(root.findall(".//system-out"), [])
            self.assertEqual(root.findall(".//system-err"), [])
            self.assertEqual(len(root.findall(".//testcase")), 3)

    def test_follows_symlinks_deduplicates_and_handles_cycles(self):
        with tempfile.TemporaryDirectory() as tmp:
            external = os.path.join(tmp, "external")
            logs = os.path.join(tmp, "bazel-testlogs")
            out = os.path.join(tmp, "junit.xml")
            real_xml = os.path.join(external, "pkg/test.xml")
            write_file(
                real_xml,
                """<testsuites>
  <testsuite name="//pkg:test" tests="1" failures="0" errors="0" skipped="0" time="0.1">
    <testcase name="passes" classname="Pkg" />
  </testsuite>
</testsuites>
""",
            )
            os.makedirs(os.path.join(logs, "pkg"), exist_ok=True)
            os.symlink(real_xml, os.path.join(logs, "pkg", "test.xml"))
            # Second symlink pointing to the same real file via a symlinked directory.
            os.symlink(os.path.join(external, "pkg"), os.path.join(logs, "alias_pkg"))
            # Directory cycle back to root.
            os.symlink(logs, os.path.join(logs, "loop"))

            counts = merger.merge_junit_xml(logs, out)
            self.assertEqual(counts, (1, 1, 1))
            root = ET.parse(out).getroot()
            self.assertEqual(len(root.findall("testsuite")), 1)

    def test_missing_tests_attr_falls_back_to_testcase_count(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = os.path.join(tmp, "bazel-testlogs")
            out = os.path.join(tmp, "junit.xml")
            write_file(
                os.path.join(logs, "pkg/test.xml"),
                """<testsuite name="//pkg:test">
  <testcase name="a" />
  <testcase name="b" />
</testsuite>
""",
            )
            counts = merger.merge_junit_xml(logs, out)
            self.assertEqual(counts, (1, 1, 2))
            self.assertEqual(ET.parse(out).getroot().attrib["tests"], "2")

    def test_fails_when_input_dir_missing(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(merger.MergeError, "does not exist"):
                merger.merge_junit_xml(os.path.join(tmp, "missing"), os.path.join(tmp, "out.xml"))

    def test_fails_when_no_test_xml_found(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = os.path.join(tmp, "bazel-testlogs")
            os.makedirs(logs)
            with self.assertRaisesRegex(merger.MergeError, "No test.xml files found"):
                merger.merge_junit_xml(logs, os.path.join(tmp, "out.xml"))

    def test_fails_when_no_testsuites_element(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = os.path.join(tmp, "bazel-testlogs")
            write_file(os.path.join(logs, "a/test.xml"), "<testsuites></testsuites>")
            out = os.path.join(tmp, "out.xml")
            with self.assertRaisesRegex(merger.MergeError, "No <testsuite> elements found"):
                merger.merge_junit_xml(logs, out)
            self.assertFalse(os.path.exists(out))

    def test_fails_on_suite_failure_error_or_skipped_attrs(self):
        for attr in ("failures", "errors", "skipped"):
            with self.subTest(attr=attr):
                with tempfile.TemporaryDirectory() as tmp:
                    logs = os.path.join(tmp, "bazel-testlogs")
                    out = os.path.join(tmp, "out.xml")
                    write_file(
                        os.path.join(logs, "a/test.xml"),
                        f'<testsuite name="//a:t" tests="1" {attr}="1"><testcase name="x"/></testsuite>',
                    )
                    with self.assertRaisesRegex(merger.MergeError, f"{attr}=1"):
                        merger.merge_junit_xml(logs, out)
                    self.assertFalse(os.path.exists(out))

    def test_fails_on_testcase_failure_error_or_skipped_elements(self):
        for tag in ("failure", "error", "skipped"):
            with self.subTest(tag=tag):
                with tempfile.TemporaryDirectory() as tmp:
                    logs = os.path.join(tmp, "bazel-testlogs")
                    out = os.path.join(tmp, "out.xml")
                    write_file(
                        os.path.join(logs, "a/test.xml"),
                        f'<testsuite name="//a:t" tests="1" failures="0" errors="0" skipped="0">'
                        f'<testcase name="x"><{tag} message="boom"/></testcase></testsuite>',
                    )
                    with self.assertRaisesRegex(merger.MergeError, f"<{tag}>"):
                        merger.merge_junit_xml(logs, out)
                    self.assertFalse(os.path.exists(out))

    def test_fails_on_broken_symlink(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = os.path.join(tmp, "bazel-testlogs")
            os.makedirs(os.path.join(logs, "a"))
            os.symlink(os.path.join(tmp, "does-not-exist.xml"), os.path.join(logs, "a", "test.xml"))
            with self.assertRaisesRegex(merger.MergeError, "Failed to read"):
                merger.merge_junit_xml(logs, os.path.join(tmp, "out.xml"))

    def test_fails_on_unexpected_root_tag(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = os.path.join(tmp, "bazel-testlogs")
            write_file(os.path.join(logs, "a/test.xml"), "<report />")
            with self.assertRaisesRegex(merger.MergeError, "expected root element"):
                merger.merge_junit_xml(logs, os.path.join(tmp, "out.xml"))

    def test_fails_on_negative_or_non_finite_time(self):
        for raw_time in ("-1", "nan", "inf", "-inf"):
            with self.subTest(time=raw_time):
                with tempfile.TemporaryDirectory() as tmp:
                    logs = os.path.join(tmp, "bazel-testlogs")
                    out = os.path.join(tmp, "out.xml")
                    write_file(
                        os.path.join(logs, "a/test.xml"),
                        f'<testsuite name="//a:t" tests="1" time="{raw_time}">'
                        '<testcase name="x"/></testsuite>',
                    )
                    with self.assertRaisesRegex(merger.MergeError, "invalid time="):
                        merger.merge_junit_xml(logs, out)
                    self.assertFalse(os.path.exists(out))

    def test_fails_when_zero_tests_reported(self):
        for xml in (
            '<testsuite name="//a:t" tests="0"></testsuite>',
            '<testsuite name="//a:t"></testsuite>',
        ):
            with self.subTest(xml=xml):
                with tempfile.TemporaryDirectory() as tmp:
                    logs = os.path.join(tmp, "bazel-testlogs")
                    out = os.path.join(tmp, "out.xml")
                    write_file(os.path.join(logs, "a/test.xml"), xml)
                    with self.assertRaisesRegex(merger.MergeError, "No test cases found"):
                        merger.merge_junit_xml(logs, out)
                    self.assertFalse(os.path.exists(out))

    def test_intentional_ci_failure(self):
        self.fail("Intentional test failure to verify CI failure handling")


if __name__ == "__main__":
    unittest.main()
