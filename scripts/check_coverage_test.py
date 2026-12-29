#!/usr/bin/env python3
"""Tests for scripts/check_coverage.

Usage: ./scripts/check_coverage_test.py
"""

import contextlib
import importlib.machinery
import importlib.util
import io
import os
import sys
import tempfile
import unittest

SCRIPTS = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
_loader = importlib.machinery.SourceFileLoader(
    "check_coverage", os.path.join(SCRIPTS, "check_coverage")
)
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
checker = importlib.util.module_from_spec(_spec)
_loader.exec_module(checker)


def write_lcov(directory, content, name="coverage.dat"):
    path = os.path.join(directory, name)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(content)
    return path


class CheckCoverageTest(unittest.TestCase):

    def test_parses_multiple_packages_and_formats_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = write_lcov(
                tmp,
                """TN:
SF:cli/index.ts
FN:1,main
FN:10,unused
FNDA:2,main
FNDA:0,unused
FNF:2
FNH:1
DA:1,2
DA:2,2,deadbeef
DA:10,0
DA:11,0
LF:4
LH:2
end_of_record
TN:
SF:bazel-out/k8-fastbuild/bin/core/version.ts
FN:1,getVersion
FNDA:5,getVersion
FNF:1
FNH:1
DA:1,5
DA:2,5
LF:2
LH:2
end_of_record
TN:
SF:sqlx/lexer.ts
FN:1,lex
FNDA:3,lex
FNF:1
FNH:1
DA:1,3
DA:2,3
DA:3,3
DA:4,3
LF:4
LH:4
end_of_record
""",
            )
            files, violations = checker.evaluate_coverage(path, min_line_coverage=80.0)
            self.assertEqual(violations, [])
            self.assertEqual([f.path for f in files], ["cli/index.ts", "core/version.ts", "sqlx/lexer.ts"])
            self.assertEqual(checker.summarize_totals(files), (8, 10, 3, 4))

            summary = checker.format_summary(files, path, lowest_count=5)
            self.assertIn("cli", summary)
            self.assertIn("core", summary)
            self.assertIn("sqlx", summary)
            self.assertIn("TOTAL", summary)
            self.assertIn("8 / 10 (80.00%)", summary)
            self.assertIn("3 / 4 (75.00%)", summary)
            self.assertIn("Lowest-covered files", summary)
            self.assertIn("50.00% (   2 /    4)  cli/index.ts", summary)
            self.assertNotIn("sqlx/lexer.ts", summary.split("Lowest-covered files")[1])

    def test_merges_duplicate_sf_records(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = write_lcov(
                tmp,
                """SF:core/a.ts
FN:1,foo
FN:5,bar
FNDA:1,foo
FNDA:0,bar
DA:1,1
DA:5,0
end_of_record
SF:./core/a.ts
FN:1,foo
FN:5,bar
FNDA:0,foo
FNDA:2,bar
DA:1,0
DA:5,2
end_of_record
""",
            )
            files = checker.parse_lcov(path)
            self.assertEqual(len(files), 1)
            self.assertEqual(files[0].path, "core/a.ts")
            self.assertEqual(files[0].lines_hit, 2)
            self.assertEqual(files[0].lines_found, 2)
            self.assertEqual(files[0].functions_hit, 2)
            self.assertEqual(files[0].functions_found, 2)

    def test_supports_summary_only_records_without_da(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = write_lcov(
                tmp,
                """SF:common/util.ts
FNF:4
FNH:3
LF:10
LH:9
end_of_record
""",
            )
            files = checker.parse_lcov(path)
            self.assertEqual(len(files), 1)
            self.assertEqual(checker.summarize_totals(files), (9, 10, 3, 4))

    def test_exact_threshold_boundaries_without_float_drift(self):
        # 29/100 in IEEE-754 float: 29 / 100 * 100 == 28.999999999999996.
        self.assertTrue(checker.meets_threshold(29, 100, 29.0))
        self.assertTrue(checker.meets_threshold(4, 5, 80.0))
        self.assertFalse(checker.meets_threshold(7999, 10000, 80.0))

    def test_fails_below_line_and_function_thresholds(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = write_lcov(
                tmp,
                """SF:cli/cmd.ts
FN:1,a
FN:2,b
FNDA:1,a
FNDA:0,b
DA:1,1
DA:2,1
DA:3,1
DA:4,0
end_of_record
""",
            )
            _, violations = checker.evaluate_coverage(
                path, min_line_coverage=80.0, min_function_coverage=60.0
            )
            self.assertEqual(len(violations), 2)
            self.assertRegex(violations[0], r"Line coverage 75\.00% .* below minimum threshold 80\.00%")
            self.assertRegex(
                violations[1], r"Function coverage 50\.00% .* below minimum threshold 60\.00%"
            )

    def test_fails_when_file_missing_or_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(checker.CoverageError, "not found"):
                checker.evaluate_coverage(os.path.join(tmp, "missing.dat"))

            empty = write_lcov(tmp, "\n\n")
            with self.assertRaisesRegex(checker.CoverageError, "No file coverage records"):
                checker.evaluate_coverage(empty)

            zero_lines = write_lcov(tmp, "SF:cli/empty.ts\nLF:0\nLH:0\nend_of_record\n")
            with self.assertRaisesRegex(checker.CoverageError, "0 instrumented lines"):
                checker.evaluate_coverage(zero_lines)

    def test_fails_on_malformed_or_truncated_lcov(self):
        cases = [
            ("SF:cli/a.ts\nDA:1,1\n", "truncated report"),
            ("end_of_record\n", "unexpected end_of_record"),
            ("SF:cli/a.ts\nSF:cli/b.ts\nend_of_record\n", "missing end_of_record"),
            ("SF:cli/a.ts\nDA:0,1\nend_of_record\n", "must be >= 1"),
            ("SF:cli/a.ts\nDA:1,-2\nend_of_record\n", "negative DA hits"),
            ("SF:cli/a.ts\nLF:5\nLH:6\nend_of_record\n", "LH=6 > LF=5"),
            ("SF:cli/a.ts\nFNF:2\nFNH:3\nend_of_record\n", "FNH=3 > FNF=2"),
            ("DA:1,1\nend_of_record\n", "before SF:"),
        ]
        for content, pattern in cases:
            with self.subTest(pattern=pattern):
                with tempfile.TemporaryDirectory() as tmp:
                    path = write_lcov(tmp, content)
                    with self.assertRaisesRegex(checker.CoverageError, pattern):
                        checker.evaluate_coverage(path)

    def test_fails_on_invalid_thresholds(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = write_lcov(tmp, "SF:cli/a.ts\nDA:1,1\nend_of_record\n")
            for bad in (-1.0, 100.1, float("nan"), float("inf")):
                with self.subTest(bad=bad):
                    with self.assertRaisesRegex(checker.CoverageError, "Invalid --min-line-coverage"):
                        checker.evaluate_coverage(path, min_line_coverage=bad)

    def test_cli_main_pass_and_fail(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = write_lcov(
                tmp,
                """SF:core/a.ts
DA:1,1
DA:2,1
DA:3,1
DA:4,1
DA:5,0
end_of_record
""",
            )
            stdout = io.StringIO()
            stderr = io.StringIO()
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                checker.main(["--min-line-coverage=80", path])
            self.assertIn("PASS: Line coverage 80.00% meets minimum threshold 80.00%.", stdout.getvalue())
            self.assertEqual(stderr.getvalue(), "")

            stdout = io.StringIO()
            stderr = io.StringIO()
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                with self.assertRaises(SystemExit) as ctx:
                    checker.main(["--min-line-coverage=85", path])
            self.assertEqual(ctx.exception.code, 1)
            # Summary table must still be printed on failure so CI logs show the breakdown.
            self.assertIn("TOTAL", stdout.getvalue())
            self.assertIn("ERROR: Line coverage 80.00%", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
