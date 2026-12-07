#!/usr/bin/env python3
"""Tests for scripts/report_major_updates.

Usage: ./scripts/report_major_updates_test.py
"""

import datetime
import importlib.machinery
import importlib.util
import os
import sys
import unittest

SCRIPTS = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
_loader = importlib.machinery.SourceFileLoader(
    "report_major_updates", os.path.join(SCRIPTS, "report_major_updates"))
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
tool = importlib.util.module_from_spec(_spec)
_loader.exec_module(tool)

NOW = datetime.datetime(2026, 12, 1, tzinfo=datetime.timezone.utc)

MODULE = '''\
bazel_dep(name = "aspect_rules_js", version = "2.0.1")
bazel_dep(name = "protobuf", version = "27.3", repo_name = "com_google_protobuf")
bazel_dep(name = "platforms", version = "0.0.10")
node = use_extension("@rules_nodejs//nodejs:extensions.bzl", "node")
node.toolchain(node_version = "24.13.0")
pnpm = use_extension("@aspect_rules_js//npm:extensions.bzl", "pnpm")
pnpm.pnpm(pnpm_version = "9.7.1")
'''

PACKAGE_JSON = '''{
  "packageManager": "pnpm@9.7.1",
  "dependencies": {"yargs": "^16.2.0", "chokidar": "^4.0.3", "local": "file:../x"},
  "devDependencies": {"@types/node": "^16.16.0", "typescript": "5.5.4"}
}'''

EOL = {
    "bazel": {"9": {"cycle": "9", "latest": "9.3.3", "eol": "2028-12-31"},
              "7": {"cycle": "7", "latest": "7.7.3", "eol": "2026-12-31"}},
    "nodejs": {"26": {"cycle": "26", "latest": "26.13.1", "lts": "2026-10-28", "eol": "2029-04-30"},
               "25": {"cycle": "25", "latest": "25.9.0", "lts": False, "eol": "2026-06-01"},
               "24": {"cycle": "24", "latest": "24.22.3", "lts": "2025-10-28", "eol": "2028-04-30"}},
    "pnpm": {"12": {"cycle": "12", "latest": "12.24.0", "eol": False},
             "9": {"cycle": "9", "latest": "9.15.9", "eol": "2026-04-30"}},
}
BCR = {"aspect_rules_js": ["2.0.1", "2.10.0", "3.6.1", "4.0.0-rc1"],
       "protobuf": ["27.3", "36.1.bcr.1", "37.0-rc3"],
       "platforms": ["0.0.10", "0.0.11"]}
NPM = {"yargs": "18.2.0", "chokidar": "4.0.5", "typescript": "7.0.2"}


def sources(fail=()):
    def wrap(table):
        def get(name):
            if name in fail:
                raise TimeoutError("read timed out")
            return table[name]
        return get
    return tool.Sources(eol=wrap(EOL), bcr=wrap(BCR), npm=wrap(NPM))


class ParseTest(unittest.TestCase):

    def test_parse_loose_version(self):
        self.assertEqual(tool.parse_loose_version("27.3"), (27, 3))
        self.assertEqual(tool.parse_loose_version("36.1.bcr.1"), (36, 1))
        self.assertIsNone(tool.parse_loose_version("37.0-rc3"))

    def test_spec_version(self):
        self.assertEqual(tool.spec_version("^16.2.0"), (16, 2, 0))
        self.assertEqual(tool.spec_version("~8.3"), (8, 3, 0))
        self.assertIsNone(tool.spec_version("file:../x"))


VERSIONS = {"Bazel": (7, 3, 2), "Node.js": (24, 13, 0), "pnpm": (9, 7, 1)}


class ToolchainTest(unittest.TestCase):

    def rows(self, versions=VERSIONS, today="2026-12-01", **kwargs):
        errors = []
        return tool.toolchain_majors(versions, sources(**kwargs), errors, today), errors

    def test_rows(self):
        rows, errors = self.rows()
        self.assertEqual(errors, [])
        self.assertEqual(rows, [
            ("Bazel", "7.3.2", "7.7.3", "9.3.3",
             "end of life 2026-12-31; updated automatically within the major"),
            # The newest LTS line, not 25 (no LTS).
            ("Node.js (LTS)", "24.13.0", "24.22.3", "26.13.1",
             "end of life 2028-04-30; updated automatically within the major"),
            ("pnpm", "9.7.1", "9.15.9", "12.24.0",
             "end of life 2026-04-30; updated automatically within the major"),
        ])

    def test_future_lts_date_is_not_lts_yet(self):
        # In June 26.x is released but its LTS starts in October: Node.js 24
        # is on the newest LTS line, and its newer patch is proposed by the
        # Toolchain updates workflow, so there's no row.
        rows, _ = self.rows(today="2026-06-01")
        self.assertNotIn("Node.js (LTS)", [r[0] for r in rows])

    def test_auto_updated_patch_only_is_not_reported(self):
        versions = dict(VERSIONS, pnpm=(12, 19, 0))
        rows, _ = self.rows(versions=versions)
        self.assertNotIn("pnpm", [r[0] for r in rows])

    def test_bazel_patch_only_is_not_reported(self):
        # Bazel is updated within its major by the Toolchain updates workflow.
        rows, _ = self.rows(versions=dict(VERSIONS, Bazel=(9, 1, 0)))
        self.assertNotIn("Bazel", [r[0] for r in rows])

    def test_lookup_error_is_reported(self):
        rows, errors = self.rows(fail=("nodejs",))
        self.assertEqual([r[0] for r in rows], ["Bazel", "pnpm"])
        self.assertIn("Node.js end-of-life data", errors[0])


class VersionsTest(unittest.TestCase):

    def test_versions(self):
        errors = []
        versions = tool.toolchain_versions(MODULE, PACKAGE_JSON, "7.3.2", errors)
        self.assertEqual(versions, VERSIONS)
        self.assertEqual(errors, [])

    def test_unreadable_versions_are_reported(self):
        errors = []
        module = MODULE.replace('node_version = "24.13.0"', 'node_version = NODE')
        versions = tool.toolchain_versions(module, PACKAGE_JSON, None, errors)
        self.assertIsNone(versions["Bazel"])
        self.assertIsNone(versions["Node.js"])
        self.assertEqual(len(errors), 2)
        self.assertIn(".bazelversion", errors[0])
        self.assertIn("node_version", errors[1])

    def test_pnpm_version_from_with_hash(self):
        module = MODULE.replace('pnpm_version = "9.7.1"', 'pnpm_version_from = "//:package.json"')
        package_json = '{"packageManager": "pnpm@12.19.0+sha512.abc"}'
        versions = tool.toolchain_versions(module, package_json, "7.3.2", [])
        self.assertEqual(versions["pnpm"], (12, 19, 0))

    def test_pnpm_version_from_in_a_comment_is_ignored(self):
        module = "# Could use pnpm_version_from one day.\n" + MODULE
        versions = tool.toolchain_versions(module, '{"packageManager": "pnpm@12.19.0"}',
                                           "7.3.2", [])
        self.assertEqual(versions["pnpm"], (9, 7, 1))

    def test_bcr_versions_skip_yanked(self):
        old = tool.toolchain.fetch_json
        tool.toolchain.fetch_json = lambda url: {
            "versions": ["27.3", "36.0", "36.1"], "yanked_versions": {"36.0": "broken"}}
        try:
            self.assertEqual(tool.bcr_versions("protobuf"), ["27.3", "36.1"])
        finally:
            tool.toolchain.fetch_json = old

    def test_pnpm_version_from_package_json(self):
        module = MODULE.replace('pnpm_version = "9.7.1"', 'pnpm_version_from = "//:package.json"')
        package_json = '{"packageManager": "pnpm@12.19.0"}'
        errors = []
        versions = tool.toolchain_versions(module, package_json, "7.3.2", errors)
        self.assertEqual(versions["pnpm"], (12, 19, 0))
        self.assertEqual(errors, [])


class ModulesAndNpmTest(unittest.TestCase):

    def test_bazel_modules(self):
        errors = []
        rows = tool.bazel_module_majors(MODULE, sources(), errors)
        self.assertEqual(rows, [("aspect_rules_js", "2.0.1", "3.6.1"), ("protobuf", "27.3", "36.1")])
        self.assertEqual(errors, [])

    def test_bazel_module_error(self):
        errors = []
        rows = tool.bazel_module_majors(MODULE, sources(fail=("protobuf",)), errors)
        self.assertEqual([r[0] for r in rows], ["aspect_rules_js"])
        self.assertEqual(len(errors), 1)

    def test_npm(self):
        errors = []
        rows = tool.npm_majors(PACKAGE_JSON, 24, sources(), errors)
        self.assertEqual(rows, [
            ("@types/node", "^16.16.0", "24.x (the Node.js toolchain major)"),
            ("typescript", "5.5.4", "7.0.2"),
            ("yargs", "^16.2.0", "18.2.0"),
        ])
        self.assertEqual(errors, [])

    def test_types_node_is_not_fetched(self):
        # NPM has no @types/node entry: fetching it would raise KeyError.
        rows = tool.npm_majors('{"devDependencies": {"@types/node": "^24.0.0"}}', 24, sources(), [])
        self.assertEqual(rows, [])

    def test_npm_error(self):
        errors = []
        rows = tool.npm_majors(PACKAGE_JSON, 24, sources(fail=("yargs",)), errors)
        self.assertNotIn("yargs", [r[0] for r in rows])
        self.assertIn("npm package yargs", errors[0])


class ReportTest(unittest.TestCase):

    def test_report(self):
        text = tool.report(MODULE, PACKAGE_JSON, "7.3.2", sources(), NOW)
        self.assertIn("| Bazel | `7.3.2` | `7.7.3` | `9.3.3` | end of life 2026-12-31; "
                      "updated automatically within the major |", text)
        self.assertIn("| `protobuf` | `27.3` | `36.1` |", text)
        self.assertIn("| `yargs` | `^16.2.0` | `18.2.0` |", text)
        self.assertNotIn("Couldn't check", text)
        self.assertTrue(text.rstrip().endswith(tool.MARKER))

    def test_report_lists_errors(self):
        text = tool.report(MODULE, PACKAGE_JSON, "7.3.2", sources(fail=("yargs", "bazel")), NOW)
        self.assertIn("Couldn't check 2 item(s)", text)

    def test_report_lists_unreadable_versions(self):
        text = tool.report(MODULE, PACKAGE_JSON, None, sources(), NOW)
        self.assertIn("Couldn't check 1 item(s)", text)
        self.assertIn("Bazel version in use", text)

    def test_nothing_to_report(self):
        self.assertIn("newest major", tool.render([], [], [], [], NOW))


if __name__ == "__main__":
    unittest.main()
