#!/usr/bin/env python3
"""Tests for scripts/update_toolchain_versions.

Usage: ./scripts/update_toolchain_versions_test.py
"""

import base64
import datetime
import importlib.machinery
import importlib.util
import io
import os
import re
import sys
import unittest
from unittest import mock

SCRIPTS = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
_loader = importlib.machinery.SourceFileLoader(
    "update_toolchain_versions", os.path.join(SCRIPTS, "update_toolchain_versions"))
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
tool = importlib.util.module_from_spec(_spec)
_loader.exec_module(tool)

NOW = datetime.datetime(2026, 11, 27, tzinfo=datetime.timezone.utc)
INTEGRITY = "sha512-aARhQYk8ZvrQHAeSMRKOmvuJ74fiaR1p5NQO7iKJiClf1GghgbrlW1hBjDolO95lpQXsfF+UA+zlzDzTfc8lMQ=="


def days_ago(n):
    return NOW - datetime.timedelta(days=n)


MODULE = '''\
node = use_extension("@rules_nodejs//nodejs:extensions.bzl", "node")
node.toolchain(node_version = "24.13.0")

pnpm = use_extension("@aspect_rules_js//npm:extensions.bzl", "pnpm")
pnpm.pnpm(pnpm_version = "9.7.1")
use_repo(pnpm, "pnpm")
'''

PACKAGE_JSON = '''\
{
  "devDependencies": {"typescript": "5.5.4"},
  "packageManager": "pnpm@9.7.1"
}
'''

NODE_RELEASES = [
    ("24.13.0", days_ago(100)),
    ("24.20.0", days_ago(30)),
    ("24.22.3", days_ago(3)),        # Too new for a 7-day cooldown.
    ("25.0.0", days_ago(60)),        # Another major.
    ("24.21.0-rc.1", days_ago(20)),  # Pre-release.
]


def pnpm_doc(integrity=INTEGRITY):
    return {
        "time": {"created": "2016-01-01T00:00:00Z", "modified": NOW.isoformat(),
                 "9.7.1": days_ago(500).isoformat(), "9.15.9": days_ago(400).isoformat(),
                 "9.15.20": days_ago(100).isoformat(),  # Unpublished: not in "versions".
                 "9.15.30": days_ago(90).isoformat(),   # Deprecated.
                 "10.0.0": days_ago(300).isoformat(), "9.15.40": days_ago(5).isoformat()},
        "versions": {
            "9.7.1": {"dist": {"integrity": INTEGRITY}},
            "9.15.9": {"dist": {"integrity": integrity}},
            "9.15.30": {"dist": {"integrity": INTEGRITY}, "deprecated": "broken"},
            "10.0.0": {"dist": {"integrity": INTEGRITY}},
            "9.15.40": {"dist": {"integrity": INTEGRITY}},  # Too new for the cooldown.
        },
    }


class VersionTest(unittest.TestCase):

    def test_parse_version(self):
        self.assertEqual(tool.parse_version("v24.13.0"), (24, 13, 0))
        self.assertIsNone(tool.parse_version("25.0.0-rc.1"))
        self.assertIsNone(tool.parse_version("9.7"))

    def test_major_line(self):
        self.assertEqual(tool.major_line((24, 13, 0)), (24,))
        self.assertEqual(tool.major_line((0, 3, 0)), (0, 3))

    def test_newest_after_cooldown(self):
        self.assertEqual(tool.newest_in_line((24, 13, 0), NODE_RELEASES, NOW, 7)[0], (24, 20, 0))

    def test_no_cooldown(self):
        self.assertEqual(tool.newest_in_line((24, 13, 0), NODE_RELEASES, NOW, 0)[0], (24, 22, 3))

    def test_up_to_date(self):
        self.assertIsNone(tool.newest_in_line((24, 22, 3), NODE_RELEASES, NOW, 0))

    def test_zero_major_stays_in_minor(self):
        releases = [("0.3.5", days_ago(30)), ("0.4.0", days_ago(30))]
        self.assertEqual(tool.newest_in_line((0, 3, 0), releases, NOW, 7)[0], (0, 3, 5))


class EditTest(unittest.TestCase):

    def test_read_versions(self):
        self.assertEqual(tool.node_version(MODULE), "24.13.0")
        self.assertEqual(tool.pnpm_version(MODULE), "9.7.1")
        self.assertEqual(tool.package_manager_version(PACKAGE_JSON), "9.7.1")

    def test_apply_updates(self):
        updates = [
            {"name": "Node.js", "new": "24.22.3"},
            {"name": "pnpm", "new": "9.15.9", "integrity": INTEGRITY},
        ]
        module, package_json = tool.apply_updates(MODULE, PACKAGE_JSON, updates)
        self.assertIn('node.toolchain(node_version = "24.22.3")', module)
        self.assertIn('pnpm.pnpm(\n    pnpm_version = "9.15.9",\n'
                      '    pnpm_version_integrity = "%s",\n)' % INTEGRITY, module)
        self.assertEqual(package_json.replace("9.15.9", "9.7.1"), PACKAGE_JSON)

    def test_pnpm_keeps_other_attributes(self):
        module = MODULE.replace('pnpm.pnpm(pnpm_version = "9.7.1")',
                                'pnpm.pnpm(\n    name = "pnpm",\n    pnpm_version = "9.7.1",\n'
                                '    pnpm_version_integrity = "sha512-old==",\n)')
        module = tool.set_pnpm_version(module, "9.15.9", INTEGRITY)
        self.assertIn('pnpm.pnpm(\n    name = "pnpm",\n    pnpm_version = "9.15.9",\n'
                      '    pnpm_version_integrity = "%s",\n)' % INTEGRITY, module)

    def test_pnpm_adds_integrity_to_other_attributes(self):
        module = MODULE.replace('pnpm.pnpm(pnpm_version = "9.7.1")',
                                'pnpm.pnpm(name = "pnpm", pnpm_version = "9.7.1")')
        module = tool.set_pnpm_version(module, "9.15.9", INTEGRITY)
        self.assertIn('pnpm.pnpm(\n    name = "pnpm",\n    pnpm_version = "9.15.9",\n'
                      '    pnpm_version_integrity = "%s",\n)' % INTEGRITY, module)

    def test_rejects_invalid_integrity(self):
        # The last two are valid base64, but not a SHA-512 digest (too short / long).
        for integrity in ('sha512-abc"; evil()', "sha1-abc=", "", "sha512-abc==\n",
                          "sha512-YWJj", INTEGRITY[:-2] + "AAAA=="):
            with self.assertRaises(ValueError, msg=integrity):
                tool.set_pnpm_version(MODULE, "9.15.9", integrity)


MODULE_FROM = MODULE.replace('pnpm.pnpm(pnpm_version = "9.7.1")',
                             'pnpm.pnpm(pnpm_version_from = "//:package.json")')
PACKAGE_JSON_HASH = PACKAGE_JSON.replace('"pnpm@9.7.1"', '"pnpm@9.7.1+sha512.abcdef"')


class PnpmVersionFromTest(unittest.TestCase):

    def test_layout(self):
        self.assertNotEqual(MODULE_FROM, MODULE)
        self.assertTrue(tool.uses_pnpm_version_from(MODULE_FROM))
        self.assertFalse(tool.uses_pnpm_version_from(MODULE))
        # A mention outside the pnpm.pnpm(...) call doesn't count.
        self.assertFalse(tool.uses_pnpm_version_from("# pnpm_version_from = later\n" + MODULE))

    def test_current_version(self):
        self.assertEqual(tool.current_pnpm_version(MODULE_FROM, PACKAGE_JSON_HASH), "9.7.1")
        self.assertEqual(tool.current_pnpm_version(MODULE, PACKAGE_JSON_HASH), "9.7.1")
        self.assertIsNone(tool.current_pnpm_version(MODULE_FROM, "{}"))

    def test_corepack_hash(self):
        digest = base64.b64decode(INTEGRITY[len("sha512-"):])
        self.assertEqual(tool.corepack_hash(INTEGRITY), "sha512." + digest.hex())
        # aspect_rules_js converts the hex back to the npm integrity.
        hex_part = tool.corepack_hash(INTEGRITY)[len("sha512."):]
        self.assertEqual("sha512-" + base64.b64encode(bytes.fromhex(hex_part)).decode(), INTEGRITY)
        with self.assertRaises(ValueError):
            tool.corepack_hash("sha1-abc=")

    def test_plan_updates(self):
        updates, errors = tool.plan_updates(MODULE_FROM, NOW, fetch_node_releases=lambda: [],
                                            fetch_pnpm=lambda: pnpm_doc(),
                                            package_json=PACKAGE_JSON_HASH)
        self.assertEqual(errors, [])
        self.assertEqual([(u["name"], u["current"], u["new"]) for u in updates],
                         [("pnpm", "9.7.1", "9.15.9")])

    def test_missing_version_is_an_error(self):
        _, errors = tool.plan_updates(MODULE_FROM, NOW, fetch_node_releases=lambda: [],
                                      fetch_pnpm=lambda: pnpm_doc(), package_json="{}")
        self.assertIn("no pnpm version", errors[0])

    def test_apply_updates_only_changes_package_manager(self):
        updates = [{"name": "pnpm", "new": "9.15.9", "integrity": INTEGRITY}]
        module, package_json = tool.apply_updates(MODULE_FROM, PACKAGE_JSON_HASH, updates)
        self.assertEqual(module, MODULE_FROM)
        self.assertIn('"packageManager": "pnpm@9.15.9+%s"' % tool.corepack_hash(INTEGRITY),
                      package_json)
        self.assertEqual(tool.package_manager_version(package_json), "9.15.9")


class PlanUpdatesTest(unittest.TestCase):

    def plan(self, **kwargs):
        return tool.plan_updates(MODULE, NOW, **kwargs)

    def test_updates(self):
        updates, errors = self.plan(fetch_node_releases=lambda: NODE_RELEASES,
                                    fetch_pnpm=lambda: pnpm_doc())
        self.assertEqual(errors, [])
        # 9.15.20 (unpublished) and 9.15.30 (deprecated) are skipped.
        self.assertEqual([(u["name"], u["current"], u["new"]) for u in updates],
                         [("Node.js", "24.13.0", "24.20.0"), ("pnpm", "9.7.1", "9.15.9")])
        self.assertEqual(updates[1]["integrity"], INTEGRITY)

    def test_invalid_integrity_is_an_error(self):
        updates, errors = self.plan(fetch_node_releases=lambda: [],
                                    fetch_pnpm=lambda: pnpm_doc('sha512-x"); evil()'))
        self.assertEqual(updates, [])
        self.assertIn("unexpected integrity", errors[0])

    def test_wrong_length_integrity_is_an_error(self):
        updates, errors = self.plan(fetch_node_releases=lambda: [],
                                    fetch_pnpm=lambda: pnpm_doc("sha512-YWJj"))
        self.assertEqual(updates, [])
        self.assertIn("unexpected integrity", errors[0])

    def test_network_errors_are_errors(self):
        def fail():
            raise TimeoutError("read timed out")
        updates, errors = self.plan(fetch_node_releases=fail, fetch_pnpm=lambda: pnpm_doc())
        self.assertEqual([u["name"] for u in updates], ["pnpm"])
        self.assertIn("can't get the Node.js releases", errors[0])

    def test_unexpected_data_is_an_error(self):
        _, errors = self.plan(fetch_node_releases=lambda: [{"no": "version"}],
                              fetch_pnpm=lambda: {"time": {}})
        self.assertEqual(len(errors), 2)


BAZEL_RELEASES = [("9.3.3", days_ago(15)), ("9.4.0", days_ago(10)), ("9.5.0", days_ago(3)),
                  ("10.0.0", days_ago(20)), ("8.9.0", days_ago(15))]
CLOUDBUILD = """steps:
  # gcr.io/bazel-public/bazel runs as ubuntu (uid 1000, gid 0), not root.
  - name: gcr.io/bazel-public/bazel:9.3.3
  - name: gcr.io/bazel-public/bazel:9.3.3
"""


class BazelTest(unittest.TestCase):

    def plan(self, version="9.3.3", releases=BAZEL_RELEASES, images=None):
        errors = []
        update = tool.plan_bazel_update(
            version, NOW, lambda: releases,
            (lambda v: True) if images is None else (lambda v: v in images), errors)
        return update, errors

    def test_newest_in_major_after_cooldown(self):
        # 9.5.0 is too new (7-day cooldown), 10.0.0 is another major.
        update, errors = self.plan()
        self.assertEqual(errors, [])
        self.assertEqual((update["current"], update["new"]), ("9.3.3", "9.4.0"))

    def test_skips_versions_without_an_image(self):
        update, _ = self.plan(images={"9.3.3"})
        self.assertIsNone(update)
        update, _ = self.plan(releases=BAZEL_RELEASES + [("9.3.4", days_ago(12))],
                              images={"9.3.4"})
        self.assertEqual(update["new"], "9.3.4")

    def test_up_to_date(self):
        update, errors = self.plan(version="9.4.0")
        self.assertIsNone(update)
        self.assertEqual(errors, [])

    def test_errors(self):
        _, errors = self.plan(version="")
        self.assertIn("can't read the Bazel version", errors[0])

        def fail():
            raise TimeoutError("read timed out")
        errors = []
        self.assertIsNone(tool.plan_bazel_update("9.3.3", NOW, fail, lambda v: True, errors))
        self.assertIn("can't get the Bazel releases", errors[0])

    def test_plan_updates_includes_bazel_only_when_given(self):
        kwargs = dict(fetch_node_releases=lambda: [], fetch_pnpm=lambda: pnpm_doc(),
                      fetch_bazel_releases=lambda: BAZEL_RELEASES,
                      bazel_image_exists=lambda v: True)
        updates, _ = tool.plan_updates(MODULE, NOW, **kwargs)
        self.assertNotIn("Bazel", [u["name"] for u in updates])
        updates, errors = tool.plan_updates(MODULE, NOW, bazel_version="9.3.3", **kwargs)
        self.assertEqual(errors, [])
        self.assertEqual(updates[0]["name"], "Bazel")

    def test_apply(self):
        files = {".bazelversion": "9.3.3\n", "cloudbuild-test.yaml": CLOUDBUILD}
        changed = tool.apply_bazel_update(files, [{"name": "Bazel", "new": "9.4.0"}])
        self.assertEqual(changed[".bazelversion"], "9.4.0\n")
        self.assertEqual(changed["cloudbuild-test.yaml"].count("bazel-public/bazel:9.4.0"), 2)
        self.assertNotIn(":9.3.3", changed["cloudbuild-test.yaml"])
        # The comment without a tag stays.
        self.assertIn("# gcr.io/bazel-public/bazel runs as ubuntu", changed["cloudbuild-test.yaml"])
        self.assertEqual(tool.apply_bazel_update(files, [{"name": "Node.js", "new": "1"}]), {})

    def test_image_files_exist_and_match_bazelversion(self):
        # Keeps BAZEL_IMAGE_FILES in sync with the repo.
        root = os.path.dirname(SCRIPTS)
        version = open(os.path.join(root, ".bazelversion")).read().strip()
        for path in tool.BAZEL_IMAGE_FILES:
            text = open(os.path.join(root, path)).read()
            tags = {m.group(2) for m in tool.BAZEL_IMAGE_TAG.finditer(text)}
            self.assertEqual(tags, {version}, path)


class BazelFileListsTest(unittest.TestCase):
    """Keeps the lists of files with the Cloud Build image tag in sync: in the
    script, in the repo, and in the Toolchain updates workflow (FILES, which
    the patch may change, and BAZEL_IMAGE_FILES, whose content is checked)."""

    ROOT = os.path.dirname(SCRIPTS)
    WORKFLOW = os.path.join(ROOT, ".github", "workflows", "toolchain-updates.yaml")

    def workflow_list(self, name):
        text = tool.read(self.WORKFLOW)
        # A folded scalar: the lines indented more than the key.
        match = re.search(r"^( *)%s: >-\n((?:\1 {2,}\S.*\n)+)" % name, text, re.M)
        self.assertIsNotNone(match, name)
        return set(match.group(2).split())

    def test_every_file_with_the_image_is_listed(self):
        # The reverse direction of test_image_files_exist_and_match_bazelversion:
        # a new Cloud Build config with the image must be added to the lists.
        using = set()
        for directory, dirs, names in os.walk(self.ROOT):
            # Prune in place so os.walk doesn't descend into these at all.
            dirs[:] = [d for d in dirs
                       if d not in (".git", "node_modules") and not d.startswith("bazel-")]
            for name in names:
                if name.endswith((".yaml", ".yml", ".py")):
                    path = os.path.join(directory, name)
                    try:
                        text = tool.read(path)
                    except (OSError, UnicodeDecodeError):
                        continue
                    # This test uses the image in its own test data.
                    if tool.BAZEL_IMAGE_TAG.search(text) and \
                            os.path.abspath(path) != os.path.abspath(__file__):
                        using.add(os.path.relpath(path, self.ROOT))
        self.assertEqual(using, set(tool.BAZEL_IMAGE_FILES))

    def test_workflow_lists_match(self):
        self.assertEqual(self.workflow_list("BAZEL_IMAGE_FILES"), set(tool.BAZEL_IMAGE_FILES))
        files = self.workflow_list("FILES")
        self.assertTrue(set(tool.BAZEL_IMAGE_FILES) <= files)
        self.assertIn(tool.BAZEL_VERSION_FILE, files)


class MainTest(unittest.TestCase):

    def test_fails_without_changing_files_when_a_lookup_fails(self):
        written = []
        with mock.patch.object(tool, "read", side_effect=[MODULE, PACKAGE_JSON]), \
                mock.patch.object(tool, "read_bazel_files", return_value={".bazelversion": "9.3.3\n"}), \
                mock.patch.object(tool, "write", side_effect=lambda *a: written.append(a)), \
                mock.patch.object(tool, "plan_updates",
                                  return_value=([{"name": "pnpm"}], ["can't get it"])), \
                mock.patch("sys.argv", ["update_toolchain_versions", "--summary", "s.md"]), \
                mock.patch("sys.stderr", new_callable=io.StringIO):
            with self.assertRaises(SystemExit) as exit:
                tool.main()
        self.assertNotEqual(exit.exception.code, 0)
        self.assertEqual(written, [])


class SummaryTest(unittest.TestCase):

    def test_summary(self):
        self.assertIn("up to date", tool.update_summary([]))
        summary = tool.update_summary([{"name": "Node.js", "current": "24.13.0",
                                        "new": "24.22.3", "released": days_ago(10)}])
        self.assertIn("| Node.js | `24.13.0` | `24.22.3` | 2026-11-17 |", summary)
        self.assertIn("MODULE.bazel.lock", summary)


if __name__ == "__main__":
    unittest.main()
