#!/usr/bin/env python3
"""Tests for scripts/update_vulnerable_deps.

Usage: ./scripts/update_vulnerable_deps_test.py
"""

import importlib.machinery
import importlib.util
import io
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

SCRIPTS = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
_loader = importlib.machinery.SourceFileLoader(
    "update_vulnerable_deps", os.path.join(SCRIPTS, "update_vulnerable_deps"))
_spec = importlib.util.spec_from_loader(_loader.name, _loader)
tool = importlib.util.module_from_spec(_spec)
_loader.exec_module(tool)

WORKSPACE_YAML = """\
packages:
  - "."

overrides:
  fast-uri: "^3.1.7"
  lodash: "~4.17.20"
  semver: ">=7.5.0"
  brace-expansion: "5.0.12"
  compound: ">=1.0.0 <2.0.0"
  ref-pkg: "$other"
  single-quoted: '^1.0.0' # keep comment
"""

PACKAGE_JSON = '{"name": "root", "packageManager": "pnpm@12.19.0"}\n'


def make_lockfile(packages):
    lines = ["---", "lockfileVersion: '9.0'", "", "packages:", ""]
    for name, versions in sorted(packages.items()):
        for version in sorted(versions):
            lines.append("  %s@%s:" % (name, version))
            lines.append("    resolution: {integrity: sha512-test==}")
            lines.append("")
    return "\n".join(lines) + "\n"


def ok_result():
    return subprocess.CompletedProcess(args=[], returncode=0, stdout="", stderr="")


class ParseLockfileTests(unittest.TestCase):
    def test_multi_document_lockfile_ignores_earlier_documents(self):
        lines = [
            "---\n",
            "lockfileVersion: '9.0'\n",
            "packages:\n",
            "  '@pnpm/exe.linux-x64@12.19.0':\n",
            "    resolution: {integrity: sha512-pm==}\n",
            "  pnpm@12.19.0:\n",
            "    resolution: {integrity: sha512-pm==}\n",
            "--- # project lockfile\n",
            "lockfileVersion: '9.0'\n",
            "packages:\n",
            "  lodash@4.17.21:\n",
            "    resolution: {integrity: sha512-a==}\n",
            "  semver@7.5.2:\n",
            "    resolution: {integrity: sha512-b==}\n",
            "  semver@7.6.0:\n",
            "    resolution: {integrity: sha512-c==}\n",
            "snapshots:\n",
            "  ignored-in-snapshots@1.0.0: {}\n",
        ]
        self.assertEqual(
            tool.parse_lockfile(lines),
            {"lodash": {"4.17.21"}, "semver": {"7.5.2", "7.6.0"}},
        )

    def test_quoted_keys_peer_suffixes_and_prereleases(self):
        lines = [
            "packages:\n",
            "  '@scope/single@1.2.3':\n",
            "    resolution: {integrity: sha512-a==}\n",
            "  \"@scope/double@2.0.0-rc.1\":\n",
            "    resolution: {integrity: sha512-b==}\n",
            "  'plain-quoted@3.4.5+build.1':\n",
            "    resolution: {integrity: sha512-c==}\n",
            "  '@rollup/plugin-commonjs@28.0.9(rollup@3.30.0)':\n",
            "    resolution: {integrity: sha512-d==}\n",
        ]
        self.assertEqual(
            tool.parse_lockfile(lines),
            {
                "@scope/single": {"1.2.3"},
                "@scope/double": {"2.0.0-rc.1"},
                "plain-quoted": {"3.4.5+build.1"},
                "@rollup/plugin-commonjs": {"28.0.9"},
            },
        )

    def test_skips_non_registry_and_invalid_entries(self):
        lines = [
            "packages:\n",
            "  valid-pkg@1.0.0:\n",
            "    resolution: {integrity: sha512-a==}\n",
            "  local-file@file:packages/local:\n",
            "    resolution: {directory: packages/local}\n",
            "  linked-pkg@link:../other:\n",
            "    resolution: {directory: ../other}\n",
            "  ws-pkg@workspace:*:\n",
            "    resolution: {directory: packages/ws}\n",
            "  git-pkg@git+https://github.com/org/repo.git#deadbeef:\n",
            "    resolution: {commit: deadbeef}\n",
            "  url-pkg@https://example.com/pkg-1.0.0.tgz:\n",
            "    resolution: {tarball: https://example.com/pkg-1.0.0.tgz}\n",
            "  InvalidUpper@1.0.0:\n",
            "    resolution: {integrity: sha512-b==}\n",
            "  bad-version@latest:\n",
            "    resolution: {integrity: sha512-c==}\n",
        ]
        self.assertEqual(tool.parse_lockfile(lines), {"valid-pkg": {"1.0.0"}})


class ReadOverridesTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="read-overrides-test-")
        self.old_cwd = os.getcwd()
        os.chdir(self.tmp)

    def tearDown(self):
        os.chdir(self.old_cwd)
        shutil.rmtree(self.tmp)

    def write_workspace(self, content):
        with open(tool.PNPM_WORKSPACE, "w") as f:
            f.write(content)

    def test_empty_inline_overrides_mapping(self):
        self.write_workspace(
            "packages:\n"
            "  - \".\"\n"
            "overrides: {} # none\n"
            "allowBuilds:\n"
            "  protobufjs: true\n"
        )
        _, entries = tool.read_overrides()
        self.assertEqual(entries, {})

    def test_column_zero_comments_and_blank_lines_do_not_end_block(self):
        self.write_workspace(
            "packages:\n"
            "  - \".\"\n"
            "overrides:\n"
            "  first: \"^1.0.0\"\n"
            "# column-0 comment inside overrides\n"
            "\n"
            "  # indented comment inside overrides\n"
            "  second: ^2.0.0 # trailing comment\n"
            "allowBuilds:\n"
            "  protobufjs: true\n"
        )
        _, entries = tool.read_overrides()
        self.assertEqual(
            {k: v for k, (_, v) in entries.items()},
            {"first": "^1.0.0", "second": "^2.0.0"},
        )
        self.assertEqual(entries["first"][0], 3)
        self.assertEqual(entries["second"][0], 7)

    def test_quoted_scoped_and_selector_override_keys(self):
        self.write_workspace(
            "overrides:\n"
            "  \"js-beautify@1.15.4>glob\": \"14.0.3\"\n"
            "  \"@eslint-community/eslint-utils\": \"^4.9.1\"\n"
            "  \"minimatch@11.0.3>@isaacs/nonrecursive-glob-match\": \"1.0.3\"\n"
            "  \"minimatch@>=7.0.0 <11.0.1\": \"^11.0.1\"\n"
            "  'rimraf@5.0.10>glob': '14.0.3'\n"
        )
        _, entries = tool.read_overrides()
        self.assertEqual(
            {k: v for k, (_, v) in entries.items()},
            {
                "js-beautify@1.15.4>glob": "14.0.3",
                "@eslint-community/eslint-utils": "^4.9.1",
                "minimatch@11.0.3>@isaacs/nonrecursive-glob-match": "1.0.3",
                "minimatch@>=7.0.0 <11.0.1": "^11.0.1",
                "rimraf@5.0.10>glob": "14.0.3",
            },
        )

    def test_malformed_override_lines_raise(self):
        bad_lines = [
            "  missing-value:\n",
            "  missing-value-space:   \n",
            "  no-colon-here\n",
            "  - sequence-item\n",
            "  \"unclosed-quote: \"1.0.0\"\n",
            "  no-space-after-colon:\"1.0.0\"\n",
        ]
        for line in bad_lines:
            with self.subTest(line=line):
                self.write_workspace("overrides:\n" + line)
                with self.assertRaisesRegex(RuntimeError, "unexpected line in overrides"):
                    tool.read_overrides()


class ReleaseAgeTests(unittest.TestCase):
    def test_default_cooldown_minutes(self):
        with mock.patch.object(tool, "COOLDOWN_DAYS", 14):
            self.assertEqual(tool.cooldown_minutes(), 20160)
            self.assertEqual(
                tool.release_age_args(),
                ["--trust-lockfile", "--config.minimum-release-age=20160"],
            )

    def test_zero_cooldown_allowed(self):
        with mock.patch.object(tool, "COOLDOWN_DAYS", 0):
            self.assertEqual(tool.cooldown_minutes(), 0)
            self.assertEqual(
                tool.release_age_args(),
                ["--trust-lockfile", "--config.minimum-release-age=0"],
            )

    def test_negative_cooldown_rejected(self):
        with mock.patch.object(tool, "COOLDOWN_DAYS", -1):
            with self.assertRaises(ValueError):
                tool.cooldown_minutes()

    def test_run_pnpm_extracts_error_code(self):
        failed = subprocess.CompletedProcess(
            args=[], returncode=1, stdout="",
            stderr="Error: ERR_PNPM_NO_MATURE_MATCHING_VERSION\n  details\n",
        )
        with mock.patch.object(tool, "pnpm_command", return_value=["pnpm"]), \
                mock.patch.object(subprocess, "run", return_value=failed):
            with self.assertRaises(RuntimeError) as ctx:
                tool.run_pnpm(["update", "foo"])
        self.assertEqual(
            str(ctx.exception).split("\n")[0],
            "pnpm update failed (ERR_PNPM_NO_MATURE_MATCHING_VERSION):",
        )


class ApplyFixTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="update-vuln-test-")
        self.old_cwd = os.getcwd()
        os.chdir(self.tmp)
        with open(tool.PNPM_WORKSPACE, "w") as f:
            f.write(WORKSPACE_YAML)
        with open(tool.PACKAGE_JSON, "w") as f:
            f.write(PACKAGE_JSON)

    def tearDown(self):
        os.chdir(self.old_cwd)
        shutil.rmtree(self.tmp)

    def run_apply(self, name, fix, cooldown=14):
        calls = []

        def fake_run(cmd, capture_output, text, env):
            self.assertEqual(env.get("CI"), "true")
            calls.append(cmd)
            return ok_result()

        with mock.patch.object(tool, "COOLDOWN_DAYS", cooldown), \
                mock.patch.object(tool, "pnpm_command", return_value=["pnpm"]), \
                mock.patch.object(subprocess, "run", side_effect=fake_run):
            tool.apply_fix(name, fix)
        return calls

    def test_no_override_uses_pnpm_update_without_touching_workspace(self):
        calls = self.run_apply("minimist", "1.2.8")
        self.assertEqual(calls, [[
            "pnpm", "update", "minimist",
            "--lockfile-only", "--depth", "Infinity", "--no-save",
            "--trust-lockfile", "--config.minimum-release-age=20160",
        ]])
        with open(tool.PNPM_WORKSPACE) as f:
            self.assertEqual(f.read(), WORKSPACE_YAML)

    def test_caret_override_raises_floor_and_regenerates_once(self):
        calls = self.run_apply("fast-uri", "3.1.9")
        self.assertEqual(calls, [[
            "pnpm", "install", "--lockfile-only",
            "--trust-lockfile", "--config.minimum-release-age=20160",
        ]])
        _, entries = tool.read_overrides()
        self.assertEqual(entries["fast-uri"][1], "^3.1.9")

    def test_tilde_and_gte_overrides_preserve_prefix(self):
        self.run_apply("lodash", "4.17.21")
        self.run_apply("semver", "7.5.4")
        _, entries = tool.read_overrides()
        self.assertEqual(entries["lodash"][1], "~4.17.21")
        self.assertEqual(entries["semver"][1], ">=7.5.4")

    def test_single_quotes_and_inline_comment_preserved(self):
        self.run_apply("single-quoted", "1.0.5")
        with open(tool.PNPM_WORKSPACE) as f:
            self.assertIn("  single-quoted: '^1.0.5' # keep comment\n", f.read())

    def test_range_override_not_lowered_when_floor_already_covers_fix(self):
        calls = self.run_apply("fast-uri", "3.1.5")
        self.assertEqual(calls, [[
            "pnpm", "update", "fast-uri",
            "--lockfile-only", "--depth", "Infinity", "--no-save",
            "--trust-lockfile", "--config.minimum-release-age=20160",
        ]])
        _, entries = tool.read_overrides()
        self.assertEqual(entries["fast-uri"][1], "^3.1.7")

    def test_exact_override_stays_pinned_at_fix(self):
        calls = self.run_apply("brace-expansion", "5.0.14")
        self.assertEqual(calls, [[
            "pnpm", "install", "--lockfile-only",
            "--trust-lockfile", "--config.minimum-release-age=20160",
        ]])
        _, entries = tool.read_overrides()
        self.assertEqual(entries["brace-expansion"][1], "5.0.14")

    def test_unsupported_overrides_raise(self):
        for name in ("compound", "ref-pkg"):
            with self.assertRaises(RuntimeError):
                self.run_apply(name, "1.2.3")

    def test_missing_overrides_block_returns_empty_and_updates(self):
        ws = "packages:\n  - \".\"\n"
        with open(tool.PNPM_WORKSPACE, "w") as f:
            f.write(ws)
        _, entries = tool.read_overrides()
        self.assertEqual(entries, {})
        calls = self.run_apply("minimist", "1.2.8")
        self.assertEqual(calls, [[
            "pnpm", "update", "minimist",
            "--lockfile-only", "--depth", "Infinity", "--no-save",
            "--trust-lockfile", "--config.minimum-release-age=20160",
        ]])
        with open(tool.PNPM_WORKSPACE) as f:
            self.assertEqual(f.read(), ws)


class VerifyUpdateTests(unittest.TestCase):
    def test_exact_fix_locked(self):
        self.assertEqual(
            tool.verify_update("pkg", "1.2.5", {"1.2.0"}, {"1.2.0"}, {"1.2.5"}),
            ["1.2.5"],
        )

    def test_newer_version_locked(self):
        self.assertEqual(
            tool.verify_update("pkg", "1.2.5", {"1.2.0"}, {"1.2.0"}, {"1.2.9"}),
            ["1.2.9"],
        )

    def test_unchanged_vulnerable_fails(self):
        with self.assertRaisesRegex(RuntimeError, "1.2.0 is still locked"):
            tool.verify_update("pkg", "1.2.5", {"1.2.0"}, {"1.2.0"}, {"1.2.0"})

    def test_partial_bump_below_fix_same_major_fails(self):
        with self.assertRaisesRegex(RuntimeError, "below the fixed version 1.2.5"):
            tool.verify_update("pkg", "1.2.5", {"1.2.0"}, {"1.2.0"}, {"1.2.4"})

    def test_partial_bump_below_fix_cross_major_fails(self):
        with self.assertRaisesRegex(RuntimeError, "below the fixed version 11.0.1"):
            tool.verify_update("pkg", "11.0.1", {"10.2.0"}, {"10.2.0"}, {"10.2.4"})

    def test_unaffected_coexisting_major_allowed(self):
        self.assertEqual(
            tool.verify_update("pkg", "2.0.5", {"2.0.3"}, {"1.2.0", "2.0.3"}, {"1.2.0", "2.0.8"}),
            ["2.0.8"],
        )

    def test_higher_coexisting_major_prefers_fix_major(self):
        self.assertEqual(
            tool.verify_update(
                "pkg", "1.2.5", {"1.2.0"}, {"1.2.0", "2.0.0"}, {"1.2.8", "2.0.5"}),
            ["1.2.8"],
        )

    def test_deduplicated_into_preexisting_safe_version(self):
        self.assertEqual(
            tool.verify_update("pkg", "1.2.5", {"1.2.0"}, {"1.2.0", "1.3.0"}, {"1.3.0"}),
            ["1.3.0"],
        )

    def test_removed_package_fails(self):
        with self.assertRaisesRegex(RuntimeError, "no longer locked"):
            tool.verify_update("pkg", "1.2.5", {"1.2.0"}, {"1.2.0"}, set())

    def test_format_locked_and_reconcile(self):
        self.assertEqual(tool.format_locked(["3.1.9"], "3.1.9"), "3.1.9")
        self.assertEqual(tool.format_locked(["3.1.12"], "3.1.9"), "3.1.12 (fix: 3.1.9)")
        self.assertEqual(
            tool.format_locked(["3.1.10", "3.1.12"], "3.1.9"),
            "3.1.10, 3.1.12 (fix: 3.1.9)",
        )
        rows = [{"name": "pkg", "fix": "1.2.5", "locked_versions": ["1.2.5"], "locked": "1.2.5"}]
        tool.reconcile_locked(rows, {"pkg": {"1.2.0"}}, {"pkg": {"1.2.7"}})
        self.assertEqual(rows[0]["locked"], "1.2.7 (fix: 1.2.5)")


def planned_row(name="glob", fix="14.0.6", vulnerable=("14.0.3",)):
    return {"name": name, "fix": fix, "vulnerable": set(vulnerable), "from": "", "ids": []}


def open_pr(number, ref, repo=None):
    return {"number": number, "head": {"ref": ref, "sha": "sha%d" % number,
                                       "repo": {"full_name": repo or tool.GITHUB_REPO}}}


class FixedByOpenPrsTests(unittest.TestCase):

    def test_lockfile_fixes(self):
        self.assertTrue(tool.lockfile_fixes({"14.0.6", "15.0.0"}, planned_row()))
        self.assertTrue(tool.lockfile_fixes({"14.0.9", "8.0.3"}, planned_row()))  # Other major.
        self.assertFalse(tool.lockfile_fixes({"14.0.3", "14.0.6"}, planned_row()))
        # Another version that is still below the fix (e.g. 14.0.4 for a 14.0.6 fix).
        self.assertFalse(tool.lockfile_fixes({"14.0.4"}, planned_row()))
        # An old PR from before the vulnerable line was locked: nothing fixed.
        self.assertFalse(tool.lockfile_fixes({"10.5.0", "13.0.6"}, planned_row()))
        self.assertFalse(tool.lockfile_fixes(set(), planned_row()))

    def test_may_hold_back(self):
        self.assertTrue(tool.may_hold_back(open_pr(1, "dependabot/npm_and_yarn/x")))
        self.assertTrue(tool.may_hold_back(open_pr(2, "deps/toolchain-updates")))
        self.assertTrue(tool.may_hold_back(open_pr(3, "feat/column-types")))
        self.assertFalse(tool.may_hold_back(open_pr(4, "fix-glob", repo="fork/df")))
        no_repo = open_pr(5, "deleted-fork")
        no_repo["head"]["repo"] = None  # The fork was deleted.
        self.assertFalse(tool.may_hold_back(no_repo))
        with mock.patch.object(tool, "SKIP_BRANCH", "deps/security-updates"):
            self.assertFalse(tool.may_hold_back(open_pr(6, "deps/security-updates")))
        self.assertFalse(tool.may_hold_back(dict(open_pr(7, "wip"), draft=True)))

    def run_fixed(self, prs, lockfiles, planned, unchanged=(), urls=None):
        """Runs packages_fixed_by_open_prs; PRs in unchanged don't change the
        lockfile. Records the GitHub API URLs in urls."""
        def get_json(url, github=False):
            if urls is not None:
                urls.append(url)
            match = re.search(r"/pulls/(\d+)/files", url)
            if match:
                name = "README.md" if int(match.group(1)) in unchanged else tool.LOCKFILE
                return [{"filename": "core/x.ts"}, {"filename": name}], None
            return prs, None
        with mock.patch.object(tool, "get_json", side_effect=get_json), \
                mock.patch.object(tool, "lockfile_at",
                                  side_effect=lambda repo, sha: lockfiles[sha]) as lockfile_at, \
                mock.patch("sys.stderr", new_callable=io.StringIO):
            result = tool.packages_fixed_by_open_prs(planned)
        self.lockfile_calls = lockfile_at.call_count
        return result

    def test_pr_that_does_not_change_the_lockfile_does_not_hold_back(self):
        # Branched before main added the vulnerable 14.0.3 next to a safe 14.0.6.
        prs = [open_pr(20, "feat/old-branch")]
        self.assertEqual(self.run_fixed(prs, {"sha20": {"glob": {"14.0.6"}}}, [planned_row()],
                                        unchanged={20}), {})
        self.assertEqual(self.lockfile_calls, 0)  # Not even downloaded.

    def test_only_open_prs_into_the_base_branch_are_listed(self):
        urls = []
        with mock.patch.object(tool, "BASE_BRANCH", "main"):
            self.run_fixed([], {}, [planned_row()], urls=urls)
        self.assertIn("base=main", urls[0])
        self.assertIn("state=open", urls[0])

    def test_stops_once_every_planned_update_is_matched(self):
        prs = [open_pr(30, "dependabot/npm_and_yarn/glob"), open_pr(31, "feat/other")]
        lockfiles = {"sha30": {"glob": {"14.0.6"}}, "sha31": {"glob": {"14.0.6"}}}
        self.assertEqual(self.run_fixed(prs, lockfiles, [planned_row()]), {("glob", "14.0.6"): 30})
        self.assertEqual(self.lockfile_calls, 1)

    def test_only_prs_that_fix_the_package_count(self):
        prs = [open_pr(10, "fix-deps", repo="fork/df"),    # A fork: ignored.
               open_pr(11, "dependabot/npm_and_yarn/a"),   # Changes glob, still vulnerable.
               open_pr(12, "dependabot/npm_and_yarn/b"),   # Fixes glob.
               open_pr(13, "bump-terser")]                 # A person's PR, fixes terser.
        lockfiles = {"sha10": {"glob": {"14.0.7"}, "terser": {"5.51.3"}, "ws": {"8.0.1"}},
                     "sha11": {"glob": {"14.0.4"}, "terser": {"5.39.0"}, "ws": {"8.0.0"}},
                     "sha12": {"glob": {"14.0.6"}, "terser": {"5.39.0"}, "ws": {"8.0.0"}},
                     "sha13": {"glob": {"14.0.3"}, "terser": {"5.51.3"}, "ws": {"8.0.0"}}}
        planned = [planned_row(), planned_row("terser", "5.51.3", ("5.39.0",)),
                   planned_row("ws", "8.0.1", ("8.0.0",))]
        self.assertEqual(self.run_fixed(prs, lockfiles, planned),
                         {("glob", "14.0.6"): 12, ("terser", "5.51.3"): 13})

    def test_pr_that_fixes_one_major_line_only_holds_back_that_line(self):
        prs = [open_pr(12, "dependabot/npm_and_yarn/glob")]
        lockfiles = {"sha12": {"glob": {"8.0.3", "14.0.6"}}}  # 8.0.3 still vulnerable.
        planned = [planned_row(fix="8.0.4", vulnerable=("8.0.3",)), planned_row()]
        self.assertEqual(self.run_fixed(prs, lockfiles, planned), {("glob", "14.0.6"): 12})

    def test_nothing_planned_skips_the_github_api(self):
        with mock.patch.object(tool, "get_json") as get_json:
            self.assertEqual(tool.packages_fixed_by_open_prs([]), {})
        get_json.assert_not_called()

    def test_feature_pr_behind_main_does_not_hold_back(self):
        # The case that held back glob: a feature PR whose lockfile differs
        # from main only because it's behind.
        prs = [open_pr(2561, "feat/incremental-column-types")]
        self.assertEqual(self.run_fixed(prs, {"sha2561": {"glob": {"8.0.3"}}},
                                        [planned_row(fix="8.0.4", vulnerable=("8.0.3",))]), {})

    def test_old_pr_from_before_the_vulnerable_line_does_not_hold_back(self):
        # An old PR that still locks only older majors of minimatch.
        prs = [open_pr(2367, "feat-cli-lineage-default-on")]
        lockfiles = {"sha2367": {"minimatch": {"5.1.9", "9.0.9", "10.2.6"}}}
        planned = [planned_row("minimatch", "11.0.10", ("11.0.8",))]
        self.assertEqual(self.run_fixed(prs, lockfiles, planned), {})


class MainAndSummaryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="update-vuln-main-")
        self.old_cwd = os.getcwd()
        os.chdir(self.tmp)
        with open(tool.PNPM_WORKSPACE, "w") as f:
            f.write(WORKSPACE_YAML)
        with open(tool.PACKAGE_JSON, "w") as f:
            f.write(PACKAGE_JSON)
        with open(tool.LOCKFILE, "w") as f:
            f.write(make_lockfile({
                "alpha": {"1.0.0"},
                "beta": {"2.0.0"},
                "gamma": {"3.0.0"},
                "delta": {"4.0.0"},
            }))

    def tearDown(self):
        os.chdir(self.old_cwd)
        shutil.rmtree(self.tmp)

    def test_main_summary_alignment_and_reverts(self):
        planned = [
            {"name": "alpha", "fix": "1.0.2", "from": "1.0.0", "vulnerable": {"1.0.0"},
             "ids": ["GHSA-aaaa"]},
            {"name": "beta", "fix": "2.0.5", "from": "2.0.0", "vulnerable": {"2.0.0"},
             "ids": ["GHSA-bbbb"]},
            {"name": "gamma", "fix": "3.0.2", "from": "3.0.0", "vulnerable": {"3.0.0"},
             "ids": ["GHSA-cccc"]},
            {"name": "delta", "fix": "4.0.2", "from": "4.0.0", "vulnerable": {"4.0.0"},
             "ids": ["GHSA-dddd"]},
        ]
        waiting = [
            {"name": "epsilon", "fix": "5.0.1", "from": "5.0.0", "vulnerable": {"5.0.0"},
             "ids": ["GHSA-eeee"], "reason": "released 3 days ago (waiting 14 days)"},
        ]

        def fake_apply(name, fix):
            pkgs = tool.locked_packages()
            if name == "alpha":
                pkgs["alpha"] = {"1.0.2"}
            elif name == "beta":
                # Partial bump below fix 2.0.5 -> must revert.
                pkgs["beta"] = {"2.0.4"}
            elif name == "gamma":
                # Bumps gamma beyond fix AND bumps alpha further to 1.0.4.
                pkgs["gamma"] = {"3.0.7"}
                pkgs["alpha"] = {"1.0.4"}
            elif name == "delta":
                # Mutates package.json -> must revert.
                pkgs["delta"] = {"4.0.2"}
                with open(tool.PACKAGE_JSON, "w") as f:
                    f.write('{"name": "modified"}\n')
            with open(tool.LOCKFILE, "w") as f:
                f.write(make_lockfile(pkgs))

        old_date = tool.datetime.datetime(2025, 1, 1, tzinfo=tool.datetime.timezone.utc)
        summary_path = os.path.join(self.tmp, "summary.md")
        with mock.patch.object(sys, "argv", ["update_vulnerable_deps", "--summary", summary_path]), \
                mock.patch.object(tool, "advisory_fixes", return_value=({}, [])), \
                mock.patch.object(tool, "plan_updates", return_value=(planned, waiting)), \
                mock.patch.object(tool, "packages_fixed_by_open_prs", return_value={}), \
                mock.patch.object(tool, "apply_fix", side_effect=fake_apply), \
                mock.patch.object(tool, "published", return_value=old_date), \
                mock.patch.object(sys, "stdout", new_callable=io.StringIO), \
                mock.patch.object(sys, "stderr", new_callable=io.StringIO):
            tool.main()

        with open(summary_path) as f:
            summary = f.read()

        # Updated table reflects final reconciled locked versions with min fix when different.
        self.assertIn("| `alpha` | 1.0.0 | 1.0.4 (fix: 1.0.2) |", summary)
        self.assertIn("| `gamma` | 3.0.0 | 3.0.7 (fix: 3.0.2) |", summary)
        self.assertIn("`alpha@1.0.4`", summary)
        self.assertIn("`gamma@3.0.7`", summary)
        # Reverted updates appear in manual table with advisory fix (not locked) and reasons.
        self.assertIn("| `beta` | 2.0.0 | 2.0.5 |", summary)
        self.assertIn("locked version is still below the fixed version 2.0.5 (2.0.4 locked)", summary)
        self.assertIn("| `delta` | 4.0.0 | 4.0.2 |", summary)
        self.assertIn("pnpm unexpectedly modified package.json", summary)
        # Waiting table still shows advisory fix.
        self.assertIn("| `epsilon` | 5.0.0 | 5.0.1 |", summary)
        # Reverted packages stayed at their original versions and package.json was restored.
        final_pkgs = tool.locked_packages()
        self.assertEqual(final_pkgs["beta"], {"2.0.0"})
        self.assertEqual(final_pkgs["delta"], {"4.0.0"})
        with open(tool.PACKAGE_JSON) as f:
            self.assertEqual(f.read(), PACKAGE_JSON)

    def test_main_catches_partial_bump_from_earlier_iteration(self):
        with open(tool.LOCKFILE, "w") as f:
            f.write(make_lockfile({
                "alpha": {"1.0.0"},
                "beta": {"2.0.0", "3.0.0"},
            }))
        planned = [
            {"name": "alpha", "fix": "1.0.2", "from": "1.0.0", "vulnerable": {"1.0.0"},
             "ids": ["GHSA-aaaa"]},
            {"name": "beta", "fix": "2.0.5", "from": "2.0.0", "vulnerable": {"2.0.0"},
             "ids": ["GHSA-bbbb"]},
        ]

        def fake_apply(name, fix):
            pkgs = tool.locked_packages()
            if name == "alpha":
                pkgs["alpha"] = {"1.0.2"}
                # Transitively bumps beta@2.0.0 -> 2.0.3 (still below fix 2.0.5).
                pkgs["beta"] = {"2.0.3", "3.0.0"}
            with open(tool.LOCKFILE, "w") as f:
                f.write(make_lockfile(pkgs))

        old_date = tool.datetime.datetime(2025, 1, 1, tzinfo=tool.datetime.timezone.utc)
        summary_path = os.path.join(self.tmp, "summary.md")
        with mock.patch.object(sys, "argv", ["update_vulnerable_deps", "--summary", summary_path]), \
                mock.patch.object(tool, "advisory_fixes", return_value=({}, [])), \
                mock.patch.object(tool, "plan_updates", return_value=(planned, [])), \
                mock.patch.object(tool, "packages_fixed_by_open_prs", return_value={}), \
                mock.patch.object(tool, "apply_fix", side_effect=fake_apply), \
                mock.patch.object(tool, "published", return_value=old_date), \
                mock.patch.object(sys, "stdout", new_callable=io.StringIO), \
                mock.patch.object(sys, "stderr", new_callable=io.StringIO):
            tool.main()

        with open(summary_path) as f:
            summary = f.read()

        self.assertIn("| `alpha` | 1.0.0 | 1.0.2 |", summary)
        self.assertNotIn("| `beta` | 2.0.0 | 3.0.0", summary)
        self.assertIn("| `beta` | 2.0.0 | 2.0.5 |", summary)
        self.assertIn("locked version is still below the fixed version 2.0.5 (2.0.3 locked)", summary)

    def test_main_skips_only_the_major_line_fixed_in_another_pr(self):
        with open(tool.LOCKFILE, "w") as f:
            f.write(make_lockfile({"glob": {"8.0.3", "14.0.3"}}))
        planned = [
            {"name": "glob", "fix": "8.0.4", "from": "8.0.3", "vulnerable": {"8.0.3"},
             "ids": ["GHSA-aaaa"]},
            {"name": "glob", "fix": "14.0.6", "from": "14.0.3", "vulnerable": {"14.0.3"},
             "ids": ["GHSA-bbbb"]},
        ]
        applied = []

        def fake_apply(name, fix):
            applied.append((name, fix))
            with open(tool.LOCKFILE, "w") as f:
                f.write(make_lockfile({"glob": {"8.0.4", "14.0.3"}}))

        old_date = tool.datetime.datetime(2025, 1, 1, tzinfo=tool.datetime.timezone.utc)
        summary_path = os.path.join(self.tmp, "summary.md")
        with mock.patch.object(sys, "argv", ["update_vulnerable_deps", "--summary", summary_path]), \
                mock.patch.object(tool, "advisory_fixes", return_value=({}, [])), \
                mock.patch.object(tool, "plan_updates", return_value=(planned, [])), \
                mock.patch.object(tool, "packages_fixed_by_open_prs",
                                  return_value={("glob", "14.0.6"): 12}), \
                mock.patch.object(tool, "apply_fix", side_effect=fake_apply), \
                mock.patch.object(tool, "published", return_value=old_date), \
                mock.patch.object(sys, "stdout", new_callable=io.StringIO), \
                mock.patch.object(sys, "stderr", new_callable=io.StringIO):
            tool.main()

        with open(summary_path) as f:
            summary = f.read()

        self.assertEqual(applied, [("glob", "8.0.4")])
        self.assertIn("| `glob` | 8.0.3 | 8.0.4 |", summary)
        self.assertEqual(summary.count("fixed in PR #12"), 1)
        self.assertIn("### Fixed in other PRs", summary)


if __name__ == "__main__":
    unittest.main()
