load("@aspect_rules_js//js:defs.bzl", "js_binary")
load("//testing:index.bzl", "ts_test_suite")
load("//tools:ts_library.bzl", "ts_library")

package(default_visibility = ["//visibility:public"])

exports_files([
    "README.md",
])

ts_library(
    name = "cli",
    srcs = [
        "commands/compile_command.ts",
        "commands/compile_options.ts",
        "commands/format_command.ts",
        "commands/help_command.ts",
        "commands/index.ts",
        "commands/init_command.ts",
        "commands/init_creds_command.ts",
        "commands/install_command.ts",
        "commands/run_command.ts",
        "commands/run_options.ts",
        "commands/test_command.ts",
        "common_options.ts",
        "console.ts",
        "credentials.ts",
        "index.ts",
        "mermaid.ts",
        "project_config_options.ts",
        "signals.ts",
        "util.ts",
        "yargswrapper.ts",
    ],
    deps = [
        "//:node_modules/@types/long",
        "//:node_modules/@types/node",
        "//:node_modules/@types/readline-sync",
        "//:node_modules/@types/yargs",
        "//:node_modules/chokidar",
        "//:node_modules/glob",
        "//:node_modules/parse-duration",
        "//:node_modules/readline-sync",
        "//:node_modules/untildify",
        "//:node_modules/yargs",
        "//cli/api",
        "//common/vm:vm_runner",
        "//core",
        "//protos:ts",
        "//sqlx:format",
    ],
)

ts_library(
    name = "index_test_base",
    srcs = ["index_test_base.ts"],
    deps = [
        "//:node_modules/@types/fs-extra",
        "//:node_modules/@types/js-yaml",
        "//:node_modules/@types/node",
        "//:node_modules/fs-extra",
        "//:node_modules/js-yaml",
        "//cli",
        "//core",
        "//protos:ts",
        "//testing",
    ],
)

ts_test_suite(
    name = "tests",
    srcs = [
        "console_test.ts",
        "credentials_test.ts",
        "index_compile_test.ts",
        "index_help_test.ts",
        "index_init_test.ts",
        "index_project_test.ts",
        "mermaid_test.ts",
        "signals_test.ts",
        "tests/bin_test.ts",
        "tests/jit/jit_build_test.ts",
        "tests/jit/jit_run_test.ts",
        "tests/package_test.ts",
        "tests/run_command_test.ts",
        "util_test.ts",
    ],
    data = [
        "//packages/@dataform/cli:bundle",
        "//packages/@dataform/cli:json",
        "//packages/@dataform/cli:worker_bundle",
        "//packages/@dataform/core:package_tar",
    ],
    include_npm = True,
    deps = [
        ":index_test_base",
        "//:node_modules/@types/chai",
        "//:node_modules/@types/fs-extra",
        "//:node_modules/@types/js-yaml",
        "//:node_modules/@types/long",
        "//:node_modules/@types/node",
        "//:node_modules/chai",
        "//:node_modules/fs-extra",
        "//:node_modules/js-yaml",
        "//:node_modules/ts-mockito",
        "//cli",
        "//cli/api",
        "//core",
        "//protos:ts",
        "//testing",
    ],
)

ts_test_suite(
    name = "integration_tests",
    srcs = [
        "index_compile_isolated_environment_test.ts",
        "index_incremental_collate_test.ts",
        "index_incremental_constraints_test.ts",
        "index_incremental_test.ts",
        "index_incremental_type_changes_test.ts",
        "index_location_test.ts",
        "index_run_e2e_test.ts",
        "tests/jit/index_jit_advanced_test.ts",
        "tests/jit/index_jit_core_version_test.ts",
        "tests/jit/index_jit_dependency_test.ts",
        "tests/jit/index_jit_main_test.ts",
        "tests/jit/index_jit_runtime_test.ts",
    ],
    data = [
        "//packages/@dataform/cli:bundle",
        "//packages/@dataform/cli:json",
        "//packages/@dataform/cli:worker_bundle",
        "//packages/@dataform/core:package_tar",
        "//test_credentials:bigquery_credentials",
    ],
    # index_test_base runs `npm` directly, and the CLI runs `npm i` when dataformCoreVersion is set.
    include_npm = True,
    tags = ["integration"],
    deps = [
        ":index_test_base",
        "//:node_modules/@types/chai",
        "//:node_modules/@types/fs-extra",
        "//:node_modules/@types/js-yaml",
        "//:node_modules/@types/node",
        "//:node_modules/chai",
        "//:node_modules/fs-extra",
        "//:node_modules/js-yaml",
        "//cli",
        "//cli/api",
        "//core",
        "//protos:ts",
        "//testing",
    ],
)

# Generates the parts of README.md derived from the CLI command definitions. Kept separate from
# :cli so that the generator isn't bundled into @dataform/cli.
ts_library(
    name = "readme_generator",
    srcs = [
        "readme_generator.ts",
    ],
    deps = [
        ":cli",
        "//:node_modules/@types/node",
        "//:node_modules/@types/yargs",
        "//common/markdown_docs",
    ],
)

ts_library(
    name = "update_readme_bin",
    srcs = ["update_readme.ts"],
    visibility = ["//visibility:private"],
    deps = [
        ":cli",
        ":readme_generator",
        "//:node_modules/@types/node",
    ],
)

# Regenerates the generated blocks of README.md: bazel run //cli:update_readme
js_binary(
    name = "update_readme",
    data = [
        ":update_readme_bin",
        "//:node_modules/source-map-support",
        "//testing:resolver-patch",
    ],
    entry_point = ":update_readme.js",
    node_options = [
        "--require=./testing/resolver-patch.js",
        "--require=source-map-support/register",
    ],
)

ts_test_suite(
    name = "readme_tests",
    srcs = [
        "readme_generated_test.ts",
        "readme_generator_test.ts",
    ],
    data = ["README.md"],
    deps = [
        ":readme_generator",
        "//:node_modules/@types/chai",
        "//:node_modules/@types/node",
        "//:node_modules/chai",
        "//cli",
        "//testing",
    ],
)
