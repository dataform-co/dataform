load("//:version.bzl", "DF_VERSION")
load("//testing:index.bzl", "ts_test_suite")
load("//tools:expand_template.bzl", "expand_template")
load("//tools:node_modules.bzl", "node_modules")
load("//tools:ts_library.bzl", "ts_library")

package(default_visibility = ["//visibility:public"])

exports_files([
    "README.md",
])

filegroup(
    name = "api_doc_sources",
    srcs = [
        "actions/assertion.ts",
        "actions/declaration.ts",
        "actions/incremental_table.ts",
        "actions/notebook.ts",
        "actions/operation.ts",
        "actions/table.ts",
        "actions/test.ts",
        "actions/view.ts",
        "session.ts",
    ],
)

expand_template(
    name = "version",
    out = "version.ts",
    substitutions = {
        "$DF_VERSION": DF_VERSION,
    },
    template = "version.ts.tmpl",
)

ts_library(
    name = "core",
    srcs = [
        "actions/assertion.ts",
        "actions/data_preparation.ts",
        "actions/declaration.ts",
        "actions/incremental_table.ts",
        "actions/index.ts",
        "actions/lakehouse.ts",
        "actions/notebook.ts",
        "actions/operation.ts",
        "actions/property_graph.ts",
        "actions/property_graph_sources.ts",
        "actions/property_graph_utils.ts",
        "actions/property_graph_validation.ts",
        "actions/table.ts",
        "actions/test.ts",
        "actions/view.ts",
        "column_descriptors.ts",
        "compilers.ts",
        "contextables.ts",
        "extension.ts",
        "index.ts",
        "jit_compiler.ts",
        "jit_context.ts",
        "main.ts",
        "path.ts",
        "project_files.ts",
        "session.ts",
        "sqlx_config_scanner.ts",
        "targets.ts",
        "text_decoder_fallback.ts",
        "utils.ts",
        "workflow_settings.ts",
        "yaml.ts",
        ":version.ts",
    ],
    deps = [
        "//:node_modules/@types/node",
        "//:node_modules/js-yaml",
        "//:node_modules/protobufjs",
        "//:node_modules/tarjan-graph",
        "//common/protos",
        "//common/strings",
        "//core/compilation_sql",
        "//protos:ts",
        "//sqlx:lexer",
    ],
)

ts_test_suite(
    name = "tests",
    srcs = [
        "actions/alias_test.ts",
        "actions/assertion_config_test.ts",
        "actions/assertion_dependency_test.ts",
        "actions/assertion_test.ts",
        "actions/data_preparation_test.ts",
        "actions/dataset_suffix_test.ts",
        "actions/declaration_test.ts",
        "actions/filename_override_test.ts",
        "actions/incremental_table_config_test.ts",
        "actions/incremental_table_iceberg_test.ts",
        "actions/incremental_table_lakehouse_test.ts",
        "actions/incremental_table_test.ts",
        "actions/index_test.ts",
        "actions/lakehouse_mark_test.ts",
        "actions/lakehouse_validation_test.ts",
        "actions/notebook_test.ts",
        "actions/operation_test.ts",
        "actions/property_graph_test.ts",
        "actions/table_config_test.ts",
        "actions/table_iceberg_test.ts",
        "actions/table_lakehouse_test.ts",
        "actions/table_test.ts",
        "actions/terminal_test.ts",
        "actions/test_test.ts",
        "actions/view_test.ts",
        "compilers_test.ts",
        "jit_compiler_test.ts",
        "jit_context_test.ts",
        "main_action_configs_test.ts",
        "main_extensions_test.ts",
        "main_js_api_test.ts",
        "main_property_graphs_test.ts",
        "main_session_test.ts",
        "main_sqlx_chars_test.ts",
        "main_sqlx_placeholders_test.ts",
        "main_workflow_settings_test.ts",
        "package_test.ts",
        "path_test.ts",
        "project_files_test.ts",
        "project_files_vm_test.ts",
        "sqlx_config_scanner_test.ts",
        "targets_test.ts",
        "text_decoder_fallback_test.ts",
        "utils_test.ts",
        "workflow_settings_test.ts",
        "yaml_test.ts",
    ],
    data = [
        ":node_modules",
        "//protos:proto_files",
    ],
    deps = [
        ":core",
        "//:node_modules/@types/chai",
        "//:node_modules/@types/fs-extra",
        "//:node_modules/@types/node",
        "//:node_modules/chai",
        "//:node_modules/fs-extra",
        "//:node_modules/js-yaml",
        "//:node_modules/long",
        "//:node_modules/protobufjs",
        "//common/protos",
        "//protos:ts",
        "//testing",
        "//testing:run_core",
        "//tools/docs:core_readme_generator",
        "//tools/docs:proto_extractor",
        "//tools/docs:ts_extractor",
    ],
)

# Regenerates the generated blocks of core/README.md: bazel run //core:update_readme
alias(
    name = "update_readme",
    actual = "//tools/docs:update_core_readme",
)

ts_test_suite(
    name = "readme_tests",
    srcs = [
        "readme_generated_test.ts",
        "readme_generator_test.ts",
        "readme_test.ts",
    ],
    data = [
        "README.md",
        "contextables.ts",
        "index.ts",
        "session.ts",
        ":node_modules",
        "//packages/@dataform/core:index.ts",
        "//protos:proto_files",
    ],
    deps = [
        ":core",
        "//:node_modules/@types/chai",
        "//:node_modules/@types/node",
        "//:node_modules/chai",
        "//testing",
        "//tools/docs:core_readme_generator",
        "//tools/docs:proto_extractor",
        "//tools/docs:ts_extractor",
    ],
)

node_modules(
    name = "node_modules",
    deps = [
        "//packages/@dataform/core:package_tar",
        "//packages/sample-extension:package_tar",
    ],
)
