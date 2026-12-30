load("@aspect_rules_js//js:defs.bzl", "js_binary")
load("//testing:index.bzl", "ts_test_suite")
load("//tools:ts_library.bzl", "ts_library")

package(default_visibility = ["//visibility:public"])

ts_library(
    name = "proto_extractor",
    srcs = ["proto_extractor.ts"],
    deps = [
        "//:node_modules/@types/node",
        "//:node_modules/protobufjs",
    ],
)

ts_library(
    name = "ts_extractor",
    srcs = ["ts_extractor.ts"],
    deps = [
        "//:node_modules/@types/node",
        "//:node_modules/@typescript/typescript6",
        "//core",
    ],
)

ts_library(
    name = "core_readme_generator",
    srcs = ["core_readme_generator.ts"],
    deps = [
        ":proto_extractor",
        ":ts_extractor",
        "//:node_modules/@types/node",
        "//common/markdown_docs",
    ],
)

ts_library(
    name = "reference_generator",
    srcs = [
        "api_reference_generator.ts",
        "configs_reference_generator.ts",
        "reference_pages.ts",
    ],
    deps = [
        ":proto_extractor",
        ":ts_extractor",
        "//:node_modules/@types/node",
        "//common/markdown_docs",
    ],
)

ts_test_suite(
    name = "tests",
    srcs = [
        "api_reference_generator_test.ts",
        "configs_reference_generator_test.ts",
    ],
    deps = [
        ":proto_extractor",
        ":reference_generator",
        ":ts_extractor",
        "//:node_modules/@types/chai",
        "//:node_modules/@types/node",
        "//:node_modules/chai",
        "//testing",
    ],
)

ts_library(
    name = "update_core_readme_bin",
    srcs = ["update_core_readme.ts"],
    visibility = ["//visibility:private"],
    deps = [
        ":core_readme_generator",
        "//:node_modules/@types/node",
    ],
)

js_binary(
    name = "update_core_readme",
    data = [
        ":update_core_readme_bin",
        "//:node_modules/source-map-support",
        "//testing:resolver-patch",
    ],
    entry_point = ":update_core_readme.js",
    node_options = [
        "--require=./testing/resolver-patch.js",
        "--require=source-map-support/register",
    ],
)

ts_library(
    name = "update_reference_bin",
    srcs = ["update_reference.ts"],
    visibility = ["//visibility:private"],
    deps = [
        ":reference_generator",
        "//:node_modules/@types/node",
    ],
)

js_binary(
    name = "update_reference",
    data = [
        ":update_reference_bin",
        "//:node_modules/source-map-support",
        "//testing:resolver-patch",
    ],
    entry_point = ":update_reference.js",
    node_options = [
        "--require=./testing/resolver-patch.js",
        "--require=source-map-support/register",
    ],
)
