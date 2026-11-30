load("//testing:index.bzl", "ts_test_suite")

package(default_visibility = ["//visibility:public"])

filegroup(
    name = "reference_files",
    srcs = glob(["reference/*.md"]),
)

# Regenerates the generated pages of docs/reference: bazel run //docs:update_reference
alias(
    name = "update_reference",
    actual = "//tools/docs:update_reference",
)

ts_test_suite(
    name = "reference_tests",
    srcs = [
        "reference_generated_test.ts",
        "reference_links_test.ts",
    ],
    data = [
        "lineage.md",
        "property_graphs.md",
        ":reference_files",
        "//core:README.md",
        "//protos:proto_files",
    ],
    deps = [
        "//:node_modules/@types/chai",
        "//:node_modules/@types/node",
        "//:node_modules/chai",
        "//common/protos",
        "//protos:ts",
        "//testing",
        "//tools/docs:reference_generator",
    ],
)
