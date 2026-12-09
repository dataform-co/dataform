load("//testing:index.bzl", "ts_test_suite")
load("//tools:ts_library.bzl", "ts_library")

package(default_visibility = ["//visibility:public"])

ts_library(
    name = "compilation_sql",
    srcs = [
        "index.ts",
    ],
    deps = [
        "//protos:ts",
    ],
)

ts_test_suite(
    name = "tests",
    srcs = [
        "index_test.ts",
    ],
    deps = [
        ":compilation_sql",
        "//:node_modules/@types/chai",
        "//:node_modules/chai",
        "//protos:ts",
        "//testing",
    ],
)
