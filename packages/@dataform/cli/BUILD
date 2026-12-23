load("@aspect_rules_js//js:defs.bzl", "js_binary", "js_library")
load("//:version.bzl", "DF_VERSION")
load("//packages:index.bzl", "add_license_header_to_file", "pkg_bundle", "pkg_json", "pkg_npm_tar")
load("//tools:ts_library.bzl", "ts_library")
load("//tools/common:copy.bzl", "copy_file")

package(default_visibility = ["//visibility:public"])

ts_library(
    name = "cli",
    srcs = glob(["*.ts"]),
    deps = [
        "//cli",
    ],
)

js_library(
    name = "bin_loader",
    testonly = True,
    srcs = ["bin_loader.js"],
    data = [":json"],
    deps = [
        ":cli",
        "//testing:resolver-patch",
    ],
)

js_binary(
    name = "bin",
    # Only used for local dev; testonly prevents prod targets from depending on it
    testonly = True,
    chdir = "$$BUILD_WORKING_DIRECTORY",
    data = [
        ":cli",
        "//testing:resolver-patch",
    ],
    entry_point = "bin_loader.js",
)

externals = [
    "@google-cloud/bigquery",
    "@google-cloud/dataplex",
    "@google-cloud/lineage",
    "chokidar",
    "fs-extra",
    "glob",
    "google-auth-library",
    "google-sql-syntax-ts",
    "ignore",
    "js-beautify",
    "js-yaml",
    "long",
    "moo",
    "object-sizeof",
    "parse-duration",
    "promise-pool-executor",
    "protobufjs",
    "readline-sync",
    "semver",
    "tmp",
    "untildify",
    "yargs",
]

pkg_json(
    name = "json",
    package_name = "@dataform/cli",
    description = "Dataform command line interface.",
    external_deps = externals,
    layers = [
        "//:package.json",
        "//packages/@dataform:package.layer.json",
        "//packages/@dataform/cli:package.layer.json",
    ],
    main = "bundle.js",
    version = DF_VERSION,
)

pkg_bundle(
    name = "bundle_no_license",
    allow_node_builtins = True,
    entry_point = "index.js",
    externals = externals,
    deps = [
        ":cli",
    ],
)

genrule(
    name = "bundle_with_node_check",
    srcs = [
        "node_version_guard.js",
        ":bundle_no_license",
    ],
    outs = ["bundle_guarded.js"],
    cmd = "cat $(location node_version_guard.js) $(location :bundle_no_license) > $(location bundle_guarded.js)",
)

add_license_header_to_file(
    name = "bundle",
    from_file = ":bundle_with_node_check",
    to_file = "bundle.js",
    use_shebang = True,
)

pkg_bundle(
    name = "worker_bundle_no_license",
    allow_node_builtins = True,
    # Compiled cli/vm/worker.ts, the single worker entry point (also used in dev/tests via
    # cli/vm/worker_loader.js).
    entry_point = "//cli/vm:worker.js",
    externals = externals,
    deps = [
        "//cli/vm",
    ],
)

copy_file(
    name = "readme",
    src = "//cli:README.md",
    out = "README.md",
)

add_license_header_to_file(
    name = "worker_bundle",
    from_file = ":worker_bundle_no_license",
    to_file = "worker_bundle.js",
    use_shebang = True,
)

pkg_npm_tar(
    name = "package",
    deps = [
        ":bundle",
        ":package.json",
        ":readme",
        ":worker_bundle",
    ],
    publishable = True,
)
