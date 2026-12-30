load("@aspect_rules_js//js:providers.bzl", "JsInfo")
load("@aspect_rules_ts//ts:defs.bzl", "ts_project")

def _ts_library_forwarder_impl(ctx):
    ts_js_info = ctx.attr.ts_project[JsInfo]

    runfiles = ctx.runfiles(
        transitive_files = depset(transitive = [d[DefaultInfo].files for d in ctx.attr.data]),
    ).merge_all(
        [ctx.attr.ts_project[DefaultInfo].default_runfiles] +
        [d[DefaultInfo].default_runfiles for d in ctx.attr.data],
    )

    if ctx.attr.exclude_from_coverage:
        # Propagate instrumented files from dependencies (production libraries under test)
        # while omitting this target's own sources (e.g. *_test.ts files in ts_test_suite).
        instrumented_files = coverage_common.instrumented_files_info(
            ctx,
            dependency_attributes = ["deps", "data"],
        )
    else:
        instrumented_files = coverage_common.instrumented_files_info(
            ctx,
            dependency_attributes = ["ts_project", "data"],
        )

    return [
        DefaultInfo(
            files = ts_js_info.types,
            runfiles = runfiles,
        ),
        ts_js_info,
        instrumented_files,
    ]

_ts_library_forwarder = rule(
    implementation = _ts_library_forwarder_impl,
    attrs = {
        "ts_project": attr.label(mandatory = True, providers = [JsInfo]),
        "deps": attr.label_list(),
        "data": attr.label_list(allow_files = True),
        "exclude_from_coverage": attr.bool(default = False),
    },
)

def ts_library(name, srcs = [], data = [], exclude_from_coverage = False, **kwargs):
    ts_target_name = name + "_ts_project"

    ts_project(
        name = ts_target_name,
        tsconfig = "//:tsconfig",
        declaration = True,
        source_map = True,
        transpiler = "tsc",
        srcs = srcs,
        **kwargs
    )

    _ts_library_forwarder(
        name = name,
        ts_project = ":" + ts_target_name,
        deps = kwargs.get("deps", []) if exclude_from_coverage else [],
        data = data,
        exclude_from_coverage = exclude_from_coverage,
        testonly = kwargs.get("testonly"),
        # None falls back to the package's default_visibility.
        visibility = kwargs.get("visibility"),
    )
