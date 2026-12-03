load("@aspect_rules_js//js:providers.bzl", "js_info")
load("@com_google_protobuf//bazel/common:proto_info.bzl", "ProtoInfo")

def _ts_proto_library_impl(ctx):
    # Collect all plain-text .proto source files from dependencies
    proto_depsets = []
    for dep in ctx.attr.deps:
        if ProtoInfo not in dep:
            fail("ts_proto_library dependency %s must be a proto_library rule" % dep.label)
        proto_depsets.append(dep[ProtoInfo].transitive_sources)
    all_proto_files = depset(transitive = proto_depsets).to_list()

    # Declare compiled JS and TypeScript declaration output files
    output_name = ctx.attr.output_name or ctx.label.name
    js_out = ctx.actions.declare_file(output_name + ".js")
    dts_out = ctx.actions.declare_file(output_name + ".d.ts")

    # Execute the compiled binary inside the execroot sandbox
    ctx.actions.run(
        inputs = all_proto_files,
        outputs = [js_out, dts_out],
        executable = ctx.executable._compiler,
        arguments = [
            "--js-out", js_out.path,
            "--dts-out", dts_out.path,
        ] + [f.path for f in all_proto_files],
        env = {
            "BAZEL_BINDIR": ctx.bin_dir.path,
        },
        progress_message = "Compiling Protos to JS and TS typings inside sandbox",
        mnemonic = "ProtoCompile",
    )

    # Return standard Bzlmod JS providers
    return [
        DefaultInfo(files = depset([js_out, dts_out])),
        js_info(
            target = ctx.label,
            types = depset([dts_out]),
            transitive_types = depset([dts_out]),
            sources = depset([js_out]),
            transitive_sources = depset([js_out]),
        ),
    ]

_ts_proto_library_rule = rule(
    implementation = _ts_proto_library_impl,
    attrs = {
        "deps": attr.label_list(
            doc = "proto_library targets to compile",
            mandatory = True,
            providers = [ProtoInfo],
        ),
        "output_name": attr.string(
            doc = "Base name of the generated files",
            mandatory = True,
        ),
        "_compiler": attr.label(
            default = Label("//tools:compile_protos"),
            executable = True,
            cfg = "exec",
        ),
    },
)

def ts_proto_library(name, deps, output_name = None, **kwargs):
    if not output_name:
        output_name = name

    _ts_proto_library_rule(
        name = name,
        deps = deps,
        output_name = output_name,
        **kwargs
    )
