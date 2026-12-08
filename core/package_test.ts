import { expect } from "chai";
import * as fs from "fs";
import * as vm from "vm";

import { decode64, encode64 } from "df/common/protos";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";

const PACKAGED_MODULES: ReadonlyArray<{ name: string; dir: string }> = [
  { name: "@dataform/core", dir: "core/node_modules/@dataform/core" },
  { name: "@dataform/sample-extension", dir: "core/node_modules/@dataform/sample-extension" },
];

function extractExternalModuleSpecifiers(dtsContents: string): string[] {
  const importRegex = /^(?:import|export)\s+(?:.*?\s+from\s+)?["']([^"']+)["'];?$/gm;
  const specifiers = new Set<string>();
  let match = importRegex.exec(dtsContents);
  while (match !== null) {
    specifiers.add(match[1]);
    match = importRegex.exec(dtsContents);
  }
  return Array.from(specifiers).sort();
}

for (const pkg of PACKAGED_MODULES) {
  suite(`${pkg.name} package`, () => {
    test("package.json declares no runtime dependencies and leaks no workspace fields", () => {
      const packageJson = JSON.parse(fs.readFileSync(`${pkg.dir}/package.json`, "utf8")) as Record<
        string,
        unknown
      >;

      expect(packageJson.name).to.equal(pkg.name);
      expect(packageJson.main).to.equal("bundle.js");
      expect(packageJson.dependencies).to.deep.equal({});
      expect(packageJson).to.not.have.property("devDependencies");
      expect(packageJson).to.not.have.property("pnpm");
      expect(packageJson).to.not.have.property("packageManager");
    });

    test("bundle.d.ts only imports expected external declaration modules", () => {
      const bundleDts = fs.readFileSync(`${pkg.dir}/bundle.d.ts`, "utf8");

      expect(extractExternalModuleSpecifiers(bundleDts)).to.deep.equal(["long", "protobufjs"]);
    });
  });
}

suite("@dataform/core bare V8 runtime", () => {
  const CORE_BUNDLE_PATH = "core/node_modules/@dataform/core/bundle.js";

  function loadCoreInBareVm(projectFiles: Record<string, string>) {
    const bundleSource = fs.readFileSync(CORE_BUNDLE_PATH, "utf8");
    const sandbox: Record<string, unknown> = {};
    const context = vm.createContext(sandbox);
    sandbox.global = context;
    sandbox.globalThis = context;

    const executeInContext = (code: string, filename: string) => {
      const mod = { exports: {} as any };
      const fn = vm.compileFunction(code, ["exports", "require", "module"], {
        filename,
        parsingContext: context,
      });
      fn.call(mod.exports, mod.exports, sandboxRequire, mod);
      return mod.exports;
    };

    const sandboxRequire = (id: string) => {
      if (id === "@dataform/core") {
        return coreExports;
      }
      if (Object.prototype.hasOwnProperty.call(projectFiles, id)) {
        const compiled = coreExports.compiler(projectFiles[id], id);
        return executeInContext(compiled, id);
      }
      throw new Error(`Cannot find module '${id}'`);
    };

    const coreExports = executeInContext(bundleSource, CORE_BUNDLE_PATH);
    return { context, core: coreExports };
  }

  test("loads and compiles via Uint8Array and base64 IPC without TextDecoder or Node globals", () => {
    const longUtf8Comment =
      "zażółć gęślą jaźń — 日本語コメント — 🚀🎉 " + "0123456789abcdef".repeat(6);
    const projectFiles: Record<string, string> = {
      "workflow_settings.yaml": [
        "defaultProject: test-project",
        "defaultDataset: test_dataset",
        "defaultLocation: US",
      ].join("\n"),
      "definitions/sample_utf8.sqlx": [
        'config { type: "table", description: ' + JSON.stringify(longUtf8Comment) + " }",
        `SELECT ${JSON.stringify(longUtf8Comment)} AS label`,
      ].join("\n"),
    };

    const { context, core } = loadCoreInBareVm(projectFiles);

    // Ensure the bare V8 context has no TextDecoder / Node globals, and that loading the
    // bundle did not define a global TextDecoder in it.
    expect(vm.runInContext("typeof TextDecoder", context)).to.equal("undefined");
    expect(vm.runInContext("typeof Buffer", context)).to.equal("undefined");
    expect(vm.runInContext("typeof process", context)).to.equal("undefined");

    const request = dataform.CoreExecutionRequest.create({
      compile: {
        compileConfig: {
          projectDir: "",
          filePaths: Object.keys(projectFiles),
          projectConfigOverride: {
            vars: {
              longUtf8Var: longUtf8Comment,
            },
          },
        },
      },
    });

    // Binary (Uint8Array) IPC path: construct request inside the VM realm so
    // `instanceof Uint8Array` matches inside the isolated context.
    const hostEncodedRequest = dataform.CoreExecutionRequest.encode(request).finish();
    const vmUint8ArrayCtor = vm.runInContext("Uint8Array", context);
    const vmRequest = new vmUint8ArrayCtor(hostEncodedRequest);

    const binaryResponse = core.main(vmRequest);
    expect(binaryResponse.byteOffset).to.equal(0);
    expect(binaryResponse.byteLength).to.equal(binaryResponse.buffer.byteLength);

    // Decode from the start of the backing ArrayBuffer (byteOffset 0) to verify
    // standalone buffer layout for native callers.
    const decodedBinary = dataform.CoreExecutionResponse.decode(
      new Uint8Array(binaryResponse.buffer, 0, binaryResponse.byteLength),
    );
    expect(
      decodedBinary.compile?.compiledGraph?.graphErrors?.compilationErrors ?? [],
    ).to.deep.equal([]);
    expect(decodedBinary.compile?.compiledGraph?.tables).to.have.lengthOf(1);
    expect(decodedBinary.compile?.compiledGraph?.tables[0].actionDescriptor?.description).to.equal(
      longUtf8Comment,
    );
    expect(decodedBinary.compile?.compiledGraph?.projectConfig?.vars?.longUtf8Var).to.equal(
      longUtf8Comment,
    );

    // Base64 IPC path.
    const base64Request = encode64(dataform.CoreExecutionRequest, request);
    const base64Response = core.main(base64Request);
    expect(base64Response).to.be.a("string");
    const decodedBase64 = decode64(dataform.CoreExecutionResponse, base64Response);
    expect(decodedBase64.compile?.compiledGraph?.tables).to.have.lengthOf(1);
    expect(decodedBase64.compile?.compiledGraph?.tables[0].actionDescriptor?.description).to.equal(
      longUtf8Comment,
    );
  });

  test("jitCompiler returns a standalone Uint8Array without TextDecoder or Node globals", async () => {
    const { context, core } = loadCoreInBareVm({});
    expect(vm.runInContext("typeof TextDecoder", context)).to.equal("undefined");

    const utf8Query = "SELECT 'zażółć gęślą jaźń — 日本語 — 🚀' AS label";
    const hostEncodedRequest = dataform.JitCompilationRequest.encode({
      jitCode: `async (ctx) => ${JSON.stringify(utf8Query)}`,
      target: { database: "db", schema: "schema", name: "name" },
      compilationTargetType:
        dataform.JitCompilationTargetType.JIT_COMPILATION_TARGET_TYPE_OPERATION,
    }).finish();
    // Construct the request inside the VM realm, like the Uint8Array request of main().
    const vmUint8ArrayCtor = vm.runInContext("Uint8Array", context);

    const response = await core
      .jitCompiler(() => {
        throw new Error("Unexpected RPC");
      })
      .compile(new vmUint8ArrayCtor(hostEncodedRequest));

    expect(response.byteOffset).to.equal(0);
    expect(response.byteLength).to.equal(response.buffer.byteLength);
    const decoded = dataform.JitCompilationResponse.decode(
      new Uint8Array(response.buffer, 0, response.byteLength),
    );
    expect(decoded.operation?.queries).to.deep.equal([utf8Query]);
  });
});
