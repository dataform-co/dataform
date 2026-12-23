import * as fs from "fs-extra";
import * as path from "path";

import { decode64, encode64 } from "df/common/protos";
import { VmRunner } from "df/common/vm/vm_runner";
import { compile } from "df/core/compilers";
import { dataform } from "df/protos/ts";

export const VALID_DATAFORM_JSON = `
{
  "defaultDatabase": "defaultProject",
  "defaultSchema": "defaultDataset",
  "defaultLocation": "US"
}
`;

export const VALID_WORKFLOW_SETTINGS_YAML = `
defaultProject: defaultProject
defaultDataset: defaultDataset
defaultLocation: US
`;

export class WorkflowSettingsTemplates {
  public static bigquery = dataform.WorkflowSettings.create({
    defaultDataset: "defaultDataset",
    defaultLocation: "US",
  });

  public static bigqueryWithDefaultProject = dataform.WorkflowSettings.create({
    ...WorkflowSettingsTemplates.bigquery,
    defaultProject: "defaultProject",
  });

  public static bigqueryWithDatasetSuffix = dataform.WorkflowSettings.create({
    ...WorkflowSettingsTemplates.bigquery,
    datasetSuffix: "suffix",
  });

  public static bigqueryWithDefaultProjectAndDataset = dataform.WorkflowSettings.create({
    ...WorkflowSettingsTemplates.bigqueryWithDefaultProject,
    projectSuffix: "suffix",
  });

  public static bigqueryWithNamePrefix = dataform.WorkflowSettings.create({
    ...WorkflowSettingsTemplates.bigquery,
    namePrefix: "prefix",
  });
}

const SOURCE_EXTENSIONS = ["js", "sql", "sqlx", "yaml", "ipynb", "md"];

export function coreExecutionRequestFromPath(
  projectDir: string,
  projectConfigOverride?: dataform.ProjectConfig,
): dataform.CoreExecutionRequest {
  const resolvedProjectDir = fs.realpathSync(path.resolve(projectDir));
  return dataform.CoreExecutionRequest.create({
    compile: {
      compileConfig: {
        projectDir: resolvedProjectDir,
        filePaths: walkDirectoryForFilenames(resolvedProjectDir),
        projectConfigOverride,
      },
    },
  });
}

// A VM is needed when running main because Node functions like `require` are overridden.
export function runMainInVm(
  coreExecutionRequest: dataform.CoreExecutionRequest,
): dataform.CoreExecutionResponse {
  const projectDir = coreExecutionRequest.compile.compileConfig.projectDir;

  // Copy over the build Dataform Core that is set up as a node_modules directory.
  fs.copySync(`${process.cwd()}/core/node_modules`, `${projectDir}/node_modules`);

  // Under `bazel coverage`, swap `@dataform/core/bundle.js` (minified webpack bundle with no
  // source maps) for a shim that loads the compiled unbundled `df/core` files inside the VM so
  // V8 collects per-file TypeScript coverage for `core/`.
  let allowedExternalPaths: string[] | undefined;
  const runfilesRoot = process.env.COVERAGE_DIR ? path.resolve(process.cwd()) : undefined;
  if (runfilesRoot) {
    const coreBundlePath = path.join(projectDir, "node_modules", "@dataform", "core", "bundle.js");
    // Bazel runfiles are copied read-only (0444); unlink before replacing.
    fs.removeSync(coreBundlePath);
    fs.writeFileSync(coreBundlePath, 'module.exports = require("df/core");\n', "utf8");
    const candidates = [runfilesRoot];
    if (process.env.JS_BINARY__EXECROOT) {
      const execroot = path.resolve(process.env.JS_BINARY__EXECROOT);
      candidates.push(execroot, path.resolve(execroot, "..", "..", "external"));
    }
    allowedExternalPaths = candidates.filter((p) => fs.existsSync(p));
  }

  const resolvedProjectDir = fs.realpathSync(path.resolve(projectDir));
  const compiler = compile;
  // See cli/vm/compile.ts for why we use a host-side stack + enter/exit helpers
  // instead of writing to `global.__dataform_current_file` inside every module.
  const fileStack: string[] = [];

  const vmRunner = new VmRunner({
    projectDir,
    // Inheriting the console makes console.logs show when tests are running, which is useful for
    // debugging.
    console: "inherit",
    sandbox: {
      __df_enter: (p: string) => {
        fileStack.push(p);
      },
      __df_exit: () => {
        fileStack.pop();
      },
      __df_current: () => (fileStack.length > 0 ? fileStack[fileStack.length - 1] : null),
    },
    builtinModules: ["path"],
    sourceExtensions: SOURCE_EXTENSIONS,
    allowedExternalPaths,
    compiler: (code, filePath) => {
      // Under coverage, unbundled `df/core` and `node_modules` files load from outside
      // `projectDir`. Leaving them unwrapped keeps V8 byte offsets aligned with `.js.map`
      // files and avoids pushing internal library paths onto `fileStack`.
      if (runfilesRoot) {
        const relToProject = path.relative(resolvedProjectDir, filePath);
        if (
          relToProject === ".." ||
          relToProject.startsWith(`..${path.sep}`) ||
          path.isAbsolute(relToProject)
        ) {
          return code;
        }
      }
      const compiledCode = compiler(code, filePath);
      return `
        __df_enter(${JSON.stringify(filePath)});
        try {
          ${compiledCode}
        } finally {
          __df_exit();
        }
      `;
    },
  });

  if (runfilesRoot) {
    const originalResolve = vmRunner.resolve.bind(vmRunner);
    vmRunner.resolve = (moduleName: string, fromPath: string): string => {
      if (moduleName === "df" || moduleName.startsWith("df/")) {
        const rel = moduleName === "df" ? "" : moduleName.slice("df/".length);
        return originalResolve(path.join(runfilesRoot, rel), fromPath);
      }
      return originalResolve(moduleName, fromPath);
    };
  }

  const hasWorkflowSettingsYaml = fs.existsSync(path.join(projectDir, "workflow_settings.yaml"));
  const hasDataformJson = fs.existsSync(path.join(projectDir, "dataform.json"));

  const encodedCoreExecutionRequest = encode64(dataform.CoreExecutionRequest, coreExecutionRequest);
  const vmIndexFileName = path.resolve(path.join(projectDir, "index.js"));
  const encodedCoreExecutionResponse = vmRunner.run(
    `
      Object.defineProperty(global, '__dataform_current_file', {
        configurable: true,
        get: function() { return __df_current(); }
      });
      ${
        hasWorkflowSettingsYaml
          ? `global.workflowSettingsYaml = (function() {
               try { return require("./workflow_settings.yaml"); }
               catch(e) { console.error("YAML require failed run_core:", e); }
             })();`
          : ""
      }
      ${hasDataformJson ? 'global.dataformJson = require("./dataform.json");' : ""}
      return require("@dataform/core").main("${encodedCoreExecutionRequest}")
    `,
    vmIndexFileName,
  );
  return decode64(dataform.CoreExecutionResponse, encodedCoreExecutionResponse);
}

function walkDirectoryForFilenames(projectDir: string, relativePath: string = ""): string[] {
  let paths: string[] = [];
  fs.readdirSync(path.join(projectDir, relativePath), { withFileTypes: true })
    .filter((directoryEntry) => directoryEntry.name !== "node_modules")
    .forEach((directoryEntry) => {
      if (directoryEntry.isDirectory()) {
        paths = paths.concat(walkDirectoryForFilenames(projectDir, directoryEntry.name));
        return;
      }
      const fileExtension = directoryEntry.name.split(".").slice(-1)[0];
      if (directoryEntry.isFile() && SOURCE_EXTENSIONS.includes(fileExtension)) {
        paths.push(directoryEntry.name);
      }
    });
  return paths.map((filename) => path.join(relativePath, filename));
}
