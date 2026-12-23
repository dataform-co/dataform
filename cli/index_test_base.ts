import { execFile, ExecFileOptionsWithStringEncoding } from "child_process";
import * as fs from "fs-extra";
import { dump as dumpYaml, load as loadYaml } from "js-yaml";
import * as os from "os";
import * as path from "path";

import { TEMPORARY_ENVIRONMENT_PREFIX } from "df/cli/api/commands/compile";
import { Logger } from "df/cli/console";
import { version } from "df/core/version";
import { dataform } from "df/protos/ts";
import {
  corePackageTarPath,
  getProcessResult,
  nodePath,
  npmPath,
  writeDefinitionFile,
  writeWorkflowSettingsFile,
} from "df/testing";
import { readTestCredentialsConfig, resolveCredentialsPath } from "df/testing/credentials";
import { TmpDirFixture } from "df/testing/fixtures";

const DEFAULT_PROJECT = "dataform-open-source";
const DEFAULT_LOCATION = "US";
const DEFAULT_LAKEHOUSE_CATALOG = "df_integration_test_catalog";
const DEFAULT_LAKEHOUSE_NAMESPACE = "df_integration_test_ns";

export const CREDENTIALS_PATH = resolveCredentialsPath();

const logger = new Logger(true);
const initialCredentialsConfig = readTestCredentialsConfig(CREDENTIALS_PATH);

function getCredentialsProjectId(): string {
  if (initialCredentialsConfig?.projectId) {
    return initialCredentialsConfig.projectId;
  }
  logger.log(`Project name not specified; defaulting to ${DEFAULT_PROJECT}`);
  return DEFAULT_PROJECT;
}

function getCredentialsLocation(): string {
  if (initialCredentialsConfig?.location) {
    return initialCredentialsConfig.location;
  }
  logger.log(`Location not specified; defaulting to ${DEFAULT_LOCATION}`);
  return DEFAULT_LOCATION;
}

export const INTEGRATION_TEST_PROJECT = getCredentialsProjectId();
export const INTEGRATION_TEST_LOCATION = getCredentialsLocation();
export const INTEGRATION_TEST_RESERVATION = `projects/${INTEGRATION_TEST_PROJECT}/locations/${INTEGRATION_TEST_LOCATION.toLowerCase()}/reservations/dataform-test`;
export const INTEGRATION_TEST_LAKEHOUSE_CATALOG =
  process.env.INTEGRATION_TEST_LAKEHOUSE_CATALOG || DEFAULT_LAKEHOUSE_CATALOG;
export const INTEGRATION_TEST_LAKEHOUSE_NAMESPACE =
  process.env.INTEGRATION_TEST_LAKEHOUSE_NAMESPACE || DEFAULT_LAKEHOUSE_NAMESPACE;
export const INTEGRATION_TEST_LAKEHOUSE_LOCATION =
  process.env.INTEGRATION_TEST_LAKEHOUSE_LOCATION || INTEGRATION_TEST_LOCATION;

export const cliEntryPointPath = path.resolve("packages/@dataform/cli/bundle.js");
const cliCoverageEntryPointPath = path.resolve("packages/@dataform/cli/bin_loader.js");

// Cached per-process template project initialized once with `dataform init` + `npm install`
// so tests don't repeat cold npm installations in every test case.
let baseProjectTemplatePromise: Promise<string> | undefined;

async function getBaseProjectTemplate(): Promise<string> {
  if (baseProjectTemplatePromise === undefined) {
    baseProjectTemplatePromise = (async () => {
      const tmpRoot = process.env.TEST_TMPDIR || os.tmpdir();
      const templateDir = fs.mkdtempSync(path.join(tmpRoot, "df_project_template_"));
      const npmCacheDir = fs.mkdtempSync(path.join(tmpRoot, "df_npm_cache_"));
      try {
        // Initialize a project using the CLI, don't install packages.
        const initResult = await runCli("init", [
          templateDir,
          INTEGRATION_TEST_PROJECT,
          INTEGRATION_TEST_LOCATION,
        ]);
        if (initResult.exitCode !== 0) {
          throw new Error(
            `dataform init failed (exit ${initResult.exitCode}): ${initResult.stderr}`,
          );
        }

        // Install packages manually to get around bazel read-only sandbox issues.
        const workflowSettingsPath = path.join(templateDir, "workflow_settings.yaml");
        const workflowSettings = dataform.WorkflowSettings.create(
          loadYaml(fs.readFileSync(workflowSettingsPath, "utf8")) as dataform.IWorkflowSettings,
        );
        delete workflowSettings.dataformCoreVersion;
        fs.writeFileSync(
          workflowSettingsPath,
          dumpYaml(dataform.WorkflowSettings.toObject(workflowSettings, { enums: String })),
        );
        fs.writeFileSync(
          path.join(templateDir, "package.json"),
          `{
  "dependencies":{
    "@dataform/core": "${version}"
  }
}`,
        );
        const npmResult = await getProcessResult(
          execFile(npmPath, [
            "install",
            "--prefix",
            templateDir,
            "--cache",
            npmCacheDir,
            corePackageTarPath,
          ]),
        );
        if (npmResult.exitCode !== 0) {
          throw new Error(`npm install failed (exit ${npmResult.exitCode}): ${npmResult.stderr}`);
        }
        process.once("exit", () => {
          try {
            fs.removeSync(templateDir);
          } catch {
            // Best-effort cleanup on process exit.
          }
        });
        return templateDir;
      } catch (e) {
        baseProjectTemplatePromise = undefined;
        fs.removeSync(templateDir);
        throw e;
      } finally {
        fs.removeSync(npmCacheDir);
      }
    })();
  }
  return baseProjectTemplatePromise;
}

export async function setupProject(
  _tmpDirFixture: TmpDirFixture,
  projectDir: string,
  workflowSettingsOverrides?: Partial<dataform.IWorkflowSettings>,
): Promise<string> {
  const templateDir = await getBaseProjectTemplate();
  await fs.copy(templateDir, projectDir);
  if (workflowSettingsOverrides) {
    const overrides = { ...workflowSettingsOverrides };
    delete overrides.dataformCoreVersion;
    alterWorkflowSettings(projectDir, overrides);
  }
  return projectDir;
}

export async function runCli(
  cmd: string,
  options: string[] = [],
  execOptions?: ExecFileOptionsWithStringEncoding,
): Promise<{
  exitCode: number;
  stdout: string;
  stderr: string;
}> {
  // Under `bazel coverage`, run the unbundled CLI entry point so V8 collects per-file
  // TypeScript coverage via `.js.map` source maps instead of the minified Rollup bundle.
  const entryPoint = process.env.COVERAGE_DIR ? cliCoverageEntryPointPath : cliEntryPointPath;
  const args = [entryPoint, cmd, ...options];
  return getProcessResult(execFile(nodePath, args, execOptions));
}

/** Writes a `workflow_settings.yaml` that pins `dataformCoreVersion` to `coreVersion`. */
export function writeWorkflowSettingsWithCoreVersion(projectDir: string, coreVersion: string) {
  writeWorkflowSettingsFile(projectDir, {
    defaultProject: INTEGRATION_TEST_PROJECT,
    defaultLocation: INTEGRATION_TEST_LOCATION,
    defaultDataset: "dataform",
    dataformCoreVersion: coreVersion,
  });
}

/**
 * Runs the CLI with its own temporary directory and npm cache, and reports the temporary
 * compilation environments the CLI left behind there (there should be none).
 */
export async function runCliWithTmpDir(
  tmpDirFixture: TmpDirFixture,
  cmd: string,
  options: string[],
): Promise<{ exitCode: number; stdout: string; stderr: string; leftoverEnvironments: string[] }> {
  const tmpDir = tmpDirFixture.createNewTmpDir();
  const result = await runCli(cmd, options, {
    env: { ...process.env, TMPDIR: tmpDir, NPM_CONFIG_CACHE: tmpDirFixture.createNewTmpDir() },
  });
  const leftoverEnvironments = fs
    .readdirSync(tmpDir)
    .filter((entry) => entry.startsWith(TEMPORARY_ENVIRONMENT_PREFIX));
  return { ...result, leftoverEnvironments };
}

export function alterWorkflowSettings(
  projectDir: string,
  workflowSettingsOverrides: Partial<dataform.IWorkflowSettings>,
): void {
  const workflowSettingsPath = path.join(projectDir, "workflow_settings.yaml");
  const existingSettings = loadYaml(
    fs.readFileSync(workflowSettingsPath, "utf8"),
  ) as dataform.IWorkflowSettings;
  const workflowSettings = dataform.WorkflowSettings.create({
    ...existingSettings,
    ...workflowSettingsOverrides,
  });
  fs.writeFileSync(
    workflowSettingsPath,
    dumpYaml(dataform.WorkflowSettings.toObject(workflowSettings, { enums: String })),
  );
}

export async function setupJitProject(
  tmpDirFixture: TmpDirFixture,
  projectDir: string,
  workflowSettingsOverrides?: Partial<dataform.IWorkflowSettings>,
): Promise<void> {
  await setupProject(tmpDirFixture, projectDir, workflowSettingsOverrides);
  writeDefinitionFile(
    projectDir,
    "jit_table.js",
    `publish("jit_table", {type: "table"}).jitCode(async (ctx) => { return "SELECT 1 as id"; })`,
  );
}
