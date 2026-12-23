import { expect } from "chai";
import { spawn } from "child_process";
import * as fs from "fs-extra";
import { dump as dumpYaml } from "js-yaml";
import * as path from "path";

import { TEMPORARY_ENVIRONMENT_PREFIX } from "df/cli/api/commands/compile";
import {
  alterWorkflowSettings,
  cliEntryPointPath,
  INTEGRATION_TEST_LOCATION,
  INTEGRATION_TEST_PROJECT,
  runCli,
  setupProject,
  writeWorkflowSettingsWithCoreVersion,
} from "df/cli/index_test_base";
import { version } from "df/core/version";
import { dataform } from "df/protos/ts";
import { getProcessResult, nodePath, suite, test, writeDefinitionFile } from "df/testing";
import { TmpDirFixture } from "df/testing/fixtures";

suite("compile", () => {
  suite("compile command", ({ afterEach }) => {
    const tmpDirFixture = new TmpDirFixture(afterEach);

    test(
      "compile throws an error when dataformCoreVersion not in workflow_settings.yaml and no " +
        "package.json exists",
      async () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        fs.writeFileSync(
          path.join(projectDir, "workflow_settings.yaml"),
          dumpYaml({ defaultProject: "dataform" }),
        );

        expect((await runCli("compile", [projectDir])).stderr).contains(
          "dataformCoreVersion must be specified either in workflow_settings.yaml or via a " +
            "package.json",
        );
      },
    );

    test("compile error when package.json and no package is installed", async () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "package.json"),
        `{
  "dependencies":{
    "@dataform/core": "${version}"
  }
}`,
      );
      fs.writeFileSync(
        path.join(projectDir, "dataform.json"),
        `{
  "defaultDatabase": "tada-analytics",
  "defaultSchema": "df_integration_test",
  "assertionSchema": "df_integration_test_assertions",
  "defaultLocation": "${INTEGRATION_TEST_LOCATION}"
}
`,
      );

      const stderr = (await runCli("compile", [projectDir])).stderr;
      expect(stderr).contains("Could not find @dataform/core:");
      expect(stderr).contains(
        "Run `dataform install` in the project directory to install the version from package.json.",
      );
    });

    test(
      "compile rejects @dataform/core with incompatible version",
      { timeout: 60000 },
      async () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        // dataformCoreVersion in workflow_settings.yaml triggers the stateless
        // install path (compile.ts copies to a tmp dir and runs `npm i`), so the
        // test exercises the same flow real users hit. 2.9.0 is the latest 2.x on
        // the registry; its major (2) is incompatible with the current CLI (3.x).
        fs.writeFileSync(
          path.join(projectDir, "workflow_settings.yaml"),
          dumpYaml({
            defaultProject: "dataform",
            dataformCoreVersion: "2.9.0",
          }),
        );

        // npm needs a writable cache; ~/.npm is read-only in the bazel sandbox.
        const npmCacheDir = tmpDirFixture.createNewTmpDir();
        const stderr = (
          await runCli("compile", [projectDir], {
            env: { ...process.env, NPM_CONFIG_CACHE: npmCacheDir },
          })
        ).stderr;
        expect(stderr).contains("@dataform/core 2.9.0 is not compatible with @dataform/cli");
        expect(stderr).contains("The CLI requires @dataform/core >=3.0.0 <4.0.0");
        expect(stderr).contains("Set `dataformCoreVersion:");
      },
    );

    // Core versions older than 3.0.57 can't tell which project file is running when the CLI
    // runs them in its VM, so the CLI patches them (the caller-file shim). These tests check
    // that the shim still gives actions the right fileName. 3.0.0 is MIN_SUPPORTED_CORE_VERSION
    // (cli/vm/compile.ts), so it must keep working when the CLI version goes up.
    ["3.0.0", "3.0.50"].forEach((coreVersion) => {
      test(
        `compile succeeds with @dataform/core ${coreVersion} via caller-file shim`,
        { timeout: 60000 },
        async () => {
          const projectDir = tmpDirFixture.createNewTmpDir();
          fs.writeFileSync(
            path.join(projectDir, "workflow_settings.yaml"),
            dumpYaml({
              defaultProject: INTEGRATION_TEST_PROJECT,
              defaultLocation: INTEGRATION_TEST_LOCATION,
              defaultDataset: "dataform",
              dataformCoreVersion: coreVersion,
            }),
          );
          writeDefinitionFile(
            projectDir,
            "example.sqlx",
            `config { type: "table" }\nSELECT 1 AS id`,
          );

          const npmCacheDir = tmpDirFixture.createNewTmpDir();
          const result = await runCli("compile", [projectDir, "--json"], {
            env: { ...process.env, NPM_CONFIG_CACHE: npmCacheDir },
          });

          expect(result.exitCode, `compile failed: ${result.stderr}`).equals(0);
          const compiled = JSON.parse(result.stdout);
          expect(compiled.tables).to.have.lengthOf(1);
          expect(compiled.tables[0].fileName).equals("definitions/example.sqlx");
        },
      );
    });

    ["package.json", "package-lock.json", "node_modules"].forEach((npmFile) => {
      test(`compile throws an error when dataformCoreVersion in workflow_settings.yaml and ${npmFile} is present`, async () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        fs.writeFileSync(
          path.join(projectDir, "workflow_settings.yaml"),
          dumpYaml({
            defaultProject: "dataform",
            dataformCoreVersion: "3.0.0",
          }),
        );
        const resolvedNpmPath = path.join(projectDir, npmFile);
        if (npmFile === "node_modules") {
          fs.mkdirSync(resolvedNpmPath);
        } else {
          fs.writeFileSync(resolvedNpmPath, "");
        }

        expect((await runCli("compile", [projectDir])).stderr).contains(
          `${npmFile}' unexpected; remove it and try again`,
        );
      });
    });

    for (const { label, yamlLine } of [
      {
        label: "file tarball specifier",
        yamlLine: 'dataformCoreVersion: "file:./custom-core.tgz"',
      },
      {
        label: "HTTPS tarball URL",
        yamlLine: 'dataformCoreVersion: "https://example.invalid/core.tgz"',
      },
      {
        label: "git URL specifier",
        yamlLine: 'dataformCoreVersion: "git+https://example.invalid/repo.git"',
      },
      { label: "npm alias specifier", yamlLine: 'dataformCoreVersion: "npm:semver@7.5.4"' },
      { label: "semver range", yamlLine: 'dataformCoreVersion: "^3.0.0"' },
      { label: "malformed dot prerelease", yamlLine: 'dataformCoreVersion: "3.0.0-."' },
      { label: "leading zero version", yamlLine: 'dataformCoreVersion: "03.0.0"' },
      { label: "non-string YAML array", yamlLine: 'dataformCoreVersion: ["3.0.0"]' },
    ]) {
      test(`compile rejects ${label} before creating temporary environment or invoking npm`, async () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        fs.writeFileSync(
          path.join(projectDir, "workflow_settings.yaml"),
          `defaultProject: dataform\n${yamlLine}\n`,
        );
        const missingTmpDir = path.join(tmpDirFixture.createNewTmpDir(), "must-not-be-used");
        const fakeBinDir = tmpDirFixture.createNewTmpDir();
        const npmCalledFile = path.join(tmpDirFixture.createNewTmpDir(), "npm-called");
        fs.writeFileSync(
          path.join(fakeBinDir, "npm"),
          `#!/bin/sh\ntouch "${npmCalledFile}"\nexit 1\n`,
          { mode: 0o755 },
        );
        fs.writeFileSync(
          path.join(fakeBinDir, "npm.cmd"),
          `@echo off\r\necho. > "${npmCalledFile}"\r\nexit /b 1\r\n`,
        );

        const result = await runCli("compile", [projectDir, "--verbose"], {
          env: {
            ...process.env,
            TMPDIR: missingTmpDir,
            TEMP: missingTmpDir,
            TMP: missingTmpDir,
            PATH: `${fakeBinDir}${path.delimiter}${process.env.PATH}`,
          },
        });

        expect(result.exitCode).equals(1);
        expect(result.stderr).contains("Invalid dataformCoreVersion");
        expect(result.stderr).contains("must be a valid semantic version");
        expect(result.stderr).not.contains("Using isolated environment");
        expect(result.stderr).not.contains("Copying project to temporary directory");
        expect(fs.existsSync(npmCalledFile)).equals(false);
        expect(fs.existsSync(missingTmpDir)).equals(false);
      });
    }

    test("install rejects invalid dataformCoreVersion in workflow_settings.yaml", async () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        'defaultProject: dataform\ndataformCoreVersion: "^3.0.0"\n',
      );

      const result = await runCli("install", [projectDir]);

      expect(result.exitCode).equals(1);
      expect(result.stderr).contains(
        'Invalid dataformCoreVersion "^3.0.0": must be a valid semantic version.',
      );
    });

    // Runs the CLI with a fake `npm` that records its pid, marks that it has started and then
    // hangs; once the installation has started, sends `signal` either to the CLI's whole process
    // group (like Ctrl+C in a terminal) or to the CLI process only (like `kill <pid>`), and reports
    // how the CLI exited. The fake `npm` makes the timing deterministic and needs no network.
    async function interruptDuringCoreInstallation(
      command: string,
      signal: "SIGINT" | "SIGTERM",
      target: "processGroup" | "cliProcess",
    ) {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsWithCoreVersion(projectDir, version);
      const tmpDir = tmpDirFixture.createNewTmpDir();
      const fakeBinDir = tmpDirFixture.createNewTmpDir();
      const npmPidFile = path.join(tmpDirFixture.createNewTmpDir(), "npm.pid");
      fs.writeFileSync(
        path.join(fakeBinDir, "npm"),
        `#!/bin/sh\necho $$ > "${npmPidFile}"\ntouch npm-started\nexec sleep 600\n`,
        { mode: 0o755 },
      );

      // A separate process group, like a job in a terminal.
      const cli = spawn(nodePath, [cliEntryPointPath, command, projectDir], {
        detached: true,
        env: {
          ...process.env,
          TMPDIR: tmpDir,
          PATH: `${fakeBinDir}${path.delimiter}${process.env.PATH}`,
        },
      });
      const result = getProcessResult(cli);
      const temporaryEnvironments = () =>
        fs.readdirSync(tmpDir).filter((entry) => entry.startsWith(TEMPORARY_ENVIRONMENT_PREFIX));
      try {
        await waitUntil(() =>
          temporaryEnvironments().some((entry) =>
            fs.existsSync(path.join(tmpDir, entry, "npm-started")),
          ),
        );
        process.kill(target === "processGroup" ? -cli.pid : cli.pid, signal);
      } catch (e) {
        process.kill(-cli.pid, "SIGKILL");
        throw e;
      }
      const { exitCode } = await result;

      const npmPid = Number(fs.readFileSync(npmPidFile, "utf8"));
      const npmStopped = await waitUntil(() => !isRunning(npmPid), 5000).then(
        () => true,
        () => false,
      );
      if (!npmStopped) {
        // Don't leave the fake npm behind when the test fails.
        process.kill(npmPid, "SIGKILL");
      }
      return { exitCode, leftoverEnvironments: temporaryEnvironments(), npmStopped };
    }

    // The fake npm, process groups and process.kill(-pid) are POSIX-only.
    if (process.platform !== "win32") {
      ["compile", "run"].forEach((command) => {
        test(
          `Ctrl+C during the @dataform/core installation of ${command} removes the temporary ` +
            "environment",
          { timeout: 60000 },
          async () => {
            const result = await interruptDuringCoreInstallation(command, "SIGINT", "processGroup");

            expect(result.exitCode).equals(130);
            expect(result.leftoverEnvironments).deep.equals([]);
            expect(result.npmStopped).equals(true);
          },
        );
      });

      test(
        "SIGTERM sent only to the CLI process stops npm and removes the temporary environment",
        { timeout: 60000 },
        async () => {
          const result = await interruptDuringCoreInstallation("compile", "SIGTERM", "cliProcess");

          expect(result.exitCode).equals(143);
          expect(result.npmStopped).equals(true);
          expect(result.leftoverEnvironments).deep.equals([]);
        },
      );
    }
  });

  suite("stateless-install project copy", ({ afterEach }) => {
    const tmpDirFixture = new TmpDirFixture(afterEach);

    // dataformCoreVersion triggers the stateless install path, where compile() copies the
    // project through the copy filter before compiling the copy.
    function setUpStatelessProject() {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        dumpYaml({
          defaultProject: INTEGRATION_TEST_PROJECT,
          defaultLocation: INTEGRATION_TEST_LOCATION,
          defaultDataset: "dataform",
          dataformCoreVersion: "3.0.50",
        }),
      );
      const env = { ...process.env, NPM_CONFIG_CACHE: tmpDirFixture.createNewTmpDir() };
      const compileProject = (args = ["--json"]) =>
        runCli("compile", [projectDir, ...args], { env });
      return { projectDir, compileProject };
    }

    test(
      "compiles inputs that definitions/ and includes/ reach through symlinks into gitignored paths",
      { timeout: 60000 },
      async () => {
        const { projectDir, compileProject } = setUpStatelessProject();
        fs.writeFileSync(path.join(projectDir, ".gitignore"), "generated/\n");
        // definitions -> generated/definitions, and includes/constants.js ->
        // ../generated/includes/constants.js, both inside the gitignored directory.
        fs.ensureDirSync(path.join(projectDir, "generated", "definitions", "nested"));
        fs.writeFileSync(
          path.join(projectDir, "generated", "definitions", "table.sqlx"),
          `config { type: "table" }\nSELECT "\${constants.VALUE}" AS id`,
        );
        fs.writeFileSync(
          path.join(projectDir, "generated", "definitions", "nested", "other_table.sqlx"),
          `config { type: "table" }\nSELECT 2 AS id`,
        );
        fs.ensureDirSync(path.join(projectDir, "generated", "includes"));
        fs.writeFileSync(
          path.join(projectDir, "generated", "includes", "constants.js"),
          `module.exports = { VALUE: "from_include" };`,
        );
        fs.symlinkSync(path.join("generated", "definitions"), path.join(projectDir, "definitions"));
        fs.ensureDirSync(path.join(projectDir, "includes"));
        fs.symlinkSync(
          path.join("..", "generated", "includes", "constants.js"),
          path.join(projectDir, "includes", "constants.js"),
        );

        const result = await compileProject();

        expect(result.exitCode, `compile failed: ${result.stderr}`).equals(0);
        const tables: dataform.ITable[] = JSON.parse(result.stdout).tables ?? [];
        expect(tables.map((table) => table.target.name).sort()).deep.equals([
          "other_table",
          "table",
        ]);
        expect(tables.find((table) => table.target.name === "table").query).contains(
          "from_include",
        );
      },
    );

    test(
      "compiles gitignored definitions reached through a symlink to the project root",
      { timeout: 60000 },
      async () => {
        const { projectDir, compileProject } = setUpStatelessProject();
        fs.writeFileSync(path.join(projectDir, ".gitignore"), "generated/\n");
        fs.ensureDirSync(path.join(projectDir, "generated"));
        fs.writeFileSync(
          path.join(projectDir, "generated", "table.sqlx"),
          `config { type: "table" }\nSELECT 1 AS id`,
        );
        // Compilation's glob follows definitions -> . into generated/.
        fs.symlinkSync(".", path.join(projectDir, "definitions"));

        const result = await compileProject();

        expect(result.exitCode, `compile failed: ${result.stderr}`).equals(0);
        const tables: dataform.ITable[] = JSON.parse(result.stdout).tables ?? [];
        expect(tables.map((table) => table.target.name)).deep.equals(["table"]);
      },
    );

    test(
      "explains a gitignored file actions.yaml references, removes the copy, and compiles it once re-included",
      { timeout: 60000 },
      async () => {
        const { projectDir, compileProject } = setUpStatelessProject();
        fs.writeFileSync(path.join(projectDir, ".gitignore"), "queries/\n");
        fs.ensureDirSync(path.join(projectDir, "definitions"));
        fs.writeFileSync(
          path.join(projectDir, "definitions", "actions.yaml"),
          dumpYaml({
            actions: [{ table: { name: "example", filename: "../queries/example.sql" } }],
          }),
        );
        fs.ensureDirSync(path.join(projectDir, "queries"));
        fs.writeFileSync(path.join(projectDir, "queries", "example.sql"), "SELECT 1 AS id");
        const excludedResult = await compileProject(["--json", "--verbose"]);

        expect(excludedResult.exitCode).not.equals(0);
        expect(excludedResult.stderr).contains(
          "'queries' is in the project but not in the copy compiled for dataformCoreVersion",
        );
        const copyPath = /Copying project to temporary directory: (.+)/.exec(
          excludedResult.stderr,
        )?.[1];
        expect(copyPath, excludedResult.stderr).to.not.equal(undefined);
        expect(fs.existsSync(copyPath)).equals(false);

        fs.writeFileSync(path.join(projectDir, ".dataformignore"), "!/queries/\n");
        const result = await compileProject();

        expect(result.exitCode, `compile failed: ${result.stderr}`).equals(0);
        const tables: dataform.ITable[] = JSON.parse(result.stdout).tables ?? [];
        expect(tables.map((table) => table.query.trim())).deep.equals(["SELECT 1 AS id"]);
      },
    );

    test(
      "explains a gitignored helper a definition requires, in JSON and console output",
      { timeout: 60000 },
      async () => {
        const { projectDir, compileProject } = setUpStatelessProject();
        fs.writeFileSync(path.join(projectDir, ".gitignore"), "lib/\n");
        fs.ensureDirSync(path.join(projectDir, "lib"));
        fs.writeFileSync(
          path.join(projectDir, "lib", "helper.js"),
          `module.exports = { VALUE: "from_helper" };`,
        );
        fs.ensureDirSync(path.join(projectDir, "definitions"));
        fs.writeFileSync(
          path.join(projectDir, "definitions", "table.js"),
          // Extensionless, as helpers are usually required.
          `const helper = require("lib/helper");\n` +
            `publish("table").query(\`SELECT "\${helper.VALUE}" AS id\`);`,
        );
        const note =
          "Note: 'lib' is in the project but not in the copy compiled for dataformCoreVersion, " +
          "because .gitignore or .dataformignore excludes it. If module 'lib/helper' is " +
          "there, re-include it in .dataformignore.";

        // An uncaught require() becomes a graph compilation error rather than a thrown one,
        // which is reported unchanged, with the note printed alongside it.
        const jsonResult = await compileProject();
        expect(jsonResult.exitCode).not.equals(0);
        const compilationErrors: dataform.ICompilationError[] = JSON.parse(jsonResult.stdout)
          .graphErrors.compilationErrors;
        expect(compilationErrors).to.have.length(1);
        // The runner may name the requiring file after the module.
        expect(compilationErrors[0].message).to.match(/^Cannot find module 'lib\/helper'/);
        expect(compilationErrors[0].message).not.contains(".dataformignore");
        expect(jsonResult.stderr).contains(note);
        const consoleResult = await compileProject([]);
        expect(consoleResult.stderr).contains(note);

        fs.writeFileSync(path.join(projectDir, ".dataformignore"), "!/lib/\n");
        const result = await compileProject();

        expect(result.exitCode, `compile failed: ${result.stderr}`).equals(0);
        const tables: dataform.ITable[] = JSON.parse(result.stdout).tables ?? [];
        expect(tables.map((table) => table.query.trim())).deep.equals([
          'SELECT "from_helper" AS id',
        ]);
      },
    );
  });

  suite("disable-assertions flag (compilation)", ({ afterEach, beforeEach }) => {
    const tmpDirFixture = new TmpDirFixture(afterEach);
    let projectDir: string;

    async function setupTestProject(): Promise<void> {
      await setupProject(tmpDirFixture, projectDir);

      writeDefinitionFile(
        projectDir,
        "test_assertion.sqlx",
        `
config { type: "assertion" }
SELECT 1 WHERE FALSE
`,
      );

      writeDefinitionFile(
        projectDir,
        "example_table.sqlx",
        `
config {
  type: "table",
  assertions: {
    uniqueKey: ["id"]
  }
}
SELECT 1 as id
`,
      );
    }

    beforeEach("setup test project", async () => {
      projectDir = tmpDirFixture.createNewTmpDir();
      await setupTestProject();
    });

    const expectedCompileResult = {
      assertions: [
        {
          canonicalTarget: {
            database: INTEGRATION_TEST_PROJECT,
            name: "dataform_example_table_assertions_uniqueKey_0",
            schema: "dataform_assertions",
          },
          dependencyTargets: [
            {
              database: INTEGRATION_TEST_PROJECT,
              name: "example_table",
              schema: "dataform",
            },
          ],
          disabled: true,
          fileName: "definitions/example_table.sqlx",
          parentAction: {
            database: INTEGRATION_TEST_PROJECT,
            name: "example_table",
            schema: "dataform",
          },
          query: `\nSELECT\n  *\nFROM (\n  SELECT\n    id,\n    COUNT(1) AS index_row_count\n  FROM \`${INTEGRATION_TEST_PROJECT}.dataform.example_table\`\n  GROUP BY id\n  ) AS data\nWHERE index_row_count > 1\n`,
          target: {
            database: INTEGRATION_TEST_PROJECT,
            name: "dataform_example_table_assertions_uniqueKey_0",
            schema: "dataform_assertions",
          },
        },
        {
          canonicalTarget: {
            database: INTEGRATION_TEST_PROJECT,
            name: "test_assertion",
            schema: "dataform_assertions",
          },
          disabled: true,
          fileName: "definitions/test_assertion.sqlx",
          query: "\n\nSELECT 1 WHERE FALSE\n",
          target: {
            database: INTEGRATION_TEST_PROJECT,
            name: "test_assertion",
            schema: "dataform_assertions",
          },
        },
      ],
      dataformCoreVersion: version,
      graphErrors: {},
      jitData: {},
      projectConfig: {
        assertionSchema: "dataform_assertions",
        defaultDatabase: INTEGRATION_TEST_PROJECT,
        defaultLocation: INTEGRATION_TEST_LOCATION,
        defaultSchema: "dataform",
        disableAssertions: true,
        warehouse: "bigquery",
      },
      tables: [
        {
          canonicalTarget: {
            database: INTEGRATION_TEST_PROJECT,
            name: "example_table",
            schema: "dataform",
          },
          enumType: "TABLE",
          fileName: "definitions/example_table.sqlx",
          hermeticity: "NON_HERMETIC",
          query: "\n\nSELECT 1 as id\n",
          target: {
            database: INTEGRATION_TEST_PROJECT,
            name: "example_table",
            schema: "dataform",
          },
          type: "table",
        },
      ],
      targets: [
        {
          database: INTEGRATION_TEST_PROJECT,
          name: "example_table",
          schema: "dataform",
        },
        {
          database: INTEGRATION_TEST_PROJECT,
          name: "dataform_example_table_assertions_uniqueKey_0",
          schema: "dataform_assertions",
        },
        {
          database: INTEGRATION_TEST_PROJECT,
          name: "test_assertion",
          schema: "dataform_assertions",
        },
      ],
    };

    test("with --disable-assertions flag", async () => {
      alterWorkflowSettings(projectDir, { disableAssertions: false });

      const compileResult = await runCli("compile", [projectDir, "--json", "--disable-assertions"]);

      expect(compileResult.exitCode).equals(0);
      expect(JSON.parse(compileResult.stdout)).deep.equals(expectedCompileResult);
    });

    test("with disableAssertions set in workflow_settings.yaml", async () => {
      alterWorkflowSettings(projectDir, { disableAssertions: true });

      const compileResult = await runCli("compile", [projectDir, "--json"]);

      expect(compileResult.exitCode).equals(0);
      expect(JSON.parse(compileResult.stdout)).deep.equals(expectedCompileResult);
    });
  });

  suite("compile node selection", ({ afterEach, beforeEach }) => {
    const tmpDirFixture = new TmpDirFixture(afterEach);

    const tableNames = (stdout: string): string[] =>
      JSON.parse(stdout)
        .tables.map((table: any) => table.target.name)
        .sort();

    let projectDir: string;

    beforeEach("setup test project", async () => {
      // Builds a project with three tables: upstream -> midstream -> downstream.
      projectDir = tmpDirFixture.createNewTmpDir();
      await setupProject(tmpDirFixture, projectDir);

      writeDefinitionFile(
        projectDir,
        "upstream.sqlx",
        `config { type: "table", tags: ["daily"] }\nSELECT 1 AS id`,
      );
      writeDefinitionFile(
        projectDir,
        "midstream.sqlx",
        `config { type: "table" }\nSELECT * FROM \${ref("upstream")}`,
      );
      writeDefinitionFile(
        projectDir,
        "downstream.sqlx",
        `config { type: "table" }\nSELECT * FROM \${ref("midstream")}`,
      );
    });

    test("no selector emits the entire graph", async () => {
      const result = await runCli("compile", [projectDir, "--json"]);
      expect(result.exitCode, result.stderr).equals(0);
      expect(tableNames(result.stdout)).deep.equals(["downstream", "midstream", "upstream"]);
    });

    test("an --output-actions or --output-tags with no entries is rejected", async () => {
      const cases: Array<[string[], string]> = [
        [["--output-actions"], "--output-actions needs at least one action."],
        [["--output-actions", ""], "--output-actions needs at least one action."],
        [
          ["--output-actions", "", "--output-actions", ""],
          "--output-actions needs at least one action.",
        ],
        [["--output-actions="], "--output-actions needs at least one action."],
        [["--output-actions", ","], "--output-actions needs at least one action."],
        [["--output-tags"], "--output-tags needs at least one tag."],
        [["--output-tags", ""], "--output-tags needs at least one tag."],
        [["--output-tags="], "--output-tags needs at least one tag."],
        // An empty selector no longer falls back to every action when deps are included.
        [
          ["--output-actions", "--output-include-deps"],
          "--output-actions needs at least one action.",
        ],
        [["--output-tags", "--output-include-dependents"], "--output-tags needs at least one tag."],
        // The other selector being non-empty doesn't make an empty one valid.
        [
          ["--output-actions", "midstream", "--output-tags", ""],
          "--output-tags needs at least one tag.",
        ],
      ];
      for (const [args, message] of cases) {
        const result = await runCli("compile", [projectDir, ...args, "--json"]);
        expect(result.exitCode, `${args.join(" ")}: ${result.stdout}`).equals(1);
        expect(result.stderr, args.join(" ")).contains(message);
        expect(result.stderr, args.join(" ")).contains(
          "To print every action, leave out --output-",
        );
        expect(result.stdout, args.join(" ")).equals("");
      }
    });

    test("empty entries next to a non-empty entry are kept", async () => {
      // Core accepts an empty tag. As before this change, `--output-tags daily,` also selects it.
      writeDefinitionFile(
        projectDir,
        "blank_tag.sqlx",
        `config { type: "table", tags: [""] }\nSELECT 1 AS id`,
      );
      for (const args of [
        ["--output-tags", "daily,"],
        ["--output-tags", "daily", ""],
      ]) {
        const result = await runCli("compile", [projectDir, ...args, "--json"]);
        expect(result.exitCode, result.stderr).equals(0);
        expect(tableNames(result.stdout), args.join(" ")).deep.equals(["blank_tag", "upstream"]);
      }
    });

    test("a whitespace-only entry is not treated as empty", async () => {
      const result = await runCli("compile", [projectDir, "--output-actions", " ", "--json"]);
      expect(result.exitCode, result.stderr).equals(0);
      expect(tableNames(result.stdout)).deep.equals([]);
    });

    test("--output-actions filters output to the selected action", async () => {
      const result = await runCli("compile", [
        projectDir,
        "--output-actions",
        "midstream",
        "--json",
      ]);
      expect(result.exitCode, result.stderr).equals(0);
      expect(tableNames(result.stdout)).deep.equals(["midstream"]);
      // `targets` is printed alongside the actions, so it must be pruned too.
      expect(JSON.parse(result.stdout).targets.map((target: any) => target.name)).deep.equals([
        "midstream",
      ]);
    });

    test("--output-actions supports '*' wildcards", async () => {
      const result = await runCli("compile", [projectDir, "--output-actions", "*stream", "--json"]);
      expect(result.exitCode, result.stderr).equals(0);
      expect(tableNames(result.stdout)).deep.equals(["downstream", "midstream", "upstream"]);

      const withDepsResult = await runCli("compile", [
        projectDir,
        "--output-actions",
        "*.mid*",
        "--output-include-deps",
        "--json",
      ]);
      expect(withDepsResult.exitCode, withDepsResult.stderr).equals(0);
      expect(tableNames(withDepsResult.stdout)).deep.equals(["midstream", "upstream"]);
    });

    test("--output-actions with --schema-suffix retains suffixed targets", async () => {
      const result = await runCli("compile", [
        projectDir,
        "--schema-suffix",
        "dev",
        "--output-actions",
        "midstream",
        "--json",
      ]);
      expect(result.exitCode, result.stderr).equals(0);
      const compiledGraph = JSON.parse(result.stdout);
      expect(compiledGraph.tables.map((table: any) => table.target)).deep.equals([
        {
          database: INTEGRATION_TEST_PROJECT,
          schema: "dataform_dev",
          name: "midstream",
        },
      ]);
      expect(compiledGraph.targets).deep.equals([
        {
          database: INTEGRATION_TEST_PROJECT,
          schema: "dataform_dev",
          name: "midstream",
        },
      ]);
    });

    test("--output-include-assertions includes assertions of upstream dependencies", async () => {
      writeDefinitionFile(
        projectDir,
        "asserted_upstream.sqlx",
        `config {
          type: "table",
          assertions: { uniqueKey: ["id"] }
        }
        SELECT 1 AS id`,
      );

      writeDefinitionFile(
        projectDir,
        "asserted_downstream.sqlx",
        `config { type: "table" }
        SELECT * FROM \${ref("asserted_upstream")}`,
      );

      const result = await runCli("compile", [
        projectDir,
        "--output-actions",
        "asserted_downstream",
        "--output-include-deps",
        "--output-include-assertions",
        "--json",
      ]);

      expect(result.exitCode, result.stderr).equals(0);

      const graph = JSON.parse(result.stdout);
      expect(graph.tables.map((table: any) => table.target.name).sort()).deep.equals([
        "asserted_downstream",
        "asserted_upstream",
      ]);
      expect(graph.assertions).to.have.length(1);
      expect(graph.assertions[0].parentAction.name).equals("asserted_upstream");
    });

    test("--output-include-assertions includes built-in assertions", async () => {
      writeDefinitionFile(
        projectDir,
        "asserted_table.sqlx",
        `config {
          type: "table",
          assertions: {
            uniqueKey: ["id"]
          }
        }
        SELECT 1 AS id`,
      );

      const withoutFlag = await runCli("compile", [
        projectDir,
        "--output-actions",
        "asserted_table",
        "--json",
      ]);

      expect(withoutFlag.exitCode, withoutFlag.stderr).equals(0);
      expect(JSON.parse(withoutFlag.stdout).assertions).deep.equals([]);

      const result = await runCli("compile", [
        projectDir,
        "--output-actions",
        "asserted_table",
        "--output-include-assertions",
        "--json",
      ]);

      expect(result.exitCode, result.stderr).equals(0);

      const graph = JSON.parse(result.stdout);
      expect(graph.tables.map((table: any) => table.target.name)).deep.equals(["asserted_table"]);
      expect(graph.assertions).to.have.length(1);
      expect(graph.assertions[0].parentAction.name).equals("asserted_table");
    });

    test("--output-filter supports --output-include-assertions", async () => {
      writeDefinitionFile(
        projectDir,
        "filtered_upstream.sqlx",
        `config {
          type: "table",
          assertions: { uniqueKey: ["id"] }
        }
        SELECT 1 AS id`,
      );

      writeDefinitionFile(
        projectDir,
        "filtered_downstream.sqlx",
        `config {
          type: "table",
          tags: ["filter_assertions_test"]
        }
        SELECT * FROM \${ref("filtered_upstream")}`,
      );

      const args = [
        projectDir,
        "--output-filter",
        "tags:filter_assertions_test",
        "--output-include-deps",
        "--json",
      ];

      const withoutFlag = await runCli("compile", args);
      expect(withoutFlag.exitCode, withoutFlag.stderr).equals(0);
      expect(JSON.parse(withoutFlag.stdout).assertions).deep.equals([]);

      const withFlag = await runCli("compile", [...args, "--output-include-assertions"]);
      expect(withFlag.exitCode, withFlag.stderr).equals(0);

      const graph = JSON.parse(withFlag.stdout);
      expect(graph.tables.map((table: any) => table.target.name).sort()).deep.equals([
        "filtered_downstream",
        "filtered_upstream",
      ]);
      expect(graph.assertions.map((a: any) => a.parentAction.name)).deep.equals([
        "filtered_upstream",
      ]);
    });

    test("--output-tags supports --output-include-assertions", async () => {
      writeDefinitionFile(
        projectDir,
        "tagged_asserted.sqlx",
        `config {
          type: "table",
          tags: ["assertion_test"],
          assertions: { uniqueKey: ["id"] }
        }
        SELECT 1 AS id`,
      );

      const result = await runCli("compile", [
        projectDir,
        "--output-tags",
        "assertion_test",
        "--output-include-assertions",
        "--json",
      ]);

      expect(result.exitCode, result.stderr).equals(0);

      const graph = JSON.parse(result.stdout);
      expect(graph.tables.map((table: any) => table.target.name)).deep.equals(["tagged_asserted"]);
      expect(graph.assertions.map((assertion: any) => assertion.parentAction.name)).deep.equals([
        "tagged_asserted",
      ]);
    });

    test("--output-actions --output-include-deps pulls in upstream dependencies", async () => {
      const result = await runCli("compile", [
        projectDir,
        "--output-actions",
        "midstream",
        "--output-include-deps",
        "--json",
      ]);
      expect(result.exitCode, result.stderr).equals(0);
      expect(tableNames(result.stdout)).deep.equals(["midstream", "upstream"]);
    });

    test("--output-actions --output-include-dependents pulls in downstream dependents", async () => {
      const result = await runCli("compile", [
        projectDir,
        "--output-actions",
        "midstream",
        "--output-include-dependents",
        "--json",
      ]);
      expect(result.exitCode, result.stderr).equals(0);
      expect(tableNames(result.stdout)).deep.equals(["downstream", "midstream"]);
    });

    test("--mermaid prints a flowchart of the (filtered) graph", async () => {
      const result = await runCli("compile", [
        projectDir,
        "--output-actions",
        "midstream",
        "--output-include-deps",
        "--mermaid",
      ]);
      expect(result.exitCode, result.stderr).equals(0);
      const lines = result.stdout.trim().split("\n");
      expect(lines[0]).equals("graph LR");
      const nodeLine = (name: string) => lines.find((line) => line.endsWith(`.${name} [table]"]`));
      const idOf = (name: string) => nodeLine(name)?.trim().split("[")[0];
      expect(idOf("upstream")).to.match(/^n[0-9a-f]{8}$/);
      expect(idOf("midstream")).to.match(/^n[0-9a-f]{8}$/);
      // Sorted by target, so midstream comes before upstream.
      expect(lines.indexOf(nodeLine("midstream"))).lessThan(lines.indexOf(nodeLine("upstream")));
      expect(lines.filter((line) => line.includes("-->"))).deep.equals([
        `  ${idOf("upstream")} --> ${idOf("midstream")}`,
      ]);
    });

    test("--mermaid shows dependencies outside the selection as plain nodes", async () => {
      const result = await runCli("compile", [
        projectDir,
        "--output-actions",
        "midstream",
        "--mermaid",
      ]);
      expect(result.exitCode, result.stderr).equals(0);
      const nodeLines = result.stdout
        .trim()
        .split("\n")
        .filter((line) => line.includes('["'));
      expect(nodeLines.map((line) => line.replace(/^.*\["[^.]*\./, ""))).deep.equals([
        'midstream [table]"]',
        'upstream"]',
      ]);
    });

    test("--mermaid warns on stderr when the diagram is too large to render", async () => {
      writeDefinitionFile(
        projectDir,
        "chain.js",
        `for (let i = 1; i <= 501; i++) {
          operate("c" + i).dependencies(["c" + (i - 1)]).queries("SELECT 1");
        }
        operate("c0").queries("SELECT 1");`,
      );
      const result = await runCli("compile", [projectDir, "--mermaid"]);
      expect(result.exitCode, result.stderr).equals(0);
      expect(result.stdout.startsWith("graph LR\n")).equals(true);
      expect(result.stdout).not.contains("Warning");
      expect(result.stdout.split("\n").filter((line) => line.includes(" --> ")).length).equals(503);
      expect(result.stderr).contains("Warning: this diagram has 503 edges");
    });

    test("--mermaid prints no warning for a diagram within the limits", async () => {
      const result = await runCli("compile", [projectDir, "--mermaid"]);
      expect(result.exitCode, result.stderr).equals(0);
      expect(result.stderr).not.contains("Warning");
    });

    test("--mermaid cannot be combined with --json or --dot", async () => {
      for (const other of ["--json", "--dot"]) {
        const result = await runCli("compile", [projectDir, "--mermaid", other]);
        expect(result.exitCode).not.equals(0);
        expect(result.stderr).contains("mutually exclusive");
      }
    });

    test("--output-tags filters output to actions carrying the tag", async () => {
      const result = await runCli("compile", [projectDir, "--output-tags", "daily", "--json"]);
      expect(result.exitCode, result.stderr).equals(0);
      expect(tableNames(result.stdout)).deep.equals(["upstream"]);
    });

    test("selector matching nothing emits an empty graph and exits zero", async () => {
      const result = await runCli("compile", [projectDir, "--output-actions", "nope", "--json"]);
      expect(result.exitCode, result.stderr).equals(0);
      expect(tableNames(result.stdout)).deep.equals([]);
    });

    test("--output-filter filters output with a tag filter", async () => {
      const result = await runCli("compile", [
        projectDir,
        "--output-filter",
        "tags:daily",
        "--json",
      ]);
      expect(result.exitCode, result.stderr).equals(0);
      expect(tableNames(result.stdout)).deep.equals(["upstream"]);
    });

    test("--output-filter supports negation, including a leading '-' with '='", async () => {
      for (const args of [["--output-filter", "NOT tags:daily"], ["--output-filter=-tags:daily"]]) {
        const result = await runCli("compile", [projectDir, ...args, "--json"]);
        expect(result.exitCode, result.stderr).equals(0);
        expect(tableNames(result.stdout)).deep.equals(["downstream", "midstream"]);
      }
    });

    test("--output-filter --output-include-dependents expands the filtered selection", async () => {
      const result = await runCli("compile", [
        projectDir,
        "--output-filter",
        "tags:daily",
        "--output-include-dependents",
        "--json",
      ]);
      expect(result.exitCode, result.stderr).equals(0);
      expect(tableNames(result.stdout)).deep.equals(["downstream", "midstream", "upstream"]);
    });

    test("--output-filter matching nothing emits an empty graph", async () => {
      const result = await runCli("compile", [
        projectDir,
        "--output-filter",
        "tags:nope",
        "--json",
      ]);
      expect(result.exitCode, result.stderr).equals(0);
      expect(tableNames(result.stdout)).deep.equals([]);
    });

    for (const [label, args, message] of [
      ["an invalid filter", ["--output-filter", "tags:daily-run"], "must be double-quoted"],
      ["an empty filter", ["--output-filter", ""], "--output-filter needs a filter expression"],
      [
        "a repeated filter",
        ["--output-filter", "tags:a", "--output-filter", "tags:b"],
        "--output-filter can only be given once",
      ],
      [
        "a filter combined with --output-tags",
        ["--output-filter", "tags:a", "--output-tags", "b"],
        "--output-filter cannot be combined with --output-tags",
      ],
    ] as Array<[string, string[], string]>) {
      test(`--output-filter rejects ${label}`, async () => {
        const result = await runCli("compile", [projectDir, ...args, "--json"]);
        expect(result.exitCode).not.equals(0);
        expect(result.stderr).contains(message);
      });
    }

    test("--output-include-deps without a selector is rejected", async () => {
      const result = await runCli("compile", [projectDir, "--output-include-deps", "--json"]);
      expect(result.exitCode).not.equals(0);
      expect(result.stderr).contains("--output-include-deps");
    });

    test("--output-include-assertions without a selector is rejected", async () => {
      const result = await runCli("compile", [projectDir, "--output-include-assertions", "--json"]);

      expect(result.exitCode).not.equals(0);
      expect(result.stderr).contains("--output-include-assertions");
    });

    test("--output-actions selects by unqualified alias and rejects qualified aliases", async () => {
      writeDefinitionFile(
        projectDir,
        "midstream.sqlx",
        `config { type: "table", alias: "mid" }\nSELECT * FROM \${ref("upstream")}`,
      );

      const ok = await runCli("compile", [
        projectDir,
        "--output-actions",
        "mid",
        "--output-include-deps",
        "--json",
      ]);
      expect(ok.exitCode, ok.stderr).equals(0);
      expect(tableNames(ok.stdout)).deep.equals(["midstream", "upstream"]);

      const bad = await runCli("compile", [projectDir, "--output-actions", "dataform.mid"]);
      expect(bad.exitCode).not.equals(0);
      expect(`${bad.stdout}\n${bad.stderr}`).contains('Action alias "mid" cannot be qualified');
    });
  });

  suite("extension config", ({ afterEach }) => {
    const tmpDirFixture = new TmpDirFixture(afterEach);

    test("compile succeeds with extension set in workflow_settings.yaml", async () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      await setupProject(tmpDirFixture, projectDir, {
        defaultDataset: "dataform",
        defaultAssertionDataset: "dataform_assertions",
        extension: {
          name: "test-extension",
          compilationMode: dataform.ExtensionCompilationMode.PROLOGUE,
        },
      });

      const compileResult = await runCli("compile", [projectDir]);

      expect(compileResult.exitCode).equals(0);
      expect(compileResult.stdout).contains("Compiled 0 action(s).");
    });
  });
});

function isRunning(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return e.code === "EPERM";
  }
}

async function waitUntil(condition: () => boolean, timeoutMillis = 30000) {
  const deadline = Date.now() + timeoutMillis;
  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error(`Condition not met within ${timeoutMillis}ms`);
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
}
