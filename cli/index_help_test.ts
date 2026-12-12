import { expect } from "chai";

import * as fs from "fs-extra";
import * as path from "path";

import { runCli } from "df/cli/index_test_base";
import { suite, test } from "df/testing";
import { TmpDirFixture } from "df/testing/fixtures";

suite("help command", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);
  test("shows global help with the help command", async () => {
    const result = await runCli("help");
    expect(result.exitCode).equals(0);
    const output = result.stdout;
    expect(output).to.include("dataform [command]");
    expect(output).to.include("dataform init [project-dir] [default-database] [default-location]");
    expect(output).to.include("dataform install [project-dir]");
    expect(output).to.include("dataform init-creds [project-dir]");
    expect(output).to.include("dataform compile [project-dir]");
    expect(output).to.include("dataform test [project-dir]");
    expect(output).to.include("dataform run [project-dir]");
    expect(output).to.include("dataform format [project-dir]");
  });

  test("shows help for 'init' command", async () => {
    const result = await runCli("help", ["init"]);
    expect(result.exitCode).equals(0);
    const output = result.stdout;
    expect(output).to.include("Create a new dataform project.");
    expect(output).to.include("--iceberg");
    expect(output).to.include(
      "Initialize the project with workflow-level Iceberg tables configuration.",
    );
    expect(output).to.include("--lakehouse");
    expect(output).to.include(
      "Initialize the project with workflow-level Lakehouse configuration.",
    );
  });

  test("shows help for 'install' command", async () => {
    const result = await runCli("help", ["install"]);
    expect(result.exitCode).equals(0);
    const output = result.stdout;
    expect(output).to.include("Install a project's NPM dependencies.");
    expect(output).to.include("[project-dir]");
  });

  test("shows help for 'init-creds' command", async () => {
    const result = await runCli("help", ["init-creds"]);
    expect(result.exitCode).equals(0);
    const output = result.stdout;
    expect(output).to.include(
      "Create a .df-credentials.json file for Dataform to use when accessing BigQuery.",
    );
    expect(output).to.include("[project-dir]");
    expect(output).to.include("--test-connection");
    expect(output).to.include("If true, a test query will be run using your final credentials.");
  });

  test("shows help for 'compile' command", async () => {
    const result = await runCli("help", ["compile"]);
    expect(result.exitCode).equals(0);
    const output = result.stdout;
    expect(output).to.include("Compile the dataform project.");
    expect(output).to.include("--watch");
    expect(output).to.include("--json");
    expect(output).to.include("--quiet");
  });

  test("shows help for 'test' command", async () => {
    const result = await runCli("help", ["test"]);
    expect(result.exitCode).equals(0);
    const output = result.stdout;
    expect(output).to.include("Run the dataform project's unit tests.");
    expect(output).to.include("[project-dir]");
    expect(output).to.include("--credentials");
    expect(output).to.include("--timeout");
    expect(output).to.include("--default-database");
    expect(output).to.include("--schema-suffix");
  });

  test("shows help for 'run' command", async () => {
    const result = await runCli("help", ["run"]);
    expect(result.exitCode).equals(0);
    const output = result.stdout;
    expect(output).to.include("Run the dataform project.");
    expect(output).to.include("--dry-run");
    expect(output).to.include("--run-tests");
    expect(output).to.include("--action-retry-limit");
    expect(output).to.include("--actions");
    expect(output).to.include("--full-refresh");
    expect(output).to.include("--override-protected");
    expect(output).to.include("--include-deps");
    expect(output).to.include("--include-dependents");
    expect(output).to.include("--include-assertions");
    expect(output).to.include("--tags");
    expect(output).to.include("--job-labels");
    expect(output).to.include("--emit-lineage");
    expect(output).to.include("docs/lineage.md");
  });

  test("--include-assertions without a selector is rejected", async () => {
    const projectDir = tmpDirFixture.createNewTmpDir();

    fs.writeFileSync(
      path.join(projectDir, "workflow_settings.yaml"),
      "defaultProject: test-project\n",
    );

    const result = await runCli("run", [projectDir, "--include-assertions"]);

    expect(result.exitCode).not.equals(0);
    expect(result.stderr).to.include("--include-assertions");
  });

  test("shows help for 'format' command", async () => {
    const result = await runCli("help", ["format"]);
    expect(result.exitCode).equals(0);
    const output = result.stdout;
    expect(output).to.include("Format the dataform project's files.");
    expect(output).to.include("--check");
    expect(output).to.include(
      "Checks whether files are already formatted correctly, without modifying them.",
    );
    expect(output).to.include("--actions");
    expect(output).to.include("--ignore-js-files");
    expect(output).to.include("If set, only formats .sqlx files (skips .js files).");
  });
});
