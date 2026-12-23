import { expect } from "chai";
import * as fs from "fs-extra";
import * as path from "path";

import * as dfapi from "df/cli/api";
import { BigQueryDbAdapter } from "df/cli/api/dbadapters/bigquery";
import {
  alterWorkflowSettings,
  CREDENTIALS_PATH,
  INTEGRATION_TEST_LOCATION,
  INTEGRATION_TEST_PROJECT,
  INTEGRATION_TEST_RESERVATION,
  runCli,
  setupProject,
} from "df/cli/index_test_base";
import { version } from "df/core/version";
import { dataform } from "df/protos/ts";
import { suite, test, writeDefinitionFile } from "df/testing";
import { dropDatasets, dropStaleDatasets, makeUniqueSuffix } from "df/testing/bigquery";
import { integrationSuite } from "df/testing/credentials";
import { TmpDirFixture } from "df/testing/fixtures";

const OPERATIONS_DATASET = "dataform_e2e_ops";
const JSON_OUTPUT_DATASET = "dataform_e2e_json";

integrationSuite("run e2e", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  test("golden path with package.json", async () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    await setupProject(tmpDirFixture, projectDir);

    // Write a simple file to the project.
    writeDefinitionFile(
      projectDir,
      "example.sqlx",
      `
config { type: "table", tags: ["someTag"] }
select 1 as \${dataform.projectConfig.vars.testVar2}
`,
    );

    // Compile the project using the CLI.
    const compileResult = await runCli("compile", [
      projectDir,
      "--json",
      "--vars=testVar1=testValue1,testVar2=testValue2",
      "--schema-suffix=test_schema_suffix",
    ]);

    expect(compileResult.exitCode).equals(0);

    expect(JSON.parse(compileResult.stdout)).deep.equals({
      tables: [
        {
          type: "table",
          enumType: "TABLE",
          target: {
            database: INTEGRATION_TEST_PROJECT,
            schema: "dataform_test_schema_suffix",
            name: "example",
          },
          canonicalTarget: {
            schema: "dataform",
            name: "example",
            database: INTEGRATION_TEST_PROJECT,
          },
          query: "\n\nselect 1 as testValue2\n",
          fileName: "definitions/example.sqlx",
          hermeticity: "NON_HERMETIC",
          tags: ["someTag"],
        },
      ],
      projectConfig: {
        warehouse: "bigquery",
        defaultSchema: "dataform",
        assertionSchema: "dataform_assertions",
        defaultDatabase: INTEGRATION_TEST_PROJECT,
        defaultLocation: INTEGRATION_TEST_LOCATION,
        vars: {
          testVar1: "testValue1",
          testVar2: "testValue2",
        },
        schemaSuffix: "test_schema_suffix",
      },
      graphErrors: {},
      jitData: {},
      dataformCoreVersion: version,
      targets: [
        {
          database: INTEGRATION_TEST_PROJECT,
          schema: "dataform_test_schema_suffix",
          name: "example",
        },
      ],
    });

    // Build the execution graph.
    const runResult = await runCli("run", [
      projectDir,
      "--credentials",
      CREDENTIALS_PATH,
      "--build-only",
      "--json",
      "--vars=testVar1=testValue1,testVar2=testValue2",
      "--default-location=europe",
      "--tags=someTag,someOtherTag",
      "--actions=example,someOtherAction",
    ]);

    if (runResult.exitCode !== 0 || runResult.stdout.trim().length === 0) {
      console.error("GOLDEN PATH FAILED. STDERR:", runResult.stderr);
    }
    expect(runResult.exitCode).equals(0);
    // Only the entries that match no action are reported, on stderr.
    expect(runResult.stderr).contains('Warning: --tags entry "someOtherTag" matched no actions.');
    expect(runResult.stderr).contains(
      'Warning: --actions entry "someOtherAction" matched no actions.',
    );
    expect(runResult.stderr).not.contains('entry "someTag"');
    expect(runResult.stderr).not.contains('entry "example"');

    expect(JSON.parse(runResult.stdout)).deep.equals({
      actions: [
        {
          fileName: "definitions/example.sqlx",
          hermeticity: "NON_HERMETIC",
          tableType: "table",
          target: {
            database: INTEGRATION_TEST_PROJECT,
            name: "example",
            schema: "dataform",
          },
          tasks: [
            {
              statement: `create or replace table \`${INTEGRATION_TEST_PROJECT}.dataform.example\` as \n\nselect 1 as testValue2`,
              type: "statement",
            },
          ],
          type: "table",
        },
      ],
      jitData: {},
      projectConfig: {
        assertionSchema: "dataform_assertions",
        defaultDatabase: INTEGRATION_TEST_PROJECT,
        defaultLocation: "europe",
        defaultSchema: "dataform",
        warehouse: "bigquery",
        vars: {
          testVar1: "testValue1",
          testVar2: "testValue2",
        },
      },
      runConfig: {
        fullRefresh: false,
        overrideProtected: false,
        tags: ["someTag", "someOtherTag"],
        actions: ["example", "someOtherAction"],
      },
      warehouseState: {},
    });
  });

  suite("disable-assertions flag (run)", ({ beforeEach }) => {
    let projectDir: string;

    beforeEach("setup test project", async () => {
      projectDir = tmpDirFixture.createNewTmpDir();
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
    });

    const expectedExecutionGraph = {
      actions: [
        {
          fileName: "definitions/example_table.sqlx",
          hermeticity: "NON_HERMETIC",
          tableType: "table",
          target: {
            database: INTEGRATION_TEST_PROJECT,
            name: "example_table",
            schema: "dataform",
          },
          tasks: [
            {
              statement: `create or replace table \`${INTEGRATION_TEST_PROJECT}.dataform.example_table\` as \n\nSELECT 1 as id`,
              type: "statement",
            },
          ],
          type: "table",
        },
        {
          fileName: "definitions/test_assertion.sqlx",
          hermeticity: "HERMETIC",
          target: {
            database: INTEGRATION_TEST_PROJECT,
            name: "test_assertion",
            schema: "dataform_assertions",
          },
          type: "assertion",
        },
      ],
      jitData: {},
      projectConfig: {
        assertionSchema: "dataform_assertions",
        defaultDatabase: INTEGRATION_TEST_PROJECT,
        defaultLocation: INTEGRATION_TEST_LOCATION,
        defaultSchema: "dataform",
        disableAssertions: true,
        warehouse: "bigquery",
      },
      runConfig: {
        actions: ["test_assertion", "example_table"],
        fullRefresh: false,
        overrideProtected: false,
      },
      warehouseState: {},
    };

    test("with --disable-assertions flag", async () => {
      alterWorkflowSettings(projectDir, { disableAssertions: false });

      const runResult = await runCli("run", [
        projectDir,
        "--credentials",
        CREDENTIALS_PATH,
        "--build-only",
        "--json",
        "--disable-assertions",
        "--actions=test_assertion,example_table",
      ]);

      if (runResult.exitCode !== 0 || runResult.stdout.trim().length === 0) {
        console.error("ASSERTIONS TEST FAILED. STDERR:", runResult.stderr);
      }
      expect(runResult.exitCode).equals(0);
      expect(JSON.parse(runResult.stdout)).deep.equals(expectedExecutionGraph);
    });

    test("with disableAssertions set in workflow_settings.yaml", async () => {
      alterWorkflowSettings(projectDir, { disableAssertions: true });

      const runResult = await runCli("run", [
        projectDir,
        "--credentials",
        CREDENTIALS_PATH,
        "--build-only",
        "--json",
        "--actions=test_assertion,example_table",
      ]);

      if (runResult.exitCode !== 0 || runResult.stdout.trim().length === 0) {
        console.error("ASSERTIONS TEST FAILED. STDERR:", runResult.stderr);
      }
      expect(runResult.exitCode).equals(0);
      expect(JSON.parse(runResult.stdout)).deep.equals(expectedExecutionGraph);
    });

    test("with --job-labels flag", async () => {
      alterWorkflowSettings(projectDir, { disableAssertions: false });

      const runResult = await runCli("run", [
        projectDir,
        "--credentials",
        CREDENTIALS_PATH,
        "--build-only",
        "--json",
        "--disable-assertions",
        "--actions=test_assertion,example_table",
        "--job-labels=env=testing,team=dataform",
      ]);

      if (runResult.exitCode !== 0 || runResult.stdout.trim().length === 0) {
        console.error("ASSERTIONS TEST FAILED. STDERR:", runResult.stderr);
      }
      expect(runResult.exitCode).equals(0);
      expect(JSON.parse(runResult.stdout)).deep.equals(expectedExecutionGraph);
    });
  });

  suite("--default-reservation flag", ({ beforeEach }) => {
    let projectDir: string;

    beforeEach("setup test project", async () => {
      projectDir = tmpDirFixture.createNewTmpDir();
      await setupProject(tmpDirFixture, projectDir);

      writeDefinitionFile(
        projectDir,
        "example_table.sqlx",
        `
config { type: "table" }
SELECT 1 as id
`,
      );
    });

    test("--default-reservation flag is applied to projectConfig in compile output", async () => {
      const compileResult = await runCli("compile", [
        projectDir,
        "--json",
        `--default-reservation=${INTEGRATION_TEST_RESERVATION}`,
      ]);

      expect(compileResult.exitCode).equals(0);
      const compiledGraph = JSON.parse(compileResult.stdout);
      expect(compiledGraph.projectConfig).deep.equals({
        warehouse: "bigquery",
        defaultSchema: "dataform",
        assertionSchema: "dataform_assertions",
        defaultDatabase: INTEGRATION_TEST_PROJECT,
        defaultLocation: INTEGRATION_TEST_LOCATION,
        defaultReservation: INTEGRATION_TEST_RESERVATION,
      });
    });

    test("--default-reservation flag is applied to projectConfig in run --build-only output", async () => {
      const runResult = await runCli("run", [
        projectDir,
        "--credentials",
        CREDENTIALS_PATH,
        "--build-only",
        "--json",
        `--default-reservation=${INTEGRATION_TEST_RESERVATION}`,
        "--actions=example_table",
      ]);

      expect(runResult.exitCode).equals(0);
      const executionGraph = JSON.parse(runResult.stdout);
      expect(executionGraph.projectConfig).deep.equals({
        warehouse: "bigquery",
        defaultSchema: "dataform",
        assertionSchema: "dataform_assertions",
        defaultDatabase: INTEGRATION_TEST_PROJECT,
        defaultLocation: INTEGRATION_TEST_LOCATION,
        defaultReservation: INTEGRATION_TEST_RESERVATION,
      });
    });
  });

  suite("unit tests", ({ beforeEach }) => {
    // Returns rows a, b. Tests below expect them in another order.
    const LETTERS_DATASET = `
config { type: "table" }
SELECT letter FROM UNNEST(["a", "b"]) AS letter ORDER BY letter
`;
    let projectDir: string;

    beforeEach("setup test project", async () => {
      projectDir = tmpDirFixture.createNewTmpDir();
      await setupProject(tmpDirFixture, projectDir);
      // Write a simple file to the project.
      writeDefinitionFile(
        projectDir,
        "example.sqlx",
        `
config { type: "table" }
select 1
`,
      );
    });

    test("golden with successful unit test", async () => {
      // Write a simple passing test to the project.
      writeDefinitionFile(
        projectDir,
        "example_test.sqlx",
        `
config { type: "test", dataset: "example" }
select 1
`,
      );

      // Run tests using the CLI.
      const testResult = await runCli("test", [
        projectDir,
        "--credentials",
        CREDENTIALS_PATH,
        "--json",
      ]);

      expect(testResult.exitCode).equals(0);

      expect(JSON.parse(testResult.stdout)).deep.equals([
        {
          name: "example_test",
          successful: true,
        },
      ]);
    });

    test("golden with failed unit test", async () => {
      // Write a simple failing test to the project.
      writeDefinitionFile(
        projectDir,
        "example_test.sqlx",
        `
config { type: "test", dataset: "example" }
select 2
`,
      );

      // Run tests using the CLI.
      const testResult = await runCli("test", [
        projectDir,
        "--credentials",
        CREDENTIALS_PATH,
        "--json",
      ]);

      expect(testResult.exitCode).equals(1);

      expect(JSON.parse(testResult.stdout)).deep.equals([
        {
          name: "example_test",
          successful: false,
          messages: ['For row 0 and column "f0_": expected "2", but saw "1".'],
        },
      ]);
    });

    test("ignoreRowOrder passes when only the row order differs", async () => {
      writeDefinitionFile(projectDir, "letters.sqlx", LETTERS_DATASET);
      writeDefinitionFile(
        projectDir,
        "letters_test.sqlx",
        `
config { type: "test", dataset: "letters", ignoreRowOrder: true }
SELECT letter FROM UNNEST(["b", "a"]) AS letter WITH OFFSET ORDER BY offset
`,
      );

      const testResult = await runCli("test", [
        projectDir,
        "--credentials",
        CREDENTIALS_PATH,
        "--json",
      ]);

      expect(testResult.exitCode).equals(0);
      expect(JSON.parse(testResult.stdout)).deep.equals([
        { name: "letters_test", successful: true },
      ]);
    });

    test("ignoreRowOrder lists missing and unexpected rows", async () => {
      writeDefinitionFile(projectDir, "letters.sqlx", LETTERS_DATASET);
      writeDefinitionFile(
        projectDir,
        "letters_test.sqlx",
        `
config { type: "test", dataset: "letters", ignoreRowOrder: true }
SELECT letter FROM UNNEST(["c", "a"]) AS letter WITH OFFSET ORDER BY offset
`,
      );

      const testResult = await runCli("test", [
        projectDir,
        "--credentials",
        CREDENTIALS_PATH,
        "--json",
      ]);

      expect(testResult.exitCode).equals(1);
      expect(JSON.parse(testResult.stdout)).deep.equals([
        {
          name: "letters_test",
          successful: false,
          messages: [
            "Ignoring row order, 1 expected row was missing and 1 unexpected row was found.",
            'Missing row (expected 1, saw 0): {"letter": "c"}',
            'Unexpected row (expected 0, saw 1): {"letter": "b"}',
          ],
        },
      ]);
    });
  });

  suite("operations", ({ before, after }) => {
    const dbadapter = new BigQueryDbAdapter(dfapi.credentials.read(CREDENTIALS_PATH));
    const uniqueDataset = `${OPERATIONS_DATASET}_${makeUniqueSuffix()}`;

    before("drop stale datasets", async () => {
      await dropStaleDatasets(dbadapter, {
        project: INTEGRATION_TEST_PROJECT,
        location: INTEGRATION_TEST_LOCATION,
        prefixes: [OPERATIONS_DATASET],
      });
    });

    after("drop datasets", async () => {
      await dropDatasets(dbadapter, INTEGRATION_TEST_PROJECT, [uniqueDataset]);
    });

    test("statements separated by --- run as a single script", { timeout: 120000 }, async () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      await setupProject(tmpDirFixture, projectDir, { defaultDataset: uniqueDataset });
      // The variable declared in the first statement is only visible to the second one if
      // both run in the same script.
      writeDefinitionFile(
        projectDir,
        "multi_statement_operation.sqlx",
        `
config { type: "operations" }
DECLARE min_id INT64 DEFAULT 0;
---
SELECT * FROM (SELECT 1 AS id) WHERE id >= min_id
`,
      );

      const runResult = await runCli("run", [
        projectDir,
        "--credentials",
        CREDENTIALS_PATH,
        "--actions=multi_statement_operation",
      ]);

      expect(
        runResult.exitCode,
        `stdout:\n${runResult.stdout}\nstderr:\n${runResult.stderr}`,
      ).equals(0);
      expect(runResult.stdout).to.include("Operation completed successfully");
    });
  });

  suite("run --timeout deprecation", ({ beforeEach }) => {
    let projectDir: string;

    beforeEach("setup test project", () => {
      projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        `defaultProject: ${INTEGRATION_TEST_PROJECT}\ndefaultLocation: ${INTEGRATION_TEST_LOCATION}\n`,
      );
    });

    test("--timeout on run emits deprecation notice pointing to --execution-timeout", async () => {
      // The notice fires in the run handler before compile. Yargs validation
      // requires workflow_settings.yaml to exist, but compile can fail after that
      // — we only assert on stderr for the notice line.
      const runResult = await runCli("run", [
        projectDir,
        "--credentials",
        CREDENTIALS_PATH,
        "--timeout",
        "30s",
      ]);

      expect(runResult.stderr).to.match(
        /--timeout only bounds project compilation[\s\S]*use --execution-timeout/,
      );
    });

    test("--timeout on run does NOT emit notice when --execution-timeout is also set", async () => {
      const runResult = await runCli("run", [
        projectDir,
        "--credentials",
        CREDENTIALS_PATH,
        "--timeout",
        "30s",
        "--execution-timeout",
        "10m",
      ]);

      expect(runResult.stderr).to.not.match(/--timeout only bounds project compilation/);
    });
  });

  test("--filter selects actions by tag filter, plus their dependents", async () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    await setupProject(tmpDirFixture, projectDir);
    writeDefinitionFile(
      projectDir,
      "both.sqlx",
      `config { type: "view", tags: ["a", "b"] }\nSELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "only_a.sqlx",
      `config { type: "view", tags: ["a"] }\nSELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "a_and_c.sqlx",
      `config { type: "view", tags: ["a", "c"] }\nSELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "both_child.sqlx",
      `config { type: "view" }\nSELECT * FROM \${ref("both")}`,
    );
    // Only selected if the filter were read as (tags:a AND tags:b) OR NOT tags:c.
    writeDefinitionFile(projectDir, "untagged.sqlx", `config { type: "view" }\nSELECT 1 AS id`);

    const result = await runCli("run", [
      projectDir,
      "--credentials",
      CREDENTIALS_PATH,
      "--build-only",
      "--json",
      "--filter",
      "tags:a AND tags:b OR NOT tags:c",
      "--include-dependents",
    ]);

    // OR binds tighter: tags:a AND (tags:b OR NOT tags:c).
    expect(result.exitCode, `stdout:\n${result.stdout}\nstderr:\n${result.stderr}`).equals(0);
    const executionGraph = JSON.parse(result.stdout);
    expect(
      executionGraph.actions.map((action: dataform.IExecutionAction) => action.target.name).sort(),
    ).deep.equals(["both", "both_child", "only_a"]);
    expect(executionGraph.runConfig.filter).equals("tags:a AND tags:b OR NOT tags:c");

    // A filter that matches nothing selects nothing, never everything, and isn't an error.
    const emptyResult = await runCli("run", [
      projectDir,
      "--credentials",
      CREDENTIALS_PATH,
      "--build-only",
      "--json",
      "--filter",
      "tags:nope",
    ]);
    expect(emptyResult.exitCode, emptyResult.stderr).equals(0);
    expect(JSON.parse(emptyResult.stdout).actions ?? []).deep.equals([]);
  });

  suite("json output", ({ before, beforeEach, after }) => {
    const dbadapter = new BigQueryDbAdapter(dfapi.credentials.read(CREDENTIALS_PATH));
    const uniqueDataset = `${JSON_OUTPUT_DATASET}_${makeUniqueSuffix()}`;
    let projectDir: string;

    before("drop stale datasets", async () => {
      await dropStaleDatasets(dbadapter, {
        project: INTEGRATION_TEST_PROJECT,
        location: INTEGRATION_TEST_LOCATION,
        prefixes: [JSON_OUTPUT_DATASET],
      });
    });

    after("drop datasets", async () => {
      await dropDatasets(dbadapter, INTEGRATION_TEST_PROJECT, [uniqueDataset]);
    });

    beforeEach("setup test project", async () => {
      projectDir = tmpDirFixture.createNewTmpDir();
      await setupProject(tmpDirFixture, projectDir, { defaultDataset: uniqueDataset });
      writeDefinitionFile(
        projectDir,
        "example_table.sqlx",
        `
config { type: "table" }
SELECT 1 AS id
`,
      );
    });

    test(
      "run --dry-run --json outputs RunResult with compiledSql",
      { timeout: 120000 },
      async () => {
        const result = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--dry-run",
          "--json",
          "--actions=example_table",
        ]);

        expect(result.exitCode, `stdout:\n${result.stdout}\nstderr:\n${result.stderr}`).equals(0);
        const parsed = JSON.parse(result.stdout);
        expect(parsed.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
        expect(parsed.actions).to.have.lengthOf(1);
        expect(parsed.actions[0].target).deep.equals({
          database: INTEGRATION_TEST_PROJECT,
          schema: uniqueDataset,
          name: "example_table",
        });
        expect(parsed.actions[0].status).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);
        expect(parsed.actions[0].tasks).to.have.lengthOf(1);
        expect(parsed.actions[0].tasks[0].status).equals(
          dataform.TaskResult.ExecutionStatus.SUCCESSFUL,
        );
        expect(parsed.actions[0].tasks[0].compiledSql).to.include("SELECT 1 AS id");
        // Dry runs report the statistics of BigQuery's dry-run job.
        const bigqueryMetadata = parsed.actions[0].tasks[0].metadata.bigquery;
        expect(bigqueryMetadata.totalBytesProcessed).deep.equals({
          low: 0,
          high: 0,
          unsigned: false,
        });
        expect(bigqueryMetadata.referencedTables).deep.equals([]);
        expect(bigqueryMetadata.schemaFields).deep.equals([{ name: "id", primitive: "INTEGER" }]);
      },
    );

    test("run --json executes actions and outputs RunResult", { timeout: 120000 }, async () => {
      writeDefinitionFile(
        projectDir,
        "jit_table.js",
        `publish("jit_table", { type: "table", dependencies: ["example_table"] }).jitCode(async (jctx) => {
          return "SELECT id, 'jit' AS source FROM " + jctx.ref("example_table");
        });`,
      );

      const result = await runCli("run", [
        projectDir,
        "--credentials",
        CREDENTIALS_PATH,
        "--json",
        "--actions=example_table,jit_table",
      ]);

      expect(result.exitCode, `stdout:\n${result.stdout}\nstderr:\n${result.stderr}`).equals(0);
      const parsed = JSON.parse(result.stdout);
      expect(parsed.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
      expect(parsed.actions).to.have.lengthOf(2);

      const exampleAction = parsed.actions.find(
        (a: dataform.IActionResult) => a.target?.name === "example_table",
      );
      expect(exampleAction?.target).deep.equals({
        database: INTEGRATION_TEST_PROJECT,
        schema: uniqueDataset,
        name: "example_table",
      });
      expect(exampleAction.status).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);
      expect(exampleAction.tasks).to.have.lengthOf(1);
      expect(exampleAction.tasks[0].status).equals(dataform.TaskResult.ExecutionStatus.SUCCESSFUL);
      expect(exampleAction.tasks[0].compiledSql).to.include(
        `create or replace table \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.example_table\` as`,
      );
      expect(exampleAction.tasks[0].compiledSql).to.include("SELECT 1 AS id");
      const bigqueryMetadata = exampleAction.tasks[0].metadata?.bigquery;
      expect(bigqueryMetadata?.jobId).to.be.a("string").and.not.equal("");
      // Their contents depend on what BigQuery reports for the statement, so only check they're set.
      expect(bigqueryMetadata.referencedTables).to.be.an("array");
      expect(bigqueryMetadata.schemaFields).to.be.an("array");

      const jitAction = parsed.actions.find(
        (a: dataform.IActionResult) => a.target?.name === "jit_table",
      );
      expect(jitAction?.target).deep.equals({
        database: INTEGRATION_TEST_PROJECT,
        schema: uniqueDataset,
        name: "jit_table",
      });
      expect(jitAction.status).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);
      expect(jitAction.tasks).to.have.lengthOf(1);
      expect(jitAction.tasks[0].status).equals(dataform.TaskResult.ExecutionStatus.SUCCESSFUL);
      expect(jitAction.tasks[0].compiledSql).equals(
        `create or replace table \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.jit_table\` as SELECT id, 'jit' AS source FROM \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.example_table\``,
      );
      expect(jitAction.tasks[0].metadata?.bigquery?.jobId).to.be.a("string").and.not.equal("");
    });

    test(
      "run --build-only without --json outputs plain text summary",
      { timeout: 120000 },
      async () => {
        writeDefinitionFile(
          projectDir,
          "new_table.sqlx",
          `
config { type: "table" }
SELECT 1 AS id
`,
        );

        // First run creates example_table as a table in BigQuery.
        await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--actions=example_table",
        ]);

        // Change example_table to a view locally so old vs new type differs.
        writeDefinitionFile(
          projectDir,
          "example_table.sqlx",
          `
config { type: "view" }
SELECT 1 AS id
`,
        );

        const result = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--build-only",
          "--actions=example_table,new_table",
        ]);

        expect(result.exitCode, `stdout:\n${result.stdout}\nstderr:\n${result.stderr}`).equals(0);
        expect(result.stdout).to.include("2 dataset(s):");
        expect(result.stdout).to.match(
          new RegExp(
            `${uniqueDataset}\\.example_table.*\\[view\\] \\(type: table -> view, last modified: \\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2} UTC\\)`,
          ),
        );
        expect(result.stdout).to.match(
          new RegExp(`${uniqueDataset}\\.new_table.*\\[table\\] \\(does not exist\\)`),
        );
      },
    );

    test("run --json with no matching actions outputs empty RunResult", async () => {
      const result = await runCli("run", [
        projectDir,
        "--credentials",
        CREDENTIALS_PATH,
        "--json",
        "--actions=nonexistent_action",
      ]);

      expect(result.exitCode, `stdout:\n${result.stdout}\nstderr:\n${result.stderr}`).equals(0);
      const parsed = JSON.parse(result.stdout);
      expect(parsed.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
      expect(parsed.actions).deep.equals([]);
      // The unmatched entry is reported on stderr, leaving stdout as valid JSON.
      expect(result.stderr).contains(
        'Warning: --actions entry "nonexistent_action" matched no actions.',
      );
    });

    test("run warns about an unmatched entry before reading credentials", async () => {
      const result = await runCli("run", [
        projectDir,
        "--credentials",
        path.join(projectDir, "missing-credentials.json"),
        "--json",
        "--actions=nonexistent_action",
      ]);

      expect(result.exitCode, `stdout:\n${result.stdout}\nstderr:\n${result.stderr}`).equals(1);
      const warningIndex = result.stderr.indexOf(
        'Warning: --actions entry "nonexistent_action" matched no actions.',
      );
      const credentialsErrorIndex = result.stderr.indexOf("Missing credentials JSON file");
      expect(warningIndex, result.stderr).to.be.at.least(0);
      expect(credentialsErrorIndex, result.stderr).to.be.greaterThan(warningIndex);
    });

    test(
      "run --dry-run --json --run-tests keeps stdout valid JSON when tests pass",
      { timeout: 120000 },
      async () => {
        writeDefinitionFile(
          projectDir,
          "passing_test.sqlx",
          `
config { type: "test", dataset: "example_table" }
SELECT 1 AS id
`,
        );

        const result = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--dry-run",
          "--json",
          "--run-tests",
          "--actions=example_table",
        ]);

        expect(result.exitCode, `stdout:\n${result.stdout}\nstderr:\n${result.stderr}`).equals(0);
        const parsed = JSON.parse(result.stdout);
        expect(parsed.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
        expect(parsed.actions).to.have.lengthOf(1);
      },
    );

    test(
      "run --dry-run --json --run-tests writes failed test details to stderr only",
      { timeout: 120000 },
      async () => {
        writeDefinitionFile(
          projectDir,
          "failing_test.sqlx",
          `
config { type: "test", dataset: "example_table" }
SELECT 2 AS id
`,
        );

        const result = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--dry-run",
          "--json",
          "--run-tests",
          "--actions=example_table",
        ]);

        expect(result.exitCode).equals(1);
        expect(result.stdout).equals("");
        expect(result.stderr).to.include("failing_test: failed");
        expect(result.stderr).to.include("Unit tests did not pass; aborting run.");
      },
    );
  });
});
