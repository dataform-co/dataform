import { expect } from "chai";

import * as dfapi from "df/cli/api";
import { BigQueryDbAdapter } from "df/cli/api/dbadapters/bigquery";
import {
  CREDENTIALS_PATH,
  INTEGRATION_TEST_LOCATION,
  INTEGRATION_TEST_PROJECT,
  runCli,
  setupProject,
} from "df/cli/index_test_base";
import { suite, test, writeDefinitionFile } from "df/testing";
import { dropDatasets, dropStaleDatasets, makeUniqueSuffix } from "df/testing/bigquery";
import { integrationSuite } from "df/testing/credentials";
import { TmpDirFixture } from "df/testing/fixtures";

const ON_SCHEMA_CHANGE_DATASET = "dataform_e2e_osc";

integrationSuite("incremental", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  suite("onSchemaChange", ({ before, beforeEach, after }) => {
    let projectDir: string;
    const dbadapter = new BigQueryDbAdapter(dfapi.credentials.read(CREDENTIALS_PATH));
    const uniqueDataset = `${ON_SCHEMA_CHANGE_DATASET}_${makeUniqueSuffix()}`;

    before("drop stale datasets", async () => {
      await dropStaleDatasets(dbadapter, {
        project: INTEGRATION_TEST_PROJECT,
        location: INTEGRATION_TEST_LOCATION,
        prefixes: [ON_SCHEMA_CHANGE_DATASET],
      });
    });

    after("drop datasets", async () => {
      await dropDatasets(dbadapter, INTEGRATION_TEST_PROJECT, [uniqueDataset]);
    });

    beforeEach("setup test project", async () => {
      projectDir = tmpDirFixture.createNewTmpDir();
      await setupProject(tmpDirFixture, projectDir, {
        defaultDataset: uniqueDataset,
        defaultAssertionDataset: uniqueDataset,
      });
    });

    test(
      "executes EXTEND strategy in BigQuery and populates dynamically added columns",
      { timeout: 120000 },
      async () => {
        writeDefinitionFile(
          projectDir,
          "example_incremental.sqlx",
          `
config { 
  type: "incremental",
  onSchemaChange: "EXTEND"
}
\${when(
  incremental(),
  "SELECT 1 AS id, 'new' AS field1, 'new2' AS field2",
  "SELECT 1 AS id, 'old' AS field1"
)}
`,
        );

        writeDefinitionFile(
          projectDir,
          "verify_extend.sqlx",
          `
config {
  type: "assertion"
}
SELECT * FROM \${ref("example_incremental")}
WHERE (field1 = 'new' AND (field2 IS NULL OR field2 != 'new2'))
   OR (SELECT COUNT(*) FROM \${ref("example_incremental")}) != 2
`,
        );

        writeDefinitionFile(
          projectDir,
          "example_extend_remove.sqlx",
          `
config {
  type: "incremental",
  onSchemaChange: "EXTEND"
}
\${when(
  incremental(),
  "SELECT 1 AS id",
  "SELECT 1 AS id, 'old' AS field1"
)}
`,
        );

        // Initial run creates the dataset and populates the initial tables.
        const initialRunResult = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--actions=example_incremental,example_extend_remove",
        ]);
        expect(
          initialRunResult.exitCode,
          `stdout:\n${initialRunResult.stdout}\nstderr:\n${initialRunResult.stderr}`,
        ).equals(0);

        // Run the incremental table in build-only mode first to verify the structure of the SQL script.
        const buildOnlyResult = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--build-only",
          "--json",
          "--actions=example_incremental",
        ]);

        expect(buildOnlyResult.exitCode).equals(0);
        const executionGraph = JSON.parse(buildOnlyResult.stdout);
        const statement = executionGraph.actions[0].tasks[0].statement;

        // Test that the dry-run passes
        const dryRunResult = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--dry-run",
          "--json",
          "--actions=example_incremental",
        ]);
        expect(
          dryRunResult.exitCode,
          `stdout:\n${dryRunResult.stdout}\nstderr:\n${dryRunResult.stderr}`,
        ).equals(0);

        const expectedRunResult = {
          projectConfig: {
            warehouse: "bigquery",
            defaultSchema: uniqueDataset,
            assertionSchema: uniqueDataset,
            defaultDatabase: INTEGRATION_TEST_PROJECT,
            defaultLocation: INTEGRATION_TEST_LOCATION,
          },
          runConfig: {
            actions: ["example_incremental"],
            fullRefresh: false,
            overrideProtected: false,
          },
          actions: [
            {
              fileName: "definitions/example_incremental.sqlx",
              hermeticity: "NON_HERMETIC",
              onSchemaChange: "EXTEND",
              tableType: "incremental",
              target: {
                database: INTEGRATION_TEST_PROJECT,
                name: "example_incremental",
                schema: uniqueDataset,
              },
              tasks: [
                {
                  statement,
                  type: "statement",
                },
              ],
              type: "table",
            },
          ],
          jitData: {},
          warehouseState: executionGraph.warehouseState,
        };

        expect(executionGraph).deep.equals(expectedRunResult);
        expect(statement).to.include(
          "Column removals are not allowed when on_schema_change = 'EXTEND'.",
        );
        expect(statement).to.include("ALTER TABLE");
        expect(statement).to.include("ADD COLUMN IF NOT EXISTS");
        expect(statement).to.include("EXECUTE IMMEDIATE");

        // Execute EXTEND live against BigQuery and verify the new column is populated.
        const incrementalRunResult = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--actions=example_incremental,verify_extend",
        ]);
        expect(
          incrementalRunResult.exitCode,
          `stdout:\n${incrementalRunResult.stdout}\nstderr:\n${incrementalRunResult.stderr}`,
        ).equals(0);

        // Verify EXTEND raises an error when a column is removed.
        const removeColumnResult = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--actions=example_extend_remove",
        ]);
        expect(removeColumnResult.exitCode).equals(1);
        expect(removeColumnResult.stderr).to.include(
          "Column removals are not allowed when on_schema_change = 'EXTEND'.",
        );
      },
    );

    test(
      "executes FAIL strategy in BigQuery and raises an error on schema mismatch",
      { timeout: 120000 },
      async () => {
        writeDefinitionFile(
          projectDir,
          "example_fail.sqlx",
          `
config {
  type: "incremental",
  onSchemaChange: "FAIL"
}
\${when(
  incremental(),
  "SELECT 1 AS id, 'new' AS field1, 'new2' AS field2",
  "SELECT 1 AS id, 'old' AS field1"
)}
`,
        );

        const initialRunResult = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--actions=example_fail",
        ]);
        expect(
          initialRunResult.exitCode,
          `stdout:\n${initialRunResult.stdout}\nstderr:\n${initialRunResult.stderr}`,
        ).equals(0);

        const failRunResult = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--actions=example_fail",
        ]);
        expect(failRunResult.exitCode).equals(1);
        expect(failRunResult.stderr).to.include(
          "Schema mismatch defined by on_schema_change = 'FAIL'.",
        );
      },
    );
  });
});
