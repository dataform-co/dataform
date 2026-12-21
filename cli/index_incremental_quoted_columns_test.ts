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

const ON_SCHEMA_CHANGE_QUOTED_DATASET = "dataform_e2e_osc_quoted";

integrationSuite("incremental quoted columns", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  suite("onSchemaChange", ({ before, beforeEach, after }) => {
    let projectDir: string;
    const dbadapter = new BigQueryDbAdapter(dfapi.credentials.read(CREDENTIALS_PATH));
    const uniqueDataset = `${ON_SCHEMA_CHANGE_QUOTED_DATASET}_${makeUniqueSuffix()}`;

    before("drop stale datasets", async () => {
      await dropStaleDatasets(dbadapter, {
        project: INTEGRATION_TEST_PROJECT,
        location: INTEGRATION_TEST_LOCATION,
        prefixes: [ON_SCHEMA_CHANGE_QUOTED_DATASET],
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
      "adds, merges and drops reserved-word and flexible column names and guards backticked uniqueKey",
      { timeout: 240000 },
      async () => {
        const tableTarget = {
          database: INTEGRATION_TEST_PROJECT,
          schema: uniqueDataset,
          name: "quoted_columns_incremental",
        };
        const writeAndRun = async (onSchemaChange: string, query: string) => {
          writeDefinitionFile(
            projectDir,
            "quoted_columns_incremental.sqlx",
            `
config {
  type: "incremental",
  uniqueKey: ["\`My-Id\`"],
  onSchemaChange: "${onSchemaChange}"
}
${query}
`,
          );
          return await runCli("run", [projectDir, "--credentials", CREDENTIALS_PATH]);
        };
        const getColumnNames = async () =>
          (await dbadapter.table(tableTarget)).fields.map((f) => f.name);
        const getRows = async () =>
          (
            await dbadapter.execute(
              `SELECT * FROM \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.quoted_columns_incremental\``,
              { bigquery: { location: INTEGRATION_TEST_LOCATION } },
            )
          ).rows;

        const initialRun = await writeAndRun("EXTEND", "SELECT 1 AS \`my-id\`, 'v1' AS val");
        expect(
          initialRun.exitCode,
          `stdout:\n${initialRun.stdout}\nstderr:\n${initialRun.stderr}`,
        ).equals(0);
        expect(await getColumnNames()).deep.equals(["my-id", "val"]);

        const extendRun = await writeAndRun(
          "EXTEND",
          "SELECT 1 AS \`my-id\`, 'v2' AS val, 'ord' AS \`order\`, 'flex' AS \`my-col\`",
        );
        expect(
          extendRun.exitCode,
          `stdout:\n${extendRun.stdout}\nstderr:\n${extendRun.stderr}`,
        ).equals(0);
        expect(await getColumnNames()).deep.equals(["my-id", "val", "order", "my-col"]);
        expect(await getRows()).deep.equals([
          { "my-id": 1, val: "v2", order: "ord", "my-col": "flex" },
        ]);

        const syncRun = await writeAndRun("SYNCHRONIZE", "SELECT 1 AS \`my-id\`, 'v3' AS val");
        expect(syncRun.exitCode, `stdout:\n${syncRun.stdout}\nstderr:\n${syncRun.stderr}`).equals(
          0,
        );
        expect(await getColumnNames()).deep.equals(["my-id", "val"]);
        expect(await getRows()).deep.equals([{ "my-id": 1, val: "v3" }]);

        const dropKeyRun = await writeAndRun("SYNCHRONIZE", "SELECT 'v4' AS val");
        expect(dropKeyRun.exitCode).equals(1);
        expect(dropKeyRun.stderr).to.include(
          'Cannot drop columns ["my-id"] as they are part of the unique key',
        );
        expect(await getColumnNames()).deep.equals(["my-id", "val"]);

        // Runtime errors in the incremental SELECT surface while building the staging table, before
        // ALTER TABLE runs, leaving existing columns and data untouched.
        const synchronizeRuntimeErrorRun = await writeAndRun(
          "SYNCHRONIZE",
          "SELECT 1 AS `my-id`, IF(1 = 1, ERROR('query runtime failure'), 'x') AS added_col",
        );
        expect(synchronizeRuntimeErrorRun.exitCode).equals(1);
        expect(synchronizeRuntimeErrorRun.stderr).to.include("query runtime failure");
        expect(await getColumnNames()).deep.equals(["my-id", "val"]);
        expect(await getRows()).deep.equals([{ "my-id": 1, val: "v3" }]);

        const extendRuntimeErrorRun = await writeAndRun(
          "EXTEND",
          "SELECT 1 AS `my-id`, IF(1 = 1, ERROR('query runtime failure'), 'x') AS added_col",
        );
        expect(extendRuntimeErrorRun.exitCode).equals(1);
        expect(extendRuntimeErrorRun.stderr).to.include("query runtime failure");
        expect(await getColumnNames()).deep.equals(["my-id", "val"]);
        expect(await getRows()).deep.equals([{ "my-id": 1, val: "v3" }]);
      },
    );
  });
});
