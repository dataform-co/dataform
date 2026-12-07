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

const COLLATE_DATASET = "dataform_e2e_inc_col";
const DEFAULT_COLLATE_DATASET = "dataform_e2e_inc_dcol";

integrationSuite("incremental", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  suite("onSchemaChange COLLATE preservation", ({ before, beforeEach, after }) => {
    let projectDir: string;
    const dbadapter = new BigQueryDbAdapter(dfapi.credentials.read(CREDENTIALS_PATH));
    const uniqueDataset = `${COLLATE_DATASET}_${makeUniqueSuffix()}`;
    const uniqueDefaultCollateDataset = `${DEFAULT_COLLATE_DATASET}_${makeUniqueSuffix()}`;

    before("drop stale datasets", async () => {
      await dropStaleDatasets(dbadapter, {
        project: INTEGRATION_TEST_PROJECT,
        location: INTEGRATION_TEST_LOCATION,
        prefixes: [COLLATE_DATASET, DEFAULT_COLLATE_DATASET],
      });
    });

    after("drop datasets", async () => {
      await dropDatasets(dbadapter, INTEGRATION_TEST_PROJECT, [
        uniqueDataset,
        uniqueDefaultCollateDataset,
      ]);
    });

    beforeEach("setup test project", async () => {
      projectDir = tmpDirFixture.createNewTmpDir();
      await setupProject(tmpDirFixture, projectDir, {
        defaultDataset: uniqueDataset,
        defaultAssertionDataset: uniqueDataset,
      });
    });

    const getFieldPaths = async (
      dataset: string,
      tableName: string,
    ): Promise<{ [path: string]: { data_type: string; collation_name: string } }> => {
      const { rows } = await dbadapter.execute(
        `SELECT field_path, data_type, collation_name FROM \`${INTEGRATION_TEST_PROJECT}.${dataset}.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS\` WHERE table_name = '${tableName}'`,
        { bigquery: { location: INTEGRATION_TEST_LOCATION } },
      );
      return Object.fromEntries(
        rows.map((row) => [
          row.field_path,
          { data_type: row.data_type, collation_name: row.collation_name },
        ]),
      );
    };

    test(
      "preserves COLLATE on widened columns, narrowing checks, and added columns in a plain dataset",
      { timeout: 300000 },
      async () => {
        const tableName = "collate_plain";
        const qualifiedTable = `\`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.${tableName}\``;
        await dbadapter.execute(
          `CREATE SCHEMA IF NOT EXISTS \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}\` OPTIONS (location = '${INTEGRATION_TEST_LOCATION}');
CREATE OR REPLACE TABLE ${qualifiedTable} (
  id INT64,
  code STRING(5) COLLATE 'und:ci',
  s STRUCT<a STRING COLLATE 'und:ci', arr ARRAY<STRING COLLATE 'und:ci'>, b INT64>,
  plain_s STRUCT<a STRING, b NUMERIC>
);
INSERT INTO ${qualifiedTable} VALUES (1, 'abc', STRUCT('x', ['p'], 10), STRUCT('u', NUMERIC '1.5'));`,
          { bigquery: { location: INTEGRATION_TEST_LOCATION } },
        );

        const writeAndRun = async (onSchemaChange: string, query: string) => {
          writeDefinitionFile(
            projectDir,
            `${tableName}.sqlx`,
            `
config {
  type: "incremental",
  onSchemaChange: "${onSchemaChange}"
}
${query}
`,
          );
          return await runCli("run", [projectDir, "--credentials", CREDENTIALS_PATH]);
        };

        // Widen top-level STRING(5) and nested STRUCT field with uncollated query outputs, and add
        // collated scalar, STRUCT (with flexible subfield name), and ARRAY<STRING> columns.
        const widenAndAddRun = await writeAndRun(
          "EXTEND",
          `SELECT
  2 AS id,
  'abcdef' AS code,
  STRUCT('y' AS a, ['q'] AS arr, NUMERIC '2.5' AS b) AS s,
  STRUCT('v' AS a, NUMERIC '2.5' AS b) AS plain_s,
  COLLATE('m', 'und:ci') AS added_ci,
  STRUCT(COLLATE('n', 'und:ci') AS \`sub-ci\`) AS added_struct,
  [COLLATE('o', 'und:ci')] AS added_arr`,
        );
        expect(
          widenAndAddRun.exitCode,
          `stdout:\n${widenAndAddRun.stdout}\nstderr:\n${widenAndAddRun.stderr}`,
        ).equals(0);

        const expectedPaths = {
          id: { data_type: "INT64", collation_name: "NULL" },
          code: { data_type: "STRING", collation_name: "und:ci" },
          s: {
            data_type: "STRUCT<a STRING, arr ARRAY<STRING>, b NUMERIC>",
            collation_name: "NULL",
          },
          "s.a": { data_type: "STRING", collation_name: "und:ci" },
          "s.arr": { data_type: "ARRAY<STRING>", collation_name: "und:ci" },
          "s.b": { data_type: "NUMERIC", collation_name: "NULL" },
          plain_s: { data_type: "STRUCT<a STRING, b NUMERIC>", collation_name: "NULL" },
          "plain_s.a": { data_type: "STRING", collation_name: "NULL" },
          "plain_s.b": { data_type: "NUMERIC", collation_name: "NULL" },
          added_ci: { data_type: "STRING", collation_name: "und:ci" },
          added_struct: { data_type: "STRUCT<sub-ci STRING>", collation_name: "NULL" },
          "added_struct.sub-ci": { data_type: "STRING", collation_name: "und:ci" },
          added_arr: { data_type: "ARRAY<STRING>", collation_name: "und:ci" },
        };
        expect(await getFieldPaths(uniqueDataset, tableName)).deep.equals(expectedPaths);

        // Narrowing under EXTEND with uncollated query fields into collated target STRUCT succeeds
        // without altering the target schema or losing collation.
        const narrowExtendRun = await writeAndRun(
          "EXTEND",
          `SELECT
  3 AS id,
  'ghi' AS code,
  STRUCT('z' AS a, ['r'] AS arr, 3 AS b) AS s,
  STRUCT(COLLATE('w', 'und:ci') AS a, 4 AS b) AS plain_s,
  'm2' AS added_ci,
  STRUCT('n2' AS \`sub-ci\`) AS added_struct,
  ['o2'] AS added_arr`,
        );
        expect(
          narrowExtendRun.exitCode,
          `stdout:\n${narrowExtendRun.stdout}\nstderr:\n${narrowExtendRun.stderr}`,
        ).equals(0);
        expect(await getFieldPaths(uniqueDataset, tableName)).deep.equals(expectedPaths);

        // Same bidirectional collation mismatch during narrowing succeeds under FAIL as well.
        const narrowFailRun = await writeAndRun(
          "FAIL",
          `SELECT
  4 AS id,
  'jkl' AS code,
  STRUCT('z2' AS a, ['r2'] AS arr, 5 AS b) AS s,
  STRUCT(COLLATE('w2', 'und:ci') AS a, 6 AS b) AS plain_s,
  'm3' AS added_ci,
  STRUCT('n3' AS \`sub-ci\`) AS added_struct,
  ['o3'] AS added_arr`,
        );
        expect(
          narrowFailRun.exitCode,
          `stdout:\n${narrowFailRun.stdout}\nstderr:\n${narrowFailRun.stderr}`,
        ).equals(0);
        expect(await getFieldPaths(uniqueDataset, tableName)).deep.equals(expectedPaths);
      },
    );

    test(
      "preserves inherited and explicit empty COLLATE '' overrides in a DEFAULT COLLATE dataset",
      { timeout: 300000 },
      async () => {
        const tableName = "collate_default_ds";
        const qualifiedTable = `\`${INTEGRATION_TEST_PROJECT}.${uniqueDefaultCollateDataset}.${tableName}\``;
        await dbadapter.execute(
          `CREATE SCHEMA IF NOT EXISTS \`${INTEGRATION_TEST_PROJECT}.${uniqueDefaultCollateDataset}\` DEFAULT COLLATE 'und:ci' OPTIONS (location = '${INTEGRATION_TEST_LOCATION}');
CREATE OR REPLACE TABLE ${qualifiedTable} (
  id INT64,
  c_inherited STRING(5),
  c_empty STRING(5) COLLATE ''
);
INSERT INTO ${qualifiedTable} VALUES (1, 'abc', 'def');`,
          { bigquery: { location: INTEGRATION_TEST_LOCATION } },
        );

        writeDefinitionFile(
          projectDir,
          `${tableName}.sqlx`,
          `
config {
  type: "incremental",
  schema: "${uniqueDefaultCollateDataset}",
  onSchemaChange: "EXTEND"
}
SELECT 2 AS id, 'abcdef' AS c_inherited, 'ghijkl' AS c_empty
`,
        );
        const widenRun = await runCli("run", [projectDir, "--credentials", CREDENTIALS_PATH]);
        expect(
          widenRun.exitCode,
          `stdout:\n${widenRun.stdout}\nstderr:\n${widenRun.stderr}`,
        ).equals(0);

        expect(await getFieldPaths(uniqueDefaultCollateDataset, tableName)).deep.equals({
          id: { data_type: "INT64", collation_name: "NULL" },
          c_inherited: { data_type: "STRING", collation_name: "und:ci" },
          c_empty: { data_type: "STRING", collation_name: "" },
        });
      },
    );
  });
});
