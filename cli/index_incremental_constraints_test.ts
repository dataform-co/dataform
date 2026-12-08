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

const CONSTRAINTS_DATASET = "dataform_e2e_inc_cons";

integrationSuite("incremental", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  suite(
    "onSchemaChange partition, cluster, and PK/FK pre-validation",
    ({ before, beforeEach, after }) => {
      let projectDir: string;
      const dbadapter = new BigQueryDbAdapter(dfapi.credentials.read(CREDENTIALS_PATH));
      const uniqueDataset = `${CONSTRAINTS_DATASET}_${makeUniqueSuffix()}`;

      before("drop stale datasets", async () => {
        await dropStaleDatasets(dbadapter, {
          project: INTEGRATION_TEST_PROJECT,
          location: INTEGRATION_TEST_LOCATION,
          prefixes: [CONSTRAINTS_DATASET],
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

      const getColumnTypes = async (tableName: string): Promise<{ [col: string]: string }> => {
        const { rows } = await dbadapter.execute(
          `SELECT column_name, data_type FROM \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.INFORMATION_SCHEMA.COLUMNS\` WHERE table_name = '${tableName}'`,
          { bigquery: { location: INTEGRATION_TEST_LOCATION } },
        );
        return Object.fromEntries(rows.map((row) => [row.column_name, row.data_type]));
      };

      const getBigQueryError = (stderr: string): string => {
        const marker = "bigquery error:";
        const idx = stderr.lastIndexOf(marker);
        return idx === -1 ? stderr : stderr.slice(idx);
      };

      const writeAndRun = async (tableName: string, onSchemaChange: string, query: string) => {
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

      test(
        "fails fast on partitioning and invalid clustering type changes while allowing valid clustering widenings",
        { timeout: 300000 },
        async () => {
          const tableName = "part_and_clust";
          const qualifiedTable = `\`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.${tableName}\``;
          await dbadapter.execute(
            `CREATE SCHEMA IF NOT EXISTS \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}\` OPTIONS (location = '${INTEGRATION_TEST_LOCATION}');
CREATE OR REPLACE TABLE ${qualifiedTable} (
  part_id INT64,
  \`clust-num\` INT64,
  clust_str STRING(5),
  val INT64,
  removable INT64
)
PARTITION BY RANGE_BUCKET(part_id, GENERATE_ARRAY(0, 100, 10))
CLUSTER BY \`clust-num\`, clust_str;
INSERT INTO ${qualifiedTable} VALUES (5, 10, 'abc', 1, 99);`,
            { bigquery: { location: INTEGRATION_TEST_LOCATION } },
          );

          const initialTypes = {
            part_id: "INT64",
            "clust-num": "INT64",
            clust_str: "STRING(5)",
            val: "INT64",
            removable: "INT64",
          };

          // Widening the partitioning column alongside a valid widening and a column drop fails
          // during pre-validation before running the staging query, leaving the table untouched.
          const partFailRun = await writeAndRun(
            tableName,
            "SYNCHRONIZE",
            `SELECT
  NUMERIC '15' AS part_id,
  20 AS \`clust-num\`,
  'def' AS clust_str,
  IF(1 = 1, ERROR('staging_should_not_run'), NUMERIC '2.5') AS val`,
          );
          expect(partFailRun.exitCode).equals(1);
          const partError = getBigQueryError(partFailRun.stderr);
          expect(partError).to.include("Cannot change data type of partitioning columns");
          expect(partError).to.include("part_id");
          expect(partError).to.not.include("staging_should_not_run");
          expect(await getColumnTypes(tableName)).deep.equals(initialTypes);

          // Widening a clustered column to FLOAT64 fails during pre-validation before staging.
          const clustFloatFailRun = await writeAndRun(
            tableName,
            "SYNCHRONIZE",
            `SELECT
  15 AS part_id,
  CAST(20.5 AS FLOAT64) AS \`clust-num\`,
  'def' AS clust_str,
  IF(1 = 1, ERROR('staging_should_not_run'), NUMERIC '2.5') AS val`,
          );
          expect(clustFloatFailRun.exitCode).equals(1);
          const clustError = getBigQueryError(clustFloatFailRun.stderr);
          expect(clustError).to.include("not supported for clustering");
          expect(clustError).to.not.include("staging_should_not_run");
          expect(await getColumnTypes(tableName)).deep.equals(initialTypes);

          // Valid clustering widenings (INT64 -> NUMERIC, STRING(5) -> STRING) succeed.
          const clustWidenRun = await writeAndRun(
            tableName,
            "EXTEND",
            `SELECT
  15 AS part_id,
  NUMERIC '20.5' AS \`clust-num\`,
  'abcdef' AS clust_str,
  NUMERIC '2.5' AS val,
  100 AS removable`,
          );
          expect(
            clustWidenRun.exitCode,
            `stdout:\n${clustWidenRun.stdout}\nstderr:\n${clustWidenRun.stderr}`,
          ).equals(0);
          expect(await getColumnTypes(tableName)).deep.equals({
            part_id: "INT64",
            "clust-num": "NUMERIC",
            clust_str: "STRING",
            val: "NUMERIC",
            removable: "INT64",
          });

          // Narrowing into a clustered NUMERIC column succeeds without altering the table.
          const clustNarrowRun = await writeAndRun(
            tableName,
            "EXTEND",
            `SELECT
  25 AS part_id,
  30 AS \`clust-num\`,
  'ghi' AS clust_str,
  3 AS val,
  101 AS removable`,
          );
          expect(
            clustNarrowRun.exitCode,
            `stdout:\n${clustNarrowRun.stdout}\nstderr:\n${clustNarrowRun.stderr}`,
          ).equals(0);
          expect(await getColumnTypes(tableName)).deep.equals({
            part_id: "INT64",
            "clust-num": "NUMERIC",
            clust_str: "STRING",
            val: "NUMERIC",
            removable: "INT64",
          });
        },
      );

      test(
        "fails fast before staging when widening PRIMARY KEY or composite FOREIGN KEY columns",
        { timeout: 300000 },
        async () => {
          const parentTable = `\`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.pk_parent\``;
          const childTableName = "pk_fk_child";
          const childTable = `\`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.${childTableName}\``;
          await dbadapter.execute(
            `CREATE SCHEMA IF NOT EXISTS \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}\` OPTIONS (location = '${INTEGRATION_TEST_LOCATION}');
CREATE OR REPLACE TABLE ${parentTable} (
  p1 INT64,
  p2 INT64,
  PRIMARY KEY (p1, p2) NOT ENFORCED
);
CREATE OR REPLACE TABLE ${childTable} (
  \`my-id\` INT64,
  \`fk-a\` INT64,
  fk_b INT64,
  val INT64,
  PRIMARY KEY (\`my-id\`) NOT ENFORCED,
  FOREIGN KEY (\`fk-a\`, fk_b) REFERENCES ${parentTable}(p1, p2) NOT ENFORCED
);
INSERT INTO ${childTable} VALUES (1, 10, 20, 100);`,
            { bigquery: { location: INTEGRATION_TEST_LOCATION } },
          );

          const initialTypes = {
            "my-id": "INT64",
            "fk-a": "INT64",
            fk_b: "INT64",
            val: "INT64",
          };

          // Widening the PRIMARY KEY column fails during pre-validation before staging.
          const pkFailRun = await writeAndRun(
            childTableName,
            "EXTEND",
            `SELECT
  NUMERIC '2' AS \`my-id\`,
  10 AS \`fk-a\`,
  20 AS fk_b,
  IF(1 = 1, ERROR('staging_should_not_run'), NUMERIC '200.5') AS val`,
          );
          expect(pkFailRun.exitCode).equals(1);
          const pkError = getBigQueryError(pkFailRun.stderr);
          expect(pkError).to.include("key constraints cannot change data types");
          expect(pkError).to.not.include("staging_should_not_run");
          expect(await getColumnTypes(childTableName)).deep.equals(initialTypes);

          // Widening one column of a composite FOREIGN KEY fails during pre-validation before staging.
          const fkFailRun = await writeAndRun(
            childTableName,
            "EXTEND",
            `SELECT
  2 AS \`my-id\`,
  NUMERIC '10' AS \`fk-a\`,
  20 AS fk_b,
  IF(1 = 1, ERROR('staging_should_not_run'), NUMERIC '200.5') AS val`,
          );
          expect(fkFailRun.exitCode).equals(1);
          const fkError = getBigQueryError(fkFailRun.stderr);
          expect(fkError).to.include("key constraints cannot change data types");
          expect(fkError).to.not.include("staging_should_not_run");
          expect(await getColumnTypes(childTableName)).deep.equals(initialTypes);

          // Widening a non-key column on a table with PK and FK still succeeds.
          const nonKeyWidenRun = await writeAndRun(
            childTableName,
            "EXTEND",
            `SELECT
  2 AS \`my-id\`,
  10 AS \`fk-a\`,
  20 AS fk_b,
  NUMERIC '200.5' AS val`,
          );
          expect(
            nonKeyWidenRun.exitCode,
            `stdout:\n${nonKeyWidenRun.stdout}\nstderr:\n${nonKeyWidenRun.stderr}`,
          ).equals(0);
          expect(await getColumnTypes(childTableName)).deep.equals({
            "my-id": "INT64",
            "fk-a": "INT64",
            fk_b: "INT64",
            val: "NUMERIC",
          });
        },
      );
    },
  );
});
