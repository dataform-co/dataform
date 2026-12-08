import { expect } from "chai";
import * as fs from "fs-extra";
import * as path from "path";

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

      const getAllColumnTypes = async (): Promise<{
        [table: string]: { [col: string]: string };
      }> => {
        const { rows } = await dbadapter.execute(
          `SELECT table_name, column_name, data_type FROM \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.INFORMATION_SCHEMA.COLUMNS\``,
          { bigquery: { location: INTEGRATION_TEST_LOCATION } },
        );
        const result: { [table: string]: { [col: string]: string } } = {};
        for (const row of rows) {
          if (!result[row.table_name]) {
            result[row.table_name] = {};
          }
          result[row.table_name][row.column_name] = row.data_type;
        }
        return result;
      };

      const getTableBigQueryError = (stderr: string, tableName: string): string => {
        const blocks = stderr.split("Dataset creation failed:");
        const block = blocks.find((b) => {
          const header = b.split("\n", 1)[0];
          return header.includes(`.${tableName}`) && header.includes("[incremental]");
        });
        expect(block, `Expected failure block for ${tableName} in stderr:\n${stderr}`).to.be.a(
          "string",
        );
        const marker = "bigquery error:";
        const idx = block.lastIndexOf(marker);
        expect(idx, `Expected '${marker}' for ${tableName} in block:\n${block}`).to.be.greaterThan(
          -1,
        );
        return block.slice(idx);
      };

      const runWave = async (definitions: { [tableName: string]: string }) => {
        fs.emptyDirSync(path.join(projectDir, "definitions"));
        for (const [tableName, content] of Object.entries(definitions)) {
          writeDefinitionFile(projectDir, `${tableName}.sqlx`, content);
        }
        return await runCli("run", [projectDir, "--credentials", CREDENTIALS_PATH]);
      };

      test(
        "fails fast before staging on partitioning, invalid clustering, and PK/FK type changes while allowing valid widenings",
        { timeout: 300000 },
        async () => {
          const qual = (t: string) => `\`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.${t}\``;
          await dbadapter.execute(
            `CREATE SCHEMA IF NOT EXISTS \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}\` OPTIONS (location = '${INTEGRATION_TEST_LOCATION}');
CREATE OR REPLACE TABLE ${qual("part_and_clust")} (
  part_id INT64,
  \`clust-num\` INT64,
  clust_str STRING(5),
  val INT64,
  removable INT64
)
PARTITION BY RANGE_BUCKET(part_id, GENERATE_ARRAY(0, 100, 10))
CLUSTER BY \`clust-num\`, clust_str;
INSERT INTO ${qual("part_and_clust")} VALUES (5, 10, 'abc', 1, 99);

CREATE OR REPLACE TABLE ${qual("pk_parent")} (
  p1 INT64,
  p2 INT64,
  PRIMARY KEY (p1, p2) NOT ENFORCED
);
CREATE OR REPLACE TABLE ${qual("pk_fk_child")} (
  \`my-id\` INT64,
  \`fk-a\` INT64,
  fk_b INT64,
  val INT64,
  PRIMARY KEY (\`my-id\`) NOT ENFORCED,
  FOREIGN KEY (\`fk-a\`, fk_b) REFERENCES ${qual("pk_parent")}(p1, p2) NOT ENFORCED
);
INSERT INTO ${qual("pk_fk_child")} VALUES (1, 10, 20, 100);`,
            { bigquery: { location: INTEGRATION_TEST_LOCATION } },
          );

          const initialPartClustTypes = {
            part_id: "INT64",
            "clust-num": "INT64",
            clust_str: "STRING(5)",
            val: "INT64",
            removable: "INT64",
          };
          const initialPkFkTypes = {
            "my-id": "INT64",
            "fk-a": "INT64",
            fk_b: "INT64",
            val: "INT64",
          };

          // Wave 1: partitioning column widening (+ drop) and PRIMARY KEY widening both fail in
          // pre-validation before staging.
          const wave1 = await runWave({
            part_and_clust: `
config { type: "incremental", onSchemaChange: "SYNCHRONIZE" }
SELECT
  NUMERIC '15' AS part_id,
  20 AS \`clust-num\`,
  'def' AS clust_str,
  IF(1 = 1, ERROR('staging_should_not_run'), NUMERIC '2.5') AS val`,
            pk_fk_child: `
config { type: "incremental", onSchemaChange: "EXTEND" }
SELECT
  NUMERIC '2' AS \`my-id\`,
  10 AS \`fk-a\`,
  20 AS fk_b,
  IF(1 = 1, ERROR('staging_should_not_run'), NUMERIC '200.5') AS val`,
          });
          expect(wave1.exitCode).equals(1);
          const partError = getTableBigQueryError(wave1.stderr, "part_and_clust");
          expect(partError).to.include("Cannot change data type of partitioning columns");
          expect(partError).to.include("part_id");
          expect(partError).to.not.include("staging_should_not_run");
          const pkError = getTableBigQueryError(wave1.stderr, "pk_fk_child");
          expect(pkError).to.include("key constraints cannot change data types");
          expect(pkError).to.not.include("staging_should_not_run");

          const afterWave1 = await getAllColumnTypes();
          expect(afterWave1.part_and_clust).deep.equals(initialPartClustTypes);
          expect(afterWave1.pk_fk_child).deep.equals(initialPkFkTypes);

          // Wave 2: clustered column -> FLOAT64 (+ drop) and single column of a composite FOREIGN
          // KEY widening both fail in pre-validation before staging.
          const wave2 = await runWave({
            part_and_clust: `
config { type: "incremental", onSchemaChange: "SYNCHRONIZE" }
SELECT
  15 AS part_id,
  CAST(20.5 AS FLOAT64) AS \`clust-num\`,
  'def' AS clust_str,
  IF(1 = 1, ERROR('staging_should_not_run'), NUMERIC '2.5') AS val`,
            pk_fk_child: `
config { type: "incremental", onSchemaChange: "EXTEND" }
SELECT
  2 AS \`my-id\`,
  NUMERIC '10' AS \`fk-a\`,
  20 AS fk_b,
  IF(1 = 1, ERROR('staging_should_not_run'), NUMERIC '200.5') AS val`,
          });
          expect(wave2.exitCode).equals(1);
          const clustError = getTableBigQueryError(wave2.stderr, "part_and_clust");
          expect(clustError).to.include("not supported for clustering");
          expect(clustError).to.not.include("staging_should_not_run");
          const fkError = getTableBigQueryError(wave2.stderr, "pk_fk_child");
          expect(fkError).to.include("key constraints cannot change data types");
          expect(fkError).to.not.include("staging_should_not_run");

          const afterWave2 = await getAllColumnTypes();
          expect(afterWave2.part_and_clust).deep.equals(initialPartClustTypes);
          expect(afterWave2.pk_fk_child).deep.equals(initialPkFkTypes);

          // Wave 3: valid clustering widenings (INT64 -> NUMERIC, STRING(5) -> STRING) and non-key
          // widening on the PK/FK table succeed concurrently.
          const wave3 = await runWave({
            part_and_clust: `
config { type: "incremental", onSchemaChange: "EXTEND" }
SELECT
  15 AS part_id,
  NUMERIC '20.5' AS \`clust-num\`,
  'abcdef' AS clust_str,
  NUMERIC '2.5' AS val,
  100 AS removable`,
            pk_fk_child: `
config { type: "incremental", onSchemaChange: "EXTEND" }
SELECT
  2 AS \`my-id\`,
  10 AS \`fk-a\`,
  20 AS fk_b,
  NUMERIC '200.5' AS val`,
          });
          expect(wave3.exitCode, `stdout:\n${wave3.stdout}\nstderr:\n${wave3.stderr}`).equals(0);

          const afterWave3 = await getAllColumnTypes();
          expect(afterWave3.part_and_clust).deep.equals({
            part_id: "INT64",
            "clust-num": "NUMERIC",
            clust_str: "STRING",
            val: "NUMERIC",
            removable: "INT64",
          });
          expect(afterWave3.pk_fk_child).deep.equals({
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
