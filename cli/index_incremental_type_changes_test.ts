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

const TYPE_CHANGES_DATASET = "dataform_e2e_inc_types";

integrationSuite("incremental", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  suite("onSchemaChange type changes", ({ before, beforeEach, after }) => {
    let projectDir: string;
    const dbadapter = new BigQueryDbAdapter(dfapi.credentials.read(CREDENTIALS_PATH));
    const uniqueDataset = `${TYPE_CHANGES_DATASET}_${makeUniqueSuffix()}`;

    before("drop stale datasets", async () => {
      await dropStaleDatasets(dbadapter, {
        project: INTEGRATION_TEST_PROJECT,
        location: INTEGRATION_TEST_LOCATION,
        prefixes: [TYPE_CHANGES_DATASET],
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

    const getAllColumnTypes = async (): Promise<{ [table: string]: { [col: string]: string } }> => {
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
      "handles widening, narrowing, and rejections across EXTEND, SYNCHRONIZE, INSERT_OVERWRITE, and FAIL",
      { timeout: 300000 },
      async () => {
        const qual = (t: string) => `\`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.${t}\``;
        // Seed all target tables with explicit DDL in one script (BigQuery CTAS strips
        // length/precision/scale parameters, and seeding avoids extra CLI runs).
        await dbadapter.execute(
          `CREATE SCHEMA IF NOT EXISTS \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}\` OPTIONS (location = '${INTEGRATION_TEST_LOCATION}');
CREATE OR REPLACE TABLE ${qual("tc_extend")} (
  id INT64,
  amount INT64,
  code STRING(5),
  price NUMERIC(10, 2),
  nested STRUCT<a INT64, b STRING, inner_s STRUCT<x INT64>>
);
INSERT INTO ${qual("tc_extend")} VALUES (1, 10, 'abc', NUMERIC '1.25', STRUCT(1, 'x', STRUCT(2)));

CREATE OR REPLACE TABLE ${qual("tc_sync")} (
  id INT64,
  \`my-val\` INT64,
  drop_me STRING,
  s STRUCT<\`sub-a\` INT64, \`order\` STRING, \`a<b\` INT64, \`a>b\` INT64, \`my field\` STRING, \`foo int64\` STRING>
);
INSERT INTO ${qual("tc_sync")} VALUES (1, 10, 'keep', STRUCT(1, 'v1', 2, 3, 'sp', 'kw'));

CREATE OR REPLACE TABLE ${qual("tc_insert_overwrite")} (
  ts TIMESTAMP,
  val INT64
)
PARTITION BY DATE(ts);
INSERT INTO ${qual("tc_insert_overwrite")} VALUES
  (TIMESTAMP '2024-01-01 00:00:00 UTC', 1),
  (TIMESTAMP '2024-01-02 00:00:00 UTC', 2);

CREATE OR REPLACE TABLE ${qual("tc_fail")} (
  id INT64,
  amount NUMERIC,
  bad_col INT64,
  s STRUCT<\`sub-a\` INT64, \`sub-b\` NUMERIC>
);
INSERT INTO ${qual("tc_fail")} VALUES (1, NUMERIC '10', 100, STRUCT(1, NUMERIC '2'));

CREATE OR REPLACE TABLE ${qual("tc_mixed_struct")} (
  id INT64,
  nested STRUCT<a NUMERIC, inner_s STRUCT<x FLOAT64>>
);
INSERT INTO ${qual("tc_mixed_struct")} VALUES (1, STRUCT(NUMERIC '3.5', STRUCT(4.25)));

CREATE OR REPLACE TABLE ${qual("tc_runtime_err")} (
  id INT64,
  amount INT64
);
INSERT INTO ${qual("tc_runtime_err")} VALUES (1, 10);`,
          { bigquery: { location: INTEGRATION_TEST_LOCATION } },
        );

        // Wave 1: EXTEND widening (scalar, parameterized, nested STRUCT), INSERT_OVERWRITE
        // widening, and FAIL narrowing (scalar + flexible nested STRUCT).
        const wave1 = await runWave({
          tc_extend: `
config { type: "incremental", onSchemaChange: "EXTEND" }
SELECT 2 AS id, NUMERIC '20.5' AS amount, 'abcdef' AS code, NUMERIC '2.3456' AS price, STRUCT(NUMERIC '3.5' AS a, 'y' AS b, STRUCT(4.25 AS x) AS inner_s) AS nested`,
          tc_insert_overwrite: `
config {
  type: "incremental",
  onSchemaChange: "EXTEND",
  incrementalStrategy: "INSERT_OVERWRITE",
  bigquery: { partitionBy: "DATE(ts)" }
}
SELECT TIMESTAMP('2024-01-02 12:00:00 UTC') AS ts, NUMERIC '2.5' AS val`,
          tc_fail: `
config { type: "incremental", onSchemaChange: "FAIL" }
SELECT 2 AS id, 20 AS amount, 101 AS bad_col, STRUCT(2 AS \`sub-a\`, 3 AS \`sub-b\`) AS s`,
        });
        expect(wave1.exitCode, `stdout:\n${wave1.stdout}\nstderr:\n${wave1.stderr}`).equals(0);

        const expectedExtendTypes = {
          id: "INT64",
          amount: "NUMERIC",
          code: "STRING",
          price: "NUMERIC",
          nested: "STRUCT<a NUMERIC, b STRING, inner_s STRUCT<x FLOAT64>>",
        };
        const expectedSyncInitialTypes = {
          id: "INT64",
          "my-val": "INT64",
          drop_me: "STRING",
          s: "STRUCT<sub-a INT64, `order` STRING, a<b INT64, a>b INT64, my field STRING, foo int64 STRING>",
        };
        const expectedFailTypes = {
          id: "INT64",
          amount: "NUMERIC",
          bad_col: "INT64",
          s: "STRUCT<sub-a INT64, sub-b NUMERIC>",
        };
        const expectedMixedTypes = {
          id: "INT64",
          nested: "STRUCT<a NUMERIC, inner_s STRUCT<x FLOAT64>>",
        };

        const afterWave1 = await getAllColumnTypes();
        expect(afterWave1.tc_extend).deep.equals(expectedExtendTypes);
        expect(afterWave1.tc_insert_overwrite).deep.equals({ ts: "TIMESTAMP", val: "NUMERIC" });
        expect(afterWave1.tc_fail).deep.equals(expectedFailTypes);

        // Wave 2: parallel failure & atomicity checks (independent actions run concurrently).
        const wave2 = await runWave({
          // One valid widening (amount -> BIGNUMERIC) + one invalid change (id -> STRING) fails in
          // pre-validation without widening amount and reports the forward-direction error.
          tc_extend: `
config { type: "incremental", onSchemaChange: "EXTEND" }
SELECT 'bad' AS id, BIGNUMERIC '30' AS amount, 'abcdef' AS code, NUMERIC '2.3456' AS price, STRUCT(NUMERIC '3.5' AS a, 'y' AS b, STRUCT(4.25 AS x) AS inner_s) AS nested`,
          // Drop + incompatible type change must fail without dropping drop_me.
          tc_sync: `
config { type: "incremental", uniqueKey: ["id"], onSchemaChange: "SYNCHRONIZE" }
SELECT 1 AS id, 'not_int' AS \`my-val\`, STRUCT(1 AS \`sub-a\`, 'v2' AS \`order\`, 2 AS \`a<b\`, 3 AS \`a>b\`, 'sp' AS \`my field\`, 'kw' AS \`foo int64\`) AS s`,
          // FAIL reports widened id, incompatible bad_col, and widened nested STRUCT s while
          // excluding narrowed amount.
          tc_fail: `
config { type: "incremental", onSchemaChange: "FAIL" }
SELECT NUMERIC '3' AS id, 20 AS amount, 'bad' AS bad_col, STRUCT(NUMERIC '1.5' AS \`sub-a\`, NUMERIC '2' AS \`sub-b\`) AS s`,
          // Mixed STRUCT (a widens while inner_s.x narrows) fails in both directions.
          tc_mixed_struct: `
config { type: "incremental", onSchemaChange: "EXTEND" }
SELECT 2 AS id, STRUCT(BIGNUMERIC '3.5' AS a, STRUCT(4 AS x) AS inner_s) AS nested`,
          // Runtime failure in SELECT combined with a valid widening leaves column types untouched.
          tc_runtime_err: `
config { type: "incremental", onSchemaChange: "EXTEND" }
SELECT 2 AS id, IF(1 = 1, ERROR('query runtime failure'), BIGNUMERIC '30') AS amount`,
        });
        expect(wave2.exitCode).equals(1);
        expect(getTableBigQueryError(wave2.stderr, "tc_extend")).to.include(
          "existing column type (INT64) is assignable to the new type (STRING)",
        );
        expect(getTableBigQueryError(wave2.stderr, "tc_sync")).to.include(
          "existing column type (INT64) is assignable to the new type (STRING)",
        );
        const failErr = getTableBigQueryError(wave2.stderr, "tc_fail");
        expect(failErr).to.include("Schema mismatch defined by on_schema_change = 'FAIL'.");
        expect(failErr).to.include('("id", "INT64", "NUMERIC")');
        expect(failErr).to.include('("bad_col", "INT64", "STRING")');
        expect(failErr).to.include(
          '("s", "STRUCT<`sub-a` INT64, `sub-b` NUMERIC>", "STRUCT<`sub-a` NUMERIC, `sub-b` NUMERIC>")',
        );
        expect(failErr).to.not.include('"amount"');
        expect(getTableBigQueryError(wave2.stderr, "tc_mixed_struct")).to.include(
          "is assignable to the new type",
        );
        expect(getTableBigQueryError(wave2.stderr, "tc_runtime_err")).to.include(
          "query runtime failure",
        );

        const afterWave2 = await getAllColumnTypes();
        expect(afterWave2.tc_extend).deep.equals(expectedExtendTypes);
        expect(afterWave2.tc_sync).deep.equals(expectedSyncInitialTypes);
        expect(afterWave2.tc_fail).deep.equals(expectedFailTypes);
        expect(afterWave2.tc_mixed_struct).deep.equals(expectedMixedTypes);
        expect(afterWave2.tc_runtime_err).deep.equals({ id: "INT64", amount: "INT64" });

        // Wave 3: EXTEND narrowing + SYNCHRONIZE combined uniqueKey/quoted/flexible STRUCT
        // widening, drop, and ADD COLUMN with flexible STRUCT & ARRAY<STRUCT> subfield names.
        const wave3 = await runWave({
          tc_extend: `
config { type: "incremental", onSchemaChange: "EXTEND" }
SELECT 3 AS id, 30 AS amount, 'ghi' AS code, 4 AS price, STRUCT(5 AS a, 'z' AS b, STRUCT(6 AS x) AS inner_s) AS nested`,
          tc_sync: `
config { type: "incremental", uniqueKey: ["id"], onSchemaChange: "SYNCHRONIZE" }
SELECT NUMERIC '1' AS id, 12.5 AS \`my-val\`, STRUCT(NUMERIC '2.5' AS \`sub-a\`, 'v2' AS \`order\`, 2.5 AS \`a<b\`, 3 AS \`a>b\`, 'sp2' AS \`my field\`, 'kw2' AS \`foo int64\`) AS s, STRUCT('x' AS \`new-sub\`, 'y' AS \`new field\`) AS added_struct, [STRUCT(1 AS \`arr-sub\`, 'z' AS \`a<b\`)] AS added_arr`,
        });
        expect(wave3.exitCode, `stdout:\n${wave3.stdout}\nstderr:\n${wave3.stderr}`).equals(0);

        const expectedSyncedTypes = {
          id: "NUMERIC",
          "my-val": "FLOAT64",
          s: "STRUCT<sub-a NUMERIC, `order` STRING, a<b FLOAT64, a>b INT64, my field STRING, foo int64 STRING>",
          added_struct: "STRUCT<new-sub STRING, new field STRING>",
          added_arr: "ARRAY<STRUCT<arr-sub INT64, a<b STRING>>",
        };
        const afterWave3 = await getAllColumnTypes();
        expect(afterWave3.tc_extend).deep.equals(expectedExtendTypes);
        expect(afterWave3.tc_sync).deep.equals(expectedSyncedTypes);

        // Wave 4: SYNCHRONIZE merge with narrower types (including uniqueKey and flexible STRUCT).
        const wave4 = await runWave({
          tc_sync: `
config { type: "incremental", uniqueKey: ["id"], onSchemaChange: "SYNCHRONIZE" }
SELECT 1 AS id, 20 AS \`my-val\`, STRUCT(4 AS \`sub-a\`, 'v3' AS \`order\`, 5 AS \`a<b\`, 6 AS \`a>b\`, 'sp3' AS \`my field\`, 'kw3' AS \`foo int64\`) AS s, STRUCT('x2' AS \`new-sub\`, 'y2' AS \`new field\`) AS added_struct, [STRUCT(2 AS \`arr-sub\`, 'z2' AS \`a<b\`)] AS added_arr`,
        });
        expect(wave4.exitCode, `stdout:\n${wave4.stdout}\nstderr:\n${wave4.stderr}`).equals(0);
        expect((await getAllColumnTypes()).tc_sync).deep.equals(expectedSyncedTypes);

        // Verify final rows across mutated tables.
        const [extendRows, syncRows, overwriteRows, failRows] = await Promise.all([
          dbadapter.execute(
            `SELECT id, CAST(amount AS STRING) AS amount, code, CAST(price AS STRING) AS price, CAST(nested.a AS STRING) AS nested_a, nested.b AS nested_b, nested.inner_s.x AS inner_x FROM ${qual("tc_extend")} ORDER BY id`,
            { bigquery: { location: INTEGRATION_TEST_LOCATION } },
          ),
          dbadapter.execute(
            `SELECT CAST(id AS STRING) AS id, \`my-val\` AS my_val, CAST(s.\`sub-a\` AS STRING) AS sub_a, s.\`order\` AS ord, s.\`a<b\` AS lt, s.\`a>b\` AS gt, s.\`my field\` AS mf, s.\`foo int64\` AS kw, added_struct.\`new-sub\` AS new_sub, added_struct.\`new field\` AS new_field, added_arr[OFFSET(0)].\`arr-sub\` AS arr_sub, added_arr[OFFSET(0)].\`a<b\` AS arr_lt FROM ${qual("tc_sync")}`,
            { bigquery: { location: INTEGRATION_TEST_LOCATION } },
          ),
          dbadapter.execute(
            `SELECT CAST(val AS STRING) AS val FROM ${qual("tc_insert_overwrite")} ORDER BY ts`,
            { bigquery: { location: INTEGRATION_TEST_LOCATION } },
          ),
          dbadapter.execute(
            `SELECT id, CAST(amount AS STRING) AS amount, bad_col, s.\`sub-a\` AS sa, CAST(s.\`sub-b\` AS STRING) AS sb FROM ${qual("tc_fail")} ORDER BY id`,
            { bigquery: { location: INTEGRATION_TEST_LOCATION } },
          ),
        ]);

        expect(extendRows.rows).deep.equals([
          {
            id: 1,
            amount: "10",
            code: "abc",
            price: "1.25",
            nested_a: "1",
            nested_b: "x",
            inner_x: 2,
          },
          {
            id: 2,
            amount: "20.5",
            code: "abcdef",
            price: "2.3456",
            nested_a: "3.5",
            nested_b: "y",
            inner_x: 4.25,
          },
          {
            id: 3,
            amount: "30",
            code: "ghi",
            price: "4",
            nested_a: "5",
            nested_b: "z",
            inner_x: 6,
          },
        ]);
        expect(syncRows.rows).deep.equals([
          {
            id: "1",
            my_val: 20,
            sub_a: "4",
            ord: "v3",
            lt: 5,
            gt: 6,
            mf: "sp3",
            kw: "kw3",
            new_sub: "x2",
            new_field: "y2",
            arr_sub: 2,
            arr_lt: "z2",
          },
        ]);
        expect(overwriteRows.rows).deep.equals([{ val: "1" }, { val: "2.5" }]);
        expect(failRows.rows).deep.equals([
          { id: 1, amount: "10", bad_col: 100, sa: 1, sb: "2" },
          { id: 2, amount: "20", bad_col: 101, sa: 2, sb: "3" },
        ]);
      },
    );
  });
});
