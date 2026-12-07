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

    const getColumnTypes = async (tableName: string): Promise<{ [col: string]: string }> => {
      const { rows } = await dbadapter.execute(
        `SELECT column_name, data_type FROM \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.INFORMATION_SCHEMA.COLUMNS\` WHERE table_name = '${tableName}'`,
        { bigquery: { location: INTEGRATION_TEST_LOCATION } },
      );
      return Object.fromEntries(rows.map((row) => [row.column_name, row.data_type]));
    };

    test(
      "widens scalar, parameterized, and nested STRUCT column types for EXTEND, allows narrowing, and rejects incompatible changes",
      { timeout: 300000 },
      async () => {
        const tableName = "type_changes_extend";
        const qualifiedTable = `\`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.${tableName}\``;
        // Seed the target table with explicit DDL so `code` and `price` start as parameterized
        // types (BigQuery CTAS strips length/precision/scale parameters).
        await dbadapter.execute(
          `CREATE SCHEMA IF NOT EXISTS \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}\` OPTIONS (location = '${INTEGRATION_TEST_LOCATION}');
CREATE OR REPLACE TABLE ${qualifiedTable} (
  id INT64,
  amount INT64,
  code STRING(5),
  price NUMERIC(10, 2),
  nested STRUCT<a INT64, b STRING, inner_s STRUCT<x INT64>>
);
INSERT INTO ${qualifiedTable} VALUES (1, 10, 'abc', NUMERIC '1.25', STRUCT(1, 'x', STRUCT(2)));`,
          { bigquery: { location: INTEGRATION_TEST_LOCATION } },
        );
        const writeAndRun = async (query: string) => {
          writeDefinitionFile(
            projectDir,
            `${tableName}.sqlx`,
            `
config {
  type: "incremental",
  onSchemaChange: "EXTEND"
}
${query}
`,
          );
          return await runCli("run", [projectDir, "--credentials", CREDENTIALS_PATH]);
        };

        // Compatible widenings (scalar, parameterized -> unbounded, and multi-level STRUCT).
        const widenRun = await writeAndRun(
          "SELECT 2 AS id, NUMERIC '20.5' AS amount, 'abcdef' AS code, NUMERIC '2.3456' AS price, STRUCT(NUMERIC '3.5' AS a, 'y' AS b, STRUCT(4.25 AS x) AS inner_s) AS nested",
        );
        expect(
          widenRun.exitCode,
          `stdout:\n${widenRun.stdout}\nstderr:\n${widenRun.stderr}`,
        ).equals(0);

        const expectedWidenedTypes = {
          id: "INT64",
          amount: "NUMERIC",
          code: "STRING",
          price: "NUMERIC",
          nested: "STRUCT<a NUMERIC, b STRING, inner_s STRUCT<x FLOAT64>>",
        };
        expect(await getColumnTypes(tableName)).deep.equals(expectedWidenedTypes);

        // Multi-column change with one valid widening (amount -> BIGNUMERIC) and one invalid change
        // (id -> STRING) fails during pre-validation without widening amount on the target table,
        // and surfaces the forward-direction error (INT64 -> STRING).
        const partialInvalidRun = await writeAndRun(
          "SELECT 'bad' AS id, BIGNUMERIC '30' AS amount, 'abcdef' AS code, NUMERIC '2.3456' AS price, STRUCT(NUMERIC '3.5' AS a, 'y' AS b, STRUCT(4.25 AS x) AS inner_s) AS nested",
        );
        expect(partialInvalidRun.exitCode).equals(1);
        expect(partialInvalidRun.stderr).to.include(
          "existing column type (INT64) is assignable to the new type (STRING)",
        );
        expect(await getColumnTypes(tableName)).deep.equals(expectedWidenedTypes);

        // Narrowing scalar (INT64 -> NUMERIC) and nested STRUCT fields (INT64 -> NUMERIC/FLOAT64)
        // succeed without narrowing the target table schema.
        const narrowRun = await writeAndRun(
          "SELECT 3 AS id, 30 AS amount, 'ghi' AS code, 4 AS price, STRUCT(5 AS a, 'z' AS b, STRUCT(6 AS x) AS inner_s) AS nested",
        );
        expect(
          narrowRun.exitCode,
          `stdout:\n${narrowRun.stdout}\nstderr:\n${narrowRun.stderr}`,
        ).equals(0);
        expect(await getColumnTypes(tableName)).deep.equals(expectedWidenedTypes);

        // Mixed STRUCT (a widens NUMERIC -> BIGNUMERIC while inner_s.x narrows FLOAT64 -> INT64)
        // fails because neither direction is purely assignable.
        const mixedStructRun = await writeAndRun(
          "SELECT 4 AS id, NUMERIC '30' AS amount, 'abcdef' AS code, NUMERIC '2.3456' AS price, STRUCT(BIGNUMERIC '3.5' AS a, 'y' AS b, STRUCT(4 AS x) AS inner_s) AS nested",
        );
        expect(mixedStructRun.exitCode).equals(1);
        expect(await getColumnTypes(tableName)).deep.equals(expectedWidenedTypes);

        // Incompatible nested STRUCT field change (b: STRING -> INT64) fails.
        const badStructTypeRun = await writeAndRun(
          "SELECT 3 AS id, NUMERIC '30' AS amount, 'abcdef' AS code, NUMERIC '2.3456' AS price, STRUCT(NUMERIC '3.5' AS a, 99 AS b, STRUCT(4.25 AS x) AS inner_s) AS nested",
        );
        expect(badStructTypeRun.exitCode).equals(1);
        expect(await getColumnTypes(tableName)).deep.equals(expectedWidenedTypes);

        // Structural nested STRUCT change (adding a subfield) fails.
        const addStructFieldRun = await writeAndRun(
          "SELECT 3 AS id, NUMERIC '30' AS amount, 'abcdef' AS code, NUMERIC '2.3456' AS price, STRUCT(NUMERIC '3.5' AS a, 'y' AS b, STRUCT(4.25 AS x) AS inner_s, 'extra' AS c) AS nested",
        );
        expect(addStructFieldRun.exitCode).equals(1);
        expect(await getColumnTypes(tableName)).deep.equals(expectedWidenedTypes);

        // Runtime failure in SELECT combined with a valid widening leaves column types untouched.
        const runtimeErrorRun = await writeAndRun(
          "SELECT 3 AS id, IF(1 = 1, ERROR('query runtime failure'), BIGNUMERIC '30') AS amount, 'abcdef' AS code, NUMERIC '2.3456' AS price, STRUCT(NUMERIC '3.5' AS a, 'y' AS b, STRUCT(4.25 AS x) AS inner_s) AS nested",
        );
        expect(runtimeErrorRun.exitCode).equals(1);
        expect(runtimeErrorRun.stderr).to.include("query runtime failure");
        expect(await getColumnTypes(tableName)).deep.equals(expectedWidenedTypes);

        // Existing and newly inserted rows remain intact.
        const { rows } = await dbadapter.execute(
          `SELECT id, CAST(amount AS STRING) AS amount, code, CAST(price AS STRING) AS price, CAST(nested.a AS STRING) AS nested_a, nested.b AS nested_b, nested.inner_s.x AS inner_x FROM \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.${tableName}\` ORDER BY id`,
          { bigquery: { location: INTEGRATION_TEST_LOCATION } },
        );
        expect(rows).deep.equals([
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
      },
    );

    test(
      "widens columns for SYNCHRONIZE (including uniqueKey and quoted names) without dropping columns on invalid type change",
      { timeout: 300000 },
      async () => {
        const tableName = "type_changes_synchronize";
        const writeAndRun = async (query: string) => {
          writeDefinitionFile(
            projectDir,
            `${tableName}.sqlx`,
            `
config {
  type: "incremental",
  uniqueKey: ["id"],
  onSchemaChange: "SYNCHRONIZE"
}
${query}
`,
          );
          return await runCli("run", [projectDir, "--credentials", CREDENTIALS_PATH]);
        };

        const initialRun = await writeAndRun(
          "SELECT 1 AS id, 10 AS `my-val`, 'keep' AS drop_me, STRUCT(1 AS `sub-a`, 'v1' AS `order`, 2 AS `a<b`, 3 AS `a>b`, 'sp' AS `my field`, 'kw' AS `foo int64`) AS s",
        );
        expect(
          initialRun.exitCode,
          `stdout:\n${initialRun.stdout}\nstderr:\n${initialRun.stderr}`,
        ).equals(0);

        // Drop + incompatible type change must fail without dropping drop_me.
        const invalidRun = await writeAndRun(
          "SELECT 1 AS id, 'not_int' AS `my-val`, STRUCT(1 AS `sub-a`, 'v2' AS `order`, 2 AS `a<b`, 3 AS `a>b`, 'sp' AS `my field`, 'kw' AS `foo int64`) AS s",
        );
        expect(invalidRun.exitCode).equals(1);
        expect(await getColumnTypes(tableName)).deep.equals({
          id: "INT64",
          "my-val": "INT64",
          drop_me: "STRING",
          s: "STRUCT<sub-a INT64, `order` STRING, a<b INT64, a>b INT64, my field STRING, foo int64 STRING>",
        });

        // Combined uniqueKey widening, quoted column widening, nested STRUCT widening with
        // flexible subfield names (hyphens, spaces, <, >, reserved words, keywords), drop, and
        // ADD COLUMN for new STRUCT and ARRAY<STRUCT> columns with flexible subfield names.
        const syncRun = await writeAndRun(
          "SELECT NUMERIC '1' AS id, 12.5 AS `my-val`, STRUCT(NUMERIC '2.5' AS `sub-a`, 'v2' AS `order`, 2.5 AS `a<b`, 3 AS `a>b`, 'sp2' AS `my field`, 'kw2' AS `foo int64`) AS s, STRUCT('x' AS `new-sub`, 'y' AS `new field`) AS added_struct, [STRUCT(1 AS `arr-sub`, 'z' AS `a<b`)] AS added_arr",
        );
        expect(syncRun.exitCode, `stdout:\n${syncRun.stdout}\nstderr:\n${syncRun.stderr}`).equals(
          0,
        );
        const expectedSyncedTypes = {
          id: "NUMERIC",
          "my-val": "FLOAT64",
          s: "STRUCT<sub-a NUMERIC, `order` STRING, a<b FLOAT64, a>b INT64, my field STRING, foo int64 STRING>",
          added_struct: "STRUCT<new-sub STRING, new field STRING>",
          added_arr: "ARRAY<STRUCT<arr-sub INT64, a<b STRING>>",
        };
        expect(await getColumnTypes(tableName)).deep.equals(expectedSyncedTypes);

        const { rows } = await dbadapter.execute(
          `SELECT CAST(id AS STRING) AS id, \`my-val\` AS my_val, CAST(s.\`sub-a\` AS STRING) AS sub_a, s.\`order\` AS ord, s.\`a<b\` AS lt, s.\`a>b\` AS gt, s.\`my field\` AS mf, s.\`foo int64\` AS kw, added_struct.\`new-sub\` AS new_sub, added_struct.\`new field\` AS new_field, added_arr[OFFSET(0)].\`arr-sub\` AS arr_sub, added_arr[OFFSET(0)].\`a<b\` AS arr_lt FROM \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.${tableName}\``,
          { bigquery: { location: INTEGRATION_TEST_LOCATION } },
        );
        expect(rows).deep.equals([
          {
            id: "1",
            my_val: 12.5,
            sub_a: "2.5",
            ord: "v2",
            lt: 2.5,
            gt: 3,
            mf: "sp2",
            kw: "kw2",
            new_sub: "x",
            new_field: "y",
            arr_sub: 1,
            arr_lt: "z",
          },
        ]);

        // Merging narrower types (including uniqueKey and flexible nested STRUCT subfields)
        // succeeds and preserves the wider target column types.
        const narrowSyncRun = await writeAndRun(
          "SELECT 1 AS id, 20 AS `my-val`, STRUCT(4 AS `sub-a`, 'v3' AS `order`, 5 AS `a<b`, 6 AS `a>b`, 'sp3' AS `my field`, 'kw3' AS `foo int64`) AS s, STRUCT('x2' AS `new-sub`, 'y2' AS `new field`) AS added_struct, [STRUCT(2 AS `arr-sub`, 'z2' AS `a<b`)] AS added_arr",
        );
        expect(
          narrowSyncRun.exitCode,
          `stdout:\n${narrowSyncRun.stdout}\nstderr:\n${narrowSyncRun.stderr}`,
        ).equals(0);
        expect(await getColumnTypes(tableName)).deep.equals(expectedSyncedTypes);
        const { rows: rowsAfterNarrow } = await dbadapter.execute(
          `SELECT CAST(id AS STRING) AS id, \`my-val\` AS my_val, CAST(s.\`sub-a\` AS STRING) AS sub_a, s.\`order\` AS ord, s.\`a<b\` AS lt, added_struct.\`new-sub\` AS new_sub FROM \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.${tableName}\``,
          { bigquery: { location: INTEGRATION_TEST_LOCATION } },
        );
        expect(rowsAfterNarrow).deep.equals([
          { id: "1", my_val: 20, sub_a: "4", ord: "v3", lt: 5, new_sub: "x2" },
        ]);
      },
    );

    test("widens column types for INSERT_OVERWRITE with EXTEND", { timeout: 180000 }, async () => {
      const tableName = "type_changes_insert_overwrite";
      const writeAndRun = async (query: string) => {
        writeDefinitionFile(
          projectDir,
          `${tableName}.sqlx`,
          `
config {
  type: "incremental",
  onSchemaChange: "EXTEND",
  incrementalStrategy: "INSERT_OVERWRITE",
  bigquery: {
    partitionBy: "DATE(ts)"
  }
}
${query}
`,
        );
        return await runCli("run", [projectDir, "--credentials", CREDENTIALS_PATH]);
      };

      const initialRun = await writeAndRun(
        "SELECT TIMESTAMP('2024-01-01 00:00:00 UTC') AS ts, 1 AS val UNION ALL SELECT TIMESTAMP('2024-01-02 00:00:00 UTC') AS ts, 2 AS val",
      );
      expect(
        initialRun.exitCode,
        `stdout:\n${initialRun.stdout}\nstderr:\n${initialRun.stderr}`,
      ).equals(0);

      const overwriteRun = await writeAndRun(
        "SELECT TIMESTAMP('2024-01-02 12:00:00 UTC') AS ts, NUMERIC '2.5' AS val",
      );
      expect(
        overwriteRun.exitCode,
        `stdout:\n${overwriteRun.stdout}\nstderr:\n${overwriteRun.stderr}`,
      ).equals(0);
      expect(await getColumnTypes(tableName)).deep.equals({
        ts: "TIMESTAMP",
        val: "NUMERIC",
      });

      const { rows } = await dbadapter.execute(
        `SELECT CAST(val AS STRING) AS val FROM \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.${tableName}\` ORDER BY ts`,
        { bigquery: { location: INTEGRATION_TEST_LOCATION } },
      );
      expect(rows).deep.equals([{ val: "1" }, { val: "2.5" }]);
    });

    test(
      "allows narrowing and rejects widening, incompatible, and nested STRUCT type changes for FAIL strategy",
      { timeout: 240000 },
      async () => {
        const tableName = "type_changes_fail";
        const writeAndRun = async (query: string) => {
          writeDefinitionFile(
            projectDir,
            `${tableName}.sqlx`,
            `
config {
  type: "incremental",
  onSchemaChange: "FAIL"
}
${query}
`,
          );
          return await runCli("run", [projectDir, "--credentials", CREDENTIALS_PATH]);
        };

        const initialRun = await writeAndRun(
          "SELECT 1 AS id, NUMERIC '10' AS amount, STRUCT(1 AS `sub-a`, NUMERIC '2' AS `sub-b`) AS s",
        );
        expect(
          initialRun.exitCode,
          `stdout:\n${initialRun.stdout}\nstderr:\n${initialRun.stderr}`,
        ).equals(0);

        // Widening id alongside narrowing amount reports only id in changed column types.
        const widenResult = await writeAndRun(
          "SELECT NUMERIC '2' AS id, 20 AS amount, STRUCT(1 AS `sub-a`, NUMERIC '2' AS `sub-b`) AS s",
        );
        expect(widenResult.exitCode).equals(1);
        expect(widenResult.stderr).to.include(
          "Schema mismatch defined by on_schema_change = 'FAIL'.",
        );
        expect(widenResult.stderr).to.include('changed column types: [("id", "INT64", "NUMERIC")]');

        // Narrowing scalar and flexible nested STRUCT fields succeeds without changing the table schema.
        const narrowResult = await writeAndRun(
          "SELECT 2 AS id, 20 AS amount, STRUCT(2 AS `sub-a`, 3 AS `sub-b`) AS s",
        );
        expect(
          narrowResult.exitCode,
          `stdout:\n${narrowResult.stdout}\nstderr:\n${narrowResult.stderr}`,
        ).equals(0);
        expect(await getColumnTypes(tableName)).deep.equals({
          id: "INT64",
          amount: "NUMERIC",
          s: "STRUCT<sub-a INT64, sub-b NUMERIC>",
        });

        const incompatibleResult = await writeAndRun(
          "SELECT 'bad' AS id, NUMERIC '10' AS amount, STRUCT(1 AS `sub-a`, NUMERIC '2' AS `sub-b`) AS s",
        );
        expect(incompatibleResult.exitCode).equals(1);
        expect(incompatibleResult.stderr).to.include(
          "Schema mismatch defined by on_schema_change = 'FAIL'.",
        );

        const structWidenResult = await writeAndRun(
          "SELECT 3 AS id, NUMERIC '10' AS amount, STRUCT(NUMERIC '1.5' AS `sub-a`, NUMERIC '2' AS `sub-b`) AS s",
        );
        expect(structWidenResult.exitCode).equals(1);
        expect(structWidenResult.stderr).to.include(
          "Schema mismatch defined by on_schema_change = 'FAIL'.",
        );

        const { rows } = await dbadapter.execute(
          `SELECT id, CAST(amount AS STRING) AS amount, s.\`sub-a\` AS sa, CAST(s.\`sub-b\` AS STRING) AS sb FROM \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.${tableName}\` ORDER BY id`,
          { bigquery: { location: INTEGRATION_TEST_LOCATION } },
        );
        expect(rows).deep.equals([
          { id: 1, amount: "10", sa: 1, sb: "2" },
          { id: 2, amount: "20", sa: 2, sb: "3" },
        ]);
      },
    );
  });
});
