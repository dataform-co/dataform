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
      "executes SYNCHRONIZE strategy in BigQuery and drops removed columns while adding new ones",
      { timeout: 120000 },
      async () => {
        writeDefinitionFile(
          projectDir,
          "example_synchronize.sqlx",
          `
config {
  type: "incremental",
  uniqueKey: ["id"],
  onSchemaChange: "SYNCHRONIZE"
}
\${when(
  incremental(),
  "SELECT 1 AS id, 'synced' AS field2",
  "SELECT 1 AS id, 'old' AS field1"
)}
`,
        );

        writeDefinitionFile(
          projectDir,
          "verify_synchronize.sqlx",
          `
config {
  type: "assertion"
}
SELECT * FROM \${ref("example_synchronize")}
WHERE id != 1 OR field2 IS NULL OR field2 != 'synced'
   OR (SELECT COUNT(*) FROM \${ref("example_synchronize")}) != 1
`,
        );

        const initialRunResult = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--actions=example_synchronize",
        ]);
        expect(
          initialRunResult.exitCode,
          `stdout:\n${initialRunResult.stdout}\nstderr:\n${initialRunResult.stderr}`,
        ).equals(0);

        // Execute SYNCHRONIZE live against BigQuery (drops field1, adds field2) and verify result.
        const syncRunResult = await runCli("run", [projectDir, "--credentials", CREDENTIALS_PATH]);
        expect(
          syncRunResult.exitCode,
          `stdout:\n${syncRunResult.stdout}\nstderr:\n${syncRunResult.stderr}`,
        ).equals(0);

        const tableMetadata = await dbadapter.table({
          database: INTEGRATION_TEST_PROJECT,
          schema: uniqueDataset,
          name: "example_synchronize",
        });
        expect(tableMetadata.fields.map((f) => f.name)).deep.equals(["id", "field2"]);
      },
    );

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

    test(
      "executes INSERT_OVERWRITE incremental strategy with EXTEND in BigQuery",
      { timeout: 120000 },
      async () => {
        writeDefinitionFile(
          projectDir,
          "example_insert_overwrite.sqlx",
          `
config {
  type: "incremental",
  onSchemaChange: "EXTEND",
  incrementalStrategy: "INSERT_OVERWRITE",
  bigquery: {
    partitionBy: "DATE(ts)"
  }
}
\${when(
  incremental(),
  "SELECT TIMESTAMP('2024-01-02 12:00:00 UTC') AS ts, 2 AS id, 'overwritten' AS field1, 'added' AS field2",
  "SELECT TIMESTAMP('2024-01-01 00:00:00 UTC') AS ts, 1 AS id, 'keep' AS field1 UNION ALL SELECT TIMESTAMP('2024-01-02 00:00:00 UTC') AS ts, 2 AS id, 'overwrite_me' AS field1"
)}
`,
        );

        writeDefinitionFile(
          projectDir,
          "verify_insert_overwrite.sqlx",
          `
config {
  type: "assertion"
}
SELECT * FROM \${ref("example_insert_overwrite")}
WHERE NOT (
  (id = 1 AND field1 = 'keep' AND field2 IS NULL) OR
  (id = 2 AND field1 = 'overwritten' AND field2 = 'added')
)
OR (SELECT COUNT(*) FROM \${ref("example_insert_overwrite")}) != 2
`,
        );

        const initialRunResult = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--actions=example_insert_overwrite",
        ]);
        expect(
          initialRunResult.exitCode,
          `stdout:\n${initialRunResult.stdout}\nstderr:\n${initialRunResult.stderr}`,
        ).equals(0);

        const incrementalRunResult = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
        ]);
        expect(
          incrementalRunResult.exitCode,
          `stdout:\n${incrementalRunResult.stdout}\nstderr:\n${incrementalRunResult.stderr}`,
        ).equals(0);
      },
    );

    test(
      "executes pre_operations and post_operations in the same scope as onSchemaChange incremental query",
      { timeout: 120000 },
      async () => {
        writeDefinitionFile(
          projectDir,
          "example_pre_post_ops.sqlx",
          `
config {
  type: "incremental",
  onSchemaChange: "EXTEND"
}

pre_operations {
  DECLARE pre_op_var STRING DEFAULT 'from_pre_op';
}

\${when(
  incremental(),
  "SELECT 2 AS id, pre_op_var AS field1, 'added_in_query' AS field2",
  "SELECT 1 AS id, 'initial' AS field1"
)}

post_operations {
  \${when(
    incremental(),
    \`INSERT INTO \${self()} (id, field1, field2) VALUES (3, pre_op_var, 'added_in_post_op')\`
  )}
}
`,
        );

        writeDefinitionFile(
          projectDir,
          "verify_pre_post_ops.sqlx",
          `
config {
  type: "assertion"
}
SELECT * FROM \${ref("example_pre_post_ops")}
WHERE NOT (
  (id = 1 AND field1 = 'initial' AND field2 IS NULL) OR
  (id = 2 AND field1 = 'from_pre_op' AND field2 = 'added_in_query') OR
  (id = 3 AND field1 = 'from_pre_op' AND field2 = 'added_in_post_op')
)
OR (SELECT COUNT(*) FROM \${ref("example_pre_post_ops")}) != 3
`,
        );

        // Initial run creates the table with (id, field1).
        const initialRunResult = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
          "--actions=example_pre_post_ops",
        ]);
        expect(
          initialRunResult.exitCode,
          `stdout:\n${initialRunResult.stdout}\nstderr:\n${initialRunResult.stderr}`,
        ).equals(0);

        // Incremental run alters the table to add field2, populates it using pre_op_var in both
        // the incremental query and post_operations, and verifies the resulting rows.
        const incrementalRunResult = await runCli("run", [
          projectDir,
          "--credentials",
          CREDENTIALS_PATH,
        ]);
        expect(
          incrementalRunResult.exitCode,
          `stdout:\n${incrementalRunResult.stdout}\nstderr:\n${incrementalRunResult.stderr}`,
        ).equals(0);
      },
    );

    const getColumnTypes = async (tableName: string): Promise<{ [col: string]: string }> => {
      const { rows } = await dbadapter.execute(
        `SELECT column_name, data_type FROM \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.INFORMATION_SCHEMA.COLUMNS\` WHERE table_name = '${tableName}'`,
        { bigquery: { location: INTEGRATION_TEST_LOCATION } },
      );
      return Object.fromEntries(rows.map((row) => [row.column_name, row.data_type]));
    };

    test(
      "widens scalar, parameterized, and nested STRUCT column types for EXTEND and rejects incompatible or narrowing changes",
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
        // (id -> STRING) fails during pre-validation without widening amount on the target table.
        const partialInvalidRun = await writeAndRun(
          "SELECT 'bad' AS id, BIGNUMERIC '30' AS amount, 'abcdef' AS code, NUMERIC '2.3456' AS price, STRUCT(NUMERIC '3.5' AS a, 'y' AS b, STRUCT(4.25 AS x) AS inner_s) AS nested",
        );
        expect(partialInvalidRun.exitCode).equals(1);
        expect(await getColumnTypes(tableName)).deep.equals(expectedWidenedTypes);

        // Narrowing scalar (NUMERIC -> INT64) fails.
        const narrowScalarRun = await writeAndRun(
          "SELECT 3 AS id, 30 AS amount, 'abcdef' AS code, NUMERIC '2.3456' AS price, STRUCT(NUMERIC '3.5' AS a, 'y' AS b, STRUCT(4.25 AS x) AS inner_s) AS nested",
        );
        expect(narrowScalarRun.exitCode).equals(1);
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
          "SELECT 1 AS id, 10 AS `my-val`, 'keep' AS drop_me, STRUCT(1 AS sub_a, 'v1' AS `order`) AS s",
        );
        expect(
          initialRun.exitCode,
          `stdout:\n${initialRun.stdout}\nstderr:\n${initialRun.stderr}`,
        ).equals(0);

        // Drop + incompatible type change must fail without dropping drop_me.
        const invalidRun = await writeAndRun(
          "SELECT 1 AS id, 'not_int' AS `my-val`, STRUCT(1 AS sub_a, 'v2' AS `order`) AS s",
        );
        expect(invalidRun.exitCode).equals(1);
        expect(await getColumnTypes(tableName)).deep.equals({
          id: "INT64",
          "my-val": "INT64",
          drop_me: "STRING",
          s: "STRUCT<sub_a INT64, `order` STRING>",
        });

        // Combined uniqueKey widening, quoted column widening, nested STRUCT widening (with a
        // reserved-word subfield), drop, and add.
        const syncRun = await writeAndRun(
          "SELECT NUMERIC '1' AS id, 12.5 AS `my-val`, STRUCT(NUMERIC '2.5' AS sub_a, 'v2' AS `order`) AS s, 'new' AS added",
        );
        expect(syncRun.exitCode, `stdout:\n${syncRun.stdout}\nstderr:\n${syncRun.stderr}`).equals(
          0,
        );
        expect(await getColumnTypes(tableName)).deep.equals({
          id: "NUMERIC",
          "my-val": "FLOAT64",
          s: "STRUCT<sub_a NUMERIC, `order` STRING>",
          added: "STRING",
        });

        const { rows } = await dbadapter.execute(
          `SELECT CAST(id AS STRING) AS id, \`my-val\` AS my_val, CAST(s.sub_a AS STRING) AS sub_a, s.\`order\` AS ord, added FROM \`${INTEGRATION_TEST_PROJECT}.${uniqueDataset}.${tableName}\``,
          { bigquery: { location: INTEGRATION_TEST_LOCATION } },
        );
        expect(rows).deep.equals([
          { id: "1", my_val: 12.5, sub_a: "2.5", ord: "v2", added: "new" },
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
      "rejects scalar widening, narrowing, incompatible, and nested STRUCT type changes for FAIL strategy",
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
          "SELECT 1 AS id, NUMERIC '10' AS amount, STRUCT(1 AS a, 'x' AS b) AS s",
        );
        expect(
          initialRun.exitCode,
          `stdout:\n${initialRun.stdout}\nstderr:\n${initialRun.stderr}`,
        ).equals(0);

        const widenResult = await writeAndRun(
          "SELECT NUMERIC '2' AS id, NUMERIC '10' AS amount, STRUCT(1 AS a, 'x' AS b) AS s",
        );
        expect(widenResult.exitCode).equals(1);
        expect(widenResult.stderr).to.include(
          "Schema mismatch defined by on_schema_change = 'FAIL'.",
        );
        expect(widenResult.stderr).to.include("changed column types:");
        expect(widenResult.stderr).to.include("id");
        expect(widenResult.stderr).to.include("INT64");
        expect(widenResult.stderr).to.include("NUMERIC");

        const narrowResult = await writeAndRun(
          "SELECT 2 AS id, 10 AS amount, STRUCT(1 AS a, 'x' AS b) AS s",
        );
        expect(narrowResult.exitCode).equals(1);
        expect(narrowResult.stderr).to.include(
          "Schema mismatch defined by on_schema_change = 'FAIL'.",
        );

        const incompatibleResult = await writeAndRun(
          "SELECT 'bad' AS id, NUMERIC '10' AS amount, STRUCT(1 AS a, 'x' AS b) AS s",
        );
        expect(incompatibleResult.exitCode).equals(1);
        expect(incompatibleResult.stderr).to.include(
          "Schema mismatch defined by on_schema_change = 'FAIL'.",
        );

        const structWidenResult = await writeAndRun(
          "SELECT 2 AS id, NUMERIC '10' AS amount, STRUCT(NUMERIC '1.5' AS a, 'x' AS b) AS s",
        );
        expect(structWidenResult.exitCode).equals(1);
        expect(structWidenResult.stderr).to.include(
          "Schema mismatch defined by on_schema_change = 'FAIL'.",
        );
      },
    );
  });
});
