import { expect } from "chai";

import * as dfapi from "df/cli/api";
import { DELETE_TABLE_TASK_TYPE } from "df/cli/api/commands/target_type";
import { BigQueryDbAdapter } from "df/cli/api/dbadapters/bigquery";
import {
  buildDryRunValidationQueries,
  dryRunValidationQueryKey,
} from "df/cli/api/utils/dry_run_validation";
import {
  CREDENTIALS_PATH,
  INTEGRATION_TEST_LOCATION,
  INTEGRATION_TEST_PROJECT,
} from "df/cli/index_test_base";
import { targetAsReadableString } from "df/core/targets";
import { dataform } from "df/protos/ts";
import { test } from "df/testing";
import { dropDatasets, dropStaleDatasets, makeUniqueSuffix } from "df/testing/bigquery";
import { integrationSuite } from "df/testing/credentials";

const DATASET_PREFIX = "df_integration_test_table_type_changes";
const TEST_TIMEOUT_MS = 120000;

integrationSuite(
  "@dataform/integration/table_type_changes",
  { parallel: true },
  ({ before, after }) => {
    const credentials = dfapi.credentials.read(CREDENTIALS_PATH);
    const dbadapter = new BigQueryDbAdapter(credentials);
    const uniqueSuffix = makeUniqueSuffix();
    const dataset = `${DATASET_PREFIX}_${uniqueSuffix}`;
    const sourceTableFqn = `\`${INTEGRATION_TEST_PROJECT}.${dataset}.source_table\``;
    // Dedicated base table for the dry-run conflicting-types test so concurrent materialized-view
    // deletions over `source_table` in sibling parallel tests cannot trigger BigQuery HTTP 404
    // errors during dry-run planning of the aggregate validation SELECT.
    const dryRunSourceTableFqn = `\`${INTEGRATION_TEST_PROJECT}.${dataset}.dryrun_source_table\``;

    const projectConfig: dataform.IProjectConfig = {
      warehouse: "bigquery",
      defaultDatabase: INTEGRATION_TEST_PROJECT,
      defaultSchema: dataset,
      defaultLocation: INTEGRATION_TEST_LOCATION,
    };

    const targetOf = (name: string): dataform.ITarget => ({
      database: INTEGRATION_TEST_PROJECT,
      schema: dataset,
      name,
    });

    const fqnOf = (name: string) => `\`${INTEGRATION_TEST_PROJECT}.${dataset}.${name}\``;

    const executeSql = (sql: string) =>
      dbadapter.execute(sql, { bigquery: { location: INTEGRATION_TEST_LOCATION } });

    const getInformationSchemaType = async (name: string): Promise<string | null> => {
      const { rows } = await executeSql(
        `SELECT table_type FROM \`${INTEGRATION_TEST_PROJECT}.${dataset}.INFORMATION_SCHEMA.TABLES\` WHERE table_name = '${name}'`,
      );
      return rows.length > 0 ? rows[0].table_type : null;
    };

    const getRowCount = async (name: string): Promise<number> => {
      const { rows } = await executeSql(`SELECT COUNT(*) AS cnt FROM ${fqnOf(name)}`);
      return Number(rows[0].cnt);
    };

    const createTable = async (name: string) => {
      await executeSql(`CREATE TABLE ${fqnOf(name)} AS SELECT 1 AS id, 'a' AS val`);
    };

    const createView = async (name: string, baseTableFqn: string = sourceTableFqn) => {
      await executeSql(`CREATE VIEW ${fqnOf(name)} AS SELECT id, val FROM ${baseTableFqn}`);
    };

    const createMaterializedView = async (name: string, baseTableFqn: string = sourceTableFqn) => {
      await executeSql(
        `CREATE MATERIALIZED VIEW ${fqnOf(name)} AS SELECT id, COUNT(*) AS cnt FROM ${baseTableFqn} GROUP BY id`,
      );
    };

    const createSnapshot = async (name: string) => {
      await executeSql(`CREATE SNAPSHOT TABLE ${fqnOf(name)} CLONE ${sourceTableFqn}`);
    };

    const createExternalTable = async (name: string) => {
      // Explicit schema with GOOGLE_SHEETS makes external table creation purely metadata-only:
      // BigQuery does not validate or access any external storage/GCS bucket until queried, so
      // this works in any region and private project without GCS permissions.
      await executeSql(
        `CREATE EXTERNAL TABLE ${fqnOf(name)} (id INT64, val STRING) OPTIONS (format = 'GOOGLE_SHEETS', uris = ['https://docs.google.com/spreadsheets/d/dummy'])`,
      );
    };

    const assertCleanSql = (sql: string) => {
      const lower = sql.toLowerCase();
      expect(lower).to.not.include("drop ");
      expect(lower).to.not.include("declare ");
      expect(lower).to.not.include("information_schema");
    };

    const buildAndRun = async (
      compiledGraph: dataform.ICompiledGraph,
      runConfig: dataform.IRunConfig = {},
      options?: { dryRun?: boolean },
    ) => {
      const executionGraph = await dfapi.build(compiledGraph, runConfig, dbadapter);
      const dryRunValidationQueries = options?.dryRun
        ? buildDryRunValidationQueries(compiledGraph)
        : undefined;
      const runOptions = dryRunValidationQueries
        ? {
            bigquery: { dryRun: true },
            dryRunValidationQueries,
          }
        : undefined;
      const runResult = await dfapi.run(dbadapter, executionGraph, runOptions).result();
      return { executionGraph, runResult, dryRunValidationQueries };
    };

    const formatRunDebug = ({
      executionGraph,
      runResult,
      dryRunValidationQueries,
    }: {
      executionGraph: dataform.IExecutionGraph;
      runResult: dataform.IRunResult;
      dryRunValidationQueries?: Map<string, string>;
    }): string =>
      JSON.stringify(
        {
          status: dataform.RunResult.ExecutionStatus[runResult.status] ?? String(runResult.status),
          warehouseState: executionGraph.warehouseState
            ? (executionGraph.warehouseState.tables || []).map((table) => ({
                target: table.target ? targetAsReadableString(table.target) : undefined,
                type: dataform.TableMetadata.Type[table.type] ?? String(table.type),
                rawType: table.bigquery?.rawType,
              }))
            : undefined,
          actions: (runResult.actions || []).map((action) => ({
            target: action.target ? targetAsReadableString(action.target) : undefined,
            status: dataform.ActionResult.ExecutionStatus[action.status] ?? String(action.status),
            validationQuery: action.target
              ? dryRunValidationQueries?.get(dryRunValidationQueryKey(action.target))
              : undefined,
            tasks: (action.tasks || []).map((task) => ({
              type: task.type,
              status: dataform.TaskResult.ExecutionStatus[task.status] ?? String(task.status),
              message: task.message,
              errorMessage: task.errorMessage,
              compiledSql: task.compiledSql,
              jobId: task.metadata?.bigquery?.jobId,
            })),
          })),
        },
        null,
        2,
      );

    const singleTableGraph = (table: dataform.ITable): dataform.ICompiledGraph =>
      dataform.CompiledGraph.create({
        projectConfig,
        tables: [table],
      });

    before("prepare dataset and source table", { timeout: TEST_TIMEOUT_MS }, async () => {
      await dropStaleDatasets(dbadapter, {
        project: INTEGRATION_TEST_PROJECT,
        location: INTEGRATION_TEST_LOCATION,
        prefixes: [DATASET_PREFIX],
      });
      await executeSql(
        `CREATE SCHEMA IF NOT EXISTS \`${INTEGRATION_TEST_PROJECT}.${dataset}\` OPTIONS(location='${INTEGRATION_TEST_LOCATION}')`,
      );
      await Promise.all([
        executeSql(
          `CREATE TABLE ${sourceTableFqn} AS SELECT 1 AS id, 'a' AS val UNION ALL SELECT 2 AS id, 'b' AS val`,
        ),
        executeSql(
          `CREATE TABLE ${dryRunSourceTableFqn} AS SELECT 1 AS id, 'a' AS val UNION ALL SELECT 2 AS id, 'b' AS val`,
        ),
      ]);
    });

    after("drop test dataset", { timeout: TEST_TIMEOUT_MS }, async () => {
      await dropDatasets(dbadapter, INTEGRATION_TEST_PROJECT, [dataset]);
    });

    test(
      "materialized view -> materialized view (re-run) does not delete or emit DROP",
      { timeout: TEST_TIMEOUT_MS },
      async () => {
        const name = "mv_to_mv";
        await createMaterializedView(name);
        const graph = singleTableGraph({
          target: targetOf(name),
          type: "view",
          enumType: dataform.TableType.VIEW,
          materialized: true,
          query: `SELECT id, COUNT(*) AS cnt FROM ${sourceTableFqn} GROUP BY id`,
        });

        const run = await buildAndRun(graph);
        const { executionGraph, runResult } = run;

        expect(runResult.status, formatRunDebug(run)).equals(
          dataform.RunResult.ExecutionStatus.SUCCESSFUL,
        );
        assertCleanSql(executionGraph.actions[0].tasks[0].statement);
        expect(runResult.actions[0].tasks.length).equals(1);
        expect(runResult.actions[0].tasks[0].type).to.not.equal(DELETE_TABLE_TASK_TYPE);
        expect(await getInformationSchemaType(name)).equals("MATERIALIZED VIEW");
      },
    );

    test(
      "materialized view -> materialized view with description and labels succeeds",
      { timeout: TEST_TIMEOUT_MS },
      async () => {
        const name = "mv_with_metadata";
        await createMaterializedView(name);
        const graph = singleTableGraph({
          target: targetOf(name),
          type: "view",
          enumType: dataform.TableType.VIEW,
          materialized: true,
          query: `SELECT id, COUNT(*) AS cnt FROM ${sourceTableFqn} GROUP BY id`,
          actionDescriptor: {
            description: "Test materialized view description",
            bigqueryLabels: { env: "test" },
          },
        });

        const run = await buildAndRun(graph);

        expect(run.runResult.status, formatRunDebug(run)).equals(
          dataform.RunResult.ExecutionStatus.SUCCESSFUL,
        );
        expect(await getInformationSchemaType(name)).equals("MATERIALIZED VIEW");
      },
    );

    test("materialized view -> table", { timeout: TEST_TIMEOUT_MS }, async () => {
      const name = "mv_to_table";
      await createMaterializedView(name);
      const graph = singleTableGraph({
        target: targetOf(name),
        type: "table",
        enumType: dataform.TableType.TABLE,
        query: `SELECT id, val FROM ${sourceTableFqn}`,
      });

      const run = await buildAndRun(graph);
      const { executionGraph, runResult } = run;

      expect(runResult.status, formatRunDebug(run)).equals(
        dataform.RunResult.ExecutionStatus.SUCCESSFUL,
      );
      assertCleanSql(executionGraph.actions[0].tasks[0].statement);
      expect(runResult.actions[0].tasks.length).equals(2);
      expect(runResult.actions[0].tasks[0].type).equals(DELETE_TABLE_TASK_TYPE);
      expect(runResult.actions[0].tasks[0].message).include("Deleted existing materialized view");
      expect(await getInformationSchemaType(name)).equals("BASE TABLE");
    });

    test(
      "materialized view -> incremental replaces MV then appends incrementally",
      { timeout: TEST_TIMEOUT_MS },
      async () => {
        const name = "mv_to_incremental";
        await createMaterializedView(name);
        const graph = singleTableGraph({
          target: targetOf(name),
          type: "incremental",
          enumType: dataform.TableType.INCREMENTAL,
          query: `SELECT id, val FROM ${sourceTableFqn}`,
          incrementalQuery: `SELECT 3 AS id, 'c' AS val`,
        });

        const firstRun = await buildAndRun(graph);
        expect(firstRun.runResult.status, formatRunDebug(firstRun)).equals(
          dataform.RunResult.ExecutionStatus.SUCCESSFUL,
        );
        assertCleanSql(firstRun.executionGraph.actions[0].tasks[0].statement);
        expect(firstRun.runResult.actions[0].tasks.length).equals(2);
        expect(firstRun.runResult.actions[0].tasks[0].type).equals(DELETE_TABLE_TASK_TYPE);
        expect(await getInformationSchemaType(name)).equals("BASE TABLE");
        expect(await getRowCount(name)).equals(2);

        const secondRun = await buildAndRun(graph);
        expect(secondRun.runResult.status, formatRunDebug(secondRun)).equals(
          dataform.RunResult.ExecutionStatus.SUCCESSFUL,
        );
        expect(secondRun.runResult.actions[0].tasks.length).equals(1);
        expect(await getRowCount(name)).equals(3);
      },
    );

    test(
      "materialized view -> incremental (fullRefresh + protected)",
      { timeout: TEST_TIMEOUT_MS },
      async () => {
        const name = "mv_to_incremental_protected";
        await createMaterializedView(name);
        const graph = singleTableGraph({
          target: targetOf(name),
          type: "incremental",
          enumType: dataform.TableType.INCREMENTAL,
          protected: true,
          query: `SELECT id, val FROM ${sourceTableFqn}`,
          incrementalQuery: `SELECT 3 AS id, 'c' AS val`,
        });

        const run = await buildAndRun(graph, { fullRefresh: true });
        const { executionGraph, runResult } = run;

        expect(runResult.status, formatRunDebug(run)).equals(
          dataform.RunResult.ExecutionStatus.SUCCESSFUL,
        );
        assertCleanSql(executionGraph.actions[0].tasks[0].statement);
        expect(runResult.actions[0].tasks.length).equals(2);
        expect(runResult.actions[0].tasks[0].type).equals(DELETE_TABLE_TASK_TYPE);
        expect(await getInformationSchemaType(name)).equals("BASE TABLE");
      },
    );

    test("materialized view -> view", { timeout: TEST_TIMEOUT_MS }, async () => {
      const name = "mv_to_view";
      await createMaterializedView(name);
      const graph = singleTableGraph({
        target: targetOf(name),
        type: "view",
        enumType: dataform.TableType.VIEW,
        query: `SELECT id, val FROM ${sourceTableFqn}`,
      });

      const run = await buildAndRun(graph);
      const { executionGraph, runResult } = run;

      expect(runResult.status, formatRunDebug(run)).equals(
        dataform.RunResult.ExecutionStatus.SUCCESSFUL,
      );
      assertCleanSql(executionGraph.actions[0].tasks[0].statement);
      expect(runResult.actions[0].tasks.length).equals(2);
      expect(runResult.actions[0].tasks[0].type).equals(DELETE_TABLE_TASK_TYPE);
      expect(await getInformationSchemaType(name)).equals("VIEW");
    });

    test("view -> materialized view", { timeout: TEST_TIMEOUT_MS }, async () => {
      const name = "view_to_mv";
      await createView(name);
      const graph = singleTableGraph({
        target: targetOf(name),
        type: "view",
        enumType: dataform.TableType.VIEW,
        materialized: true,
        query: `SELECT id, COUNT(*) AS cnt FROM ${sourceTableFqn} GROUP BY id`,
      });

      const run = await buildAndRun(graph);
      const { executionGraph, runResult } = run;

      expect(runResult.status, formatRunDebug(run)).equals(
        dataform.RunResult.ExecutionStatus.SUCCESSFUL,
      );
      assertCleanSql(executionGraph.actions[0].tasks[0].statement);
      expect(runResult.actions[0].tasks.length).equals(2);
      expect(runResult.actions[0].tasks[0].type).equals(DELETE_TABLE_TASK_TYPE);
      expect(runResult.actions[0].tasks[0].message).include("Deleted existing view");
      expect(await getInformationSchemaType(name)).equals("MATERIALIZED VIEW");
    });

    test("table -> materialized view", { timeout: TEST_TIMEOUT_MS }, async () => {
      const name = "table_to_mv";
      await createTable(name);
      const graph = singleTableGraph({
        target: targetOf(name),
        type: "view",
        enumType: dataform.TableType.VIEW,
        materialized: true,
        query: `SELECT id, COUNT(*) AS cnt FROM ${sourceTableFqn} GROUP BY id`,
      });

      const run = await buildAndRun(graph);
      const { executionGraph, runResult } = run;

      expect(runResult.status, formatRunDebug(run)).equals(
        dataform.RunResult.ExecutionStatus.SUCCESSFUL,
      );
      assertCleanSql(executionGraph.actions[0].tasks[0].statement);
      expect(runResult.actions[0].tasks.length).equals(2);
      expect(runResult.actions[0].tasks[0].type).equals(DELETE_TABLE_TASK_TYPE);
      expect(await getInformationSchemaType(name)).equals("MATERIALIZED VIEW");
    });

    test(
      "table <-> view uses API cleanup with clean SQL",
      { timeout: TEST_TIMEOUT_MS },
      async () => {
        const name = "table_and_view";
        await createTable(name);

        const viewGraph = singleTableGraph({
          target: targetOf(name),
          type: "view",
          enumType: dataform.TableType.VIEW,
          query: `SELECT id, val FROM ${sourceTableFqn}`,
        });
        const toView = await buildAndRun(viewGraph);
        expect(toView.runResult.status, formatRunDebug(toView)).equals(
          dataform.RunResult.ExecutionStatus.SUCCESSFUL,
        );
        assertCleanSql(toView.executionGraph.actions[0].tasks[0].statement);
        expect(toView.runResult.actions[0].tasks.length).equals(2);
        expect(toView.runResult.actions[0].tasks[0].type).equals(DELETE_TABLE_TASK_TYPE);
        expect(await getInformationSchemaType(name)).equals("VIEW");

        const tableGraph = singleTableGraph({
          target: targetOf(name),
          type: "table",
          enumType: dataform.TableType.TABLE,
          query: `SELECT id, val FROM ${sourceTableFqn}`,
        });
        const toTable = await buildAndRun(tableGraph);
        expect(toTable.runResult.status, formatRunDebug(toTable)).equals(
          dataform.RunResult.ExecutionStatus.SUCCESSFUL,
        );
        assertCleanSql(toTable.executionGraph.actions[0].tasks[0].statement);
        expect(toTable.runResult.actions[0].tasks.length).equals(2);
        expect(toTable.runResult.actions[0].tasks[0].type).equals(DELETE_TABLE_TASK_TYPE);
        expect(await getInformationSchemaType(name)).equals("BASE TABLE");
      },
    );

    test(
      "snapshot -> table fails loudly (both normal and dry-run) without deleting snapshot",
      { timeout: TEST_TIMEOUT_MS },
      async () => {
        const name = "snapshot_to_table";
        await createSnapshot(name);
        const graph = singleTableGraph({
          target: targetOf(name),
          type: "table",
          enumType: dataform.TableType.TABLE,
          query: `SELECT id, val FROM ${sourceTableFqn}`,
        });

        for (const dryRun of [false, true]) {
          const run = await buildAndRun(graph, {}, { dryRun });
          const { runResult } = run;
          expect(runResult.status, formatRunDebug(run)).equals(
            dataform.RunResult.ExecutionStatus.FAILED,
          );
          expect(runResult.actions[0].tasks.length).equals(1);
          expect(runResult.actions[0].tasks[0].type).to.not.equal(DELETE_TABLE_TASK_TYPE);
          expect(runResult.actions[0].tasks[0].compiledSql).to.equal(undefined);
          expect(runResult.actions[0].tasks[0].errorMessage).to.include("table snapshot");
          expect(runResult.actions[0].tasks[0].errorMessage).to.include(
            "does not replace objects of this type",
          );
          expect(runResult.actions[0].tasks[0].errorMessage).to.include("Nothing was deleted.");
          expect(await getInformationSchemaType(name)).equals("SNAPSHOT");
        }
      },
    );

    test(
      "external table -> table fails loudly without deleting external table",
      { timeout: TEST_TIMEOUT_MS },
      async () => {
        const name = "external_to_table";
        await createExternalTable(name);
        const graph = singleTableGraph({
          target: targetOf(name),
          type: "table",
          enumType: dataform.TableType.TABLE,
          query: `SELECT id, val FROM ${sourceTableFqn}`,
        });

        const run = await buildAndRun(graph);
        const { runResult } = run;

        expect(runResult.status, formatRunDebug(run)).equals(
          dataform.RunResult.ExecutionStatus.FAILED,
        );
        expect(runResult.actions[0].tasks.length).equals(1);
        expect(runResult.actions[0].tasks[0].type).to.not.equal(DELETE_TABLE_TASK_TYPE);
        expect(runResult.actions[0].tasks[0].compiledSql).to.equal(undefined);
        expect(runResult.actions[0].tasks[0].errorMessage).to.include("external table");
        expect(runResult.actions[0].tasks[0].errorMessage).to.include(
          "does not replace objects of this type",
        );
        expect(runResult.actions[0].tasks[0].errorMessage).to.include("Nothing was deleted.");
        expect(await getInformationSchemaType(name)).equals("EXTERNAL");
      },
    );

    test(
      "dry-run on conflicting types deletes nothing and reports what would be deleted",
      { timeout: TEST_TIMEOUT_MS },
      async () => {
        const mvName = "dryrun_mv_to_table";
        const viewName = "dryrun_view_to_mv";
        const tblName = "dryrun_table_to_view";
        await Promise.all([
          createMaterializedView(mvName, dryRunSourceTableFqn),
          createView(viewName, dryRunSourceTableFqn),
          createTable(tblName),
        ]);

        const graph = dataform.CompiledGraph.create({
          projectConfig,
          tables: [
            {
              target: targetOf(mvName),
              type: "table",
              enumType: dataform.TableType.TABLE,
              query: `SELECT id, val FROM ${dryRunSourceTableFqn}`,
            },
            {
              target: targetOf(viewName),
              type: "view",
              enumType: dataform.TableType.VIEW,
              materialized: true,
              query: `SELECT id, COUNT(*) AS cnt FROM ${dryRunSourceTableFqn} GROUP BY id`,
            },
            {
              target: targetOf(tblName),
              type: "view",
              enumType: dataform.TableType.VIEW,
              query: `SELECT id, val FROM ${dryRunSourceTableFqn}`,
            },
          ],
        });

        const dryRun = await buildAndRun(graph, {}, { dryRun: true });
        const { executionGraph, runResult } = dryRun;
        const debug = formatRunDebug(dryRun);

        expect(runResult.status, debug).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
        for (const actionResult of runResult.actions) {
          expect(actionResult.tasks.length, debug).equals(2);
          expect(actionResult.tasks[0].type, debug).equals(DELETE_TABLE_TASK_TYPE);
          expect(actionResult.tasks[0].message, debug).include("Would delete existing");
          expect(actionResult.tasks[0].message, debug).include("dry run: nothing was deleted");
          const matchingAction = executionGraph.actions.find(
            (a) => a.target.name === actionResult.target.name,
          );
          expect(actionResult.tasks[1].status, debug).equals(
            dataform.TaskResult.ExecutionStatus.SUCCESSFUL,
          );
          expect(actionResult.tasks[1].compiledSql, debug).equals(
            matchingAction.tasks[0].statement,
          );
        }
        expect(await getInformationSchemaType(mvName), debug).equals("MATERIALIZED VIEW");
        expect(await getInformationSchemaType(viewName), debug).equals("VIEW");
        expect(await getInformationSchemaType(tblName), debug).equals("BASE TABLE");

        // Also verify dry-run still catches invalid SQL when a conflicting object exists.
        const brokenGraph = singleTableGraph({
          target: targetOf(mvName),
          type: "table",
          enumType: dataform.TableType.TABLE,
          query: `SELECT nonexistent_column FROM ${dryRunSourceTableFqn}`,
        });
        const brokenRun = await buildAndRun(brokenGraph, {}, { dryRun: true });
        const brokenDebug = formatRunDebug(brokenRun);
        expect(brokenRun.runResult.status, brokenDebug).equals(
          dataform.RunResult.ExecutionStatus.FAILED,
        );
        expect(brokenRun.runResult.actions[0].tasks[0].type, brokenDebug).equals(
          DELETE_TABLE_TASK_TYPE,
        );
        expect(brokenRun.runResult.actions[0].tasks[1].status, brokenDebug).equals(
          dataform.TaskResult.ExecutionStatus.FAILED,
        );
        expect(brokenRun.runResult.actions[0].tasks[1].errorMessage, brokenDebug).to.include(
          "nonexistent_column",
        );
        expect(await getInformationSchemaType(mvName), brokenDebug).equals("MATERIALIZED VIEW");
      },
    );

    test(
      "mid-run type change (operation creates view under MV target) succeeds in one run",
      { timeout: TEST_TIMEOUT_MS },
      async () => {
        const name = "midrun_op_to_mv";
        const opTarget = targetOf("midrun_setup_op");
        const mvTarget = targetOf(name);
        const graph = dataform.CompiledGraph.create({
          projectConfig,
          operations: [
            {
              target: opTarget,
              queries: [`CREATE VIEW ${fqnOf(name)} AS SELECT id, val FROM ${sourceTableFqn}`],
            },
          ],
          tables: [
            {
              target: mvTarget,
              type: "view",
              enumType: dataform.TableType.VIEW,
              materialized: true,
              dependencyTargets: [opTarget],
              query: `SELECT id, COUNT(*) AS cnt FROM ${sourceTableFqn} GROUP BY id`,
            },
          ],
        });

        const run = await buildAndRun(graph);
        const { runResult } = run;

        expect(runResult.status, formatRunDebug(run)).equals(
          dataform.RunResult.ExecutionStatus.SUCCESSFUL,
        );
        const mvResult = runResult.actions.find((a) => a.target.name === name);
        expect(mvResult.tasks.length).equals(2);
        expect(mvResult.tasks[0].type).equals(DELETE_TABLE_TASK_TYPE);
        expect(mvResult.tasks[0].message).include("Deleted existing view");
        expect(await getInformationSchemaType(name)).equals("MATERIALIZED VIEW");
      },
    );

    test(
      "mid-run type change under AoT incremental fails safely without deleting the object",
      { timeout: TEST_TIMEOUT_MS },
      async () => {
        const name = "midrun_stale_inc";
        await createTable(name);
        const opTarget = targetOf("midrun_replace_with_view");
        const incTarget = targetOf(name);
        const graph = dataform.CompiledGraph.create({
          projectConfig,
          operations: [
            {
              target: opTarget,
              queries: [
                `DROP TABLE ${fqnOf(name)}`,
                `CREATE VIEW ${fqnOf(name)} AS SELECT id, val FROM ${sourceTableFqn}`,
              ],
            },
          ],
          tables: [
            {
              target: incTarget,
              type: "incremental",
              enumType: dataform.TableType.INCREMENTAL,
              dependencyTargets: [opTarget],
              query: `SELECT id, val FROM ${sourceTableFqn}`,
              incrementalQuery: `SELECT 3 AS id, 'c' AS val`,
            },
          ],
        });

        const run = await buildAndRun(graph);
        const { runResult } = run;

        expect(runResult.status, formatRunDebug(run)).equals(
          dataform.RunResult.ExecutionStatus.FAILED,
        );
        const incResult = runResult.actions.find((a) => a.target.name === name);
        expect(incResult.status).equals(dataform.ActionResult.ExecutionStatus.FAILED);
        expect(incResult.tasks.length).equals(1);
        expect(incResult.tasks[0].errorMessage).to.include("out of date");
        expect(incResult.tasks[0].errorMessage).to.include("Nothing was deleted.");
        expect(await getInformationSchemaType(name)).equals("VIEW");
      },
    );
  },
);
