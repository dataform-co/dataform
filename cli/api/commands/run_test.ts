import { expect } from "chai";
import Long from "long";
import { anyString, anything, capture, instance, mock, verify, when } from "ts-mockito";

import { build } from "df/cli/api/commands/build";
import { Runner } from "df/cli/api/commands/run";
import { BigQueryDbAdapter } from "df/cli/api/dbadapters/bigquery";
import { wrapWithCreateSchemaIfNotExists } from "df/cli/api/utils/query_transforms";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";

suite("Runner with 4-part Lakehouse targets", () => {
  const projectConfig: dataform.IProjectConfig = {
    warehouse: "bigquery",
    defaultDatabase: "my-gcp-project",
    defaultSchema: "default_dataset",
  };

  test("skips schemas() lookup and CREATE SCHEMA wrapper when all actions are 4-part Lakehouse targets", async () => {
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    const executedStatements: string[] = [];
    when(mockedDbAdapter.execute(anyString(), anything())).thenCall(async (statement: string) => {
      executedStatements.push(statement);
      return { rows: [], metadata: {} };
    });

    const lakehouseStatement =
      "create or replace table `my-gcp-project.ecommerce_catalog.sales_dw.customer_orders` as select 1 as id";
    const opStatement =
      "insert into `my-gcp-project.ecommerce_catalog.sales_dw.audit_log` values (1)";
    const graph = dataform.ExecutionGraph.create({
      projectConfig,
      runConfig: {},
      warehouseState: {},
      actions: [
        {
          type: "table",
          tableType: "table",
          target: {
            database: "my-gcp-project",
            schema: "ecommerce_catalog.sales_dw",
            name: "customer_orders",
            targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
          },
          tasks: [{ type: "statement", statement: lakehouseStatement }],
          dependencyTargets: [],
        },
        {
          type: "operation",
          hasOutput: true,
          target: {
            database: "my-gcp-project",
            schema: "ecommerce_catalog.sales_dw",
            name: "audit_log",
            targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
          },
          tasks: [{ type: "statement", statement: opStatement }],
          dependencyTargets: [],
        },
      ],
    });

    const realRunResult = await new Runner(instance(mockedDbAdapter), graph).execute().result();
    expect(realRunResult.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    expect(executedStatements).to.have.members([lakehouseStatement, opStatement]);
    executedStatements.length = 0;

    const dryRunResult = await new Runner(instance(mockedDbAdapter), graph, {
      bigquery: { dryRun: true },
    })
      .execute()
      .result();
    expect(dryRunResult.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);

    verify(mockedDbAdapter.schemas(anything())).never();
    expect(executedStatements).to.have.members([lakehouseStatement, opStatement]);
  });

  test("wraps missing 3-part dataset with CREATE SCHEMA while leaving 4-part Lakehouse target unwrapped", async () => {
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    const executedStatements: string[] = [];
    when(mockedDbAdapter.schemas("my-gcp-project")).thenResolve([]);
    when(mockedDbAdapter.execute(anyString(), anything())).thenCall(async (statement: string) => {
      executedStatements.push(statement);
      return { rows: [], metadata: {} };
    });

    const standardStatement =
      "create or replace table `my-gcp-project.new_dataset.std_table` as select 1";
    const lakehouseStatement =
      "create or replace table `my-gcp-project.my_cat.my_ns.lh_table` as select 1";
    const graph = dataform.ExecutionGraph.create({
      projectConfig,
      runConfig: {},
      warehouseState: {},
      actions: [
        {
          type: "table",
          tableType: "table",
          target: { database: "my-gcp-project", schema: "new_dataset", name: "std_table" },
          tasks: [{ type: "statement", statement: standardStatement }],
          dependencyTargets: [],
        },
        {
          type: "table",
          tableType: "table",
          target: {
            database: "my-gcp-project",
            schema: "my_cat.my_ns",
            name: "lh_table",
            targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
          },
          tasks: [{ type: "statement", statement: lakehouseStatement }],
          dependencyTargets: [],
        },
      ],
    });

    const result = await new Runner(instance(mockedDbAdapter), graph).execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    verify(mockedDbAdapter.schemas("my-gcp-project")).once();
    expect(executedStatements).to.have.members([
      wrapWithCreateSchemaIfNotExists("my-gcp-project", "new_dataset", standardStatement),
      lakehouseStatement,
    ]);
  });

  test("build() fetches 4-part target warehouse state via dbadapter.table() and builds incremental DML", async () => {
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    const lakehouseTarget: dataform.ITarget = {
      database: "my-gcp-project",
      schema: "ecommerce_catalog.sales_dw",
      name: "customer_orders",
      targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
    };
    when(mockedDbAdapter.table(anything())).thenResolve(
      dataform.TableMetadata.create({
        type: dataform.TableMetadata.Type.TABLE,
        // Warehouse state targets built from BigQuery metadata may omit targetType.
        target: {
          database: "my-gcp-project",
          schema: "ecommerce_catalog.sales_dw",
          name: "customer_orders",
        },
        fields: [{ name: "order_id", primitive: dataform.Field.Primitive.INTEGER }],
        lastUpdatedMillis: Long.ZERO,
      }),
    );

    const compiledGraph = dataform.CompiledGraph.create({
      projectConfig,
      dataformCoreVersion: "3.1.5",
      tables: [
        {
          type: "incremental",
          enumType: dataform.TableType.INCREMENTAL,
          target: lakehouseTarget,
          query: "SELECT 1 AS order_id",
          incrementalQuery: "SELECT 2 AS order_id",
          uniqueKey: ["order_id"],
        },
      ],
    });

    const executionGraph = await build(
      compiledGraph,
      { fullRefresh: false },
      instance(mockedDbAdapter),
    );

    expect(executionGraph.actions.length).equals(1);
    expect(executionGraph.actions[0].tasks[0].statement).to.include(
      "merge `my-gcp-project.ecommerce_catalog.sales_dw.customer_orders` DATAFORM_DEST",
    );
  });

  test("delegates setMetadata() with execution options on 4-part Lakehouse tables with descriptions", async () => {
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    when(mockedDbAdapter.execute(anyString(), anything())).thenResolve({ rows: [], metadata: {} });
    when(mockedDbAdapter.setMetadata(anything(), anything())).thenResolve();

    const graph = dataform.ExecutionGraph.create({
      projectConfig: {
        ...projectConfig,
        defaultLocation: "us-central1",
        defaultReservation: "projects/my-gcp-project/locations/us-central1/reservations/default",
      },
      runConfig: {},
      warehouseState: {},
      actions: [
        {
          type: "table",
          tableType: "table",
          target: {
            database: "my-gcp-project",
            schema: "ecommerce_catalog.sales_dw",
            name: "customer_orders",
            targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
          },
          actionDescriptor: {
            description: "Lakehouse orders table",
            columns: [{ path: ["order_id"], description: "Order ID" }],
            jobLabels: { team: "analytics" },
          },
          tasks: [
            {
              type: "statement",
              statement:
                "create or replace table `my-gcp-project.ecommerce_catalog.sales_dw.customer_orders` as select 1 as order_id",
            },
          ],
          dependencyTargets: [],
        },
      ],
    });

    const result = await new Runner(instance(mockedDbAdapter), graph, {
      bigquery: {
        jobPrefix: "df-prefix",
        labels: { env: "prod" },
        actionRetryLimit: 2,
      },
    })
      .execute()
      .result();
    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    verify(mockedDbAdapter.setMetadata(anything(), anything())).once();
    const [, capturedOptions] = capture(mockedDbAdapter.setMetadata).last();
    expect(capturedOptions).deep.equals({
      bigquery: {
        dryRun: undefined,
        jobPrefix: "df-prefix",
        labels: { team: "analytics", env: "prod" },
        actionRetryLimit: 2,
        location: "us-central1",
        reservation: "projects/my-gcp-project/locations/us-central1/reservations/default",
      },
    });
  });

  test("creates missing defaultDataset (with suffixes) for incremental Lakehouse action with onSchemaChange", async () => {
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    const executedStatements: string[] = [];
    const executedLocations: Array<string | undefined> = [];
    when(mockedDbAdapter.schemas("default-proj_dev")).thenResolve([]);
    when(mockedDbAdapter.execute(anyString(), anything())).thenCall(
      async (statement: string, options?: { bigquery?: { location?: string } }) => {
        executedStatements.push(statement);
        executedLocations.push(options?.bigquery?.location);
        return { rows: [], metadata: {} };
      },
    );

    const incStatement =
      "BEGIN\nSELECT 1;\nEND;\nmerge `catalog-proj.my_cat.my_ns.lh_inc` DATAFORM_DEST using (select 1) DATAFORM_SOURCE on false";
    const graph = dataform.ExecutionGraph.create({
      projectConfig: {
        warehouse: "bigquery",
        defaultDatabase: "default-proj",
        databaseSuffix: "dev",
        defaultSchema: "default_dataset",
        schemaSuffix: "staging",
        defaultLocation: "us-central1",
      },
      runConfig: {},
      warehouseState: {},
      actions: [
        {
          type: "table",
          tableType: "incremental",
          onSchemaChange: dataform.OnSchemaChange.EXTEND,
          target: {
            database: "catalog-proj",
            schema: "my_cat.my_ns",
            name: "lh_inc",
            targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
          },
          tasks: [{ type: "statement", statement: incStatement }],
          dependencyTargets: [],
        },
      ],
    });

    const result = await new Runner(instance(mockedDbAdapter), graph).execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    verify(mockedDbAdapter.schemas("default-proj_dev")).once();
    expect(executedStatements).deep.equals([
      wrapWithCreateSchemaIfNotExists("default-proj_dev", "default_dataset_staging", incStatement),
    ]);
    expect(executedLocations).deep.equals(["us-central1"]);
  });

  test("does not emit CREATE SCHEMA for incremental Lakehouse action with onSchemaChange when defaultDataset already exists", async () => {
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    const executedStatements: string[] = [];
    when(mockedDbAdapter.schemas("my-gcp-project")).thenResolve(["default_dataset"]);
    when(mockedDbAdapter.execute(anyString(), anything())).thenCall(async (statement: string) => {
      executedStatements.push(statement);
      return { rows: [], metadata: {} };
    });

    const incStatement =
      "BEGIN\nSELECT 1;\nEND;\nmerge `my-gcp-project.my_cat.my_ns.lh_inc` DATAFORM_DEST using (select 1) DATAFORM_SOURCE on false";
    const graph = dataform.ExecutionGraph.create({
      projectConfig,
      runConfig: {},
      warehouseState: {},
      actions: [
        {
          type: "table",
          tableType: "incremental",
          onSchemaChange: dataform.OnSchemaChange.EXTEND,
          target: {
            database: "my-gcp-project",
            schema: "my_cat.my_ns",
            name: "lh_inc",
            targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
          },
          tasks: [{ type: "statement", statement: incStatement }],
          dependencyTargets: [],
        },
      ],
    });

    const result = await new Runner(instance(mockedDbAdapter), graph).execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    verify(mockedDbAdapter.schemas("my-gcp-project")).once();
    expect(executedStatements).deep.equals([incStatement]);
  });

  test("skips defaultDataset lookup and creation for incremental Lakehouse action when onSchemaChange is unset or IGNORE", async () => {
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    const lakehouseTarget: dataform.ITarget = {
      database: "my-gcp-project",
      schema: "ecommerce_catalog.sales_dw",
      name: "customer_orders",
      targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
    };
    const extendTarget: dataform.ITarget = {
      database: "my-gcp-project",
      schema: "ecommerce_catalog.sales_dw",
      name: "customer_orders_extend",
      targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
    };
    when(mockedDbAdapter.table(anything())).thenResolve(null);
    const executedStatements: string[] = [];
    when(mockedDbAdapter.execute(anyString(), anything())).thenCall(async (statement: string) => {
      executedStatements.push(statement);
      return { rows: [], metadata: {} };
    });

    const compiledGraph = dataform.CompiledGraph.create({
      projectConfig,
      dataformCoreVersion: "3.1.5",
      tables: [
        {
          type: "incremental",
          enumType: dataform.TableType.INCREMENTAL,
          target: lakehouseTarget,
          query: "SELECT 1 AS order_id",
          incrementalQuery: "SELECT 2 AS order_id",
        },
        {
          type: "incremental",
          enumType: dataform.TableType.INCREMENTAL,
          onSchemaChange: dataform.OnSchemaChange.IGNORE,
          target: {
            database: "my-gcp-project",
            schema: "ecommerce_catalog.sales_dw",
            name: "customer_orders_ignore",
            targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
          },
          query: "SELECT 1 AS order_id",
          incrementalQuery: "SELECT 2 AS order_id",
        },
      ],
    });

    const executionGraph = await build(
      compiledGraph,
      { fullRefresh: false },
      instance(mockedDbAdapter),
    );
    expect(
      executionGraph.actions.map((a) => a.onSchemaChange ?? dataform.OnSchemaChange.IGNORE),
    ).deep.equals([dataform.OnSchemaChange.IGNORE, dataform.OnSchemaChange.IGNORE]);

    const result = await new Runner(instance(mockedDbAdapter), executionGraph).execute().result();
    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    verify(mockedDbAdapter.schemas(anything())).never();
    expect(executedStatements).to.have.lengthOf(2);
    for (const stmt of executedStatements) {
      expect(stmt.toLowerCase()).to.not.include("create schema");
    }

    // Verify build() forwards non-IGNORE onSchemaChange onto ExecutionAction.
    const extendGraph = await build(
      dataform.CompiledGraph.create({
        projectConfig,
        dataformCoreVersion: "3.1.5",
        tables: [
          {
            type: "incremental",
            enumType: dataform.TableType.INCREMENTAL,
            onSchemaChange: dataform.OnSchemaChange.EXTEND,
            target: extendTarget,
            query: "SELECT 1 AS order_id",
            incrementalQuery: "SELECT 2 AS order_id",
          },
        ],
      }),
      { fullRefresh: false },
      instance(mockedDbAdapter),
    );
    expect(extendGraph.actions[0].onSchemaChange).equals(dataform.OnSchemaChange.EXTEND);
  });

  test("treats standard action in a dotted dataset without TARGET_TYPE_LAKEHOUSE as a regular dataset", async () => {
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    const executedStatements: string[] = [];
    when(mockedDbAdapter.schemas("my-gcp-project")).thenResolve([]);
    when(mockedDbAdapter.execute(anyString(), anything())).thenCall(async (statement: string) => {
      executedStatements.push(statement);
      return { rows: [], metadata: {} };
    });

    const dottedStatement =
      "create or replace table `my-gcp-project..dotted_dataset.std_table` as select 1";
    const graph = dataform.ExecutionGraph.create({
      projectConfig: {
        warehouse: "bigquery",
        defaultDatabase: "my-gcp-project",
        defaultSchema: ".dotted_dataset",
      },
      runConfig: {},
      warehouseState: {},
      actions: [
        {
          type: "table",
          tableType: "table",
          target: { database: "my-gcp-project", schema: ".dotted_dataset", name: "std_table" },
          tasks: [{ type: "statement", statement: dottedStatement }],
          dependencyTargets: [],
        },
      ],
    });

    const result = await new Runner(instance(mockedDbAdapter), graph).execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    verify(mockedDbAdapter.schemas("my-gcp-project")).once();
    expect(executedStatements).deep.equals([
      wrapWithCreateSchemaIfNotExists("my-gcp-project", ".dotted_dataset", dottedStatement),
    ]);
  });

  test("Runner builds JiT Lakehouse incremental DML from live table() metadata even without targetType", async () => {
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    const executedStatements: string[] = [];
    when(mockedDbAdapter.execute(anyString(), anything())).thenCall(async (statement: string) => {
      executedStatements.push(statement);
      return { rows: [], metadata: {} };
    });
    const existingTableMetadata = dataform.TableMetadata.create({
      // Warehouse targets built from BigQuery metadata omit targetType.
      target: {
        database: "my-gcp-project",
        schema: "ecommerce_catalog.sales_dw",
        name: "jit_orders",
      },
      type: dataform.TableMetadata.Type.TABLE,
      fields: [{ name: "order_id", primitive: dataform.Field.Primitive.INTEGER }],
    });
    when(mockedDbAdapter.table(anything())).thenResolve(existingTableMetadata);

    const graph = dataform.ExecutionGraph.create({
      projectConfig,
      runConfig: { fullRefresh: false },
      warehouseState: {
        tables: [existingTableMetadata],
      },
      actions: [
        {
          type: "table",
          tableType: "incremental",
          target: {
            database: "my-gcp-project",
            schema: "ecommerce_catalog.sales_dw",
            name: "jit_orders",
            targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
          },
          jitCode: "/* compiled by mock jitCompiler */",
          tasks: [],
          dependencyTargets: [],
        },
      ],
    });

    const result = await new Runner(instance(mockedDbAdapter), graph, {
      jitCompiler: async () =>
        dataform.JitCompilationResponse.create({
          incrementalTable: {
            regular: { query: "SELECT 1 AS order_id" },
            incremental: { query: "SELECT 2 AS order_id" },
          },
        }),
    })
      .execute()
      .result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    verify(mockedDbAdapter.schemas(anything())).never();
    verify(mockedDbAdapter.table(anything())).once();
    expect(executedStatements).to.have.lengthOf(1);
    expect(executedStatements[0]).to.include(
      "insert into `my-gcp-project.ecommerce_catalog.sales_dw.jit_orders`",
    );
  });

  test("Runner matches AoT Lakehouse incremental action against warehouseState target without targetType", async () => {
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    when(mockedDbAdapter.table(anything())).thenResolve(
      dataform.TableMetadata.create({
        target: {
          database: "my-gcp-project",
          schema: "ecommerce_catalog.sales_dw",
          name: "aot_orders",
        },
        type: dataform.TableMetadata.Type.VIEW,
      }),
    );

    const graph = dataform.ExecutionGraph.create({
      projectConfig,
      runConfig: { fullRefresh: false },
      warehouseState: {
        tables: [
          {
            // Warehouse targets built from BigQuery metadata omit targetType.
            target: {
              database: "my-gcp-project",
              schema: "ecommerce_catalog.sales_dw",
              name: "aot_orders",
            },
            type: dataform.TableMetadata.Type.TABLE,
            fields: [{ name: "order_id", primitive: dataform.Field.Primitive.INTEGER }],
          },
        ],
      },
      actions: [
        {
          type: "table",
          tableType: "incremental",
          target: {
            database: "my-gcp-project",
            schema: "ecommerce_catalog.sales_dw",
            name: "aot_orders",
            targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
          },
          tasks: [
            {
              type: "statement",
              statement:
                "insert into `my-gcp-project.ecommerce_catalog.sales_dw.aot_orders` (order_id) select 2 as order_id",
            },
          ],
          dependencyTargets: [],
        },
      ],
    });

    const result = await new Runner(instance(mockedDbAdapter), graph).execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.FAILED);
    verify(mockedDbAdapter.deleteTable(anything(), anything())).never();
    verify(mockedDbAdapter.execute(anyString(), anything())).never();
    expect(result.actions[0].tasks[0].errorMessage).to.include("out of date");
    expect(result.actions[0].tasks[0].errorMessage).to.include("Nothing was deleted.");
  });
});

suite("Runner with unselected actions between selected ones", () => {
  const target = (name: string): dataform.ITarget => ({ schema: "schema", name });
  const action = (name: string, ...dependencies: string[]) => ({
    target: target(name),
    dependencyTargets: dependencies.map(target),
    queries: [name],
  });

  const runAAndC = async (executeA: () => Promise<void>) => {
    const events: string[] = [];
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    when(mockedDbAdapter.schemas(anything())).thenResolve(["schema"]);
    when(mockedDbAdapter.execute(anyString(), anything())).thenCall(async (statement: string) => {
      events.push(`start ${statement}`);
      await (statement === "a" ? executeA() : undefined);
      events.push(`end ${statement}`);
      return { rows: [], metadata: {} };
    });
    const dbadapter = instance(mockedDbAdapter);
    const compiledGraph = dataform.CompiledGraph.create({
      projectConfig: { warehouse: "bigquery" },
      operations: [action("a"), action("b", "a"), action("c", "b")],
    });
    const graph = await build(compiledGraph, { actions: ["a", "c"] }, dbadapter);
    const result = await new Runner(dbadapter, graph).execute().result();
    return { events, statuses: result.actions.map(({ status }) => status) };
  };

  test("runs an action after the selected action it transitively depends on", async () => {
    const { events } = await runAAndC(() => new Promise((resolve) => setTimeout(resolve, 10)));
    expect(events).deep.equals(["start a", "end a", "start c", "end c"]);
  });

  test("skips an action when the selected action it transitively depends on fails", async () => {
    const { events, statuses } = await runAAndC(() => Promise.reject(new Error("failed")));
    expect(events).deep.equals(["start a"]);
    const { FAILED, SKIPPED } = dataform.ActionResult.ExecutionStatus;
    expect(statuses).deep.equals([FAILED, SKIPPED]);
  });

  test("build() sets the closest selected actions as indirect dependencies", async () => {
    const compiledGraph = dataform.CompiledGraph.create({
      projectConfig: { warehouse: "bigquery" },
      operations: [
        action("root"),
        action("a", "root"),
        action("left", "a"),
        action("right", "a", "notebook"),
        action("c", "left", "right"),
      ],
      notebooks: [action("notebook", "preparation")],
      dataPreparations: [action("preparation", "d")],
      assertions: [{ target: target("d"), query: "d" }],
    });
    const runConfig = { actions: ["root", "a", "c", "d"] };
    const { actions } = await build(compiledGraph, runConfig, instance(mock(BigQueryDbAdapter)));

    const [, a, c] = actions;
    expect(a.indirectDependencyTargets).deep.equals([]);
    expect(c.dependencyTargets).deep.equals([target("left"), target("right")]);
    expect(c.indirectDependencyTargets).to.have.deep.members([target("a"), target("d")]);
  });
});
