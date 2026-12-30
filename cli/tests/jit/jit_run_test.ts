import { expect } from "chai";
import { EventEmitter } from "events";
import * as path from "path";
import { anything, capture, instance, mock, verify, when } from "ts-mockito";

import { build, Builder } from "df/cli/api/commands/build";
import { JitCompiler } from "df/cli/api/commands/jit/compiler";
import { handleDbRequest as handleRpc } from "df/cli/api/commands/jit/rpc";
import { Runner } from "df/cli/api/commands/run";
import { IDbAdapter, IDbClient } from "df/cli/api/dbadapters";
import { unknownToValue } from "df/common/protos";
import { compile as compileFile } from "df/core/compilers";
import { jitCompile } from "df/core/jit_compiler";
import { Session } from "df/core/session";
import { dataform } from "df/protos/ts";
import { suite, test, writeCorePackage } from "df/testing";
import { TmpDirFixture } from "df/testing/fixtures";

// Runs JiT compilation in the test process and forwards its RPCs to the mock adapter.
const inProcessJitCompiler: JitCompiler = async ({ request, dbadapter }) =>
  jitCompile(request, (method, internalReq, callback) =>
    (dbadapter as any).rpcImpl(method, internalReq, callback),
  );

suite("run", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);
  test("JiT compilation is performed for Table actions", async () => {
    const { mockAdapter, adapterInstance } = createMocks();

    const executionGraph = createGraph([
      {
        target: { database: "db", schema: "sch", name: "jit_table" },
        type: "table",
        tableType: "table",
        jitCode: "async (jctx) => { return 'SELECT 1'; }",
        tasks: [],
      },
    ]);

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: inProcessJitCompiler,
    });
    const result = await runner.execute().result();

    // Verify overall run status
    if (result.status !== dataform.RunResult.ExecutionStatus.SUCCESSFUL) {
      process.stderr.write(
        "Run failed with actions: " + JSON.stringify(result.actions, null, 2) + "\n",
      );
    }
    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);

    // Verify action result
    const actionResult = result.actions[0];
    expect(actionResult.target.name).equals("jit_table");
    expect(actionResult.status).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);

    // Verify task results
    expect(actionResult.tasks.length).equals(1);
    expect(actionResult.tasks[0].status).equals(dataform.TaskResult.ExecutionStatus.SUCCESSFUL);

    // Verify that the Runner executed the query statement returned by JiT compilation
    verify(mockAdapter.execute(anything(), anything())).atLeast(1);
  });

  test("JiT compilation is performed for Operation actions", async () => {
    const { mockAdapter, adapterInstance } = createMocks();

    const executionGraph = createGraph([
      {
        target: { database: "db", schema: "sch", name: "jit_op" },
        type: "operation",
        jitCode: "async (jctx) => { return ['SELECT 1', 'SELECT 2']; }",
        tasks: [],
      },
    ]);

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: inProcessJitCompiler,
    });
    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);

    const actionResult = result.actions[0];
    expect(actionResult.status).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);
    expect(actionResult.tasks.length).equals(1);
    expect(actionResult.tasks[0].status).equals(dataform.TaskResult.ExecutionStatus.SUCCESSFUL);

    verify(mockAdapter.execute("SELECT 1;\nSELECT 2", anything())).once();
  });

  test("JiT compilation is performed for Assertion actions", async () => {
    const { mockAdapter, adapterInstance } = createMocks();

    const executionGraph = createGraph([
      {
        target: { database: "db", schema: "sch", name: "jit_assertion" },
        type: "assertion",
        jitCode: "async (jctx) => { return 'SELECT * FROM t WHERE bad'; }",
        tasks: [],
      },
    ]);

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: inProcessJitCompiler,
    });
    const result = await runner.execute().result();

    if (result.status !== dataform.RunResult.ExecutionStatus.SUCCESSFUL) {
      process.stderr.write(
        "Run failed with actions: " + JSON.stringify(result.actions, null, 2) + "\n",
      );
    }
    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);

    const actionResult = result.actions[0];
    expect(actionResult.target.name).equals("jit_assertion");
    expect(actionResult.status).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);

    // createAssertionTasks emits 2 tasks: create-or-replace view + row-count check.
    expect(actionResult.tasks.length).equals(2);
    expect(actionResult.tasks[0].status).equals(dataform.TaskResult.ExecutionStatus.SUCCESSFUL);
    expect(actionResult.tasks[1].status).equals(dataform.TaskResult.ExecutionStatus.SUCCESSFUL);

    verify(mockAdapter.execute(anything(), anything())).atLeast(1);
  });

  test("Mixed run with JiT and AoT actions", async () => {
    const { mockAdapter, adapterInstance } = createMocks();

    const executionGraph = createGraph([
      {
        target: { database: "db", schema: "sch", name: "aot_table" },
        type: "table",
        tableType: "table",
        tasks: [dataform.ExecutionTask.create({ statement: "SELECT 'aot'", type: "statement" })],
      },
      {
        target: { database: "db", schema: "sch", name: "jit_table" },
        type: "table",
        tableType: "table",
        jitCode: "async (jctx) => { return 'SELECT \"jit\"'; }",
        tasks: [],
        dependencyTargets: [{ database: "db", schema: "sch", name: "aot_table" }],
      },
    ]);

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: inProcessJitCompiler,
    });
    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    expect(result.actions.length).equals(2);

    const aotResult = result.actions.find(
      (a: dataform.IActionResult) => a.target.name === "aot_table",
    );
    const jitResult = result.actions.find(
      (a: dataform.IActionResult) => a.target.name === "jit_table",
    );

    expect(aotResult.status).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);
    expect(aotResult.tasks.length).equals(1);
    expect(aotResult.tasks[0].status).equals(dataform.TaskResult.ExecutionStatus.SUCCESSFUL);

    expect(jitResult.status).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);
    expect(jitResult.tasks.length).equals(1);
    expect(jitResult.tasks[0].status).equals(dataform.TaskResult.ExecutionStatus.SUCCESSFUL);

    // Verify that both actions resulted in database execution calls
    verify(mockAdapter.execute(anything(), anything())).atLeast(2);
    const [firstStatement] = capture(mockAdapter.execute).first();
    const [secondStatement] = capture(mockAdapter.execute).second();
    const allStatements = [firstStatement, secondStatement];
    expect(allStatements.some((s: string) => s.includes("SELECT 'aot'"))).to.equal(true);
    expect(allStatements.some((s: string) => s.includes('SELECT "jit"'))).to.equal(true);
  });

  test("Handles JiT compilation syntax error", async () => {
    const { adapterInstance } = createMocks();

    const executionGraph = createGraph([
      {
        target: { database: "db", schema: "sch", name: "bad_jit" },
        type: "table",
        tableType: "table",
        jitCode: "async (jctx) => { return syntax error; }",
        tasks: [],
      },
    ]);

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: inProcessJitCompiler,
    });
    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.FAILED);

    const actionResult = result.actions[0];
    expect(actionResult.status).equals(dataform.ActionResult.ExecutionStatus.FAILED);
    expect(actionResult.tasks.length).equals(1);
    expect(actionResult.tasks[0].status).equals(dataform.TaskResult.ExecutionStatus.FAILED);
    expect(actionResult.tasks[0].errorMessage).to.contain("JiT compilation error");
  });

  test("Handles database error during JiT compilation (RPC failure)", async () => {
    const { adapterInstance } = createMocks();

    const executionGraph = createGraph([
      {
        target: { database: "db", schema: "sch", name: "jit_db_error" },
        type: "table",
        tableType: "table",
        // This code calls jctx.adapter.execute() which triggers our mockClient.execute
        jitCode:
          "async (jctx) => { await jctx.adapter.execute({statement: 'SELECT fail'}); return 'SELECT 2'; }",
        tasks: [],
      },
    ]);

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: inProcessJitCompiler,
    });

    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.FAILED);

    const actionResult = result.actions[0];
    expect(actionResult.status).equals(dataform.ActionResult.ExecutionStatus.FAILED);
    expect(actionResult.tasks.length).equals(1);
    expect(actionResult.tasks[0].status).equals(dataform.TaskResult.ExecutionStatus.FAILED);
    expect(actionResult.tasks[0].errorMessage).to.contain("RPC DB Fail");
  });

  test("Handles JiT incremental table compilation", async () => {
    const target = { database: "db", schema: "sch", name: "incremental_jit" };
    const executionGraph = createGraph([
      {
        target,
        type: "table",
        tableType: "incremental",
        jitCode: `async (jctx) => {
          return jctx.incremental() ? "SELECT 'inc' as t" : "SELECT 'full' as t";
        }`,
        tasks: [],
      },
    ]);

    let runner: Runner;

    // 1. First run - empty warehouse, should use 'full' path
    const { mockAdapter: mockAdapterFull, adapterInstance: adapterInstanceFull } = createMocks();
    runner = new Runner(adapterInstanceFull, executionGraph, {
      jitCompiler: inProcessJitCompiler,
    });
    const fullResult = await runner.execute().result();
    expect(fullResult.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);

    verify(mockAdapterFull.execute(anything(), anything())).atLeast(1);
    const [executedSqlFull] = capture(mockAdapterFull.execute).last();
    expect(executedSqlFull).to.contain("create or replace table `db.sch.incremental_jit` as");
    expect(executedSqlFull).to.contain("SELECT 'full' as t");

    // 2. Mock that the table now exists in the warehouse
    const existingTableMetadata = {
      target,
      type: dataform.TableMetadata.Type.TABLE,
      fields: [{ name: "t" }],
    };
    executionGraph.warehouseState.tables.push(existingTableMetadata);

    // 3. Second run - table exists, should use 'incremental' path
    const { mockAdapter: mockAdapterIncremental, adapterInstance: adapterInstanceIncremental } =
      createMocks();
    when(mockAdapterIncremental.table(anything())).thenResolve(existingTableMetadata as any);
    runner = new Runner(adapterInstanceIncremental, executionGraph, {
      jitCompiler: inProcessJitCompiler,
    });
    const incrementalResult = await runner.execute().result();
    expect(incrementalResult.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);

    verify(mockAdapterIncremental.execute(anything(), anything())).atLeast(1);
    const [executedSqlIncremental] = capture(mockAdapterIncremental.execute).last();
    expect(executedSqlIncremental).to.contain("SELECT 'inc' as t");
  });

  test("Handles JiT incremental table compilation - incremental mode", async () => {
    const { mockAdapter, adapterInstance } = createMocks();

    const target = { database: "db", schema: "sch", name: "incremental_jit" };
    const executionGraph = createGraph([
      {
        target,
        type: "table",
        tableType: "incremental",
        jitCode: `async (jctx) => {
          return jctx.incremental() ? "SELECT 'inc' as t" : "SELECT 'full' as t";
        }`,
        tasks: [],
      },
    ]);
    // Mock that the table already exists in the warehouse as a TABLE with a 't' field
    const existingTableMetadata = {
      target,
      type: dataform.TableMetadata.Type.TABLE,
      fields: [{ name: "t" }],
    };
    executionGraph.warehouseState.tables.push(existingTableMetadata);
    when(mockAdapter.table(anything())).thenResolve(existingTableMetadata as any);

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: inProcessJitCompiler,
    });
    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);

    // Verify it used the 'incremental' query path
    verify(mockAdapter.execute(anything(), anything())).atLeast(1);
    const [executedSql] = capture(mockAdapter.execute).last();
    // For BigQuery, it should be an 'insert into' because no uniqueKey was specified.
    // We check for substrings without trailing spaces to avoid exact whitespace mismatches.
    expect(executedSql).to.equal(
      "insert into `db.sch.incremental_jit`\n" +
        "(`t`)\n" +
        "select `t`\n" +
        "from (SELECT 'inc' as t\n" +
        ") as insertions",
    );
  });

  test("JiT materialized view preserves materialized flag and checks fresh table() once", async () => {
    const { mockAdapter, adapterInstance } = createMocks();
    const target = { database: "db", schema: "sch", name: "mv_jit" };
    when(mockAdapter.table(anything())).thenResolve(
      dataform.TableMetadata.create({
        target,
        type: dataform.TableMetadata.Type.MATERIALIZED_VIEW,
      }),
    );

    const executionGraph = createGraph([
      {
        target,
        type: "table",
        tableType: "view",
        materialized: true,
        jitCode: `async () => "SELECT 1 AS id"`,
        tasks: [],
      },
    ]);

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: inProcessJitCompiler,
    });
    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    verify(mockAdapter.table(anything())).once();
    verify(mockAdapter.deleteTable(anything(), anything())).never();
    const [executedSql] = capture(mockAdapter.execute).last();
    expect(executedSql).to.equal(
      "create or replace materialized view `db.sch.mv_jit` as SELECT 1 AS id",
    );
  });

  test("JiT metadata lookup failure uses the AoT wording instead of JiT compilation error", async () => {
    const { mockAdapter, adapterInstance } = createMocks();
    const target = { database: "db", schema: "sch", name: "jit_meta_err" };
    when(mockAdapter.table(anything())).thenReject(new Error("Access Denied: bigquery.tables.get"));

    const executionGraph = createGraph([
      {
        target,
        type: "table",
        tableType: "table",
        jitCode: `async () => "SELECT 1 AS id"`,
        tasks: [],
      },
    ]);

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: inProcessJitCompiler,
    });
    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.FAILED);
    expect(result.actions[0].status).equals(dataform.ActionResult.ExecutionStatus.FAILED);
    const errorMessage = result.actions[0].tasks[0].errorMessage;
    expect(errorMessage).to.include(
      "Could not check the existing object before running the action:",
    );
    expect(errorMessage).to.include("Access Denied");
    expect(errorMessage).to.not.include("JiT compilation error");
    verify(mockAdapter.execute(anything(), anything())).never();
  });

  test("JiT skips table() lookup when cancelled while JiT compilation is running", async () => {
    const { mockAdapter, adapterInstance } = createMocks();
    const target = { database: "db", schema: "sch", name: "jit_cancel" };
    const executionGraph = createGraph([
      {
        target,
        type: "table",
        tableType: "table",
        jitCode: `async () => "SELECT 1 AS id"`,
        tasks: [],
      },
    ]);

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: async () => {
        runner.cancel();
        return dataform.JitCompilationResponse.create({ table: { query: "SELECT 1 AS id" } });
      },
    });
    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.CANCELLED);
    expect(result.actions[0].status).equals(dataform.ActionResult.ExecutionStatus.CANCELLED);
    verify(mockAdapter.table(anything())).never();
    verify(mockAdapter.execute(anything(), anything())).never();
  });

  test("JiT preserves JiT compilation error prefix when task construction throws", async () => {
    const { mockAdapter, adapterInstance } = createMocks();
    const target: dataform.ITarget = {
      database: "db",
      schema: "catalog.ns",
      name: "jit_lh_missing_fields",
      targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
    };
    when(mockAdapter.table(anything())).thenResolve(
      dataform.TableMetadata.create({
        target,
        type: dataform.TableMetadata.Type.TABLE,
      }),
    );

    const executionGraph = createGraph([
      {
        target,
        type: "table",
        tableType: "incremental",
        jitCode: "/* compiled by mock jitCompiler */",
        tasks: [],
      },
    ]);

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: async () =>
        dataform.JitCompilationResponse.create({
          incrementalTable: {
            regular: { query: "SELECT 1 AS id" },
            incremental: { query: "SELECT 2 AS id" },
          },
        }),
    });
    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.FAILED);
    expect(result.actions[0].status).equals(dataform.ActionResult.ExecutionStatus.FAILED);
    expect(result.actions[0].tasks[0].errorMessage).to.include("JiT compilation error:");
    expect(result.actions[0].tasks[0].errorMessage).to.include("missing schema fields");
    verify(mockAdapter.execute(anything(), anything())).never();
  });

  test("JiT compilation with RPC calls (ListTables, GetTable, DeleteTable)", async () => {
    const { mockAdapter, adapterInstance } = createMocks();

    const target = { database: "db", schema: "sch", name: "existing_table" };
    when(mockAdapter.tables(anything(), anything())).thenResolve([{ target }]);
    when(mockAdapter.table(anything())).thenResolve({
      target,
      type: dataform.TableMetadata.Type.TABLE,
    } as any);

    const executionGraph = createGraph([
      {
        target: { database: "db", schema: "sch", name: "jit_rpc_test" },
        type: "table",
        tableType: "table",
        jitCode: `async (jctx) => {
          const list = await jctx.adapter.listTables({ database: "db", schema: "sch" });
          const table = await jctx.adapter.getTable({ target: list.tables[0].target });
          await jctx.adapter.deleteTable({ target: table.target });
          return "SELECT '" + table.target.name + "' as deleted_table";
        }`,
        tasks: [],
      },
    ]);

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: inProcessJitCompiler,
    });
    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    const actionResult = result.actions[0];
    expect(actionResult.status).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);

    verify(mockAdapter.deleteTable(anything(), anything())).once();
    const [deletedTarget] = capture(mockAdapter.deleteTable).last();
    expect(deletedTarget.name).equals("existing_table");

    verify(mockAdapter.execute(anything(), anything())).once();
    const [executedSql] = capture(mockAdapter.execute).last();
    expect(executedSql).to.contain("SELECT 'existing_table' as deleted_table");
  });

  test("Global timeout cancels in-flight JiT worker", async () => {
    const { adapterInstance } = createMocks();

    const executionGraph = createGraph([
      {
        target: { database: "db", schema: "sch", name: "hang_jit" },
        type: "table",
        tableType: "table",
        jitCode: "async (jctx) => { /* hangs forever in mock */ }",
        tasks: [],
      },
    ]);
    executionGraph.runConfig.timeoutMillis = 200;

    let cancelCallbackInvoked = false;
    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: ({ onCancel }) =>
        new Promise((resolve, reject) => {
          onCancel(() => {
            cancelCallbackInvoked = true;
            reject(new Error("Run cancelled while worker was in flight."));
          });
        }),
    });

    const result = await runner.execute().result();

    expect(cancelCallbackInvoked).equals(true);
    expect(result.status).equals(dataform.RunResult.ExecutionStatus.TIMED_OUT);

    const actionResult = result.actions[0];
    expect(actionResult.status).equals(dataform.ActionResult.ExecutionStatus.FAILED);
    expect(actionResult.tasks.length).equals(1);
    expect(actionResult.tasks[0].status).equals(dataform.TaskResult.ExecutionStatus.FAILED);
    expect(actionResult.tasks[0].errorMessage).to.match(
      /JiT compilation error.*Run cancelled while worker was in flight/,
    );
  });

  test("Global timeout surfaces reason on skipped pending actions", async () => {
    const { adapterInstance } = createMocks();

    const executionGraph = createGraph([
      {
        target: { database: "db", schema: "sch", name: "hang_jit" },
        type: "table",
        tableType: "table",
        jitCode: "async (jctx) => { /* hangs forever in mock */ }",
        tasks: [],
      },
      {
        target: { database: "db", schema: "sch", name: "downstream" },
        type: "table",
        tableType: "table",
        jitCode: "async (jctx) => { return 'SELECT 1'; }",
        tasks: [],
        dependencyTargets: [{ database: "db", schema: "sch", name: "hang_jit" }],
      },
    ]);
    executionGraph.runConfig.timeoutMillis = 200;

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: ({ onCancel }) =>
        new Promise((resolve, reject) => {
          onCancel(() => reject(new Error("Run cancelled while worker was in flight.")));
        }),
    });

    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.TIMED_OUT);

    const downstream = result.actions.find((a) => a.target.name === "downstream");
    expect(downstream).to.not.equal(undefined);
    expect(downstream.status).equals(dataform.ActionResult.ExecutionStatus.SKIPPED);
    expect(downstream.tasks.length).to.be.greaterThan(0);
    expect(downstream.tasks[0].errorMessage).to.match(/Run timed out after 0\.2 seconds/);
  });

  test("JiT compilation cleans up CANCEL_EVENT listeners after each action", async () => {
    const { adapterInstance } = createMocks();

    const executionGraph = createGraph([
      {
        target: { database: "db", schema: "sch", name: "jit_a" },
        type: "table",
        tableType: "table",
        jitCode: "async (jctx) => { return 'SELECT 1'; }",
        tasks: [],
      },
      {
        target: { database: "db", schema: "sch", name: "jit_b" },
        type: "table",
        tableType: "table",
        jitCode: "async (jctx) => { return 'SELECT 2'; }",
        tasks: [],
      },
      {
        target: { database: "db", schema: "sch", name: "jit_c" },
        type: "table",
        tableType: "table",
        jitCode: "async (jctx) => { return 'SELECT 3'; }",
        tasks: [],
      },
      {
        target: { database: "db", schema: "sch", name: "jit_d" },
        type: "table",
        tableType: "table",
        jitCode: "async (jctx) => { return 'SELECT 4'; }",
        tasks: [],
      },
    ]);

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: async (options) => {
        // Mirror the real compile worker: register a cancel handler on every
        // invocation so we can observe whether Runner unregisters it once the
        // compile completes.
        options.onCancel(() => undefined);
        return await inProcessJitCompiler(options);
      },
    });
    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);

    // Each JiT compile registers a cancel listener; those listeners must be
    // removed once the compile finishes. Otherwise a run with many actions
    // leaks listeners and eventually triggers MaxListenersExceededWarning.
    const emitter = (runner as any).eEmitter as EventEmitter;
    expect(emitter.listenerCount("jobCancel")).equals(0);
  });
  test("Runner passes the compilation environment to the JiT compiler", async () => {
    const { adapterInstance } = createMocks();
    const executionGraph = createGraph([
      {
        target: { database: "db", schema: "sch", name: "jit_table" },
        type: "table",
        tableType: "table",
        jitCode: "async (jctx) => { return 'SELECT 1'; }",
        tasks: [],
      },
    ]);
    const calls: Array<{ projectDir: string; expectedCoreVersion?: string }> = [];

    const runner = new Runner(adapterInstance, executionGraph, {
      projectDir: "/tmp/dataform-isolated-env",
      expectedCoreVersion: "3.0.71",
      jitCompiler: async ({ projectDir, expectedCoreVersion }) => {
        calls.push({ projectDir, expectedCoreVersion });
        return { table: { query: "SELECT 1" } };
      },
    });
    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    expect(calls).deep.equals([
      { projectDir: "/tmp/dataform-isolated-env", expectedCoreVersion: "3.0.71" },
    ]);
  });
  test("Default JiT worker rejects a core version that differs from compilation", async () => {
    const { adapterInstance } = createMocks();
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeCorePackage(
      projectDir,
      `module.exports = { version: "3.0.70", jitCompiler: () => ({ compile: async () => [] }) };`,
    );

    const executionGraph = createGraph([
      {
        target: { database: "db", schema: "sch", name: "jit_table" },
        type: "table",
        tableType: "table",
        jitCode: "async () => 'SELECT 1'",
        tasks: [],
      },
    ]);

    const runner = new Runner(adapterInstance, executionGraph, {
      projectDir,
      expectedCoreVersion: "3.0.71",
    });
    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.FAILED);
    expect(result.actions[0].tasks[0].errorMessage).to.include(
      `JiT compilation would use @dataform/core 3.0.70 from ` +
        `'${path.join(projectDir, "node_modules", "@dataform", "core", "bundle.js")}', but the project ` +
        `was compiled with @dataform/core 3.0.71.`,
    );
  });

  test("End-to-end Runner execution of SQLX JiT actions (table, view, incremental, operations, assertion)", async () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    const session = new Session(
      projectDir,
      dataform.ProjectConfig.create({
        defaultDatabase: "db",
        defaultSchema: "sch",
        warehouse: "bigquery",
        vars: { prod: "true" },
      }),
    );
    session.jitContextData.fields["env_suffix"] = unknownToValue("prod");
    const constants = { TAGS: ["jit_tag"] };
    const sqlxFiles: Array<[string, string]> = [
      [
        "definitions/sqlx_table.sqlx",
        `config {
  type: dataform.projectConfig.vars.prod ? "table" : "view",
  compilation_mode: "jit",
  tags: constants.TAGS,
  filename: "definitions/sqlx_table.sqlx"
}
js {
  const res = await adapter.execute({ statement: "SELECT 'col_a' AS c" });
}
SELECT 1 AS id, '\${data.env_suffix}' AS env`,
      ],
      [
        "definitions/sqlx_view.sqlx",
        `config { type: "view", compilation_mode: "jit", dependencies: ["sqlx_table"], filename: "definitions/sqlx_view.sqlx" }
SELECT * FROM \${ref("sqlx_table")}`,
      ],
      [
        "definitions/sqlx_inc.sqlx",
        `config { type: "incremental", compilation_mode: "jit", filename: "definitions/sqlx_inc.sqlx" }
SELECT 1 AS id \${when(incremental(), "WHERE id > 0")}`,
      ],
      [
        "definitions/sqlx_ops.sqlx",
        `config { type: "operations", compilation_mode: "jit", filename: "definitions/sqlx_ops.sqlx" }
SELECT 10;
---
SELECT 20`,
      ],
      [
        "definitions/sqlx_assert.sqlx",
        `config { type: "assertion", compilation_mode: "jit", dependencies: ["sqlx_table"], filename: "definitions/sqlx_assert.sqlx" }
SELECT * FROM \${ref("sqlx_table")} WHERE id IS NULL`,
      ],
    ];
    for (const [filePath, content] of sqlxFiles) {
      // eslint-disable-next-line no-new-func
      new Function("dataform", "constants", compileFile(content, filePath))(session, constants);
    }

    const compiledGraph = session.compile();
    expect(compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    const compiledSqlxTable = compiledGraph.tables.find((t) => t.target.name === "sqlx_table");
    expect(compiledSqlxTable.tags).deep.equals(["jit_tag"]);

    const builder = new Builder(compiledGraph, {}, { tables: [] });
    const executionGraph = builder.build();

    const { mockAdapter, adapterInstance } = createMocks();
    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: inProcessJitCompiler,
    });
    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    expect(result.actions.length).equals(5);
    for (const actionResult of result.actions) {
      expect(actionResult.status).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);
      expect(actionResult.tasks.length).to.be.greaterThan(0);
    }
    verify(mockAdapter.execute(anything(), anything())).atLeast(5);
  });

  test("JiT action resolves pruned upstream, declaration, and own aliases under tablePrefix and schemaSuffix", async () => {
    const session = new Session(
      "",
      dataform.ProjectConfig.create({
        defaultDatabase: "db",
        defaultSchema: "sch",
        tablePrefix: "dev",
        schemaSuffix: "sfx",
        warehouse: "bigquery",
      }),
    );
    session.declare({ dataset: "ext", name: "raw_decl", alias: "raw" });
    session.publish("upstream_tbl", { type: "table", alias: "up" }).query("SELECT 1 AS id");
    session.publish("unrelated_tbl", { type: "table", alias: "other" }).query("SELECT 2 AS id");
    session
      .publish("jit_tbl", { type: "table", alias: "jt", dependencies: ["raw", "up"] })
      .jitCode(
        "async (jctx) => `SELECT '${jctx.ref(\"raw\")}' AS r, '${jctx.resolve(\"up\")}' AS u, '${jctx.ref(\"jt\")}' AS s`",
      );

    const compiledGraph = session.compile();
    expect(compiledGraph.graphErrors.compilationErrors).deep.equals([]);

    const { mockAdapter, adapterInstance } = createMocks();
    when(mockAdapter.table(anything())).thenResolve(undefined);
    when(mockAdapter.schemas(anything())).thenResolve(["sch_sfx"]);
    const executedStatements: string[] = [];
    when(mockAdapter.execute(anything(), anything())).thenCall((statement: string) => {
      executedStatements.push(statement);
      return Promise.resolve({ rows: [], metadata: {} });
    });

    const executionGraph = await build(
      compiledGraph,
      { actions: ["dev_jit_tbl"], includeDependencies: false },
      adapterInstance,
    );
    expect(executionGraph.actions.map((a) => a.target.name)).deep.equals(["dev_jit_tbl"]);
    expect(executionGraph.targetAliases.map((a) => a.alias).sort()).deep.equals([
      "jt",
      "raw",
      "up",
    ]);

    const capturedRequests: dataform.IJitCompilationRequest[] = [];
    const ipcRoundTripJitCompiler: JitCompiler = async (options) => {
      capturedRequests.push(options.request);
      // Mirror child.send JSON IPC + jit_worker fromObject/encode + VM decode.
      const encoded = dataform.JitCompilationRequest.encode(
        dataform.JitCompilationRequest.fromObject(JSON.parse(JSON.stringify(options.request))),
      ).finish();
      return inProcessJitCompiler({
        ...options,
        request: dataform.JitCompilationRequest.decode(encoded),
      });
    };

    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: ipcRoundTripJitCompiler,
    });
    const result = await runner.execute().result();

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    expect(capturedRequests.length).equals(1);
    expect(capturedRequests[0].targetAliases.map((a) => a.alias).sort()).deep.equals([
      "jt",
      "raw",
      "up",
    ]);
    const sql = executedStatements.join("\n");
    expect(sql).to.include("`db.ext.raw_decl`");
    expect(sql).to.include("`db.sch_sfx.dev_upstream_tbl`");
    expect(sql).to.include("`db.sch_sfx.dev_jit_tbl`");
  });

  test("JiT runner omits undeclared action aliases and rejects qualified aliases", async () => {
    const session = new Session(
      "",
      dataform.ProjectConfig.create({
        defaultDatabase: "db",
        defaultSchema: "sch",
        warehouse: "bigquery",
      }),
    );
    session.publish("declared_tbl", { type: "table", alias: "dec" }).query("SELECT 1 AS id");
    session.publish("undeclared_tbl", { type: "table", alias: "undec" }).query("SELECT 2 AS id");
    session
      .publish("jit_undeclared", { type: "table", dependencies: ["dec"] })
      .jitCode('async (jctx) => `SELECT * FROM ${jctx.ref("undec")}`');
    session
      .publish("jit_qualified", { type: "table", dependencies: ["dec"] })
      .jitCode('async (jctx) => `SELECT * FROM ${jctx.ref("sch", "dec")}`');

    const compiledGraph = session.compile();
    expect(compiledGraph.graphErrors.compilationErrors).deep.equals([]);

    const executionGraph = new Builder(compiledGraph, {}, { tables: [] }).build();
    expect(executionGraph.targetAliases.map((a) => a.alias).sort()).deep.equals(["dec", "undec"]);

    const aliasesByAction = new Map<string, string[]>();
    const capturingJitCompiler: JitCompiler = async (options) => {
      aliasesByAction.set(
        options.request.target.name,
        (options.request.targetAliases || []).map((a) => a.alias).sort(),
      );
      return inProcessJitCompiler(options);
    };

    const { adapterInstance } = createMocks();
    const runner = new Runner(adapterInstance, executionGraph, {
      jitCompiler: capturingJitCompiler,
    });
    const result = await runner.execute().result();

    expect(aliasesByAction.get("jit_undeclared")).deep.equals(["dec"]);
    expect(aliasesByAction.get("jit_qualified")).deep.equals(["dec"]);

    const undeclaredResult = result.actions.find((a) => a.target.name === "jit_undeclared");
    expect(undeclaredResult.status).equals(dataform.ActionResult.ExecutionStatus.FAILED);
    expect(undeclaredResult.tasks[0].errorMessage).to.include("Undeclared dependency referenced");

    const qualifiedResult = result.actions.find((a) => a.target.name === "jit_qualified");
    expect(qualifiedResult.status).equals(dataform.ActionResult.ExecutionStatus.FAILED);
    expect(qualifiedResult.tasks[0].errorMessage).to.include(
      'Action alias "dec" cannot be qualified',
    );
  });
});

function createMocks() {
  const mockAdapter = mock<IDbAdapter>();
  const mockClient = mock<IDbClient>();

  // The target datasets exist, so tasks aren't wrapped in a script creating them.
  when(mockAdapter.schemas(anything())).thenResolve(["sch"]);
  when(mockAdapter.execute(anything(), anything())).thenCall((statement: string) => {
    if (statement.includes("fail") || statement.includes("nonexistent")) {
      throw new Error("RPC DB Fail");
    }
    return Promise.resolve({
      rows: [],
      metadata: {},
    });
  });
  when(mockClient.executeRaw(anything(), anything())).thenCall((statement: string) => {
    if (statement.includes("fail") || statement.includes("nonexistent")) {
      throw new Error("RPC DB Fail");
    }
    return Promise.resolve({
      rows: [],
      metadata: {},
    });
  });
  when(mockClient.execute(anything(), anything())).thenCall((statement: string) => {
    if (statement.includes("fail") || statement.includes("nonexistent")) {
      throw new Error("RPC DB Fail");
    }
    return Promise.resolve({
      rows: [],
      metadata: {},
    });
  });

  const adapterInstance = instance(mockAdapter);
  (adapterInstance as any).rpcImpl = (method: string, req: Uint8Array, callback: any) => {
    handleRpc(instance(mockAdapter), instance(mockClient), method, req)
      .then((res: Uint8Array) => callback(null, res))
      .catch((err: Error) => callback(err, null));
  };

  return { mockAdapter, mockClient, adapterInstance };
}

function createGraph(actions: any[]): dataform.ExecutionGraph {
  return dataform.ExecutionGraph.create({
    projectConfig: { warehouse: "bigquery" },
    runConfig: { fullRefresh: false, timeoutMillis: 30000 },
    warehouseState: { tables: [] },
    actions: actions.map((a) => ({
      dependencyTargets: [],
      ...a,
    })),
  });
}
