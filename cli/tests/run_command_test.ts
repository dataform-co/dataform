import { expect } from "chai";

import { targetIdentityKey } from "df/cli/api/utils/targets";
import {
  createExecutedGraphPrinter,
  getIncrementallyUpdatedTargets,
  warnAboutOverrideProtectedFullRefresh,
} from "df/cli/commands/run_command";
import { targetStringifier } from "df/core/targets";
import { dataform } from "df/protos/ts";
import { captureStreams, suite, test } from "df/testing";

suite("warnAboutOverrideProtectedFullRefresh", ({ beforeEach, afterEach }) => {
  const originalStderrWrite = process.stderr.write;
  let stderrOutput: string[];

  beforeEach("capture stderr", () => {
    stderrOutput = [];
    process.stderr.write = ((chunk: string | Uint8Array) => {
      stderrOutput.push(String(chunk));
      return true;
    }) as typeof process.stderr.write;
  });

  afterEach("restore stderr", () => {
    process.stderr.write = originalStderrWrite;
  });

  test("warns and lists existing protected incremental tables", () => {
    warnAboutOverrideProtectedFullRefresh(
      {
        actions: [
          {
            type: "table",
            tableType: "incremental",
            target: { database: "db", schema: "schema", name: "inc_unprotected" },
            tasks: [{ type: "statement", statement: "SELECT 1" }],
          },
          {
            type: "table",
            tableType: "table",
            target: { database: "db", schema: "schema", name: "regular_table" },
            tasks: [{ type: "statement", statement: "SELECT 1" }],
          },
          {
            type: "table",
            tableType: "incremental",
            target: { database: "db", schema: "schema", name: "inc_protected" },
            tasks: [{ type: "statement", statement: "SELECT 1" }],
          },
          {
            type: "table",
            tableType: "incremental",
            target: { database: "db", schema: "schema", name: "inc_disabled" },
            tasks: [],
          },
          {
            type: "table",
            tableType: "incremental",
            target: { database: "db", schema: "schema", name: "inc_jit" },
            tasks: [],
            jitCode: "return 1;",
          },
          {
            type: "table",
            tableType: "incremental",
            target: { database: "db", schema: "schema", name: "inc_new" },
            tasks: [{ type: "statement", statement: "SELECT 1" }],
          },
          {
            type: "table",
            tableType: "incremental",
            target: { database: "db", schema: "schema", name: "inc_was_view" },
            tasks: [{ type: "statement", statement: "SELECT 1" }],
          },
        ],
        warehouseState: {
          tables: [
            {
              target: { database: "db", schema: "schema", name: "inc_unprotected" },
              type: dataform.TableMetadata.Type.TABLE,
            },
            {
              target: { database: "db", schema: "schema", name: "regular_table" },
              type: dataform.TableMetadata.Type.TABLE,
            },
            {
              target: { database: "db", schema: "schema", name: "inc_protected" },
              type: dataform.TableMetadata.Type.TABLE,
            },
            {
              target: { database: "db", schema: "schema", name: "inc_disabled" },
              type: dataform.TableMetadata.Type.TABLE,
            },
            {
              target: { database: "db", schema: "schema", name: "inc_jit" },
              type: dataform.TableMetadata.Type.TABLE,
            },
            {
              target: { database: "db", schema: "schema", name: "inc_was_view" },
              type: dataform.TableMetadata.Type.VIEW,
            },
          ],
        },
      },
      [
        {
          target: { database: "db", schema: "schema", name: "inc_protected" },
          protected: true,
        },
        {
          target: { database: "db", schema: "schema", name: "inc_unprotected" },
          protected: false,
        },
        {
          target: { database: "db", schema: "schema", name: "regular_table" },
          protected: true,
        },
        {
          target: { database: "db", schema: "schema", name: "inc_disabled" },
          protected: true,
        },
        {
          target: { database: "db", schema: "schema", name: "inc_jit" },
          protected: true,
        },
        {
          target: { database: "db", schema: "schema", name: "inc_new" },
          protected: true,
        },
        {
          target: { database: "db", schema: "schema", name: "inc_was_view" },
          protected: true,
        },
      ],
    );

    expect(stderrOutput).to.have.length(1);
    const plainOutput = stderrOutput.join("").replace(/\x1b\[[0-9;]*m/g, "");
    expect(plainOutput).equals(
      [
        "Warning: --full-refresh and --override-protected are both set. " +
          "The following protected incremental tables will be dropped and recreated: ",
        "  db.schema.inc_protected",
        "  db.schema.inc_jit",
        "",
      ].join("\n"),
    );
  });

  test("does not warn when no protected incremental tables are present", () => {
    warnAboutOverrideProtectedFullRefresh(
      {
        actions: [
          {
            type: "table",
            tableType: "incremental",
            target: { database: "db", schema: "schema", name: "inc_unprotected" },
            tasks: [{ type: "statement", statement: "SELECT 1" }],
          },
        ],
        warehouseState: {
          tables: [
            {
              target: { database: "db", schema: "schema", name: "inc_unprotected" },
              type: dataform.TableMetadata.Type.TABLE,
            },
          ],
        },
      },
      [
        {
          target: { database: "db", schema: "schema", name: "inc_unprotected" },
          protected: false,
        },
      ],
    );

    expect(stderrOutput).deep.equals([]);
  });

  test("does not warn when no incremental tables are present", () => {
    warnAboutOverrideProtectedFullRefresh({
      actions: [
        {
          type: "table",
          tableType: "table",
          target: { database: "db", schema: "schema", name: "regular_table" },
          tasks: [{ type: "statement", statement: "SELECT 1" }],
        },
        {
          type: "table",
          tableType: "view",
          target: { database: "db", schema: "schema", name: "some_view" },
          tasks: [{ type: "statement", statement: "SELECT 1" }],
        },
        {
          type: "assertion",
          target: { database: "db", schema: "schema", name: "some_assertion" },
          tasks: [{ type: "statement", statement: "SELECT 1" }],
        },
      ],
      warehouseState: {
        tables: [
          {
            target: { database: "db", schema: "schema", name: "regular_table" },
            type: dataform.TableMetadata.Type.TABLE,
          },
        ],
      },
    });

    expect(stderrOutput).deep.equals([]);
  });

  test("does not warn when incremental tables do not exist in warehouse yet", () => {
    warnAboutOverrideProtectedFullRefresh(
      {
        actions: [
          {
            type: "table",
            tableType: "incremental",
            target: { database: "db", schema: "schema", name: "inc_new" },
            tasks: [{ type: "statement", statement: "SELECT 1" }],
          },
          {
            type: "table",
            tableType: "incremental",
            target: { database: "db", schema: "schema", name: "inc_was_view" },
            tasks: [{ type: "statement", statement: "SELECT 1" }],
          },
          {
            type: "table",
            tableType: "incremental",
            target: { database: "db", schema: "schema", name: "inc_was_mv" },
            tasks: [{ type: "statement", statement: "SELECT 1" }],
          },
          {
            type: "table",
            tableType: "incremental",
            target: { database: "db", schema: "schema", name: "inc_was_external" },
            tasks: [{ type: "statement", statement: "SELECT 1" }],
          },
          {
            type: "table",
            tableType: "incremental",
            target: { database: "db", schema: "schema", name: "inc_was_snapshot" },
            tasks: [{ type: "statement", statement: "SELECT 1" }],
          },
        ],
        warehouseState: {
          tables: [
            {
              target: { database: "db", schema: "schema", name: "inc_was_view" },
              type: dataform.TableMetadata.Type.VIEW,
            },
            {
              target: { database: "db", schema: "schema", name: "inc_was_mv" },
              type: dataform.TableMetadata.Type.MATERIALIZED_VIEW,
            },
            {
              target: { database: "db", schema: "schema", name: "inc_was_external" },
              type: dataform.TableMetadata.Type.EXTERNAL,
            },
            {
              target: { database: "db", schema: "schema", name: "inc_was_snapshot" },
              type: dataform.TableMetadata.Type.SNAPSHOT,
            },
          ],
        },
      },
      [
        {
          target: { database: "db", schema: "schema", name: "inc_new" },
          protected: true,
        },
        {
          target: { database: "db", schema: "schema", name: "inc_was_view" },
          protected: true,
        },
        {
          target: { database: "db", schema: "schema", name: "inc_was_mv" },
          protected: true,
        },
        {
          target: { database: "db", schema: "schema", name: "inc_was_external" },
          protected: true,
        },
        {
          target: { database: "db", schema: "schema", name: "inc_was_snapshot" },
          protected: true,
        },
      ],
    );

    expect(stderrOutput).deep.equals([]);
  });

  test("does not warn when only disabled incremental tables are present", () => {
    warnAboutOverrideProtectedFullRefresh(
      {
        actions: [
          {
            type: "table",
            tableType: "incremental",
            target: { database: "db", schema: "schema", name: "inc_disabled" },
            tasks: [],
          },
        ],
        warehouseState: {
          tables: [
            {
              target: { database: "db", schema: "schema", name: "inc_disabled" },
              type: dataform.TableMetadata.Type.TABLE,
            },
          ],
        },
      },
      [
        {
          target: { database: "db", schema: "schema", name: "inc_disabled" },
          protected: true,
        },
      ],
    );

    expect(stderrOutput).deep.equals([]);
  });

  test("matches protected Lakehouse action against warehouseState target without targetType", () => {
    const lakehouseTarget: dataform.ITarget = {
      database: "db",
      schema: "cat.ns",
      name: "lh_protected",
      targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
    };
    warnAboutOverrideProtectedFullRefresh(
      {
        actions: [
          {
            type: "table",
            tableType: "incremental",
            target: lakehouseTarget,
            tasks: [{ type: "statement", statement: "SELECT 1" }],
          },
        ],
        warehouseState: {
          tables: [
            {
              target: { database: "db", schema: "cat.ns", name: "lh_protected" },
              type: dataform.TableMetadata.Type.TABLE,
            },
          ],
        },
      },
      [{ target: lakehouseTarget, protected: true }],
    );

    expect(stderrOutput.join("")).to.include("db.cat.ns.lh_protected");
  });
});

suite("createExecutedGraphPrinter", () => {
  test("prints colliding readable targets with their own action types across separate ticks", () => {
    const viewTarget: dataform.ITarget = { database: "proj", schema: "b", name: "c" };
    const assertionTarget: dataform.ITarget = { schema: "proj", name: "b.c" };

    const viewAction: dataform.IExecutionAction = {
      type: "table",
      tableType: "view",
      target: viewTarget,
      tasks: [{ type: "statement", statement: "SELECT 1" }],
    };
    const assertionAction: dataform.IExecutionAction = {
      type: "assertion",
      target: assertionTarget,
      tasks: [{ type: "assertion", statement: "SELECT 2" }],
    };

    const actionsByTarget = new Map<string, dataform.IExecutionAction>([
      [targetStringifier.stringify(viewTarget), viewAction],
      [targetStringifier.stringify(assertionTarget), assertionAction],
    ]);
    const printExecutedGraph = createExecutedGraphPrinter(actionsByTarget, true);

    const viewCompleted: dataform.IActionResult = {
      target: viewTarget,
      status: dataform.ActionResult.ExecutionStatus.SUCCESSFUL,
      tasks: [{ status: dataform.TaskResult.ExecutionStatus.SUCCESSFUL }],
    };
    const assertionRunning: dataform.IActionResult = {
      target: assertionTarget,
      status: dataform.ActionResult.ExecutionStatus.RUNNING,
      tasks: [],
    };
    const assertionCompleted: dataform.IActionResult = {
      target: assertionTarget,
      status: dataform.ActionResult.ExecutionStatus.SUCCESSFUL,
      tasks: [{ status: dataform.TaskResult.ExecutionStatus.SUCCESSFUL }],
    };

    const tick1 = captureStreams(() => {
      printExecutedGraph({ actions: [viewCompleted, assertionRunning] });
    });
    expect(tick1.stdout.trim()).to.equal("Table dry run success:  b.c [view]");

    const tick2 = captureStreams(() => {
      printExecutedGraph({ actions: [viewCompleted, assertionCompleted] });
    });
    expect(tick2.stdout.trim()).to.equal("Assertion dry run success:  proj.b.c");
  });

  test("prints updated for existing incremental tables (including Lakehouse) and created otherwise", () => {
    const existingIncTarget: dataform.ITarget = { database: "proj", schema: "ds", name: "inc_old" };
    const newIncTarget: dataform.ITarget = { database: "proj", schema: "ds", name: "inc_new" };
    const lakehouseIncTarget: dataform.ITarget = {
      database: "proj",
      schema: "cat.ns",
      name: "lh_inc",
      targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
    };

    const actions: dataform.IExecutionAction[] = [
      {
        type: "table",
        tableType: "incremental",
        target: existingIncTarget,
        tasks: [{ type: "statement", statement: "SELECT 1" }],
      },
      {
        type: "table",
        tableType: "incremental",
        target: newIncTarget,
        tasks: [{ type: "statement", statement: "SELECT 1" }],
      },
      {
        type: "table",
        tableType: "incremental",
        target: lakehouseIncTarget,
        tasks: [{ type: "statement", statement: "SELECT 1" }],
      },
    ];

    const executionGraph: dataform.IExecutionGraph = {
      actions,
      warehouseState: {
        tables: [
          {
            target: existingIncTarget,
            type: dataform.TableMetadata.Type.TABLE,
          },
          {
            // Warehouse targets built by the adapter omit targetType.
            target: { database: "proj", schema: "cat.ns", name: "lh_inc" },
            type: dataform.TableMetadata.Type.TABLE,
          },
        ],
      },
    };

    const actionsByTarget = new Map<string, dataform.IExecutionAction>(
      actions.map((action) => [targetStringifier.stringify(action.target!), action]),
    );
    const updatedTargets = getIncrementallyUpdatedTargets(executionGraph);
    const printExecutedGraph = createExecutedGraphPrinter(actionsByTarget, false, updatedTargets);

    const output = captureStreams(() => {
      printExecutedGraph({
        actions: [
          {
            target: existingIncTarget,
            status: dataform.ActionResult.ExecutionStatus.SUCCESSFUL,
            tasks: [{ status: dataform.TaskResult.ExecutionStatus.SUCCESSFUL }],
          },
          {
            target: newIncTarget,
            status: dataform.ActionResult.ExecutionStatus.SUCCESSFUL,
            tasks: [{ status: dataform.TaskResult.ExecutionStatus.SUCCESSFUL }],
          },
          {
            target: lakehouseIncTarget,
            status: dataform.ActionResult.ExecutionStatus.SUCCESSFUL,
            tasks: [{ status: dataform.TaskResult.ExecutionStatus.SUCCESSFUL }],
          },
        ],
      });
    });

    expect(output.stdout).to.equal(
      [
        "Table updated:  ds.inc_old [incremental]",
        "Table created:  ds.inc_new [incremental]",
        "Table updated:  cat.ns.lh_inc [incremental]",
        "",
      ].join("\n"),
    );
  });
});

suite("getIncrementallyUpdatedTargets", () => {
  const existingIncTarget: dataform.ITarget = { database: "db", schema: "s", name: "inc_existing" };
  const protectedIncTarget: dataform.ITarget = {
    database: "db",
    schema: "s",
    name: "inc_protected",
  };
  const disabledIncTarget: dataform.ITarget = { database: "db", schema: "s", name: "inc_disabled" };
  const newIncTarget: dataform.ITarget = { database: "db", schema: "s", name: "inc_new" };
  const viewToIncTarget: dataform.ITarget = { database: "db", schema: "s", name: "inc_was_view" };
  const regularTableTarget: dataform.ITarget = { database: "db", schema: "s", name: "regular" };
  const lakehouseTarget: dataform.ITarget = {
    database: "db",
    schema: "cat.ns",
    name: "lh_inc",
    targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
  };

  const baseActions: dataform.IExecutionAction[] = [
    {
      type: "table",
      tableType: "incremental",
      target: existingIncTarget,
      tasks: [{ type: "statement", statement: "SELECT 1" }],
    },
    {
      type: "table",
      tableType: "incremental",
      target: protectedIncTarget,
      tasks: [{ type: "statement", statement: "SELECT 1" }],
    },
    {
      type: "table",
      tableType: "incremental",
      target: disabledIncTarget,
      tasks: [],
    },
    {
      type: "table",
      tableType: "incremental",
      target: newIncTarget,
      tasks: [{ type: "statement", statement: "SELECT 1" }],
    },
    {
      type: "table",
      tableType: "incremental",
      target: viewToIncTarget,
      tasks: [{ type: "statement", statement: "SELECT 1" }],
    },
    {
      type: "table",
      tableType: "table",
      target: regularTableTarget,
      tasks: [{ type: "statement", statement: "SELECT 1" }],
    },
    {
      type: "table",
      tableType: "incremental",
      target: lakehouseTarget,
      tasks: [{ type: "statement", statement: "SELECT 1" }],
    },
  ];

  const baseWarehouseState: dataform.IWarehouseState = {
    tables: [
      { target: existingIncTarget, type: dataform.TableMetadata.Type.TABLE },
      { target: protectedIncTarget, type: dataform.TableMetadata.Type.TABLE },
      { target: disabledIncTarget, type: dataform.TableMetadata.Type.TABLE },
      { target: viewToIncTarget, type: dataform.TableMetadata.Type.VIEW },
      { target: regularTableTarget, type: dataform.TableMetadata.Type.TABLE },
      {
        target: { database: "db", schema: "cat.ns", name: "lh_inc" },
        type: dataform.TableMetadata.Type.TABLE,
      },
    ],
  };

  const compiledTables: dataform.ITable[] = [
    { target: existingIncTarget, protected: false },
    { target: protectedIncTarget, protected: true },
    { target: disabledIncTarget, protected: false },
    { target: lakehouseTarget, protected: true },
  ];

  test("includes existing non-view incremental tables (including disabled and Lakehouse) on normal run", () => {
    const updated = getIncrementallyUpdatedTargets(
      { actions: baseActions, warehouseState: baseWarehouseState },
      compiledTables,
    );

    expect(Array.from(updated).sort()).deep.equals(
      [
        targetIdentityKey(existingIncTarget),
        targetIdentityKey(protectedIncTarget),
        targetIdentityKey(disabledIncTarget),
        targetIdentityKey(lakehouseTarget),
      ].sort(),
    );
  });

  test("only includes existing protected incremental tables on --full-refresh without --override-protected", () => {
    const updated = getIncrementallyUpdatedTargets(
      {
        actions: baseActions,
        warehouseState: baseWarehouseState,
        runConfig: { fullRefresh: true, overrideProtected: false },
      },
      compiledTables,
    );

    expect(Array.from(updated).sort()).deep.equals(
      [targetIdentityKey(protectedIncTarget), targetIdentityKey(lakehouseTarget)].sort(),
    );
  });

  test("returns empty set on --full-refresh with --override-protected", () => {
    const updated = getIncrementallyUpdatedTargets(
      {
        actions: baseActions,
        warehouseState: baseWarehouseState,
        runConfig: { fullRefresh: true, overrideProtected: true },
      },
      compiledTables,
    );

    expect(Array.from(updated)).deep.equals([]);
  });
});
