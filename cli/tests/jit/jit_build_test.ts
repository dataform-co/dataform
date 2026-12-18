import { expect } from "chai";
import { anything, instance, mock, when } from "ts-mockito";

import { build, Builder } from "df/cli/api/commands/build";
import { IDbAdapter } from "df/cli/api/dbadapters";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";

suite("build", () => {
  test("jit_code is preserved in ExecutionAction", () => {
    const compiledGraph = dataform.CompiledGraph.create({
      projectConfig: { warehouse: "bigquery" },
      tables: [
        {
          target: { database: "db", schema: "schema", name: "table" },
          jitCode: "console.log('jit table')",
          enumType: dataform.TableType.TABLE,
        },
      ],
      operations: [
        {
          target: { database: "db", schema: "schema", name: "operation" },
          jitCode: "console.log('jit operation')",
          queries: [],
          hasOutput: true,
        },
      ],
    });

    const builder = new Builder(compiledGraph, {}, { tables: [] });
    const executionGraph = builder.build();

    const tableAction = executionGraph.actions.find(
      (a: dataform.IExecutionAction) => a.target.name === "table",
    );
    expect(tableAction.jitCode).equals("console.log('jit table')");

    const operationAction = executionGraph.actions.find(
      (a: dataform.IExecutionAction) => a.target.name === "operation",
    );
    expect(operationAction.jitCode).equals("console.log('jit operation')");
    expect(operationAction.hasOutput).equals(true);
  });

  test("build preserves targetAliases for declarations and pruned upstream dependencies only", async () => {
    const upstreamTarget: dataform.ITarget = {
      database: "db",
      schema: "cat.ns",
      name: "upstream",
      targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
    };
    const declTarget: dataform.ITarget = { database: "db", schema: "ext", name: "raw_source" };
    const unrelatedTarget: dataform.ITarget = { database: "db", schema: "sch", name: "unrelated" };
    const jitTarget: dataform.ITarget = { database: "db", schema: "sch", name: "jit_table" };

    const compiledGraph = dataform.CompiledGraph.create({
      projectConfig: { warehouse: "bigquery" },
      tables: [
        {
          target: upstreamTarget,
          alias: "up",
          enumType: dataform.TableType.TABLE,
        },
        {
          target: unrelatedTarget,
          alias: "unused",
          enumType: dataform.TableType.TABLE,
        },
        {
          target: jitTarget,
          alias: "jt",
          jitCode: "async () => 'SELECT 1'",
          enumType: dataform.TableType.TABLE,
          // Omit targetType on the dependency ref to verify matching ignores it.
          dependencyTargets: [{ database: "db", schema: "cat.ns", name: "upstream" }, declTarget],
        },
      ],
      declarations: [{ target: declTarget, alias: "raw" }],
    });

    const mockAdapter = mock<IDbAdapter>();
    when(mockAdapter.table(anything())).thenResolve(undefined);

    const executionGraph = await build(
      compiledGraph,
      { actions: ["jit_table"], includeDependencies: false },
      instance(mockAdapter),
    );

    expect(executionGraph.actions.map((a) => a.target.name)).deep.equals(["jit_table"]);
    expect(executionGraph.targetAliases.map((a) => a.alias).sort()).deep.equals([
      "jt",
      "raw",
      "up",
    ]);
  });

  test("Builder extracts deduplicated aliases from prunedGraph and omits targetAliases when empty", () => {
    const declTarget: dataform.ITarget = { database: "db", schema: "ext", name: "raw_source" };
    const withAliases = dataform.CompiledGraph.create({
      projectConfig: { warehouse: "bigquery" },
      tables: [
        {
          target: { database: "db", schema: "sch", name: "t1" },
          enumType: dataform.TableType.TABLE,
          dependencyTargets: [declTarget],
        },
        {
          target: { database: "db", schema: "sch", name: "t2" },
          enumType: dataform.TableType.TABLE,
          dependencyTargets: [declTarget],
        },
      ],
      declarations: [{ target: declTarget, alias: "raw" }],
    });

    const builtWithAliases = new Builder(withAliases, {}, { tables: [] }).build();
    expect(builtWithAliases.targetAliases.map((a) => a.alias)).deep.equals(["raw"]);

    const withoutAliases = dataform.CompiledGraph.create({
      projectConfig: { warehouse: "bigquery" },
      tables: [
        {
          target: { database: "db", schema: "sch", name: "plain" },
          enumType: dataform.TableType.TABLE,
        },
      ],
    });

    const builtWithoutAliases = new Builder(withoutAliases, {}, { tables: [] }).build();
    expect(dataform.ExecutionGraph.toObject(builtWithoutAliases)).to.not.have.property(
      "targetAliases",
    );
  });
});
