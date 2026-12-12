import { expect } from "chai";
import { anything, instance, mock, when } from "ts-mockito";

import { Builder } from "df/cli/api/commands/build";
import { prune } from "df/cli/api/commands/prune";
import { Runner } from "df/cli/api/commands/run";
import { IDbAdapter } from "df/cli/api/dbadapters";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";

suite("Runner assertions", () => {
  test("failed assertion does not block downstream table", async () => {
    const stagingTarget: dataform.ITarget = {
      database: "db",
      schema: "sch",
      name: "stagingTable1",
    };

    const outputTarget: dataform.ITarget = {
      database: "db",
      schema: "sch",
      name: "outputTable2",
    };

    const assertionTarget: dataform.ITarget = {
      database: "db",
      schema: "sch",
      name: "staging_assertion",
    };

    const mockAdapter = mock<IDbAdapter>();

    when(mockAdapter.schemas(anything())).thenResolve(["sch"]);

    when(mockAdapter.execute(anything(), anything())).thenCall(async (statement: string) => {
      if (statement.includes("FAIL_ASSERTION")) {
        throw new Error("Assertion failed");
      }

      return {
        rows: [],
        metadata: {},
      };
    });

    const executionGraph = dataform.ExecutionGraph.create({
      projectConfig: { warehouse: "bigquery" },
      runConfig: { timeoutMillis: 30000 },
      warehouseState: { tables: [] },
      actions: [
        {
          type: "table",
          tableType: "table",
          target: stagingTarget,
          dependencyTargets: [],
          tasks: [
            {
              type: "statement",
              statement: "SELECT 1",
            },
          ],
        },
        {
          type: "assertion",
          target: assertionTarget,
          dependencyTargets: [stagingTarget],
          tasks: [
            {
              type: "assertion",
              statement: "SELECT FAIL_ASSERTION",
            },
          ],
        },
        {
          type: "table",
          tableType: "table",
          target: outputTarget,
          dependencyTargets: [stagingTarget],
          tasks: [
            {
              type: "statement",
              statement: "SELECT 2",
            },
          ],
        },
      ],
    });

    const runner = new Runner(instance(mockAdapter), executionGraph);

    const result = await runner.execute().result();

    const stagingResult = result.actions.find((action) => action.target.name === "stagingTable1");

    const assertionResult = result.actions.find(
      (action) => action.target.name === "staging_assertion",
    );

    const outputResult = result.actions.find((action) => action.target.name === "outputTable2");

    expect(stagingResult?.status).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);

    expect(assertionResult?.status).equals(dataform.ActionResult.ExecutionStatus.FAILED);

    expect(outputResult?.status).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.FAILED);
  });

  test("includeAssertions runs both table assertions without blocking downstream", async () => {
    const stagingTarget: dataform.ITarget = {
      database: "db",
      schema: "sch",
      name: "stagingTable1",
    };
    const outputTarget: dataform.ITarget = {
      database: "db",
      schema: "sch",
      name: "outputTable2",
    };
    const stagingAssertionTarget: dataform.ITarget = {
      database: "db",
      schema: "sch",
      name: "staging_assertion",
    };
    const outputAssertionTarget: dataform.ITarget = {
      database: "db",
      schema: "sch",
      name: "output_assertion",
    };

    const compiledGraph = dataform.CompiledGraph.create({
      projectConfig: { warehouse: "bigquery" },
      tables: [
        {
          target: stagingTarget,
          enumType: dataform.TableType.TABLE,
          query: "SELECT 1 AS id",
          dependencyTargets: [],
        },
        {
          target: outputTarget,
          enumType: dataform.TableType.TABLE,
          query: "SELECT 2 AS id",
          tags: ["my_tag"],
          dependencyTargets: [stagingTarget],
        },
      ],
      assertions: [
        {
          target: stagingAssertionTarget,
          parentAction: stagingTarget,
          dependencyTargets: [stagingTarget],
          query: "SELECT 1",
        },
        {
          target: outputAssertionTarget,
          parentAction: outputTarget,
          dependencyTargets: [outputTarget],
          query: "SELECT 1",
        },
      ],
    });

    const runConfig: dataform.IRunConfig = {
      tags: ["my_tag"],
      includeDependencies: true,
      includeAssertions: true,
    };

    const prunedGraph = prune(compiledGraph, runConfig);

    expect(prunedGraph.tables.length).equals(2);
    expect(prunedGraph.assertions.length).equals(2);

    const executionGraph = new Builder(prunedGraph, runConfig, { tables: [] }).build();

    expect(executionGraph.actions.length).equals(4);

    const mockAdapter = mock<IDbAdapter>();

    when(mockAdapter.schemas(anything())).thenResolve(["sch"]);

    when(mockAdapter.execute(anything(), anything())).thenCall(async (statement: string) => {
      if (
        statement.toLowerCase().includes("row_count") &&
        statement.includes("staging_assertion")
      ) {
        return {
          rows: [{ row_count: 1 }],
          metadata: {},
        };
      }

      if (statement.toLowerCase().includes("row_count")) {
        return {
          rows: [{ row_count: 0 }],
          metadata: {},
        };
      }

      return {
        rows: [],
        metadata: {},
      };
    });

    const runner = new Runner(instance(mockAdapter), executionGraph);
    const result = await runner.execute().result();

    const statusOf = (name: string) =>
      result.actions.find((action) => action.target.name === name)?.status;

    expect(statusOf("stagingTable1")).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);

    expect(statusOf("staging_assertion")).equals(dataform.ActionResult.ExecutionStatus.FAILED);

    expect(statusOf("outputTable2")).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);

    expect(statusOf("output_assertion")).equals(dataform.ActionResult.ExecutionStatus.SUCCESSFUL);

    expect(result.status).equals(dataform.RunResult.ExecutionStatus.FAILED);
  });
});
