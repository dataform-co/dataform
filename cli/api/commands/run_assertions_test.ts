import { expect } from "chai";
import { anything, instance, mock, when } from "ts-mockito";

import { Builder } from "df/cli/api/commands/build";
import { prune } from "df/cli/api/commands/prune";
import { Runner } from "df/cli/api/commands/run";
import { IDbAdapter } from "df/cli/api/dbadapters";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";

suite("Runner assertions", () => {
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

    expect(prunedGraph.tables.map((table) => table.target.name)).deep.equals([
      "stagingTable1",
      "outputTable2",
    ]);

    expect(prunedGraph.assertions.map((assertion) => assertion.target.name)).deep.equals([
      "staging_assertion",
      "output_assertion",
    ]);

    const executionGraph = new Builder(prunedGraph, runConfig, { tables: [] }).build();

    expect(executionGraph.actions.map((action) => action.target.name)).to.have.members([
      "stagingTable1",
      "outputTable2",
      "staging_assertion",
      "output_assertion",
    ]);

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
