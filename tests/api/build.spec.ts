import { assert, config, expect } from "chai";

import { Builder } from "df/cli/api";
import { equals } from "df/common/protos";
import { targetAsReadableString } from "df/core/targets";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";
import { TEST_GRAPH } from "df/tests/api/utils";

config.truncateThreshold = 0;

suite("@dataform/api/build", () => {
  const TEST_STATE = dataform.WarehouseState.create({ tables: [] });
  test("exclude_disabled", () => {
    const builder = new Builder(TEST_GRAPH, { includeDependencies: true }, TEST_STATE);
    const executionGraph = builder.build();

    const actionA = executionGraph.actions.find(
      (n) => targetAsReadableString(n.target) === "schema.a",
    );
    const actionB = executionGraph.actions.find(
      (n) => targetAsReadableString(n.target) === "schema.b",
    );
    const actionC = executionGraph.actions.find(
      (n) => targetAsReadableString(n.target) === "schema.c",
    );

    assert.exists(actionA);
    assert.exists(actionB);
    assert.exists(actionC);

    expect(actionA.tasks.length).greaterThan(0);
    expect(actionB.tasks).deep.equal([]);
    expect(actionC.tasks.length).greaterThan(0);
  });

  test("build_with_errors", () => {
    expect(() => {
      const graphWithErrors: dataform.ICompiledGraph = dataform.CompiledGraph.create({
        projectConfig: { warehouse: "bigquery" },
        graphErrors: { compilationErrors: [{ message: "Some critical error" }] },
        tables: [{ target: { schema: "schema", name: "a" } }],
      });

      const builder = new Builder(graphWithErrors, {}, TEST_STATE);
      builder.build();
    }).to.throw();
  });

  test("action_types", () => {
    const graph: dataform.ICompiledGraph = dataform.CompiledGraph.create({
      projectConfig: { warehouse: "bigquery" },
      tables: [
        { target: { schema: "schema", name: "a" }, type: "table" },
        {
          target: { schema: "schema", name: "b" },
          type: "incremental",
          where: "test",
        },
        { target: { schema: "schema", name: "c" }, type: "view" },
      ],
      operations: [
        {
          target: { schema: "schema", name: "d" },
          queries: ["create or replace view schema.someview as select 1 as test"],
        },
      ],
      assertions: [{ target: { schema: "schema", name: "e" } }],
      propertyGraphs: [
        {
          target: { database: "db", schema: "schema", name: "f" },
          graphBody: "NODE TABLES (`db.schema.a` AS A KEY (id))",
        },
      ],
    });

    const builder = new Builder(graph, {}, TEST_STATE);
    const executedGraph = builder.build();

    expect(executedGraph.actions.length).greaterThan(0);

    graph.tables.forEach((t: dataform.ITable) => {
      const action = executedGraph.actions.find((item) =>
        equals(dataform.Target, item.target, t.target),
      );
      expect(action).to.include({ type: "table", target: t.target, tableType: t.type });
    });

    graph.operations.forEach((o: dataform.IOperation) => {
      const action = executedGraph.actions.find((item) =>
        equals(dataform.Target, item.target, o.target),
      );
      expect(action).to.include({ type: "operation", target: o.target });
    });

    graph.assertions.forEach((a: dataform.IAssertion) => {
      const action = executedGraph.actions.find((item) =>
        equals(dataform.Target, item.target, a.target),
      );
      expect(action).to.include({ type: "assertion" });
    });

    graph.propertyGraphs.forEach((pg: dataform.IPropertyGraph) => {
      const action = executedGraph.actions.find((item) =>
        equals(dataform.Target, item.target, pg.target),
      );
      expect(action).to.include({ type: "propertyGraph" });
    });
  });

  test("propagates actionDescriptor.jobLabels to execution actions", () => {
    const graph: dataform.ICompiledGraph = dataform.CompiledGraph.create({
      projectConfig: { warehouse: "bigquery" },
      tables: [
        {
          target: { schema: "schema", name: "a" },
          type: "table",
          actionDescriptor: { jobLabels: { env: "prod" } },
        },
      ],
      propertyGraphs: [
        {
          target: { database: "db", schema: "schema", name: "f" },
          graphBody: "NODE TABLES (`db.schema.a` AS A KEY (id))",
          actionDescriptor: { jobLabels: { team: "graphs" } },
        },
      ],
    });

    const executedGraph = new Builder(graph, {}, TEST_STATE).build();

    expect(
      executedGraph.actions.map((action) => [
        action.target.name,
        action.actionDescriptor?.jobLabels,
      ]),
    ).to.deep.equal([
      ["a", { env: "prod" }],
      ["f", { team: "graphs" }],
    ]);
  });

  test("table_enum_types", () => {
    const graph: dataform.ICompiledGraph = dataform.CompiledGraph.create({
      projectConfig: { warehouse: "bigquery" },
      tables: [
        { target: { schema: "schema", name: "a" }, enumType: dataform.TableType.TABLE },
        {
          target: { schema: "schema", name: "b" },
          enumType: dataform.TableType.INCREMENTAL,
          where: "test",
        },
        { target: { schema: "schema", name: "c" }, enumType: dataform.TableType.VIEW },
      ],
    });

    const builder = new Builder(graph, {}, TEST_STATE);
    const executedGraph = builder.build();

    expect(executedGraph.actions.length).greaterThan(0);

    graph.tables.forEach((t: dataform.ITable) => {
      const action = executedGraph.actions.find((item) =>
        equals(dataform.Target, item.target, t.target),
      );
      expect(action).to.include({
        type: "table",
        target: t.target,
        tableType: dataform.TableType[t.enumType].toLowerCase(),
      });
    });
  });

  test("table_enum_and_str_types_should_match", () => {
    const graph: dataform.ICompiledGraph = dataform.CompiledGraph.create({
      projectConfig: { warehouse: "bigquery" },
      tables: [
        {
          target: { schema: "schema", name: "a" },
          enumType: dataform.TableType.TABLE,
          type: "incremental",
        },
      ],
    });

    expect(() => new Builder(graph, {}, TEST_STATE)).to.throw(
      /Table str type "incremental" and enumType "table" are not equivalent/,
    );
  });

  suite("pre and post ops", () => {
    const graph: dataform.ICompiledGraph = dataform.CompiledGraph.create({
      projectConfig: { warehouse: "bigquery" },
      tables: [
        {
          target: { schema: "schema", name: "a" },
          type: "incremental",
          query: "foo",
          incrementalQuery: "incremental foo",
          preOps: ["preOp"],
          incrementalPreOps: ["incremental preOp"],
          postOps: ["postOp"],
          incrementalPostOps: ["incremental postOp"],
        },
      ],
      dataformCoreVersion: "1.4.9",
    });

    test("bigquery when running non incrementally", () => {
      const action = new Builder(graph, {}, TEST_STATE).build().actions[0];
      expect(action.tasks).eql([
        dataform.ExecutionTask.create({
          type: "statement",
          statement: "preOp;\ncreate or replace table `schema.a` as foo;\npostOp",
        }),
      ]);
    });

    test("bigquery when running incrementally", () => {
      const action = new Builder(
        graph,
        {},
        dataform.WarehouseState.create({
          tables: [
            {
              target: graph.tables[0].target,
              type: dataform.TableMetadata.Type.TABLE,
              fields: [],
            },
          ],
        }),
      ).build().actions[0];
      expect(action.tasks).eql([
        dataform.ExecutionTask.create({
          type: "statement",
          statement:
            "incremental preOp;\ninsert into `schema.a`\n()\nselect \nfrom (incremental foo\n) as insertions;\nincremental postOp",
        }),
      ]);
    });
  });
});
