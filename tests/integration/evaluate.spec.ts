import { expect } from "chai";

import * as dfapi from "df/cli/api";
import { BigQueryDbAdapter } from "df/cli/api/dbadapters/bigquery";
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
import { compile, datasetsOf, keyBy } from "df/tests/integration/utils";

const EVALUATE_SCHEMA_SUFFIX = "evaluate";
const EVALUATE_DATASET = `df_integration_test_${EVALUATE_SCHEMA_SUFFIX}`;
const EVALUATE_ASSERTIONS_DATASET = `df_integration_test_assertions_${EVALUATE_SCHEMA_SUFFIX}`;

integrationSuite("@dataform/integration/evaluate", ({ before, after }) => {
  const credentials = dfapi.credentials.read(CREDENTIALS_PATH);
  const dbadapter = new BigQueryDbAdapter(credentials);
  const uniqueSuffix = makeUniqueSuffix();

  // The datasets created by the tests, without the unique suffix.
  let datasets: string[];

  before("drop stale datasets", async () => {
    datasets = datasetsOf(
      await compile("tests/integration/bigquery_project", EVALUATE_SCHEMA_SUFFIX),
    );
    await dropStaleDatasets(dbadapter, {
      project: INTEGRATION_TEST_PROJECT,
      location: INTEGRATION_TEST_LOCATION,
      prefixes: datasets,
    });
  });

  after("drop datasets", async () => {
    await dropDatasets(
      dbadapter,
      INTEGRATION_TEST_PROJECT,
      datasets.map((dataset) => `${dataset}_${uniqueSuffix}`),
    );
  });

  test("evaluate from valid compiled graph as valid", async () => {
    // Create and run only the actions evaluated below (and their dependencies).
    const compiledGraph = await compile(
      "tests/integration/bigquery_project",
      `${EVALUATE_SCHEMA_SUFFIX}_${uniqueSuffix}`,
    );
    const dataset = `${EVALUATE_DATASET}_${uniqueSuffix}`;
    const assertionsDataset = `${EVALUATE_ASSERTIONS_DATASET}_${uniqueSuffix}`;
    const executionGraph = await dfapi.build(
      compiledGraph,
      {
        actions: [
          "example_view",
          "example_materialized_view",
          "example_table",
          "example_operation",
          "example_assertion_pass",
          "example_incremental",
        ],
        includeDependencies: true,
      },
      dbadapter,
    );
    const runResult = await dfapi.run(dbadapter, executionGraph).result();
    expect(dataform.RunResult.ExecutionStatus[runResult.status]).eql(
      dataform.RunResult.ExecutionStatus[dataform.RunResult.ExecutionStatus.SUCCESSFUL],
    );

    const tablesByName = keyBy(compiledGraph.tables, (t) => targetAsReadableString(t.target));
    const operationsByName = keyBy(compiledGraph.operations, (t) =>
      targetAsReadableString(t.target),
    );
    const assertionsByName = keyBy(compiledGraph.assertions, (t) =>
      targetAsReadableString(t.target),
    );

    const view = tablesByName[`${INTEGRATION_TEST_PROJECT}.${dataset}.example_view`];
    const materializedView =
      tablesByName[`${INTEGRATION_TEST_PROJECT}.${dataset}.example_materialized_view`];
    const table = tablesByName[`${INTEGRATION_TEST_PROJECT}.${dataset}.example_table`];
    const operation = operationsByName[`${INTEGRATION_TEST_PROJECT}.${dataset}.example_operation`];
    const assertion =
      assertionsByName[`${INTEGRATION_TEST_PROJECT}.${assertionsDataset}.example_assertion_pass`];
    const incremental = tablesByName[`${INTEGRATION_TEST_PROJECT}.${dataset}.example_incremental`];

    const [
      viewEvaluations,
      materializedViewEvaluations,
      tableEvaluations,
      operationEvaluations,
      assertionEvaluations,
      incrementalEvaluations,
    ] = await Promise.all([
      dbadapter.evaluate(dataform.Table.create(view)),
      dbadapter.evaluate(dataform.Table.create(materializedView)),
      dbadapter.evaluate(dataform.Table.create(table)),
      dbadapter.evaluate(dataform.Operation.create(operation)),
      dbadapter.evaluate(dataform.Assertion.create(assertion)),
      dbadapter.evaluate(dataform.Table.create(incremental)),
    ]);

    expect(viewEvaluations.length).to.equal(1);
    expect(viewEvaluations[0].status).to.equal(
      dataform.QueryEvaluation.QueryEvaluationStatus.SUCCESS,
    );

    expect(materializedViewEvaluations.length).to.equal(1);
    expect(materializedViewEvaluations[0].status).to.equal(
      dataform.QueryEvaluation.QueryEvaluationStatus.SUCCESS,
    );

    expect(tableEvaluations.length).to.equal(1);
    expect(tableEvaluations[0].status).to.equal(
      dataform.QueryEvaluation.QueryEvaluationStatus.SUCCESS,
    );

    expect(operationEvaluations.length).to.equal(1);
    expect(operationEvaluations[0].status).to.equal(
      dataform.QueryEvaluation.QueryEvaluationStatus.SUCCESS,
    );

    expect(assertionEvaluations.length).to.equal(1);
    expect(assertionEvaluations[0].status).to.equal(
      dataform.QueryEvaluation.QueryEvaluationStatus.SUCCESS,
    );

    expect(incrementalEvaluations.length).to.equal(2);
    expect(incrementalEvaluations[0].status).to.equal(
      dataform.QueryEvaluation.QueryEvaluationStatus.SUCCESS,
    );
    expect(incrementalEvaluations[1].status).to.equal(
      dataform.QueryEvaluation.QueryEvaluationStatus.SUCCESS,
    );
  });

  test("variable persistence validated correctly", async () => {
    const target = (name: string) => ({
      schema: "df_integration_test",
      name,
      database: INTEGRATION_TEST_PROJECT,
    });

    let evaluations = await dbadapter.evaluate(
      dataform.Table.create({
        enumType: dataform.TableType.TABLE,
        preOps: ["declare var string; set var = 'val';"],
        query: "select var as col;",
        target: target("example_valid_variable"),
      }),
    );
    expect(evaluations.length).to.equal(1);
    expect(evaluations[0].status).to.equal(dataform.QueryEvaluation.QueryEvaluationStatus.SUCCESS);

    evaluations = await dbadapter.evaluate(
      dataform.Table.create({
        enumType: dataform.TableType.TABLE,
        query: "select var as col;",
        target: target("example_invalid_variable"),
      }),
    );
    expect(evaluations.length).to.equal(1);
    expect(evaluations[0].status).to.equal(dataform.QueryEvaluation.QueryEvaluationStatus.FAILURE);
  });

  test("invalid table fails validation and error parsed correctly", async () => {
    const evaluations = await dbadapter.evaluate(
      dataform.Table.create({
        enumType: dataform.TableType.TABLE,
        query: "selects\n1 as x",
        target: {
          name: "EXAMPLE_ILLEGAL_TABLE",
          database: "df_integration_test",
        },
      }),
    );
    expect(evaluations.length).to.equal(1);
    expect(evaluations[0].status).to.equal(dataform.QueryEvaluation.QueryEvaluationStatus.FAILURE);
    expect(
      dataform.QueryEvaluationError.ErrorLocation.create(evaluations[0].error.errorLocation),
    ).eql(dataform.QueryEvaluationError.ErrorLocation.create({ line: 1, column: 1 }));
  });
});
