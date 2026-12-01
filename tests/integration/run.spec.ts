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

// The test compiles bigquery_project with this schema suffix, which dataform appends to every
// dataset of the project. The unique suffix is appended to the names below.
const PROJECT_E2E_SCHEMA_SUFFIX = "project_e2e";
const PROJECT_E2E_DATASET = `df_integration_test_${PROJECT_E2E_SCHEMA_SUFFIX}`;
const PROJECT_E2E_ASSERTIONS_DATASET = `df_integration_test_assertions_${PROJECT_E2E_SCHEMA_SUFFIX}`;

integrationSuite("@dataform/integration/run", ({ before, after }) => {
  const credentials = dfapi.credentials.read(CREDENTIALS_PATH);
  const dbadapter = new BigQueryDbAdapter(credentials);
  const uniqueSuffix = makeUniqueSuffix();

  // The datasets created by the test, without the unique suffix.
  let datasets: string[];

  before("drop stale datasets", async () => {
    datasets = datasetsOf(
      await compile("tests/integration/bigquery_project", PROJECT_E2E_SCHEMA_SUFFIX),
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

  test("project e2e", { timeout: 60000 }, async () => {
    // The datasets are unique to this run, so they don't exist yet and schema creation is tested.
    const compiledGraph = await compile(
      "tests/integration/bigquery_project",
      `${PROJECT_E2E_SCHEMA_SUFFIX}_${uniqueSuffix}`,
    );
    const dataset = `${PROJECT_E2E_DATASET}_${uniqueSuffix}`;
    const assertionsDataset = `${PROJECT_E2E_ASSERTIONS_DATASET}_${uniqueSuffix}`;

    // Run the project.
    const executionGraph = await dfapi.build(compiledGraph, {}, dbadapter);
    const executedGraph = await dfapi.run(dbadapter, executionGraph).result();

    const actionMap = keyBy(executedGraph.actions, (v) => targetAsReadableString(v.target));
    expect(Object.keys(actionMap).length).eql(20);

    // Check the status of action execution.
    const expectedFailedActions = [
      `${INTEGRATION_TEST_PROJECT}.${assertionsDataset}.example_assertion_fail`,
      `${INTEGRATION_TEST_PROJECT}.${dataset}.example_operation_partial_fail`,
    ];
    for (const actionName of Object.keys(actionMap)) {
      const expectedResult = expectedFailedActions.includes(actionName)
        ? dataform.ActionResult.ExecutionStatus.FAILED
        : dataform.ActionResult.ExecutionStatus.SUCCESSFUL;
      expect(actionMap[actionName].status).equals(
        expectedResult,
        JSON.stringify(actionMap[actionName], null, 4),
      );
    }

    expect(
      actionMap[`${INTEGRATION_TEST_PROJECT}.${assertionsDataset}.example_assertion_fail`].tasks[1]
        .errorMessage,
    ).to.eql("bigquery error: Assertion failed: query returned 1 row(s).");

    expect(
      actionMap[`${INTEGRATION_TEST_PROJECT}.${dataset}.example_operation_partial_fail`].tasks[0]
        .errorMessage,
    ).to.eql("bigquery error: Query error: Unrecognized name: invalid_column at [3:8]");
  });
});
