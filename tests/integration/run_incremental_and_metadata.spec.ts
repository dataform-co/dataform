import { expect } from "chai";

import * as dfapi from "df/cli/api";
import {
  CATALOG_RETRY_CONFIG,
  createCatalogClientProvider,
} from "df/cli/api/catalog/metadata_writer";
import { buildBigQueryEntryName } from "df/cli/api/catalog/request_builder";
import { BigQueryDbAdapter } from "df/cli/api/dbadapters/bigquery";
import { ExecutionSql } from "df/cli/api/dbadapters/execution_sql";
import {
  CREDENTIALS_PATH,
  INTEGRATION_TEST_LOCATION,
  INTEGRATION_TEST_PROJECT,
} from "df/cli/index_test_base";
import { dataform } from "df/protos/ts";
import { test } from "df/testing";
import { dropDatasets, dropStaleDatasets, makeUniqueSuffix } from "df/testing/bigquery";
import { integrationSuite } from "df/testing/credentials";
import { compile, getTableRows } from "df/tests/integration/utils";

// Each test compiles bigquery_project with its own schema suffix, which dataform appends to every
// dataset of the project. The unique suffix is appended to the names below.
const INCREMENTAL_TABLES_SCHEMA_SUFFIX = "incremental_tables";
const INCREMENTAL_TABLES_DATASET = `df_integration_test_${INCREMENTAL_TABLES_SCHEMA_SUFFIX}`;

const DATASET_METADATA_SCHEMA_SUFFIX = "dataset_metadata";
const DATASET_METADATA_DATASET = `df_integration_test_${DATASET_METADATA_SCHEMA_SUFFIX}`;

const DATASETS = [INCREMENTAL_TABLES_DATASET, DATASET_METADATA_DATASET];

integrationSuite("@dataform/integration/run_incremental_and_metadata", ({ before, after }) => {
  const credentials = dfapi.credentials.read(CREDENTIALS_PATH);
  const dbadapter = new BigQueryDbAdapter(credentials);
  const uniqueSuffix = makeUniqueSuffix();

  before("drop stale datasets", async () => {
    await dropStaleDatasets(dbadapter, {
      project: INTEGRATION_TEST_PROJECT,
      location: INTEGRATION_TEST_LOCATION,
      prefixes: DATASETS,
    });
  });

  after("drop datasets", async () => {
    await dropDatasets(
      dbadapter,
      INTEGRATION_TEST_PROJECT,
      DATASETS.map((dataset) => `${dataset}_${uniqueSuffix}`),
    );
  });

  test("incremental tables", { timeout: 60000 }, async () => {
    const compiledGraph = await compile(
      "tests/integration/bigquery_project",
      `${INCREMENTAL_TABLES_SCHEMA_SUFFIX}_${uniqueSuffix}`,
    );
    const dataset = `${INCREMENTAL_TABLES_DATASET}_${uniqueSuffix}`;

    // Run two iterations of the project.
    const adapter = new ExecutionSql(
      compiledGraph.projectConfig,
      compiledGraph.dataformCoreVersion,
    );
    for (const runIteration of [
      {
        runConfig: {
          actions: ["example_incremental", "example_incremental_merge"],
          includeDependencies: true,
        },
        expectedIncrementalRows: 3,
        expectedIncrementalMergeRows: 2,
      },
      {
        runConfig: {
          actions: ["example_incremental", "example_incremental_merge"],
        },
        expectedIncrementalRows: 5,
        expectedIncrementalMergeRows: 2,
      },
    ]) {
      const executionGraph = await dfapi.build(compiledGraph, runIteration.runConfig, dbadapter);
      const runResult = await dfapi.run(dbadapter, executionGraph).result();
      expect(dataform.RunResult.ExecutionStatus[runResult.status]).eql(
        dataform.RunResult.ExecutionStatus[dataform.RunResult.ExecutionStatus.SUCCESSFUL],
      );
      const [incrementalRows, incrementalMergeRows] = await Promise.all([
        getTableRows(
          {
            database: INTEGRATION_TEST_PROJECT,
            schema: dataset,
            name: "example_incremental",
          },
          adapter,
          dbadapter,
        ),
        getTableRows(
          {
            database: INTEGRATION_TEST_PROJECT,
            schema: dataset,
            name: "example_incremental_merge",
          },
          adapter,
          dbadapter,
        ),
      ]);
      expect(incrementalRows.length).equals(runIteration.expectedIncrementalRows);
      expect(incrementalMergeRows.length).equals(runIteration.expectedIncrementalMergeRows);
    }
  });

  test("dataset metadata set correctly", { timeout: 60000 }, async () => {
    const compiledGraph = await compile(
      "tests/integration/bigquery_project",
      `${DATASET_METADATA_SCHEMA_SUFFIX}_${uniqueSuffix}`,
    );
    const dataset = `${DATASET_METADATA_DATASET}_${uniqueSuffix}`;

    // Run the project.
    const executionGraph = await dfapi.build(
      compiledGraph,
      {
        actions: ["example_incremental", "example_view"],
        includeDependencies: true,
      },
      dbadapter,
    );
    const runResult = await dfapi.run(dbadapter, executionGraph).result();
    expect(dataform.RunResult.ExecutionStatus[runResult.status]).eql(
      dataform.RunResult.ExecutionStatus[dataform.RunResult.ExecutionStatus.SUCCESSFUL],
    );

    // Check expected metadata.
    const catalogClient = createCatalogClientProvider(credentials)();
    const expectedMetadatas = [
      {
        target: {
          database: INTEGRATION_TEST_PROJECT,
          schema: dataset,
          name: "example_incremental",
        },
        expectedDescription: "An incremental table",
        expectedFields: [
          dataform.Field.create({
            description: "the timestamp",
            name: "user_timestamp",
            primitive: dataform.Field.Primitive.INTEGER,
          }),
          dataform.Field.create({
            description: "the id",
            name: "user_id",
            primitive: dataform.Field.Primitive.INTEGER,
          }),
          dataform.Field.create({
            name: "nested_data",
            description: "some nested data with duplicate fields",
            struct: dataform.Fields.create({
              fields: [
                dataform.Field.create({
                  description: "nested timestamp",
                  name: "user_timestamp",
                  primitive: dataform.Field.Primitive.INTEGER,
                }),
                dataform.Field.create({
                  description: "nested id",
                  name: "user_id",
                  primitive: dataform.Field.Primitive.INTEGER,
                }),
              ],
            }),
          }),
        ],
        expectedLabels: {},
        expectedCatalogOverview: "An incremental table overview.",
        expectedCatalogGeneric: {
          system: "BigQuery",
          type: "incremental",
        },
      },
      {
        target: {
          database: INTEGRATION_TEST_PROJECT,
          schema: dataset,
          name: "example_view",
        },
        expectedDescription: "An example view",
        expectedFields: [
          dataform.Field.create({
            description: "val doc",
            name: "val",
            primitive: dataform.Field.Primitive.INTEGER,
          }),
        ],
        expectedLabels: {
          label1: "val1",
          label2: "val2",
        },
        expectedCatalogOverview: "An example view overview.",
      },
    ];

    const actualResults = await Promise.all(
      expectedMetadatas.map(async (expected) => {
        const entryName = buildBigQueryEntryName(
          INTEGRATION_TEST_PROJECT,
          compiledGraph.projectConfig.defaultLocation || INTEGRATION_TEST_LOCATION,
          expected.target,
        );
        const [metadata, [entry]] = await Promise.all([
          dbadapter.table(expected.target),
          catalogClient.getEntry(
            {
              name: entryName,
              view: "ALL",
            },
            { retry: CATALOG_RETRY_CONFIG },
          ),
        ]);
        return { expected, metadata, entry };
      }),
    );

    for (const { expected, metadata, entry } of actualResults) {
      expect(metadata.description).to.equal(expected.expectedDescription);
      expect(metadata.fields).to.deep.equal(expected.expectedFields);
      expect(metadata.labels).to.deep.equal(expected.expectedLabels);

      const aspects = entry.aspects || {};
      const overviewAspect = Object.entries(aspects).find(([key]) =>
        key.endsWith(".global.overview"),
      )?.[1];
      expect(overviewAspect?.data?.fields?.content?.stringValue).to.equal(
        expected.expectedCatalogOverview,
      );

      const genericAspect = Object.entries(aspects).find(([key]) =>
        key.endsWith(".global.generic"),
      )?.[1];
      if (expected.expectedCatalogGeneric) {
        expect(genericAspect?.data?.fields?.system?.stringValue).to.equal(
          expected.expectedCatalogGeneric.system,
        );
        expect(genericAspect?.data?.fields?.type?.stringValue).to.equal(
          expected.expectedCatalogGeneric.type,
        );
      } else {
        expect(genericAspect).to.equal(undefined);
      }
    }
  });
});
