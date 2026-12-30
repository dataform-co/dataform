import { config, expect } from "chai";
import Long from "long";
import { anyString, anything, capture, instance, mock, verify, when } from "ts-mockito";

import { Runner, test as runTests } from "df/cli/api";
import { checkJobLabelLimit, resolveJobLabels } from "df/cli/api/commands/run";
import { DELETE_TABLE_TASK_TYPE } from "df/cli/api/commands/target_type";
import { IDbAdapter } from "df/cli/api/dbadapters";
import { BigQueryDbAdapter } from "df/cli/api/dbadapters/bigquery";
import { dryRunValidationQueryKey } from "df/cli/api/utils/dry_run_validation";
import { wrapWithCreateSchemaIfNotExists } from "df/cli/api/utils/query_transforms";
import { sleep, sleepUntil } from "df/common/promises";
import { deepClone } from "df/common/protos";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";

config.truncateThreshold = 0;

suite("@dataform/api/run", () => {
  const RUN_TEST_GRAPH: dataform.IExecutionGraph = dataform.ExecutionGraph.create({
    projectConfig: {
      warehouse: "bigquery",
      defaultSchema: "foo",
      assertionSchema: "bar",
      defaultDatabase: "database",
      defaultLocation: "US",
    },
    runConfig: {
      fullRefresh: true,
    },
    warehouseState: {
      tables: [
        {
          type: dataform.TableMetadata.Type.TABLE,
          target: {
            schema: "schema1",
            name: "target1",
          },
        },
      ],
    },
    actions: [
      {
        tasks: [
          {
            type: "executionTaskType",
            statement: "SELECT foo FROM bar",
          },
          {
            type: "executionTaskType",
            statement: "SELECT 42",
          },
        ],
        type: "table",
        target: {
          schema: "schema1",
          name: "target1",
        },
        tableType: "someTableType",
        dependencyTargets: [],
      },
      {
        tasks: [
          {
            type: "executionTaskType2",
            statement: "SELECT bar FROM baz",
          },
        ],
        type: "assertion",
        target: {
          database: "database2",
          schema: "schema2",
          name: "target2",
        },
        tableType: "someTableType",
        dependencyTargets: [
          {
            schema: "schema1",
            name: "target1",
          },
        ],
      },
    ],
  });

  const EXPECTED_RUN_RESULT = dataform.RunResult.create({
    status: dataform.RunResult.ExecutionStatus.FAILED,
    actions: [
      {
        target: RUN_TEST_GRAPH.actions![0].target,

        tasks: [
          {
            status: dataform.TaskResult.ExecutionStatus.SUCCESSFUL,
            compiledSql: "SELECT foo FROM bar",
            metadata: {
              bigquery: {
                jobId: "abc",
                totalBytesBilled: Long.fromNumber(0),
                totalBytesProcessed: Long.fromNumber(0),
              },
            },
          },
          {
            status: dataform.TaskResult.ExecutionStatus.SUCCESSFUL,
            compiledSql: "SELECT 42",
            metadata: {},
          },
        ],
        status: dataform.ActionResult.ExecutionStatus.SUCCESSFUL,
      },
      {
        target: RUN_TEST_GRAPH.actions![1].target,
        tasks: [
          {
            status: dataform.TaskResult.ExecutionStatus.FAILED,
            compiledSql: "SELECT bar FROM baz",
            metadata: {},
            errorMessage: "bigquery error: bad statement",
          },
        ],
        status: dataform.ActionResult.ExecutionStatus.FAILED,
      },
    ],
  });

  test("execute", async () => {
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    when(mockedDbAdapter.schemas(anything())).thenResolve(["schema1", "schema2"]);
    when(
      mockedDbAdapter.execute(RUN_TEST_GRAPH.actions![0].tasks![0].statement!, anything()),
    ).thenResolve({
      rows: [],
      metadata: {
        bigquery: {
          jobId: "abc",
          totalBytesBilled: Long.fromNumber(0),
          totalBytesProcessed: Long.fromNumber(0),
        },
      },
    });
    when(
      mockedDbAdapter.execute(RUN_TEST_GRAPH.actions![0].tasks![1].statement!, anything()),
    ).thenResolve({
      rows: [],
      metadata: {},
    });
    when(
      mockedDbAdapter.execute(RUN_TEST_GRAPH.actions![1].tasks![0].statement!, anything()),
    ).thenReject(new Error("bad statement"));

    const mockDbAdapterInstance = instance(mockedDbAdapter);

    const runner = new Runner(mockDbAdapterInstance, RUN_TEST_GRAPH);

    expect(
      dataform.RunResult.create(cleanTiming(await runner.execute().result())).toJSON(),
    ).to.deep.equal(EXPECTED_RUN_RESULT.toJSON());
  });

  test("execute passes projectConfig.defaultLocation to BigQuery jobs, including the ones creating datasets", async () => {
    const graph = dataform.ExecutionGraph.create({
      projectConfig: {
        warehouse: "bigquery",
        defaultDatabase: "db",
        defaultLocation: "europe-west1",
      },
      runConfig: {},
      warehouseState: {},
      actions: [
        {
          tasks: [{ type: "statement", statement: "SELECT 1" }],
          type: "table",
          target: { database: "db", schema: "s", name: "t" },
          tableType: "table",
          dependencyTargets: [],
        },
      ],
    });
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    when(mockedDbAdapter.schemas(anyString())).thenResolve([]);
    when(mockedDbAdapter.execute(anyString(), anything())).thenResolve({ rows: [], metadata: {} });

    await new Runner(instance(mockedDbAdapter), graph).execute().result();

    const [statement, options] = capture(mockedDbAdapter.execute).last();
    expect(statement).to.equal(wrapWithCreateSchemaIfNotExists("db", "s", "SELECT 1"));
    expect(options.bigquery?.location).to.equal("europe-west1");
  });

  test("stop and then resume", async () => {
    let firstQueryInProgress = false;
    let stopWasCalled = false;

    const mockedDbAdapter = mock(BigQueryDbAdapter);
    when(mockedDbAdapter.schemas(anything())).thenResolve(["schema1", "schema2"]);
    when(
      mockedDbAdapter.execute(RUN_TEST_GRAPH.actions![0].tasks![0].statement!, anything()),
    ).thenCall(async () => {
      firstQueryInProgress = true;
      await sleepUntil(() => stopWasCalled);
      return {
        rows: [],
        metadata: {
          bigquery: {
            jobId: "abc",
            totalBytesBilled: Long.fromNumber(0),
            totalBytesProcessed: Long.fromNumber(0),
          },
        },
      };
    });
    when(
      mockedDbAdapter.execute(RUN_TEST_GRAPH.actions![0].tasks![1].statement!, anything()),
    ).thenResolve({
      rows: [],
      metadata: {},
    });
    when(
      mockedDbAdapter.execute(RUN_TEST_GRAPH.actions![1].tasks![0].statement!, anything()),
    ).thenReject(new Error("bad statement"));

    const mockDbAdapterInstance = instance(mockedDbAdapter);

    let runner = new Runner(mockDbAdapterInstance, RUN_TEST_GRAPH);
    runner.execute();
    await sleepUntil(() => firstQueryInProgress);
    runner.stop();
    stopWasCalled = true;
    const result = cleanTiming(await runner.result());

    expect(dataform.RunResult.create(result).toJSON()).to.deep.equal(
      dataform.RunResult.create({
        status: dataform.RunResult.ExecutionStatus.RUNNING,
        actions: [
          {
            target: EXPECTED_RUN_RESULT.actions[0].target,
            status: dataform.ActionResult.ExecutionStatus.RUNNING,
            tasks: [EXPECTED_RUN_RESULT.actions[0].tasks[0]],
          },
        ],
      }).toJSON(),
    );

    runner = Runner.resume(mockDbAdapterInstance, RUN_TEST_GRAPH, result);

    expect(
      dataform.RunResult.create(cleanTiming(await runner.execute().result())).toJSON(),
    ).to.deep.equal(EXPECTED_RUN_RESULT.toJSON());
  });

  suite("execute with retry", () => {
    test("should fail when execution fails too many times for the retry setting", async () => {
      const mockedDbAdapter = mock(BigQueryDbAdapter);
      const NEW_TEST_GRAPH = RUN_TEST_GRAPH;
      when(mockedDbAdapter.schemas(anything())).thenResolve(["schema1", "schema2"]);
      when(
        mockedDbAdapter.execute(NEW_TEST_GRAPH.actions![0].tasks![0].statement!, anything()),
      ).thenResolve({
        rows: [],
        metadata: {
          bigquery: {
            jobId: "abc",
            totalBytesBilled: Long.fromNumber(0),
            totalBytesProcessed: Long.fromNumber(0),
          },
        },
      });
      when(
        mockedDbAdapter.execute(RUN_TEST_GRAPH.actions![0].tasks![1].statement!, anything()),
      ).thenResolve({
        rows: [],
        metadata: {},
      });
      when(mockedDbAdapter.execute(NEW_TEST_GRAPH.actions![1].tasks![0].statement!, anything()))
        .thenReject(new Error("bad statement"))
        .thenReject(new Error("bad statement"))
        .thenResolve({ rows: [], metadata: {} });

      const mockDbAdapterInstance = instance(mockedDbAdapter);

      const runner = new Runner(mockDbAdapterInstance, NEW_TEST_GRAPH, {
        bigquery: { actionRetryLimit: 1 },
      });

      expect(
        dataform.RunResult.create(cleanTiming(await runner.execute().result())).toJSON(),
      ).to.deep.equal(EXPECTED_RUN_RESULT.toJSON());
    });

    test("should pass when execution fails initially, then passes with the number of allowed retries", async () => {
      const mockedDbAdapter = mock(BigQueryDbAdapter);
      const NEW_TEST_GRAPH = RUN_TEST_GRAPH;
      when(mockedDbAdapter.schemas(anything())).thenResolve(["schema1", "schema2"]);
      when(
        mockedDbAdapter.execute(NEW_TEST_GRAPH.actions![0].tasks![0].statement!, anything()),
      ).thenResolve({
        rows: [],
        metadata: {
          bigquery: {
            jobId: "abc",
            totalBytesBilled: Long.fromNumber(0),
            totalBytesProcessed: Long.fromNumber(0),
          },
        },
      });
      when(
        mockedDbAdapter.execute(RUN_TEST_GRAPH.actions![0].tasks![1].statement!, anything()),
      ).thenResolve({
        rows: [],
        metadata: {},
      });
      when(mockedDbAdapter.execute(NEW_TEST_GRAPH.actions![1].tasks![0].statement!, anything()))
        .thenReject(new Error("bad statement"))
        .thenReject(new Error("bad statement"))
        .thenResolve({ rows: [], metadata: {} });

      const mockDbAdapterInstance = instance(mockedDbAdapter);

      const runner = new Runner(mockDbAdapterInstance, NEW_TEST_GRAPH, {
        bigquery: { actionRetryLimit: 2 },
      });

      expect(
        dataform.RunResult.create(cleanTiming(await runner.execute().result())).toJSON(),
      ).to.deep.equal(
        dataform.RunResult.create({
          status: dataform.RunResult.ExecutionStatus.SUCCESSFUL,
          actions: [
            EXPECTED_RUN_RESULT.actions[0],
            {
              target: NEW_TEST_GRAPH.actions[1].target,
              tasks: [
                {
                  status: dataform.TaskResult.ExecutionStatus.SUCCESSFUL,
                  compiledSql: "SELECT bar FROM baz",
                  metadata: {},
                },
              ],
              status: dataform.ActionResult.ExecutionStatus.SUCCESSFUL,
            },
          ],
        }).toJSON(),
      );
    });

    test("should not retry when the task is an operation", async () => {
      const mockedDbAdapter = mock(BigQueryDbAdapter);
      const NEW_TEST_GRAPH_WITH_OPERATION = RUN_TEST_GRAPH;
      NEW_TEST_GRAPH_WITH_OPERATION.actions[1].tasks[0].type = "operation";

      when(mockedDbAdapter.schemas(anything())).thenResolve(["schema1", "schema2"]);
      when(
        mockedDbAdapter.execute(RUN_TEST_GRAPH.actions![0].tasks![0].statement!, anything()),
      ).thenResolve({
        rows: [],
        metadata: {
          bigquery: {
            jobId: "abc",
            totalBytesBilled: Long.fromNumber(0),
            totalBytesProcessed: Long.fromNumber(0),
          },
        },
      });
      when(
        mockedDbAdapter.execute(RUN_TEST_GRAPH.actions![0].tasks![1].statement!, anything()),
      ).thenResolve({
        rows: [],
        metadata: {},
      });
      when(
        mockedDbAdapter.execute(
          NEW_TEST_GRAPH_WITH_OPERATION.actions![1].tasks![0].statement!,
          anything(),
        ),
      )
        .thenReject(new Error("bad statement"))
        .thenReject(new Error("bad statement"))
        .thenResolve({ rows: [], metadata: {} });

      const mockDbAdapterInstance = instance(mockedDbAdapter);

      const runner = new Runner(mockDbAdapterInstance, NEW_TEST_GRAPH_WITH_OPERATION, {
        bigquery: { actionRetryLimit: 3 },
      });

      expect(
        dataform.RunResult.create(cleanTiming(await runner.execute().result())).toJSON(),
      ).to.deep.equal(EXPECTED_RUN_RESULT.toJSON());
    });
  });

  test("execute_with_cancel", async () => {
    const CANCEL_TEST_GRAPH: dataform.IExecutionGraph = dataform.ExecutionGraph.create({
      projectConfig: {
        warehouse: "bigquery",
        defaultSchema: "foo",
        assertionSchema: "bar",
        defaultLocation: "US",
      },
      warehouseState: {
        tables: [],
      },
      actions: [
        {
          tasks: [
            {
              type: "statement",
              statement: "some statement",
            },
          ],
          type: "table",
          target: {
            schema: "schema1",
            name: "target1",
          },
          tableType: "table",
          dependencyTargets: [],
        },
      ],
    });

    let wasCancelled = false;
    const mockDbAdapter = {
      execute: (_, { onCancel }) =>
        new Promise((__, reject) => {
          onCancel(() => {
            wasCancelled = true;
            reject(new Error("Run cancelled"));
          });
        }),
      schemas: (_) => Promise.resolve([]),
      table: (_) => undefined,
    } as IDbAdapter;

    const runner = new Runner(mockDbAdapter, CANCEL_TEST_GRAPH);
    const execution = runner.execute().result();
    // We want to await the return promise before we actually call cancel.
    // Waiting a short (10ms) time before calling cancel accomplishes this.
    await sleep(10);
    runner.cancel();
    const result = await execution;
    expect(wasCancelled).equals(true);
    // Cancelling a run doesn't actually throw at the top level.
    // The action should fail, and have an appropriate error message.
    expect(result.actions[0].tasks[0].status).equal(dataform.TaskResult.ExecutionStatus.CANCELLED);
    expect(result.actions[0].tasks[0].errorMessage).to.match(/cancelled/);
  });

  suite("execute with bigquery labels", () => {
    test("should pass labels to executeTask", async () => {
      const executionOptions: Array<{ bigquery?: any }> = [];

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      const NEW_TEST_GRAPH = RUN_TEST_GRAPH;
      when(mockedDbAdapter.schemas(anything())).thenResolve(["schema1", "schema2"]);
      when(
        mockedDbAdapter.execute(NEW_TEST_GRAPH.actions![0].tasks![0].statement!, anything()),
      ).thenCall((statement: string, options: any) => {
        executionOptions.push(options);
        return Promise.resolve({
          rows: [],
          metadata: {
            bigquery: {
              jobId: "abc",
              totalBytesBilled: Long.fromNumber(0),
              totalBytesProcessed: Long.fromNumber(0),
            },
          },
        });
      });
      when(
        mockedDbAdapter.execute(RUN_TEST_GRAPH.actions![0].tasks![1].statement!, anything()),
      ).thenCall((statement: string, options: any) => {
        executionOptions.push(options);
        return Promise.resolve({ rows: [], metadata: {} });
      });
      when(
        mockedDbAdapter.execute(NEW_TEST_GRAPH.actions![1].tasks![0].statement!, anything()),
      ).thenCall((statement: string, options: any) => {
        executionOptions.push(options);
        return Promise.resolve({ rows: [], metadata: {} });
      });

      const mockDbAdapterInstance = instance(mockedDbAdapter);

      const labels = { env: "testing", team: "dataform" };
      const runner = new Runner(mockDbAdapterInstance, NEW_TEST_GRAPH, {
        bigquery: { labels },
      });

      const result = await runner.execute().result();
      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.SUCCESSFUL);

      // Verify that execute was called at least 3 times (for both tasks in first action and assertion)
      expect(executionOptions.length).to.equal(3);

      // Verify that at least some calls included labels in the options
      const callsWithLabels = executionOptions.filter(
        (opts) =>
          opts?.bigquery?.labels &&
          opts.bigquery.labels.env === "testing" &&
          opts.bigquery.labels.team === "dataform",
      );
      expect(callsWithLabels.length).to.equal(
        3,
        "Expected 3 execute calls to include the labels in options",
      );
    });

    test("should merge global and action-level labels", async () => {
      const executionOptions: Array<{ bigquery?: any }> = [];

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      const NEW_TEST_GRAPH = deepClone(dataform.ExecutionGraph, RUN_TEST_GRAPH);
      // Set action-level labels on the first action
      NEW_TEST_GRAPH.actions![0].actionDescriptor = {
        bigqueryLabels: { action_level: "specific_value" },
      };

      when(mockedDbAdapter.schemas(anything())).thenResolve(["schema1", "schema2"]);
      when(
        mockedDbAdapter.execute(NEW_TEST_GRAPH.actions![0].tasks![0].statement!, anything()),
      ).thenCall((statement: string, options: any) => {
        executionOptions.push(options);
        return Promise.resolve({
          rows: [],
          metadata: {
            bigquery: {
              jobId: "abc",
              totalBytesBilled: Long.fromNumber(0),
              totalBytesProcessed: Long.fromNumber(0),
            },
          },
        });
      });
      when(
        mockedDbAdapter.execute(RUN_TEST_GRAPH.actions![0].tasks![1].statement!, anything()),
      ).thenCall((statement: string, options: any) => {
        executionOptions.push(options);
        return Promise.resolve({ rows: [], metadata: {} });
      });
      when(
        mockedDbAdapter.execute(NEW_TEST_GRAPH.actions![1].tasks![0].statement!, anything()),
      ).thenCall((statement: string, options: any) => {
        executionOptions.push(options);
        return Promise.resolve({ rows: [], metadata: {} });
      });

      const mockDbAdapterInstance = instance(mockedDbAdapter);

      const globalLabels = { env: "testing", team: "dataform" };
      const runner = new Runner(mockDbAdapterInstance, NEW_TEST_GRAPH, {
        bigquery: { labels: globalLabels },
      });

      const result = await runner.execute().result();
      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.SUCCESSFUL);

      // Verify that execute was called 3 times
      expect(executionOptions.length).to.equal(3);

      // For the first two calls (action with both task types), verify merged labels
      const firstActionCalls = executionOptions.slice(0, 2);
      firstActionCalls.forEach((opts, index) => {
        expect(opts?.bigquery?.labels).to.not.equal(undefined);
        // Should have global labels
        expect(opts.bigquery.labels.env).to.equal(
          "testing",
          `Call ${index} should have global label 'env'`,
        );
        expect(opts.bigquery.labels.team).to.equal(
          "dataform",
          `Call ${index} should have global label 'team'`,
        );
        // Should have action-level label
        expect(opts.bigquery.labels.action_level).to.equal(
          "specific_value",
          `Call ${index} should have action-level label 'action_level'`,
        );
      });

      // For the second action (assertion), verify only global labels (no action-level labels)
      const assertionCall = executionOptions[2];
      expect(assertionCall?.bigquery?.labels).to.not.equal(undefined);
      expect(assertionCall.bigquery.labels.env).to.equal("testing");
      expect(assertionCall.bigquery.labels.team).to.equal("dataform");
      // This action doesn't have action-level labels
      expect(assertionCall.bigquery.labels.action_level).to.equal(undefined);
    });

    test("should pass actionDescriptor.jobLabels to executeTask", async () => {
      const executionOptions: Array<{ bigquery?: any }> = [];

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      const NEW_TEST_GRAPH = deepClone(dataform.ExecutionGraph, RUN_TEST_GRAPH);
      NEW_TEST_GRAPH.actions![0].actionDescriptor = {
        jobLabels: { env: "prod", cost_center: "analytics" },
      };

      when(mockedDbAdapter.schemas(anything())).thenResolve(["schema1", "schema2"]);
      when(
        mockedDbAdapter.execute(NEW_TEST_GRAPH.actions![0].tasks![0].statement!, anything()),
      ).thenCall((statement: string, options: any) => {
        executionOptions.push(options);
        return Promise.resolve({
          rows: [],
          metadata: {
            bigquery: {
              jobId: "abc",
              totalBytesBilled: Long.fromNumber(0),
              totalBytesProcessed: Long.fromNumber(0),
            },
          },
        });
      });
      when(
        mockedDbAdapter.execute(NEW_TEST_GRAPH.actions![0].tasks![1].statement!, anything()),
      ).thenCall((statement: string, options: any) => {
        executionOptions.push(options);
        return Promise.resolve({ rows: [], metadata: {} });
      });
      when(
        mockedDbAdapter.execute(NEW_TEST_GRAPH.actions![1].tasks![0].statement!, anything()),
      ).thenCall((statement: string, options: any) => {
        executionOptions.push(options);
        return Promise.resolve({ rows: [], metadata: {} });
      });

      const mockDbAdapterInstance = instance(mockedDbAdapter);

      const runner = new Runner(mockDbAdapterInstance, NEW_TEST_GRAPH, {
        bigquery: { labels: { env: "dev", team: "dataform" } },
      });

      const result = await runner.execute().result();
      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
      expect(executionOptions.length).to.equal(3);

      const firstActionCalls = executionOptions.slice(0, 2);
      firstActionCalls.forEach((opts) => {
        expect(opts?.bigquery?.labels).to.deep.equal({
          env: "dev",
          team: "dataform",
          cost_center: "analytics",
        });
      });

      const assertionCall = executionOptions[2];
      expect(assertionCall?.bigquery?.labels).to.deep.equal({
        env: "dev",
        team: "dataform",
      });
    });

    test("should pass testCase.actionDescriptor.jobLabels to unit test jobs", async () => {
      const executionOptions: Array<{ bigquery?: any }> = [];
      const mockedDbAdapter = mock(BigQueryDbAdapter);
      when(mockedDbAdapter.execute(anyString(), anything())).thenCall(
        (_statement: string, options: any) => {
          executionOptions.push(options);
          return Promise.resolve({
            rows: [{ col1: 1 }],
            metadata: {},
          });
        },
      );

      const mockDbAdapterInstance = instance(mockedDbAdapter);
      const results = await runTests(mockDbAdapterInstance, [
        {
          name: "labeled_test",
          testQuery: "SELECT 1 AS col1",
          expectedOutputQuery: "SELECT 1 AS col1",
          actionDescriptor: {
            jobLabels: {
              env: "prod",
              team: "analytics",
            },
          },
        },
      ]);

      expect(results).to.deep.equal([
        {
          name: "labeled_test",
          successful: true,
        },
      ]);
      expect(executionOptions.length).to.equal(2);
      executionOptions.forEach((opts) => {
        expect(opts?.bigquery?.labels).to.deep.equal({
          env: "prod",
          team: "analytics",
        });
      });
    });

    test("uses actionDescriptor.jobLabels instead of bigqueryLabels for jobs while executionOptions.bigquery.labels takes highest precedence", async () => {
      const executionOptions: Array<{ bigquery?: any }> = [];
      const setMetadataActionDescriptors: dataform.IActionDescriptor[] = [];

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      const NEW_TEST_GRAPH = deepClone(dataform.ExecutionGraph, RUN_TEST_GRAPH);
      NEW_TEST_GRAPH.actions![0].actionDescriptor = {
        bigqueryLabels: {
          shared_key: "from_bigquery_labels",
          table_only: "table_val",
        },
        jobLabels: {
          shared_key: "from_job_labels",
          job_only: "job_val",
          cli_override_key: "from_job_labels",
        },
      };

      when(mockedDbAdapter.schemas(anything())).thenResolve(["schema1", "schema2"]);
      when(
        mockedDbAdapter.execute(NEW_TEST_GRAPH.actions![0].tasks![0].statement!, anything()),
      ).thenCall((_statement: string, options: any) => {
        executionOptions.push(options);
        return Promise.resolve({
          rows: [],
          metadata: {
            bigquery: {
              jobId: "abc",
              totalBytesBilled: Long.fromNumber(0),
              totalBytesProcessed: Long.fromNumber(0),
            },
          },
        });
      });
      when(
        mockedDbAdapter.execute(NEW_TEST_GRAPH.actions![0].tasks![1].statement!, anything()),
      ).thenCall((_statement: string, options: any) => {
        executionOptions.push(options);
        return Promise.resolve({ rows: [], metadata: {} });
      });
      when(
        mockedDbAdapter.execute(NEW_TEST_GRAPH.actions![1].tasks![0].statement!, anything()),
      ).thenCall((_statement: string, options: any) => {
        executionOptions.push(options);
        return Promise.resolve({ rows: [], metadata: {} });
      });
      when(mockedDbAdapter.setMetadata(anything(), anything())).thenCall(
        (action: dataform.IExecutionAction) => {
          setMetadataActionDescriptors.push(action.actionDescriptor!);
          return Promise.resolve();
        },
      );

      const mockDbAdapterInstance = instance(mockedDbAdapter);
      const runner = new Runner(mockDbAdapterInstance, NEW_TEST_GRAPH, {
        bigquery: {
          labels: {
            cli_override_key: "from_execution_options",
            global_only: "global_val",
          },
        },
      });

      const result = await runner.execute().result();
      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.SUCCESSFUL);

      const firstActionCalls = executionOptions.slice(0, 2);
      firstActionCalls.forEach((opts) => {
        expect(opts?.bigquery?.labels).to.deep.equal({
          shared_key: "from_job_labels",
          job_only: "job_val",
          cli_override_key: "from_execution_options",
          global_only: "global_val",
        });
      });
      expect(setMetadataActionDescriptors.length).to.equal(1);
      expect(setMetadataActionDescriptors[0].bigqueryLabels).to.deep.equal({
        shared_key: "from_bigquery_labels",
        table_only: "table_val",
      });
    });

    test("doesn't set table metadata when the actionDescriptor only has jobLabels", async () => {
      const mockedDbAdapter = mock(BigQueryDbAdapter);
      const NEW_TEST_GRAPH = deepClone(dataform.ExecutionGraph, RUN_TEST_GRAPH);
      // As in a decoded graph, create() sets the unset columns and bigqueryLabels to [] and {}.
      NEW_TEST_GRAPH.actions![0].actionDescriptor = dataform.ActionDescriptor.create({
        jobLabels: { env: "prod" },
      });
      when(mockedDbAdapter.schemas(anything())).thenResolve(["schema1", "schema2"]);
      when(mockedDbAdapter.execute(anything(), anything())).thenResolve({ rows: [], metadata: {} });

      const runner = new Runner(instance(mockedDbAdapter), NEW_TEST_GRAPH);
      const result = await runner.execute().result();

      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
      verify(mockedDbAdapter.setMetadata(anything(), anything())).never();
    });

    test("resolveJobLabels falls back to bigqueryLabels when jobLabels is empty, and execution labels override them", () => {
      // Like in a decoded compiled graph, ActionDescriptor.create() sets the unset jobLabels map to {}.
      const actionDescriptor = dataform.ActionDescriptor.create({
        bigqueryLabels: { env: "from_table", table_only: "table_val" },
      });
      expect(actionDescriptor.jobLabels).to.deep.equal({});

      expect(resolveJobLabels(actionDescriptor)).to.deep.equal({
        env: "from_table",
        table_only: "table_val",
      });
      expect(resolveJobLabels(actionDescriptor, { env: "from_cli" })).to.deep.equal({
        env: "from_cli",
        table_only: "table_val",
      });
    });

    test("checkJobLabelLimit reports actions and unit tests whose jobs would get more than 64 labels", () => {
      const labels = (prefix: string, count: number) => {
        const result: { [key: string]: string } = {};
        for (let i = 0; i < count; i++) {
          result[`${prefix}_${i}`] = "v";
        }
        return result;
      };
      const action: dataform.IExecutionAction = {
        target: { database: "p", schema: "s", name: "t" },
        tasks: [{ type: "statement", statement: "SELECT 1" }],
        actionDescriptor: { jobLabels: labels("job", 32) },
      };
      const unitTest: dataform.ITest = {
        name: "my_test",
        actionDescriptor: { jobLabels: labels("job", 32) },
      };

      expect(checkJobLabelLimit([action], [unitTest], labels("cli", 32))).to.equal(undefined);
      expect(checkJobLabelLimit([action], [], labels("cli", 33))).to.equal(
        'Action "p.s.t" would run BigQuery jobs with 65 labels, but BigQuery allows at most 64.',
      );
      expect(checkJobLabelLimit([], [unitTest], labels("cli", 33))).to.equal(
        'Unit test "my_test" would run BigQuery jobs with 65 labels, but BigQuery allows at most 64.',
      );
      // Disabled actions run no jobs, so they aren't checked.
      expect(checkJobLabelLimit([{ ...action, tasks: [] }], [], labels("cli", 33))).to.equal(
        undefined,
      );
    });

    test("should let execution labels override testCase.actionDescriptor.jobLabels for unit test jobs", async () => {
      const executionOptions: Array<{ bigquery?: any }> = [];
      const mockedDbAdapter = mock(BigQueryDbAdapter);
      when(mockedDbAdapter.execute(anyString(), anything())).thenCall(
        (_statement: string, options: any) => {
          executionOptions.push(options);
          return Promise.resolve({ rows: [{ col1: 1 }], metadata: {} });
        },
      );

      const results = await runTests(
        instance(mockedDbAdapter),
        [
          {
            name: "labeled_test",
            testQuery: "SELECT 1 AS col1",
            expectedOutputQuery: "SELECT 1 AS col1",
            actionDescriptor: { jobLabels: { env: "prod", team: "analytics" } },
          },
        ],
        { env: "from_cli", run_id: "123" },
      );

      expect(results).to.deep.equal([{ name: "labeled_test", successful: true }]);
      expect(executionOptions.length).to.equal(2);
      executionOptions.forEach((opts) => {
        expect(opts?.bigquery?.labels).to.deep.equal({
          env: "from_cli",
          team: "analytics",
          run_id: "123",
        });
      });
    });
  });

  test("continues after setMetadata fails", async () => {
    const METADATA_TEST_GRAPH: dataform.IExecutionGraph = dataform.ExecutionGraph.create({
      projectConfig: {
        warehouse: "bigquery",
        defaultSchema: "foo",
        assertionSchema: "bar",
        defaultLocation: "US",
      },
      warehouseState: {
        tables: [],
      },
      actions: [
        {
          tasks: [
            {
              type: "statement",
              statement: "some statement",
            },
          ],
          type: "table",
          target: {
            schema: "schema1",
            name: "target1",
          },
          actionDescriptor: {
            description: "desc",
          },
          tableType: "table",
          dependencyTargets: [],
        },
      ],
    });
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    when(mockedDbAdapter.schemas(anything())).thenResolve(["schema1", "schema2"]);
    when(mockedDbAdapter.execute(anything(), anything())).thenResolve({
      rows: [],
      metadata: {},
    });
    when(mockedDbAdapter.setMetadata(anything(), anything())).thenReject(
      new Error("Error during setMetadata"),
    );

    const mockDbAdapterInstance = instance(mockedDbAdapter);

    const runner = new Runner(mockDbAdapterInstance, METADATA_TEST_GRAPH);

    expect(
      dataform.RunResult.create(cleanTiming(await runner.execute().result())).toJSON(),
    ).to.deep.equal({
      actions: [
        {
          status: "FAILED",
          target: {
            name: "target1",
            schema: "schema1",
          },
          tasks: [
            {
              compiledSql: "some statement",
              errorMessage: "Error setting metadata: Error during setMetadata",
              metadata: {},
              status: "FAILED",
            },
          ],
        },
      ],
      status: "FAILED",
    });
  });

  test("calls setMetadata for a table with only Knowledge Catalog metadata and drains writes after status", async () => {
    const METADATA_ONLY_GRAPH = dataform.ExecutionGraph.create({
      projectConfig: {
        warehouse: "bigquery",
        defaultDatabase: "database",
        defaultSchema: "foo",
        assertionSchema: "bar",
        defaultLocation: "US",
      },
      runConfig: {
        timeoutMillis: 100,
      },
      warehouseState: {
        tables: [],
      },
      actions: [
        {
          tasks: [{ type: "statement", statement: "some statement" }],
          type: "table",
          target: { schema: "schema1", name: "target1" },
          actionDescriptor: {
            metadata: { overview: "catalog overview" },
          },
          tableType: "table",
          dependencyTargets: [],
        },
      ],
    });
    const mockedDbAdapter = mock(BigQueryDbAdapter);
    when(mockedDbAdapter.schemas(anything())).thenResolve(["schema1"]);
    when(mockedDbAdapter.execute(anything(), anything())).thenResolve({
      rows: [],
      metadata: {},
    });
    when(mockedDbAdapter.setMetadata(anything(), anything())).thenResolve();
    when(mockedDbAdapter.drainMetadataWrites()).thenCall(async () => {
      // Wait longer than timeoutMillis to verify the execution timer was already cleared.
      await sleep(150);
    });

    const result = await new Runner(instance(mockedDbAdapter), METADATA_ONLY_GRAPH)
      .execute()
      .result();

    expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
    verify(mockedDbAdapter.setMetadata(anything(), anything())).once();
    verify(mockedDbAdapter.drainMetadataWrites()).once();
  });

  suite("target type reconciliation via BigQuery API", () => {
    const baseProjectConfig: dataform.IProjectConfig = {
      warehouse: "bigquery",
      defaultDatabase: "proj",
      defaultSchema: "ds",
      defaultLocation: "US",
    };

    test("deletes conflicting object via API before running SQL and logs delete_table step", async () => {
      const target = { database: "proj", schema: "ds", name: "model" };
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        warehouseState: { tables: [] },
        actions: [
          {
            type: "table",
            tableType: "table",
            target,
            tasks: [
              {
                type: "statement",
                statement: "create or replace table `proj.ds.model` as select 1",
              },
            ],
            dependencyTargets: [],
          },
        ],
      });

      const callOrder: string[] = [];
      const mockedDbAdapter = mock(BigQueryDbAdapter);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      when(mockedDbAdapter.table(anything())).thenCall(async () => {
        callOrder.push("table");
        return dataform.TableMetadata.create({
          target,
          type: dataform.TableMetadata.Type.MATERIALIZED_VIEW,
          bigquery: { rawType: "MATERIALIZED_VIEW" },
        });
      });
      when(mockedDbAdapter.deleteTable(anything(), anything())).thenCall(async () => {
        callOrder.push("deleteTable");
      });
      when(mockedDbAdapter.execute(anything(), anything())).thenCall(async () => {
        callOrder.push("execute");
        return { rows: [], metadata: {} };
      });

      const result = await new Runner(instance(mockedDbAdapter), graph).execute().result();

      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
      expect(callOrder).to.deep.equal(["table", "deleteTable", "execute"]);
      expect(result.actions[0].tasks.length).to.equal(2);
      expect(result.actions[0].tasks[0].type).to.equal(DELETE_TABLE_TASK_TYPE);
      expect(result.actions[0].tasks[0].status).to.equal(
        dataform.TaskResult.ExecutionStatus.SUCCESSFUL,
      );
      expect(result.actions[0].tasks[0].message).to.equal(
        "Deleted existing materialized view proj.ds.model to create table.",
      );
      expect(result.actions[0].tasks[1].status).to.equal(
        dataform.TaskResult.ExecutionStatus.SUCCESSFUL,
      );
      expect(result.actions[0].tasks[1].compiledSql).to.equal(
        "create or replace table `proj.ds.model` as select 1",
      );
    });

    test("does not delete when existing object has the same type (MV -> MV)", async () => {
      const target = { database: "proj", schema: "ds", name: "my_mv" };
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        warehouseState: { tables: [] },
        actions: [
          {
            type: "table",
            tableType: "view",
            materialized: true,
            target,
            tasks: [
              {
                type: "statement",
                statement: "create or replace materialized view `proj.ds.my_mv` as select 1",
              },
            ],
            dependencyTargets: [],
          },
        ],
      });

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      when(mockedDbAdapter.table(anything())).thenResolve(
        dataform.TableMetadata.create({
          target,
          type: dataform.TableMetadata.Type.MATERIALIZED_VIEW,
          bigquery: { rawType: "MATERIALIZED_VIEW" },
        }),
      );
      when(mockedDbAdapter.execute(anything(), anything())).thenResolve({ rows: [], metadata: {} });

      const result = await new Runner(instance(mockedDbAdapter), graph).execute().result();

      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
      verify(mockedDbAdapter.deleteTable(anything(), anything())).never();
      expect(result.actions[0].tasks.length).to.equal(1);
    });

    test("fails loudly without deleting or running SQL for unsupported existing types and skips dependents", async () => {
      const target = { database: "proj", schema: "ds", name: "ext_model" };
      const downstreamTarget = { database: "proj", schema: "ds", name: "downstream" };
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        warehouseState: { tables: [] },
        actions: [
          {
            type: "table",
            tableType: "table",
            target,
            tasks: [
              {
                type: "statement",
                statement: "create or replace table `proj.ds.ext_model` as select 1",
              },
            ],
            dependencyTargets: [],
          },
          {
            type: "table",
            tableType: "table",
            target: downstreamTarget,
            tasks: [
              {
                type: "statement",
                statement: "create or replace table `proj.ds.downstream` as select 1",
              },
            ],
            dependencyTargets: [target],
          },
        ],
      });

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      when(mockedDbAdapter.table(anything())).thenResolve(
        dataform.TableMetadata.create({
          target,
          type: dataform.TableMetadata.Type.EXTERNAL,
          bigquery: { rawType: "EXTERNAL" },
        }),
      );

      const result = await new Runner(instance(mockedDbAdapter), graph).execute().result();

      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.FAILED);
      verify(mockedDbAdapter.deleteTable(anything(), anything())).never();
      verify(mockedDbAdapter.execute(anything(), anything())).never();
      expect(result.actions[0].status).to.equal(dataform.ActionResult.ExecutionStatus.FAILED);
      expect(result.actions[0].tasks.length).to.equal(1);
      expect(result.actions[0].tasks[0].type).to.equal(undefined);
      expect(result.actions[0].tasks[0].errorMessage).to.include("proj.ds.ext_model");
      expect(result.actions[0].tasks[0].errorMessage).to.include("external table");
      expect(result.actions[0].tasks[0].errorMessage).to.include("Nothing was deleted.");
      expect(result.actions[1].status).to.equal(dataform.ActionResult.ExecutionStatus.SKIPPED);
    });

    test("fails without deleting when AoT incremental plan became stale mid-run", async () => {
      const target = { database: "proj", schema: "ds", name: "inc_model" };
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        warehouseState: {
          tables: [
            {
              target,
              type: dataform.TableMetadata.Type.TABLE,
            },
          ],
        },
        actions: [
          {
            type: "table",
            tableType: "incremental",
            target,
            tasks: [{ type: "statement", statement: "insert into `proj.ds.inc_model` select 1" }],
            dependencyTargets: [],
          },
        ],
      });

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      // Object changed from TABLE (at build time) to VIEW (at execution time).
      when(mockedDbAdapter.table(anything())).thenResolve(
        dataform.TableMetadata.create({
          target,
          type: dataform.TableMetadata.Type.VIEW,
          bigquery: { rawType: "VIEW" },
        }),
      );

      const result = await new Runner(instance(mockedDbAdapter), graph).execute().result();

      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.FAILED);
      verify(mockedDbAdapter.deleteTable(anything(), anything())).never();
      verify(mockedDbAdapter.execute(anything(), anything())).never();
      expect(result.actions[0].tasks[0].errorMessage).to.include("out of date");
      expect(result.actions[0].tasks[0].errorMessage).to.include("Nothing was deleted.");
    });

    test("dry-run never deletes, logs would-delete step, and validates via validation query keeping DDL in compiledSql", async () => {
      const target = { database: "proj", schema: "ds", name: "model" };
      const ddl = "create or replace table `proj.ds.model` as select 1 as a";
      const validationSql = "select 1 as a";
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        warehouseState: { tables: [] },
        actions: [
          {
            type: "table",
            tableType: "table",
            target,
            tasks: [{ type: "statement", statement: ddl }],
            dependencyTargets: [],
          },
        ],
      });

      const executedQueries: string[] = [];
      const mockedDbAdapter = mock(BigQueryDbAdapter);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      when(mockedDbAdapter.table(anything())).thenResolve(
        dataform.TableMetadata.create({
          target,
          type: dataform.TableMetadata.Type.MATERIALIZED_VIEW,
          bigquery: { rawType: "MATERIALIZED_VIEW" },
        }),
      );
      when(mockedDbAdapter.execute(anything(), anything())).thenCall(async (sql: string) => {
        executedQueries.push(sql);
        return {
          rows: [],
          metadata: {
            bigquery: {
              jobId: "dry-job-1",
              totalBytesProcessed: Long.fromNumber(1024),
              totalBytesBilled: Long.fromNumber(0),
            },
          },
        };
      });

      const validationQueries = new Map([[dryRunValidationQueryKey(target), validationSql]]);
      const result = await new Runner(instance(mockedDbAdapter), graph, {
        bigquery: { dryRun: true },
        dryRunValidationQueries: validationQueries,
      })
        .execute()
        .result();

      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
      verify(mockedDbAdapter.deleteTable(anything(), anything())).never();
      expect(executedQueries).to.deep.equal([validationSql]);
      expect(result.actions[0].tasks.length).to.equal(2);
      expect(result.actions[0].tasks[0].type).to.equal(DELETE_TABLE_TASK_TYPE);
      expect(result.actions[0].tasks[0].message).to.include(
        "Would delete existing materialized view",
      );
      expect(result.actions[0].tasks[1].compiledSql).to.equal(ddl);
      expect(result.actions[0].tasks[1].metadata?.bigquery?.jobId).to.equal("dry-job-1");
    });

    test("dry-run still fails loudly for unsupported existing types", async () => {
      const target = { database: "proj", schema: "ds", name: "snap" };
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        warehouseState: { tables: [] },
        actions: [
          {
            type: "table",
            tableType: "table",
            target,
            tasks: [
              {
                type: "statement",
                statement: "create or replace table `proj.ds.snap` as select 1",
              },
            ],
            dependencyTargets: [],
          },
        ],
      });

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      when(mockedDbAdapter.table(anything())).thenResolve(
        dataform.TableMetadata.create({
          target,
          type: dataform.TableMetadata.Type.SNAPSHOT,
          bigquery: { rawType: "SNAPSHOT" },
        }),
      );

      const result = await new Runner(instance(mockedDbAdapter), graph, {
        bigquery: { dryRun: true },
      })
        .execute()
        .result();

      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.FAILED);
      verify(mockedDbAdapter.deleteTable(anything(), anything())).never();
      verify(mockedDbAdapter.execute(anything(), anything())).never();
      expect(result.actions[0].tasks[0].errorMessage).to.include("table snapshot");
    });

    test("does not skip SQL task when resuming after delete_table step", async () => {
      const target = { database: "proj", schema: "ds", name: "resumed_model" };
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        warehouseState: { tables: [] },
        actions: [
          {
            type: "table",
            tableType: "table",
            target,
            tasks: [
              {
                type: "statement",
                statement: "create or replace table `proj.ds.resumed_model` as select 1",
              },
            ],
            dependencyTargets: [],
          },
        ],
      });

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      const runner = new Runner(instance(mockedDbAdapter), graph);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      when(mockedDbAdapter.table(anything())).thenResolve(
        dataform.TableMetadata.create({
          target,
          type: dataform.TableMetadata.Type.VIEW,
        }),
      );
      when(mockedDbAdapter.deleteTable(anything(), anything())).thenCall(async () => {
        runner.stop();
      });
      when(mockedDbAdapter.execute(anything(), anything())).thenResolve({ rows: [], metadata: {} });

      const stoppedResult = await runner.execute().result();
      expect(stoppedResult.actions[0].tasks.length).to.equal(1);
      expect(stoppedResult.actions[0].tasks[0].type).to.equal(DELETE_TABLE_TASK_TYPE);
      verify(mockedDbAdapter.execute(anything(), anything())).never();

      const resumedResult = await new Runner(instance(mockedDbAdapter), graph, {}, stoppedResult)
        .execute()
        .result();

      expect(resumedResult.status).to.equal(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
      verify(mockedDbAdapter.deleteTable(anything(), anything())).once();
      verify(mockedDbAdapter.execute(anything(), anything())).once();
      expect(resumedResult.actions[0].tasks.length).to.equal(2);
    });

    test("retries target cleanup when resuming a snapshot taken mid-delete", async () => {
      const target = { database: "proj", schema: "ds", name: "mid_delete_model" };
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        warehouseState: { tables: [] },
        actions: [
          {
            type: "table",
            tableType: "table",
            target,
            tasks: [
              {
                type: "statement",
                statement: "create or replace table `proj.ds.mid_delete_model` as select 1",
              },
            ],
            dependencyTargets: [],
          },
        ],
      });

      const midDeleteSnapshot: dataform.IRunResult = {
        status: dataform.RunResult.ExecutionStatus.RUNNING,
        actions: [
          {
            target,
            status: dataform.ActionResult.ExecutionStatus.RUNNING,
            tasks: [
              {
                type: DELETE_TABLE_TASK_TYPE,
                status: dataform.TaskResult.ExecutionStatus.RUNNING,
              },
            ],
          },
        ],
      };

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      when(mockedDbAdapter.table(anything())).thenResolve(
        dataform.TableMetadata.create({
          target,
          type: dataform.TableMetadata.Type.VIEW,
        }),
      );
      when(mockedDbAdapter.deleteTable(anything(), anything())).thenResolve();
      when(mockedDbAdapter.execute(anything(), anything())).thenResolve({ rows: [], metadata: {} });

      const resumedResult = await Runner.resume(instance(mockedDbAdapter), graph, midDeleteSnapshot)
        .execute()
        .result();

      expect(resumedResult.status).to.equal(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
      verify(mockedDbAdapter.table(anything())).once();
      verify(mockedDbAdapter.deleteTable(anything(), anything())).once();
      verify(mockedDbAdapter.execute(anything(), anything())).once();
      expect(resumedResult.actions[0].tasks.length).to.equal(2);
      expect(resumedResult.actions[0].tasks[0].type).to.equal(DELETE_TABLE_TASK_TYPE);
      expect(resumedResult.actions[0].tasks[0].status).to.equal(
        dataform.TaskResult.ExecutionStatus.SUCCESSFUL,
      );
      expect(resumedResult.actions[0].tasks[1].status).to.equal(
        dataform.TaskResult.ExecutionStatus.SUCCESSFUL,
      );
    });

    test("checks fresh table() before each action, not only initial warehouseState", async () => {
      const opTarget = { database: "proj", schema: "ds", name: "create_view_op" };
      const mvTarget = { database: "proj", schema: "ds", name: "target_mv" };
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        warehouseState: { tables: [] },
        actions: [
          {
            type: "operation",
            target: opTarget,
            tasks: [
              { type: "statement", statement: "create view `proj.ds.target_mv` as select 1" },
            ],
            dependencyTargets: [],
          },
          {
            type: "table",
            tableType: "view",
            materialized: true,
            target: mvTarget,
            tasks: [
              {
                type: "statement",
                statement: "create or replace materialized view `proj.ds.target_mv` as select 1",
              },
            ],
            dependencyTargets: [opTarget],
          },
        ],
      });

      let viewCreated = false;
      const mockedDbAdapter = mock(BigQueryDbAdapter);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      when(mockedDbAdapter.execute(anything(), anything())).thenCall(async (sql: string) => {
        if (sql.startsWith("create view")) {
          viewCreated = true;
        }
        return { rows: [], metadata: {} };
      });
      when(mockedDbAdapter.table(anything())).thenCall(async () =>
        viewCreated
          ? dataform.TableMetadata.create({
              target: mvTarget,
              type: dataform.TableMetadata.Type.VIEW,
            })
          : null,
      );
      when(mockedDbAdapter.deleteTable(anything(), anything())).thenResolve();

      const result = await new Runner(instance(mockedDbAdapter), graph).execute().result();

      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
      // Operation should not trigger table() check; MV action should see the view created mid-run and delete it.
      verify(mockedDbAdapter.table(anything())).once();
      verify(mockedDbAdapter.deleteTable(anything(), anything())).once();
    });

    test("fails action without running SQL when deleteTable throws", async () => {
      const target = { database: "proj", schema: "ds", name: "model" };
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        warehouseState: { tables: [] },
        actions: [
          {
            type: "table",
            tableType: "table",
            target,
            tasks: [
              {
                type: "statement",
                statement: "create or replace table `proj.ds.model` as select 1",
              },
            ],
            dependencyTargets: [],
          },
        ],
      });

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      when(mockedDbAdapter.table(anything())).thenResolve(
        dataform.TableMetadata.create({ target, type: dataform.TableMetadata.Type.VIEW }),
      );
      when(mockedDbAdapter.deleteTable(anything(), anything())).thenReject(
        new Error("Access Denied: bigquery.tables.delete"),
      );

      const result = await new Runner(instance(mockedDbAdapter), graph).execute().result();

      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.FAILED);
      verify(mockedDbAdapter.execute(anything(), anything())).never();
      expect(result.actions[0].tasks.length).to.equal(1);
      expect(result.actions[0].tasks[0].type).to.equal(DELETE_TABLE_TASK_TYPE);
      expect(result.actions[0].tasks[0].status).to.equal(
        dataform.TaskResult.ExecutionStatus.FAILED,
      );
      expect(result.actions[0].tasks[0].errorMessage).to.include("Access Denied");
    });

    test("fails action without deleting or running SQL when table() throws", async () => {
      const target = { database: "proj", schema: "ds", name: "model" };
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        warehouseState: { tables: [] },
        actions: [
          {
            type: "table",
            tableType: "table",
            target,
            tasks: [
              {
                type: "statement",
                statement: "create or replace table `proj.ds.model` as select 1",
              },
            ],
            dependencyTargets: [],
          },
        ],
      });

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      when(mockedDbAdapter.table(anything())).thenReject(
        new Error("Access Denied: bigquery.tables.get"),
      );

      const result = await new Runner(instance(mockedDbAdapter), graph).execute().result();

      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.FAILED);
      verify(mockedDbAdapter.deleteTable(anything(), anything())).never();
      verify(mockedDbAdapter.execute(anything(), anything())).never();
      expect(result.actions[0].tasks.length).to.equal(1);
      expect(result.actions[0].tasks[0].type).to.equal(undefined);
      expect(result.actions[0].tasks[0].errorMessage).to.include("Access Denied");
    });

    test("allows mid-run type change on AoT incremental when fullRefresh and overrideProtected are both set", async () => {
      const target = { database: "proj", schema: "ds", name: "inc_full_refresh_override" };
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        runConfig: { fullRefresh: true, overrideProtected: true },
        warehouseState: {
          tables: [{ target, type: dataform.TableMetadata.Type.TABLE }],
        },
        actions: [
          {
            type: "table",
            tableType: "incremental",
            target,
            tasks: [
              {
                type: "statement",
                statement:
                  "create or replace table `proj.ds.inc_full_refresh_override` as select 1",
              },
            ],
            dependencyTargets: [],
          },
        ],
      });

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      when(mockedDbAdapter.table(anything())).thenResolve(
        dataform.TableMetadata.create({ target, type: dataform.TableMetadata.Type.VIEW }),
      );
      when(mockedDbAdapter.deleteTable(anything(), anything())).thenResolve();
      when(mockedDbAdapter.execute(anything(), anything())).thenResolve({ rows: [], metadata: {} });

      const result = await new Runner(instance(mockedDbAdapter), graph).execute().result();

      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.SUCCESSFUL);
      verify(mockedDbAdapter.deleteTable(anything(), anything())).once();
      verify(mockedDbAdapter.execute(anything(), anything())).once();
    });

    test("keeps stale-plan guard on AoT incremental when fullRefresh is set without overrideProtected", async () => {
      const target = { database: "proj", schema: "ds", name: "inc_full_refresh_only" };
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        runConfig: { fullRefresh: true },
        warehouseState: {
          tables: [{ target, type: dataform.TableMetadata.Type.TABLE }],
        },
        actions: [
          {
            type: "table",
            tableType: "incremental",
            target,
            tasks: [
              {
                type: "statement",
                statement: "insert into `proj.ds.inc_full_refresh_only` select 1",
              },
            ],
            dependencyTargets: [],
          },
        ],
      });

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      when(mockedDbAdapter.table(anything())).thenResolve(
        dataform.TableMetadata.create({ target, type: dataform.TableMetadata.Type.VIEW }),
      );

      const result = await new Runner(instance(mockedDbAdapter), graph).execute().result();

      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.FAILED);
      verify(mockedDbAdapter.deleteTable(anything(), anything())).never();
      verify(mockedDbAdapter.execute(anything(), anything())).never();
      expect(result.actions[0].tasks[0].errorMessage).to.include("out of date");
      expect(result.actions[0].tasks[0].errorMessage).to.include("Nothing was deleted.");
    });

    test("reports CANCELLED when table() rejects after cancellation", async () => {
      const target = { database: "proj", schema: "ds", name: "cancel_on_table" };
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        warehouseState: { tables: [] },
        actions: [
          {
            type: "table",
            tableType: "table",
            target,
            tasks: [
              {
                type: "statement",
                statement: "create or replace table `proj.ds.cancel_on_table` as select 1",
              },
            ],
            dependencyTargets: [],
          },
        ],
      });

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      const runner = new Runner(instance(mockedDbAdapter), graph);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      when(mockedDbAdapter.table(anything())).thenCall(async () => {
        runner.cancel();
        throw new Error("request aborted");
      });

      const result = await runner.execute().result();

      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.CANCELLED);
      expect(result.actions[0].status).to.equal(dataform.ActionResult.ExecutionStatus.CANCELLED);
      expect(result.actions[0].tasks.length).to.equal(1);
      expect(result.actions[0].tasks[0].status).to.equal(
        dataform.TaskResult.ExecutionStatus.CANCELLED,
      );
      verify(mockedDbAdapter.deleteTable(anything(), anything())).never();
      verify(mockedDbAdapter.execute(anything(), anything())).never();
    });

    test("reports CANCELLED when deleteTable() rejects after cancellation", async () => {
      const target = { database: "proj", schema: "ds", name: "cancel_on_delete" };
      const graph = dataform.ExecutionGraph.create({
        projectConfig: baseProjectConfig,
        warehouseState: { tables: [] },
        actions: [
          {
            type: "table",
            tableType: "table",
            target,
            tasks: [
              {
                type: "statement",
                statement: "create or replace table `proj.ds.cancel_on_delete` as select 1",
              },
            ],
            dependencyTargets: [],
          },
        ],
      });

      const mockedDbAdapter = mock(BigQueryDbAdapter);
      const runner = new Runner(instance(mockedDbAdapter), graph);
      when(mockedDbAdapter.schemas(anything())).thenResolve(["ds"]);
      when(mockedDbAdapter.table(anything())).thenResolve(
        dataform.TableMetadata.create({ target, type: dataform.TableMetadata.Type.VIEW }),
      );
      when(mockedDbAdapter.deleteTable(anything(), anything())).thenCall(async () => {
        runner.cancel();
        throw new Error("request aborted");
      });

      const result = await runner.execute().result();

      expect(result.status).to.equal(dataform.RunResult.ExecutionStatus.CANCELLED);
      expect(result.actions[0].status).to.equal(dataform.ActionResult.ExecutionStatus.CANCELLED);
      expect(result.actions[0].tasks.length).to.equal(1);
      expect(result.actions[0].tasks[0].type).to.equal(DELETE_TABLE_TASK_TYPE);
      expect(result.actions[0].tasks[0].status).to.equal(
        dataform.TaskResult.ExecutionStatus.CANCELLED,
      );
      verify(mockedDbAdapter.execute(anything(), anything())).never();
    });
  });
});

function cleanTiming(runResult: dataform.IRunResult) {
  const newRunResult = dataform.RunResult.create(runResult);
  delete newRunResult.timing;
  newRunResult.actions.forEach((actionResult) => {
    delete actionResult.timing;
    actionResult.tasks.forEach((taskResult) => {
      delete taskResult.timing;
    });
  });
  return newRunResult;
}
