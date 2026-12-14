import EventEmitter from "events";

import { buildCatalogAspects } from "df/cli/api/catalog/request_builder";
import { JitCompileChildProcess, JitCompiler } from "df/cli/api/commands/jit/compiler";
import {
  decideTargetCleanup,
  DELETE_TABLE_TASK_TYPE,
  targetTypeOf,
  typeLabel,
} from "df/cli/api/commands/target_type";
import * as dbadapters from "df/cli/api/dbadapters";
import {
  hasBigQueryTableMetadata,
  IBigQueryExecutionOptions,
} from "df/cli/api/dbadapters/bigquery";
import { ExecutionSql } from "df/cli/api/dbadapters/execution_sql";
import { LineageEmitter } from "df/cli/api/lineage/emitter";
import {
  actionDryRunValidationQuery,
  dryRunValidationQueryKey,
} from "df/cli/api/utils/dry_run_validation";
import { mapErrorPositions } from "df/cli/api/utils/error_parsing";
import {
  CREATE_SCHEMA_WRAPPER_LINE_OFFSET,
  wrapWithCreateSchemaIfNotExists,
} from "df/cli/api/utils/query_transforms";
import { isLakehouseTarget, targetIdentityKey } from "df/cli/api/utils/targets";
import { Timer } from "df/cli/api/utils/timer";
import { Flags } from "df/common/flags";
import { retry } from "df/common/promises";
import { deepClone } from "df/common/protos";
import { targetAsReadableString } from "df/core/targets";
import { version } from "df/core/version";
import { dataform } from "df/protos/ts";

const CANCEL_EVENT = "jobCancel";
const flags = {
  runnerNotificationPeriodMillis: Flags.number("runner-notification-period-millis", 5000),
};

const isSuccessfulAction = (actionResult: dataform.IActionResult) =>
  actionResult.status === dataform.ActionResult.ExecutionStatus.SUCCESSFUL ||
  actionResult.status === dataform.ActionResult.ExecutionStatus.DISABLED;

export interface IExecutedAction {
  executionAction: dataform.IExecutionAction;
  actionResult: dataform.IActionResult;
}

export interface IExecutionOptions {
  /**
   * Directory JiT compilation runs in; `@dataform/core` is loaded from its `node_modules`. Use the
   * compilation environment's directory (see `compileForRun`) so JiT uses the same core.
   */
  projectDir?: string;
  bigquery?: {
    jobPrefix?: string;
    actionRetryLimit?: number;
    dryRun?: boolean;
    labels?: { [label: string]: string };
  };
  jitCompiler?: JitCompiler;
  /**
   * The `@dataform/core` version that compiled the project (`CompiledGraph.dataformCoreVersion`).
   * JiT compilation must use the same version.
   */
  expectedCoreVersion?: string;
  lineageEmitter?: LineageEmitter;
  dryRunValidationQueries?: Map<string, string>;
}

export type CancelReason = "timeout" | "user" | "cancellation";

/** The maximum number of labels that BigQuery allows on a job. */
export const MAX_BIGQUERY_JOB_LABELS = 64;

/**
 * Returns the labels to set on the BigQuery jobs of an action or unit test: its job labels, or its
 * table's `bigqueryLabels` if it has no job labels, overridden by `executionLabels` (for example,
 * `--job-labels`).
 */
export function resolveJobLabels(
  actionDescriptor: dataform.IActionDescriptor | null | undefined,
  executionLabels?: { [label: string]: string } | null,
): { [label: string]: string } {
  const jobLabels = actionDescriptor?.jobLabels;
  // Decoded compiled graphs set unset maps to {}, so check for emptiness rather than presence.
  const actionLabels =
    jobLabels && Object.keys(jobLabels).length > 0 ? jobLabels : actionDescriptor?.bigqueryLabels;
  return { ...(actionLabels || {}), ...(executionLabels || {}) };
}

/**
 * Returns an error message if any of the given actions or unit tests would run BigQuery jobs with
 * more labels than BigQuery allows, or undefined if none would.
 */
export function checkJobLabelLimit(
  actions: dataform.IExecutionAction[],
  tests: dataform.ITest[],
  executionLabels?: { [label: string]: string } | null,
): string | undefined {
  const labelledItems = [
    // Like the runner, treat actions with no tasks and no JiT code as disabled: they run no jobs.
    ...actions
      .filter((action) => action.tasks?.length || action.jitCode)
      .map((action) => ({
        description: `Action "${targetAsReadableString(action.target)}"`,
        actionDescriptor: action.actionDescriptor,
      })),
    ...tests.map((testCase) => ({
      description: `Unit test "${testCase.name}"`,
      actionDescriptor: testCase.actionDescriptor,
    })),
  ];
  for (const { description, actionDescriptor } of labelledItems) {
    const labelCount = Object.keys(resolveJobLabels(actionDescriptor, executionLabels)).length;
    if (labelCount > MAX_BIGQUERY_JOB_LABELS) {
      return (
        `${description} would run BigQuery jobs with ${labelCount} labels, but BigQuery allows at ` +
        `most ${MAX_BIGQUERY_JOB_LABELS}.`
      );
    }
  }
  return undefined;
}

/**
 * Returns whether `setMetadata` has anything to apply to the table: a description, column
 * descriptions, table labels, or Knowledge Catalog metadata. Other `actionDescriptor` fields,
 * such as `jobLabels`, only affect BigQuery jobs, so they don't need a table metadata update.
 */
function hasTableMetadata(
  actionDescriptor: dataform.IActionDescriptor | null | undefined,
): boolean {
  return (
    hasBigQueryTableMetadata(actionDescriptor) || !!buildCatalogAspects(actionDescriptor?.metadata)
  );
}
/**
 * Whether the action writes to its target, so that the target dataset must exist. Operations only
 * do if they're declared with `hasOutput: true`; otherwise their target is just a name, and their
 * SQL may write anywhere (or nowhere), so their target dataset is not created.
 */
function writesToTarget(action: dataform.IExecutionAction): boolean {
  return action.type !== "operation" || !!action.hasOutput;
}

const STRANDED_ACTION_ERROR_MESSAGE =
  "Action did not run: it is part of a dependency cycle, or depends on an action that is.";

/**
 * Returns the task results of an action that is skipped before it starts: one per task, with
 * `errorMessage` on the first. An action with no tasks (for example, a JiT action that hasn't been
 * compiled yet) gets a single result if there is a message to carry, and none otherwise.
 */
function skippedTaskResults(
  action: dataform.IExecutionAction,
  errorMessage?: string,
): dataform.ITaskResult[] {
  const status = dataform.TaskResult.ExecutionStatus.SKIPPED;
  if (!action.tasks?.length) {
    return errorMessage ? [{ status, errorMessage }] : [];
  }
  return action.tasks.map((_, i) =>
    i === 0 && errorMessage ? { status, errorMessage } : { status },
  );
}

interface IDryRunValidation {
  query: string;
  skipPrimary?: boolean;
  lineOffset: number;
}

/** A target dataset that doesn't exist yet. */
interface IMissingSchema {
  // Unset if the action's target has no database and there's no default database, in which case
  // BigQuery uses the project of the credentials.
  database: string | undefined;
  schema: string;
}

export function run(
  dbadapter: dbadapters.IDbAdapter,
  graph: dataform.IExecutionGraph,
  executionOptions: IExecutionOptions = {},
  partiallyExecutedRunResult: dataform.IRunResult = {},
  runnerNotificationPeriodMillis: number = flags.runnerNotificationPeriodMillis.get(),
): Runner {
  return new Runner(
    dbadapter,
    graph,
    executionOptions,
    partiallyExecutedRunResult,
    runnerNotificationPeriodMillis,
  ).execute();
}

export class Runner {
  public static create(
    dbadapter: dbadapters.IDbAdapter,
    graph: dataform.IExecutionGraph,
    options: IExecutionOptions = {},
    runnerNotificationPeriodMillis: number = flags.runnerNotificationPeriodMillis.get(),
  ): Runner {
    return new Runner(dbadapter, graph, options, {}, runnerNotificationPeriodMillis);
  }

  public static resume(
    dbadapter: dbadapters.IDbAdapter,
    graph: dataform.IExecutionGraph,
    runResult: dataform.IRunResult,
    runnerNotificationPeriodMillis: number = flags.runnerNotificationPeriodMillis.get(),
  ): Runner {
    return new Runner(dbadapter, graph, {}, runResult, runnerNotificationPeriodMillis);
  }

  private readonly warehouseStateByTarget: Map<string, dataform.ITableMetadata>;
  private readonly executionSql: ExecutionSql;
  private readonly executionOptions: IExecutionOptions;

  private readonly allActionTargets: Set<string>;
  private readonly runResult: dataform.IRunResult;
  private readonly changeListeners: Array<(graph: dataform.IRunResult) => void> = [];
  private readonly eEmitter: EventEmitter;
  private executedActionTargets: Set<string>;
  private successfullyExecutedActionTargets: Set<string>;
  private pendingActions: dataform.IExecutionAction[];
  private lastNotificationTimestampMillis = 0;
  private stopped = false;
  private cancelled = false;
  private timeout: NodeJS.Timeout;
  private timedOut = false;
  private skipReason: string = "";
  private executionTask: Promise<dataform.IRunResult>;
  private missingSchemas = new Map<string, IMissingSchema>();
  private schemaCreations = new Map<string, Promise<void>>();
  private jitDryRunValidationQueries = new Map<string, string>();

  constructor(
    private readonly dbadapter: dbadapters.IDbAdapter,
    private readonly graph: dataform.IExecutionGraph,
    executionOptions: IExecutionOptions = {},
    partiallyExecutedRunResult: dataform.IRunResult = {},
    private readonly runnerNotificationPeriodMillis: number = flags.runnerNotificationPeriodMillis.get(),
  ) {
    this.executionOptions = { projectDir: ".", ...executionOptions };
    this.runResult = {
      actions: [],
      ...partiallyExecutedRunResult,
    };

    if (!this.executionOptions.jitCompiler) {
      this.executionOptions.jitCompiler = JitCompileChildProcess.compile;
    }
    this.executionSql = new ExecutionSql(graph.projectConfig, version);
    this.allActionTargets = new Set<string>(
      graph.actions.map((action) => targetIdentityKey(action.target)),
    );
    this.warehouseStateByTarget = new Map<string, dataform.ITableMetadata>();
    graph.warehouseState.tables?.forEach((tableMetadata) =>
      this.warehouseStateByTarget.set(targetIdentityKey(tableMetadata.target), tableMetadata),
    );
    this.executedActionTargets = new Set(
      this.runResult.actions
        .filter((action) => action.status !== dataform.ActionResult.ExecutionStatus.RUNNING)
        .map((action) => targetIdentityKey(action.target)),
    );
    this.successfullyExecutedActionTargets = new Set<string>(
      this.runResult.actions
        .filter(isSuccessfulAction)
        .map((action) => targetIdentityKey(action.target)),
    );
    this.pendingActions = graph.actions.filter(
      (action) => !this.executedActionTargets.has(targetIdentityKey(action.target)),
    );
    this.eEmitter = new EventEmitter();
    // There could feasibly be thousands of listeners to this, 0 makes the limit infinite.
    this.eEmitter.setMaxListeners(0);
  }

  public onChange(listener: (graph: dataform.IRunResult) => void): Runner {
    this.changeListeners.push(listener);
    return this;
  }

  public execute(): this {
    if (this.executionTask !== undefined) {
      throw new Error("Executor already started.");
    }
    this.executionTask = this.executeGraph();
    if (!!this.graph.runConfig && !!this.graph.runConfig.timeoutMillis) {
      const now = Date.now();
      const runStartMillis = this.runResult.timing?.startTimeMillis?.toNumber?.() || now;
      const elapsedTimeMillis = now - runStartMillis;
      const timeoutMillis = this.graph.runConfig.timeoutMillis - elapsedTimeMillis;
      this.timeout = setTimeout(() => {
        this.timedOut = true;
        this.cancel("timeout");
      }, timeoutMillis);
    }
    return this;
  }

  public stop() {
    this.stopped = true;
  }

  public cancel(reason: CancelReason = "user") {
    if (!this.skipReason) {
      switch (reason) {
        case "timeout":
          this.skipReason = this.graph.runConfig?.timeoutMillis
            ? `Run timed out after ${this.graph.runConfig.timeoutMillis / 1000} seconds`
            : "Run timed out";
          break;
        case "user":
          this.skipReason = "Run cancelled";
          break;
        case "cancellation":
          this.skipReason = "Run cancelled before action started";
          break;
      }
    }
    this.cancelled = true;
    this.eEmitter.emit(CANCEL_EVENT, undefined, undefined);
  }

  public async result(): Promise<dataform.IRunResult> {
    try {
      return await this.executionTask;
    } finally {
      if (!!this.timeout) {
        clearTimeout(this.timeout);
      }
    }
  }

  private notifyListeners() {
    if (Date.now() - this.runnerNotificationPeriodMillis < this.lastNotificationTimestampMillis) {
      return;
    }
    const runResultClone = deepClone(dataform.RunResult, this.runResult);
    this.lastNotificationTimestampMillis = Date.now();
    this.changeListeners.forEach((listener) => listener(runResultClone));
  }

  private async executeGraph() {
    const timer = Timer.start(this.runResult.timing);

    this.runResult.status = dataform.RunResult.ExecutionStatus.RUNNING;
    this.runResult.timing = timer.current();
    this.notifyListeners();

    this.missingSchemas = await this.findMissingSchemas();

    // Recursively execute all actions as they become executable.
    await this.executeAllActionsReadyForExecution();

    if (this.stopped) {
      return this.runResult;
    }

    // A timed out run is cancelled too.
    if (!this.cancelled) {
      this.failStrandedActions();
    }

    this.runResult.timing = timer.end();
    this.runResult.status = dataform.RunResult.ExecutionStatus.SUCCESSFUL;
    if (this.timedOut) {
      this.runResult.status = dataform.RunResult.ExecutionStatus.TIMED_OUT;
    } else if (this.cancelled) {
      this.runResult.status = dataform.RunResult.ExecutionStatus.CANCELLED;
    } else if (
      this.runResult.actions.some(
        (action) => action.status === dataform.ActionResult.ExecutionStatus.FAILED,
      )
    ) {
      this.runResult.status = dataform.RunResult.ExecutionStatus.FAILED;
    }

    if (this.timeout) {
      clearTimeout(this.timeout);
      this.timeout = undefined;
    }
    await this.dbadapter.drainMetadataWrites?.();

    return this.runResult;
  }

  /**
   * Fails the actions that never became executable or skippable. Compilation rejects dependency
   * cycles, so this only happens for execution graphs that were built by hand. Without it such a
   * run would report success while leaving these actions out of the result.
   */
  private failStrandedActions() {
    if (this.pendingActions.length === 0) {
      return;
    }
    const strandedActions = this.pendingActions;
    this.pendingActions = [];
    strandedActions.forEach((strandedAction) => {
      this.runResult.actions.push({
        target: strandedAction.target,
        status: dataform.ActionResult.ExecutionStatus.FAILED,
        tasks: [
          {
            status: dataform.TaskResult.ExecutionStatus.FAILED,
            errorMessage: STRANDED_ACTION_ERROR_MESSAGE,
          },
        ],
      });
    });
    this.notifyListeners();
  }

  /**
   * Returns the datasets required by pending actions that don't exist yet, keyed by `schemaKey()`.
   */
  private async findMissingSchemas(): Promise<Map<string, IMissingSchema>> {
    // Work out all the schemas we are going to need.
    const databaseSchemas = new Map<string | undefined, Set<string>>();
    this.pendingActions
      .filter((action) => action.tasks?.length > 0 || !!action.jitCode)
      .forEach((action) => {
        const dataset = this.actionDatasetToCreate(action);
        if (!dataset) {
          return;
        }
        if (!databaseSchemas.has(dataset.database)) {
          databaseSchemas.set(dataset.database, new Set<string>());
        }
        databaseSchemas.get(dataset.database).add(dataset.schema);
      });

    // Find all nonexistent schemas.
    const missingSchemas = new Map<string, IMissingSchema>();
    await Promise.all(
      Array.from(databaseSchemas.entries()).map(async ([database, schemas]) => {
        const existingSchemas = new Set(await this.dbadapter.schemas(database));
        Array.from(schemas)
          .filter((schema) => !existingSchemas.has(schema))
          .forEach((schema) =>
            missingSchemas.set(this.schemaKey({ database, schema }), { database, schema }),
          );
      }),
    );
    return missingSchemas;
  }

  /**
   * Returns the BigQuery dataset that must exist before `action` runs, or null if none is needed.
   * Standard actions need their own target dataset; incremental Lakehouse actions with
   * `onSchemaChange` (`FAIL`, `EXTEND`, or `SYNCHRONIZE`) may write a temporary schema-inspection
   * table to the project's `defaultDataset` (with suffixes). Other Lakehouse actions write only to
   * `catalog.namespace`, which cannot be created via CREATE SCHEMA; it must exist before the run.
   */
  private actionDatasetToCreate(action: dataform.IExecutionAction): IMissingSchema | null {
    if (!action.target?.schema || !writesToTarget(action)) {
      return null;
    }
    if (isLakehouseTarget(action.target)) {
      const onSchemaChange = action.onSchemaChange ?? dataform.OnSchemaChange.IGNORE;
      return action.tableType === "incremental" && onSchemaChange !== dataform.OnSchemaChange.IGNORE
        ? this.executionSql.lakehouseScratchDataset()
        : null;
    }
    return {
      database: this.targetDatabase(action.target),
      schema: action.target.schema,
    };
  }

  private targetDatabase(target: dataform.ITarget): string | undefined {
    // Either may be unset (e.g. no defaultProject in workflow_settings.yaml, or older versions of
    // dataform), in which case BigQuery uses the project of the credentials.
    return target.database || this.graph.projectConfig?.defaultDatabase || undefined;
  }

  private schemaKey(schema: IMissingSchema): string {
    return `${schema.database}.${schema.schema}`;
  }

  private async executeAllActionsReadyForExecution() {
    if (this.stopped) {
      return;
    }

    // If the run has been cancelled, cancel all pending actions.
    if (this.cancelled) {
      const allPendingActions = this.pendingActions;
      this.pendingActions = [];
      const skipErrorMessage = this.skipReason || "Run cancelled before action started";
      allPendingActions.forEach((pendingAction) => {
        this.runResult.actions.push({
          target: pendingAction.target,
          status: dataform.ActionResult.ExecutionStatus.SKIPPED,
          tasks: skippedTaskResults(pendingAction, skipErrorMessage),
        });
      });
      this.notifyListeners();
      return;
    }

    const executableActions = [];
    const skippableActions = [];
    const stillPendingActions = [];
    for (const pendingAction of this.pendingActions) {
      if (
        // An action is executable if all dependencies either: do not exist in the graph, or
        // have executed successfully.
        pendingAction.dependencyTargets.every(
          (dependency) =>
            !this.allActionTargets.has(targetIdentityKey(dependency)) ||
            this.successfullyExecutedActionTargets.has(targetIdentityKey(dependency)),
        )
      ) {
        executableActions.push(pendingAction);
      } else if (
        // An action is skippable if it is not executable and all dependencies either: do not
        // exist in the graph, or have completed execution.
        pendingAction.dependencyTargets.every(
          (dependency) =>
            !this.allActionTargets.has(targetIdentityKey(dependency)) ||
            this.executedActionTargets.has(targetIdentityKey(dependency)),
        )
      ) {
        skippableActions.push(pendingAction);
      } else {
        // Otherwise, the action is still pending.
        stillPendingActions.push(pendingAction);
      }
    }
    this.pendingActions = stillPendingActions;

    await Promise.all([
      (async () => {
        skippableActions.forEach((skippableAction) => {
          this.runResult.actions.push({
            target: skippableAction.target,
            status: dataform.ActionResult.ExecutionStatus.SKIPPED,
            tasks: skippedTaskResults(skippableAction),
          });
          // A skipped action has completed too, so that the actions depending on it are skipped
          // in turn rather than left pending forever.
          this.executedActionTargets.add(targetIdentityKey(skippableAction.target));
        });
        if (skippableActions.length > 0) {
          this.notifyListeners();
          await this.executeAllActionsReadyForExecution();
        }
      })(),
      Promise.all(
        executableActions.map(async (executableAction) => {
          const actionResult = await this.executeAction(executableAction);
          this.executedActionTargets.add(targetIdentityKey(executableAction.target));
          if (isSuccessfulAction(actionResult)) {
            this.successfullyExecutedActionTargets.add(targetIdentityKey(executableAction.target));
          }
          await this.executeAllActionsReadyForExecution();
        }),
      ),
    ]);
  }

  private getBigQueryExecutionOptions(
    action: dataform.IExecutionAction,
  ): IBigQueryExecutionOptions {
    return {
      dryRun: this.executionOptions.bigquery?.dryRun,
      jobPrefix: this.executionOptions.bigquery?.jobPrefix,
      labels: resolveJobLabels(action.actionDescriptor, this.executionOptions.bigquery?.labels),
      actionRetryLimit: this.executionOptions.bigquery?.actionRetryLimit,
      location: this.graph.projectConfig?.defaultLocation || undefined,
      reservation:
        action.actionDescriptor?.reservation || this.graph.projectConfig?.defaultReservation,
    };
  }

  private async executeAction(action: dataform.IExecutionAction): Promise<dataform.IActionResult> {
    let actionResult: dataform.IActionResult = {
      target: action.target,
      tasks: [],
    };

    if (!action.tasks?.length && !action.jitCode) {
      actionResult.status = dataform.ActionResult.ExecutionStatus.DISABLED;
      this.runResult.actions.push(actionResult);
      this.notifyListeners();
      return actionResult;
    }

    const actionKey = targetIdentityKey(action.target);
    const resumedActionResult = this.runResult.actions.find(
      (existingActionResult) => targetIdentityKey(existingActionResult.target) === actionKey,
    );
    if (resumedActionResult) {
      actionResult = resumedActionResult;
    } else {
      this.runResult.actions.push(actionResult);
    }
    actionResult.status = dataform.ActionResult.ExecutionStatus.RUNNING;
    const timer = Timer.start(resumedActionResult?.timing);
    actionResult.timing = timer.current();
    if (this.executionOptions.lineageEmitter) {
      this.executionOptions.lineageEmitter.emitForAction(action, actionResult);
    }
    this.notifyListeners();

    let existingFromJit: dataform.ITableMetadata | null | undefined;
    if (action.jitCode) {
      try {
        existingFromJit = await this.compileJitAction(action, this.dbadapter);
      } catch (e) {
        actionResult.status = dataform.ActionResult.ExecutionStatus.FAILED;
        actionResult.tasks.push({
          status: dataform.TaskResult.ExecutionStatus.FAILED,
          errorMessage: `JiT compilation error: ${e?.message || String(e)}`,
        });
        actionResult.timing = timer.end();
        if (this.executionOptions.lineageEmitter) {
          this.executionOptions.lineageEmitter.emitForAction(action, actionResult);
        }
        this.notifyListeners();
        return actionResult;
      }
    }

    try {
      const { ready, dryRunTypeConflict } = await this.prepareTarget(
        action,
        actionResult,
        existingFromJit,
      );
      if (!ready) {
        actionResult.status = dataform.ActionResult.ExecutionStatus.FAILED;
      }
      // Results of API steps (e.g. delete_table) have no counterpart in action.tasks.
      const sqlTasksDone = actionResult.tasks.filter(
        (taskResult) => taskResult.type !== DELETE_TABLE_TASK_TYPE,
      ).length;
      // Start running tasks from the last executed SQL task (if any), onwards.
      for (const task of ready ? action.tasks.slice(sqlTasksDone) : []) {
        if (
          actionResult.status === dataform.ActionResult.ExecutionStatus.RUNNING &&
          !this.stopped &&
          !this.cancelled
        ) {
          let schemaCreation = this.schemaCreationToWaitFor(action, task);
          while (schemaCreation !== undefined && !this.stopped && !this.cancelled) {
            await schemaCreation;
            schemaCreation = this.schemaCreationToWaitFor(action, task);
          }
        }
        if (this.stopped) {
          return actionResult;
        }
        if (
          actionResult.status === dataform.ActionResult.ExecutionStatus.RUNNING &&
          !this.cancelled
        ) {
          const taskStatus = await this.executeTaskCreatingMissingSchema(
            action,
            task,
            actionResult,
            dryRunTypeConflict,
          );
          if (taskStatus === dataform.TaskResult.ExecutionStatus.FAILED) {
            actionResult.status = dataform.ActionResult.ExecutionStatus.FAILED;
          } else if (taskStatus === dataform.TaskResult.ExecutionStatus.CANCELLED) {
            actionResult.status = dataform.ActionResult.ExecutionStatus.CANCELLED;
          }
        } else {
          if (actionResult.status === dataform.ActionResult.ExecutionStatus.RUNNING) {
            actionResult.status = dataform.ActionResult.ExecutionStatus.CANCELLED;
          }
          actionResult.tasks.push({
            status: dataform.TaskResult.ExecutionStatus.SKIPPED,
            errorMessage: this.skipReason || "Task skipped after cancellation",
          });
        }
      }
    } catch (e) {
      if (
        (actionResult.status as dataform.ActionResult.ExecutionStatus) !==
        dataform.ActionResult.ExecutionStatus.FAILED
      ) {
        actionResult.status = dataform.ActionResult.ExecutionStatus.FAILED;
        actionResult.tasks.push({
          status: dataform.TaskResult.ExecutionStatus.FAILED,
          errorMessage: `Unexpected execution error: ${e.message}`,
        });
      }
    }

    if (this.stopped) {
      return actionResult;
    }

    if (
      hasTableMetadata(action.actionDescriptor) &&
      // Only set metadata if we expect the action to complete in SUCCESSFUL state
      // (i.e. it must still be RUNNING, and not FAILED).
      actionResult.status === dataform.ActionResult.ExecutionStatus.RUNNING &&
      !(this.graph.runConfig && this.graph.runConfig.disableSetMetadata) &&
      // Only set metadata if not using BigQuery dry run
      !this.executionOptions.bigquery?.dryRun &&
      action.type === "table"
    ) {
      try {
        await this.dbadapter.setMetadata(action, {
          bigquery: this.getBigQueryExecutionOptions(action),
        });
      } catch (e) {
        // TODO: Setting the metadata is not a task itself, so we have nowhere to surface this error cleanly.
        // For now, we can attach the error to the last task in the action so it gets
        // surfaced properly without ending the entire run, but also not failing silently.
        if (actionResult.tasks.length > 0) {
          actionResult.tasks[actionResult.tasks.length - 1].errorMessage =
            `Error setting metadata: ${e.message}`;
          actionResult.tasks[actionResult.tasks.length - 1].status =
            dataform.TaskResult.ExecutionStatus.FAILED;
        }
        actionResult.status = dataform.ActionResult.ExecutionStatus.FAILED;
      }
    }

    this.warehouseStateByTarget.delete(targetIdentityKey(action.target));

    if (actionResult.status === dataform.ActionResult.ExecutionStatus.RUNNING) {
      actionResult.status = dataform.ActionResult.ExecutionStatus.SUCCESSFUL;
    }

    actionResult.timing = timer.end();
    if (this.executionOptions.lineageEmitter) {
      this.executionOptions.lineageEmitter.emitForAction(action, actionResult);
    }
    this.notifyListeners();
    return actionResult;
  }

  private plannedTypeIfSqlDependsOnIt(
    action: dataform.IExecutionAction,
  ): dataform.TableMetadata.Type | undefined {
    // Only AoT incremental actions choose different SQL (DML vs CREATE OR REPLACE) based on
    // whether a TABLE existed when build() ran.
    if (action.type !== "table" || action.tableType !== "incremental" || action.jitCode) {
      return undefined;
    }
    // When both fullRefresh and overrideProtected are enabled, ExecutionSql unconditionally emits
    // CREATE OR REPLACE TABLE regardless of prior warehouse state or `protected`.
    // When only fullRefresh is set (without overrideProtected), stay conservative because
    // ExecutionAction does not carry `protected`, so a protected table may still have DML SQL.
    if (this.graph.runConfig?.fullRefresh && this.graph.runConfig?.overrideProtected) {
      return undefined;
    }
    return this.warehouseStateByTarget.get(targetIdentityKey(action.target))?.type;
  }

  /**
   * Checks the live BigQuery object type right before running a table/view/materialized-view
   * action. Deletes replaceable conflicting objects via BigQuery API (or reports what would be
   * deleted in `--dry-run`), and fails loudly for unsupported existing object types or stale
   * incremental plans without deleting anything.
   */
  private async prepareTarget(
    action: dataform.IExecutionAction,
    actionResult: dataform.IActionResult,
    existingFromJit?: dataform.ITableMetadata | null,
  ): Promise<{ ready: boolean; dryRunTypeConflict: boolean }> {
    const wanted = targetTypeOf(action);
    // A resumed action has already been through this step.
    if (wanted === undefined || actionResult.tasks.length > 0 || this.stopped || this.cancelled) {
      return { ready: true, dryRunTypeConflict: false };
    }
    const timer = Timer.start();
    const fail = (errorMessage: string) => {
      actionResult.tasks.push({
        status: dataform.TaskResult.ExecutionStatus.FAILED,
        errorMessage,
        timing: timer.end(),
      });
      return { ready: false, dryRunTypeConflict: false };
    };

    let existing: dataform.ITableMetadata | null | undefined;
    try {
      existing =
        existingFromJit !== undefined ? existingFromJit : await this.dbadapter.table(action.target);
    } catch (e) {
      return fail(
        `Could not check the existing object before running the action: ${e?.message || String(e)}`,
      );
    }

    if (this.stopped || this.cancelled) {
      return { ready: true, dryRunTypeConflict: false };
    }

    const decision = decideTargetCleanup({
      target: action.target,
      wanted,
      existing,
      plannedType: this.plannedTypeIfSqlDependsOnIt(action),
    });
    if (decision.kind === "proceed") {
      return { ready: true, dryRunTypeConflict: false };
    }
    if (decision.kind === "fail") {
      return fail(decision.message);
    }

    const targetName = targetAsReadableString(action.target);
    const existingDesc = typeLabel(decision.existingType);
    const wantedDesc = typeLabel(wanted);

    if (this.executionOptions.bigquery?.dryRun) {
      actionResult.tasks.push({
        type: DELETE_TABLE_TASK_TYPE,
        status: dataform.TaskResult.ExecutionStatus.SUCCESSFUL,
        timing: timer.end(),
        message: `Would delete existing ${existingDesc} ${targetName} to create ${wantedDesc} (dry run: nothing was deleted).`,
      });
      this.notifyListeners();
      return { ready: true, dryRunTypeConflict: true };
    }

    const deleteTaskResult: dataform.ITaskResult = {
      type: DELETE_TABLE_TASK_TYPE,
      status: dataform.TaskResult.ExecutionStatus.RUNNING,
      timing: timer.current(),
    };
    actionResult.tasks.push(deleteTaskResult);
    this.notifyListeners();
    try {
      await this.dbadapter.deleteTable(action.target, {
        bigquery: this.getBigQueryExecutionOptions(action),
      });
      deleteTaskResult.status = dataform.TaskResult.ExecutionStatus.SUCCESSFUL;
      deleteTaskResult.message = `Deleted existing ${existingDesc} ${targetName} to create ${wantedDesc}.`;
      deleteTaskResult.timing = timer.end();
      this.notifyListeners();
      return { ready: true, dryRunTypeConflict: false };
    } catch (e) {
      deleteTaskResult.status = dataform.TaskResult.ExecutionStatus.FAILED;
      deleteTaskResult.errorMessage = `Failed to delete existing ${existingDesc} "${targetName}": ${e?.message || String(e)}`;
      deleteTaskResult.timing = timer.end();
      this.notifyListeners();
      return { ready: false, dryRunTypeConflict: false };
    }
  }

  /**
   * Returns the target dataset to create in the same job as the given task, or null if there's
   * none. Every task in an action is checked.
   */
  private missingSchemaToCreate(
    action: dataform.IExecutionAction,
    task: dataform.IExecutionTask,
  ): IMissingSchema | null {
    const dataset = this.actionDatasetToCreate(action);
    if (!dataset) {
      return null;
    }
    // Assertion tasks must stay single statements: their result is read from the job's rows,
    // and a script's result would be that of its last statement.
    if (task.type === "assertion") {
      return null;
    }
    return this.missingSchemas.get(this.schemaKey(dataset)) || null;
  }

  /**
   * Returns the job currently trying to create the given task's target dataset, if the task would
   * otherwise try to create it too. When it finishes, check again: another waiting task may have
   * become the next creator in the meantime.
   */
  private schemaCreationToWaitFor(
    action: dataform.IExecutionAction,
    task: dataform.IExecutionTask,
  ): Promise<void> | undefined {
    const missingSchema = this.missingSchemaToCreate(action, task);
    if (!missingSchema) {
      return undefined;
    }
    return this.schemaCreations.get(this.schemaKey(missingSchema));
  }

  /**
   * Executes the task. If its target dataset is still missing, the task is wrapped so that the
   * dataset is created in the same job. In a real run (not a dry run), other tasks writing to the
   * dataset wait for that job (see `schemaCreationToWaitFor()`): if it succeeds, they run unwrapped;
   * if it fails, the dataset may or may not have been created, so the next one tries to create it.
   */
  private async executeTaskCreatingMissingSchema(
    action: dataform.IExecutionAction,
    task: dataform.IExecutionTask,
    actionResult: dataform.IActionResult,
    dryRunTypeConflict = false,
  ): Promise<dataform.TaskResult.ExecutionStatus> {
    const options = { bigquery: this.getBigQueryExecutionOptions(action) };
    const missingSchema = this.missingSchemaToCreate(action, task);
    if (!missingSchema) {
      const validationQuery = dryRunTypeConflict
        ? this.dryRunValidationQueryFor(action)
        : undefined;
      return this.executeTask(
        this.dbadapter,
        task,
        actionResult,
        options,
        undefined,
        validationQuery ? { query: validationQuery, skipPrimary: true, lineOffset: 0 } : undefined,
      );
    }
    const statement = wrapWithCreateSchemaIfNotExists(
      missingSchema.database,
      missingSchema.schema,
      task.statement,
    );
    // Dry runs don't create the dataset, so there's no rate limit to protect, and nothing to wait
    // for: every task writing to the dataset is wrapped.
    if (this.executionOptions.bigquery?.dryRun) {
      const validationQuery = this.dryRunValidationQueryFor(action);
      return this.executeTask(
        this.dbadapter,
        task,
        actionResult,
        options,
        statement,
        validationQuery
          ? {
              query: validationQuery,
              skipPrimary: dryRunTypeConflict,
              lineOffset: CREATE_SCHEMA_WRAPPER_LINE_OFFSET,
            }
          : undefined,
      );
    }

    // Registered without awaiting anything since `schemaCreationToWaitFor()` returned nothing, so
    // no other task can become the creator in between.
    const key = this.schemaKey(missingSchema);
    let release: () => void;
    this.schemaCreations.set(key, new Promise<void>((resolve) => (release = resolve)));
    try {
      const status = await this.executeTask(this.dbadapter, task, actionResult, options, statement);
      if (status === dataform.TaskResult.ExecutionStatus.SUCCESSFUL) {
        this.missingSchemas.delete(key);
      }
      return status;
    } finally {
      this.schemaCreations.delete(key);
      release!();
    }
  }

  private dryRunValidationQueryFor(action: dataform.IExecutionAction): string | undefined {
    const key = dryRunValidationQueryKey(action.target);
    return (
      this.jitDryRunValidationQueries.get(key) ??
      this.executionOptions.dryRunValidationQueries?.get(key)
    );
  }

  /**
   * Executes the given task. If set, `statementOverride` is executed instead of the task's
   * statement, and reported as its compiled SQL, so that error positions refer to what is shown.
   *
   * If `dryRunValidation` is also set (in dry runs, either for tasks wrapped in a script creating a
   * missing dataset or when `dryRunValidation.skipPrimary` is true because a conflicting target
   * type was intentionally not deleted), `dryRunValidation.query` is dry-run to validate the
   * action's SELECT query within the same task timing, metadata, and status update while keeping
   * `compiledSql` set to the action's real DDL statement.
   */
  private async executeTask(
    client: dbadapters.IDbClient,
    task: dataform.IExecutionTask,
    parentAction: dataform.IActionResult,
    options: { bigquery?: dataform.IBigQueryOptions & IBigQueryExecutionOptions },
    statementOverride?: string,
    dryRunValidation?: IDryRunValidation,
  ): Promise<dataform.TaskResult.ExecutionStatus> {
    const timer = Timer.start();
    const taskResult: dataform.ITaskResult = {
      status: dataform.TaskResult.ExecutionStatus.RUNNING,
      timing: timer.current(),
      metadata: {},
      compiledSql: statementOverride ?? task.statement,
    };
    parentAction.tasks.push(taskResult);
    this.notifyListeners();
    // The SQL actually sent to BigQuery (or that would be sent, for dry-run assertions), so that
    // RunResult includes it and error positions refer to what is shown.
    if (options.bigquery?.dryRun && task.type === "assertion") {
      taskResult.status = dataform.TaskResult.ExecutionStatus.SUCCESSFUL;
    } else {
      let errorFromValidationQuery = false;
      try {
        let rows: any[] = [];
        let metadata: dataform.IExecutionMetadata | undefined;
        if (!dryRunValidation?.skipPrimary) {
          // Retry this function a given number of times, configurable by user
          const primaryResult = await retry(
            () =>
              client.execute(statementOverride ?? task.statement, {
                onCancel: (handleCancel) => this.eEmitter.on(CANCEL_EVENT, handleCancel),
                rowLimit: 1,
                bigquery: options.bigquery,
              }),
            task.type === "operation" ? 1 : options.bigquery.actionRetryLimit + 1 || 1,
          );
          rows = primaryResult.rows;
          metadata = primaryResult.metadata;
        }
        if (dryRunValidation) {
          errorFromValidationQuery = true;
          const validationResult = await retry(
            () =>
              client.execute(dryRunValidation.query, {
                onCancel: (handleCancel) => this.eEmitter.on(CANCEL_EVENT, handleCancel),
                rowLimit: 1,
                bigquery: options.bigquery,
              }),
            options.bigquery.actionRetryLimit + 1 || 1,
          );
          taskResult.metadata = validationResult.metadata;
        } else {
          taskResult.metadata = metadata;
        }
        if (task.type === "assertion") {
          // We expect that an assertion query returns 1 row, with 1 field that is the row count.
          // We don't really care what that field/column is called.
          const rowCount = rows[0]?.[Object.keys(rows[0])[0]];
          if (rowCount > 0) {
            throw new Error(`Assertion failed: query returned ${rowCount} row(s).`);
          }
        }
        taskResult.status = dataform.TaskResult.ExecutionStatus.SUCCESSFUL;
      } catch (e) {
        taskResult.status = this.cancelled
          ? dataform.TaskResult.ExecutionStatus.CANCELLED
          : dataform.TaskResult.ExecutionStatus.FAILED;
        // The validation query has the same lines as the task's statement, shifted by
        // `dryRunValidation.lineOffset` (0 when unwrapped, or the wrapper line offset when wrapped
        // in `create schema`), except for the `create or replace … as ` prefix before the start of
        // the query. Map positions in its error to the compiled SQL shown.
        const message =
          errorFromValidationQuery && dryRunValidation
            ? mapErrorPositions(
                e.message,
                dryRunValidation.query,
                statementOverride ?? task.statement,
                dryRunValidation.lineOffset,
              )
            : e.message;
        taskResult.errorMessage = `${this.graph.projectConfig?.warehouse} error: ${message}`;
        if (e.metadata?.bigquery?.jobId) {
          taskResult.metadata = {
            bigquery: {
              jobId: e.metadata.bigquery.jobId,
            },
          };
        }
      }
    }
    taskResult.timing = timer.end();
    this.notifyListeners();
    return taskResult.status;
  }

  private async compileJitAction(
    action: dataform.IExecutionAction,
    client: dbadapters.IDbClient,
  ): Promise<dataform.ITableMetadata | null | undefined> {
    let compilationTargetType =
      dataform.JitCompilationTargetType.JIT_COMPILATION_TARGET_TYPE_UNSPECIFIED;
    if (action.type === "table") {
      compilationTargetType =
        action.tableType === "incremental"
          ? dataform.JitCompilationTargetType.JIT_COMPILATION_TARGET_TYPE_INCREMENTAL_TABLE
          : dataform.JitCompilationTargetType.JIT_COMPILATION_TARGET_TYPE_TABLE;
    } else if (action.type === "operation") {
      compilationTargetType =
        dataform.JitCompilationTargetType.JIT_COMPILATION_TARGET_TYPE_OPERATION;
    } else if (action.type === "assertion") {
      compilationTargetType =
        dataform.JitCompilationTargetType.JIT_COMPILATION_TARGET_TYPE_ASSERTION;
    }

    const jitRequest = dataform.JitCompilationRequest.create({
      target: action.target,
      dependencies: action.dependencyTargets,
      jitCode: action.jitCode,
      compilationTargetType,
      jitData: this.graph.jitData,
    });

    let cancelHandler: ((...args: any[]) => void) | undefined;
    try {
      const jitResponse = await this.executionOptions.jitCompiler({
        request: jitRequest,
        projectDir: this.executionOptions.projectDir,
        dbadapter: this.dbadapter,
        dbclient: client,
        timeoutMillis: this.graph.runConfig?.jitTimeoutMillis || undefined,
        bigqueryOptions: this.getBigQueryExecutionOptions(action),
        onCancel: (handleCancel) => {
          cancelHandler = handleCancel;
          this.eEmitter.on(CANCEL_EVENT, handleCancel);
        },
        expectedCoreVersion: this.executionOptions.expectedCoreVersion,
      });
      const existingMetadata =
        targetTypeOf(action) !== undefined ? await this.dbadapter.table(action.target) : undefined;
      action.tasks = this.createTasksFromJitResponse(action, jitResponse, existingMetadata);
      const query = actionDryRunValidationQuery(
        jitResponse.table || jitResponse.incrementalTable?.regular || jitResponse.assertion,
      );
      if (query) {
        this.jitDryRunValidationQueries.set(dryRunValidationQueryKey(action.target), query);
      }
      return existingMetadata;
    } finally {
      if (cancelHandler) {
        this.eEmitter.removeListener(CANCEL_EVENT, cancelHandler);
      }
    }
  }

  private createTasksFromJitResponse(
    action: dataform.IExecutionAction,
    jitResponse: dataform.IJitCompilationResponse,
    existingMetadata?: dataform.ITableMetadata | null,
  ): dataform.IExecutionTask[] {
    if (jitResponse.table) {
      const table = dataform.Table.create({
        ...action,
        ...jitResponse.table,
        enumType: this.tableTypeEnum(action.tableType),
      });
      return this.executionSql.createTableTasks(
        table,
        this.graph.runConfig,
        existingMetadata ?? undefined,
      );
    } else if (jitResponse.operation) {
      const operation = dataform.Operation.create({
        ...action,
        ...jitResponse.operation,
      });
      return this.executionSql.createOperationTasks(operation);
    } else if (jitResponse.assertion) {
      const assertion = dataform.Assertion.create({
        ...action,
        ...jitResponse.assertion,
      });
      return this.executionSql.createAssertionTasks(assertion);
    } else if (jitResponse.incrementalTable) {
      const table = dataform.Table.create({
        ...action,
        ...jitResponse.incrementalTable.regular,
        incrementalQuery: jitResponse.incrementalTable.incremental?.query,
        incrementalPreOps: jitResponse.incrementalTable.incremental?.preOps,
        incrementalPostOps: jitResponse.incrementalTable.incremental?.postOps,
        enumType: dataform.TableType.INCREMENTAL,
      });
      return this.executionSql.createTableTasks(
        table,
        this.graph.runConfig,
        existingMetadata ?? undefined,
      );
    }
    return [];
  }

  private tableTypeEnum(tableType?: string): dataform.TableType {
    switch (tableType) {
      case "view":
        return dataform.TableType.VIEW;
      case "incremental":
        return dataform.TableType.INCREMENTAL;
      default:
        return dataform.TableType.TABLE;
    }
  }
}
