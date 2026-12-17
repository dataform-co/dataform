import type { IDbAdapter } from "df/cli/api/dbadapters";
import type { IBigQueryExecutionOptions } from "df/cli/api/dbadapters/bigquery";
import { Timer } from "df/cli/api/utils/timer";
import { targetAsReadableString } from "df/core/targets";
import { dataform } from "df/protos/ts";

const TableType = dataform.TableMetadata.Type;

const REPLACEABLE_TYPES = new Set<dataform.TableMetadata.Type>([
  TableType.TABLE,
  TableType.VIEW,
  TableType.MATERIALIZED_VIEW,
]);

export const DELETE_TABLE_TASK_TYPE = "delete_table";

export function isReplaceableTableType(type: dataform.TableMetadata.Type): boolean {
  return REPLACEABLE_TYPES.has(type);
}

function knownTypeLabel(type: dataform.TableMetadata.Type): string | undefined {
  switch (type) {
    case TableType.TABLE:
      return "table";
    case TableType.VIEW:
      return "view";
    case TableType.MATERIALIZED_VIEW:
      return "materialized view";
    case TableType.EXTERNAL:
      return "external table";
    case TableType.SNAPSHOT:
      return "table snapshot";
    default:
      return undefined;
  }
}

/** Human-readable label for a BigQuery `TableMetadata.Type` in log and error messages. */
export function typeLabel(type: dataform.TableMetadata.Type, rawType?: string): string {
  return knownTypeLabel(type) ?? (rawType ? `object of type "${rawType}"` : "unknown object type");
}

/** Compact label for a BigQuery `TableMetadata.Type` in CLI summaries (e.g. `type: ...`). */
export function shortTypeLabel(type: dataform.TableMetadata.Type, rawType?: string): string {
  return knownTypeLabel(type) ?? (rawType ? rawType.toLowerCase() : "unknown");
}

/** The warehouse object type the action creates, or undefined if the runner doesn't manage it. */
export function targetTypeOf(
  action: dataform.IExecutionAction,
): dataform.TableMetadata.Type | undefined {
  if (action.type !== "table") {
    return undefined;
  }
  switch (action.tableType) {
    case "table":
    case "incremental":
      return TableType.TABLE;
    case "view":
      return action.materialized ? TableType.MATERIALIZED_VIEW : TableType.VIEW;
    default:
      return undefined;
  }
}

export type TargetDecision =
  | { kind: "proceed" }
  | { kind: "delete"; existingType: dataform.TableMetadata.Type }
  | { kind: "fail"; message: string };

export function decideTargetCleanup(input: {
  target: dataform.ITarget;
  wanted: dataform.TableMetadata.Type;
  /** Fresh `tables.get` result; null or undefined if nothing exists. */
  existing?: dataform.ITableMetadata | null;
  /** Type of the object when the SQL was generated, set only if the SQL depends on it. */
  plannedType?: dataform.TableMetadata.Type;
}): TargetDecision {
  const { target, wanted, existing, plannedType } = input;
  if (!existing) {
    return { kind: "proceed" };
  }
  const existingType = existing.type ?? TableType.UNKNOWN;
  const name = targetAsReadableString(target);
  if (!isReplaceableTableType(existingType)) {
    return {
      kind: "fail",
      message:
        `Cannot create ${typeLabel(wanted)} "${name}": ` +
        `${typeLabel(existingType, existing.bigquery?.rawType)} with this name already exists, ` +
        `and Dataform does not replace objects of this type. Nothing was deleted.`,
    };
  }
  if (existingType === wanted) {
    return { kind: "proceed" };
  }
  if (plannedType === wanted) {
    return {
      kind: "fail",
      message:
        `"${name}" was ${typeLabel(wanted)} when this run was planned but is now ` +
        `${typeLabel(existingType)}, so its SQL is out of date. Nothing was deleted. Run again.`,
    };
  }
  return { kind: "delete", existingType };
}

export type FetchExistingTargetResult =
  | { status: "ok"; existing: dataform.ITableMetadata | null }
  | { status: "failed" }
  | { status: "cancelled" };

/**
 * Fetches live metadata for `target` via `dbadapter.table()`. On failure, appends a `FAILED` or
 * `CANCELLED` task result with uniform wording (shared by AoT `prepareTarget` and JiT actions).
 */
export async function fetchExistingTarget(params: {
  target: dataform.ITarget;
  dbadapter: IDbAdapter;
  actionResult: dataform.IActionResult;
  isCancelled: () => boolean;
  timer?: Timer;
}): Promise<FetchExistingTargetResult> {
  const timer = params.timer ?? Timer.start();
  try {
    const existing = await params.dbadapter.table(params.target);
    return { status: "ok", existing: existing ?? null };
  } catch (e) {
    const cancelled = params.isCancelled();
    params.actionResult.tasks.push({
      status: cancelled
        ? dataform.TaskResult.ExecutionStatus.CANCELLED
        : dataform.TaskResult.ExecutionStatus.FAILED,
      errorMessage: `Could not check the existing object before running the action: ${e?.message || String(e)}`,
      timing: timer.end(),
    });
    return { status: cancelled ? "cancelled" : "failed" };
  }
}

export type PrepareTargetResult =
  { status: "ready"; dryRunTypeConflict: boolean } | { status: "failed" } | { status: "cancelled" };

export interface IPrepareTargetParams {
  action: dataform.IExecutionAction;
  actionResult: dataform.IActionResult;
  dbadapter: IDbAdapter;
  bigqueryOptions?: IBigQueryExecutionOptions;
  dryRun?: boolean;
  plannedType?: dataform.TableMetadata.Type;
  existingMetadata?: dataform.ITableMetadata | null;
  isStopped: () => boolean;
  isCancelled: () => boolean;
  notifyListeners: () => void;
}

/**
 * Checks the live BigQuery object type right before running a table/view/materialized-view action.
 * Deletes replaceable conflicting objects via BigQuery API (or reports what would be deleted in
 * `--dry-run`), and fails loudly for unsupported existing object types or stale incremental plans
 * without deleting anything.
 */
export async function prepareTarget(params: IPrepareTargetParams): Promise<PrepareTargetResult> {
  const {
    action,
    actionResult,
    dbadapter,
    bigqueryOptions,
    dryRun,
    plannedType,
    existingMetadata,
    isStopped,
    isCancelled,
    notifyListeners,
  } = params;

  const wanted = targetTypeOf(action);
  // Skip only if a SQL task has already run or a delete_table step already succeeded.
  // Any non-SUCCESSFUL delete_table entry (e.g. RUNNING from a mid-delete snapshot) is dropped
  // and retried; BigQueryDbAdapter.deleteTable() uses ignoreNotFound: true.
  const hasCompletedPreparation = actionResult.tasks.some(
    (taskResult) =>
      taskResult.type !== DELETE_TABLE_TASK_TYPE ||
      taskResult.status === dataform.TaskResult.ExecutionStatus.SUCCESSFUL,
  );
  if (wanted === undefined || hasCompletedPreparation || isStopped() || isCancelled()) {
    return { status: "ready", dryRunTypeConflict: false };
  }

  while (
    actionResult.tasks.length > 0 &&
    actionResult.tasks[actionResult.tasks.length - 1].type === DELETE_TABLE_TASK_TYPE &&
    actionResult.tasks[actionResult.tasks.length - 1].status !==
      dataform.TaskResult.ExecutionStatus.SUCCESSFUL
  ) {
    actionResult.tasks.pop();
  }

  const timer = Timer.start();
  let existing: dataform.ITableMetadata | null;
  if (existingMetadata !== undefined) {
    existing = existingMetadata;
  } else {
    const lookup = await fetchExistingTarget({
      target: action.target,
      dbadapter,
      actionResult,
      isCancelled,
      timer,
    });
    if (lookup.status !== "ok") {
      return { status: lookup.status };
    }
    existing = lookup.existing;
  }

  if (isStopped() || isCancelled()) {
    return { status: "ready", dryRunTypeConflict: false };
  }

  const decision = decideTargetCleanup({
    target: action.target,
    wanted,
    existing,
    plannedType,
  });
  if (decision.kind === "proceed") {
    return { status: "ready", dryRunTypeConflict: false };
  }
  if (decision.kind === "fail") {
    actionResult.tasks.push({
      status: dataform.TaskResult.ExecutionStatus.FAILED,
      errorMessage: decision.message,
      timing: timer.end(),
    });
    return { status: "failed" };
  }

  const targetName = targetAsReadableString(action.target);
  const existingDesc = typeLabel(decision.existingType);
  const wantedDesc = typeLabel(wanted);

  if (dryRun) {
    actionResult.tasks.push({
      type: DELETE_TABLE_TASK_TYPE,
      status: dataform.TaskResult.ExecutionStatus.SUCCESSFUL,
      timing: timer.end(),
      message: `Would delete existing ${existingDesc} ${targetName} to create ${wantedDesc} (dry run: nothing was deleted).`,
    });
    notifyListeners();
    return { status: "ready", dryRunTypeConflict: true };
  }

  const deleteTaskResult: dataform.ITaskResult = {
    type: DELETE_TABLE_TASK_TYPE,
    status: dataform.TaskResult.ExecutionStatus.RUNNING,
    timing: timer.current(),
  };
  actionResult.tasks.push(deleteTaskResult);
  notifyListeners();
  try {
    await dbadapter.deleteTable(action.target, { bigquery: bigqueryOptions });
    deleteTaskResult.status = dataform.TaskResult.ExecutionStatus.SUCCESSFUL;
    deleteTaskResult.message = `Deleted existing ${existingDesc} ${targetName} to create ${wantedDesc}.`;
    deleteTaskResult.timing = timer.end();
    notifyListeners();
    return { status: "ready", dryRunTypeConflict: false };
  } catch (e) {
    const cancelled = isCancelled();
    deleteTaskResult.status = cancelled
      ? dataform.TaskResult.ExecutionStatus.CANCELLED
      : dataform.TaskResult.ExecutionStatus.FAILED;
    deleteTaskResult.errorMessage = `Failed to delete existing ${existingDesc} "${targetName}": ${e?.message || String(e)}`;
    deleteTaskResult.timing = timer.end();
    return { status: cancelled ? "cancelled" : "failed" };
  }
}
