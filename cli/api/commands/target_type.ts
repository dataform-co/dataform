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
