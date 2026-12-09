import { targetStringifier } from "df/core/targets";
import { dataform } from "df/protos/ts";

/**
 * Returns true when `target` is explicitly marked by `@dataform/core` as a 4-part Lakehouse
 * Catalog target (`project.catalog.namespace.table`).
 */
export function isLakehouseTarget(target?: dataform.ITarget | null): boolean {
  return target?.targetType === dataform.TargetType.TARGET_TYPE_LAKEHOUSE;
}

/**
 * Produces a map/set key for `target` from `(database, schema, name)` only.
 *
 * Unlike `targetStringifier.stringify(target)`, this ignores fields such as `targetType` and
 * `includeDependentAssertions`, so targets from a compiled/execution graph (which carry
 * `targetType: TARGET_TYPE_LAKEHOUSE`) match targets constructed from warehouse state (which
 * do not carry `targetType`).
 */
export function targetIdentityKey(target: dataform.ITarget): string {
  return targetStringifier.stringify({
    database: target.database || "",
    schema: target.schema || "",
    name: target.name || "",
  });
}
