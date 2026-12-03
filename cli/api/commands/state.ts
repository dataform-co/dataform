import { IDbAdapter } from "df/cli/api/dbadapters";
import { dataform } from "df/protos/ts";

export async function state(
  dbadapter: IDbAdapter,
  targets: dataform.ITarget[],
): Promise<dataform.IWarehouseState> {
  const allTables = await Promise.all(targets.map(async (target) => dbadapter.table(target)));

  // Filter out datasets that don't exist. Keep only TABLE and VIEW until ExecutionSql
  // stops emitting type-change DROP statements based on WarehouseState.
  const tablesWithValues = allTables.filter(
    (table) =>
      !!table &&
      (table.type === dataform.TableMetadata.Type.TABLE ||
        table.type === dataform.TableMetadata.Type.VIEW),
  );
  return { tables: tablesWithValues };
}
