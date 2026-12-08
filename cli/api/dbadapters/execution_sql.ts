import * as crypto from "crypto";
import * as semver from "semver";

import { Task, Tasks } from "df/cli/api/dbadapters/tasks";
import { concatenateQueries, terminateStatements } from "df/cli/api/utils/query_transforms";
import { ErrorWithCause } from "df/common/errors/errors";
import { CompilationSql, quoteIdentifierPath } from "df/core/compilation_sql";
import { tableTypeEnumToString } from "df/core/utils";
import { dataform } from "df/protos/ts";

export type QueryOrAction = string | dataform.Table | dataform.Operation | dataform.Assertion;

export interface IValidationQuery {
  query?: string;
  incremental?: boolean;
}

const QUOTED_TOP_LEVEL_COLUMN_REGEX = /^`([^`]+)`(?:\s*\.\s*(?:`[^`]+`|[A-Za-z_][A-Za-z0-9_]*))*$/;
const UNQUOTED_TOP_LEVEL_COLUMN_REGEX =
  /^([A-Za-z_][A-Za-z0-9_]*)(?:\s*\.\s*(?:`[^`]+`|[A-Za-z_][A-Za-z0-9_]*))*$/;

/**
 * JavaScript body for the temporary BigQuery UDF `dataform_format_data_type(root_path, raw_type,
 * field_entries, collation_entries)`. Re-quotes every STRUCT subfield name in backticks using exact
 * field paths from `INFORMATION_SCHEMA.COLUMN_FIELD_PATHS` (dots and backticks are disallowed in
 * BigQuery column names) while preserving field order from `INFORMATION_SCHEMA.COLUMNS.data_type`,
 * and attaches `COLLATE '...'` clauses from `collation_entries` onto matching `STRING` /
 * `STRING(...)` leaf types (including inside `ARRAY` and `STRUCT`).
 *
 * @internal
 */
export const FORMAT_DATA_TYPE_JS = `const stripTicks = (s) =>
  s.length >= 2 && s[0] === "\`" && s[s.length - 1] === "\`" ? s.slice(1, -1) : s;
const normalizePath = (p) => p.split(".").map(stripTicks).join(".");
const escapeSqlSingleQuoted = (s) => s.replace(/\\\\/g, "\\\\\\\\").replace(/'/g, "\\\\'");
const root = normalizePath(root_path);
const childrenByParent = Object.create(null);
for (const entry of field_entries || []) {
  const normPath = normalizePath(entry.field_path);
  if (normPath === root) continue;
  const lastDot = normPath.lastIndexOf(".");
  if (lastDot === -1) continue;
  const parent = normPath.slice(0, lastDot);
  const name = normPath.slice(lastDot + 1);
  if (!childrenByParent[parent]) childrenByParent[parent] = [];
  childrenByParent[parent].push({ name, path: normPath, rawType: entry.data_type });
}
const collationByPath = Object.create(null);
for (const entry of collation_entries || []) {
  if (
    entry.collation_name !== null &&
    entry.collation_name !== undefined &&
    entry.collation_name !== "NULL"
  ) {
    collationByPath[normalizePath(entry.field_path).toLowerCase()] = entry.collation_name;
  }
}
function matchFields(inner, pos, remaining) {
  if (remaining.length === 0) {
    return pos === inner.length ? [] : null;
  }
  for (let i = 0; i < remaining.length; i++) {
    const child = remaining[i];
    const variants = [child.name + " " + child.rawType, "\`" + child.name + "\` " + child.rawType];
    for (const variant of variants) {
      if (!inner.startsWith(variant, pos)) continue;
      let nextPos = pos + variant.length;
      if (remaining.length > 1) {
        if (!inner.startsWith(", ", nextPos)) continue;
        nextPos += 2;
      } else if (nextPos !== inner.length) {
        continue;
      }
      const rest = remaining.slice(0, i).concat(remaining.slice(i + 1));
      const tail = matchFields(inner, nextPos, rest);
      if (tail !== null) {
        return [child].concat(tail);
      }
    }
  }
  return null;
}
function formatType(path, typeStr) {
  if (typeStr.startsWith("ARRAY<") && typeStr.endsWith(">")) {
    return "ARRAY<" + formatType(path, typeStr.slice(6, -1)) + ">";
  }
  if (typeStr.startsWith("STRUCT<") && typeStr.endsWith(">")) {
    const children = childrenByParent[path];
    if (!children || children.length === 0) {
      return typeStr;
    }
    const ordered = matchFields(typeStr.slice(7, -1), 0, children);
    if (ordered === null) {
      throw new Error("Failed to parse STRUCT data_type for " + path + ": " + typeStr);
    }
    return (
      "STRUCT<" +
      ordered.map((c) => "\`" + c.name + "\` " + formatType(c.path, c.rawType)).join(", ") +
      ">"
    );
  }
  if (typeStr === "STRING" || typeStr.startsWith("STRING(")) {
    const collation = collationByPath[path.toLowerCase()];
    if (collation !== undefined) {
      return typeStr + " COLLATE '" + escapeSqlSingleQuoted(collation) + "'";
    }
  }
  return typeStr;
}
return formatType(root, raw_type);`;

function generateDefaultUniqueId(): string {
  return crypto.randomBytes(8).toString("hex");
}

export class ExecutionSql {
  private readonly CompilationSql: CompilationSql;

  constructor(
    private readonly project: dataform.IProjectConfig,
    private readonly dataformCoreVersion: string,
    private readonly uniqueIdGenerator: () => string = generateDefaultUniqueId,
  ) {
    this.CompilationSql = new CompilationSql(project, dataformCoreVersion);
  }

  public baseTableType(enumType: dataform.TableType) {
    switch (enumType) {
      case dataform.TableType.TABLE:
      case dataform.TableType.INCREMENTAL:
        return dataform.TableMetadata.Type.TABLE;
      case dataform.TableType.VIEW:
        return dataform.TableMetadata.Type.VIEW;
      default:
        throw new Error(`Unexpected table type: ${tableTypeEnumToString(enumType)}`);
    }
  }

  public tableTypeAsSql(type: dataform.TableMetadata.Type) {
    switch (type) {
      case dataform.TableMetadata.Type.TABLE:
        return "table";
      case dataform.TableMetadata.Type.VIEW:
        return "view";
      default:
        throw new Error(`Unexpected table type: ${type}`);
    }
  }

  private insertInto(target: dataform.ITarget, columns: string[] | undefined, source: string) {
    const cols = this.colsList(columns);
    const resolvedTarget = this.resolveDmlTarget(target, columns);
    const dml = `	
insert into ${resolvedTarget}
(${cols})
select ${cols}
from ${source}`;
    return columns ? dml : `EXECUTE IMMEDIATE ("""${dml}""");`;
  }

  public oppositeTableType(type: dataform.TableMetadata.Type) {
    switch (type) {
      case dataform.TableMetadata.Type.TABLE:
        return dataform.TableMetadata.Type.VIEW;
      case dataform.TableMetadata.Type.VIEW:
        return dataform.TableMetadata.Type.TABLE;
      default:
        throw new Error(`Unexpected table type: ${type}`);
    }
  }

  public where(query: string, where: string) {
    return where
      ? `
  select * from (${query}) as subquery
    where ${where}`
      : query;
  }

  public shouldWriteIncrementally(
    table: dataform.ITable,
    runConfig: dataform.IRunConfig,
    tableMetadata?: dataform.ITableMetadata,
  ) {
    return (
      (!runConfig.fullRefresh || (table.protected && !runConfig.overrideProtected)) &&
      tableMetadata &&
      tableMetadata.type !== dataform.TableMetadata.Type.VIEW
    );
  }

  public preOps(
    table: dataform.ITable,
    runConfig: dataform.IRunConfig,
    tableMetadata?: dataform.ITableMetadata,
  ): Task[] {
    let preOps = table.preOps;
    if (
      semver.gt(this.dataformCoreVersion, "1.4.8") &&
      table.enumType === dataform.TableType.INCREMENTAL &&
      this.shouldWriteIncrementally(table, runConfig, tableMetadata)
    ) {
      preOps = table.incrementalPreOps;
    }
    return (preOps || []).map((pre) => Task.statement(pre));
  }

  public postOps(
    table: dataform.ITable,
    runConfig: dataform.IRunConfig,
    tableMetadata?: dataform.ITableMetadata,
  ): Task[] {
    let postOps = table.postOps;
    if (
      semver.gt(this.dataformCoreVersion, "1.4.8") &&
      table.enumType === dataform.TableType.INCREMENTAL &&
      this.shouldWriteIncrementally(table, runConfig, tableMetadata)
    ) {
      postOps = table.incrementalPostOps;
    }
    return (postOps || []).map((post) => Task.statement(post));
  }

  public resolveTarget(target: dataform.ITarget) {
    return this.CompilationSql.resolveTarget(target);
  }

  public getIncrementalQuery(table: dataform.ITable): string {
    return this.where(table.incrementalQuery || table.query, table.where);
  }

  public publishTasks(
    table: dataform.ITable,
    runConfig: dataform.IRunConfig,
    tableMetadata?: dataform.ITableMetadata,
  ): Tasks {
    const preOpTasks = this.preOps(table, runConfig, tableMetadata);
    const postOpTasks = this.postOps(table, runConfig, tableMetadata);
    const tasks =
      table.enumType === dataform.TableType.INCREMENTAL
        ? this.buildIncrementalTasks(table, runConfig, preOpTasks, postOpTasks, tableMetadata)
        : this.buildNonIncrementalTasks(table, preOpTasks, postOpTasks, tableMetadata);
    return tasks.concatenate();
  }

  private buildNonIncrementalTasks(
    table: dataform.ITable,
    preOpTasks: Task[],
    postOpTasks: Task[],
    tableMetadata?: dataform.ITableMetadata,
  ): Tasks {
    const tasks = new Tasks();

    preOpTasks.forEach((statement) => tasks.add(statement));

    const baseTableType = this.baseTableType(table.enumType);
    if (tableMetadata && tableMetadata.type !== baseTableType) {
      tasks.add(
        Task.statement(this.dropIfExists(table.target, this.oppositeTableType(baseTableType))),
      );
    }
    tasks.add(Task.statement(this.createOrReplace(table)));
    postOpTasks.forEach((statement) => tasks.add(statement));

    return tasks;
  }

  private buildIncrementalTasks(
    table: dataform.ITable,
    runConfig: dataform.IRunConfig,
    preOpTasks: Task[],
    postOpTasks: Task[],
    tableMetadata?: dataform.ITableMetadata,
  ): Tasks {
    const tasks = new Tasks();

    const usesSchemaChangeScript =
      this.shouldWriteIncrementally(table, runConfig, tableMetadata) &&
      (table.onSchemaChange ?? dataform.OnSchemaChange.IGNORE) !== dataform.OnSchemaChange.IGNORE;

    if (!usesSchemaChangeScript) {
      preOpTasks.forEach((statement) => tasks.add(statement));
    }

    const baseTableType = this.baseTableType(table.enumType);
    if (tableMetadata && tableMetadata.type !== baseTableType) {
      tasks.add(
        Task.statement(this.dropIfExists(table.target, this.oppositeTableType(baseTableType))),
      );
    }

    if (!this.shouldWriteIncrementally(table, runConfig, tableMetadata)) {
      tasks.add(Task.statement(this.createOrReplace(table)));
    } else {
      const onSchemaChange = table.onSchemaChange ?? dataform.OnSchemaChange.IGNORE;
      switch (onSchemaChange) {
        case dataform.OnSchemaChange.FAIL:
        case dataform.OnSchemaChange.EXTEND:
        case dataform.OnSchemaChange.SYNCHRONIZE:
          this.buildIncrementalSchemaChangeTasks(tasks, table, preOpTasks, postOpTasks);
          break;
        case dataform.OnSchemaChange.IGNORE:
          const columns = tableMetadata?.fields.map((f) => f.name) || [];
          tasks.add(Task.statement(this.getIncrementalDmlStatement(table, columns)));
          break;
        default:
          throw new Error(
            `Unexpected onSchemaChange policy: ${dataform.OnSchemaChange[onSchemaChange].toLowerCase()}`,
          );
      }
    }

    if (!usesSchemaChangeScript) {
      postOpTasks.forEach((statement) => tasks.add(statement));
    }

    return tasks;
  }

  public createTableTasks(
    table: dataform.ITable,
    runConfig: dataform.IRunConfig,
    tableMetadata?: dataform.ITableMetadata,
  ): dataform.IExecutionTask[] {
    return table.disabled ? [] : this.publishTasks(table, runConfig, tableMetadata).build();
  }

  public createOperationTasks(operation: dataform.IOperation): dataform.IExecutionTask[] {
    if (operation.disabled) {
      return [];
    }
    const queries = (operation.queries || []).filter((query) => !!query?.trim());
    if (queries.length === 0) {
      return [];
    }
    const statement = queries.length === 1 ? queries[0] : concatenateQueries(queries);
    return [dataform.ExecutionTask.create({ type: "statement", statement })];
  }

  public createPropertyGraphTasks(
    propertyGraph: dataform.IPropertyGraph,
  ): dataform.IExecutionTask[] {
    const statement =
      `CREATE OR REPLACE PROPERTY GRAPH ${this.resolveTarget(propertyGraph.target)} ` +
      `${propertyGraph.graphBody}`;
    return [dataform.ExecutionTask.create({ type: "statement", statement })];
  }

  public createAssertionTasks(assertion: dataform.IAssertion): dataform.IExecutionTask[] {
    return assertion.disabled ? [] : this.assertTasks(assertion, this.project).build();
  }

  public assertTasks(
    assertion: dataform.IAssertion,
    projectConfig: dataform.IProjectConfig,
  ): Tasks {
    const tasks = new Tasks();
    const target = assertion.target;
    // Create the view to check syntax of assertion
    tasks.add(Task.statement(this.createOrReplaceView(target, assertion.query)));

    // Add assertion check
    tasks.add(Task.assertion(`select sum(1) as row_count from ${this.resolveTarget(target)}`));
    return tasks;
  }

  public dropIfExists(target: dataform.ITarget, type: dataform.TableMetadata.Type) {
    return `drop ${this.tableTypeAsSql(type)} if exists ${this.resolveTarget(target)}`;
  }

  private buildIncrementalPredicatesString(incrementalPredicates?: string[] | null): string {
    const validPredicates = incrementalPredicates
      ? incrementalPredicates.filter((p) => p.trim() !== "")
      : [];
    if (validPredicates.length === 0) {
      return "";
    }
    return `and ${validPredicates.map((p) => `(${p})`).join(" and ")}`;
  }

  private isMergeStrategy(table: dataform.ITable): boolean {
    return (
      (table.incrementalStrategy === undefined ||
        table.incrementalStrategy === dataform.IncrementalStrategy.MERGE ||
        table.incrementalStrategy ===
          dataform.IncrementalStrategy.INCREMENTAL_STRATEGY_UNSPECIFIED) &&
      Boolean(table.uniqueKey && table.uniqueKey.length > 0)
    );
  }

  private buildIncrementalSchemaChangeTasks(
    tasks: Tasks,
    table: dataform.ITable,
    preOpTasks: Task[] = [],
    postOpTasks: Task[] = [],
  ) {
    const uniqueId = this.uniqueIdGenerator();

    const emptyTempTableTarget = {
      ...table.target,
      name: `${table.target.name}_df_temp_${uniqueId}_empty`,
    };

    const body = this.incrementalSchemaChangeBody(
      table,
      this.resolveTarget(table.target),
      emptyTempTableTarget,
      preOpTasks,
      postOpTasks,
    );

    // The body runs in its own block, so that its DECLARE statements are at the start of a block
    // even when other statements precede it in the script, and so that the empty temp table is
    // dropped if the body fails before reaching its own cleanup.
    tasks.add(
      Task.statement(`BEGIN
${body}
EXCEPTION WHEN ERROR THEN
  DROP TABLE IF EXISTS ${this.resolveTarget(emptyTempTableTarget)};
  RAISE;
END;`),
    );
  }

  private declareSchemaChangeVariablesSql(table: dataform.ITable): string {
    const onSchemaChange = table.onSchemaChange || dataform.OnSchemaChange.IGNORE;

    let sql = `
-- Declare variables for schema comparison and strategy execution.
DECLARE dataform_columns ARRAY<STRUCT<column_name STRING, data_type STRING, is_partitioning_column STRING, clustering_ordinal_position INT64>>;
DECLARE dataform_columns_list STRING;`;

    if (this.isMergeStrategy(table)) {
      sql += `\nDECLARE dataform_columns_merge STRING;`;
    }

    sql += `
DECLARE dataform_temp_table_columns ARRAY<STRUCT<column_name STRING, data_type STRING>>;
DECLARE dataform_columns_added ARRAY<STRUCT<column_name STRING, data_type STRING>>;
DECLARE dataform_columns_removed ARRAY<STRING>;
DECLARE dataform_columns_type_candidates ARRAY<STRUCT<column_name STRING, old_data_type STRING, new_data_type STRING, reverse_old_data_type STRING>>;
DECLARE dataform_columns_type_changed ARRAY<STRUCT<column_name STRING, old_data_type STRING, new_data_type STRING>> DEFAULT [];`;

    if (onSchemaChange === dataform.OnSchemaChange.SYNCHRONIZE) {
      sql += `\nDECLARE dataform_invalid_removed_columns ARRAY<STRING>;`;
    }
    return sql;
  }

  private createEmptyTempTableSql(emptyTempTableName: string, query: string): string {
    return `
-- Create empty table to extract schema of new query.
CREATE OR REPLACE TABLE ${emptyTempTableName} AS (
  SELECT * FROM (${query}
) AS insertions LIMIT 0
);`;
  }

  private compareSchemasSql(
    target: dataform.ITarget,
    emptyTempTableTarget: dataform.ITarget,
  ): string {
    return `
-- Compare schemas
SET dataform_columns = (
  SELECT IFNULL(ARRAY_AGG(STRUCT(column_name, data_type, is_partitioning_column, clustering_ordinal_position)), [])
  FROM ${this.informationSchemaColumns(target)}
  WHERE table_name = ${this.CompilationSql.sqlString(target.name)}
);

SET dataform_temp_table_columns = (
  SELECT IFNULL(ARRAY_AGG(STRUCT(column_name, data_type)), [])
  FROM ${this.informationSchemaColumns(emptyTempTableTarget)}
  WHERE table_name = ${this.CompilationSql.sqlString(emptyTempTableTarget.name)}
);

SET dataform_columns_added = (
  SELECT IFNULL(ARRAY_AGG(column_info), [])
  FROM UNNEST(dataform_temp_table_columns) AS column_info
  WHERE column_info.column_name NOT IN (SELECT col.column_name FROM UNNEST(dataform_columns) AS col)
);
SET dataform_columns_removed = (
  SELECT IFNULL(ARRAY_AGG(column_info.column_name), [])
  FROM UNNEST(dataform_columns) AS column_info
  WHERE column_info.column_name NOT IN (SELECT col.column_name FROM UNNEST(dataform_temp_table_columns) AS col)
);
SET dataform_columns_type_candidates = (
  SELECT IFNULL(
    ARRAY_AGG(STRUCT(old_col.column_name, old_col.data_type AS old_data_type, new_col.data_type AS new_data_type, old_col.data_type AS reverse_old_data_type)),
    []
  )
  FROM UNNEST(dataform_columns) AS old_col
  INNER JOIN UNNEST(dataform_temp_table_columns) AS new_col
    ON old_col.column_name = new_col.column_name
  WHERE old_col.data_type != new_col.data_type
);`;
  }

  private informationSchemaColumns(target: dataform.ITarget): string {
    return quoteIdentifierPath(`${target.database}.${target.schema}.INFORMATION_SCHEMA.COLUMNS`);
  }

  private informationSchemaColumnFieldPaths(target: dataform.ITarget): string {
    return quoteIdentifierPath(
      `${target.database}.${target.schema}.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS`,
    );
  }

  private informationSchemaKeyColumnUsage(target: dataform.ITarget): string {
    return quoteIdentifierPath(
      `${target.database}.${target.schema}.INFORMATION_SCHEMA.KEY_COLUMN_USAGE`,
    );
  }

  private validateSchemaChangeStrategySql(
    table: dataform.ITable,
    qualifiedTargetTableName: string,
    emptyTempTableTarget: dataform.ITarget,
    emptyTempTableName: string,
  ): string {
    const onSchemaChange = table.onSchemaChange || dataform.OnSchemaChange.IGNORE;
    let sql = `
-- Validate schema change strategy (${dataform.OnSchemaChange[onSchemaChange]}).`;

    switch (onSchemaChange) {
      case dataform.OnSchemaChange.FAIL:
        sql += `
${this.formatColumnDataTypesSql(table.target, emptyTempTableTarget, false)}

${this.filterNarrowingTypeChangesSql(emptyTempTableName)}

IF ARRAY_LENGTH(dataform_columns_added) > 0 OR ARRAY_LENGTH(dataform_columns_removed) > 0 OR ARRAY_LENGTH(dataform_columns_type_changed) > 0 THEN
  RAISE USING MESSAGE = FORMAT(
    "Schema mismatch defined by on_schema_change = 'FAIL'. Added columns: %T, removed columns: %T, changed column types: %T",
    dataform_columns_added,
    dataform_columns_removed,
    dataform_columns_type_changed
  );
END IF;`;
        break;
      case dataform.OnSchemaChange.EXTEND:
        sql += `
IF ARRAY_LENGTH(dataform_columns_removed) > 0 THEN
  RAISE USING MESSAGE = FORMAT(
    "Column removals are not allowed when on_schema_change = 'EXTEND'. Removed columns: %T",
    dataform_columns_removed
  );
END IF;

${this.formatColumnDataTypesSql(table.target, emptyTempTableTarget, true)}

${this.filterNarrowingTypeChangesSql(emptyTempTableName)}

${this.validateColumnTypeChangesSql(table.target, qualifiedTargetTableName, emptyTempTableName)}`;
        break;
      case dataform.OnSchemaChange.SYNCHRONIZE:
        const uniqueKeyColumnNames = this.normalizeUniqueKeyColumnNames(table.uniqueKey);
        sql += `
SET dataform_invalid_removed_columns = (
  SELECT IFNULL(ARRAY_AGG(col), []) FROM UNNEST(dataform_columns_removed) AS col WHERE LOWER(col) IN UNNEST(${JSON.stringify(uniqueKeyColumnNames)})
);

IF ARRAY_LENGTH(dataform_invalid_removed_columns) > 0 THEN
  RAISE USING MESSAGE = FORMAT(
    "Cannot drop columns %T as they are part of the unique key for table ${this.escapeSqlString(qualifiedTargetTableName)}",
    dataform_invalid_removed_columns
  );
END IF;

${this.formatColumnDataTypesSql(table.target, emptyTempTableTarget, true)}

${this.filterNarrowingTypeChangesSql(emptyTempTableName)}

${this.validateColumnTypeChangesSql(table.target, qualifiedTargetTableName, emptyTempTableName)}`;
        break;
    }
    return sql;
  }

  private applySchemaChangesSql(
    table: dataform.ITable,
    qualifiedTargetTableName: string,
  ): string | undefined {
    const onSchemaChange = table.onSchemaChange || dataform.OnSchemaChange.IGNORE;
    const comment = `-- Apply schema changes (${dataform.OnSchemaChange[onSchemaChange]}).`;
    switch (onSchemaChange) {
      case dataform.OnSchemaChange.EXTEND:
        return `${comment}
${this.alterTableColumnTypesSql(qualifiedTargetTableName)}

${this.alterTableAddColumnsSql(qualifiedTargetTableName)}`;
      case dataform.OnSchemaChange.SYNCHRONIZE:
        return `${comment}
${this.alterTableColumnTypesSql(qualifiedTargetTableName)}

IF ARRAY_LENGTH(dataform_columns_removed) > 0 THEN
  EXECUTE IMMEDIATE (
    "ALTER TABLE ${this.escapeSqlString(qualifiedTargetTableName)} " ||
    (
      SELECT STRING_AGG(FORMAT("DROP COLUMN IF EXISTS \`%s\`", col), ", ")
      FROM UNNEST(dataform_columns_removed) AS col
    )
  );
END IF;

${this.alterTableAddColumnsSql(qualifiedTargetTableName)}`;
      default:
        return undefined;
    }
  }

  /**
   * Extracts lowercased top-level column names from `uniqueKey` entries (handling backticks and
   * dotted struct paths such as `` "`My-Rec`.`sub-id`" `` -> `"my-rec"`) for case-insensitive
   * matching against `INFORMATION_SCHEMA.COLUMNS`.
   */
  private normalizeUniqueKeyColumnNames(uniqueKeys?: string[] | null): string[] {
    const normalized = (uniqueKeys || []).map((key) => {
      const trimmed = key.trim();
      const quotedTopLevel = QUOTED_TOP_LEVEL_COLUMN_REGEX.exec(trimmed);
      if (quotedTopLevel) {
        return quotedTopLevel[1].toLowerCase();
      }
      const unquotedTopLevel = UNQUOTED_TOP_LEVEL_COLUMN_REGEX.exec(trimmed);
      if (unquotedTopLevel) {
        return unquotedTopLevel[1].toLowerCase();
      }
      return trimmed.toLowerCase();
    });
    return Array.from(new Set(normalized));
  }

  private formatColumnDataTypesSql(
    target: dataform.ITarget,
    emptyTempTableTarget: dataform.ITarget,
    includeAdded: boolean,
  ): string {
    const needsFormat = (expr: string) =>
      `STRPOS(${expr}, 'STRUCT<') > 0 OR STRPOS(${expr}, 'STRING') > 0`;
    const hasCandidatesToFormat = `EXISTS (SELECT 1 FROM UNNEST(dataform_columns_type_candidates) WHERE ${needsFormat("old_data_type")} OR ${needsFormat("new_data_type")})`;
    const hasAddedToFormat = `EXISTS (SELECT 1 FROM UNNEST(dataform_columns_added) WHERE ${needsFormat("data_type")})`;
    const outerCondition = includeAdded
      ? `${hasCandidatesToFormat} OR ${hasAddedToFormat}`
      : hasCandidatesToFormat;
    const targetFieldPaths = this.informationSchemaColumnFieldPaths(target);
    const emptyFieldPaths = this.informationSchemaColumnFieldPaths(emptyTempTableTarget);
    const targetTableName = this.CompilationSql.sqlString(target.name);
    const emptyTableName = this.CompilationSql.sqlString(emptyTempTableTarget.name);

    const formatCandidatesSql = `SET dataform_columns_type_candidates = (
  WITH old_fp AS (
    SELECT column_name, ARRAY_AGG(STRUCT(field_path, data_type, collation_name)) AS entries
    FROM ${targetFieldPaths}
    WHERE table_name = ${targetTableName}
    GROUP BY column_name
  ),
  new_fp AS (
    SELECT column_name, ARRAY_AGG(STRUCT(field_path, data_type, collation_name)) AS entries
    FROM ${emptyFieldPaths}
    WHERE table_name = ${emptyTableName}
    GROUP BY column_name
  )
  SELECT IFNULL(
    ARRAY_AGG(
      STRUCT(
        col.column_name,
        IF(
          ${needsFormat("col.old_data_type")},
          dataform_format_data_type(col.column_name, col.old_data_type, old_fp.entries, old_fp.entries),
          col.old_data_type
        ) AS old_data_type,
        IF(
          ${needsFormat("col.new_data_type")},
          dataform_format_data_type(col.column_name, col.new_data_type, new_fp.entries, old_fp.entries),
          col.new_data_type
        ) AS new_data_type,
        IF(
          ${needsFormat("col.old_data_type")},
          dataform_format_data_type(col.column_name, col.old_data_type, old_fp.entries, new_fp.entries),
          col.old_data_type
        ) AS reverse_old_data_type
      )
    ),
    []
  )
  FROM UNNEST(dataform_columns_type_candidates) AS col
  LEFT JOIN old_fp
    ON old_fp.column_name = col.column_name
  LEFT JOIN new_fp
    ON new_fp.column_name = col.column_name
);`;

    const formatAddedSql = `SET dataform_columns_added = (
  WITH new_fp AS (
    SELECT column_name, ARRAY_AGG(STRUCT(field_path, data_type, collation_name)) AS entries
    FROM ${emptyFieldPaths}
    WHERE table_name = ${emptyTableName}
    GROUP BY column_name
  )
  SELECT IFNULL(
    ARRAY_AGG(
      STRUCT(
        col.column_name,
        IF(
          ${needsFormat("col.data_type")},
          dataform_format_data_type(col.column_name, col.data_type, new_fp.entries, new_fp.entries),
          col.data_type
        ) AS data_type
      )
    ),
    []
  )
  FROM UNNEST(dataform_columns_added) AS col
  LEFT JOIN new_fp
    ON new_fp.column_name = col.column_name
);`;

    const indent = (block: string, spaces: number) =>
      block
        .split("\n")
        .map((line) => `${" ".repeat(spaces)}${line}`)
        .join("\n");

    const body = includeAdded
      ? `  IF ${hasAddedToFormat} THEN
${indent(formatAddedSql, 4)}
  END IF;
  IF ${hasCandidatesToFormat} THEN
${indent(formatCandidatesSql, 4)}
  END IF;`
      : indent(formatCandidatesSql, 2);

    return `IF ${outerCondition} THEN
  CREATE TEMP FUNCTION dataform_format_data_type(
    root_path STRING,
    raw_type STRING,
    field_entries ARRAY<STRUCT<field_path STRING, data_type STRING, collation_name STRING>>,
    collation_entries ARRAY<STRUCT<field_path STRING, data_type STRING, collation_name STRING>>
  )
  RETURNS STRING
  LANGUAGE js AS r"""
${FORMAT_DATA_TYPE_JS}
""";
${body}
  DROP FUNCTION IF EXISTS dataform_format_data_type;
END IF;`;
  }

  private filterNarrowingTypeChangesSql(emptyTempTableName: string): string {
    return `IF ARRAY_LENGTH(dataform_columns_type_candidates) > 0 THEN
  FOR dataform_col IN (
    SELECT column_name, old_data_type, new_data_type, reverse_old_data_type
    FROM UNNEST(dataform_columns_type_candidates)
  ) DO
    BEGIN
      EXECUTE IMMEDIATE (
        "ALTER TABLE ${this.escapeSqlString(emptyTempTableName)} " ||
        FORMAT("ALTER COLUMN \`%s\` SET DATA TYPE %s", dataform_col.column_name, dataform_col.reverse_old_data_type)
      );
    EXCEPTION WHEN ERROR THEN
      SET dataform_columns_type_changed = ARRAY_CONCAT(
        dataform_columns_type_changed,
        [STRUCT(dataform_col.column_name, dataform_col.old_data_type, dataform_col.new_data_type)]
      );
    END;
  END FOR;
END IF;`;
  }

  private validateColumnTypeChangesSql(
    target: dataform.ITarget,
    qualifiedTargetTableName: string,
    emptyTempTableName: string,
  ): string {
    return `IF ARRAY_LENGTH(dataform_columns_type_changed) > 0 THEN
  IF EXISTS (
    SELECT 1
    FROM UNNEST(dataform_columns_type_changed) AS changed
    INNER JOIN UNNEST(dataform_columns) AS orig
      ON orig.column_name = changed.column_name
    WHERE orig.is_partitioning_column = 'YES'
  ) THEN
    RAISE USING MESSAGE = FORMAT(
      "Cannot change data type of partitioning columns %T for table ${this.escapeSqlString(qualifiedTargetTableName)}",
      (
        SELECT ARRAY_AGG(changed.column_name)
        FROM UNNEST(dataform_columns_type_changed) AS changed
        INNER JOIN UNNEST(dataform_columns) AS orig
          ON orig.column_name = changed.column_name
        WHERE orig.is_partitioning_column = 'YES'
      )
    );
  END IF;
  DROP TABLE IF EXISTS ${emptyTempTableName};
  EXECUTE IMMEDIATE (
    "CREATE OR REPLACE TABLE ${this.escapeSqlString(emptyTempTableName)} (" ||
    (
      SELECT STRING_AGG(FORMAT("\`%s\` %s", col.column_name, col.old_data_type), ", ")
      FROM UNNEST(dataform_columns_type_changed) AS col
    ) ||
    IFNULL(
      (
        SELECT ", PRIMARY KEY (" || STRING_AGG(FORMAT("\`%s\`", column_name), ", ") || ") NOT ENFORCED"
        FROM (
          SELECT DISTINCT changed.column_name
          FROM ${this.informationSchemaKeyColumnUsage(target)} AS kcu
          INNER JOIN UNNEST(dataform_columns_type_changed) AS changed
            ON LOWER(kcu.column_name) = LOWER(changed.column_name)
          WHERE kcu.table_name = ${this.CompilationSql.sqlString(target.name)}
          LIMIT 16
        )
      ),
      ""
    ) ||
    ")" ||
    IFNULL(
      (
        SELECT " CLUSTER BY " || STRING_AGG(FORMAT("\`%s\`", changed.column_name), ", " ORDER BY orig.clustering_ordinal_position)
        FROM UNNEST(dataform_columns_type_changed) AS changed
        INNER JOIN UNNEST(dataform_columns) AS orig
          ON orig.column_name = changed.column_name
        WHERE orig.clustering_ordinal_position IS NOT NULL
      ),
      ""
    )
  );
${this.alterTableColumnTypesLoopSql(emptyTempTableName)}
END IF;`;
  }

  private alterTableColumnTypesSql(qualifiedTargetTableName: string): string {
    return `IF ARRAY_LENGTH(dataform_columns_type_changed) > 0 THEN
${this.alterTableColumnTypesLoopSql(qualifiedTargetTableName)}
END IF;`;
  }

  private alterTableColumnTypesLoopSql(qualifiedTableName: string): string {
    return `  FOR dataform_col IN (
    SELECT column_name, new_data_type
    FROM UNNEST(dataform_columns_type_changed)
  ) DO
    EXECUTE IMMEDIATE (
      "ALTER TABLE ${this.escapeSqlString(qualifiedTableName)} " ||
      FORMAT("ALTER COLUMN \`%s\` SET DATA TYPE %s", dataform_col.column_name, dataform_col.new_data_type)
    );
  END FOR;`;
  }

  private alterTableAddColumnsSql(qualifiedTargetTableName: string): string {
    return `IF ARRAY_LENGTH(dataform_columns_added) > 0 THEN
  EXECUTE IMMEDIATE (
    "ALTER TABLE ${this.escapeSqlString(qualifiedTargetTableName)} " ||
    (
      SELECT STRING_AGG(FORMAT("ADD COLUMN IF NOT EXISTS \`%s\` %s", column_info.column_name, column_info.data_type), ", ")
      FROM UNNEST(dataform_columns_added) AS column_info
    )
  );
END IF;`;
  }

  private prepareDynamicColumnsSql(table: dataform.ITable): string {
    let sql = `-- Prepare dynamic column lists for DML.
SET dataform_columns_list = (
  SELECT STRING_AGG(FORMAT("\`%s\`", column_info.column_name), ", ")
  FROM UNNEST(dataform_temp_table_columns) AS column_info
);`;

    if (this.isMergeStrategy(table)) {
      sql += `
SET dataform_columns_merge = (
  SELECT STRING_AGG(FORMAT("\`%s\` = DATAFORM_SOURCE.\`%s\`", column_info.column_name, column_info.column_name), ", ")
  FROM UNNEST(dataform_temp_table_columns) AS column_info
);`;
    }

    return sql;
  }

  private cleanupSql(emptyTempTableName: string): string {
    return `
-- Cleanup empty temp table
DROP TABLE IF EXISTS ${emptyTempTableName};
    `;
  }

  private incrementalSchemaChangeBody(
    table: dataform.ITable,
    qualifiedTargetTableName: string,
    emptyTempTableTarget: dataform.ITarget,
    preOpTasks: Task[] = [],
    postOpTasks: Task[] = [],
  ): string {
    const emptyTempTableName = this.resolveTarget(emptyTempTableTarget);
    const query = this.getIncrementalQuery(table);
    const coreBody = [
      this.declareSchemaChangeVariablesSql(table),
      // Create a throwaway empty table to validate the new schema
      this.createEmptyTempTableSql(emptyTempTableName, query),
      this.compareSchemasSql(table.target, emptyTempTableTarget),
      // Check that the new schema is permitted under the onSchemaChange policy, reusing the empty
      // table to pre-validate column type changes before building the staging table
      this.validateSchemaChangeStrategySql(
        table,
        qualifiedTargetTableName,
        emptyTempTableTarget,
        emptyTempTableName,
      ),
      this.cleanupSql(emptyTempTableName),
      // Before altering the real table, build a staging table containing the new rows
      // Any runtime failures in the SELECT statement will prevent the script from
      // proceeding with the schema change
      // If the insert/merge operation itself fails, the schema change will remain applied
      this.withTempStagingTable(query, (stagingTable) =>
        [
          this.applySchemaChangesSql(table, qualifiedTargetTableName),
          this.prepareDynamicColumnsSql(table),
          this.getDynamicIncrementalDmlStatement(table, stagingTable),
        ]
          .filter((part): part is string => Boolean(part))
          .join("\n\n"),
      ),
    ].join("\n\n");

    const preOpsSql = terminateStatements(preOpTasks.map((t) => t.getStatement()));
    const postOpsSql = terminateStatements(postOpTasks.map((t) => t.getStatement()));

    // Whenever user-provided operations share the block scope, the core body is wrapped in its
    // own block. This places its DECLARE statements at the start of a block when they follow
    // pre-operations, and takes the internal variables out of scope before post-operations run.
    // Post-operations are left unwrapped so that comment-only operations don't produce an empty
    // (invalid) BEGIN...END block.
    const bodyParts: string[] = [];
    if (preOpsSql) {
      bodyParts.push(preOpsSql);
    }
    bodyParts.push(preOpsSql || postOpsSql ? `BEGIN\n${coreBody}\nEND;` : coreBody);
    if (postOpsSql) {
      bodyParts.push(postOpsSql);
    }

    return bodyParts.join("\n\n");
  }

  private createOrReplace(table: dataform.ITable) {
    const options = [];
    if (table.bigquery && table.bigquery.partitionBy && table.bigquery.partitionExpirationDays) {
      options.push(`partition_expiration_days=${table.bigquery.partitionExpirationDays}`);
    }
    if (table.bigquery && table.bigquery.partitionBy && table.bigquery.requirePartitionFilter) {
      options.push(`require_partition_filter=${table.bigquery.requirePartitionFilter}`);
    }
    if (table.bigquery && table.bigquery.additionalOptions) {
      for (const [optionName, optionValue] of Object.entries(table.bigquery.additionalOptions)) {
        options.push(`${optionName}=${optionValue}`);
      }
    }

    return `create or replace ${table.materialized ? "materialized " : ""}${this.tableTypeAsSql(
      this.baseTableType(table.enumType),
    )} ${this.resolveTarget(table.target)} ${
      table.bigquery && table.bigquery.partitionBy
        ? `partition by ${table.bigquery.partitionBy} `
        : ""
    }${
      table.bigquery && table.bigquery.clusterBy && table.bigquery.clusterBy.length > 0
        ? `cluster by ${table.bigquery.clusterBy.join(", ")} `
        : ""
    }${options.length > 0 ? `OPTIONS(${options.join(",")})` : ""}as ${table.query}`;
  }

  private createOrReplaceView(target: dataform.ITarget, query: string) {
    return `
      create or replace view ${this.resolveTarget(target)} as ${query}`;
  }

  /**
   * Escapes `str` for use inside a triple-double-quoted string literal, or a double-quoted string
   * literal when `str` contains no line breaks.
   */
  private escapeSqlString(str: string): string {
    return str.replace(/\\/g, "\\\\").replace(/"/g, '\\"');
  }

  private withTempStagingTable(query: string, buildBody: (stagingTable: string) => string): string {
    const uniqueId = this.uniqueIdGenerator();
    const stagingTable = `\`staging_table_temp_${uniqueId}\``;
    return `CREATE OR REPLACE TEMP TABLE ${stagingTable} AS (
  ${query}
);

${buildBody(stagingTable)}

-- Cleanup staging table
DROP TABLE IF EXISTS ${stagingTable};`;
  }

  private mergeInto(
    target: dataform.ITarget,
    columns: string[] | undefined,
    source: string,
    uniqueKey: string[],
    bigquery: dataform.IBigQueryOptions,
  ) {
    const cols = this.colsList(columns);
    const updateSet = columns
      ? columns.map((column) => `\`${column}\` = DATAFORM_SOURCE.\`${column}\``).join(",")
      : '""" || dataform_columns_merge || """';
    const updatePartitionFilter = bigquery && bigquery.updatePartitionFilter;
    const incrementalPredicates = bigquery && bigquery.incrementalPredicates;
    const incrementalPredicatesString =
      this.buildIncrementalPredicatesString(incrementalPredicates);
    const resolvedTarget = this.resolveDmlTarget(target, columns);
    const onCondition = `${uniqueKey.map((uniqueKeyCol) => `DATAFORM_DEST.${uniqueKeyCol} = DATAFORM_SOURCE.${uniqueKeyCol}`).join(` and `)} ${updatePartitionFilter ? `and DATAFORM_DEST.${updatePartitionFilter}` : ""}\n${incrementalPredicatesString ? ` ${incrementalPredicatesString}` : ""}`;

    const dml = `
merge ${resolvedTarget} DATAFORM_DEST
using ${source} DATAFORM_SOURCE
on ${columns ? onCondition : this.escapeSqlString(onCondition)}
when matched then
  update set ${updateSet}
when not matched then
  insert (${cols}) values (${cols})`;

    return columns ? dml : `EXECUTE IMMEDIATE ("""${dml}""");`;
  }

  private insertOverwrite(
    target: dataform.ITarget,
    columns: string[] | undefined,
    stagingTable: string,
    bigquery: dataform.IBigQueryOptions,
  ): string {
    const cols = this.colsList(columns);
    const partitionBy = bigquery && bigquery.partitionBy;
    const updatePartitionFilter = bigquery && bigquery.updatePartitionFilter;
    const incrementalPredicates = bigquery && bigquery.incrementalPredicates;
    const incrementalPredicatesString =
      this.buildIncrementalPredicatesString(incrementalPredicates);
    const resolveTargetTable = this.resolveDmlTarget(target, columns);
    const partitionsVar = columns
      ? "dataform_partitions_for_replacement"
      : "@dataform_partitions_for_replacement";
    const notMatchedBySourceCondition = `${partitionBy} IN UNNEST(${partitionsVar}) ${updatePartitionFilter ? `and DATAFORM_DEST.${updatePartitionFilter}` : ""}\n  ${incrementalPredicatesString ? ` ${incrementalPredicatesString}` : ""}`;

    const mergeSql = `MERGE ${resolveTargetTable} DATAFORM_DEST
  USING ${stagingTable} DATAFORM_SOURCE
  ON FALSE
  WHEN NOT MATCHED BY SOURCE AND ${columns ? notMatchedBySourceCondition : this.escapeSqlString(notMatchedBySourceCondition)}
  THEN
    DELETE
  WHEN NOT MATCHED BY TARGET THEN
    INSERT (${cols}) VALUES (${cols})`;

    return `BEGIN
  DECLARE dataform_partitions_for_replacement DEFAULT (
    ARRAY(
      SELECT DISTINCT ${partitionBy}
      FROM ${stagingTable}
      WHERE ${partitionBy} IS NOT NULL
    )
  );

  ${columns ? mergeSql : `EXECUTE IMMEDIATE ("""${mergeSql}""")\n  USING dataform_partitions_for_replacement AS dataform_partitions_for_replacement`};
END;`;
  }

  private colsList(columns: string[] | undefined): string {
    return columns
      ? columns.map((column) => `\`${column}\``).join(",")
      : '""" || dataform_columns_list || """';
  }

  /**
   * Resolves the target for use in a DML statement. When `columns` is undefined the statement is
   * built dynamically inside an EXECUTE IMMEDIATE string literal, so the target is escaped.
   */
  private resolveDmlTarget(target: dataform.ITarget, columns: string[] | undefined): string {
    const resolvedTarget = this.resolveTarget(target);
    return columns ? resolvedTarget : this.escapeSqlString(resolvedTarget);
  }

  private getIncrementalDmlStatement(table: dataform.ITable, columns: string[]): string {
    const incrementalQuery = this.getIncrementalQuery(table);
    switch (table.incrementalStrategy) {
      case dataform.IncrementalStrategy.INSERT_OVERWRITE:
        return this.withTempStagingTable(incrementalQuery, (stagingTable) =>
          this.insertOverwrite(table.target, columns, stagingTable, table.bigquery),
        );
      case dataform.IncrementalStrategy.MERGE:
      default:
        return this.isMergeStrategy(table)
          ? this.mergeInto(
              table.target,
              columns,
              `(${incrementalQuery}\n)`,
              table.uniqueKey,
              table.bigquery,
            )
          : this.insertInto(table.target, columns, `(${incrementalQuery}\n) as insertions`);
    }
  }

  private getDynamicIncrementalDmlStatement(table: dataform.ITable, stagingTable: string): string {
    switch (table.incrementalStrategy) {
      case dataform.IncrementalStrategy.INSERT_OVERWRITE:
        return this.insertOverwrite(table.target, undefined, stagingTable, table.bigquery);
      case dataform.IncrementalStrategy.MERGE:
      default:
        return this.isMergeStrategy(table)
          ? this.mergeInto(table.target, undefined, stagingTable, table.uniqueKey, table.bigquery)
          : this.insertInto(table.target, undefined, stagingTable);
    }
  }
}

export function collectEvaluationQueries(
  queryOrAction: QueryOrAction,
  concatenate: boolean,
  queryModifier: (mod: string) => string = (q: string) => q,
): IValidationQuery[] {
  // TODO: The prefix method (via `queryModifier`) is a bit sketchy. For example after
  // attaching the `explain` prefix, a table or operation could look like this:
  // ```
  // explain
  // -- Delete the temporary table, if it exists (perhaps from a previous run).
  // DROP TABLE IF EXISTS "df_integration_test"."load_from_s3_temp" CASCADE;
  // ```
  // which is invalid because the `explain` is interrupted by a comment.
  const validationQueries = new Array<IValidationQuery>();
  if (typeof queryOrAction === "string") {
    validationQueries.push({ query: queryModifier(queryOrAction) });
  } else {
    try {
      if (queryOrAction instanceof dataform.Table) {
        if (queryOrAction.enumType === dataform.TableType.INCREMENTAL) {
          const incrementalTableQueries = queryOrAction.incrementalPreOps.concat(
            queryOrAction.incrementalQuery,
            queryOrAction.incrementalPostOps,
          );
          if (concatenate) {
            validationQueries.push({
              query: concatenateQueries(incrementalTableQueries, queryModifier),
              incremental: true,
            });
          } else {
            incrementalTableQueries.forEach((q) =>
              validationQueries.push({ query: queryModifier(q), incremental: true }),
            );
          }
        }
        const tableQueries = queryOrAction.preOps.concat(
          queryOrAction.query,
          queryOrAction.postOps,
        );
        if (concatenate) {
          validationQueries.push({
            query: concatenateQueries(tableQueries, queryModifier),
          });
        } else {
          tableQueries.forEach((q) => validationQueries.push({ query: queryModifier(q) }));
        }
      } else if (queryOrAction instanceof dataform.Operation) {
        if (concatenate) {
          validationQueries.push({
            query: concatenateQueries(queryOrAction.queries, queryModifier),
          });
        } else {
          queryOrAction.queries.forEach((q) => validationQueries.push({ query: queryModifier(q) }));
        }
      } else if (queryOrAction instanceof dataform.Assertion) {
        validationQueries.push({ query: queryModifier(queryOrAction.query) });
      } else {
        throw new Error("Unrecognized evaluate type.");
      }
    } catch (e) {
      throw new ErrorWithCause(`Error building tasks for evaluation. ${e.message}`, e);
    }
  }
  return validationQueries
    .map((validationQuery) => ({ query: validationQuery.query.trim(), ...validationQuery }))
    .filter((validationQuery) => !!validationQuery.query);
}
