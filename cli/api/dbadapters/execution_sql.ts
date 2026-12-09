import * as crypto from "crypto";
import * as semver from "semver";

import { Task, Tasks } from "df/cli/api/dbadapters/tasks";
import { concatenateQueries, terminateStatements } from "df/cli/api/utils/query_transforms";
import { isLakehouseTarget } from "df/cli/api/utils/targets";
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
    if (!isLakehouseTarget(table.target) && tableMetadata && tableMetadata.type !== baseTableType) {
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
    if (!isLakehouseTarget(table.target) && tableMetadata && tableMetadata.type !== baseTableType) {
      tasks.add(
        Task.statement(this.dropIfExists(table.target, this.oppositeTableType(baseTableType))),
      );
    }

    if (!this.shouldWriteIncrementally(table, runConfig, tableMetadata)) {
      const allowReplace =
        !isLakehouseTarget(table.target) ||
        Boolean(runConfig.fullRefresh && (!table.protected || runConfig.overrideProtected));
      tasks.add(Task.statement(this.createOrReplace(table, allowReplace)));
    } else {
      if (isLakehouseTarget(table.target) && !tableMetadata?.fields?.length) {
        throw new Error(
          `Cannot write incrementally to Lakehouse table ${this.resolveTarget(table.target)} because warehouse metadata is missing schema fields.`,
        );
      }
      const onSchemaChange = table.onSchemaChange ?? dataform.OnSchemaChange.IGNORE;
      switch (onSchemaChange) {
        case dataform.OnSchemaChange.FAIL:
        case dataform.OnSchemaChange.EXTEND:
        case dataform.OnSchemaChange.SYNCHRONIZE:
          this.buildIncrementalSchemaChangeTasks(
            tasks,
            table,
            preOpTasks,
            postOpTasks,
            tableMetadata,
          );
          break;
        case dataform.OnSchemaChange.IGNORE:
          const columns = tableMetadata?.fields?.map((f) => f.name) || [];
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
    tableMetadata?: dataform.ITableMetadata,
  ) {
    const isLakehouse = isLakehouseTarget(table.target);
    const uniqueId = this.uniqueIdGenerator();
    const tempTableName = `${table.target.name}_df_temp_${uniqueId}_empty`;

    const emptyTempTableTarget = isLakehouse
      ? this.resolveScratchTarget(tempTableName)
      : {
          ...table.target,
          name: tempTableName,
        };

    // Note: for Lakehouse targets, `existingColumns` is a build-time snapshot from `tables.get`
    // metadata (whereas the standard 3-part path queries INFORMATION_SCHEMA at execution time), so
    // schema changes made by `incrementalPreOps` are not visible here.
    const existingColumns = isLakehouse ? tableMetadata.fields.map((f) => f.name) : undefined;

    const body = this.incrementalSchemaChangeBody(
      table,
      this.resolveTarget(table.target),
      emptyTempTableTarget,
      preOpTasks,
      postOpTasks,
      existingColumns,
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

  /**
   * Returns the dataset that holds the short-lived schema-inspection table of incremental Lakehouse
   * tables with `onSchemaChange`: `defaultDataset` in `defaultProject` (with suffixes), or null if
   * either of them is not configured.
   */
  public lakehouseScratchDataset(): { database: string; schema: string } | null {
    const baseDefaultDatabase = this.project?.defaultDatabase;
    const baseDefaultSchema = this.project?.defaultSchema;
    if (!baseDefaultDatabase || !baseDefaultSchema) {
      return null;
    }
    return {
      database: this.project.databaseSuffix
        ? `${baseDefaultDatabase}_${this.project.databaseSuffix}`
        : baseDefaultDatabase,
      schema: this.project.schemaSuffix
        ? `${baseDefaultSchema}_${this.project.schemaSuffix}`
        : baseDefaultSchema,
    };
  }

  private resolveScratchTarget(tempTableName: string): dataform.ITarget {
    if (!this.project?.defaultDatabase) {
      throw new Error(
        "When defining an incremental Lakehouse table with onSchemaChange, 'defaultProject' must be defined in workflow_settings.yaml.",
      );
    }
    if (!this.project?.defaultSchema) {
      throw new Error(
        "When defining an incremental Lakehouse table with onSchemaChange, 'defaultDataset' must be defined in workflow_settings.yaml.",
      );
    }
    return { ...this.lakehouseScratchDataset(), name: tempTableName };
  }

  private declareSchemaChangeVariablesSql(table: dataform.ITable): string {
    const onSchemaChange = table.onSchemaChange || dataform.OnSchemaChange.IGNORE;

    let sql = `
-- Declare variables for schema comparison and strategy execution.
DECLARE dataform_columns ARRAY<STRING>;
DECLARE dataform_columns_list STRING;`;

    if (this.isMergeStrategy(table)) {
      sql += `\nDECLARE dataform_columns_merge STRING;`;
    }

    sql += `
DECLARE dataform_temp_table_columns ARRAY<STRUCT<column_name STRING, data_type STRING>>;
DECLARE dataform_columns_added ARRAY<STRUCT<column_name STRING, data_type STRING>>;
DECLARE dataform_columns_removed ARRAY<STRING>;`;

    if (onSchemaChange === dataform.OnSchemaChange.SYNCHRONIZE) {
      sql += `\nDECLARE dataform_invalid_removed_columns ARRAY<STRING>;`;
    }
    return sql;
  }

  private createEmptyTempTableSql(
    emptyTempTableName: string,
    query: string,
    setExpiration = false,
  ): string {
    const optionsClause = setExpiration
      ? "\nOPTIONS(expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 1 DAY))"
      : "";
    return `
-- Create empty table to extract schema of new query.
CREATE OR REPLACE TABLE ${emptyTempTableName}${optionsClause} AS (
  SELECT * FROM (${query}
) AS insertions LIMIT 0
);`;
  }

  private compareSchemasSql(
    target: dataform.ITarget,
    emptyTempTableTarget: dataform.ITarget,
    existingColumns?: string[],
  ): string {
    const setDataformColumnsSql =
      existingColumns !== undefined
        ? `SET dataform_columns = ARRAY<STRING>[${existingColumns
            .map((col) => this.CompilationSql.sqlString(col))
            .join(", ")}];`
        : `SET dataform_columns = (
  SELECT IFNULL(ARRAY_AGG(DISTINCT column_name), [])
  FROM ${this.informationSchemaColumns(target)}
  WHERE table_name = ${this.CompilationSql.sqlString(target.name)}
);`;

    return `
-- Compare schemas
${setDataformColumnsSql}

SET dataform_temp_table_columns = (
  SELECT IFNULL(ARRAY_AGG(STRUCT(column_name, data_type)), [])
  FROM ${this.informationSchemaColumns(emptyTempTableTarget)}
  WHERE table_name = ${this.CompilationSql.sqlString(emptyTempTableTarget.name)}
);

SET dataform_columns_added = (
  SELECT IFNULL(ARRAY_AGG(column_info), [])
  FROM UNNEST(dataform_temp_table_columns) AS column_info
  WHERE column_info.column_name NOT IN UNNEST(dataform_columns)
);
SET dataform_columns_removed = (
  SELECT IFNULL(ARRAY_AGG(column_name), [])
  FROM UNNEST(dataform_columns) AS column_name
  WHERE column_name NOT IN (SELECT col.column_name FROM UNNEST(dataform_temp_table_columns) AS col)
);`;
  }

  private informationSchemaColumns(target: dataform.ITarget): string {
    const prefix = target.database ? `${target.database}.${target.schema}` : target.schema;
    return quoteIdentifierPath(`${prefix}.INFORMATION_SCHEMA.COLUMNS`);
  }

  private validateSchemaChangeStrategySql(
    table: dataform.ITable,
    qualifiedTargetTableName: string,
  ): string {
    const onSchemaChange = table.onSchemaChange || dataform.OnSchemaChange.IGNORE;
    let sql = `
-- Validate schema change strategy (${dataform.OnSchemaChange[onSchemaChange]}).`;

    switch (onSchemaChange) {
      case dataform.OnSchemaChange.FAIL:
        sql += `
IF ARRAY_LENGTH(dataform_columns_added) > 0 OR ARRAY_LENGTH(dataform_columns_removed) > 0 THEN
  RAISE USING MESSAGE = FORMAT(
    "Schema mismatch defined by on_schema_change = 'FAIL'. Added columns: %T, removed columns: %T",
    dataform_columns_added,
    dataform_columns_removed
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
END IF;`;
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
END IF;`;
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
        return `${comment}\n${this.alterTableAddColumnsSql(qualifiedTargetTableName)}`;
      case dataform.OnSchemaChange.SYNCHRONIZE:
        return `${comment}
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
    existingColumns?: string[],
  ): string {
    const emptyTempTableName = this.resolveTarget(emptyTempTableTarget);
    const query = this.getIncrementalQuery(table);
    const coreBody = [
      this.declareSchemaChangeVariablesSql(table),
      // Create a throwaway empty table to validate the new schema
      this.createEmptyTempTableSql(emptyTempTableName, query, isLakehouseTarget(table.target)),
      this.compareSchemasSql(table.target, emptyTempTableTarget, existingColumns),
      this.cleanupSql(emptyTempTableName),
      // Check that the new schema is permitted under the onSchemaChange policy
      this.validateSchemaChangeStrategySql(table, qualifiedTargetTableName),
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

  private createOrReplace(table: dataform.ITable, allowReplace = true) {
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

    return `create ${allowReplace ? "or replace " : ""}${table.materialized ? "materialized " : ""}${this.tableTypeAsSql(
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
