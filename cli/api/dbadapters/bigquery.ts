import {
  BigQuery,
  BigQueryOptions,
  GetTablesResponse,
  TableField,
  TableMetadata,
} from "@google-cloud/bigquery";
import { AuthClient } from "google-auth-library";
import Long from "long";
import { PromisePoolExecutor } from "promise-pool-executor";

import {
  createAuthClient,
  createImpersonatedClient,
  DeferredAuthClient,
  getGoogleAuthOptions,
} from "df/cli/api/auth";
import { KnowledgeCatalogMetadataWriter } from "df/cli/api/catalog/metadata_writer";
import { buildCatalogAspects } from "df/cli/api/catalog/request_builder";
import { collectEvaluationQueries, QueryOrAction } from "df/cli/api/dbadapters/execution_sql";
import {
  IBigQueryError,
  IBigQueryExecutionOptions,
  IDbAdapter,
  IExecutionResult,
  IExecutionResultRaw,
  OnCancel,
} from "df/cli/api/dbadapters/index";
import { parseBigqueryEvalError } from "df/cli/api/utils/error_parsing";
import { LimitedResultSet } from "df/cli/api/utils/results";
import { isLakehouseTarget } from "df/cli/api/utils/targets";
import { coerceAsError } from "df/common/errors/errors";
import { retry, sleep } from "df/common/promises";
import { quoteIdentifierPath } from "df/core/compilation_sql";
import { dataform } from "df/protos/ts";

// Needed to query BigQuery external tables backed by Google Drive.
export const BIGQUERY_EXTRA_SCOPES: readonly string[] = [
  "https://www.googleapis.com/auth/drive.readonly",
];

const BIGQUERY_DATE_RELATED_FIELDS = [
  "BigQueryDate",
  "BigQueryTime",
  "BigQueryTimestamp",
  "BigQueryDatetime",
];

const BIGQUERY_INTERNAL_ERROR_JOB_MAX_ATTEMPTS = 3;
// BigQuery limits table metadata/write operations to 5 per 10 seconds per table. Retrying
// idempotent Lakehouse DDL statements (ALTER TABLE metadata updates and DROP TABLE IF EXISTS)
// with 2s, 4s, 8s exponential backoff (14s total) clears the 10-second sliding window even under
// worst-case consecutive bursts.
const LAKEHOUSE_DDL_RATE_LIMIT_MAX_ATTEMPTS = 4;
const LAKEHOUSE_DDL_RATE_LIMIT_INITIAL_DELAY_MILLIS = 2000;

export { IBigQueryExecutionOptions };

export type BigQueryClientProvider = (projectId?: string) => BigQuery;

export { createAuthClient, createImpersonatedClient, DeferredAuthClient, getGoogleAuthOptions };

/** Maps BigQuery REST API `Table.type` strings to `TableMetadata.Type`. */
export function mapBigQueryTableType(rawType?: string): dataform.TableMetadata.Type {
  switch (rawType) {
    case "TABLE":
      return dataform.TableMetadata.Type.TABLE;
    case "VIEW":
      return dataform.TableMetadata.Type.VIEW;
    case "MATERIALIZED_VIEW":
      return dataform.TableMetadata.Type.MATERIALIZED_VIEW;
    case "EXTERNAL":
      return dataform.TableMetadata.Type.EXTERNAL;
    case "SNAPSHOT":
      return dataform.TableMetadata.Type.SNAPSHOT;
    default:
      return dataform.TableMetadata.Type.UNKNOWN;
  }
}

/** Returns whether `actionDescriptor` carries BigQuery table metadata (`description`, `columns`, or `labels`). */
export function hasBigQueryTableMetadata(
  actionDescriptor: dataform.IActionDescriptor | null | undefined,
): boolean {
  return (
    !!actionDescriptor?.description ||
    !!actionDescriptor?.columns?.length ||
    Object.keys(actionDescriptor?.bigqueryLabels || {}).length > 0
  );
}

/**
 * Builds the BigQuery client options for the given credentials. When `credentials.credentials`
 * (a service account key) is empty, the client authenticates with Application Default Credentials.
 * When `authClient` is given (see `createAuthClient()`), the client authenticates with it instead.
 */
export function getBigQueryClientOptions(
  credentials: dataform.IBigQuery,
  projectId?: string,
  authClient?: AuthClient,
): BigQueryOptions {
  return {
    projectId: projectId || credentials.projectId,
    scopes: [...BIGQUERY_EXTRA_SCOPES],
    // Unset proto string fields read as "", which BigQuery rejects as a job location. Pass
    // undefined instead so that BigQuery auto-selects the location.
    location: credentials.location || undefined,
    universeDomain: credentials.universeDomain || undefined,
    ...getGoogleAuthOptions(credentials, authClient),
  };
}

export function createBigQueryClientProvider(
  credentials: dataform.IBigQuery,
  sourceClient?: AuthClient,
): BigQueryClientProvider {
  const clients = new Map<string, BigQuery>();
  // Shared by the clients of all projects, so that they reuse the same impersonated token.
  const authClient = createAuthClient(credentials, BIGQUERY_EXTRA_SCOPES, sourceClient);
  return (projectId?: string) => {
    projectId = projectId || credentials.projectId;
    if (!clients.has(projectId)) {
      clients.set(
        projectId,
        new BigQuery(getBigQueryClientOptions(credentials, projectId, authClient)),
      );
    }
    return clients.get(projectId);
  };
}

export class BigQueryDbAdapter implements IDbAdapter {
  private pool: PromisePoolExecutor;
  private bigQueryCredentials: dataform.IBigQuery;
  private clientProvider: BigQueryClientProvider;
  private knowledgeCatalogMetadataWriter: KnowledgeCatalogMetadataWriter;
  private sleepFn: (millis: number) => Promise<void>;

  constructor(
    credentials: dataform.IBigQuery,
    options?: {
      concurrencyLimit?: number;
      clientProvider?: BigQueryClientProvider;
      knowledgeCatalogMetadataWriter?: KnowledgeCatalogMetadataWriter;
      sleepFn?: (millis: number) => Promise<void>;
    },
  ) {
    this.bigQueryCredentials = credentials;
    this.clientProvider = options?.clientProvider || createBigQueryClientProvider(credentials);
    this.knowledgeCatalogMetadataWriter =
      options?.knowledgeCatalogMetadataWriter || new KnowledgeCatalogMetadataWriter(credentials);
    this.sleepFn = options?.sleepFn || sleep;

    // Bigquery allows 50 concurrent queries, and a rate limit of 100/user/second by default.
    // These limits should be safely low enough for most projects.
    this.pool = new PromisePoolExecutor({
      concurrencyLimit: options?.concurrencyLimit,
      frequencyWindow: 1000,
      frequencyLimit: 30,
    });
  }

  public async execute(
    statement: string,
    options: {
      params?: { [name: string]: any };
      onCancel?: OnCancel;
      interactive?: boolean;
      rowLimit?: number;
      byteLimit?: number;
      bigquery?: IBigQueryExecutionOptions;
    } = { interactive: false, rowLimit: 1000, byteLimit: 1024 * 1024 },
  ): Promise<IExecutionResult> {
    if (options?.interactive && options?.bigquery?.labels) {
      throw new Error("BigQuery job labels may not be set for interactive queries.");
    }

    if (!statement) {
      throw new Error("Query string cannot be empty");
    }
    return this.pool
      .addSingleTask({
        generator: () =>
          options?.interactive
            ? this.runQuery(
                statement,
                options?.params,
                options?.rowLimit,
                options?.byteLimit,
                options.bigquery?.location,
              )
            : this.createQueryJob(
                statement,
                options?.params,
                options?.rowLimit,
                options?.byteLimit,
                options?.onCancel,
                options?.bigquery?.labels,
                options?.bigquery?.location,
                options?.bigquery?.jobPrefix,
                options?.bigquery?.dryRun,
                options?.bigquery?.reservation,
              ),
      })
      .promise();
  }

  public async executeRaw(
    statement: string,
    options: {
      params?: { [name: string]: any };
      rowLimit?: number;
      maximumBytesBilled?: number;
      bigquery?: IBigQueryExecutionOptions;
    } = {},
  ): Promise<IExecutionResultRaw> {
    if (!statement) {
      throw new Error("Query string cannot be empty");
    }
    return this.pool
      .addSingleTask({
        generator: async () => {
          const query = {
            ...this.prepareQueryOptions(
              statement,
              options.rowLimit,
              options.bigquery,
              options.params,
            ),
            maximumBytesBilled:
              options.maximumBytesBilled !== undefined
                ? String(options.maximumBytesBilled)
                : undefined,
            skipParsing: true,
          };
          // A dry run returns no rows and its result has no next page to follow, so the row limit
          // only applies to a real run.
          const { rows, schemaFields } =
            options.rowLimit && !options.bigquery?.dryRun
              ? await this.queryRawRowsUpToLimit(query, options.rowLimit)
              : await this.queryAllRawRows(query);
          const schema = schemaFields?.map((field: any) => convertField(field));
          return { rows, schema, metadata: {} };
        },
      })
      .promise();
  }

  private async queryAllRawRows(query: object) {
    const [rows, , apiResponse] = await this.getClient().query(query as any);
    return { rows, schemaFields: apiResponse?.schema?.fields };
  }

  /**
   * Returns at most rowLimit rows of a query.
   *
   * The client uses maxResults in the query only as a page size and then fetches every page.
   * Passing maxResults as an option makes it return a single page instead. That page is empty
   * while the query is still running and can hold fewer than rowLimit rows when the rows are
   * large, so the next pages are requested until the limit is reached or no page is left.
   */
  private async queryRawRowsUpToLimit(query: object, rowLimit: number) {
    let [pageRows, nextPage, apiResponse]: any[] = await this.getClient().query(query as any, {
      maxResults: rowLimit,
    });
    let rows: any[] = pageRows;
    let schemaFields = apiResponse?.schema?.fields;
    while (nextPage && rows.length < rowLimit) {
      [pageRows, nextPage, apiResponse] = await nextPage.job.getQueryResults({
        ...nextPage,
        maxResults: rowLimit - rows.length,
      });
      rows = rows.concat(pageRows);
      schemaFields = schemaFields ?? apiResponse?.schema?.fields;
    }
    return { rows: rows.slice(0, rowLimit), schemaFields };
  }

  public async evaluate(queryOrAction: QueryOrAction) {
    const validationQueries = collectEvaluationQueries(queryOrAction, true);

    return await Promise.all(
      validationQueries.map(async ({ query, incremental }) => {
        try {
          await this.pool
            .addSingleTask({
              generator: () =>
                this.getClient().query({
                  useLegacySql: false,
                  query,
                  dryRun: true,
                }),
            })
            .promise();
          return dataform.QueryEvaluation.create({
            status: dataform.QueryEvaluation.QueryEvaluationStatus.SUCCESS,
            incremental,
            query,
          });
        } catch (e) {
          return {
            status: dataform.QueryEvaluation.QueryEvaluationStatus.FAILURE,
            error: parseBigqueryEvalError(e),
            incremental,
            query,
          };
        }
      }),
    );
  }

  public async tables(database: string, schema?: string): Promise<dataform.ITableMetadata[]> {
    const datasetIds = schema ? [schema] : await this.schemas(database);
    const tablesMetadata: dataform.ITableMetadata[] = [];

    await Promise.all(
      datasetIds.map(async (datasetId) => {
        let tables: GetTablesResponse[0];
        try {
          [tables] = await this.getClient(database)
            .dataset(datasetId)
            .getTables({ autoPaginate: true, maxResults: 1000 });
        } catch (e) {
          if (e?.code === 404 || e?.errors?.[0]?.reason === "notFound") {
            // The dataset may not exist yet (e.g. before any action writes to it).
            return;
          }
          throw coerceAsError(e);
        }
        await Promise.all(
          tables.map(async (table) => {
            const metadata = await this.table({
              database,
              schema: datasetId,
              name: table.id,
            });
            if (metadata) {
              tablesMetadata.push(metadata);
            }
          }),
        );
      }),
    );

    return tablesMetadata;
  }

  public async table(target: dataform.ITarget): Promise<dataform.ITableMetadata> {
    const metadata = await this.getMetadata(target);

    if (!metadata) {
      return null;
    }

    // Database isn't checked for equality as it's not always presented to the compiled graph, but
    // IS always available in the warehouse.
    if (
      metadata.tableReference.datasetId !== target.schema ||
      metadata.tableReference.tableId !== target.name
    ) {
      const metadataTarget = {
        database: metadata.tableReference.projectId,
        schema: metadata.tableReference.datasetId,
        name: metadata.tableReference.tableId,
      };
      throw new Error(
        `Target ${JSON.stringify(metadataTarget)} does not match requested target ${JSON.stringify(
          target,
        )}.`,
      );
    }

    return dataform.TableMetadata.create({
      type: mapBigQueryTableType(metadata.type),
      target,
      fields: metadata.schema?.fields?.map((field) => convertField(field)),
      lastUpdatedMillis: metadata.lastModifiedTime
        ? Long.fromString(metadata.lastModifiedTime)
        : Long.ZERO,
      description: metadata.description,
      labels: metadata.labels,
      bigquery: {
        hasStreamingBuffer: !!metadata.streamingBuffer,
        rawType: metadata.type || undefined,
      },
    });
  }

  public async deleteTable(
    target: dataform.ITarget,
    options?: { bigquery?: IBigQueryExecutionOptions },
  ): Promise<void> {
    if (isLakehouseTarget(target)) {
      // Unlike read-only `tables.get`, BigQuery rejects REST `tables.delete` on Iceberg REST
      // Catalog tables with HTTP 400 ("Biglake resources cannot be modified in BigQuery."), so drop
      // them via 4-part SQL instead.
      if (!target.database) {
        throw new Error(
          `Cannot delete Lakehouse table "${target.schema}.${target.name}" without a target database (project).`,
        );
      }
      await this.executeWithRateLimitRetry(
        `drop table if exists ${quoteIdentifierPath(`${target.database}.${target.schema}.${target.name}`)}`,
        options,
      );
      return;
    }

    await this.getClient(target.database)
      .dataset(target.schema)
      .table(target.name)
      .delete({ ignoreNotFound: true });
  }

  public async schemas(database?: string): Promise<string[]> {
    const data = await this.getClient(database).getDatasets({
      autoPaginate: true,
      maxResults: 1000,
    });
    return data[0].map((dataset) => dataset.id);
  }

  public async setMetadata(
    action: dataform.IExecutionAction,
    options?: { bigquery?: IBigQueryExecutionOptions },
  ): Promise<void> {
    const { target, actionDescriptor } = action;
    const hasBqMetadata = hasBigQueryTableMetadata(actionDescriptor);
    const hasCatalogMetadata = !!buildCatalogAspects(actionDescriptor?.metadata);
    if (!hasBqMetadata && !hasCatalogMetadata) {
      return;
    }

    if (isLakehouseTarget(target)) {
      if (hasBqMetadata) {
        await this.setLakehouseMetadata(target, actionDescriptor, options);
      }
      // Knowledge Catalog entries for BigQuery use the 3-part `@bigquery` entry group
      // (`datasets/<dataset>/tables/<table>`), which does not apply to 4-part Lakehouse
      // (BigLake Iceberg) tables, so skip Knowledge Catalog writes for Lakehouse targets.
      return;
    }

    const metadata = await this.getMetadata(target);
    if (hasBqMetadata) {
      const schemaWithDescription = addDescriptionToMetadata(
        actionDescriptor.columns,
        metadata.schema.fields,
      );

      await this.getClient(target.database).dataset(target.schema).table(target.name).setMetadata({
        description: actionDescriptor.description,
        schema: schemaWithDescription,
        labels: actionDescriptor.bigqueryLabels,
      });
    }

    if (hasCatalogMetadata) {
      void this.knowledgeCatalogMetadataWriter.writeMetadata(
        target,
        metadata?.location || this.bigQueryCredentials.location,
        actionDescriptor.metadata,
      );
    }
  }

  public async drainMetadataWrites(maxWaitMs?: number): Promise<void> {
    await this.knowledgeCatalogMetadataWriter.drain(maxWaitMs);
  }

  private async setLakehouseMetadata(
    target: dataform.ITarget,
    actionDescriptor?: dataform.IActionDescriptor | null,
    options?: { bigquery?: IBigQueryExecutionOptions },
  ): Promise<void> {
    if (!target.database) {
      throw new Error(
        `Cannot set metadata on Lakehouse table "${target.schema}.${target.name}" without a target database (project).`,
      );
    }
    if (!actionDescriptor) {
      return;
    }
    // BigQuery's tables.patch REST endpoint rejects 4-part Lakehouse Iceberg tables, so apply
    // table and top-level column descriptions via SQL DDL instead. BigQuery does not allow
    // mixing table SET OPTIONS and ALTER COLUMN in a single ALTER TABLE statement, so execute
    // each statement independently with rate-limit retry so an already completed table
    // description update is never re-executed if the column update hits the 5/10s limit.
    const qualifiedTable = quoteIdentifierPath(
      `${target.database}.${target.schema}.${target.name}`,
    );
    const tableDescriptionSql =
      actionDescriptor.description != null && actionDescriptor.description !== ""
        ? escapeSqlStringLiteral(actionDescriptor.description)
        : "NULL";
    const statements: string[] = [
      `ALTER TABLE ${qualifiedTable} SET OPTIONS(description = ${tableDescriptionSql});`,
    ];
    const alterColumns = (actionDescriptor.columns || [])
      .filter((col) => col.path?.length === 1 && !!col.path[0])
      .map((col) => {
        const colDescriptionSql =
          col.description != null && col.description !== ""
            ? escapeSqlStringLiteral(col.description)
            : "NULL";
        return `ALTER COLUMN IF EXISTS ${quoteIdentifierPath(col.path[0])} SET OPTIONS(description = ${colDescriptionSql})`;
      });
    if (alterColumns.length > 0) {
      statements.push(`ALTER TABLE ${qualifiedTable} ${alterColumns.join(", ")};`);
    }

    for (const statement of statements) {
      await this.executeWithRateLimitRetry(statement, options);
    }
  }

  private async executeWithRateLimitRetry(
    statement: string,
    options?: { bigquery?: IBigQueryExecutionOptions },
  ): Promise<void> {
    let delayMillis = LAKEHOUSE_DDL_RATE_LIMIT_INITIAL_DELAY_MILLIS;
    for (let attempt = 1; ; attempt++) {
      try {
        await this.execute(statement, { bigquery: options?.bigquery });
        return;
      } catch (e) {
        if (attempt >= LAKEHOUSE_DDL_RATE_LIMIT_MAX_ATTEMPTS || !isBigQueryRateLimitError(e)) {
          throw e;
        }
        await this.sleepFn(delayMillis);
        delayMillis *= 2;
      }
    }
  }

  private async getMetadata(target: dataform.ITarget): Promise<TableMetadata> {
    try {
      const table = await this.getClient(target.database)
        .dataset(target.schema)
        .table(target.name)
        .getMetadata();
      return table?.[0];
    } catch (e) {
      if (e?.code === 404 || e?.errors?.[0]?.reason === "notFound") {
        // if the table can't be found, just return null
        return null;
      }
      // otherwise throw the error as normal
      throw coerceAsError(e);
    }
  }

  private getClient(projectId?: string) {
    return this.clientProvider(projectId);
  }

  private async runQuery(
    query: string,
    params?: { [name: string]: any },
    rowLimit?: number,
    byteLimit?: number,
    location?: string,
  ): Promise<IExecutionResult> {
    const results = await new Promise<any[]>((resolve, reject) => {
      const allRows = new LimitedResultSet({
        rowLimit,
        byteLimit,
      });
      const stream = this.getClient().createQueryStream({
        query,
        params,
        location,
      });
      stream
        .on("error", (e) => reject(coerceAsError(e)))
        .on("data", (row) => {
          if (!allRows.push(row)) {
            stream.end();
          }
        })
        .on("end", () => {
          resolve(allRows.rows);
        });
    });
    return { rows: cleanRows(results), metadata: {} };
  }

  private prepareQueryOptions(
    query: string,
    rowLimit?: number,
    bigqueryOptions?: IBigQueryExecutionOptions,
    params?: { [name: string]: any },
  ) {
    return {
      query,
      useLegacySql: false,
      jobPrefix: "dataform-" + (bigqueryOptions?.jobPrefix ? `${bigqueryOptions.jobPrefix}-` : ""),
      location: bigqueryOptions?.location,
      maxResults: rowLimit,
      labels: bigqueryOptions?.labels,
      dryRun: bigqueryOptions?.dryRun,
      reservation: bigqueryOptions?.reservation,
      params,
    };
  }

  private async createQueryJob(
    query: string,
    params?: { [name: string]: any },
    rowLimit?: number,
    byteLimit?: number,
    onCancel?: OnCancel,
    labels?: { [label: string]: string },
    location?: string,
    jobPrefix?: string,
    dryRun?: boolean,
    reservation?: string,
  ): Promise<IExecutionResult> {
    let isCancelled = false;
    onCancel?.(() => (isCancelled = true));

    return retry(
      async () => {
        try {
          const job = await this.getClient().createQueryJob(
            this.prepareQueryOptions(
              query,
              rowLimit,
              {
                labels,
                location,
                jobPrefix,
                dryRun,
                reservation,
              },
              params,
            ) as any,
          );
          if (dryRun) {
            // Dry-run jobs aren't persisted, so their results can't be read. The job resource
            // returned on creation already has the statistics.
            if (isCancelled) {
              throw new Error("Query cancelled.");
            }
            return { rows: [], metadata: jobStatisticsMetadata(job[0].metadata) };
          }
          const resultStream = job[0].getQueryResultsStream();
          return new Promise<IExecutionResult>((resolve, reject) => {
            if (isCancelled) {
              resultStream.end();
              reject(new Error("Query cancelled."));
              return;
            }
            onCancel?.(() => {
              resultStream.end();
              reject(new Error("Query cancelled."));
            });

            const results = new LimitedResultSet({
              rowLimit,
              byteLimit,
            });
            resultStream
              .on("error", async (e: IBigQueryError) => {
                try {
                  const [jobMetadata] = await job[0].getMetadata();
                  if (!!jobMetadata.status?.errorResult) {
                    const error = createBigQueryError(jobMetadata);
                    reject(error);
                  }
                } catch (metadataError) {
                  reject(metadataError);
                }
                reject(e);
              })
              .on("data", (row) => {
                if (!results.push(row)) {
                  resultStream.end();
                }
              })
              .on("end", async () => {
                try {
                  const [jobMetadata] = await job[0].getMetadata();
                  if (!!jobMetadata.status?.errorResult) {
                    const error = createBigQueryError(jobMetadata);
                    reject(error);
                    return;
                  }
                  resolve({
                    rows: results.rows,
                    metadata: {
                      bigquery: {
                        jobId: jobMetadata.jobReference.jobId,
                        totalBytesBilled: jobMetadata.statistics.query.totalBytesBilled
                          ? Long.fromString(jobMetadata.statistics.query.totalBytesBilled)
                          : Long.ZERO,
                        ...jobStatisticsMetadata(jobMetadata).bigquery,
                      },
                    },
                  });
                } catch (e) {
                  reject(e);
                }
              });
          });
        } catch (e) {
          throw coerceAsError(e);
        }
      },
      BIGQUERY_INTERNAL_ERROR_JOB_MAX_ATTEMPTS,
      (e) => e.message?.includes("Retrying the job may solve the problem"),
    );
  }
}

function cleanRows(rows: any[]) {
  if (rows.length === 0) {
    return rows;
  }

  const sampleData = rows[0];
  const fieldsWithBigQueryDates = Object.keys(sampleData).filter(
    (key) =>
      sampleData[key] &&
      sampleData[key].constructor &&
      BIGQUERY_DATE_RELATED_FIELDS.includes(sampleData[key].constructor.name),
  );
  fieldsWithBigQueryDates.forEach((dateField) => {
    rows.forEach(
      (row) => (row[dateField] = row[dateField] ? row[dateField].value : row[dateField]),
    );
  });
  return rows;
}

function convertField(field: TableField): dataform.IField {
  const result: dataform.IField = {
    name: field.name,
    flags: field.mode === "REPEATED" ? [dataform.Field.Flag.REPEATED] : [],
    description: field.description,
  };
  if (field.type === "RECORD" || field.type === "STRUCT") {
    result.struct = dataform.Fields.create({
      fields: field.fields.map((innerField) => convertField(innerField)),
    });
  } else {
    result.primitive = convertFieldType(field.type);
  }
  return dataform.Field.create(result);
}

// Statistics shared by dry and real runs, filled in whenever BigQuery reports them. Which ones
// BigQuery reports depends on the statement and on whether it's a dry run.
// See: https://cloud.google.com/bigquery/docs/reference/rest/v2/Job#JobStatistics2
function jobStatisticsMetadata(jobMetadata: any): dataform.IExecutionMetadata {
  const statistics = jobMetadata?.statistics?.query || {};
  return {
    bigquery: {
      totalBytesProcessed: statistics.totalBytesProcessed
        ? Long.fromString(statistics.totalBytesProcessed)
        : Long.ZERO,
      // BigQuery leaves out empty lists, so a missing list can't be told apart from an empty one.
      // Either way, [] means none were reported.
      referencedTables: (statistics.referencedTables || []).map(
        (table: { projectId: string; datasetId: string; tableId: string }) =>
          dataform.Target.create({
            database: table.projectId,
            schema: table.datasetId,
            name: table.tableId,
          }),
      ),
      schemaFields: (statistics.schema?.fields || []).map((field: TableField) =>
        convertField(field),
      ),
    },
  };
}

// See: https://cloud.google.com/bigquery/docs/reference/rest/v2/tables#TableFieldSchema
function convertFieldType(type: string) {
  switch (String(type).toUpperCase()) {
    case "FLOAT":
    case "FLOAT64":
      return dataform.Field.Primitive.FLOAT;
    case "INTEGER":
    case "INT64":
      return dataform.Field.Primitive.INTEGER;
    case "NUMERIC":
      return dataform.Field.Primitive.NUMERIC;
    case "BOOL":
    case "BOOLEAN":
      return dataform.Field.Primitive.BOOLEAN;
    case "STRING":
      return dataform.Field.Primitive.STRING;
    case "DATE":
      return dataform.Field.Primitive.DATE;
    case "DATETIME":
      return dataform.Field.Primitive.DATETIME;
    case "TIMESTAMP":
      return dataform.Field.Primitive.TIMESTAMP;
    case "TIME":
      return dataform.Field.Primitive.TIME;
    case "BYTES":
      return dataform.Field.Primitive.BYTES;
    case "GEOGRAPHY":
      return dataform.Field.Primitive.GEOGRAPHY;
    case "BIGNUMERIC":
      return dataform.Field.Primitive.BIGNUMERIC;
    case "JSON":
      return dataform.Field.Primitive.JSON;
    case "INTERVAL":
      return dataform.Field.Primitive.INTERVAL;
    default:
      return dataform.Field.Primitive.UNKNOWN;
  }
}

/** Whether two column paths have the same segments in the same order. */
function isSameColumnPath(left: string[], right: string[]): boolean {
  return left.length === right.length && left.every((segment, index) => segment === right[index]);
}

function addDescriptionToMetadata(
  columnDescriptions: dataform.IColumnDescriptor[],
  metadataArray: TableField[],
): TableField[] {
  if (!columnDescriptions) {
    return metadataArray;
  }
  const findDescription = (path: string[]) =>
    columnDescriptions.find((column) => isSameColumnPath(column.path ?? [], path));

  const mapDescriptionToMetadata = (metadata: TableField, path: string[]) => {
    const description = findDescription(path);
    if (description) {
      metadata.description = description.description;
      if (description.bigqueryPolicyTags?.length > 0) {
        metadata.policyTags = {
          names: description.bigqueryPolicyTags,
        };
      }
    }

    if (metadata.fields) {
      metadata.fields = metadata.fields.map((nestedMetadata) =>
        mapDescriptionToMetadata(nestedMetadata, [...path, nestedMetadata.name]),
      );
    }

    return metadata;
  };

  const newMetadata = metadataArray.map((metaItem) =>
    mapDescriptionToMetadata(metaItem, [metaItem.name]),
  );
  return newMetadata;
}

function createBigQueryError(jobMetadata: any): IBigQueryError {
  const error: IBigQueryError = new Error(jobMetadata.status.errorResult.message);
  if (jobMetadata.status.errorResult.reason) {
    error.reason = jobMetadata.status.errorResult.reason;
  }
  if (jobMetadata.jobReference && jobMetadata.jobReference.jobId) {
    error.metadata = {
      bigquery: {
        jobId: jobMetadata.jobReference.jobId,
      },
    };
  }
  return error;
}

function isBigQueryRateLimitError(err: unknown): boolean {
  if (err && typeof err === "object") {
    const bqErr = err as { reason?: unknown; errors?: unknown };
    if (
      bqErr.reason === "rateLimitExceeded" ||
      (Array.isArray(bqErr.errors) &&
        bqErr.errors.some(
          (item) =>
            item &&
            typeof item === "object" &&
            (item as { reason?: unknown }).reason === "rateLimitExceeded",
        ))
    ) {
      return true;
    }
  }
  const message = err instanceof Error ? err.message : String(err ?? "");
  return /Exceeded rate limits: too many table update operations for this table/i.test(message);
}

function escapeSqlStringLiteral(value: string): string {
  return `'${value
    .replace(/\\/g, "\\\\")
    .replace(/'/g, "\\'")
    .replace(/\n/g, "\\n")
    .replace(/\r/g, "\\r")}'`;
}
