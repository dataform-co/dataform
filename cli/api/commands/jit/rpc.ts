import Long from "long";

import { IDbAdapter, IDbClient } from "df/cli/api/dbadapters";
import { IBigQueryExecutionOptions } from "df/cli/api/dbadapters/bigquery";
import { Structs } from "df/common/protos/structs";
import { dataform } from "df/protos/ts";

export async function handleDbRequest(
  dbadapter: IDbAdapter,
  dbclient: IDbClient,
  method: string,
  request: Uint8Array,
  options?: IBigQueryExecutionOptions,
): Promise<Uint8Array> {
  switch (method) {
    case "Execute":
      return await handleExecute(dbclient, request, options);
    case "ListTables":
      return await handleListTables(dbadapter, request);
    case "GetTable":
      return await handleGetTable(dbadapter, request);
    case "DeleteTable":
      return await handleDeleteTable(dbadapter, request, options);
    default:
      throw new Error(`Unrecognized RPC method: ${method}`);
  }
}

/** The error text sent to the JiT worker for a failed RPC. */
export function rpcErrorMessage(error: unknown): string {
  const message = error instanceof Error ? error.message : String(error);
  return message || "Database request failed without an error message";
}

/** An unset int64 limit decodes to zero, which means that no limit was requested. */
function positiveLimit(limit?: number | Long | null): number | undefined {
  const value = typeof limit === "number" ? limit : limit?.toNumber();
  return value > 0 ? value : undefined;
}

async function handleExecute(
  dbclient: IDbClient,
  request: Uint8Array,
  options?: IBigQueryExecutionOptions,
): Promise<Uint8Array> {
  const executeRequest = dataform.ExecuteRequest.decode(request);
  const executeRequestObj = dataform.ExecuteRequest.toObject(executeRequest, {
    defaults: false,
  });
  const requestOptions = executeRequestObj.bigQueryOptions;

  const results = await dbclient.executeRaw(executeRequest.statement, {
    rowLimit: positiveLimit(executeRequest.rowLimit),
    maximumBytesBilled: positiveLimit(executeRequest.byteLimit),
    params: Structs.toObject(executeRequest.params),
    bigquery: {
      ...options,
      ...requestOptions,
      labels: {
        ...options?.labels,
        ...requestOptions?.labels,
      },
      jobPrefix:
        [options?.jobPrefix, requestOptions?.jobPrefix].filter(Boolean).join("-") || undefined,
    },
  });

  return dataform.ExecuteResponse.encode({
    rows: (results.rows || []).map((row) => Structs.fromObject(row)),
    schemaFields: results.schema || [],
  } as any).finish();
}

async function handleListTables(dbadapter: IDbAdapter, request: Uint8Array): Promise<Uint8Array> {
  const listTablesRequest = dataform.ListTablesRequest.decode(request);
  if (!listTablesRequest.database) {
    throw new Error("ListTablesRequest.database must be supplied");
  }
  const tablesMetadata = await dbadapter.tables(
    listTablesRequest.database,
    listTablesRequest.schema,
  );
  const listTablesResponse = dataform.ListTablesResponse.create({
    tables: tablesMetadata,
  });
  return dataform.ListTablesResponse.encode(listTablesResponse).finish();
}

async function handleGetTable(dbadapter: IDbAdapter, request: Uint8Array): Promise<Uint8Array> {
  const getTableRequest = dataform.GetTableRequest.decode(request);
  const tableMetadata = await dbadapter.table(getTableRequest.target);
  if (!tableMetadata) {
    throw new Error(`Table not found: ${JSON.stringify(getTableRequest.target)}`);
  }
  return dataform.TableMetadata.encode(tableMetadata).finish();
}

async function handleDeleteTable(
  dbadapter: IDbAdapter,
  request: Uint8Array,
  options?: IBigQueryExecutionOptions,
): Promise<Uint8Array> {
  const deleteTableRequest = dataform.DeleteTableRequest.decode(request);
  if (options?.dryRun) {
    return new Uint8Array();
  }
  await dbadapter.deleteTable(deleteTableRequest.target, { bigquery: options });
  return new Uint8Array();
}
