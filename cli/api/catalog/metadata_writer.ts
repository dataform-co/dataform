import { CatalogServiceClient } from "@google-cloud/dataplex";
import { AuthClient } from "google-auth-library";

import { createAuthClient, getGoogleAuthOptions } from "df/cli/api/auth";
import {
  buildCatalogAspects,
  buildUpdateEntryRequest,
  isSupportedCatalogLocation,
} from "df/cli/api/catalog/request_builder";
import type { IStderrLike } from "df/cli/api/lineage/emitter";
import { DEFAULT_UNIVERSE_DOMAIN } from "df/cli/api/universe_domain";
import { coerceAsError } from "df/common/errors/errors";
import { sleep } from "df/common/promises";
import { version } from "df/core/version";
import { dataform } from "df/protos/ts";

export type ICatalogClient = Pick<CatalogServiceClient, "updateEntry" | "getEntry">;
export type CatalogClientProvider = () => ICatalogClient;

const DATAFORM_CLI_LIB_NAME = "dataform-cli";
const NOT_FOUND_MAX_ATTEMPTS = 5;
const NOT_FOUND_INITIAL_DELAY_MILLIS = 1000;
const DEFAULT_DRAIN_TIMEOUT_MS = 15_000;
const MAX_DRAIN_WARNING_TARGETS = 5;

export const CATALOG_RETRY_CONFIG = {
  retryCodes: [4, 8, 13, 14], // DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED, INTERNAL, UNAVAILABLE
  backoffSettings: {
    initialRetryDelayMillis: 100,
    retryDelayMultiplier: 1.3,
    maxRetryDelayMillis: 5000,
    initialRpcTimeoutMillis: 5000,
    rpcTimeoutMultiplier: 1.0,
    maxRpcTimeoutMillis: 5000,
    totalTimeoutMillis: 15000,
  },
};

function isNotFoundError(err: unknown): boolean {
  return Boolean(err && typeof err === "object" && (err as { code?: unknown }).code === 5);
}

function isPermissionDeniedError(err: unknown): boolean {
  return Boolean(err && typeof err === "object" && (err as { code?: unknown }).code === 7);
}

export function createCatalogClientProvider(
  credentials: dataform.IBigQuery,
  sourceClient?: AuthClient,
  authClient: AuthClient | undefined = createAuthClient(credentials, [], sourceClient),
): () => CatalogServiceClient {
  let client: CatalogServiceClient | undefined;
  return () => {
    if (!client) {
      client = new CatalogServiceClient({
        ...getGoogleAuthOptions(credentials, authClient),
        libName: DATAFORM_CLI_LIB_NAME,
        libVersion: version,
      });
    }
    return client;
  };
}

export class KnowledgeCatalogMetadataWriter {
  private readonly credentials: dataform.IBigQuery;
  private readonly clientProvider: CatalogClientProvider;
  private readonly stderr: IStderrLike;
  private readonly sleepFn: (millis: number) => Promise<void>;
  private readonly pending = new Map<Promise<void>, string>();

  constructor(
    credentials: dataform.IBigQuery,
    options?: {
      authClient?: AuthClient;
      sourceClient?: AuthClient;
      clientProvider?: CatalogClientProvider;
      stderr?: IStderrLike;
      sleepFn?: (millis: number) => Promise<void>;
    },
  ) {
    this.credentials = credentials;
    this.clientProvider =
      options?.clientProvider ||
      createCatalogClientProvider(credentials, options?.sourceClient, options?.authClient);
    this.stderr = options?.stderr || process.stderr;
    this.sleepFn = options?.sleepFn || sleep;
  }

  public writeMetadata(
    target: dataform.ITarget,
    location: string | undefined,
    metadata: dataform.IMetadata | null | undefined,
  ): Promise<void> {
    const targetProject = target.database || this.credentials.projectId;
    const targetFqn = `${targetProject}.${target.schema}.${target.name}`;
    const p = this.writeMetadataInternal(target, location, metadata)
      .catch((e) => {
        const err = coerceAsError(e);
        this.stderr.write(
          `Warning: Failed to write Knowledge Catalog metadata for ${targetFqn}: ${err.message}\n`,
        );
      })
      .finally(() => {
        this.pending.delete(p);
      });
    this.pending.set(p, targetFqn);
    return p;
  }

  public async drain(maxWaitMs = DEFAULT_DRAIN_TIMEOUT_MS): Promise<void> {
    if (this.pending.size === 0) {
      return;
    }
    let timeoutId: ReturnType<typeof setTimeout> | undefined;
    let timedOut = false;
    const timeoutPromise = new Promise<void>((resolve) => {
      timeoutId = setTimeout(() => {
        timedOut = true;
        resolve();
      }, maxWaitMs);
    });
    try {
      await Promise.race([Promise.allSettled([...this.pending.keys()]), timeoutPromise]);
    } finally {
      if (timeoutId !== undefined) {
        clearTimeout(timeoutId);
      }
    }
    if (timedOut && this.pending.size > 0) {
      const remaining = [...this.pending.values()];
      const shown = remaining.slice(0, MAX_DRAIN_WARNING_TARGETS).join(", ");
      const extra =
        remaining.length > MAX_DRAIN_WARNING_TARGETS
          ? `, ... and ${remaining.length - MAX_DRAIN_WARNING_TARGETS} more`
          : "";
      this.stderr.write(
        `Warning: Timed out after ${maxWaitMs}ms while ${remaining.length} ` +
          `Knowledge Catalog metadata write(s) were still in progress (${shown}${extra}).\n`,
      );
    }
  }

  private async writeMetadataInternal(
    target: dataform.ITarget,
    location: string | undefined,
    metadata: dataform.IMetadata | null | undefined,
  ): Promise<void> {
    if (!buildCatalogAspects(metadata)) {
      return;
    }

    const targetProject = target.database || this.credentials.projectId;
    const targetFqn = `${targetProject}.${target.schema}.${target.name}`;

    // googleapis.com is the GDU default, including on service-account keys created today.
    // Knowledge Catalog is not supported outside GDU, so skip writes for any other universe.
    const universeDomain = this.credentials.universeDomain?.trim().toLowerCase();
    if (universeDomain && universeDomain !== DEFAULT_UNIVERSE_DOMAIN) {
      this.stderr.write(
        `Warning: Skipping Knowledge Catalog metadata write for ${targetFqn}: ` +
          `Knowledge Catalog is not supported when credentials.universeDomain targets a non-default universe.\n`,
      );
      return;
    }

    const trimmedLocation = location?.trim() || "";

    if (!isSupportedCatalogLocation(trimmedLocation)) {
      this.stderr.write(
        trimmedLocation
          ? `Warning: Skipping Knowledge Catalog metadata write for ${targetFqn}: ` +
              `location "${trimmedLocation}" is not supported by Knowledge Catalog.\n`
          : `Warning: Skipping Knowledge Catalog metadata write for ${targetFqn}: ` +
              `dataset location is unknown.\n`,
      );
      return;
    }

    const request = buildUpdateEntryRequest(targetProject, trimmedLocation, target, metadata);
    if (!request) {
      return;
    }

    const client = this.clientProvider();
    let attempt = 1;
    let delayMillis = NOT_FOUND_INITIAL_DELAY_MILLIS;
    let retriedAfterEntryExists = false;
    while (attempt <= NOT_FOUND_MAX_ATTEMPTS) {
      try {
        await client.updateEntry(request, { retry: CATALOG_RETRY_CONFIG });
        return;
      } catch (e) {
        let entryNotFound = isNotFoundError(e);
        // When a BigQuery table is newly created, UpdateEntry may return PERMISSION_DENIED
        // before the entry is synced in Knowledge Catalog. Check GetEntry to distinguish
        // transient sync delay from genuine IAM denial.
        if (!entryNotFound && isPermissionDeniedError(e) && !retriedAfterEntryExists) {
          try {
            await client.getEntry(
              { name: request.entry.name, view: "BASIC" },
              { retry: CATALOG_RETRY_CONFIG },
            );
            // GetEntry succeeded: the entry may have finished syncing in the window between
            // UpdateEntry and GetEntry. Retry UpdateEntry once immediately (without sleeping)
            // so transient sync races succeed without adding backoff latency for callers that
            // genuinely have get permission but lack update permission.
            retriedAfterEntryExists = true;
            continue;
          } catch (getErr) {
            entryNotFound = isNotFoundError(getErr);
          }
        }

        if (entryNotFound) {
          if (attempt < NOT_FOUND_MAX_ATTEMPTS) {
            attempt++;
            await this.sleepFn(delayMillis);
            delayMillis *= 2;
            continue;
          }
          this.stderr.write(
            `Warning: Skipping Knowledge Catalog metadata write for ${targetFqn}: ` +
              `entry was not found in Knowledge Catalog after ${NOT_FOUND_MAX_ATTEMPTS} attempts.\n`,
          );
          return;
        }

        const err = coerceAsError(e);
        this.stderr.write(
          `Warning: Failed to write Knowledge Catalog metadata for ${targetFqn}: ${err.message}\n`,
        );
        return;
      }
    }
  }
}
