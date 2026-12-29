import { expect } from "chai";
import { Impersonated } from "google-auth-library";

import {
  createCatalogClientProvider,
  ICatalogClient,
  KnowledgeCatalogMetadataWriter,
} from "df/cli/api/catalog/metadata_writer";
import {
  GENERIC_ASPECT_KEY,
  GENERIC_ASPECT_TYPE,
  IUpdateEntryRequest,
  OVERVIEW_ASPECT_KEY,
  OVERVIEW_ASPECT_TYPE,
} from "df/cli/api/catalog/request_builder";
import { FakeSourceClient } from "df/cli/api/testing/fake_source_client";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";

function createMockCatalogClient(
  overrides: Partial<ICatalogClient> & Pick<ICatalogClient, "updateEntry">,
): ICatalogClient {
  return {
    getEntry: (async () => [{}]) as ICatalogClient["getEntry"],
    ...overrides,
  };
}

suite("@dataform/cli/catalog/metadata_writer", () => {
  test("calls updateEntry for single-region dataset with overview and generic aspects", async () => {
    const capturedRequests: IUpdateEntryRequest[] = [];
    const stderrMessages: string[] = [];

    const mockClient = createMockCatalogClient({
      updateEntry: (async (req: IUpdateEntryRequest) => {
        capturedRequests.push(req);
        return [{}];
      }) as ICatalogClient["updateEntry"],
    });

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "us-central1" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
      },
    );

    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "my_table" },
      "us-central1",
      dataform.Metadata.create({
        overview: "Table overview.",
        extraProperties: {
          fields: {
            generic: {
              structValue: {
                fields: {
                  system: { stringValue: "BigQuery" },
                  type: { stringValue: "table" },
                },
              },
            },
          },
        },
      }),
    );

    expect(stderrMessages).to.deep.equal([]);
    expect(capturedRequests).to.deep.equal([
      {
        entry: {
          name:
            "projects/target-proj/locations/us-central1/entryGroups/@bigquery/entries/" +
            "bigquery.googleapis.com/projects/target-proj/datasets/my_dataset/tables/my_table",
          aspects: {
            [OVERVIEW_ASPECT_KEY]: {
              aspectType: OVERVIEW_ASPECT_TYPE,
              data: {
                fields: {
                  content: { stringValue: "Table overview." },
                },
              },
            },
            [GENERIC_ASPECT_KEY]: {
              aspectType: GENERIC_ASPECT_TYPE,
              data: {
                fields: {
                  system: { stringValue: "BigQuery" },
                  type: { stringValue: "table" },
                },
              },
            },
          },
        },
        updateMask: {
          paths: ["aspects"],
        },
      },
    ]);
  });

  test("calls updateEntry for US/EU multi-region locations using lowercased location", async () => {
    const capturedRequests: IUpdateEntryRequest[] = [];
    const stderrMessages: string[] = [];

    const mockClient = createMockCatalogClient({
      updateEntry: (async (req: IUpdateEntryRequest) => {
        capturedRequests.push(req);
        return [{}];
      }) as ICatalogClient["updateEntry"],
    });

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "US" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
      },
    );

    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "my_table" },
      "US",
      dataform.Metadata.create({ overview: "Table overview." }),
    );

    expect(stderrMessages).to.deep.equal([]);
    expect(capturedRequests[0]?.entry?.name).to.equal(
      "projects/target-proj/locations/us/entryGroups/@bigquery/entries/" +
        "bigquery.googleapis.com/projects/target-proj/datasets/my_dataset/tables/my_table",
    );
  });

  test("logs warning and skips updateEntry for unsupported locations (e.g. ASIA)", async () => {
    let clientCalled = false;
    const stderrMessages: string[] = [];

    const mockClient = createMockCatalogClient({
      updateEntry: (async () => {
        clientCalled = true;
        return [{}];
      }) as ICatalogClient["updateEntry"],
    });

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "ASIA" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
      },
    );

    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "my_table" },
      "ASIA",
      dataform.Metadata.create({ overview: "Table overview." }),
    );

    expect(clientCalled).to.equal(false);
    expect(stderrMessages).to.deep.equal([
      "Warning: Skipping Knowledge Catalog metadata write for target-proj.my_dataset.my_table: " +
        'location "ASIA" is not supported by Knowledge Catalog.\n',
    ]);
  });

  test("logs warning and skips updateEntry for non-default universeDomain without instantiating client", async () => {
    let clientProviderCalled = false;
    const stderrMessages: string[] = [];

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({
        projectId: "default-proj",
        location: "us-central1",
        universeDomain: "s3nsapis.fr",
      }),
      {
        clientProvider: () => {
          clientProviderCalled = true;
          throw new Error("Should not be called");
        },
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
      },
    );

    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "my_table" },
      "us-central1",
      dataform.Metadata.create({ overview: "Table overview." }),
    );

    expect(clientProviderCalled).to.equal(false);
    expect(stderrMessages).to.deep.equal([
      "Warning: Skipping Knowledge Catalog metadata write for target-proj.my_dataset.my_table: " +
        "Knowledge Catalog is not supported when credentials.universeDomain targets a non-default universe.\n",
    ]);
  });

  test("calls updateEntry when universeDomain is googleapis.com (GDU)", async () => {
    for (const universeDomain of ["googleapis.com", " googleapis.com ", "GOOGLEAPIS.COM"]) {
      const capturedRequests: IUpdateEntryRequest[] = [];
      const stderrMessages: string[] = [];

      const mockClient = createMockCatalogClient({
        updateEntry: (async (req: IUpdateEntryRequest) => {
          capturedRequests.push(req);
          return [{}];
        }) as ICatalogClient["updateEntry"],
      });

      const writer = new KnowledgeCatalogMetadataWriter(
        dataform.BigQuery.create({
          projectId: "default-proj",
          location: "us-central1",
          universeDomain,
        }),
        {
          clientProvider: () => mockClient,
          stderr: { write: (msg: string) => stderrMessages.push(msg) },
        },
      );

      await writer.writeMetadata(
        { database: "target-proj", schema: "my_dataset", name: "my_table" },
        "us-central1",
        dataform.Metadata.create({ overview: "Table overview." }),
      );

      expect(stderrMessages).to.deep.equal([]);
      expect(capturedRequests).to.have.lengthOf(1);
    }
  });

  test("does not instantiate client or log warning when metadata has no supported aspects", async () => {
    let clientProviderCalled = false;
    const stderrMessages: string[] = [];

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "US" }),
      {
        clientProvider: () => {
          clientProviderCalled = true;
          throw new Error("Should not be called");
        },
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
      },
    );

    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "my_table" },
      "US",
      dataform.Metadata.create({}),
    );

    expect(clientProviderCalled).to.equal(false);
    expect(stderrMessages).to.deep.equal([]);
  });

  test("logs per-entry warning on PERMISSION_DENIED without disabling other entries in the same project", async () => {
    const attemptedEntries: string[] = [];
    const stderrMessages: string[] = [];

    const mockClient: ICatalogClient = {
      updateEntry: (async (req: IUpdateEntryRequest) => {
        const entryName = req.entry?.name || "";
        attemptedEntries.push(entryName);
        if (entryName.endsWith("/tables/table_1")) {
          const err = new Error(
            "7 PERMISSION_DENIED: Permission 'dataplex.entries.update' denied on resource.",
          ) as Error & { code: number };
          err.code = 7;
          throw err;
        }
        return [{}];
      }) as ICatalogClient["updateEntry"],
      getEntry: (async () => {
        const err = new Error("7 PERMISSION_DENIED: missing dataplex.entries.get") as Error & {
          code: number;
        };
        err.code = 7;
        throw err;
      }) as ICatalogClient["getEntry"],
    };

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "us-central1" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
      },
    );

    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "table_1" },
      "us-central1",
      dataform.Metadata.create({ overview: "Table 1 overview." }),
    );
    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "table_2" },
      "us-central1",
      dataform.Metadata.create({ overview: "Table 2 overview." }),
    );

    expect(attemptedEntries).to.deep.equal([
      "projects/target-proj/locations/us-central1/entryGroups/@bigquery/entries/" +
        "bigquery.googleapis.com/projects/target-proj/datasets/my_dataset/tables/table_1",
      "projects/target-proj/locations/us-central1/entryGroups/@bigquery/entries/" +
        "bigquery.googleapis.com/projects/target-proj/datasets/my_dataset/tables/table_2",
    ]);
    expect(stderrMessages.length).to.equal(1);
    expect(stderrMessages[0]).to.include(
      "Warning: Failed to write Knowledge Catalog metadata for target-proj.my_dataset.table_1: 7 PERMISSION_DENIED",
    );
  });

  test("retries updateEntry once without sleeping when follow-up getEntry succeeds after PERMISSION_DENIED", async () => {
    let updateAttempts = 0;
    let getAttempts = 0;
    const sleepDelays: number[] = [];
    const stderrMessages: string[] = [];

    const mockClient: ICatalogClient = {
      updateEntry: (async () => {
        updateAttempts++;
        if (updateAttempts === 1) {
          const err = new Error(
            "7 PERMISSION_DENIED: Permission denied on resource (or it may not exist).",
          ) as Error & { code: number };
          err.code = 7;
          throw err;
        }
        return [{}];
      }) as ICatalogClient["updateEntry"],
      getEntry: (async () => {
        getAttempts++;
        return [{}];
      }) as ICatalogClient["getEntry"],
    };

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "us-central1" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
        sleepFn: async (millis: number) => {
          sleepDelays.push(millis);
        },
      },
    );

    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "table_1" },
      "us-central1",
      dataform.Metadata.create({ overview: "Table 1 overview." }),
    );

    expect(updateAttempts).to.equal(2);
    expect(getAttempts).to.equal(1);
    expect(sleepDelays).to.deep.equal([]);
    expect(stderrMessages).to.deep.equal([]);
  });

  test("logs per-entry warning after a single immediate retry when updateEntry still fails with PERMISSION_DENIED after getEntry succeeds", async () => {
    let updateAttempts = 0;
    let getAttempts = 0;
    const sleepDelays: number[] = [];
    const stderrMessages: string[] = [];

    const mockClient: ICatalogClient = {
      updateEntry: (async () => {
        updateAttempts++;
        const err = new Error("7 PERMISSION_DENIED: denied") as Error & { code: number };
        err.code = 7;
        throw err;
      }) as ICatalogClient["updateEntry"],
      getEntry: (async () => {
        getAttempts++;
        return [{}];
      }) as ICatalogClient["getEntry"],
    };

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "us-central1" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
        sleepFn: async (millis: number) => {
          sleepDelays.push(millis);
        },
      },
    );

    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "table_1" },
      "us-central1",
      dataform.Metadata.create({ overview: "Table 1 overview." }),
    );

    expect(updateAttempts).to.equal(2);
    expect(getAttempts).to.equal(1);
    expect(sleepDelays).to.deep.equal([]);
    expect(stderrMessages).to.deep.equal([
      "Warning: Failed to write Knowledge Catalog metadata for target-proj.my_dataset.table_1: " +
        "7 PERMISSION_DENIED: denied\n",
    ]);
  });

  test("logs per-entry warning and returns without retrying when follow-up getEntry fails transiently", async () => {
    let updateAttempts = 0;
    const sleepDelays: number[] = [];
    const stderrMessages: string[] = [];

    const mockClient: ICatalogClient = {
      updateEntry: (async () => {
        updateAttempts++;
        const err = new Error("7 PERMISSION_DENIED: denied") as Error & { code: number };
        err.code = 7;
        throw err;
      }) as ICatalogClient["updateEntry"],
      getEntry: (async () => {
        const err = new Error("14 UNAVAILABLE: transient") as Error & { code: number };
        err.code = 14;
        throw err;
      }) as ICatalogClient["getEntry"],
    };

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "us-central1" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
        sleepFn: async (millis: number) => {
          sleepDelays.push(millis);
        },
      },
    );

    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "table_1" },
      "us-central1",
      dataform.Metadata.create({ overview: "Table 1 overview." }),
    );

    expect(updateAttempts).to.equal(1);
    expect(sleepDelays).to.deep.equal([]);
    expect(stderrMessages).to.deep.equal([
      "Warning: Failed to write Knowledge Catalog metadata for target-proj.my_dataset.table_1: " +
        "7 PERMISSION_DENIED: denied\n",
    ]);
  });

  test("retries updateEntry once immediately when getEntry succeeds on the final NOT_FOUND attempt", async () => {
    let updateAttempts = 0;
    let getAttempts = 0;
    const sleepDelays: number[] = [];
    const stderrMessages: string[] = [];

    const mockClient: ICatalogClient = {
      updateEntry: (async () => {
        updateAttempts++;
        if (updateAttempts <= 5) {
          const err = new Error(
            "7 PERMISSION_DENIED: Permission denied on resource (or it may not exist).",
          ) as Error & { code: number };
          err.code = 7;
          throw err;
        }
        return [{}];
      }) as ICatalogClient["updateEntry"],
      getEntry: (async () => {
        getAttempts++;
        if (getAttempts < 5) {
          const err = new Error("5 NOT_FOUND: Entry not found") as Error & { code: number };
          err.code = 5;
          throw err;
        }
        return [{}];
      }) as ICatalogClient["getEntry"],
    };

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "US" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
        sleepFn: async (millis: number) => {
          sleepDelays.push(millis);
        },
      },
    );

    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "table_1" },
      "US",
      dataform.Metadata.create({ overview: "Table 1 overview." }),
    );

    expect(updateAttempts).to.equal(6);
    expect(getAttempts).to.equal(5);
    expect(sleepDelays).to.deep.equal([1000, 2000, 4000, 8000]);
    expect(stderrMessages).to.deep.equal([]);
  });

  test("retries transient PERMISSION_DENIED when getEntry reports NOT_FOUND", async () => {
    let attempts = 0;
    const sleepDelays: number[] = [];

    const mockClient: ICatalogClient = {
      updateEntry: (async () => {
        attempts++;
        if (attempts === 1) {
          const err = new Error(
            "7 PERMISSION_DENIED: Permission denied on resource (or it may not exist).",
          ) as Error & { code: number };
          err.code = 7;
          throw err;
        }
        return [{}];
      }) as ICatalogClient["updateEntry"],
      getEntry: (async () => {
        const err = new Error("5 NOT_FOUND: Entry not found") as Error & { code: number };
        err.code = 5;
        throw err;
      }) as ICatalogClient["getEntry"],
    };

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "EU" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: () => undefined },
        sleepFn: async (millis: number) => {
          sleepDelays.push(millis);
        },
      },
    );

    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "my_table" },
      "EU",
      dataform.Metadata.create({ overview: "Table overview." }),
    );

    expect(attempts).to.equal(2);
    expect(sleepDelays).to.deep.equal([1000]);
  });

  test("logs warning and fails open when NOT_FOUND retries are exhausted", async () => {
    let attempts = 0;
    const stderrMessages: string[] = [];

    const mockClient = createMockCatalogClient({
      updateEntry: (async () => {
        attempts++;
        const notFoundErr = new Error("5 NOT_FOUND: Entry not found") as Error & { code: number };
        notFoundErr.code = 5;
        throw notFoundErr;
      }) as ICatalogClient["updateEntry"],
    });

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "us-central1" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
        sleepFn: async () => undefined,
      },
    );

    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "my_table" },
      "us-central1",
      dataform.Metadata.create({ overview: "Table overview." }),
    );

    expect(attempts).to.equal(5);
    expect(stderrMessages).to.deep.equal([
      "Warning: Skipping Knowledge Catalog metadata write for target-proj.my_dataset.my_table: " +
        "entry was not found in Knowledge Catalog after 5 attempts.\n",
    ]);
  });

  test("logs warning and does not throw on unexpected updateEntry errors", async () => {
    const stderrMessages: string[] = [];
    const mockClient = createMockCatalogClient({
      updateEntry: (async () => {
        const err = new Error("3 INVALID_ARGUMENT: malformed aspect") as Error & { code: number };
        err.code = 3;
        throw err;
      }) as ICatalogClient["updateEntry"],
    });

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "us-central1" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
      },
    );

    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "my_table" },
      "us-central1",
      dataform.Metadata.create({ overview: "Table overview." }),
    );

    expect(stderrMessages).to.deep.equal([
      "Warning: Failed to write Knowledge Catalog metadata for target-proj.my_dataset.my_table: " +
        "3 INVALID_ARGUMENT: malformed aspect\n",
    ]);
  });

  test("retries transient NOT_FOUND errors while entry is syncing in Knowledge Catalog", async () => {
    let attempts = 0;
    const sleepDelays: number[] = [];

    const mockClient = createMockCatalogClient({
      updateEntry: (async () => {
        attempts++;
        if (attempts < 3) {
          const notFoundErr = new Error("5 NOT_FOUND: Entry not found") as Error & { code: number };
          notFoundErr.code = 5;
          throw notFoundErr;
        }
        return [{}];
      }) as ICatalogClient["updateEntry"],
    });

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "us-central1" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: () => undefined },
        sleepFn: async (millis: number) => {
          sleepDelays.push(millis);
        },
      },
    );

    await writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "my_table" },
      "us-central1",
      dataform.Metadata.create({ overview: "Table overview." }),
    );

    expect(attempts).to.equal(3);
    expect(sleepDelays).to.deep.equal([1000, 2000]);
  });

  test("drain returns immediately without warning when there are no pending writes", async () => {
    const stderrMessages: string[] = [];
    const mockClient = createMockCatalogClient({
      updateEntry: (async () => [{}]) as ICatalogClient["updateEntry"],
    });

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "us-central1" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
      },
    );

    await writer.drain(10);
    expect(stderrMessages).to.deep.equal([]);
  });

  test("drain waits for all pending writes to complete without warning", async () => {
    let completedWrites = 0;
    const stderrMessages: string[] = [];
    const mockClient = createMockCatalogClient({
      updateEntry: (async () => {
        await new Promise((resolve) => setTimeout(resolve, 20));
        completedWrites++;
        return [{}];
      }) as ICatalogClient["updateEntry"],
    });

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "us-central1" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
      },
    );

    void writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "table_1" },
      "us-central1",
      dataform.Metadata.create({ overview: "Table 1 overview." }),
    );
    void writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "table_2" },
      "us-central1",
      dataform.Metadata.create({ overview: "Table 2 overview." }),
    );
    expect(completedWrites).to.equal(0);

    await writer.drain();
    expect(completedWrites).to.equal(2);
    expect(stderrMessages).to.deep.equal([]);
  });

  test("drain stops waiting and logs warning when maxWaitMs elapses", async () => {
    const stderrMessages: string[] = [];
    const mockClient = createMockCatalogClient({
      updateEntry: (() => new Promise(() => undefined)) as ICatalogClient["updateEntry"],
    });

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "us-central1" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
      },
    );

    void writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "my_table" },
      "us-central1",
      dataform.Metadata.create({ overview: "Table overview." }),
    );

    await writer.drain(10);
    expect(stderrMessages).to.deep.equal([
      "Warning: Timed out after 10ms while 1 Knowledge Catalog metadata write(s) were still in progress (target-proj.my_dataset.my_table).\n",
    ]);
  });

  test("drain truncates pending target list in timeout warning after 5 targets", async () => {
    const stderrMessages: string[] = [];
    const mockClient = createMockCatalogClient({
      updateEntry: (() => new Promise(() => undefined)) as ICatalogClient["updateEntry"],
    });

    const writer = new KnowledgeCatalogMetadataWriter(
      dataform.BigQuery.create({ projectId: "default-proj", location: "us-central1" }),
      {
        clientProvider: () => mockClient,
        stderr: { write: (msg: string) => stderrMessages.push(msg) },
      },
    );

    for (let i = 1; i <= 5; i++) {
      void writer.writeMetadata(
        { database: "target-proj", schema: "my_dataset", name: `table_${i}` },
        "us-central1",
        dataform.Metadata.create({ overview: `Table ${i} overview.` }),
      );
    }

    await writer.drain(10);
    expect(stderrMessages).to.deep.equal([
      "Warning: Timed out after 10ms while 5 Knowledge Catalog metadata write(s) were still in progress (" +
        "target-proj.my_dataset.table_1, target-proj.my_dataset.table_2, target-proj.my_dataset.table_3, " +
        "target-proj.my_dataset.table_4, target-proj.my_dataset.table_5).\n",
    ]);

    stderrMessages.length = 0;
    void writer.writeMetadata(
      { database: "target-proj", schema: "my_dataset", name: "table_6" },
      "us-central1",
      dataform.Metadata.create({ overview: "Table 6 overview." }),
    );

    await writer.drain(10);
    expect(stderrMessages).to.deep.equal([
      "Warning: Timed out after 10ms while 6 Knowledge Catalog metadata write(s) were still in progress (" +
        "target-proj.my_dataset.table_1, target-proj.my_dataset.table_2, target-proj.my_dataset.table_3, " +
        "target-proj.my_dataset.table_4, target-proj.my_dataset.table_5, ... and 1 more).\n",
    ]);
  });

  test("createCatalogClientProvider configures impersonated auth client when impersonateServiceAccount is set", async () => {
    const serviceAccount = "target-sa@target-project.iam.gserviceaccount.com";
    const sourceClient = new FakeSourceClient();
    const provider = createCatalogClientProvider(
      dataform.BigQuery.create({
        projectId: "default-proj",
        location: "US",
        impersonateServiceAccount: serviceAccount,
      }),
      sourceClient,
    );

    const client = provider();
    expect(provider()).to.equal(client);
    const authClient = await client.auth.getClient();
    expect(authClient).to.be.instanceOf(Impersonated);
    expect((authClient as Impersonated).getTargetPrincipal()).to.equal(serviceAccount);

    await authClient.getAccessToken();
    expect(sourceClient.requests).to.have.lengthOf(1);
    expect(sourceClient.requests[0]).to.deep.include({
      method: "POST",
      url: `https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/${serviceAccount}:generateAccessToken`,
      data: {
        delegates: [],
        scope: ["https://www.googleapis.com/auth/cloud-platform"],
        lifetime: "3600s",
      },
    });
  });
});
