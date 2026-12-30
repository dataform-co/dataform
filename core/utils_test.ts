import { expect } from "chai";
import {
  configTargetToCompiledGraphTarget,
  getCallerFile,
  getConnectionForIcebergTable,
  getEffectiveBucketName,
  getEffectiveTableFolderRoot,
  getEffectiveTableFolderSubpath,
  getFileFormatValueForIcebergTable,
  getStorageUriForIcebergTable,
  matchCandidatePatterns,
  matchPatterns,
  resolvableAsTarget,
  setActionJobLabels,
  snakeToCamelKeys,
  toResolvable,
  validateConnectionFormat,
  validateJobLabels,
  validateNoMixedCompilationMode,
  validateStorageUriFormat,
} from "./utils";

import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";

/**
 * Executes a function and returns the Error if one is thrown, otherwise returns undefined.
 * Assumes all caught values are Error instances.
 */
function getThrownError(fn: () => void): Error | undefined {
  try {
    fn();
    return undefined;
  } catch (e) {
    // All thrown values should be instances of Error.
    if (e instanceof Error) {
      return e;
    }
    // Fallback for unexpected non-Error throws.
    return new Error(`Caught non-Error: ${e}`);
  }
}

/**
 * Asserts that the provided function does NOT throw any error.
 */
function assertNoThrow(testFn: () => void) {
  const error = getThrownError(testFn);
  if (error) {
    throw new Error(`Expected no error to be thrown, but caught: "${error.message}"`);
  }
}

/**
 * Asserts that the provided function throws an error with a specific message.
 */
function assertThrowsWithMessage(testFn: () => void, expectedMessage: string) {
  const error = getThrownError(testFn);
  if (!error) {
    throw new Error(
      `Expected an error to be thrown with message "${expectedMessage}", but no error was caught.`,
    );
  }
  if (error.message !== expectedMessage) {
    throw new Error(`Expected error message "${expectedMessage}", but got "${error.message}"`);
  }
}

suite("Dataform Utility Validations", () => {
  const CONNECTION_ERROR_MSG =
    "The connection must be in the format `{project}.{location}.{connection_id}` or `projects/{project}/locations/{location}/connections/{connection_id}`, or be set to `DEFAULT`.";
  const STORAGE_ERROR_MSG =
    "The storage URI must be in the format `gs://{bucket_name}/{path_to_data}`.";

  suite("validateConnectionFormat", () => {
    test('does not throw for the "DEFAULT" connection', () => {
      assertNoThrow(() => validateConnectionFormat("DEFAULT"));
    });

    test("does not throw for a valid dot-separated connection format", () => {
      assertNoThrow(() => validateConnectionFormat("my-project.us-central1.my-connection"));
      assertNoThrow(() => validateConnectionFormat("gcp-proj-123.europe-west4.dataform-conn_id"));
    });

    test("does not throw for a valid resource-formatted connection format", () => {
      assertNoThrow(() =>
        validateConnectionFormat(
          "projects/my-project/locations/us-central1/connections/my-connection",
        ),
      );
      assertNoThrow(() =>
        validateConnectionFormat(
          "projects/gcp-proj-123/locations/europe-west4/connections/dataform-conn_id",
        ),
      );
    });

    test("throws for an empty connection string", () => {
      assertThrowsWithMessage(() => validateConnectionFormat(""), CONNECTION_ERROR_MSG);
    });

    test("throws for an invalid dot-separated format (too few parts)", () => {
      assertThrowsWithMessage(
        () => validateConnectionFormat("my-project.my-connection"),
        CONNECTION_ERROR_MSG,
      );
    });

    test("throws for an invalid dot-separated format (too many parts)", () => {
      assertThrowsWithMessage(() => validateConnectionFormat("a.b.c.d"), CONNECTION_ERROR_MSG);
    });

    test("throws for an invalid resource format (missing segment value)", () => {
      assertThrowsWithMessage(
        () => validateConnectionFormat("projects/my-project/locations//connections/my-connection"),
        CONNECTION_ERROR_MSG,
      );
    });

    test("throws for an invalid resource format (incorrect separators)", () => {
      assertThrowsWithMessage(
        () =>
          validateConnectionFormat(
            "projects/my-project/locations-us-central1/connections/my-connection",
          ),
        CONNECTION_ERROR_MSG,
      );
    });

    test("throws for a completely unmatching string", () => {
      assertThrowsWithMessage(
        () => validateConnectionFormat("some-other-format"),
        CONNECTION_ERROR_MSG,
      );
    });
  });

  suite("validateStorageUriFormat", () => {
    test("does not throw for a valid gs:// URI", () => {
      assertNoThrow(() => validateStorageUriFormat("gs://my-bucket/path/to/data"));
    });

    test("does not throw for a valid gs:// URI with just a bucket and root path", () => {
      assertNoThrow(() => validateStorageUriFormat("gs://another-bucket/file.csv"));
    });

    test("throws for a URI missing the gs:// prefix", () => {
      assertThrowsWithMessage(
        () => validateStorageUriFormat("my-bucket/path/to/data"),
        STORAGE_ERROR_MSG,
      );
    });

    test("throws for an incorrect scheme prefix", () => {
      assertThrowsWithMessage(
        () => validateStorageUriFormat("s3://my-bucket/path"),
        STORAGE_ERROR_MSG,
      );
    });

    test("throws for a URI with no bucket name", () => {
      assertThrowsWithMessage(
        () => validateStorageUriFormat("gs:///path/to/data"),
        STORAGE_ERROR_MSG,
      );
    });

    test("throws for a URI with no path after the bucket", () => {
      assertThrowsWithMessage(() => validateStorageUriFormat("gs://my-bucket/"), STORAGE_ERROR_MSG);
    });

    test("throws for an empty storage URI string", () => {
      assertThrowsWithMessage(() => validateStorageUriFormat(""), STORAGE_ERROR_MSG);
    });
  });

  suite("getEffectiveBucketName", () => {
    test("returns configBucketName if provided", () => {
      expect(getEffectiveBucketName("ws-default", "config-bucket")).to.equal("config-bucket");
    });

    test("returns defaultBucketName when configBucketName is undefined", () => {
      expect(getEffectiveBucketName("ws-default", undefined)).to.equal("ws-default");
    });

    test("returns defaultBucketName when configBucketName is an empty string", () => {
      expect(getEffectiveBucketName("ws-default", "")).to.equal("ws-default");
    });

    test("throws error if both configBucketName and defaultBucketName are undefined", () => {
      assertThrowsWithMessage(
        () => getEffectiveBucketName(undefined, undefined),
        "When defining an Iceberg table, bucket name must be defined in workflow_settings.yaml or the config block.",
      );
    });

    test("throws error if both configBucketName and defaultBucketName are empty strings", () => {
      assertThrowsWithMessage(
        () => getEffectiveBucketName("", ""),
        "When defining an Iceberg table, bucket name must be defined in workflow_settings.yaml or the config block.",
      );
    });
  });

  suite("getEffectiveTableFolderRoot", () => {
    test("returns configTableFolderRoot if provided", () => {
      expect(getEffectiveTableFolderRoot("ws-root", "config-root")).to.equal("config-root");
    });

    test("returns defaultTableFolderRoot when configTableFolderRoot is undefined", () => {
      expect(getEffectiveTableFolderRoot("ws-root", undefined)).to.equal("ws-root");
    });

    test("returns defaultTableFolderRoot when configTableFolderRoot is an empty string", () => {
      expect(getEffectiveTableFolderRoot("ws-root", "")).to.equal("ws-root");
    });

    test('returns "_dataform" when both config and default are undefined', () => {
      expect(getEffectiveTableFolderRoot(undefined, undefined)).to.equal("_dataform");
    });

    test('returns "_dataform" when both config and default are empty strings', () => {
      expect(getEffectiveTableFolderRoot("", "")).to.equal("_dataform");
    });
  });

  suite("getEffectiveTableFolderSubpath", () => {
    const testDataset = "my_dataset";
    const testTable = "my_table";

    test("returns configTableFolderSubpath when provided", () => {
      expect(
        getEffectiveTableFolderSubpath(testDataset, testTable, "ws/sub", "config/sub"),
      ).to.equal("config/sub");
    });

    test("returns defaultTableFolderSubpath when configTableFolderSubpath is undefined", () => {
      expect(getEffectiveTableFolderSubpath(testDataset, testTable, "ws/sub", undefined)).to.equal(
        "ws/sub",
      );
    });

    test("returns defaultTableFolderSubpath when configTableFolderSubpath is an empty string", () => {
      expect(getEffectiveTableFolderSubpath(testDataset, testTable, "ws/sub", "")).to.equal(
        "ws/sub",
      );
    });

    test("constructs from dataset/table when both config and default are undefined", () => {
      expect(getEffectiveTableFolderSubpath(testDataset, testTable, undefined, undefined)).to.equal(
        "my_dataset/my_table",
      );
    });

    test("constructs from dataset/table when both config and default are empty strings", () => {
      expect(getEffectiveTableFolderSubpath(testDataset, testTable, "", "")).to.equal(
        "my_dataset/my_table",
      );
    });
  });

  suite("getConnectionForIcebergTable", () => {
    test("returns the config connection string if it exists", () => {
      expect(getConnectionForIcebergTable("config-connection", "default-connection")).to.equal(
        "config-connection",
      );
    });

    test("returns the default connection string if the config connection is undefined", () => {
      expect(getConnectionForIcebergTable(undefined, "default-connection")).to.equal(
        "default-connection",
      );
    });

    test("returns the default connection string if the config connection is an empty string", () => {
      expect(getConnectionForIcebergTable("", "default-connection")).to.equal("default-connection");
    });

    test('returns "DEFAULT" when the connections are undefined', () => {
      expect(getConnectionForIcebergTable(undefined, undefined)).to.equal("DEFAULT");
    });

    test('returns "DEFAULT" when the connections are empty strings', () => {
      expect(getConnectionForIcebergTable("", "")).to.equal("DEFAULT");
    });
  });

  suite("getFileFormatValueForIcebergTable", () => {
    test("returns PARQUET when configFileFormat is undefined", () => {
      expect(getFileFormatValueForIcebergTable(undefined)).to.equal(dataform.FileFormat.PARQUET);
    });

    test('returns PARQUET when configFileFormat is "PARQUET"', () => {
      expect(getFileFormatValueForIcebergTable("PARQUET")).to.equal(dataform.FileFormat.PARQUET);
    });

    test("returns PARQUET when fileFormat is an empty string", () => {
      expect(getFileFormatValueForIcebergTable("")).to.equal(dataform.FileFormat.PARQUET);
    });

    test("is case insensitive ", () => {
      expect(getFileFormatValueForIcebergTable("parquet")).to.equal(dataform.FileFormat.PARQUET);
      expect(getFileFormatValueForIcebergTable("pArQuEt")).to.equal(dataform.FileFormat.PARQUET);
    });

    test("accepts numeric ActionConfig Iceberg FileFormat enum values", () => {
      expect(
        getFileFormatValueForIcebergTable(
          dataform.ActionConfig.IcebergTableConfig.FileFormat.PARQUET,
        ),
      ).to.equal(dataform.FileFormat.PARQUET);
      expect(
        getFileFormatValueForIcebergTable(
          dataform.ActionConfig.IcebergTableConfig.FileFormat.FILE_FORMAT_UNSPECIFIED,
        ),
      ).to.equal(dataform.FileFormat.PARQUET);
    });

    test("throws an error for an unsupported file format string", () => {
      assertThrowsWithMessage(
        () => getFileFormatValueForIcebergTable("CSV"),
        "File format CSV is not supported.",
      );
    });
  });

  suite("getStorageUriForIcebergTable", () => {
    const testBucket = "my-iceberg-bucket";
    const testRoot = "_dataform";
    const testSubpath = "data/v1";

    test("constructs the URI with a provided tableFolderRoot", () => {
      expect(getStorageUriForIcebergTable(testBucket, testRoot, testSubpath)).to.equal(
        "gs://my-iceberg-bucket/_dataform/data/v1",
      );
    });

    test("handles empty bucket name, resulting in an invalid but formed URI", () => {
      expect(getStorageUriForIcebergTable("", testRoot, testSubpath)).to.equal(
        "gs:///_dataform/data/v1",
      );
    });

    test("handles empty tableFolderRoot, resulting in an invalid but formed URI", () => {
      expect(getStorageUriForIcebergTable(testBucket, "", testSubpath)).to.equal(
        "gs://my-iceberg-bucket//data/v1",
      );
    });

    test("handles empty tableFolderSubpath", () => {
      expect(getStorageUriForIcebergTable(testBucket, testRoot, "")).to.equal(
        "gs://my-iceberg-bucket/_dataform/",
      );
    });
  });

  suite("validateNoMixedCompilationMode", () => {
    const sessionStub = {
      compileError: (_: Error, __: string) => {
        return;
      },
    } as any;

    test("does not throw when no AoT properties are present", () => {
      assertNoThrow(() =>
        validateNoMixedCompilationMode(sessionStub, "filename", undefined, undefined, [], []),
      );
    });

    test("throws when query is present", () => {
      assertThrowsWithMessage(
        () => validateNoMixedCompilationMode(sessionStub, "filename", "query", undefined, [], []),
        "Cannot mix AoT and JiT compilation in action. The following AoT properties were found: query",
      );
    });

    test("throws correct error message listing all conflicting properties", () => {
      assertThrowsWithMessage(
        () =>
          validateNoMixedCompilationMode(sessionStub, "filename", "query", "where", ["op"], ["op"]),
        "Cannot mix AoT and JiT compilation in action. The following AoT properties were found: query, where, postOps, preOps",
      );
    });
  });

  suite("getCallerFile", () => {
    test("returns a relative POSIX path for Windows paths with differing drive-letter case", () => {
      const globalAny = global as any;
      const previousCurrentFile = globalAny.__dataform_current_file;
      try {
        globalAny.__dataform_current_file = "c:\\project\\definitions\\sub\\table.sqlx";
        expect(getCallerFile("C:\\project")).to.equal("definitions/sub/table.sqlx");
      } finally {
        globalAny.__dataform_current_file = previousCurrentFile;
      }
    });

    test("returns a relative POSIX path for Windows UNC paths", () => {
      const globalAny = global as any;
      const previousCurrentFile = globalAny.__dataform_current_file;
      try {
        globalAny.__dataform_current_file = "\\\\server\\share\\proj\\definitions\\table.sqlx";
        expect(getCallerFile("\\\\server\\share\\proj")).to.equal("definitions/table.sqlx");
      } finally {
        globalAny.__dataform_current_file = previousCurrentFile;
      }
    });

    test("accepts any caller file when rootDir is empty", () => {
      const globalAny = global as any;
      const previousCurrentFile = globalAny.__dataform_current_file;
      try {
        // Hosts that don't set projectDir pass an empty rootDir; the stack must still be searched
        // instead of failing with "Unable to find valid caller file".
        globalAny.__dataform_current_file = undefined;
        expect(() => getCallerFile("")).to.not.throw();
      } finally {
        globalAny.__dataform_current_file = previousCurrentFile;
      }
    });
  });

  suite("validateJobLabels", () => {
    test("returns an empty object for undefined, null or empty labels", () => {
      expect(validateJobLabels(undefined)).to.deep.equal({});
      expect(validateJobLabels(null)).to.deep.equal({});
      expect(validateJobLabels({})).to.deep.equal({});
    });

    test("returns valid label keys and values unchanged", () => {
      const labels = {
        a: "",
        env: "prod",
        team_name: "data_eng-1",
        "cost-center-123": "456_abc-def",
        dataform: "allowed_without_underscore_or_hyphen_suffix",
        gcp: "allowed",
        goog: "allowed",
        origin_custom: "allowed",
        ["a".repeat(63)]: "v".repeat(63),
      };
      expect(validateJobLabels(labels)).to.deep.equal(labels);
    });

    test("does not throw for exactly 32 labels", () => {
      const labels: { [key: string]: string } = {};
      for (let i = 0; i < 32; i++) {
        labels[`key_${i}`] = `val_${i}`;
      }
      assertNoThrow(() => validateJobLabels(labels));
    });

    test("throws when more than 32 labels are provided", () => {
      const labels: { [key: string]: string } = {};
      for (let i = 0; i < 33; i++) {
        labels[`key_${i}`] = `val_${i}`;
      }
      assertThrowsWithMessage(
        () => validateJobLabels(labels, "jobLabels"),
        "Too many job labels in jobLabels: maximum allowed is 32, but got 33.",
      );
    });

    [["a", "b"], false, "", 0].forEach((invalidLabels) => {
      test(`throws when labels is ${JSON.stringify(invalidLabels)} instead of a plain object`, () => {
        assertThrowsWithMessage(
          () => validateJobLabels(invalidLabels, "defaultJobLabels"),
          "defaultJobLabels must be an object mapping string keys to string values.",
        );
      });
    });

    test("converts number and boolean label values to strings without changing its input", () => {
      const labels = { year: 2026, active: true };
      expect(validateJobLabels(labels, "defaultJobLabels")).to.deep.equal({
        year: "2026",
        active: "true",
      });
      expect(labels).to.deep.equal({ year: 2026, active: true });
    });

    test("throws for label values that aren't strings, numbers or booleans", () => {
      assertThrowsWithMessage(
        () => validateJobLabels({ env: { nested: "obj" } }, "defaultJobLabels"),
        'Invalid job label value for key "env" in defaultJobLabels: label values must be strings, numbers, or booleans.',
      );
    });

    test("throws when label key is empty or exceeds 63 characters", () => {
      assertThrowsWithMessage(
        () => validateJobLabels({ "": "val" }, "jobLabels"),
        'Invalid job label key "" in jobLabels: key length must be between 1 and 63 characters.',
      );
      const longKey = "a".repeat(64);
      assertThrowsWithMessage(
        () => validateJobLabels({ [longKey]: "val" }, "jobLabels"),
        `Invalid job label key "${longKey}" in jobLabels: key length must be between 1 and 63 characters.`,
      );
    });

    ["1key", "-key", "_key", "Key", "my.key", "my/key", "my key"].forEach((invalidKey) => {
      test(`throws for label key "${invalidKey}", which has invalid characters or doesn't start with a lowercase letter`, () => {
        assertThrowsWithMessage(
          () => validateJobLabels({ [invalidKey]: "val" }, "jobLabels"),
          `Invalid job label key "${invalidKey}" in jobLabels: keys must start with a lowercase ASCII letter and contain only lowercase ASCII letters, numbers, underscores, and hyphens.`,
        );
      });
    });

    ["dataform_", "dataform-", "dataprep-", "gcp-", "goog-"].forEach((prefix) => {
      test(`throws when label key starts with reserved prefix "${prefix}"`, () => {
        const key = `${prefix}test`;
        assertThrowsWithMessage(
          () => validateJobLabels({ [key]: "val" }, "jobLabels"),
          `Invalid job label key "${key}" in jobLabels: key cannot start with reserved prefix "${prefix}".`,
        );
      });
    });

    [
      "bigquery-workflow",
      "single-file-asset-type",
      "origin",
      "bq-dea",
      "data-preparation-file-loader",
    ].forEach((key) => {
      test(`throws when label key is the reserved key "${key}"`, () => {
        assertThrowsWithMessage(
          () => validateJobLabels({ [key]: "val" }, "jobLabels"),
          `Invalid job label key "${key}" in jobLabels: "${key}" is a reserved label key.`,
        );
      });
    });

    test("throws when label value exceeds 63 characters", () => {
      const longVal = "v".repeat(64);
      assertThrowsWithMessage(
        () => validateJobLabels({ env: longVal }, "jobLabels"),
        `Invalid job label value "${longVal}" for key "env" in jobLabels: value length must be at most 63 characters.`,
      );
    });

    ["Prod", "val.1", "val/1", "val 1"].forEach((invalidVal) => {
      test(`throws for label value "${invalidVal}", which has invalid characters`, () => {
        assertThrowsWithMessage(
          () => validateJobLabels({ env: invalidVal }, "jobLabels"),
          `Invalid job label value "${invalidVal}" for key "env" in jobLabels: values may contain only lowercase ASCII letters, numbers, underscores, and hyphens.`,
        );
      });
    });
  });

  suite("setActionJobLabels", () => {
    test("leaves actionDescriptor unset when both defaultJobLabels and actionJobLabels are undefined or empty", () => {
      const errors: Error[] = [];
      const sessionStub = { compileError: (e: Error) => errors.push(e) } as any;
      const proto1: { actionDescriptor?: dataform.IActionDescriptor } = {};
      const proto2: { actionDescriptor?: dataform.IActionDescriptor } = {};
      setActionJobLabels(proto1, undefined, sessionStub);
      setActionJobLabels(proto2, {}, sessionStub);
      expect(proto1.actionDescriptor).to.equal(undefined);
      expect(proto2.actionDescriptor).to.equal(undefined);
      expect(errors).to.deep.equal([]);
    });

    test("merges defaultJobLabels and actionJobLabels with actionJobLabels taking precedence", () => {
      const errors: Error[] = [];
      const sessionStub = {
        projectConfig: { defaultJobLabels: { env: "dev", team: "core" } },
        compileError: (e: Error) => errors.push(e),
      } as any;
      const proto: { actionDescriptor?: dataform.IActionDescriptor } = {};
      setActionJobLabels(proto, { env: "prod", cost_center: "analytics" }, sessionStub);
      expect(proto.actionDescriptor?.jobLabels).to.deep.equal({
        env: "prod",
        team: "core",
        cost_center: "analytics",
      });
      expect(errors).to.deep.equal([]);
    });

    test("records compileError against the action's file and target, and leaves jobLabels unset, when merged labels exceed 32", () => {
      const errors: Array<{ message: string; fileName?: string; target?: dataform.ITarget }> = [];
      const defaults: { [key: string]: string } = {};
      for (let i = 0; i < 20; i++) {
        defaults[`def_${i}`] = "v";
      }
      const actionLabels: { [key: string]: string } = {};
      for (let i = 0; i < 15; i++) {
        actionLabels[`act_${i}`] = "v";
      }
      const sessionStub = {
        projectConfig: { defaultJobLabels: defaults },
        compileError: (e: Error, fileName?: string, target?: dataform.ITarget) =>
          errors.push({ message: e.message, fileName, target }),
      } as any;
      const target = { database: "p", schema: "s", name: "t" };
      const proto: {
        actionDescriptor?: dataform.IActionDescriptor;
        fileName?: string;
        target?: dataform.ITarget;
      } = { fileName: "file.sqlx", target };
      setActionJobLabels(proto, actionLabels, sessionStub);
      expect(proto.actionDescriptor).to.equal(undefined);
      expect(errors).to.deep.equal([
        {
          message: "Too many job labels in jobLabels: maximum allowed is 32, but got 35.",
          fileName: "file.sqlx",
          target,
        },
      ]);
    });

    test("sets jobLabels from actionJobLabels when no session is provided", () => {
      const proto: { actionDescriptor?: dataform.IActionDescriptor } = {};
      setActionJobLabels(proto, { env: "prod" });
      expect(proto.actionDescriptor?.jobLabels).to.deep.equal({ env: "prod" });
    });

    test("rethrows validation errors when no session is provided", () => {
      const proto: { actionDescriptor?: dataform.IActionDescriptor } = {};
      assertThrowsWithMessage(
        () => setActionJobLabels(proto, ["env"]),
        "jobLabels must be an object mapping string keys to string values.",
      );
      assertThrowsWithMessage(
        () => setActionJobLabels(proto, { Env: "prod" }),
        'Invalid job label key "Env" in jobLabels: keys must start with a lowercase ASCII letter and contain only lowercase ASCII letters, numbers, underscores, and hyphens.',
      );
      expect(proto.actionDescriptor).to.equal(undefined);
    });
  });

  suite("snakeToCamelKeys", () => {
    test("converts snake_case keys to camelCase while preserving specified map fields", () => {
      const input = {
        graph_name: "my_graph",
        depend_on_dependency_assertions: true,
        job_labels: {
          cost_center: "finance",
          team_name: "data_eng",
        },
      };
      expect(snakeToCamelKeys(input, new Set(["jobLabels"]))).to.deep.equal({
        graphName: "my_graph",
        dependOnDependencyAssertions: true,
        jobLabels: {
          cost_center: "finance",
          team_name: "data_eng",
        },
      });
    });

    test("leaves non-plain objects and prototype-polluted objects intact without coercing to {}", () => {
      const dateValue = new Date("2026-05-01T00:00:00.000Z");
      const mapValue = new Map([["snake_key", 1]]);
      const protoPolluted = Object.setPrototypeOf({}, { polluted: true });
      const input = {
        verified_on: dateValue,
        custom: protoPolluted,
        nested_list: [mapValue],
      };

      const result = snakeToCamelKeys(input, new Set(["custom"]));

      expect(result.verifiedOn).to.equal(dateValue);
      expect(result.custom).to.equal(protoPolluted);
      expect(result.nestedList[0]).to.equal(mapValue);
    });
  });

  suite("Lakehouse 4-part ref and target resolution", () => {
    test("toResolvable maps 4 positional arguments to normalized target", () => {
      expect(toResolvable("p", ["c", "n", "t"])).to.deep.equal({
        database: "p",
        schema: "c.n",
        name: "t",
      });
      expect(toResolvable(["p", "c", "n", "t"])).to.deep.equal({
        database: "p",
        schema: "c.n",
        name: "t",
      });
    });

    test("toResolvable does not split a single dotted string", () => {
      expect(toResolvable("p.c.n.t")).to.equal("p.c.n.t");
    });

    test("toResolvable throws when given 5 or more segments", () => {
      expect(() => toResolvable("a", ["b", "c", "d", "e"])).to.throw(
        "Invalid input. Accepted inputs include",
      );
      expect(() => toResolvable(["a", "b", "c", "d", "e"])).to.throw(
        "Invalid input. Accepted inputs include",
      );
    });

    test("resolvableAsTarget maps explicit Lakehouse object properties to compiled target", () => {
      expect(
        resolvableAsTarget({
          project: "p",
          catalog: "c",
          namespace: "n",
          name: "t",
        }),
      ).to.deep.equal(
        dataform.Target.create({
          database: "p",
          schema: "c.n",
          name: "t",
        }),
      );
      expect(
        resolvableAsTarget({
          database: "p",
          lakehouse: { catalog: "c", namespace: "n" },
          name: "t",
        }),
      ).to.deep.equal(
        dataform.Target.create({
          database: "p",
          schema: "c.n",
          name: "t",
        }),
      );
    });

    test("resolvableAsTarget applies defaultLakehouseConfig for partial Lakehouse references", () => {
      expect(
        resolvableAsTarget(
          { catalog: "c", name: "t" },
          { catalog: "default_c", namespace: "default_n" },
        ),
      ).to.deep.equal(
        dataform.Target.create({
          schema: "c.default_n",
          name: "t",
        }),
      );
      expect(
        resolvableAsTarget(
          { namespace: "n", name: "t" },
          { catalog: "default_c", namespace: "default_n" },
        ),
      ).to.deep.equal(
        dataform.Target.create({
          schema: "default_c.n",
          name: "t",
        }),
      );
    });

    test("resolvableAsTarget throws when Lakehouse reference is missing catalog or namespace", () => {
      expect(() => resolvableAsTarget({ catalog: "c", name: "t" })).to.throw(
        "Lakehouse target reference must specify both 'catalog' and 'namespace' (or set defaultLakehouseConfig in workflow_settings.yaml).",
      );
      expect(() => resolvableAsTarget({ namespace: "n", name: "t" })).to.throw(
        "Lakehouse target reference must specify both 'catalog' and 'namespace' (or set defaultLakehouseConfig in workflow_settings.yaml).",
      );
    });
  });

  suite("resolvableAsTarget", () => {
    test("supports modern, legacy, and mixed project/database and dataset/schema keys", () => {
      const expected = dataform.Target.create({
        database: "p",
        schema: "d",
        name: "t",
      });
      expect(resolvableAsTarget({ project: "p", dataset: "d", name: "t" })).to.deep.equal(expected);
      expect(resolvableAsTarget({ database: "p", schema: "d", name: "t" })).to.deep.equal(expected);
      expect(resolvableAsTarget({ project: "p", schema: "d", name: "t" })).to.deep.equal(expected);
      expect(resolvableAsTarget({ database: "p", dataset: "d", name: "t" })).to.deep.equal(
        expected,
      );
      expect(
        resolvableAsTarget({
          project: "p",
          schema: "d",
          name: "t",
          includeDependentAssertions: true,
        }),
      ).to.deep.equal(
        dataform.Target.create({
          database: "p",
          schema: "d",
          name: "t",
          includeDependentAssertions: true,
        }),
      );
    });

    test("ignores undefined alias properties", () => {
      expect(
        resolvableAsTarget({
          project: "p",
          database: undefined,
          dataset: "d",
          schema: undefined,
          catalog: undefined,
          namespace: undefined,
          lakehouse: null,
          name: "t",
        }),
      ).to.deep.equal(dataform.Target.create({ database: "p", schema: "d", name: "t" }));
    });

    test("does not copy unset prototype defaults from proto target instances", () => {
      const fromActionConfig = resolvableAsTarget(
        dataform.ActionConfig.Target.create({ project: "p", name: "t" }),
      );
      expect(fromActionConfig).to.deep.equal(dataform.Target.create({ database: "p", name: "t" }));
      expect(Object.prototype.hasOwnProperty.call(fromActionConfig, "schema")).to.equal(false);
      expect(
        Object.prototype.hasOwnProperty.call(fromActionConfig, "includeDependentAssertions"),
      ).to.equal(false);

      const fromLakehouseActionConfig = resolvableAsTarget(
        dataform.ActionConfig.Target.create({
          project: "p",
          lakehouse: { catalog: "c", namespace: "n" },
          name: "t",
        }),
      );
      expect(fromLakehouseActionConfig).to.deep.equal(
        dataform.Target.create({ database: "p", schema: "c.n", name: "t" }),
      );

      const fromTarget = resolvableAsTarget(
        dataform.Target.create({
          database: "p",
          schema: "c.n",
          name: "t",
          targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
        }),
      );
      expect(fromTarget).to.deep.equal(
        dataform.Target.create({ database: "p", schema: "c.n", name: "t" }),
      );
      expect(Object.prototype.hasOwnProperty.call(fromTarget, "targetType")).to.equal(false);
      expect(
        Object.prototype.hasOwnProperty.call(fromTarget, "includeDependentAssertions"),
      ).to.equal(false);
    });

    test("throws when both database and project are specified", () => {
      const expectedMessage =
        "'database' is a legacy alias for 'project'; cannot specify both at the same time. " +
        "It's recommended to use 'project'.";
      assertThrowsWithMessage(
        () => resolvableAsTarget({ project: "p1", database: "p2", name: "t" }),
        expectedMessage,
      );
      assertThrowsWithMessage(
        () => resolvableAsTarget({ project: "p1", database: "", name: "t" }),
        expectedMessage,
      );
      assertThrowsWithMessage(
        () =>
          resolvableAsTarget({
            project: "p1",
            database: "p2",
            catalog: "c",
            namespace: "n",
            name: "t",
          }),
        expectedMessage,
      );
      assertThrowsWithMessage(
        () =>
          resolvableAsTarget({
            project: "p1",
            database: "p2",
            lakehouse: { catalog: "c", namespace: "n" },
            name: "t",
          }),
        expectedMessage,
      );
    });

    test("throws when both schema and dataset are specified", () => {
      const expectedMessage =
        "'schema' is a legacy alias for 'dataset'; cannot specify both at the same time. " +
        "It's recommended to use 'dataset'.";
      assertThrowsWithMessage(
        () => resolvableAsTarget({ dataset: "d1", schema: "d2", name: "t" }),
        expectedMessage,
      );
      assertThrowsWithMessage(
        () => resolvableAsTarget({ dataset: "d1", schema: "", name: "t" }),
        expectedMessage,
      );
      assertThrowsWithMessage(
        () =>
          resolvableAsTarget({
            dataset: "d1",
            schema: "d2",
            lakehouse: { catalog: "c", namespace: "n" },
            name: "t",
          }),
        expectedMessage,
      );
    });

    test("throws when Lakehouse fields are combined with dataset or schema", () => {
      const expectedMessage =
        "Cannot specify both 'lakehouse'/'catalog'/'namespace' and 'dataset'/'schema' on the same target reference.";
      assertThrowsWithMessage(
        () =>
          resolvableAsTarget({
            dataset: "d",
            lakehouse: { catalog: "c", namespace: "n" },
            name: "t",
          }),
        expectedMessage,
      );
      assertThrowsWithMessage(
        () =>
          resolvableAsTarget({
            schema: "s",
            lakehouse: { catalog: "c", namespace: "n" },
            name: "t",
          }),
        expectedMessage,
      );
      assertThrowsWithMessage(
        () =>
          resolvableAsTarget({
            dataset: "d",
            catalog: "c",
            namespace: "n",
            name: "t",
          }),
        expectedMessage,
      );
      assertThrowsWithMessage(
        () =>
          resolvableAsTarget({
            schema: "s",
            catalog: "c",
            namespace: "n",
            name: "t",
          }),
        expectedMessage,
      );
      assertThrowsWithMessage(
        () =>
          resolvableAsTarget({
            dataset: "",
            lakehouse: {},
            name: "t",
          }),
        expectedMessage,
      );
    });

    test("throws when lakehouse is combined with top-level catalog or namespace", () => {
      const expectedMessage =
        "Cannot specify both 'lakehouse' and 'catalog'/'namespace' on the same target reference.";
      assertThrowsWithMessage(
        () =>
          resolvableAsTarget({
            catalog: "c1",
            lakehouse: { catalog: "c2", namespace: "n" },
            name: "t",
          }),
        expectedMessage,
      );
      assertThrowsWithMessage(
        () =>
          resolvableAsTarget({
            namespace: "n1",
            lakehouse: { catalog: "c", namespace: "n2" },
            name: "t",
          }),
        expectedMessage,
      );
      assertThrowsWithMessage(
        () =>
          resolvableAsTarget({
            catalog: "c",
            lakehouse: {},
            name: "t",
          }),
        expectedMessage,
      );
    });
  });

  suite("configTargetToCompiledGraphTarget", () => {
    test("converts dataset and Lakehouse ActionConfig.Target instances", () => {
      expect(
        configTargetToCompiledGraphTarget(
          dataform.ActionConfig.Target.create({ project: "p", dataset: "d", name: "t" }),
        ),
      ).to.deep.equal(dataform.Target.create({ database: "p", schema: "d", name: "t" }));

      expect(
        configTargetToCompiledGraphTarget(
          dataform.ActionConfig.Target.create({
            project: "p",
            lakehouse: { catalog: "c", namespace: "n" },
            name: "t",
          }),
        ),
      ).to.deep.equal(dataform.Target.create({ database: "p", schema: "c.n", name: "t" }));

      expect(
        configTargetToCompiledGraphTarget(
          dataform.ActionConfig.Target.fromObject({
            project: "p",
            lakehouse: { catalog: "c", namespace: "n" },
            name: "t",
          }),
        ),
      ).to.deep.equal(dataform.Target.create({ database: "p", schema: "c.n", name: "t" }));
    });

    test("throws when both dataset and lakehouse are set", () => {
      const expectedMessage =
        "Cannot specify both 'lakehouse'/'catalog'/'namespace' and 'dataset'/'schema' on the same target reference.";
      assertThrowsWithMessage(
        () =>
          configTargetToCompiledGraphTarget(
            dataform.ActionConfig.Target.create({
              project: "p",
              dataset: "d",
              lakehouse: { catalog: "c", namespace: "n" },
              name: "t",
            }),
          ),
        expectedMessage,
      );
      assertThrowsWithMessage(
        () =>
          configTargetToCompiledGraphTarget(
            dataform.ActionConfig.Target.create({
              dataset: "",
              lakehouse: {},
              name: "t",
            }),
            { catalog: "c", namespace: "n" },
          ),
        expectedMessage,
      );
    });
  });

  suite("matchPatterns", () => {
    const values = [
      "schema.mrd_features_inference",
      "schema.mrd_features_training",
      "other.customer_orders",
      "analytics.mrd_summary",
    ];

    test("exact unqualified name selects the single matching action", () => {
      expect(matchPatterns(["mrd_features_inference"], values)).to.deep.equal([
        "schema.mrd_features_inference",
      ]);
    });

    test("exact fully-qualified name selects that action", () => {
      expect(matchPatterns(["other.customer_orders"], values)).to.deep.equal([
        "other.customer_orders",
      ]);
    });

    test("ambiguous unqualified exact name still throws", () => {
      // Two schemas, same unqualified name.
      const dupes = ["a.dup", "b.dup"];
      expect(() => matchPatterns(["dup"], dupes)).to.throw();
    });

    test('bare "*" matches every action', () => {
      expect(matchPatterns(["*"], values)).to.deep.equal(values);
    });

    test("prefix wildcard matches on the unqualified name", () => {
      expect(matchPatterns(["mrd*"], values)).to.deep.equal([
        "schema.mrd_features_inference",
        "schema.mrd_features_training",
        "analytics.mrd_summary",
      ]);
    });

    test("surrounding wildcards match a substring of the unqualified name", () => {
      expect(matchPatterns(["*features*"], values)).to.deep.equal([
        "schema.mrd_features_inference",
        "schema.mrd_features_training",
      ]);
    });

    test("qualified wildcard matches against the fully-qualified name", () => {
      expect(matchPatterns(["schema.*"], values)).to.deep.equal([
        "schema.mrd_features_inference",
        "schema.mrd_features_training",
      ]);
    });

    test("wildcard with no matches returns empty (no ambiguity error)", () => {
      expect(matchPatterns(["nope*"], values)).to.deep.equal([]);
    });

    test("literal dot in a qualified wildcard is not a regex wildcard", () => {
      // "schemaXmrd..." must NOT match "schema.*" — the "." is literal.
      const tricky = ["schema.mrd_a", "schemaXmrd_b"];
      expect(matchPatterns(["schema.*"], tricky)).to.deep.equal(["schema.mrd_a"]);
    });

    test("three-part project.dataset.name targets match proj.schema.* and *.schema.*", () => {
      // When defaultProject is set, targetAsReadableString always includes the project prefix,
      // so "schema.*" alone does not match and "*.schema.*" (or "proj.schema.*") is needed.
      const threePart = [
        "proj.schema.mrd_a",
        "proj.schema.mrd_b",
        "proj.other.orders",
        "other_proj.schema.mrd_c",
      ];
      expect(matchPatterns(["proj.schema.*"], threePart)).to.deep.equal([
        "proj.schema.mrd_a",
        "proj.schema.mrd_b",
      ]);
      expect(matchPatterns(["*.schema.*"], threePart)).to.deep.equal([
        "proj.schema.mrd_a",
        "proj.schema.mrd_b",
        "other_proj.schema.mrd_c",
      ]);
      expect(matchPatterns(["schema.*"], threePart)).to.deep.equal([]);
    });

    test("consecutive wildcards are collapsed and avoid catastrophic backtracking", () => {
      expect(matchPatterns(["**features**"], values)).to.deep.equal([
        "schema.mrd_features_inference",
        "schema.mrd_features_training",
      ]);
      expect(matchPatterns(["**********zzz"], [`schema.${"a".repeat(50)}`])).to.deep.equal([]);
    });
  });

  suite("matchCandidatePatterns", () => {
    test("candidates without fullName match only unqualified patterns and use disambiguatedName on ambiguity", () => {
      const candidates = [
        { fullName: "p.d.dev_a", shortName: "dev_a", key: "k_a" },
        { shortName: "dev_b", key: "k_a", disambiguatedName: "p.d.dev_a (alias: dev_b)" },
        { fullName: "p.d.dev_b", shortName: "dev_b", key: "k_b" },
        { shortName: "short_only", key: "k_s" },
      ];
      expect(matchCandidatePatterns(["short_only"], candidates)).to.deep.equal(["k_s"]);
      expect(matchCandidatePatterns(["short*"], candidates)).to.deep.equal(["k_s"]);
      expect(matchCandidatePatterns(["p.d.short_only"], candidates)).to.deep.equal([]);
      expect(matchCandidatePatterns(["p.d.short*"], candidates)).to.deep.equal([]);
      expect(matchCandidatePatterns(["p.d.dev_b"], candidates)).to.deep.equal(["k_b"]);
      assertThrowsWithMessage(
        () => matchCandidatePatterns(["dev_b"], candidates),
        "Ambiguous Action name: dev_b. Did you mean one of: p.d.dev_a (alias: dev_b), p.d.dev_b.",
      );
    });
  });
});
