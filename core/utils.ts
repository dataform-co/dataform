import { Action } from "df/core/actions";
import { Assertion } from "df/core/actions/assertion";
import { DataPreparation } from "df/core/actions/data_preparation";
import { IncrementalTable } from "df/core/actions/incremental_table";
import { resolveLakehouseSchema } from "df/core/actions/lakehouse";
import { Notebook } from "df/core/actions/notebook";
import { Operation } from "df/core/actions/operation";
import { PropertyGraph } from "df/core/actions/property_graph";
import { Table } from "df/core/actions/table";
import { View } from "df/core/actions/view";
import { Contextable, Resolvable } from "df/core/contextables";
import * as Path from "df/core/path";
import { Session } from "df/core/session";
import { isResolvableArray, targetAsReadableString } from "df/core/targets";
import { dataform } from "df/protos/ts";

type actionsWithDependencies =
  Table | View | IncrementalTable | Operation | Notebook | DataPreparation | PropertyGraph;

export {
  nativeRequire,
  requireActionsConfigFile,
  resolveActionsConfigFilename,
} from "df/core/project_files";

// Turns a selector pattern into an anchored RegExp in which "*" is a wildcard and
// everything else is literal text, e.g. "mrd*" -> /^mrd.*$/ and
// "*features*" -> /^.*features.*$/.
//
// Splitting on "*" first (after collapsing adjacent "*"s so we never emit ".*.*" and risk
// catastrophic backtracking on non-matching inputs) is what keeps the rest simple: every
// "*" in a pattern is a wildcard by definition, so the pieces between them are pure
// literal text and can be escaped wholesale, then rejoined with ".*".
//
// The escape is needed because an action name is not regex-safe. Names are
// dot-separated ("project.dataset.name"), and "." in a regex matches any character, so
// without escaping "schema.*" would also select "schemaXtable" - see the "literal dot"
// case in utils_test.ts. The set below is the usual list of JavaScript regex
// metacharacters with one deliberate omission: "*", which is left out because the split
// above has already consumed every "*", so none can reach here. ("]" and "\" carry
// backslashes for the character class's own syntax; "-" and "/" are not metacharacters
// outside a class and so need no escaping.)
function globToRegExp(pattern: string): RegExp {
  const escapeLiteral = (literal: string) => literal.replace(/[.+?^${}()|[\]\\]/g, "\\$&");
  return new RegExp(`^${pattern.replace(/\*+/g, "*").split("*").map(escapeLiteral).join(".*")}$`);
}

/** @internal */
export interface IMatchCandidate {
  fullName?: string;
  shortName?: string;
  key: string;
  disambiguatedName?: string;
}

/** @internal */
export function matchCandidatePatterns(
  patterns: string[],
  candidates: IMatchCandidate[],
): string[] {
  const matchedKeys: string[] = [];
  patterns.forEach((pattern) => {
    if (pattern.includes("*")) {
      // Wildcard selector: patterns containing "." match the full readable target string;
      // otherwise they match the unqualified candidate name (e.g. action name or alias), with no
      // ambiguity error.
      const regExp = globToRegExp(pattern);
      const matchFullTarget = pattern.includes(".");
      candidates.forEach((candidate) => {
        const value = matchFullTarget ? candidate.fullName : candidate.shortName;
        if (value !== undefined && regExp.test(value)) {
          matchedKeys.push(candidate.key);
        }
      });
    } else if (pattern.includes(".")) {
      // Dotted selectors are already fully qualified in CLI syntax, so when distinct targets
      // render to the same dotted string, all matching targets are selected.
      candidates.forEach((candidate) => {
        if (candidate.fullName !== undefined && candidate.fullName === pattern) {
          matchedKeys.push(candidate.key);
        }
      });
    } else {
      const matching = candidates.filter((candidate) => candidate.shortName === pattern);
      if (matching.length === 0) {
        return;
      }
      if (matching.length > 1) {
        const baseNames = matching.map(
          (candidate) => candidate.fullName ?? candidate.disambiguatedName ?? candidate.shortName,
        );
        const displayNames =
          new Set(baseNames).size < baseNames.length
            ? matching.map(
                (candidate) =>
                  candidate.disambiguatedName ?? candidate.fullName ?? candidate.shortName,
              )
            : baseNames;
        throw new Error(ambiguousActionNameMsg(pattern, displayNames));
      }
      matchedKeys.push(matching[0].key);
    }
  });
  return matchedKeys;
}

/** @internal */
export function matchPatterns(patterns: string[], values: string[]) {
  return matchCandidatePatterns(
    patterns,
    values.map((value) => ({
      fullName: value,
      shortName: value.split(".").slice(-1)[0],
      key: value,
    })),
  );
}

export function getCallerFile(rootDir: string) {
  let lastfile: string;
  const stack = getCurrentStack();
  while (stack.length) {
    const rawNextLastfile = stack.shift().getFileName();
    if (!rawNextLastfile) {
      continue;
    }
    const nextLastfile = Path.toPosixPath(rawNextLastfile);
    // An empty rootDir (a host that doesn't set projectDir) matches every file, as before.
    if (rootDir && !Path.startsWithPath(nextLastfile, rootDir)) {
      continue;
    }
    if (nextLastfile.includes("node_modules")) {
      continue;
    }
    // If it's in the root directory we'll take it, but keep searching
    // for a better match.
    lastfile = nextLastfile;
    if (!(nextLastfile.includes("definitions/") || nextLastfile.includes("models/"))) {
      continue;
    }
    break;
  }
  if (!lastfile) {
    if ((global as any).__dataform_current_file) {
      lastfile = (global as any).__dataform_current_file;
    } else {
      // This is likely caused by Session.compileError() being called inside Session.compile().
      // If so, explicitly pass the filename to Session.compileError().
      throw new Error("Unable to find valid caller file; please report this issue.");
    }
  }
  return Path.relativePath(lastfile, rootDir);
}

function getCurrentStack(): NodeJS.CallSite[] {
  const originalStackTraceLimit = Error.stackTraceLimit;
  const originalPrepareStackTrace = Error.prepareStackTrace;
  try {
    Error.stackTraceLimit = Number.POSITIVE_INFINITY;
    Error.prepareStackTrace = (_err, stack) => {
      return stack;
    };
    return new Error().stack as unknown as NodeJS.CallSite[];
  } finally {
    Error.stackTraceLimit = originalStackTraceLimit;
    Error.prepareStackTrace = originalPrepareStackTrace;
  }
}

export function graphHasErrors(graph: dataform.ICompiledGraph) {
  return graph.graphErrors?.compilationErrors.length > 0;
}

const invalidRefInputMessage =
  "Invalid input. Accepted inputs include: a single object containing " +
  "an (optional) 'database', (optional) 'schema' (or 'catalog' and 'namespace'), and 'name', " +
  "or 1-4 inputs consisting of an (optional) database, (optional) catalog and namespace (or schema), and 'name'.";

export function toResolvable(ref: Resolvable | string[], rest: string[] = []): Resolvable {
  if (Array.isArray(ref) && rest.length > 0) {
    throw new Error(invalidRefInputMessage);
  }
  if (rest.length === 0 && !Array.isArray(ref)) {
    return ref;
  }
  const resolvableArray = Array.isArray(ref) ? [...ref].reverse() : [ref, ...rest].reverse();
  if (!isResolvableArray(resolvableArray)) {
    throw new Error(invalidRefInputMessage);
  }
  if (resolvableArray.length === 4) {
    const [name, namespace, catalog, database] = resolvableArray;
    return { database, schema: `${catalog}.${namespace}`, name };
  }
  const [name, schema, database] = resolvableArray;
  return { database, schema, name };
}

export function resolvableAsTarget(
  resolvable: Resolvable | dataform.ActionConfig.Target,
  defaultLakehouseConfig?: dataform.IDefaultLakehouseConfig | null,
): dataform.Target {
  if (typeof resolvable === "string") {
    return dataform.Target.create({
      name: resolvable,
    });
  }
  const obj = resolvable as any;
  const catalog = obj.catalog ?? obj.lakehouse?.catalog;
  const namespace = obj.namespace ?? obj.lakehouse?.namespace;
  if (catalog != null || namespace != null || obj.lakehouse != null) {
    return dataform.Target.create({
      name: obj.name,
      schema: resolveLakehouseSchema({ catalog, namespace }, defaultLakehouseConfig, true),
      database: obj.database ?? obj.project,
      includeDependentAssertions: obj.includeDependentAssertions,
    });
  }
  const actionConfigTarget = resolvable as dataform.ActionConfig.ITarget;
  if (
    actionConfigTarget instanceof dataform.ActionConfig.Target ||
    actionConfigTarget.dataset !== undefined ||
    actionConfigTarget.project !== undefined
  ) {
    return dataform.Target.create({
      name: actionConfigTarget.name,
      schema: actionConfigTarget.dataset,
      database: actionConfigTarget.project,
      includeDependentAssertions: actionConfigTarget.includeDependentAssertions,
    });
  }
  return dataform.Target.create({
    ...(Object.prototype.hasOwnProperty.call(obj, "name") && obj.name !== undefined
      ? { name: obj.name }
      : {}),
    ...(Object.prototype.hasOwnProperty.call(obj, "schema") && obj.schema !== undefined
      ? { schema: obj.schema }
      : {}),
    ...(Object.prototype.hasOwnProperty.call(obj, "database") && obj.database !== undefined
      ? { database: obj.database }
      : {}),
    ...(Object.prototype.hasOwnProperty.call(obj, "includeDependentAssertions") &&
    obj.includeDependentAssertions !== undefined
      ? { includeDependentAssertions: obj.includeDependentAssertions }
      : {}),
  });
}

export function stringifyResolvable(res: Resolvable) {
  return typeof res === "string" ? res : JSON.stringify(res);
}

export function qualifiedAliasErrorMsg(alias: string): string {
  return (
    `Action alias "${alias}" cannot be qualified with a project, dataset, or ` +
    `catalog/namespace. Reference it using "${alias}" directly.`
  );
}

export function terminalDependencyErrorMsg(
  actionTarget: dataform.ITarget,
  terminalTarget: dataform.ITarget,
): string {
  return (
    `Action "${targetAsReadableString(actionTarget)}" cannot depend on ` +
    `"${targetAsReadableString(terminalTarget)}" because it is marked as terminal. ` +
    `Terminal actions can only be referenced by assertions and tests.`
  );
}

export function ambiguousActionNameMsg(
  act: string | dataform.ITarget,
  allActs: Action[] | string[],
) {
  // References are often partially qualified, so only include the parts that were specified.
  const actName =
    typeof act === "string"
      ? act
      : [act.database, act.schema, act.name].filter((part) => !!part).join(".");
  const allActNames =
    typeof allActs[0] === "string"
      ? allActs
      : (allActs as Action[]).map((r) => {
          const name = `${r.getTarget().schema}.${r.getTarget().name}`;
          const alias = r.getAlias();
          return alias ? `${name} (alias: ${alias})` : name;
        });
  return `Ambiguous Action name: ${actName}. Did you mean one of: ${allActNames.join(", ")}.`;
}

/**
 * @deprecated use ActionBuilder.applySessionToTarget() instead.
 */
export function target(
  config: dataform.IProjectConfig,
  name: string,
  schema?: string,
  database?: string,
): dataform.ITarget {
  return dataform.Target.create({
    name,
    schema: schema || config.defaultSchema || undefined,
    database: database || config.defaultDatabase || undefined,
  });
}

/**
 * Checks that the given list of keys completely covers all supported keys in the given interface.
 */
export function strictKeysOf<T>() {
  return <U extends Array<keyof T>>(
    array: U & ([keyof T] extends [U[number]] ? unknown : Array<["Needs to be all of", T]>),
  ) => array;
}

/**
 * Will throw an error if the provided object contains any properties that aren't in the provided list.
 * @deprecated verifyObjectMatchesProto will be replacing this soon.
 */
export function checkExcessProperties<T>(
  reportError: (e: Error) => void,
  object: T,
  supportedProperties: string[],
  name?: string,
) {
  const extraProperties = Object.keys(object).filter(
    (key) => !(supportedProperties as string[]).includes(key),
  );
  if (extraProperties.length > 0) {
    reportError(
      new Error(
        `Unexpected property "${extraProperties[0]}"${
          !!name ? ` in ${name}` : ""
        }. Supported properties are: ${JSON.stringify(supportedProperties)}`,
      ),
    );
  }
}

export function validateQueryString(session: Session, query: string, filename: string) {
  if (query?.trim().slice(-1) === ";") {
    session.compileError(
      new Error(
        "Semi-colons are not allowed at the end of SQL statements.",
        // This can break the statement because of appended adapter specific SQL.
      ),
      filename,
    );
  }
}

export function validateNoMixedCompilationMode(
  session: Session,
  filename: string,
  contextableQuery: Contextable<any, any>,
  contextableWhere: Contextable<any, any>,
  contextablePostOps: Array<Contextable<any, any>>,
  contextablePreOps: Array<Contextable<any, any>>,
) {
  let flattenPostOps: unknown[] = [];
  contextablePostOps.forEach((op) => {
    flattenPostOps = flattenPostOps.concat(typeof op === "object" ? op : [op]);
  });
  let flattenPreOps: unknown[] = [];
  contextablePreOps.forEach((op) => {
    flattenPreOps = flattenPreOps.concat(typeof op === "object" ? op : [op]);
  });
  const conflictingProperties: string[] = [];
  if (!!contextableQuery) {
    conflictingProperties.push("query");
  }
  if (!!contextableWhere) {
    conflictingProperties.push("where");
  }
  if (!!flattenPostOps.length) {
    conflictingProperties.push("postOps");
  }
  if (!!flattenPreOps.length) {
    conflictingProperties.push("preOps");
  }
  if (conflictingProperties.length) {
    const err = new Error(
      `Cannot mix AoT and JiT compilation in action. The following AoT properties were found: ${conflictingProperties.join(
        ", ",
      )}`,
    );
    session.compileError(err, filename);
    throw err;
  }
}

/**
 * Checks if the Cloud Resource connection has a valid format.
 * @param connection String to be validated.
 */
export function validateConnectionFormat(connection: string) {
  // Connection pattern of the form project.location.connection_id. Example:
  // my-project.us-central1.my-connection
  const dotPattern = /^[a-zA-Z0-9_-]+\.[a-zA-Z0-9_-]+\.[a-zA-Z0-9_-]+$/;

  // Connection pattern of the form projects/<substring>/locations/<substring>/connections/<substring>
  // Example: projects/my-project/locations/us-central1/connections/my-connection
  // Substrings cannot contain '/'.
  const resourcePattern = /^projects\/[^/]+\/locations\/[^/]+\/connections\/[^/]+$/;

  const isValidFormat = dotPattern.test(connection) || resourcePattern.test(connection);

  if (connection !== "DEFAULT" && !isValidFormat) {
    throw new Error(
      "The connection must be in the format `{project}.{location}.{connection_id}` or `projects/{project}/locations/{location}/connections/{connection_id}`, or be set to `DEFAULT`.",
    );
  }
}

/**
 * Checks if the storageUri is a valid GCS path.
 * @param storageUri String to be validated.
 */
export function validateStorageUriFormat(storageUri: string) {
  // storageUri must have format gs://<bucket_name>/<path_to_data>
  const gcsPathPattern = /^gs:\/\/([^/]+)\/(.+)$/;

  if (!gcsPathPattern.test(storageUri)) {
    throw new Error("The storage URI must be in the format `gs://{bucket_name}/{path_to_data}`.");
  }
}

/**
 * Returns a file format for an Iceberg table, as specified in the user's config file.
 * @param configFileFormat User-provided file format, if it exists.
 * @return File format used when creating an Iceberg table.
 */
export function getFileFormatValueForIcebergTable(
  configFileFormat?: string | dataform.ActionConfig.IcebergTableConfig.FileFormat,
): dataform.FileFormat {
  if (!configFileFormat) {
    // Default to PARQUET if fileFormat is undefined or FILE_FORMAT_UNSPECIFIED (0).
    return dataform.FileFormat.PARQUET;
  }

  const normalizedFormat =
    typeof configFileFormat === "string" ? configFileFormat.toUpperCase() : configFileFormat;
  switch (normalizedFormat) {
    case "PARQUET":
    case dataform.ActionConfig.IcebergTableConfig.FileFormat.PARQUET:
      return dataform.FileFormat.PARQUET;

    default:
      throw new Error(`File format ${configFileFormat} is not supported.`);
  }
}

/**
 * Returns the connection for an Iceberg table, as specified in the user's config file.
 * Defaults to "DEFAULT" if no connection is provided.
 * @param configConnection defined in the config block
 * @param defaultConnection defined in workflow_settings.yaml.
 * @returns Connection used when creating an Iceberg table.
 */
export function getConnectionForIcebergTable(
  configConnection?: string,
  defaultConnection?: string,
): string {
  if (configConnection) {
    return configConnection;
  } else if (defaultConnection) {
    return defaultConnection;
  } else {
    return "DEFAULT";
  }
}

/**
 * Constructs the storage URI for an Iceberg table from storageUri, bucketName,
 * tableFolderRoot, and tableFolderSubpath provided in the config file. Returns
 * undefined if a complete URI cannot be formed.
 * @returns Storage URI used when creating an Iceberg table.
 */
export function getStorageUriForIcebergTable(
  bucketName: string,
  tableFolderRoot: string,
  tableFolderSubpath: string,
): string {
  return `gs://${bucketName}/${tableFolderRoot}/${tableFolderSubpath}`;
}

/**
 * Returns the bucketName which will be used to construct storageUri for an
 * Iceberg table. If the bucketName is provided in the config block, that value
 * will be used. Otherwise, defaultBucketName defined in workflow_settings.yaml
 * will be used. If none of those two values are defined, we throw an error.
 * @param defaultBucketName defined in workflow_settings.yaml
 * @param configBucketName defined in the config block
 * @returns bucketName used to construct storageUri for Iceberg tables
 */
export function getEffectiveBucketName(
  defaultBucketName?: string,
  configBucketName?: string,
): string {
  if (configBucketName) {
    return configBucketName;
  } else if (defaultBucketName) {
    return defaultBucketName;
  } else {
    throw new Error(
      "When defining an Iceberg table, bucket name must be defined in workflow_settings.yaml or the config block.",
    );
  }
}

/**
 * Returns the tableFolderRoot which will be used to construct storageUri for an
 * Iceberg table. If the tableFolderRoot is provided in the config block, that
 * value will be used. Otherwise, defaultTableFolderRoot defined in
 * workflow_settings.yaml will be used. If none of those two values are
 * defined, "_dataform" will be used.
 * @param defaultTableFolderRoot defined in workflow_settings.yaml
 * @param configTableFolderRoot defined in the config block
 * @returns tableFolderRoot used to construct storageUri for Iceberg tables
 */
export function getEffectiveTableFolderRoot(
  defaultTableFolderRoot?: string,
  configTableFolderRoot?: string,
): string {
  if (configTableFolderRoot) {
    return configTableFolderRoot;
  } else if (defaultTableFolderRoot) {
    return defaultTableFolderRoot;
  } else {
    return "_dataform";
  }
}

/**
 * Returns the tableFolderSubpath which will be used to construct storageUri for
 * an Iceberg table. If the tableFolderSubpath is provided in the config block,
 * that value will be used. Otherwise, defaultTableFolderSubpath defined in
 * workflow_settings.yaml will be used. If none of those two values are
 * defined, "{dataset_name}/{table_name}"" will be used.
 * @param datasetName Might be used to construct the tableFolderSubpath if no alternative value is available.
 * @param tableName Might be used to construct the tableFolderSubpath if no alternative value is available.
 * @param defaultTableFolderSubpath defined in workflow_settings.yaml
 * @param configTableFolderSubpath defined in the config block
 */
export function getEffectiveTableFolderSubpath(
  datasetName: string,
  tableName: string,
  defaultTableFolderSubpath?: string,
  configTableFolderSubpath?: string,
): string {
  if (configTableFolderSubpath) {
    return configTableFolderSubpath;
  } else if (defaultTableFolderSubpath) {
    return defaultTableFolderSubpath;
  } else {
    return `${datasetName}/${tableName}`;
  }
}

export function tableTypeStringToEnum(type: string, throwIfUnknown: boolean) {
  switch (type) {
    case "table":
      return dataform.TableType.TABLE;
    case "incremental":
      return dataform.TableType.INCREMENTAL;
    case "view":
      return dataform.TableType.VIEW;
    default: {
      if (throwIfUnknown) {
        throw new Error(`Unexpected table type: ${type}`);
      }
      return dataform.TableType.UNKNOWN_TYPE;
    }
  }
}

export function tableTypeEnumToString(enumType: dataform.TableType) {
  return dataform.TableType[enumType].toLowerCase();
}

export function setOrValidateTableEnumType(table: dataform.ITable) {
  let enumTypeFromStr: dataform.TableType | null = null;
  if (table.type !== "" && table.type !== undefined) {
    enumTypeFromStr = tableTypeStringToEnum(table.type, true);
  }
  if (table.enumType === dataform.TableType.UNKNOWN_TYPE || table.enumType === undefined) {
    table.enumType = enumTypeFromStr!;
  } else if (enumTypeFromStr !== null && table.enumType !== enumTypeFromStr) {
    throw new Error(
      `Table str type "${table.type}" and enumType "${tableTypeEnumToString(
        table.enumType,
      )}" are not equivalent.`,
    );
  }
}

export function extractActionDetailsFromFileName(path: string): {
  fileExtension: string;
  fileNameAsTargetName: string;
} {
  const basename = Path.basename(path);
  const fileExtension = Path.fileExtension(path);
  return { fileExtension, fileNameAsTargetName: basename };
}

// Converts the config proto's target proto to the compiled graph proto's representation.
export function configTargetToCompiledGraphTarget(
  configTarget: dataform.ActionConfig.Target,
  defaultLakehouseConfig?: dataform.IDefaultLakehouseConfig,
) {
  const compiledGraphTarget: dataform.ITarget = { name: configTarget.name };
  if (configTarget.project) {
    compiledGraphTarget.database = configTarget.project;
  }
  if (configTarget.dataset) {
    compiledGraphTarget.schema = configTarget.dataset;
  }
  if (configTarget.lakehouse) {
    compiledGraphTarget.schema = resolveLakehouseSchema(
      configTarget.lakehouse,
      defaultLakehouseConfig,
      true,
    );
  }
  if (configTarget.hasOwnProperty("includeDependentAssertions")) {
    compiledGraphTarget.includeDependentAssertions = configTarget.includeDependentAssertions;
  }
  return dataform.Target.create(compiledGraphTarget);
}

// Converts a config proto's action config proto to the compiled graph proto's representation.
// Action config protos roughly contain target protos fields.
export function actionConfigToCompiledGraphTarget(
  actionConfig:
    | dataform.ActionConfig.TableConfig
    | dataform.ActionConfig.ViewConfig
    | dataform.ActionConfig.IncrementalTableConfig
    | dataform.ActionConfig.OperationConfig
    | dataform.ActionConfig.AssertionConfig
    | dataform.ActionConfig.DeclarationConfig
    | dataform.ActionConfig.NotebookConfig
    | dataform.ActionConfig.DataPreparationConfig
    | dataform.ActionConfig.DataPreparationConfig.ErrorTableConfig
    | dataform.ActionConfig.Target,
  defaultLakehouseConfig?: dataform.IDefaultLakehouseConfig,
): dataform.Target {
  const compiledGraphTarget = dataform.Target.create({ name: actionConfig.name });
  if ("project" in actionConfig && actionConfig.project !== undefined) {
    compiledGraphTarget.database = actionConfig.project;
  }
  if ("location" in actionConfig && actionConfig.location !== undefined) {
    // This is a hack around the limitations of the compiled graph's target proto not having a
    // "location" field.
    compiledGraphTarget.schema = actionConfig.location;
  }
  if ("dataset" in actionConfig && actionConfig.dataset !== undefined) {
    compiledGraphTarget.schema = actionConfig.dataset;
  }
  if ("lakehouse" in actionConfig && actionConfig.lakehouse) {
    const schema = resolveLakehouseSchema(actionConfig.lakehouse, defaultLakehouseConfig);
    if (schema) {
      compiledGraphTarget.schema = schema;
      compiledGraphTarget.targetType = dataform.TargetType.TARGET_TYPE_LAKEHOUSE;
    }
  }
  return compiledGraphTarget;
}

export function checkAssertionsForDependency(
  action: actionsWithDependencies,
  resolvable: Resolvable,
): dataform.Target {
  const dependencyTarget = resolvableAsTarget(
    resolvable,
    action.session.projectConfig?.defaultLakehouseConfig,
  );
  if (
    !dependencyTarget.hasOwnProperty("includeDependentAssertions") &&
    !(action instanceof DataPreparation)
  ) {
    // dependency `includeDependentAssertions` takes precedence over the config's `dependOnDependencyAssertions`
    dependencyTarget.includeDependentAssertions = action.dependOnDependencyAssertions;
  }

  // check if same dependency already exist in this action but with opposite value for includeDependentAssertions
  const dependencyTargetString = action.session.compilationSql().resolveTarget(dependencyTarget);
  if (action.includeAssertionsForDependency.has(dependencyTargetString)) {
    if (
      action.includeAssertionsForDependency.get(dependencyTargetString) !==
      dependencyTarget.includeDependentAssertions
    ) {
      action.session.compileError(
        `Conflicting "includeDependentAssertions" properties are not allowed. Dependency ${dependencyTarget.name} has different values set for this property.`,
        action.getFileName(),
        action.getTarget(),
      );
      return;
    }
  }
  action.includeAssertionsForDependency.set(
    dependencyTargetString,
    dependencyTarget.includeDependentAssertions,
  );
  return dependencyTarget;
}

/**
 * Multimap of resolvable targets to values.
 * Allows the lookup by name/schema/database and their subsets.
 */
export class ResolvableMap<T> {
  private byName: Map<string, T[]> = new Map();
  private bySchemaAndName: Map<string, Map<string, T[]>> = new Map();
  private byDatabaseAndName: Map<string, Map<string, T[]>> = new Map();
  private byDatabaseSchemaAndName: Map<string, Map<string, Map<string, T[]>>> = new Map();

  public constructor(values?: Array<{ actionTarget: dataform.ITarget; value: T }>) {
    if (values) {
      for (const { actionTarget, value } of values) {
        this.set(actionTarget, value);
      }
    }
  }

  public set(actionTarget: dataform.ITarget, value: T) {
    this.setByNameLevel(this.byName, actionTarget.name, value);

    if (!!actionTarget.schema) {
      this.setBySchemaLevel(this.bySchemaAndName, actionTarget, value);
    }

    if (!!actionTarget.database) {
      if (!this.byDatabaseAndName.has(actionTarget.database)) {
        this.byDatabaseAndName.set(actionTarget.database, new Map());
      }
      const forDatabaseNoSchema = this.byDatabaseAndName.get(actionTarget.database);
      this.setByNameLevel(forDatabaseNoSchema, actionTarget.name, value);

      if (!!actionTarget.schema) {
        if (!this.byDatabaseSchemaAndName.has(actionTarget.database)) {
          this.byDatabaseSchemaAndName.set(actionTarget.database, new Map());
        }
        const forDatabase = this.byDatabaseSchemaAndName.get(actionTarget.database);
        this.setBySchemaLevel(forDatabase, actionTarget, value);
      }
    }
  }

  public find(actionTarget: dataform.ITarget): T[] {
    if (!!actionTarget.database) {
      if (!!actionTarget.schema) {
        return (
          this.byDatabaseSchemaAndName
            .get(actionTarget.database)
            ?.get(actionTarget.schema)
            ?.get(actionTarget.name) || []
        );
      }
      return this.byDatabaseAndName.get(actionTarget.database)?.get(actionTarget.name) || [];
    }
    if (!!actionTarget.schema) {
      return this.bySchemaAndName.get(actionTarget.schema)?.get(actionTarget.name) || [];
    }
    return this.byName.get(actionTarget.name) || [];
  }

  private setByNameLevel(targetMap: Map<string, T[]>, name: string, value: T) {
    if (!targetMap.has(name)) {
      targetMap.set(name, []);
    }
    targetMap.get(name).push(value);
  }

  private setBySchemaLevel(
    targetMap: Map<string, Map<string, T[]>>,
    actionTarget: dataform.ITarget,
    value: T,
  ) {
    if (!targetMap.has(actionTarget.schema)) {
      targetMap.set(actionTarget.schema, new Map());
    }
    const forSchema = targetMap.get(actionTarget.schema);
    this.setByNameLevel(forSchema, actionTarget.name, value);
  }
}

export function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return false;
  }
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

export function snakeToCamelKeys(value: any, preserveMapKeysFields: Set<string> = new Set()): any {
  if (Array.isArray(value)) {
    return value.map((item) => snakeToCamelKeys(item, preserveMapKeysFields));
  }
  if (isPlainObject(value)) {
    const out: { [key: string]: any } = {};
    for (const [key, val] of Object.entries(value)) {
      const camel = key.replace(/_([a-z])/g, (_, c) => c.toUpperCase());
      out[camel] =
        preserveMapKeysFields.has(camel) && isPlainObject(val)
          ? { ...val }
          : snakeToCamelKeys(val, preserveMapKeysFields);
    }
    return out;
  }
  return value;
}

// NOTE: These validation constants and rules are mirrored by the Cloud Dataform backend validator.
// If one validator is updated, the other must also be updated to stay in sync.
const MAX_JOB_LABELS_COUNT = 32;
const MAX_JOB_LABEL_LENGTH = 63;
const JOB_LABEL_KEY_REGEX = /^[a-z][a-z0-9_-]*$/;
const JOB_LABEL_VALUE_REGEX = /^[a-z0-9_-]*$/;
const RESERVED_JOB_LABEL_PREFIXES: readonly string[] = [
  "dataform_",
  "dataform-",
  "dataprep-",
  "gcp-",
  "goog-",
];
const RESERVED_JOB_LABEL_KEYS: ReadonlySet<string> = new Set([
  "bigquery-workflow",
  "single-file-asset-type",
  "origin",
  "bq-dea",
  "data-preparation-file-loader",
]);

/** Throws unless `labels` is null, undefined, or a plain (non-array) object. */
function assertJobLabelsObject(
  labels: unknown,
  fieldName: string,
): asserts labels is { [key: string]: unknown } | null | undefined {
  if (labels != null && (typeof labels !== "object" || Array.isArray(labels))) {
    throw new Error(`${fieldName} must be an object mapping string keys to string values.`);
  }
}

/**
 * Validates customer-supplied BigQuery job labels against BigQuery and Dataform constraints, and
 * returns them as a new object with string values: numbers and booleans are converted to strings.
 * `null` and `undefined` mean no labels. Throws an Error if any rule is violated.
 */
export function validateJobLabels(
  labels: unknown,
  fieldName: string = "jobLabels",
): { [key: string]: string } {
  assertJobLabelsObject(labels, fieldName);
  if (labels == null) {
    return {};
  }
  const entries = Object.entries(labels);
  if (entries.length > MAX_JOB_LABELS_COUNT) {
    throw new Error(
      `Too many job labels in ${fieldName}: maximum allowed is ${MAX_JOB_LABELS_COUNT}, but got ${entries.length}.`,
    );
  }
  const validatedLabels: { [key: string]: string } = {};
  for (const [key, rawValue] of entries) {
    if (
      typeof rawValue !== "string" &&
      typeof rawValue !== "number" &&
      typeof rawValue !== "boolean"
    ) {
      throw new Error(
        `Invalid job label value for key "${key}" in ${fieldName}: label values must be strings, numbers, or booleans.`,
      );
    }
    const value = String(rawValue);
    if (key.length === 0 || key.length > MAX_JOB_LABEL_LENGTH) {
      throw new Error(
        `Invalid job label key "${key}" in ${fieldName}: key length must be between 1 and ${MAX_JOB_LABEL_LENGTH} characters.`,
      );
    }
    if (!JOB_LABEL_KEY_REGEX.test(key)) {
      throw new Error(
        `Invalid job label key "${key}" in ${fieldName}: keys must start with a lowercase ASCII letter and contain only lowercase ASCII letters, numbers, underscores, and hyphens.`,
      );
    }
    const matchedPrefix = RESERVED_JOB_LABEL_PREFIXES.find((prefix) => key.startsWith(prefix));
    if (matchedPrefix) {
      throw new Error(
        `Invalid job label key "${key}" in ${fieldName}: key cannot start with reserved prefix "${matchedPrefix}".`,
      );
    }
    if (RESERVED_JOB_LABEL_KEYS.has(key)) {
      throw new Error(
        `Invalid job label key "${key}" in ${fieldName}: "${key}" is a reserved label key.`,
      );
    }
    if (value.length > MAX_JOB_LABEL_LENGTH) {
      throw new Error(
        `Invalid job label value "${value}" for key "${key}" in ${fieldName}: value length must be at most ${MAX_JOB_LABEL_LENGTH} characters.`,
      );
    }
    if (!JOB_LABEL_VALUE_REGEX.test(value)) {
      throw new Error(
        `Invalid job label value "${value}" for key "${key}" in ${fieldName}: values may contain only lowercase ASCII letters, numbers, underscores, and hyphens.`,
      );
    }
    validatedLabels[key] = value;
  }
  return validatedLabels;
}

/**
 * Resolves, validates, and sets `actionDescriptor.jobLabels` on an action proto by merging
 * workflow settings `defaultJobLabels` with action-level `jobLabels` (where action-level keys
 * override default keys). Records a compilation error on the session if validation fails, or
 * rethrows the error if no session is provided.
 */
export function setActionJobLabels(
  proto: {
    actionDescriptor?: dataform.IActionDescriptor | null;
    fileName?: string | null;
    target?: dataform.ITarget | null;
  },
  actionJobLabels: unknown,
  session?: Session,
): void {
  try {
    assertJobLabelsObject(actionJobLabels, "jobLabels");
    const jobLabels = validateJobLabels(
      { ...(session?.projectConfig?.defaultJobLabels || {}), ...(actionJobLabels || {}) },
      "jobLabels",
    );
    if (Object.keys(jobLabels).length === 0) {
      return;
    }
    if (!proto.actionDescriptor) {
      proto.actionDescriptor = {};
    }
    proto.actionDescriptor.jobLabels = jobLabels;
  } catch (e) {
    if (session) {
      session.compileError(e, proto.fileName, proto.target);
    } else {
      // Without a session there is nowhere to record a compilation error, so rethrow instead of
      // silently dropping the validation failure.
      throw e;
    }
  }
}
