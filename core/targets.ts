import { JSONObjectStringifier } from "df/common/strings/stringifier";
import { dataform } from "df/protos/ts";

/** Produces an unambigous mapping to and from a string representation. */
export const targetStringifier = new JSONObjectStringifier<dataform.ITarget>();

/**
 * Provides a readable string representation of the target which is used for e.g. specifying
 * actions on the CLI.
 * This is effectively equivelant to an action "name".
 *
 * This is an ambiguous transformation, multiple targets may map to the same string
 * and it should not be used for indexing. Use @see {@link targetStringifier} instead.
 */
export function targetAsReadableString(target: dataform.ITarget): string {
  const nameParts = [target.name, target.schema];
  if (!!target.database) {
    nameParts.push(target.database);
  }
  return nameParts.reverse().join(".");
}

export function hasInvalidProjectColonUsage(database: string): boolean {
  const colonIndex = database.indexOf(":");
  return (
    colonIndex !== -1 &&
    (colonIndex === 0 ||
      colonIndex === database.length - 1 ||
      database.includes(":", colonIndex + 1))
  );
}

export function stripProjectDomainPrefix(database: string): string {
  const colonIndex = database.indexOf(":");
  return colonIndex > 0 ? database.slice(colonIndex + 1) : database;
}

export const invalidDependencyInputMessage =
  "Invalid dependency. Accepted inputs include: a string of the form 'name', 'dataset.name' or " +
  "'project.dataset.name', or a target object.";

export function legacyAliasConflictMessage(legacyKey: string, modernKey: string): string {
  return (
    `'${legacyKey}' is a legacy alias for '${modernKey}'; cannot specify both at the same time. ` +
    `It's recommended to use '${modernKey}'.`
  );
}

export const conflictingLakehouseBlockAndFlatFieldsMessage =
  "Cannot specify both 'lakehouse' and 'catalog'/'namespace' on the same target reference.";

export const conflictingLakehouseAndDatasetMessage =
  "Cannot specify both 'lakehouse'/'catalog'/'namespace' and 'dataset'/'schema' on the same target reference.";

export function ownDefinedProperty<T>(obj: Record<string, any>, key: string): T | undefined {
  return Object.prototype.hasOwnProperty.call(obj, key) ? obj[key] : undefined;
}

export interface IParsedTargetObjectFields {
  name?: string;
  project?: string;
  dataset?: string;
  includeDependentAssertions?: boolean;
  lakehouse?: dataform.ActionConfig.ILakehouseConfig | null;
  topLevelCatalog?: string;
  topLevelNamespace?: string;
  hasTopLevelLakehouse: boolean;
  hasLakehouse: boolean;
  isLakehouse: boolean;
  catalog?: string;
  namespace?: string;
  database?: string;
  schema?: string;
}

export function parseTargetObjectFields(obj: Record<string, any>): IParsedTargetObjectFields {
  const name = ownDefinedProperty<string>(obj, "name");
  const project = ownDefinedProperty<string>(obj, "project");
  const database = ownDefinedProperty<string>(obj, "database");
  if (database !== undefined && project !== undefined) {
    throw new Error(legacyAliasConflictMessage("database", "project"));
  }
  const dataset = ownDefinedProperty<string>(obj, "dataset");
  const schema = ownDefinedProperty<string>(obj, "schema");
  if (schema !== undefined && dataset !== undefined) {
    throw new Error(legacyAliasConflictMessage("schema", "dataset"));
  }
  const includeDependentAssertions = ownDefinedProperty<boolean>(obj, "includeDependentAssertions");
  const lakehouse = ownDefinedProperty<dataform.ActionConfig.ILakehouseConfig | null>(
    obj,
    "lakehouse",
  );
  const topLevelCatalog = ownDefinedProperty<string>(obj, "catalog");
  const topLevelNamespace = ownDefinedProperty<string>(obj, "namespace");
  const hasTopLevelLakehouse = topLevelCatalog != null || topLevelNamespace != null;
  const hasLakehouse = lakehouse != null;
  if (hasTopLevelLakehouse && hasLakehouse) {
    throw new Error(conflictingLakehouseBlockAndFlatFieldsMessage);
  }
  const isLakehouse = hasTopLevelLakehouse || hasLakehouse;
  if (isLakehouse && (dataset !== undefined || schema !== undefined)) {
    throw new Error(conflictingLakehouseAndDatasetMessage);
  }
  return {
    name,
    project: project !== undefined ? project : database,
    dataset: dataset !== undefined ? dataset : schema,
    includeDependentAssertions,
    lakehouse,
    topLevelCatalog,
    topLevelNamespace,
    hasTopLevelLakehouse,
    hasLakehouse,
    isLakehouse,
    catalog: topLevelCatalog ?? lakehouse?.catalog,
    namespace: topLevelNamespace ?? lakehouse?.namespace,
    database,
    schema,
  };
}

export function isResolvableArray(parts: any[]): parts is [string, string?, string?, string?] {
  if (parts.some((part) => typeof part !== "string")) {
    return false;
  }
  return parts.length > 0 && parts.length <= 4;
}

export function resolvableAsActionConfigTarget(
  resolvable: string | object,
): dataform.ActionConfig.ITarget {
  if (typeof resolvable === "string") {
    const parts = resolvable.split(".").reverse();
    if (!isResolvableArray(parts) || parts.length > 3) {
      throw new Error(invalidDependencyInputMessage);
    }

    const [name, schema, database] = parts;
    return {
      name,
      dataset: schema,
      project: database,
    };
  }

  if (resolvable && typeof resolvable === "object" && !Array.isArray(resolvable)) {
    const obj = resolvable as Record<string, any>;
    const parsed = parseTargetObjectFields(obj);
    const normalized: Record<string, any> = { ...obj };
    if (parsed.database !== undefined) {
      normalized.project = parsed.database;
      delete normalized.database;
    } else if (normalized.database === undefined) {
      delete normalized.database;
    }
    if (parsed.schema !== undefined) {
      normalized.dataset = parsed.schema;
      delete normalized.schema;
    } else if (normalized.schema === undefined) {
      delete normalized.schema;
    }
    if (parsed.hasTopLevelLakehouse) {
      normalized.lakehouse = {
        ...(parsed.topLevelCatalog !== undefined ? { catalog: parsed.topLevelCatalog } : {}),
        ...(parsed.topLevelNamespace !== undefined ? { namespace: parsed.topLevelNamespace } : {}),
      };
      delete normalized.catalog;
      delete normalized.namespace;
    } else {
      if (normalized.catalog === undefined) {
        delete normalized.catalog;
      }
      if (normalized.namespace === undefined) {
        delete normalized.namespace;
      }
    }
    return normalized as dataform.ActionConfig.ITarget;
  }

  return resolvable as dataform.ActionConfig.ITarget;
}
