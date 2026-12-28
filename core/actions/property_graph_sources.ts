import { IResolvable } from "df/core/contextables";
import { hasInvalidProjectColonUsage, stripProjectDomainPrefix } from "df/core/targets";
import { resolvableAsTarget } from "df/core/utils";
import { dataform } from "df/protos/ts";

const TABLE_SOURCE_URI_REGEX =
  /^bigquery\.googleapis\.com\/projects\/([^/]+)\/datasets\/([^/]+)\/tables\/([^/]+)$/;

const BIGLAKE_TABLE_SOURCE_URI_REGEX =
  /^biglake\.googleapis\.com\/projects\/([^/]+)\/catalogs\/([^/]+)\/namespaces\/([^/]+)\/tables\/([^/]+)$/;

function hasValidUriSegments(project: string, ...segments: string[]): boolean {
  return (
    !hasInvalidProjectColonUsage(project) &&
    !stripProjectDomainPrefix(project).includes(".") &&
    segments.every((segment) => !segment.includes("."))
  );
}

/**
 * Validates and normalizes an entity or relationship `source.ref` object into an `ITarget`.
 */
export function resolveSourceRef(
  ref: dataform.IDataSourceRef,
  defaultLakehouseConfig: dataform.IDefaultLakehouseConfig | null | undefined,
  where: string,
): dataform.ITarget {
  if (!ref.name) {
    throw new Error(`${where}: 'source.ref' must include a 'name'.`);
  }
  const hasCatalogOrNamespace = Boolean(ref.catalog || ref.namespace);
  const hasLakehouse = Boolean(ref.lakehouse);
  const hasSchema = Boolean(ref.schema);
  if (hasCatalogOrNamespace && hasLakehouse) {
    throw new Error(
      `${where}: 'source.ref' cannot specify both 'lakehouse' and 'catalog'/'namespace'.`,
    );
  }
  if (hasSchema && (hasCatalogOrNamespace || hasLakehouse)) {
    throw new Error(
      `${where}: 'source.ref' cannot specify both 'schema' and 'lakehouse'/'catalog'/'namespace'.`,
    );
  }
  const catalog = ref.catalog || ref.lakehouse?.catalog || undefined;
  const namespace = ref.namespace || ref.lakehouse?.namespace || undefined;
  if (catalog?.includes(".")) {
    throw new Error(`${where}: 'source.ref' catalog cannot include '.' (got '${catalog}').`);
  }
  if (namespace?.includes(".")) {
    throw new Error(`${where}: 'source.ref' namespace cannot include '.' (got '${namespace}').`);
  }
  // Build a plain object with only set fields so protobufjs empty-string defaults on unset fields
  // don't trigger Lakehouse resolution for ordinary refs.
  const plainRef: IResolvable = { name: ref.name };
  if (ref.schema) {
    plainRef.schema = ref.schema;
  }
  if (ref.database) {
    plainRef.database = ref.database;
  }
  if (
    Object.prototype.hasOwnProperty.call(ref, "includeDependentAssertions") &&
    typeof ref.includeDependentAssertions === "boolean"
  ) {
    plainRef.includeDependentAssertions = ref.includeDependentAssertions;
  }
  if (hasCatalogOrNamespace || hasLakehouse) {
    plainRef.lakehouse = {
      ...(catalog ? { catalog } : {}),
      ...(namespace ? { namespace } : {}),
    };
  }
  return resolvableAsTarget(plainRef, defaultLakehouseConfig);
}

/**
 * Parses a string `source` (3-part BigQuery, 4-part Lakehouse, or BigQuery/BigLake resource URI).
 */
export function parseSourceTableString(rawSource: string, where: string): dataform.Target {
  const trimmed = rawSource.trim();
  if (trimmed.startsWith("//bigquery.googleapis.com/")) {
    throw new Error(
      `${where}: 'source' URI must not start with '//'; remove the leading '//' and use ` +
        `'bigquery.googleapis.com/projects/<project>/datasets/<dataset>/tables/<table>' ` +
        `(got '${rawSource}').`,
    );
  }
  if (trimmed.startsWith("//biglake.googleapis.com/")) {
    throw new Error(
      `${where}: 'source' URI must not start with '//'; remove the leading '//' and use ` +
        `'biglake.googleapis.com/projects/<project>/catalogs/<catalog>/namespaces/<namespace>/tables/<table>' ` +
        `(got '${rawSource}').`,
    );
  }
  if (trimmed.startsWith("bigquery.googleapis.com/")) {
    const match = trimmed.match(TABLE_SOURCE_URI_REGEX);
    if (!match || !hasValidUriSegments(match[1], match[2], match[3])) {
      throw new Error(
        `${where}: 'source' URI must match ` +
          `'bigquery.googleapis.com/projects/<project>/datasets/<dataset>/tables/<table>' ` +
          `(got '${rawSource}').`,
      );
    }
    return dataform.Target.create({
      database: match[1],
      schema: match[2],
      name: match[3],
    });
  }
  if (trimmed.startsWith("biglake.googleapis.com/")) {
    const match = trimmed.match(BIGLAKE_TABLE_SOURCE_URI_REGEX);
    if (!match || !hasValidUriSegments(match[1], match[2], match[3], match[4])) {
      throw new Error(
        `${where}: 'source' URI must match ` +
          `'biglake.googleapis.com/projects/<project>/catalogs/<catalog>/namespaces/<namespace>/tables/<table>' ` +
          `(got '${rawSource}').`,
      );
    }
    return dataform.Target.create({
      database: match[1],
      schema: `${match[2]}.${match[3]}`,
      name: match[4],
      targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
    });
  }

  const withoutPrefix = trimmed.startsWith("bigquery:")
    ? trimmed.slice("bigquery:".length)
    : trimmed;
  if (!withoutPrefix.includes("/") && !hasInvalidProjectColonUsage(withoutPrefix)) {
    const colonIndex = withoutPrefix.indexOf(":");
    const domain = colonIndex > 0 ? withoutPrefix.slice(0, colonIndex) : "";
    const domainPrefix = domain ? `${domain}:` : "";
    const afterDomain = stripProjectDomainPrefix(withoutPrefix);
    const parts = afterDomain.split(".");
    if ((!domain || domain.includes(".")) && parts.every((p) => p.length > 0)) {
      if (parts.length === 4) {
        return dataform.Target.create({
          database: `${domainPrefix}${parts[0]}`,
          schema: `${parts[1]}.${parts[2]}`,
          name: parts[3],
          targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
        });
      }
      if (parts.length === 3) {
        return dataform.Target.create({
          database: `${domainPrefix}${parts[0]}`,
          schema: parts[1],
          name: parts[2],
        });
      }
    }
  }
  throw new Error(
    `${where}: 'source' must be a '{ ref: ... }' object, 'bigquery:project.dataset.table', ` +
      `'project.dataset.table', 'bigquery:project.catalog.namespace.table', ` +
      `'project.catalog.namespace.table', ` +
      `'bigquery.googleapis.com/projects/<project>/datasets/<dataset>/tables/<table>', or ` +
      `'biglake.googleapis.com/projects/<project>/catalogs/<catalog>/namespaces/<namespace>/tables/<table>' ` +
      `(got '${rawSource}').`,
  );
}
