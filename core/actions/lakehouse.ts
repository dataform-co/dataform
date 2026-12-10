import type { Session } from "df/core/session";
import { dataform } from "df/protos/ts";

export interface IResolvedLakehouseFields {
  catalog: string;
  namespace: string;
  schema?: string;
}

export function resolveLakehouseFields(
  lakehouse?: dataform.ActionConfig.ILakehouseConfig | null,
  defaultLakehouseConfig?: dataform.IDefaultLakehouseConfig | null,
): IResolvedLakehouseFields {
  const catalog = lakehouse?.catalog || defaultLakehouseConfig?.catalog || "";
  const namespace = lakehouse?.namespace || defaultLakehouseConfig?.namespace || "";
  return {
    catalog,
    namespace,
    schema: catalog && namespace ? `${catalog}.${namespace}` : undefined,
  };
}

export function resolveLakehouseSchema(
  lakehouse?: dataform.ActionConfig.ILakehouseConfig | null,
  defaultLakehouseConfig?: dataform.IDefaultLakehouseConfig | null,
  requireComplete = false,
): string | undefined {
  const { schema } = resolveLakehouseFields(lakehouse, defaultLakehouseConfig);
  if (requireComplete && !schema) {
    throw new Error(
      "Lakehouse target reference must specify both 'catalog' and 'namespace' (or set defaultLakehouseConfig in workflow_settings.yaml).",
    );
  }
  return schema;
}

export function validateLakehouseConfig(
  session: Session,
  config:
    | dataform.ActionConfig.TableConfig
    | dataform.ActionConfig.IncrementalTableConfig
    | dataform.ActionConfig.OperationConfig
    | dataform.ActionConfig.DeclarationConfig,
  fileName?: string,
  hasDatasetOrSchema?: boolean,
): boolean {
  if (!config.lakehouse) {
    return false;
  }
  const { catalog, namespace, schema } = resolveLakehouseFields(
    config.lakehouse,
    session.projectConfig?.defaultLakehouseConfig,
  );
  const errorTarget = dataform.Target.create({
    database: config.project || session.projectConfig?.defaultDatabase || undefined,
    schema: schema || config.dataset || session.projectConfig?.defaultSchema || undefined,
    name: config.name,
  });

  if (hasDatasetOrSchema || !!config.dataset) {
    session.compileError(
      new Error("Cannot specify both 'lakehouse' and 'dataset'/'schema' on the same action."),
      fileName,
      errorTarget,
    );
  }
  if ("iceberg" in config && !!config.iceberg) {
    session.compileError(
      new Error("Cannot specify both 'lakehouse' and 'iceberg' on the same action."),
      fileName,
      errorTarget,
    );
  }
  if (!catalog) {
    session.compileError(
      new Error(
        "When defining a Lakehouse target, 'catalog' must be defined in workflow_settings.yaml or the lakehouse config block.",
      ),
      fileName,
      errorTarget,
    );
  } else if (catalog.includes(".")) {
    session.compileError(
      new Error("Action target catalog cannot include '.'"),
      fileName,
      errorTarget,
    );
  }
  if (!namespace) {
    session.compileError(
      new Error(
        "When defining a Lakehouse target, 'namespace' must be defined in workflow_settings.yaml or the lakehouse config block.",
      ),
      fileName,
      errorTarget,
    );
  } else if (namespace.includes(".")) {
    session.compileError(
      new Error("Action target namespace cannot include '.'"),
      fileName,
      errorTarget,
    );
  }
  if (
    config instanceof dataform.ActionConfig.IncrementalTableConfig &&
    !session.projectConfig?.defaultSchema
  ) {
    session.compileError(
      new Error(
        "When defining an incremental Lakehouse table, 'defaultDataset' must be defined in workflow_settings.yaml.",
      ),
      fileName,
      errorTarget,
    );
  }
  return true;
}

export function validateLakehouseTarget(
  session: Session,
  fileName: string,
  target: dataform.ITarget,
) {
  if (!target?.database) {
    session.compileError(
      new Error(
        "When defining a Lakehouse target, 'defaultProject' must be defined in workflow_settings.yaml or 'project' in the action config.",
      ),
      fileName,
      target,
    );
  }
}

export function validateLakehouseColumns(
  session: Session,
  actionDescriptor: dataform.IActionDescriptor | null | undefined,
  fileName: string,
  target: dataform.ITarget,
) {
  if (
    actionDescriptor?.columns?.some(
      (column) => column.bigqueryPolicyTags && column.bigqueryPolicyTags.length > 0,
    )
  ) {
    session.compileError(
      new Error(
        "Column policy tags (bigqueryPolicyTags) are not supported for Lakehouse (4-part) targets",
      ),
      fileName,
      target,
    );
  }
}

export function validateLakehouseBigQueryOptions(
  session: Session,
  bigquery: dataform.IBigQueryOptions | null | undefined,
  fileName: string,
  target: dataform.ITarget,
) {
  if (!bigquery) {
    return;
  }
  if (bigquery.labels && Object.keys(bigquery.labels).length > 0) {
    session.compileError(
      new Error("BigQuery labels are not supported for Lakehouse (4-part) targets"),
      fileName,
      target,
    );
  }
  if (bigquery.clusterBy && bigquery.clusterBy.length > 0) {
    session.compileError(
      new Error("clusterBy is not supported for Lakehouse (4-part) targets"),
      fileName,
      target,
    );
  }
  if (
    bigquery.requirePartitionFilter ||
    bigquery.additionalOptions?.require_partition_filter !== undefined
  ) {
    session.compileError(
      new Error("requirePartitionFilter is not supported for Lakehouse (4-part) targets"),
      fileName,
      target,
    );
  }
  if (
    bigquery.partitionExpirationDays ||
    bigquery.additionalOptions?.partition_expiration_days !== undefined
  ) {
    session.compileError(
      new Error("partitionExpirationDays is not supported for Lakehouse (4-part) targets"),
      fileName,
      target,
    );
  }
}

const BIGQUERY_DATASET_CHARS_REGEX = /^[A-Za-z0-9_]+$/;
const BIGQUERY_DATASET_MAX_LENGTH = 1024;
const BIGQUERY_DATASET_SUFFIX_MAX_LENGTH = BIGQUERY_DATASET_MAX_LENGTH - 2;
const INFORMATION_SCHEMA_PREFIX_REGEX = /^[A-Za-z0-9_-]+$/;

function isInformationSchemaDataset(dataset: string): boolean {
  const dotIndex = dataset.indexOf(".");
  if (dotIndex <= 0 || dotIndex !== dataset.lastIndexOf(".")) {
    return false;
  }
  const prefix = dataset.slice(0, dotIndex);
  return (
    INFORMATION_SCHEMA_PREFIX_REGEX.test(prefix) &&
    dataset.slice(dotIndex + 1).toUpperCase() === "INFORMATION_SCHEMA"
  );
}

export function projectUsesLakehouse(session: Session): boolean {
  return (
    Boolean(
      session.projectConfig?.defaultLakehouseConfig?.catalog ||
      session.projectConfig?.defaultLakehouseConfig?.namespace,
    ) || session.actions.some((action) => action.isLakehouse())
  );
}

function validateLakehouseDatasetSetting(
  session: Session,
  settingName: "defaultDataset" | "defaultAssertionDataset" | "datasetSuffix",
  value: string | null | undefined,
  maxLength: number,
): boolean {
  if (!value) {
    return false;
  }
  const invalidChars = !BIGQUERY_DATASET_CHARS_REGEX.test(value);
  const tooLong = value.length > maxLength;
  if (invalidChars || tooLong) {
    const message =
      settingName === "datasetSuffix"
        ? `${settingName} ("${value}") is not valid in a project that uses Lakehouse. BigQuery dataset suffixes may only contain letters, digits, and underscores, and must be at most 1,022 characters.`
        : `${settingName} ("${value}") is not a valid BigQuery dataset name in a project that uses Lakehouse. BigQuery dataset names may only contain letters, digits, and underscores, and must be 1 to 1,024 characters.`;
    session.compileError(new Error(message), "workflow_settings.yaml");
    return false;
  }
  return true;
}

function validateLakehouseSuffixedDatasetLength(
  session: Session,
  settingName: "defaultDataset" | "defaultAssertionDataset",
  dataset: string,
  suffix: string,
) {
  const suffixed = `${dataset}_${suffix}`;
  if (suffixed.length > BIGQUERY_DATASET_MAX_LENGTH) {
    session.compileError(
      new Error(
        `${settingName} with datasetSuffix ("${suffixed}") is not a valid BigQuery dataset name in a project that uses Lakehouse. BigQuery dataset names must be 1 to 1,024 characters.`,
      ),
      "workflow_settings.yaml",
    );
  }
}

export function validateLakehouseDefaultDatasets(session: Session) {
  const defaultDataset = session.projectConfig?.defaultSchema;
  const defaultAssertionDataset = session.projectConfig?.assertionSchema;
  const datasetSuffix = session.projectConfig?.schemaSuffix;

  const hasValidDefaultDataset = validateLakehouseDatasetSetting(
    session,
    "defaultDataset",
    defaultDataset,
    BIGQUERY_DATASET_MAX_LENGTH,
  );
  const hasValidDefaultAssertionDataset = validateLakehouseDatasetSetting(
    session,
    "defaultAssertionDataset",
    defaultAssertionDataset,
    BIGQUERY_DATASET_MAX_LENGTH,
  );
  const hasValidDatasetSuffix = validateLakehouseDatasetSetting(
    session,
    "datasetSuffix",
    datasetSuffix,
    BIGQUERY_DATASET_SUFFIX_MAX_LENGTH,
  );

  if (hasValidDatasetSuffix) {
    if (hasValidDefaultDataset) {
      validateLakehouseSuffixedDatasetLength(
        session,
        "defaultDataset",
        defaultDataset,
        datasetSuffix,
      );
    }
    if (hasValidDefaultAssertionDataset) {
      validateLakehouseSuffixedDatasetLength(
        session,
        "defaultAssertionDataset",
        defaultAssertionDataset,
        datasetSuffix,
      );
    }
  }
}

export function validateLakehouseDeclarations(
  session: Session,
  declarations: Array<{
    configuredDataset?: string;
    fileName?: string;
    target: dataform.ITarget;
    isLakehouse: boolean;
  }>,
) {
  for (const declaration of declarations) {
    if (
      !declaration.isLakehouse &&
      declaration.configuredDataset?.includes(".") &&
      !isInformationSchemaDataset(declaration.configuredDataset)
    ) {
      session.compileError(
        new Error(
          `Declaration dataset ("${declaration.configuredDataset}") cannot include '.' in a project that uses Lakehouse. Use a 'lakehouse' block to declare a Lakehouse table, or set 'project' and 'dataset' separately to reference another project.`,
        ),
        declaration.fileName || "workflow_settings.yaml",
        declaration.target,
      );
    }
  }
}
