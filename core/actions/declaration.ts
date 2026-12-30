import { verifyObjectMatchesProto, VerifyProtoErrorBehaviour } from "df/common/protos";
import { ActionBuilder } from "df/core/actions";
import {
  validateLakehouseColumns,
  validateLakehouseConfig,
  validateLakehouseTarget,
} from "df/core/actions/lakehouse";
import { ColumnDescriptors, IColumnsDescriptor } from "df/core/column_descriptors";
import { Session } from "df/core/session";
import { actionConfigToCompiledGraphTarget } from "df/core/utils";
import { dataform } from "df/protos/ts";

/**
 * @hidden
 * @deprecated
 * This maintains backwards compatability with older versions.
 * Consider breaking backwards compatability of these in v4.
 */
interface ILegacyDeclarationConfig extends Omit<
  dataform.ActionConfig.IDeclarationConfig,
  "columns"
> {
  columns?: dataform.ActionConfig.IColumnDescriptor[] | IColumnsDescriptor;
  database?: string;
  schema?: string;
  fileName?: string;
  type?: string;
}

/**
 * You can declare any BigQuery table as a data source in Dataform. Declaring BigQuery data
 * sources that are external to Dataform lets you treat those data sources as Dataform objects.
 *
 * Declaring data sources is optional, but can be useful when you want to do the following:
 * * Reference or resolve declared sources in the same way as any other table in Dataform.
 * * View declared sources in the visualized Dataform graph.
 * * Use Dataform to manage the table-level and column-level descriptions of externally created
 *   tables.
 * * Trigger workflow invocations that include all the dependents of an external data source.
 *
 * You can create declarations in the following ways. Available config options are defined in
 * [DeclarationConfig](configs.md#dataform-ActionConfig-DeclarationConfig), and are shared across all
 * the following ways of creating declarations.
 *
 * **Using a SQLX file:**
 *
 * ```sql
 * -- definitions/name.sqlx
 * config {
 *   type: "declaration"
 * }
 * -- Note: no SQL should be present.
 * ```
 *
 * **Using action configs files:**
 *
 * ```yaml
 * # definitions/actions.yaml
 * actions:
 * - declaration:
 *     name: name
 * ```
 *
 * **Using the Javascript API:**
 *
 * ```js
 * // definitions/file.js
 * declare({ name: "name" })
 * ```
 */
export class Declaration extends ActionBuilder<dataform.Declaration> {
  /** @hidden Hold a reference to the Session instance. */
  public session: Session;

  /**
   * @hidden Stores the generated proto for the compiled graph.
   */
  private proto = dataform.Declaration.create();

  /** @hidden Explicit dataset configured on the declaration (before falling back to defaultDataset). */
  private configuredDataset?: string;

  /** @hidden Path of the actions.yaml file that defined this declaration, used only for error attribution. */
  private configPath?: string;

  /** @hidden */
  constructor(session?: Session, unverifiedConfig?: any, filename?: string, configPath?: string) {
    super(session);
    this.session = session;
    this.configPath = configPath;

    if (!unverifiedConfig) {
      return;
    }

    const hasDatasetOrSchema = Boolean(unverifiedConfig.dataset || unverifiedConfig.schema);
    const config = this.verifyConfig(unverifiedConfig, filename);
    this.configuredDataset = config.dataset || undefined;

    if (!config.name) {
      throw Error("Declarations must have a populated 'name' field.");
    }

    const resolvedFilename = config.filename || filename;
    this.isLakehouseTarget = validateLakehouseConfig(
      session,
      config,
      resolvedFilename,
      hasDatasetOrSchema,
    );
    const target = actionConfigToCompiledGraphTarget(
      config,
      session.projectConfig?.defaultLakehouseConfig,
    );
    this.proto.target = this.applySessionToTarget(target, session.projectConfig, resolvedFilename, {
      validateTarget: this.isLakehouseTarget,
    });
    this.proto.canonicalTarget = this.applySessionToTarget(
      actionConfigToCompiledGraphTarget(
        config,
        session.canonicalProjectConfig?.defaultLakehouseConfig,
      ),
      session.canonicalProjectConfig,
    );

    if (config.description) {
      this.description(config.description);
    }
    if (config.columns?.length) {
      this.columns(
        config.columns.map((columnDescriptor) =>
          dataform.ActionConfig.ColumnDescriptor.create(columnDescriptor),
        ),
      );
    }
    this.proto.fileName = config.filename || filename;
    this.proto.tags = config.tags || [];
    const alias = this.configureAlias(unverifiedConfig, this.proto.target, this.getErrorFileName());
    if (alias) {
      this.proto.alias = alias;
    }
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [DeclarationConfig.description](configs.md#dataform-ActionConfig-DeclarationConfig).
   *
   * Sets the description of this assertion.
   */
  public description(description: string): this {
    if (!this.proto.actionDescriptor) {
      this.proto.actionDescriptor = {};
    }
    this.proto.actionDescriptor.description = description;
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [DeclarationConfig.columns](configs.md#dataform-ActionConfig-DeclarationConfig).
   *
   * Sets the column descriptors of columns in this table.
   */
  public columns(columns: dataform.ActionConfig.ColumnDescriptor[]): this {
    if (!this.proto.actionDescriptor) {
      this.proto.actionDescriptor = {};
    }
    this.proto.actionDescriptor.columns =
      ColumnDescriptors.mapConfigProtoToCompilationProto(columns);
    return this;
  }

  /** @hidden */
  public getConfiguredDataset() {
    return this.configuredDataset;
  }

  /** @hidden */
  public getErrorFileName(): string | undefined {
    return this.proto.fileName || this.configPath;
  }

  /** @hidden */
  public getFileName() {
    return this.proto.fileName;
  }

  /** @hidden */
  public getTarget() {
    return dataform.Target.create(this.proto.target);
  }

  /** @hidden */
  public compile() {
    if (this.isLakehouseTarget) {
      validateLakehouseTarget(this.session, this.proto.fileName, this.proto.target);
      validateLakehouseColumns(
        this.session,
        this.proto.actionDescriptor,
        this.proto.fileName,
        this.proto.target,
      );
    }
    return verifyObjectMatchesProto(
      dataform.Declaration,
      this.proto,
      VerifyProtoErrorBehaviour.SUGGEST_REPORTING_TO_DATAFORM_TEAM,
    );
  }

  /**
   * @hidden Verify config checks that the constructor provided config matches the expected proto
   * structure, or the previously accepted legacy structure. If the legacy structure is used, it is
   * converted to the new structure.
   */
  private verifyConfig(
    unverifiedConfig: ILegacyDeclarationConfig,
    fileName?: string,
  ): dataform.ActionConfig.DeclarationConfig {
    const configToVerify: ILegacyDeclarationConfig = {
      ...unverifiedConfig,
      ...(unverifiedConfig.columns !== undefined
        ? { columns: ColumnDescriptors.normalizeConfigColumns(unverifiedConfig.columns) }
        : {}),
    };
    this.normalizeLegacyConfigAliases(configToVerify, fileName);

    if (configToVerify.type) {
      delete configToVerify.type;
    }

    return verifyObjectMatchesProto(
      dataform.ActionConfig.DeclarationConfig,
      configToVerify,
      VerifyProtoErrorBehaviour.SHOW_DOCS_LINK,
    );
  }
}
