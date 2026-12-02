import { verifyObjectMatchesProto, VerifyProtoErrorBehaviour } from "df/common/protos";
import {
  ActionBuilder,
  checkConfigAdditionalOptionsOverlap,
  ILegacyBigQueryOptions,
  ILegacyTableAssertions,
  ILegacyTableConfig,
  LegacyConfigConverter,
  TableType,
} from "df/core/actions";
import { IncrementalTable } from "df/core/actions/incremental_table";
import {
  validateLakehouseBigQueryOptions,
  validateLakehouseColumns,
  validateLakehouseConfig,
  validateLakehouseTarget,
} from "df/core/actions/lakehouse";
import { View } from "df/core/actions/view";
import { ColumnDescriptors } from "df/core/column_descriptors";
import { Contextable, ITableContext, JitContextable, Resolvable } from "df/core/contextables";
import * as Path from "df/core/path";
import { Session } from "df/core/session";
import {
  actionConfigToCompiledGraphTarget,
  checkAssertionsForDependency,
  checkExcessProperties,
  configTargetToCompiledGraphTarget,
  getConnectionForIcebergTable,
  getEffectiveBucketName,
  getEffectiveTableFolderRoot,
  getEffectiveTableFolderSubpath,
  getFileFormatValueForIcebergTable,
  getStorageUriForIcebergTable,
  requireActionsConfigFile,
  resolvableAsTarget,
  resolveActionsConfigFilename,
  setActionJobLabels,
  strictKeysOf,
  toResolvable,
  validateConnectionFormat,
  validateNoMixedCompilationMode,
  validateQueryString,
  validateStorageUriFormat,
} from "df/core/utils";
import { dataform } from "df/protos/ts";

/** JiT compilation stage result. String is equivalint to {query: value}. */
export type JitTableResult = string | dataform.IJitTableResult;

/**
 * Tables are the fundamental building block for storing data when using Dataform. Dataform compiles
 * your Dataform core code into SQL, executes the SQL code, and creates your defined tables in
 * BigQuery. When [lineage emission](../lineage.md) is enabled, executing a table action emits
 * OpenLineage `RunEvent`s (`actionType: "TABLE"`) to Knowledge Catalog Lineage with the table's
 * `dependencyTargets` as `inputs` and the table target as `outputs` on `COMPLETE`.
 *
 * You can create tables in the following ways. Available config options are defined in
 * [TableConfig](configs.md#dataform-ActionConfig-TableConfig), and are shared across all the
 * following ways of creating tables.
 *
 * **Using a SQLX file:**
 *
 * ```sql
 * -- definitions/name.sqlx
 * config {
 *   type: "table"
 * }
 * SELECT 1
 * ```
 *
 * **Using action configs files:**
 *
 * ```yaml
 * # definitions/actions.yaml
 * actions:
 * - table:
 *   filename: name.sql
 * ```
 *
 * ```sql
 * -- definitions/name.sql
 * SELECT 1
 * ```
 *
 * **Using the Javascript API:**
 *
 * ```js
 * // definitions/file.js
 * table("name", { type: "table" }).query("SELECT 1 AS TEST")
 * ```
 *
 * Note: When using the Javascript API, methods in this class can be accessed by the returned value.
 * This is where `query` comes from.
 */
export class Table extends ActionBuilder<dataform.Table> {
  /** @hidden Hold a reference to the Session instance. */
  public session: Session;
  /**
   * @hidden If true, adds the inline assertions of dependencies as direct dependencies for this
   * action.
   */
  public dependOnDependencyAssertions: boolean = false;

  /** @hidden We delay contextification until the final compile step, so hold these here for now. */
  public contextableQuery: Contextable<ITableContext, string>;
  private contextableWhere: Contextable<ITableContext, string>;
  private contextableJitCode: JitContextable<ITableContext, JitTableResult> | undefined;
  private contextablePreOps: Array<Contextable<ITableContext, string | string[]>> = [];
  private contextablePostOps: Array<Contextable<ITableContext, string | string[]>> = [];

  /**
   * @hidden Stores the generated proto for the compiled graph.
   */
  private proto = dataform.Table.create({
    type: "table",
    enumType: dataform.TableType.TABLE,
    disabled: false,
    tags: [],
  });

  /** @hidden */
  private unverifiedConfig: any;
  private configPath: string | undefined;

  /** @hidden */
  constructor(session?: Session, unverifiedConfig?: any, configPath?: string) {
    super(session);
    this.session = session;
    this.configPath = configPath;
    // A copy is used here to prevent manipulation of the original.
    this.unverifiedConfig = Object.assign({}, unverifiedConfig);

    if (!unverifiedConfig) {
      return;
    }
    const hasDatasetOrSchema = Boolean(unverifiedConfig.dataset || unverifiedConfig.schema);
    const config = this.verifyConfig(unverifiedConfig);

    if (!config.name) {
      config.name = Path.basename(config.filename);
    }
    const fileName = configPath
      ? resolveActionsConfigFilename(config.filename, configPath)
      : config.filename;
    this.isLakehouseTarget = validateLakehouseConfig(session, config, fileName, hasDatasetOrSchema);
    const target = actionConfigToCompiledGraphTarget(
      config,
      session.projectConfig?.defaultLakehouseConfig,
    );
    this.proto.target = this.applySessionToTarget(target, session.projectConfig, fileName, {
      validateTarget: true,
    });
    this.proto.canonicalTarget = this.applySessionToTarget(
      actionConfigToCompiledGraphTarget(
        config,
        session.canonicalProjectConfig?.defaultLakehouseConfig,
      ),
      session.canonicalProjectConfig,
    );

    if (configPath) {
      config.filename = fileName;
      this.query(requireActionsConfigFile(config.filename, session, "sql").query);
    }
    if (config.filename) {
      this.proto.fileName = config.filename;
    }

    if (config.dependOnDependencyAssertions) {
      this.setDependOnDependencyAssertions(config.dependOnDependencyAssertions);
    }
    if (config.dependencyTargets) {
      this.dependencies(
        config.dependencyTargets.map((dependencyTarget) =>
          configTargetToCompiledGraphTarget(
            dataform.ActionConfig.Target.create(dependencyTarget),
            session.projectConfig?.defaultLakehouseConfig,
          ),
        ),
      );
    }
    if (config.hermetic !== undefined) {
      this.hermetic(config.hermetic);
    }
    if (config.disabled) {
      this.disabled();
    }
    if (config.tags) {
      this.tags(config.tags);
    }
    if (config.description) {
      this.description(config.description);
    }
    if (config.metadata) {
      if (!this.proto.actionDescriptor) {
        this.proto.actionDescriptor = {};
      }
      this.proto.actionDescriptor.metadata = config.metadata;
    }
    if (config.columns?.length) {
      this.columns(
        config.columns.map((columnDescriptor) =>
          dataform.ActionConfig.ColumnDescriptor.create(columnDescriptor),
        ),
      );
    }
    // Must run before `this.applyInlineAssertions(...)` so built-in assertions inherit the resolved `jobLabels`.
    setActionJobLabels(this.proto, config.jobLabels, this.session);
    if (config.assertions) {
      this.applyInlineAssertions(
        dataform.ActionConfig.TableAssertionsConfig.create(config.assertions),
      );
    }
    if (config.preOperations) {
      this.preOps(config.preOperations);
    }
    if (config.postOperations) {
      this.postOps(config.postOperations);
    }
    this.bigquery({
      partitionBy: config.partitionBy,
      clusterBy: config.clusterBy,
      labels: config.labels,
      partitionExpirationDays: config.partitionExpirationDays,
      requirePartitionFilter: config.requirePartitionFilter,
      additionalOptions: config.additionalOptions,
      preserveGovernanceControls:
        config.preserveGovernanceControls ??
        session.projectConfig.preserveGovernanceControls ??
        false,
      ...(config.iceberg && !config.lakehouse
        ? {
            connection: getConnectionForIcebergTable(
              config.iceberg.connection,
              session.projectConfig.defaultIcebergConfig?.connection,
            ),
            fileFormat: getFileFormatValueForIcebergTable(config.iceberg.fileFormat),
            tableFormat: dataform.TableFormat.ICEBERG,
            storageUri: getStorageUriForIcebergTable(
              getEffectiveBucketName(
                session.projectConfig.defaultIcebergConfig?.bucketName,
                config.iceberg.bucketName,
              ),
              getEffectiveTableFolderRoot(
                session.projectConfig.defaultIcebergConfig?.tableFolderRoot,
                config.iceberg.tableFolderRoot,
              ),
              getEffectiveTableFolderSubpath(
                this.proto.target.schema,
                this.proto.target.name,
                session.projectConfig.defaultIcebergConfig?.tableFolderSubpath,
                config.iceberg.tableFolderSubpath,
              ),
            ),
          }
        : {}),
    });

    if (config.reservation) {
      if (!this.proto.actionDescriptor) {
        this.proto.actionDescriptor = {};
      }
      this.proto.actionDescriptor.reservation = config.reservation;
    }

    return this;
  }

  /**
   * @deprecated
   * Deprecated in favor of action type can being set in the configs passed to action constructor
   * functions, for example `publish("name", { type: "table" })`.
   */
  public type(type: TableType): this | undefined {
    let newAction: View | IncrementalTable;
    switch (type) {
      case "table":
        return this;
      case "incremental":
        newAction = new IncrementalTable(
          this.session,
          { ...this.unverifiedConfig, type: "incremental" },
          this.configPath,
        );
        break;
      case "view":
        newAction = new View(
          this.session,
          { ...this.unverifiedConfig, type: "view" },
          this.configPath,
        );
        break;
      default:
        throw new Error(`Unexpected table type: ${type}`);
    }
    const existingAction = this.session.actions.indexOf(this);
    if (existingAction === -1) {
      throw Error(
        "Expected pre-existing action, but none found. Please report this to the Dataform team.",
      );
    }
    this.session.actions[existingAction] = newAction;
  }

  /**
   * Sets the query to generate the table from.
   */
  public query(query: Contextable<ITableContext, string>): this {
    this.contextableQuery = query;
    return this;
  }

  /** @hidden */
  public where(where: Contextable<ITableContext, string>) {
    this.contextableWhere = where;
    return this;
  }

  public jitCode(jitCode: JitContextable<ITableContext, JitTableResult>) {
    if (!this.proto.actionDescriptor) {
      this.proto.actionDescriptor = {};
    }
    this.proto.actionDescriptor.compilationMode =
      dataform.ActionCompilationMode.ACTION_COMPILATION_MODE_JIT;
    this.contextableJitCode = jitCode;
    return this;
  }

  /**
   * Sets a pre-operation to run before the query is run. This is often used for temporarily
   * granting permission to access source tables.
   *
   * Example:
   *
   * ```js
   * // definitions/file.js
   * publish("example")
   *   .preOps(ctx => `GRANT \`roles/bigquery.dataViewer\` ON TABLE ${ctx.ref("other_table")} TO "group:automation@example.com"`)
   *   .query(ctx => `SELECT * FROM ${ctx.ref("other_table")}`)
   *   .postOps(ctx => `REVOKE \`roles/bigquery.dataViewer\` ON TABLE ${ctx.ref("other_table")} TO "group:automation@example.com"`)
   * ```
   */
  public preOps(pres: Contextable<ITableContext, string | string[]>): this {
    this.contextablePreOps.push(pres);
    return this;
  }

  /**
   * Sets a post-operation to run after the query is run. This is often used for revoking temporary
   * permissions granted to access source tables.
   *
   * Example:
   *
   * ```js
   * // definitions/file.js
   * publish("example")
   *   .preOps(ctx => `GRANT \`roles/bigquery.dataViewer\` ON TABLE ${ctx.ref("other_table")} TO "group:automation@example.com"`)
   *   .query(ctx => `SELECT * FROM ${ctx.ref("other_table")}`)
   *   .postOps(ctx => `REVOKE \`roles/bigquery.dataViewer\` ON TABLE ${ctx.ref("other_table")} TO "group:automation@example.com"`)
   * ```
   */
  public postOps(posts: Contextable<ITableContext, string | string[]>): this {
    this.contextablePostOps.push(posts);
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [TableConfig.disabled](configs.md#dataform-ActionConfig-TableConfig).
   *
   * If called with `true`, this action is not executed. The action can still be depended upon.
   * Useful for temporarily turning off broken actions.
   */
  public disabled(disabled = true): this {
    this.proto.disabled = disabled;
    this.setInlineAssertionsDisabled(disabled);
    return this;
  }

  /**
   * @deprecated Deprecated in favor of options available directly on
   * [TableConfig](configs.md#dataform-ActionConfig-TableConfig). For example:
   * `publish("name", { type: "table", partitionBy: "column" }`).
   *
   * Sets bigquery options for the action.
   */
  public bigquery(bigquery: dataform.IBigQueryOptions): this {
    if (!!bigquery.labels && Object.keys(bigquery.labels).length > 0) {
      if (!this.proto.actionDescriptor) {
        this.proto.actionDescriptor = {};
      }
      this.proto.actionDescriptor.bigqueryLabels = bigquery.labels;
    }

    const bigqueryFiltered = LegacyConfigConverter.legacyConvertBigQueryOptions(bigquery);
    if (Object.values(bigqueryFiltered).length > 0) {
      this.proto.bigquery = dataform.BigQueryOptions.create(bigqueryFiltered);
    }
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [TableConfig.dependencies](configs.md#dataform-ActionConfig-TableConfig).
   *
   * Sets dependencies of the table.
   */
  public dependencies(value: Resolvable | Resolvable[]): this {
    const newDependencies = Array.isArray(value) ? value : [value];
    newDependencies.forEach((resolvable) => {
      const dependencyTarget = checkAssertionsForDependency(this, resolvable);
      if (!!dependencyTarget) {
        this.proto.dependencyTargets.push(dependencyTarget);
      }
    });
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [TableConfig.hermetic](configs.md#dataform-ActionConfig-TableConfig).
   *
   * If true, this indicates that the action only depends on data from explicitly-declared
   * dependencies. Otherwise if false, it indicates that the  action depends on data from a source
   * which has not been declared as a dependency.
   */
  public hermetic(hermetic: boolean): void {
    this.proto.hermeticity = hermetic
      ? dataform.ActionHermeticity.HERMETIC
      : dataform.ActionHermeticity.NON_HERMETIC;
  }

  /**
   * @deprecated Deprecated in favor of
   * [TableConfig.tags](configs.md#dataform-ActionConfig-TableConfig).
   *
   * Sets a list of user-defined tags applied to this action.
   */
  public tags(value: string | string[]): this {
    const newTags = typeof value === "string" ? [value] : value;
    newTags.forEach((t) => {
      this.proto.tags.push(t);
    });
    this.addInlineAssertionsTags(value);
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [TableConfig.description](configs.md#dataform-ActionConfig-TableConfig).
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
   * [TableConfig.columns](configs.md#dataform-ActionConfig-TableConfig).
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

  /**
   * @deprecated Deprecated in favor of
   * [TableConfig.project](configs.md#dataform-ActionConfig-TableConfig).
   *
   * Sets the database (Google Cloud project ID) in which to create the output of this action.
   */
  public database(database: string): this {
    this.proto.target = this.applySessionToTarget(
      dataform.Target.create({ ...this.proto.target, database }),
      this.session.projectConfig,
      this.proto.fileName,
      { validateTarget: true, validateFields: ["database"] },
    );
    this.updateInlineAssertionsDatabase(database, this.proto.target);
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [TableConfig.dataset](configs.md#dataform-ActionConfig-TableConfig).
   *
   * Sets the schema (BigQuery dataset) in which to create the output of this action.
   *
   * If inline assertions are defined on this action, changing the schema also updates their
   * generated names (to include the new schema) and, unless an assertion dataset or
   * `defaultAssertionDataset` is configured, their target dataset. Any references to those inline
   * assertions by generated name (such as `dependencies` or `--actions`) must use the updated name.
   */
  public schema(schema: string): this {
    if (this.isLakehouseTarget) {
      this.session.compileError(
        new Error("Cannot specify both 'lakehouse' and 'dataset'/'schema' on the same action."),
        this.proto.fileName,
        this.proto.target,
      );
      return this;
    }
    this.proto.target = this.applySessionToTarget(
      dataform.Target.create({ ...this.proto.target, schema }),
      this.session.projectConfig,
      this.proto.fileName,
      { validateTarget: true, validateFields: ["schema"] },
    );
    this.updateInlineAssertionsSchema(schema, this.proto.target);
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [TableConfig.assertions](configs.md#dataform-ActionConfig-TableConfig).
   *
   * Sets in-line assertions for this table.
   */
  public assertions(
    tableAssertionsConfig: dataform.ActionConfig.ITableAssertionsConfig | ILegacyTableAssertions,
  ): Table {
    return this.applyInlineAssertions(
      this.normalizeInlineAssertionsConfig(tableAssertionsConfig, this.proto.fileName),
    );
  }

  private applyInlineAssertions(
    tableAssertionsConfig: dataform.ActionConfig.ITableAssertionsConfig,
  ): Table {
    if (this.isLakehouseTarget) {
      this.session.compileError(
        new Error("Inline assertions are not supported for Lakehouse (4-part) targets"),
        this.proto.fileName,
        this.proto.target,
      );
      return this;
    }
    this.generateInlineAssertions(tableAssertionsConfig, this.proto);
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [TableConfig.dependOnDependencyAssertions](configs.md#dataform-ActionConfig-TableConfig).
   *
   * When called with `true`, assertions dependent upon any dependency will be add as dedpendency
   * to this action.
   */
  public setDependOnDependencyAssertions(dependOnDependencyAssertions: boolean): this {
    this.dependOnDependencyAssertions = dependOnDependencyAssertions;
    return this;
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
  public getCanonicalTarget() {
    return dataform.Target.create(this.proto.canonicalTarget);
  }

  /** @hidden */
  public compile() {
    if (this.contextableJitCode) {
      this.compileJit();
    } else {
      this.compileAot();
    }

    if (this.proto.bigquery?.connection) {
      validateConnectionFormat(this.proto.bigquery.connection);
    }

    if (this.proto.bigquery?.storageUri) {
      validateStorageUriFormat(this.proto.bigquery.storageUri);
    }

    if (this.isLakehouseTarget) {
      validateLakehouseTarget(this.session, this.proto.fileName, this.proto.target);
      validateLakehouseColumns(
        this.session,
        this.proto.actionDescriptor,
        this.proto.fileName,
        this.proto.target,
      );
      validateLakehouseBigQueryOptions(
        this.session,
        this.proto.bigquery,
        this.proto.fileName,
        this.proto.target,
      );
    }

    return verifyObjectMatchesProto(
      dataform.Table,
      this.proto,
      VerifyProtoErrorBehaviour.SUGGEST_REPORTING_TO_DATAFORM_TEAM,
    );
  }

  private compileJit() {
    validateNoMixedCompilationMode(
      this.session,
      this.getFileName(),
      this.contextableQuery,
      this.contextableWhere,
      this.contextablePostOps,
      this.contextablePreOps,
    );

    if (!this.proto.actionDescriptor) {
      this.proto.actionDescriptor = {};
    }
    this.proto.jitCode = this.contextableJitCode.toString();
  }

  private compileAot() {
    const context = new TableContext(this);
    const incrementalContext = new TableContext(this, true);

    this.proto.query = context.apply(this.contextableQuery);

    if (this.proto.enumType === dataform.TableType.INCREMENTAL) {
      this.proto.incrementalQuery = incrementalContext.apply(this.contextableQuery);

      this.proto.incrementalPreOps = this.contextifyOps(this.contextablePreOps, incrementalContext);
      this.proto.incrementalPostOps = this.contextifyOps(
        this.contextablePostOps,
        incrementalContext,
      );
    }

    if (this.contextableWhere) {
      this.proto.where = context.apply(this.contextableWhere);
    }

    this.proto.preOps = this.contextifyOps(this.contextablePreOps, context).filter(
      (op) => !!op.trim(),
    );
    this.proto.postOps = this.contextifyOps(this.contextablePostOps, context).filter(
      (op) => !!op.trim(),
    );

    validateQueryString(this.session, this.proto.query, this.proto.fileName);
    validateQueryString(this.session, this.proto.incrementalQuery, this.proto.fileName);
  }

  /** @hidden */
  private contextifyOps(
    contextableOps: Array<Contextable<ITableContext, string | string[]>>,
    currentContext: TableContext,
  ) {
    let protoOps: string[] = [];
    contextableOps.forEach((contextableOp) => {
      const appliedOps = currentContext.apply(contextableOp);
      protoOps = protoOps.concat(typeof appliedOps === "string" ? [appliedOps] : appliedOps);
    });
    return protoOps;
  }

  /**
   * @hidden Verify config checks that the constructor provided config matches the expected proto
   * structure, or the previously accepted legacy structure. If the legacy structure is used, it is
   * converted to the new structure.
   */
  private verifyConfig(
    // `any` is used here to facilitate the type merging of the legacy table config, which is very
    // different to the new structure.
    unverifiedConfig: dataform.ActionConfig.TableConfig | ILegacyTableConfig | any,
  ): dataform.ActionConfig.TableConfig {
    // The "type" field only exists on legacy table configs.
    if (unverifiedConfig.type) {
      if (unverifiedConfig.type !== "table") {
        throw ReferenceError(
          `Unexpected type for Table; want "table", got ${unverifiedConfig.type}`,
        );
      }
      delete unverifiedConfig.type;
    }
    // Legacy fields are converted to the new format whether or not "type" is set. These are no-ops
    // for configs already in the new format.
    this.normalizeLegacyConfigDependencies(unverifiedConfig);
    this.normalizeLegacyConfigAliases(unverifiedConfig);
    this.normalizeLegacyConfigInlineAssertions(unverifiedConfig);
    if (unverifiedConfig.columns) {
      unverifiedConfig.columns = ColumnDescriptors.normalizeConfigColumns(unverifiedConfig.columns);
    }

    unverifiedConfig =
      LegacyConfigConverter.insertLegacyBigQueryOptionsToConfigProto(unverifiedConfig);
    if (unverifiedConfig.bigquery) {
      checkExcessProperties(
        (e: Error) => {
          throw e;
        },
        unverifiedConfig.bigquery,
        strictKeysOf<ILegacyBigQueryOptions>()([
          "partitionBy",
          "clusterBy",
          "updatePartitionFilter",
          "labels",
          "partitionExpirationDays",
          "requirePartitionFilter",
          "additionalOptions",
          "incrementalPredicates",
          "iceberg",
        ]),
        "BigQuery table config",
      );
    }
    if (unverifiedConfig.iceberg) {
      if (
        typeof unverifiedConfig.iceberg.fileFormat === "string" &&
        unverifiedConfig.iceberg.fileFormat &&
        unverifiedConfig.iceberg.fileFormat.toUpperCase() !== "PARQUET"
      ) {
        throw new ReferenceError(
          `Unexpected file format; only "PARQUET" is allowed, got "${unverifiedConfig.iceberg.fileFormat}".`,
        );
      }
    }

    const config = verifyObjectMatchesProto(
      dataform.ActionConfig.TableConfig,
      unverifiedConfig,
      VerifyProtoErrorBehaviour.SHOW_DOCS_LINK,
    );

    if (
      !config.lakehouse &&
      !config.partitionBy &&
      (config.partitionExpirationDays || config.requirePartitionFilter)
    ) {
      this.session.compileError(
        `requirePartitionFilter/partitionExpirationDays are not valid for non partitioned BigQuery tables`,
        config.filename,
        dataform.Target.create({
          database: config.project,
          schema: config.dataset,
          name: config.name,
        }),
      );
    }

    if (config.additionalOptions) {
      checkConfigAdditionalOptionsOverlap(config, this.session);
    }

    return config;
  }
}

/**
 * @hidden
 */
export class TableContext implements ITableContext {
  constructor(
    private table: Table,
    private isIncremental = false,
  ) {}

  public self(): string {
    return this.resolve(this.table.getTarget());
  }

  public name(): string {
    return this.table.session.finalizeName(this.table.getTarget().name);
  }

  public ref(ref: Resolvable | string[], ...rest: string[]): string {
    ref = toResolvable(ref, rest);
    if (!resolvableAsTarget(ref, this.table.session.projectConfig?.defaultLakehouseConfig)) {
      this.table.session.compileError(new Error(`Action name is not specified`));
      return "";
    }
    this.table.dependencies(ref);
    return this.resolve(ref);
  }

  public resolve(ref: Resolvable | string[], ...rest: string[]) {
    return this.table.session.resolve(ref, ...rest);
  }

  public schema(): string {
    return this.table.finalizeSchema(this.table.getTarget().schema);
  }

  public database(): string {
    if (!this.table.getTarget().database) {
      this.table.session.compileError(new Error(`Warehouse does not support multiple databases`));
      return "";
    }

    return this.table.session.finalizeDatabase(this.table.getTarget().database);
  }

  public type(type: TableType) {
    this.table.type(type);
    return "";
  }

  public where(where: Contextable<ITableContext, string>) {
    this.table.where(where);
    return "";
  }

  public when(cond: boolean, trueCase: string, falseCase: string = "") {
    return cond ? trueCase : falseCase;
  }

  public incremental() {
    return !!this.isIncremental;
  }

  public preOps(statement: Contextable<ITableContext, string | string[]>) {
    this.table.preOps(statement);
    return "";
  }

  public postOps(statement: Contextable<ITableContext, string | string[]>) {
    this.table.postOps(statement);
    return "";
  }

  public disabled() {
    this.table.disabled();
    return "";
  }

  public bigquery(bigquery: dataform.IBigQueryOptions) {
    this.table.bigquery(bigquery);
    return "";
  }

  public dependencies(res: Resolvable) {
    this.table.dependencies(res);
    return "";
  }

  public apply<T>(value: Contextable<ITableContext, T>): T {
    if (typeof value === "function") {
      return (value as any)(this);
    } else {
      return value;
    }
  }

  public tags(tags: string[]) {
    this.table.tags(tags);
    return "";
  }
}
