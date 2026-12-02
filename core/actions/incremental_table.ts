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
import {
  validateLakehouseBigQueryOptions,
  validateLakehouseColumns,
  validateLakehouseConfig,
  validateLakehouseTarget,
} from "df/core/actions/lakehouse";
import { JitTableResult, Table } from "df/core/actions/table";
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

/**
 * When you define an incremental table, Dataform builds the incremental table from scratch only for
 * the first time. During subsequent executions, Dataform only inserts or merges new rows into the
 * incremental table according to the conditions that you configure. When
 * [lineage emission](../lineage.md) is enabled, executing an incremental table action emits
 * OpenLineage `RunEvent`s (`actionType: "TABLE"`) to Knowledge Catalog Lineage with the table's
 * `dependencyTargets` as `inputs` and the incremental table target as `outputs` on `COMPLETE`.
 *
 * You can create incremental tables in the following ways. Available config options are defined in
 * [IncrementalTableConfig](configs.md#dataform-ActionConfig-IncrementalTableConfig), and are shared across all the
 * following ways of creating tables.
 *
 * **Using a SQLX file:**
 *
 * ```sql
 * -- definitions/name.sqlx
 * config {
 *   type: "incremental"
 * }
 * -- This inserts `1` the first time running, and `2` on subsequent runs.
 * SELECT ${when(incremental(), 1, 2) }
 * ```
 *
 * <!-- Action configs files are not yet supported, until a new field incrementalFilename is
 * configured. Overall without JS templating supported in SQL files consumed by actions config
 * files, the CUJ kind of sucks anyway. -->
 *
 * **Using the Javascript API:**
 *
 * ```js
 * // definitions/file.js
 * publish("name", { type: "incremental" }).query(
 *   ctx => `SELECT ${ctx.when(ctx.incremental(), 1, 2) }`
 * )
 * ```
 *
 * Note: When using the Javascript API, methods in this class can be accessed by the returned value.
 * This is where `query` comes from.
 */
export class IncrementalTable extends ActionBuilder<dataform.Table> {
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
    type: "incremental",
    enumType: dataform.TableType.INCREMENTAL,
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
      // `project` and `dataset` are validated by `.database()` and `.schema()` below, except that
      // `.schema()` is not called for Lakehouse targets.
      validateFields: config.lakehouse ? ["name", "schema"] : ["name"],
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
    if (config.project) {
      this.database(config.project);
    }
    if (config.dataset && !config.lakehouse) {
      this.schema(config.dataset);
    }
    // Must run before `this.applyInlineAssertions(...)` so built-in assertions inherit the resolved `jobLabels`.
    setActionJobLabels(this.proto, config.jobLabels, this.session);
    if (config.assertions) {
      this.applyInlineAssertions(
        dataform.ActionConfig.TableAssertionsConfig.create(config.assertions),
      );
    }
    if (config.uniqueKey) {
      this.uniqueKey(config.uniqueKey);
    }
    this.protected(config.protected);
    if (config.preOperations) {
      this.preOps(config.preOperations);
    }
    if (config.postOperations) {
      this.postOps(config.postOperations);
    }
    this.bigquery({
      partitionBy: config.partitionBy,
      clusterBy: config.clusterBy,
      updatePartitionFilter: config.updatePartitionFilter,
      labels: config.labels,
      partitionExpirationDays: config.partitionExpirationDays,
      requirePartitionFilter: config.requirePartitionFilter,
      additionalOptions: config.additionalOptions,
      incrementalPredicates: config.incrementalPredicates,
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
    this.proto.onSchemaChange = this.mapOnSchemaChange(config.onSchemaChange);
    this.proto.incrementalStrategy = this.mapIncrementalStrategy(config.incrementalStrategy);

    this.checkIncrementalStrategyRequirements(config);
    this.checkMutuallyExclusivePredicates(config);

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
   * functions, for example `publish("name", { type: "incremental" })`.
   */
  public type(type: TableType): this | undefined {
    let newAction: View | Table;
    switch (type) {
      case "table":
        newAction = new Table(
          this.session,
          { ...this.unverifiedConfig, type: "table" },
          this.configPath,
        );
        break;
      case "incremental":
        return this;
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
   * [IncrementalTableConfig.disabled](configs.md#dataform-ActionConfig-IncrementalTableConfig).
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
   * @deprecated Deprecated in favor of
   * [IncrementalTableConfig.protected](configs.md#dataform-ActionConfig-IncrementalTableConfig).
   *
   * If called with `true`, prevents the dataset from being rebuilt from scratch.
   */
  public protected(isProtected: boolean): this {
    // To prevent accidental data deletion, protected defaults to true if unspecified.
    this.proto.protected = isProtected === undefined || isProtected === null || isProtected;
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [IncrementalTableConfig.uniqueKey](configs.md#dataform-ActionConfig-IncrementalTableConfig).
   *
   * If set, unique key represents a set of names of columns that will act as a the unique key. To
   * enforce this, when updating the incremental table, Dataform merges rows with `uniqueKey`
   * instead of appending them.
   */
  public uniqueKey(uniqueKey: string[]): void {
    this.proto.uniqueKey = uniqueKey;
  }

  /**
   * @deprecated Deprecated in favor of options available directly on
   * [IncrementalTableConfig](configs.md#dataform-ActionConfig-IncrementalTableConfig). For example:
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
   * [IncrementalTableConfig.dependencies](configs.md#dataform-ActionConfig-IncrementalTableConfig).
   *
   * Sets dependencies of the incremental table.
   */
  public dependencies(value: Resolvable | Resolvable[]): this {
    const newDependencies = Array.isArray(value) ? value : [value];
    newDependencies.forEach((resolvable) =>
      this.proto.dependencyTargets.push(checkAssertionsForDependency(this, resolvable)),
    );
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [IncrementalTableConfig.hermetic](configs.md#dataform-ActionConfig-IncrementalTableConfig).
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
   * [IncrementalTableConfig.tags](configs.md#dataform-ActionConfig-IncrementalTableConfig).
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
   * [IncrementalTableConfig.description](configs.md#dataform-ActionConfig-IncrementalTableConfig).
   *
   * Sets the description of this incremental table.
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
   * [IncrementalTableConfig.columns](configs.md#dataform-ActionConfig-IncrementalTableConfig).
   *
   * Sets the column descriptors of columns in this incremental table.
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
   * [IncrementalTableConfig.project](configs.md#dataform-ActionConfig-IncrementalTableConfig).
   *
   * Sets the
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
   * [IncrementalTableConfig.dataset](configs.md#dataform-ActionConfig-IncrementalTableConfig).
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
   * [IncrementalTableConfig.assertions](configs.md#dataform-ActionConfig-IncrementalTableConfig).
   *
   * Sets in-line assertions for this incremental table.
   */
  public assertions(
    tableAssertionsConfig: dataform.ActionConfig.ITableAssertionsConfig | ILegacyTableAssertions,
  ): IncrementalTable {
    return this.applyInlineAssertions(
      this.normalizeInlineAssertionsConfig(tableAssertionsConfig, this.proto.fileName),
    );
  }

  private applyInlineAssertions(
    tableAssertionsConfig: dataform.ActionConfig.ITableAssertionsConfig,
  ): IncrementalTable {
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
   * [IncrementalTableConfig.dependOnDependencyAssertions](configs.md#dataform-ActionConfig-IncrementalTableConfig).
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
    const context = new IncrementalTableContext(this);
    const incrementalContext = new IncrementalTableContext(this, true);

    this.proto.query = context.apply(this.contextableQuery);

    this.proto.incrementalQuery = incrementalContext.apply(this.contextableQuery);

    this.proto.incrementalPreOps = this.contextifyOps(this.contextablePreOps, incrementalContext);
    this.proto.incrementalPostOps = this.contextifyOps(this.contextablePostOps, incrementalContext);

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
    currentContext: IncrementalTableContext,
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
    unverifiedConfig: dataform.ActionConfig.IncrementalTableConfig | ILegacyTableConfig | any,
  ): dataform.ActionConfig.IncrementalTableConfig {
    // The "type" field only exists on legacy incremental table configs.
    if (unverifiedConfig.type) {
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
      dataform.ActionConfig.IncrementalTableConfig,
      unverifiedConfig,
      VerifyProtoErrorBehaviour.SHOW_DOCS_LINK,
    );

    if (config.additionalOptions) {
      checkConfigAdditionalOptionsOverlap(config, this.session);
    }

    return config;
  }

  // The type of onSchemaChange depends on the source file:
  // - for sqlx it will have type "string"
  // - for action.yaml it will be converted to enum which is represented
  // in TypeScript as a "number".
  private mapOnSchemaChange(onSchemaChange?: string | number): dataform.OnSchemaChange {
    if (!onSchemaChange) {
      return dataform.OnSchemaChange.IGNORE;
    }

    if (typeof onSchemaChange === "number") {
      switch (onSchemaChange) {
        case dataform.ActionConfig.OnSchemaChange.IGNORE:
          return dataform.OnSchemaChange.IGNORE;
        case dataform.ActionConfig.OnSchemaChange.FAIL:
          return dataform.OnSchemaChange.FAIL;
        case dataform.ActionConfig.OnSchemaChange.EXTEND:
          return dataform.OnSchemaChange.EXTEND;
        case dataform.ActionConfig.OnSchemaChange.SYNCHRONIZE:
          return dataform.OnSchemaChange.SYNCHRONIZE;
        default:
          throw new Error(`OnSchemaChange value "${onSchemaChange}" is not supported`);
      }
    }

    switch (onSchemaChange.toString().toUpperCase()) {
      case "IGNORE":
        return dataform.OnSchemaChange.IGNORE;
      case "FAIL":
        return dataform.OnSchemaChange.FAIL;
      case "EXTEND":
        return dataform.OnSchemaChange.EXTEND;
      case "SYNCHRONIZE":
        return dataform.OnSchemaChange.SYNCHRONIZE;
      default:
        throw new Error(`OnSchemaChange value "${onSchemaChange}" is not supported`);
    }
  }

  private mapIncrementalStrategy(
    incrementalStrategy?: string | number,
  ): dataform.IncrementalStrategy {
    if (!incrementalStrategy) {
      return dataform.IncrementalStrategy.INCREMENTAL_STRATEGY_UNSPECIFIED;
    }

    if (typeof incrementalStrategy === "number") {
      switch (incrementalStrategy) {
        case dataform.ActionConfig.IncrementalStrategy.INCREMENTAL_STRATEGY_UNSPECIFIED:
          return dataform.IncrementalStrategy.INCREMENTAL_STRATEGY_UNSPECIFIED;
        case dataform.ActionConfig.IncrementalStrategy.INCREMENTAL_STRATEGY_MERGE:
          return dataform.IncrementalStrategy.MERGE;
        case dataform.ActionConfig.IncrementalStrategy.INCREMENTAL_STRATEGY_INSERT_OVERWRITE:
          return dataform.IncrementalStrategy.INSERT_OVERWRITE;
        default:
          throw new Error(`IncrementalStrategy value "${incrementalStrategy}" is not supported`);
      }
    }

    switch (incrementalStrategy.toString().toUpperCase()) {
      case "INCREMENTAL_STRATEGY_UNSPECIFIED":
        return dataform.IncrementalStrategy.INCREMENTAL_STRATEGY_UNSPECIFIED;
      case "MERGE":
        return dataform.IncrementalStrategy.MERGE;
      case "INSERT_OVERWRITE":
        return dataform.IncrementalStrategy.INSERT_OVERWRITE;
      default:
        throw new Error(`IncrementalStrategy value "${incrementalStrategy}" is not supported`);
    }
  }

  private checkIncrementalStrategyRequirements(
    config: dataform.ActionConfig.IIncrementalTableConfig,
  ) {
    switch (this.proto.incrementalStrategy) {
      case dataform.IncrementalStrategy.INSERT_OVERWRITE:
        if (!this.proto.bigquery || !this.proto.bigquery.partitionBy) {
          this.session.compileError(
            new Error(`IncrementalStrategy 'insert_overwrite' requires 'partitionBy' to be set`),
            config.filename,
            this.proto.target,
          );
        }
        break;
      case dataform.IncrementalStrategy.MERGE:
        if (!this.proto.uniqueKey || this.proto.uniqueKey.length === 0) {
          this.session.compileError(
            new Error(`IncrementalStrategy 'merge' requires 'uniqueKey' to be set`),
            config.filename,
            this.proto.target,
          );
        }
        break;
      default:
        break;
    }
  }

  private checkMutuallyExclusivePredicates(config: dataform.ActionConfig.IIncrementalTableConfig) {
    if (
      this.proto.bigquery &&
      this.proto.bigquery.updatePartitionFilter &&
      this.proto.bigquery.incrementalPredicates &&
      this.proto.bigquery.incrementalPredicates.length > 0
    ) {
      this.session.compileError(
        new Error(
          `incrementalPredicates and updatePartitionFilter cannot be both set. Use only incrementalPredicates.`,
        ),
        config.filename,
        this.proto.target,
      );
    }
  }
}

/**
 * @hidden
 */
export class IncrementalTableContext implements ITableContext {
  constructor(
    private incrementalTable: IncrementalTable,
    private isIncremental = false,
  ) {}

  public self(): string {
    return this.resolve(this.incrementalTable.getTarget());
  }

  public name(): string {
    return this.incrementalTable.session.finalizeName(this.incrementalTable.getTarget().name);
  }

  public ref(ref: Resolvable | string[], ...rest: string[]): string {
    ref = toResolvable(ref, rest);
    if (
      !resolvableAsTarget(ref, this.incrementalTable.session.projectConfig?.defaultLakehouseConfig)
    ) {
      this.incrementalTable.session.compileError(new Error(`Action name is not specified`));
      return "";
    }
    this.incrementalTable.dependencies(ref);
    return this.resolve(ref);
  }

  public resolve(ref: Resolvable | string[], ...rest: string[]) {
    return this.incrementalTable.session.resolve(ref, ...rest);
  }

  public schema(): string {
    return this.incrementalTable.finalizeSchema(this.incrementalTable.getTarget().schema);
  }

  public database(): string {
    if (!this.incrementalTable.getTarget().database) {
      this.incrementalTable.session.compileError(
        new Error(`Warehouse does not support multiple databases`),
      );
      return "";
    }

    return this.incrementalTable.session.finalizeDatabase(
      this.incrementalTable.getTarget().database,
    );
  }

  public where(where: Contextable<ITableContext, string>) {
    this.incrementalTable.where(where);
    return "";
  }

  public when(cond: boolean, trueCase: string, falseCase: string = "") {
    return cond ? trueCase : falseCase;
  }

  public incremental() {
    return !!this.isIncremental;
  }

  public preOps(statement: Contextable<ITableContext, string | string[]>) {
    this.incrementalTable.preOps(statement);
    return "";
  }

  public postOps(statement: Contextable<ITableContext, string | string[]>) {
    this.incrementalTable.postOps(statement);
    return "";
  }

  public disabled() {
    this.incrementalTable.disabled();
    return "";
  }

  public bigquery(bigquery: dataform.IBigQueryOptions) {
    this.incrementalTable.bigquery(bigquery);
    return "";
  }

  public dependencies(res: Resolvable) {
    this.incrementalTable.dependencies(res);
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
    this.incrementalTable.tags(tags);
    return "";
  }
}
