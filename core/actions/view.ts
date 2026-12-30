import { verifyObjectMatchesProto, VerifyProtoErrorBehaviour } from "df/common/protos";
import {
  ActionBuilder,
  ILegacyBigQueryOptions,
  ILegacyTableAssertions,
  TableType,
} from "df/core/actions";
import { IncrementalTable } from "df/core/actions/incremental_table";
import { Table } from "df/core/actions/table";
import { ColumnDescriptors } from "df/core/column_descriptors";
import { Contextable, ITableContext, JitContextable, Resolvable } from "df/core/contextables";
import * as Path from "df/core/path";
import { Session } from "df/core/session";
import {
  actionConfigToCompiledGraphTarget,
  checkAssertionsForDependency,
  checkExcessProperties,
  configTargetToCompiledGraphTarget,
  requireActionsConfigFile,
  resolvableAsTarget,
  resolveActionsConfigFilename,
  setActionJobLabels,
  strictKeysOf,
  toResolvable,
  validateNoMixedCompilationMode,
  validateQueryString,
} from "df/core/utils";
import { dataform } from "df/protos/ts";

/**
 * @hidden
 * @deprecated
 * These options are only here to preserve backwards compatibility of legacy config options.
 * Consider breaking backwards compatability of these in v4.
 */
export interface ILegacyViewBigqueryConfig {
  partitionBy?: string;
  clusterBy?: string[];
  allowNonIncrementalDefinition?: boolean;
  maxStaleness?: string;
  labels: { [key: string]: string };
  additionalOptions: { [key: string]: string };
}

export type JitViewResult = string | dataform.IJitTableResult;

/**
 * Views are virtualised tables. They are useful for creating a new structured table without having
 * to copy the original data to it, which can result in significant cost savings for avoiding data
 * processing and storage. When [lineage emission](../lineage.md) is enabled, executing a view action
 * emits OpenLineage `RunEvent`s (`actionType: "TABLE"`) to Knowledge Catalog Lineage with the view's
 * `dependencyTargets` as `inputs` and the view target as `outputs` on `COMPLETE`.
 *
 * You can create views in the following ways. Available config options are defined in
 * [ViewConfig](configs.md#dataform-ActionConfig-ViewConfig), and are shared across all the
 * following ways of creating tables.
 *
 * **Using a SQLX file:**
 *
 * ```sql
 * -- definitions/name.sqlx
 * config {
 *   type: "view"
 * }
 * SELECT column FROM someTable
 * ```
 *
 * **Using action configs files:**
 *
 * ```yaml
 * # definitions/actions.yaml
 * actions:
 * - view:
 *     filename: name.sql
 * ```
 *
 * ```sql
 * -- definitions/name.sql
 * SELECT column FROM someTable
 * ```
 *
 * **Using the Javascript API:**
 *
 * ```js
 * // definitions/file.js
 * publish("name", { type: "view" }).query("SELECT column FROM someTable")
 * ```
 *
 * Note: When using the Javascript API, methods in this class can be accessed by the returned value.
 * This is where `query` comes from.
 */
export class View extends ActionBuilder<dataform.Table> {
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
  private contextableJitCode: JitContextable<ITableContext, JitViewResult> | undefined;
  private contextablePreOps: Array<Contextable<ITableContext, string | string[]>> = [];
  private contextablePostOps: Array<Contextable<ITableContext, string | string[]>> = [];

  /**
   * @hidden Stores the generated proto for the compiled graph.
   */
  private proto: dataform.Table = dataform.Table.create({
    type: "view",
    enumType: dataform.TableType.VIEW,
    tags: [],
  });

  /** @hidden */
  private unverifiedConfig: any;
  private configPath: string | undefined;
  private hasLakehouseConfig = false;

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

    const config = this.verifyConfig(unverifiedConfig);

    if (!config.name) {
      config.name = Path.basename(config.filename);
    }
    const target = actionConfigToCompiledGraphTarget(config);
    this.proto.target = this.applySessionToTarget(target, session.projectConfig, config.filename, {
      validateTarget: true,
      // `project` and `dataset` are validated by `.database()` and `.schema()` below.
      validateFields: ["name"],
    });
    this.proto.canonicalTarget = this.applySessionToTarget(target, session.canonicalProjectConfig);

    if (configPath) {
      config.filename = resolveActionsConfigFilename(config.filename, configPath);
      this.query(requireActionsConfigFile(config.filename, session, "sql").query);
    }
    if (config.filename) {
      this.proto.fileName = config.filename;
    }
    const alias = this.configureAlias(this.unverifiedConfig, this.proto.target, config.filename);
    if (alias) {
      this.proto.alias = alias;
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
    if (config.terminal) {
      this.terminalAction = true;
      this.proto.terminal = true;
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
    if (config.dataset) {
      this.schema(config.dataset);
    }
    // Must run before `this.generateInlineAssertions(...)` so built-in assertions inherit the resolved `jobLabels`.
    setActionJobLabels(this.proto, config.jobLabels, this.session);
    if (config.assertions) {
      this.generateInlineAssertions(
        dataform.ActionConfig.TableAssertionsConfig.create(config.assertions),
        this.proto,
      );
    }
    if (config.materialized) {
      this.materialized(config.materialized);
    }
    if (config.preOperations) {
      this.preOps(config.preOperations);
    }
    if (config.postOperations) {
      this.postOps(config.postOperations);
    }
    if (
      Object.keys(config.labels).length ||
      Object.keys(config.additionalOptions).length ||
      config.partitionBy.length > 0 ||
      config.clusterBy.length > 0 ||
      config.allowNonIncrementalDefinition ||
      config.maxStaleness.length > 0
    ) {
      this.bigquery({
        partitionBy: config.partitionBy,
        clusterBy: config.clusterBy,
        allowNonIncrementalDefinition: config.allowNonIncrementalDefinition,
        maxStaleness: config.maxStaleness,
        labels: config.labels,
        additionalOptions: config.additionalOptions,
      });
    }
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
    let newAction: IncrementalTable | Table;
    switch (type) {
      case "table":
        newAction = new Table(
          this.session,
          { ...this.unverifiedConfig, type: "table" },
          this.configPath,
        );
        break;
      case "incremental":
        newAction = new IncrementalTable(
          this.session,
          { ...this.unverifiedConfig, type: "incremental" },
          this.configPath,
        );
        break;
      case "view":
        return this;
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
   * [ViewConfig.disabled](configs.md#dataform-ActionConfig-ViewConfig).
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
   * [ViewConfig.materialized](configs.md#dataform-ActionConfig-ViewConfig).
   *
   * Applies the materialized view optimization, see
   * https://cloud.google.com/bigquery/docs/materialized-views-intro.
   */
  public materialized(materialized: boolean): void {
    this.proto.materialized = materialized;
  }

  /**
   * @deprecated Deprecated in favor of options available directly on
   * [ViewConfig](configs.md#dataform-ActionConfig-ViewConfig).
   *
   * Sets bigquery options for the action.
   */
  public bigquery(bigquery: dataform.IBigQueryOptions): this {
    this.proto.bigquery = dataform.BigQueryOptions.create(bigquery);
    if (!!bigquery.labels) {
      if (!this.proto.actionDescriptor) {
        this.proto.actionDescriptor = {};
      }
      this.proto.actionDescriptor.bigqueryLabels = bigquery.labels;
    }
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [ViewConfig.dependencies](configs.md#dataform-ActionConfig-ViewConfig).
   *
   * Sets dependencies of the view.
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
   * [ViewConfig.hermetic](configs.md#dataform-ActionConfig-ViewConfig).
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
   * [ViewConfig.tags](configs.md#dataform-ActionConfig-ViewConfig).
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
   * [ViewConfig.description](configs.md#dataform-ActionConfig-ViewConfig).
   *
   * Sets the description of this view.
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
   * [ViewConfig.columns](configs.md#dataform-ActionConfig-ViewConfig).
   *
   * Sets the column descriptors of columns in this view.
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
   * [ViewConfig.project](configs.md#dataform-ActionConfig-ViewConfig).
   *
   * Sets the
   * Sets the database (Google Cloud project ID) in which to create the output of this action.
   */
  public database(database: string): this {
    this.setTargetDatabase(this.proto, database);
    this.updateInlineAssertionsDatabase(database, this.proto.target);
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [ViewConfig.dataset](configs.md#dataform-ActionConfig-ViewConfig).
   *
   * Sets the schema (BigQuery dataset) in which to create the output of this action.
   *
   * If inline assertions are defined on this action, changing the schema also updates their
   * generated names (to include the new schema) and, unless an assertion dataset or
   * `defaultAssertionDataset` is configured, their target dataset. Any references to those inline
   * assertions by generated name (such as `dependencies` or `--actions`) must use the updated name.
   */
  public schema(schema: string): this {
    this.setTargetSchema(this.proto, schema);
    this.updateInlineAssertionsSchema(schema, this.proto.target, this.proto.canonicalTarget);
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [ViewConfig.assertions](configs.md#dataform-ActionConfig-ViewConfig).
   *
   * Sets in-line assertions for this view.
   */
  public assertions(
    tableAssertionsConfig: dataform.ActionConfig.ITableAssertionsConfig | ILegacyTableAssertions,
  ): View {
    if (!this.checkNoExistingInlineAssertions()) {
      return this;
    }
    this.generateInlineAssertions(
      this.normalizeInlineAssertionsConfig(tableAssertionsConfig, this.proto.fileName),
      this.proto,
    );
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [ViewConfig.dependOnDependencyAssertions](configs.md#dataform-ActionConfig-ViewConfig).
   *
   * When called with `true`, assertions dependent upon any dependency will be add as dedpendency
   * to this action.
   */
  public setDependOnDependencyAssertions(dependOnDependencyAssertions: boolean): this {
    this.dependOnDependencyAssertions = dependOnDependencyAssertions;
    return this;
  }

  public jitCode(jitCode: JitContextable<ITableContext, JitViewResult>) {
    if (!this.proto.actionDescriptor) {
      this.proto.actionDescriptor = {};
    }
    this.proto.actionDescriptor.compilationMode =
      dataform.ActionCompilationMode.ACTION_COMPILATION_MODE_JIT;
    this.contextableJitCode = jitCode;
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
    if (this.hasLakehouseConfig) {
      this.session.compileError(
        new Error("Lakehouse (4-part) targets are not supported for views and assertions"),
        this.proto.fileName,
        this.proto.target,
      );
    }
    if (this.contextableJitCode) {
      this.compileJit();
    } else {
      this.compileAot();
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

  /** @hidden */
  private compileAot() {
    const context = new ViewContext(this);
    const incrementalContext = new ViewContext(this, true);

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
    currentContext: ViewContext,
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
    unverifiedConfig: dataform.ActionConfig.ViewConfig | ILegacyBigQueryOptions | any,
  ): dataform.ActionConfig.ViewConfig {
    // The "type" field only exists on legacy view configs.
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
    if (unverifiedConfig?.bigquery) {
      checkExcessProperties(
        (e: Error) => {
          throw e;
        },
        unverifiedConfig.bigquery,
        strictKeysOf<ILegacyViewBigqueryConfig>()([
          "labels",
          "additionalOptions",
          "partitionBy",
          "clusterBy",
          "allowNonIncrementalDefinition",
          "maxStaleness",
        ]),
        "BigQuery view config",
      );
      // Shallow-clone before the delete-loop below so we don't mutate a caller-shared object.
      unverifiedConfig.bigquery = { ...unverifiedConfig.bigquery };
      if (!!unverifiedConfig.bigquery.labels) {
        unverifiedConfig.labels = unverifiedConfig.bigquery.labels;
        delete unverifiedConfig.bigquery.labels;
      }
      if (!!unverifiedConfig.bigquery.additionalOptions) {
        unverifiedConfig.additionalOptions = unverifiedConfig.bigquery.additionalOptions;
        delete unverifiedConfig.bigquery.additionalOptions;
      }
      if (!!unverifiedConfig.bigquery.partitionBy) {
        unverifiedConfig.partitionBy = unverifiedConfig.bigquery.partitionBy;
        delete unverifiedConfig.bigquery.partitionBy;
      }
      if (!!unverifiedConfig.bigquery.clusterBy) {
        unverifiedConfig.clusterBy = unverifiedConfig.bigquery.clusterBy;
        delete unverifiedConfig.bigquery.clusterBy;
      }
      if (unverifiedConfig.bigquery.allowNonIncrementalDefinition !== undefined) {
        unverifiedConfig.allowNonIncrementalDefinition =
          unverifiedConfig.bigquery.allowNonIncrementalDefinition;
        delete unverifiedConfig.bigquery.allowNonIncrementalDefinition;
      }
      if (unverifiedConfig.bigquery.maxStaleness !== undefined) {
        unverifiedConfig.maxStaleness = unverifiedConfig.bigquery.maxStaleness;
        delete unverifiedConfig.bigquery.maxStaleness;
      }
      if (Object.keys(unverifiedConfig.bigquery).length === 0) {
        delete unverifiedConfig.bigquery;
      }
    }

    if (unverifiedConfig.lakehouse !== undefined) {
      this.hasLakehouseConfig = true;
      delete unverifiedConfig.lakehouse;
    }

    const config = verifyObjectMatchesProto(
      dataform.ActionConfig.ViewConfig,
      unverifiedConfig,
      VerifyProtoErrorBehaviour.SHOW_DOCS_LINK,
    );

    if (!config.materialized && (config.partitionBy.length > 0 || config.clusterBy.length > 0)) {
      this.session.compileError(
        `partitionBy/clusterBy can be applied only to materialized views`,
        config.filename,
        dataform.Target.create({
          database: config.project,
          schema: config.dataset,
          name: config.name,
        }),
      );
    }

    const additionalAllowNonIncrementalDefinition =
      config.additionalOptions?.allow_non_incremental_definition;
    const additionalMaxStaleness = config.additionalOptions?.max_staleness;
    const hasAllowNonIncrementalDefinition =
      config.allowNonIncrementalDefinition || additionalAllowNonIncrementalDefinition !== undefined;
    const hasMaxStaleness = config.maxStaleness.length > 0 || additionalMaxStaleness !== undefined;

    if (!config.materialized && (hasAllowNonIncrementalDefinition || hasMaxStaleness)) {
      this.session.compileError(
        `allowNonIncrementalDefinition/maxStaleness can be applied only to materialized views`,
        config.filename,
        dataform.Target.create({
          database: config.project,
          schema: config.dataset,
          name: config.name,
        }),
      );
    }

    if (
      config.allowNonIncrementalDefinition &&
      additionalAllowNonIncrementalDefinition !== undefined
    ) {
      this.session.compileError(
        `allowNonIncrementalDefinition has been declared twice`,
        config.filename,
        dataform.Target.create({
          database: config.project,
          schema: config.dataset,
          name: config.name,
        }),
      );
    }

    if (config.maxStaleness.length > 0 && additionalMaxStaleness !== undefined) {
      this.session.compileError(
        `maxStaleness has been declared twice`,
        config.filename,
        dataform.Target.create({
          database: config.project,
          schema: config.dataset,
          name: config.name,
        }),
      );
    }

    const effectiveAllowNonIncrementalDefinition =
      config.allowNonIncrementalDefinition || additionalAllowNonIncrementalDefinition === "true";
    if (config.materialized && effectiveAllowNonIncrementalDefinition && !hasMaxStaleness) {
      this.session.compileError(
        `allowNonIncrementalDefinition requires maxStaleness to be set`,
        config.filename,
        dataform.Target.create({
          database: config.project,
          schema: config.dataset,
          name: config.name,
        }),
      );
    }

    return config;
  }
}

/**
 * @hidden
 */
export class ViewContext implements ITableContext {
  constructor(
    private view: View,
    private isIncremental = false,
  ) {}

  public self(): string {
    return this.resolve(this.view.getTarget());
  }

  public name(): string {
    return this.view.session.finalizeName(this.view.getTarget().name);
  }

  public ref(ref: Resolvable | string[], ...rest: string[]): string {
    ref = toResolvable(ref, rest);
    if (!resolvableAsTarget(ref, this.view.session.projectConfig?.defaultLakehouseConfig)) {
      this.view.session.compileError(new Error(`Action name is not specified`));
      return "";
    }
    this.view.dependencies(ref);
    return this.resolve(ref);
  }

  public resolve(ref: Resolvable | string[], ...rest: string[]) {
    return this.view.session.resolve(ref, ...rest);
  }

  public schema(): string {
    return this.view.session.finalizeSchema(this.view.getTarget().schema);
  }

  public database(): string {
    if (!this.view.getTarget().database) {
      this.view.session.compileError(new Error(`Warehouse does not support multiple databases`));
      return "";
    }

    return this.view.session.finalizeDatabase(this.view.getTarget().database);
  }

  public where(where: Contextable<ITableContext, string>) {
    this.view.where(where);
    return "";
  }

  public when(cond: boolean, trueCase: string, falseCase: string = "") {
    return cond ? trueCase : falseCase;
  }

  public incremental() {
    return !!this.isIncremental;
  }

  public preOps(statement: Contextable<ITableContext, string | string[]>) {
    this.view.preOps(statement);
    return "";
  }

  public postOps(statement: Contextable<ITableContext, string | string[]>) {
    this.view.postOps(statement);
    return "";
  }

  public disabled() {
    this.view.disabled();
    return "";
  }

  public bigquery(bigquery: dataform.IBigQueryOptions) {
    this.view.bigquery(bigquery);
    return "";
  }

  public dependencies(res: Resolvable) {
    this.view.dependencies(res);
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
    this.view.tags(tags);
    return "";
  }
}
