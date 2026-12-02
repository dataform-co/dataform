import { verifyObjectMatchesProto, VerifyProtoErrorBehaviour } from "df/common/protos";
import { ActionBuilder } from "df/core/actions";
import {
  validateLakehouseColumns,
  validateLakehouseConfig,
  validateLakehouseTarget,
} from "df/core/actions/lakehouse";
import { ColumnDescriptors } from "df/core/column_descriptors";
import { Contextable, IActionContext, JitContextable, Resolvable } from "df/core/contextables";
import * as Path from "df/core/path";
import { Session } from "df/core/session";
import {
  actionConfigToCompiledGraphTarget,
  checkAssertionsForDependency,
  configTargetToCompiledGraphTarget,
  requireActionsConfigFile,
  resolvableAsTarget,
  resolveActionsConfigFilename,
  setActionJobLabels,
  toResolvable,
} from "df/core/utils";
import { dataform } from "df/protos/ts";

/**
 * @hidden
 * @deprecated
 * This maintains backwards compatability with older versions.
 * Consider breaking backwards compatability of these in v4.
 */
interface ILegacyOperationConfig extends dataform.ActionConfig.OperationConfig {
  dependencies: Resolvable[];
  database: string;
  schema: string;
  fileName: string;
  type: string;
}

export type JitOperationResult = string | string[] | dataform.IJitOperationResult;

/**
 * Operations define custom SQL operations that don't fit into the Dataform model of publishing a
 * table or writing an assertion. When [lineage emission](../lineage.md) is enabled, executing an
 * operation action emits OpenLineage `RunEvent`s (`actionType: "OPERATIONS"`) to Knowledge Catalog
 * Lineage (`inputs` and `outputs` are populated on `COMPLETE` when `hasOutput` is `true`).
 *
 * You can create operations in the following ways. Available config options are defined in
 * [OperationConfig](configs.md#dataform-ActionConfig-OperationConfig), and are shared across all the
 * following ways of creating operations.
 *
 * **Using a SQLX file:**
 *
 * ```sql
 * -- definitions/name.sqlx
 * config {
 *   type: "operations"
 * }
 * DELETE FROM dataset.table WHERE country = 'GB'
 * ```
 *
 * **Using action configs files:**
 *
 * ```yaml
 * # definitions/actions.yaml
 * actions:
 * - operation:
 *   filename: name.sql
 * ```
 *
 * ```sql
 * -- definitions/name.sql
 * DELETE FROM dataset.table WHERE country = 'GB'
 * ```
 *
 * **Using the Javascript API:**
 *
 * ```js
 * // definitions/file.js
 * operate("name", { tags: ["cleanup"] }).queries("DELETE FROM dataset.table WHERE country = 'GB'")
 * ```
 *
 * Note: When using the Javascript API, methods in this class can be accessed by the returned value.
 * This is where `queries` comes from. Config options are passed as the second argument to
 * `operate()`; the chained `.config()` method was removed in Dataform core 3.0.
 */
export class Operation extends ActionBuilder<dataform.Operation> {
  /** @hidden Hold a reference to the Session instance. */
  public session: Session;

  /**
   * @hidden If true, adds the inline assertions of dependencies as direct dependencies for this
   * action.
   */
  public dependOnDependencyAssertions: boolean = false;

  /**
   * @hidden Stores the generated proto for the compiled graph.
   */
  private proto = dataform.Operation.create();

  /** @hidden We delay contextification until the final compile step, so hold these here for now. */
  private contextableQueries: Contextable<IActionContext, string | string[]>;
  private contextableJitCode: JitContextable<IActionContext, JitOperationResult> | undefined;

  /** @hidden */
  constructor(session?: Session, unverifiedConfig?: any, configPath?: string) {
    super(session);
    this.session = session;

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
      this.queries(requireActionsConfigFile(config.filename, session, "sql").query);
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
    if (config.hasOutput) {
      this.hasOutput(config.hasOutput);
    }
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
    if (config.project) {
      this.database(config.project);
    }
    if (config.dataset && !config.lakehouse) {
      this.schema(config.dataset);
    }
    if (config.filename) {
      this.proto.fileName = config.filename;
    }
    if (config.reservation) {
      if (!this.proto.actionDescriptor) {
        this.proto.actionDescriptor = {};
      }
      this.proto.actionDescriptor.reservation = config.reservation;
    }
    setActionJobLabels(this.proto, config.jobLabels, this.session);
    return this;
  }

  /**
   * Sets the query/queries to generate the operation from.
   *
   * <!-- This is called queries for legacy reasons; now this could be better replaced as a single
   * `query(` method -->
   */
  public queries(queries: Contextable<IActionContext, string | string[]>): this {
    this.contextableQueries = queries;
    return this;
  }

  public jitCode(jitCode: JitContextable<IActionContext, JitOperationResult>) {
    if (!this.proto.actionDescriptor) {
      this.proto.actionDescriptor = {};
    }
    this.proto.actionDescriptor.compilationMode =
      dataform.ActionCompilationMode.ACTION_COMPILATION_MODE_JIT;
    this.contextableJitCode = jitCode;
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [OperationConfig.dependencies](configs.md#dataform-ActionConfig-OperationConfig).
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
   * [OperationConfig.hermetic](configs.md#dataform-ActionConfig-OperationConfig).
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
   * [OperationConfig.disabled](configs.md#dataform-ActionConfig-OperationConfig).
   *
   * If called with `true`, this action is not executed. The action can still be depended upon.
   * Useful for temporarily turning off broken actions.
   */
  public disabled(disabled = true): this {
    this.proto.disabled = disabled;
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [OperationConfig.tags](configs.md#dataform-ActionConfig-OperationConfig).
   *
   * Sets a list of user-defined tags applied to this action.
   */
  public tags(value: string | string[]): this {
    const newTags = typeof value === "string" ? [value] : value;
    newTags.forEach((t) => {
      if (this.proto.tags.indexOf(t) < 0) {
        this.proto.tags.push(t);
      }
    });
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [OperationConfig.hasOutput](configs.md#dataform-ActionConfig-OperationConfig).
   *
   * Declares that this action creates a dataset which should be referenceable as a dependency
   * target, for example by using the `ref` function.
   */
  public hasOutput(hasOutput: boolean): this {
    this.proto.hasOutput = hasOutput;
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [OperationConfig.description](configs.md#dataform-ActionConfig-OperationConfig).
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
   * [OperationConfig.columns](configs.md#dataform-ActionConfig-OperationConfig).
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
   * [OperationConfig.project](configs.md#dataform-ActionConfig-OperationConfig).
   *
   * Sets the database (Google Cloud project ID) in which to create the corresponding view for this
   * operation.
   */
  public database(database: string): this {
    this.proto.target = this.applySessionToTarget(
      dataform.Target.create({ ...this.proto.target, database }),
      this.session.projectConfig,
      this.proto.fileName,
      { validateTarget: true, validateFields: ["database"] },
    );
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [OperationConfig.dataset](configs.md#dataform-ActionConfig-OperationConfig).
   *
   * Sets the schema (BigQuery dataset) in which to create the output of this action.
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
    return this;
  }

  /**
   * @deprecated Deprecated in favor of
   * [OperationConfig.dependOnDependencyAssertions](configs.md#dataform-ActionConfig-OperationConfig).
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
  public getHasOutput(): boolean {
    return this.proto.hasOutput;
  }

  /** @hidden */
  public compile() {
    if (this.isLakehouseTarget && !this.proto.hasOutput) {
      this.session.compileError(
        new Error(
          "Actions of type 'operations' may only specify 'lakehouse' if they specify 'hasOutput: true'.",
        ),
        this.proto.fileName,
        this.proto.target,
      );
    }
    if (this.proto.actionDescriptor?.columns?.length > 0 && !this.proto.hasOutput) {
      this.session.compileError(
        new Error(
          "Actions of type 'operations' may only describe columns if they specify 'hasOutput: true'.",
        ),
        this.proto.fileName,
      );
    }
    if (this.isLakehouseTarget) {
      validateLakehouseTarget(this.session, this.proto.fileName, this.proto.target);
      validateLakehouseColumns(
        this.session,
        this.proto.actionDescriptor,
        this.proto.fileName,
        this.proto.target,
      );
    }

    if (this.contextableJitCode) {
      this.compileJit();
    } else {
      const context = new OperationContext(this);
      const appliedQueries = context.apply(this.contextableQueries);
      this.proto.queries = typeof appliedQueries === "string" ? [appliedQueries] : appliedQueries;
    }

    return verifyObjectMatchesProto(
      dataform.Operation,
      this.proto,
      VerifyProtoErrorBehaviour.SUGGEST_REPORTING_TO_DATAFORM_TEAM,
    );
  }

  private compileJit() {
    if (!!this.contextableQueries) {
      const err = new Error(
        `Cannot mix AoT and JiT compilation in action: ${this.contextableQueries}`,
      );
      this.session.compileError(err, this.getFileName());
      throw err;
    }
    if (!this.proto.actionDescriptor) {
      this.proto.actionDescriptor = {};
    }
    this.proto.jitCode = this.contextableJitCode.toString();
  }

  /**
   * @hidden Verify config checks that the constructor provided config matches the expected proto
   * structure, or the previously accepted legacy structure. If the legacy structure is used, it is
   * converted to the new structure.
   */
  private verifyConfig(
    unverifiedConfig: ILegacyOperationConfig,
  ): dataform.ActionConfig.OperationConfig {
    // The "type" field only exists on legacy operation configs.
    if (unverifiedConfig.type) {
      delete unverifiedConfig.type;
    }
    // Legacy field names are converted to the new format whether or not "type" is set, as it is
    // optional in the JS API. These are no-ops for configs already in the new format.
    this.normalizeLegacyConfigDependencies(unverifiedConfig);
    this.normalizeLegacyConfigAliases(unverifiedConfig);
    if (unverifiedConfig.columns) {
      unverifiedConfig.columns = ColumnDescriptors.normalizeConfigColumns(unverifiedConfig.columns);
    }
    return verifyObjectMatchesProto(
      dataform.ActionConfig.OperationConfig,
      unverifiedConfig,
      VerifyProtoErrorBehaviour.SHOW_DOCS_LINK,
    );
  }
}

/**
 * @hidden
 */
export class OperationContext implements IActionContext {
  private operation?: Operation;

  constructor(operation: Operation) {
    this.operation = operation;
  }

  public self(): string {
    return this.resolve(this.operation.getTarget());
  }

  public name(): string {
    return this.operation.session.finalizeName(this.operation.getTarget().name);
  }

  public ref(ref: Resolvable | string[], ...rest: string[]) {
    ref = toResolvable(ref, rest);
    if (!resolvableAsTarget(ref, this.operation.session.projectConfig?.defaultLakehouseConfig)) {
      this.operation.session.compileError(new Error(`Action name is not specified`));
      return "";
    }
    this.operation.dependencies(ref);
    return this.resolve(ref);
  }

  public resolve(ref: Resolvable | string[], ...rest: string[]) {
    return this.operation.session.resolve(ref, ...rest);
  }

  public schema(): string {
    const schema = this.operation.getTarget().schema;
    if (!schema) {
      if (!this.operation.getHasOutput()) {
        this.operation.session.compileError(
          new Error(
            "Action targets must have a dataset to call schema(). Set defaultDataset in workflow_settings.yaml or dataset in the action config.",
          ),
          this.operation.getFileName(),
          this.operation.getTarget(),
        );
      }
      return "";
    }
    return this.operation.session.finalizeSchema(schema, {
      isLakehouse: this.operation.isLakehouse(),
    });
  }

  public database(): string {
    if (!this.operation.getTarget().database) {
      this.operation.session.compileError(
        new Error(`Warehouse does not support multiple databases`),
      );
      return "";
    }

    return this.operation.session.finalizeDatabase(this.operation.getTarget().database);
  }

  public dependencies(name: Resolvable | Resolvable[]) {
    this.operation.dependencies(name);
    return "";
  }

  public tags(name: string | string[]) {
    this.operation.tags(name);
    return "";
  }

  public hasOutput(hasOutput: boolean) {
    this.operation.hasOutput(hasOutput);
    return "";
  }

  public when(cond: boolean, trueCase: string, falseCase: string = "") {
    return cond ? trueCase : falseCase;
  }

  public apply<T>(value: Contextable<IActionContext, T>): T {
    if (typeof value === "function") {
      return (value as any)(this);
    } else {
      return value;
    }
  }
}
