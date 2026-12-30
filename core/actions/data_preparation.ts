import { dump as dumpYaml } from "js-yaml";

import { verifyObjectMatchesProto, VerifyProtoErrorBehaviour } from "df/common/protos";
import { ActionBuilder } from "df/core/actions";
import { Contextable, ITableContext, Resolvable } from "df/core/contextables";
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
  validateQueryString,
} from "df/core/utils";
import { dataform } from "df/protos/ts";

/**
 * @hidden
 */
export class DataPreparation extends ActionBuilder<dataform.DataPreparation> {
  public session: Session;

  // We delay contextification until the final compile step, so hold these here for now.
  public contextableQuery: Contextable<ITableContext, string>;

  private proto = dataform.DataPreparation.create();
  private resolvedYamlDefinition?: { [key: string]: any };

  constructor(
    session?: Session,
    config?: dataform.ActionConfig.DataPreparationConfig,
    configPath?: string,
  ) {
    super(session);
    this.session = session;

    this.normalizeLegacyConfigDependencies(config as Record<string, any>);
    this.normalizeLegacyConfigAliases(config as Record<string, any>);

    if (!config.name) {
      // Ensure we extract only the file name.
      // This handles both .yaml and .dp.yaml extensions
      const fileName = Path.filename(config.filename);
      const lowerFileName = fileName.toLowerCase();

      if (lowerFileName.endsWith(".dp.yaml") || lowerFileName.endsWith(".dp.sqlx")) {
        config.name = fileName.slice(0, -8);
      } else if (lowerFileName.endsWith(".yaml") || lowerFileName.endsWith(".sqlx")) {
        config.name = fileName.slice(0, -5);
      } else {
        throw new Error("Only YAML and SQLX files are supported");
      }
    } else if (
      config.name.toLowerCase().endsWith(".dp") &&
      config.filename.toLowerCase().endsWith(".dp.sqlx")
    ) {
      // SQLX actions have the name set in the config from the file name.
      // Remove the .dp suffix to avoid compilation failures.
      config.name = config.name.slice(0, -3);
    }

    const extension = Path.fileExtension(config.filename).toLowerCase();
    if (extension === "yaml") {
      this.configureYaml(session, config, configPath);
    } else if (extension === "sqlx" && !configPath) {
      this.configureSqlx(session, config);
    } else {
      throw new Error("Only YAML and SQLX files are supported");
    }

    setActionJobLabels(this.proto, config.jobLabels, this.session);
    const alias = this.configureAlias(config, this.proto.target, this.proto.fileName);
    if (alias) {
      this.proto.alias = alias;
    }
  }

  /**
   * @hidden
   */
  public config(config: any) {
    const normalizedConfig = { ...config };
    this.resolveLegacyAlias(normalizedConfig, "database", "project", this.proto.fileName);
    this.resolveLegacyAlias(normalizedConfig, "schema", "dataset", this.proto.fileName);
    if (normalizedConfig.project) {
      this.database(normalizedConfig.project);
    }
    if (normalizedConfig.dataset) {
      this.schema(normalizedConfig.dataset);
    }
    return this;
  }

  public query(query: Contextable<ITableContext, string>) {
    this.contextableQuery = query;
    return this;
  }

  /**
   * @hidden
   */
  public dependencies(value: Resolvable | Resolvable[]) {
    const newDependencies = Array.isArray(value) ? value : [value];
    newDependencies.forEach((resolvable) =>
      this.proto.dependencyTargets.push(checkAssertionsForDependency(this, resolvable)),
    );
    return this;
  }

  /**
   * @hidden
   */
  public getFileName() {
    return this.proto.fileName;
  }

  /**
   * @hidden
   */
  public getTarget() {
    // Return only the first target for now.
    return dataform.Target.create(this.proto.target);
  }

  public compile() {
    if (this.contextableQuery != null) {
      const context = new DataPreparationContext(this);
      this.proto.query = context.apply(this.contextableQuery).trim();
      validateQueryString(this.session, this.proto.query, this.proto.fileName);
    }

    return verifyObjectMatchesProto(
      dataform.DataPreparation,
      this.proto,
      VerifyProtoErrorBehaviour.SUGGEST_REPORTING_TO_DATAFORM_TEAM,
    );
  }

  public database(database: string) {
    this.setTargetDatabase(this.proto, database);
    this.syncPrimaryTargetOutputs();
    return this;
  }

  public schema(schema: string) {
    this.setTargetSchema(this.proto, schema);
    this.syncPrimaryTargetOutputs();
    return this;
  }

  private syncPrimaryTargetOutputs() {
    const finalizedPrimaryTarget = this.finalizeTarget(dataform.Target.create(this.proto.target));
    if (this.proto.targets?.length) {
      this.proto.targets[0] = finalizedPrimaryTarget;
    }
    if (this.proto.canonicalTargets?.length) {
      this.proto.canonicalTargets[0] = this.proto.canonicalTarget;
    }
    if (this.resolvedYamlDefinition?.nodes) {
      const primaryDestinationNode = (
        this.resolvedYamlDefinition.nodes as Array<{ [key: string]: any }>
      ).find((node) => node.destination?.table);
      if (primaryDestinationNode) {
        primaryDestinationNode.destination.table =
          this.targetToTableReference(finalizedPrimaryTarget);
        this.proto.dataPreparationYaml = dumpYaml(this.resolvedYamlDefinition);
      }
    }
  }

  private configureYamlWithoutTargets(
    dataPreparationAsJson: {
      [key: string]: any;
    },
    session?: Session,
    config?: dataform.ActionConfig.DataPreparationConfig,
  ) {
    const defaultTarget = dataform.Target.create({ name: config.name });
    const resolvedTarget = this.applySessionToTarget(
      defaultTarget,
      session.projectConfig,
      config.filename,
      {
        validateTarget: true,
      },
    );
    this.proto.target = resolvedTarget;
    this.proto.targets = [this.finalizeTarget(resolvedTarget)];
    this.proto.canonicalTarget = this.applySessionToTarget(
      defaultTarget,
      session.canonicalProjectConfig,
    );
    this.proto.canonicalTargets = [this.proto.canonicalTarget];
    this.resolvedYamlDefinition = this.applySessionToDataPreparationContents(dataPreparationAsJson);
    this.proto.dataPreparationYaml = dumpYaml(this.resolvedYamlDefinition);
  }

  private configureYamlWithTargets(
    targets: dataform.Target[],
    dataPreparationAsJson: {
      [key: string]: any;
    },
    session?: Session,
    config?: dataform.ActionConfig.DataPreparationConfig,
  ) {
    const resolvedTargets = targets.map((target) =>
      this.applySessionToTarget(target, session.projectConfig, config.filename, {
        validateTarget: true,
      }),
    );
    // Finalize list of targets.
    this.proto.targets = resolvedTargets.map((target) => this.finalizeTarget(target));
    this.proto.canonicalTargets = targets.map((target) =>
      this.applySessionToTarget(target, session.canonicalProjectConfig),
    );
    // Resolve all table references with compilation overrides and encode resolved proto instance
    this.resolvedYamlDefinition = this.applySessionToDataPreparationContents(dataPreparationAsJson);
    this.proto.dataPreparationYaml = dumpYaml(this.resolvedYamlDefinition);

    // Set the unique target key as the first target defined.
    // TODO: Remove once multiple targets are supported.
    this.proto.target = resolvedTargets[0];
    this.proto.canonicalTarget = this.proto.canonicalTargets[0];
  }

  private applySessionToDataPreparationContents(definition: { [key: string]: any }): {
    [key: string]: any;
  } {
    // Handle empty definitions
    if (!definition) {
      return definition;
    }

    // Resolve error table, if set
    // @ts-ignore
    const errorTable = definition.configuration?.errorTable;
    if (errorTable) {
      definition.configuration.errorTable = this.applySessionToTableReference(
        errorTable as { [key: string]: string },
      );
    }

    // Loop through all nodes and resolve the compilation overrides for
    // all source and destination tables.
    if (definition.nodes) {
      (definition.nodes as Array<{ [key: string]: any }>).forEach((node, index) => {
        // Resolve source tables, if set.
        const sourceTable = node.source?.table;
        if (sourceTable) {
          definition.nodes[index].source.table = this.applySessionToTableReference(
            sourceTable as { [key: string]: string },
          );
        }

        // Resolve destination tables, if set.
        const destinationTable = node.destination?.table;
        if (destinationTable) {
          definition.nodes[index].destination.table = this.applySessionToTableReference(
            destinationTable as { [key: string]: string },
          );
        }
      });
    }

    return definition;
  }

  private applySessionToTableReference(tableReference: { [key: string]: string }): object {
    const target: dataform.ITarget = {
      database: tableReference.project,
      schema: tableReference.dataset,
      name: tableReference.table,
    };
    const resolvedTarget = this.applySessionToTarget(
      dataform.Target.create(target),
      this.session.projectConfig,
    );
    return this.targetToTableReference(this.finalizeTarget(resolvedTarget));
  }

  private targetToTableReference(finalizedTarget: dataform.ITarget): { [key: string]: string } {
    // Convert finalized target into a Data Preparation Table Reference
    let resolvedTableReference: { [key: string]: string } = {
      table: finalizedTarget.name,
    };

    // Ensure project and dataset field are added in order
    if (finalizedTarget.schema) {
      resolvedTableReference = {
        dataset: finalizedTarget.schema,
        ...resolvedTableReference,
      };
    }
    if (finalizedTarget.database) {
      resolvedTableReference = {
        project: finalizedTarget.database,
        ...resolvedTableReference,
      };
    }
    return resolvedTableReference;
  }

  private getTargets(definition: { [key: string]: any }): dataform.Target[] {
    const targets: dataform.Target[] = [];

    if (definition && definition.nodes) {
      (definition.nodes as Array<{ [key: string]: any }>).forEach((node) => {
        const table = node.destination?.table;
        if (table) {
          const compiledGraphTarget: dataform.ITarget = {
            database: table.project,
            schema: table.dataset,
            name: table.table,
          };
          targets.push(dataform.Target.create(compiledGraphTarget));
        }
      });
    }

    return targets;
  }
  private configureYaml(
    session?: Session,
    config?: dataform.ActionConfig.DataPreparationConfig,
    configPath?: string,
  ) {
    config.filename = resolveActionsConfigFilename(config.filename, configPath);
    const dataPreparationAsJson = requireActionsConfigFile(config.filename, session, "yaml").asJson;

    // Find targets
    const targets = this.getTargets(
      dataPreparationAsJson as {
        [key: string]: any;
      },
    );

    // if there are targets in the data preparation, resolve and set targets.
    // Otherwise, treat this as an empty data preparation.
    if (targets.length > 0) {
      this.configureYamlWithTargets(targets, dataPreparationAsJson, session, config);
    } else {
      // Handle the case where the data preparation is empty
      this.configureYamlWithoutTargets(dataPreparationAsJson, session, config);
    }

    this.proto.tags = config.tags;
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
    this.proto.fileName = config.filename;
    if (config.disabled) {
      this.proto.disabled = config.disabled;
    }
  }

  private configureSqlx(session?: Session, config?: dataform.ActionConfig.DataPreparationConfig) {
    const targets: dataform.Target[] = [];

    // Add destination as target
    targets.push(actionConfigToCompiledGraphTarget(config));
    // Add Error Table if specified as a secondary target
    if (config.errorTable != null) {
      const errorTableConfig = dataform.ActionConfig.DataPreparationConfig.ErrorTableConfig.create(
        config.errorTable,
      );
      const errorTableTarget = actionConfigToCompiledGraphTarget(errorTableConfig);

      this.proto.errorTableRetentionDays = errorTableConfig.retentionDays;
      targets.push(errorTableTarget);
    }

    // Add Load configuration
    this.proto.load = this.mapLoadMode(
      config.loadMode?.mode,
      config.loadMode?.incrementalColumn,
      config.loadMode?.uniqueKey,
    );

    // Resolve targets
    const resolvedTargets = targets.map((target) =>
      this.applySessionToTarget(target, session.projectConfig, config.filename, {
        validateTarget: true,
      }),
    );
    this.proto.targets = resolvedTargets.map((target) => this.finalizeTarget(target));

    // Add target and error table to proto
    this.proto.target = resolvedTargets[0];
    if (this.proto.targets.length > 1) {
      this.proto.errorTable = this.proto.targets[1];
    }

    // resolve canonical targets
    this.proto.canonicalTargets = targets.map((target) =>
      this.applySessionToTarget(target, session.canonicalProjectConfig),
    );
    this.proto.canonicalTarget = this.proto.canonicalTargets[0];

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

    this.proto.tags = config.tags;
    this.proto.fileName = config.filename;
    if (config.disabled) {
      this.proto.disabled = config.disabled;
    }
  }

  // The type of onSchemaChange depends on the source file:
  // - for sqlx it will have type "string"
  // - for action.yaml it will be converted to enum which is represented
  // in TypeScript as a "number".
  private mapLoadMode(
    loadMode?: string | number,
    incrementalColumn?: string,
    uniqueKey?: string[],
  ): dataform.LoadConfiguration {
    if (!loadMode) {
      return dataform.LoadConfiguration.create({ replace: {} });
    }

    const normalizedLoadMode = typeof loadMode === "string" ? loadMode.toUpperCase() : loadMode;
    switch (normalizedLoadMode) {
      case "REPLACE_TABLE":
      case dataform.ActionConfig.LoadMode.REPLACE_TABLE:
        return dataform.LoadConfiguration.create({ replace: {} });
      case "APPEND":
      case dataform.ActionConfig.LoadMode.APPEND:
        return dataform.LoadConfiguration.create({ append: {} });
      case "MAXIMUM":
      case dataform.ActionConfig.LoadMode.MAXIMUM:
        return dataform.LoadConfiguration.create({
          maximum: { columnName: this.validateLoadModeColumnName(incrementalColumn) },
        });
      case "UNIQUE":
      case dataform.ActionConfig.LoadMode.UNIQUE:
        return dataform.LoadConfiguration.create({
          unique: { columnName: this.validateLoadModeColumnName(incrementalColumn) },
        });
      case "MERGE":
      case dataform.ActionConfig.LoadMode.MERGE:
        return dataform.LoadConfiguration.create({
          merge: { uniqueKey: this.validateUniqueKey(uniqueKey) },
        });
      default:
        throw new Error(`LoadMode value "${loadMode}" is not supported`);
    }
  }

  private validateLoadModeColumnName(columnName?: string): string {
    if (!columnName || columnName === "") {
      throw new Error(`columnName is required for MAXIMUM and UNIQUE load modes.`);
    }
    return columnName;
  }

  private validateUniqueKey(uniqueKey?: string[]): string[] {
    if (!uniqueKey || uniqueKey.length < 1) {
      throw new Error(`uniqueKey is required for MERGE load mode.`);
    }
    return uniqueKey;
  }
}

export class DataPreparationContext implements ITableContext {
  public EXPECT: string = " /* @@VALIDATION */ WHERE ";

  constructor(
    private dataPreparation: DataPreparation,
    private isIncremental = false,
  ) {}

  public config(config: dataform.ActionConfig.DataPreparationConfig) {
    this.dataPreparation.config(config);
    return "";
  }

  public self(): string {
    return this.resolve(this.dataPreparation.getTarget());
  }

  public name(): string {
    return this.dataPreparation.session.finalizeName(this.dataPreparation.getTarget().name);
  }

  public ref(ref: Resolvable | string[], ...rest: string[]): string {
    ref = toResolvable(ref, rest);
    if (
      !resolvableAsTarget(ref, this.dataPreparation.session.projectConfig?.defaultLakehouseConfig)
    ) {
      this.dataPreparation.session.compileError(new Error(`Action name is not specified`));
      return "";
    }
    this.dataPreparation.dependencies(ref);
    return this.resolve(ref);
  }

  public resolve(ref: Resolvable | string[], ...rest: string[]) {
    return this.dataPreparation.session.resolve(ref, ...rest);
  }

  public schema(): string {
    return this.dataPreparation.session.finalizeSchema(this.dataPreparation.getTarget().schema);
  }

  public database(): string {
    if (!this.dataPreparation.getTarget().database) {
      this.dataPreparation.session.compileError(
        new Error(`Warehouse does not support multiple databases`),
      );
      return "";
    }

    return this.dataPreparation.session.finalizeDatabase(this.dataPreparation.getTarget().database);
  }

  // TODO: Add support for incremental conditions in compilation output
  public when(cond: boolean, trueCase: string, falseCase: string = "") {
    return cond ? trueCase : falseCase;
  }

  // TODO: Add support for incremental conditions in compilation output
  public incremental() {
    return !!this.isIncremental;
  }

  public dependencies(res: Resolvable) {
    this.dataPreparation.dependencies(res);
    return "";
  }

  public apply<T>(value: Contextable<ITableContext, T>): T {
    if (typeof value === "function") {
      return (value as any)(this);
    } else {
      return value;
    }
  }
}
