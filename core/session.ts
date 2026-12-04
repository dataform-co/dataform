import { default as TarjanGraphConstructor, Graph as TarjanGraph } from "tarjan-graph";

import {
  encode64,
  unknownToValue,
  verifyObjectMatchesProto,
  VerifyProtoErrorBehaviour,
} from "df/common/protos";
import { Action, ActionProto, ILegacyTableConfig } from "df/core/actions";
import { AContextable, Assertion, AssertionContext } from "df/core/actions/assertion";
import { DataPreparation, DataPreparationContext } from "df/core/actions/data_preparation";
import { Declaration } from "df/core/actions/declaration";
import { IncrementalTable } from "df/core/actions/incremental_table";
import {
  projectUsesLakehouse,
  validateLakehouseDeclarations,
  validateLakehouseDefaultAssertionDataset,
  validateLakehouseDefaultDataset,
} from "df/core/actions/lakehouse";
import { Notebook } from "df/core/actions/notebook";
import { Operation, OperationContext } from "df/core/actions/operation";
import { PropertyGraph } from "df/core/actions/property_graph";
import { Table, TableContext } from "df/core/actions/table";
import { Test } from "df/core/actions/test";
import { View } from "df/core/actions/view";
import { CompilationSql } from "df/core/compilation_sql";
import { validateSqlxActionBlocks } from "df/core/compilers";
import { Contextable, IActionContext, ITableContext, Resolvable } from "df/core/contextables";
import { requireProjectMarkdownFile } from "df/core/project_files";
import { targetAsReadableString, targetStringifier } from "df/core/targets";
import * as utils from "df/core/utils";
import { ResolvableMap, toResolvable } from "df/core/utils";
import { version as dataformCoreVersion } from "df/core/version";
import { dataform, google } from "df/protos/ts";

const DEFAULT_CONFIG = {
  defaultSchema: "dataform",
  assertionSchema: "dataform_assertions",
};

/** @internal Exported only for `core/main.ts` and repository documentation tooling. */
export const SESSION_GLOBAL_METHODS = [
  "publish",
  "operate",
  "assert",
  "declare",
  "test",
  "notebook",
  "getContents",
  "jitData",
] as const;

/**
 * Contains methods that are published globally, so can be invoked anywhere in the `/definitions`
 * folder of a Dataform project.
 */
export class Session {
  public rootDir: string;

  /**
   * Read-only access to the resolved project configuration, including custom variables (`dataform.projectConfig.vars`).
   *
   * Example:
   *
   * ```js
   * dataform.projectConfig.vars.myVariableName === "myVariableValue"
   * ```
   */
  public projectConfig: dataform.ProjectConfig;
  // The canonical project config contains the project config before schema and database overrides.
  public canonicalProjectConfig: dataform.ProjectConfig;

  public actions: Action[];
  public indexedActions: ResolvableMap<Action>;

  // Tests need to be resolved after config is applied, which is why we keep them separate from other actions.
  public tests: Action[];

  // This map holds information about what assertions are dependent
  // upon a certain action in our actions list. We use this later to resolve dependencies.
  public actionAssertionMap = new ResolvableMap<Action>();

  public graphErrors: dataform.IGraphErrors;

  // jit_context.data, avilable at jit stage.
  public jitContextData: google.protobuf.Struct | undefined;

  // The file of the action currently being compiled by compileGraphChunk.
  // Populated only while an action's callback is running so that errors raised
  // from user code (e.g. failed refs) can be attributed without relying on
  // getCallerFile().
  private currentActionFile: string | undefined;

  constructor(
    rootDir?: string,
    projectConfig?: dataform.ProjectConfig,
    originalProjectConfig?: dataform.ProjectConfig,
  ) {
    this.init(rootDir, projectConfig, originalProjectConfig);
  }

  public init(
    rootDir: string,
    projectConfig?: dataform.ProjectConfig,
    originalProjectConfig?: dataform.ProjectConfig,
  ) {
    this.rootDir = rootDir;
    this.projectConfig = dataform.ProjectConfig.create(projectConfig || DEFAULT_CONFIG);
    this.canonicalProjectConfig = getCanonicalProjectConfig(
      dataform.ProjectConfig.create(originalProjectConfig || projectConfig || DEFAULT_CONFIG),
    );
    this.actions = [];
    this.tests = [];
    this.graphErrors = { compilationErrors: [] };
    this.jitContextData = new google.protobuf.Struct();
  }

  public compilationSql(): CompilationSql {
    return new CompilationSql(this.projectConfig, dataformCoreVersion);
  }

  /**
   * Reads a `.md` file inside the project directory (resolved relative to the caller file) and returns its contents as a string for `description` fields.
   */
  public getContents(relativeMdPath: string): string {
    return requireProjectMarkdownFile(
      utils.getCallerFile(this.rootDir),
      relativeMdPath,
      this.rootDir,
    );
  }

  public sqlxAction(actionOptions: {
    // sqlxConfig has type any here because any object can be passed in from the compiler - the
    // structure of it is verified at later steps.
    sqlxConfig: any;
    sqlStatementCount: number;
    sqlContextable: (
      ctx:
        | TableContext
        | AssertionContext
        | OperationContext
        | DataPreparationContext
        | IActionContext,
    ) => string[];
    incrementalWhereContextable: (ctx: ITableContext) => string;
    preOperationsContextable: (ctx: ITableContext) => string[];
    postOperationsContextable: (ctx: ITableContext) => string[];
    inputContextables: [
      {
        refName: string[];
        contextable: (ctx: IActionContext) => string;
      },
    ];
  }) {
    const { sqlxConfig } = actionOptions;
    if (!sqlxConfig.filename && !sqlxConfig.fileName) {
      sqlxConfig.filename = utils.getCallerFile(this.rootDir);
    }
    const actionType = this.processSqlxConfig(actionOptions);

    validateSqlxActionBlocks(
      actionType,
      {
        sqlStatementCount: actionOptions.sqlStatementCount,
        hasIncrementalWhere: Boolean(actionOptions.incrementalWhereContextable),
        hasInputs: actionOptions.inputContextables.length > 0,
        hasPreOperations: Boolean(actionOptions.preOperationsContextable),
        hasPostOperations: Boolean(actionOptions.postOperationsContextable),
        isJit: false,
      },
      (msg) => this.compileError(msg),
    );

    switch (actionType) {
      case "view":
        const view = new View(this, sqlxConfig).query(
          (ctx) => actionOptions.sqlContextable(ctx)[0],
        );
        if (actionOptions.incrementalWhereContextable) {
          view.where(actionOptions.incrementalWhereContextable);
        }
        if (actionOptions.preOperationsContextable) {
          view.preOps(actionOptions.preOperationsContextable);
        }
        if (actionOptions.postOperationsContextable) {
          view.postOps(actionOptions.postOperationsContextable);
        }
        this.actions.push(view);
        break;
      case "incremental":
        const incrementalTable = new IncrementalTable(this, sqlxConfig).query(
          (ctx) => actionOptions.sqlContextable(ctx)[0],
        );
        if (actionOptions.incrementalWhereContextable) {
          incrementalTable.where(actionOptions.incrementalWhereContextable);
        }
        if (actionOptions.preOperationsContextable) {
          incrementalTable.preOps(actionOptions.preOperationsContextable);
        }
        if (actionOptions.postOperationsContextable) {
          incrementalTable.postOps(actionOptions.postOperationsContextable);
        }
        this.actions.push(incrementalTable);
        break;
      case "table":
        const table = new Table(this, sqlxConfig).query(
          (ctx) => actionOptions.sqlContextable(ctx)[0],
        );
        if (actionOptions.incrementalWhereContextable) {
          table.where(actionOptions.incrementalWhereContextable);
        }
        if (actionOptions.preOperationsContextable) {
          table.preOps(actionOptions.preOperationsContextable);
        }
        if (actionOptions.postOperationsContextable) {
          table.postOps(actionOptions.postOperationsContextable);
        }
        this.actions.push(table);
        break;
      case "assertion":
        this.actions.push(
          new Assertion(this, sqlxConfig).query((ctx) => actionOptions.sqlContextable(ctx)[0]),
        );
        break;
      case "dataPreparation":
        const dataPreparation = new DataPreparation(this, sqlxConfig).query(
          (ctx) => actionOptions.sqlContextable(ctx)[0],
        );
        this.actions.push(dataPreparation);
        break;
      case "operations":
        this.actions.push(new Operation(this, sqlxConfig).queries(actionOptions.sqlContextable));
        break;
      case "declaration":
        const declaration = new Declaration(this, sqlxConfig, sqlxConfig.filename);
        this.actions.push(declaration);
        break;
      case "test":
        const testCase = this.test(sqlxConfig.name)
          .config(sqlxConfig)
          .expect((ctx) => actionOptions.sqlContextable(ctx)[0]);
        actionOptions.inputContextables.forEach(({ refName, contextable }) => {
          testCase.input(refName, contextable);
        });
        break;
      default:
        throw new Error(`Unrecognized action type: ${sqlxConfig.type}`);
    }
  }

  public sqlxJitAction(actionOptions: {
    sqlxConfig: any;
    jitCode: string;
    jitCodeByType?: { operations: string; assertion: string; dataset: string };
    sqlStatementCount?: number;
    hasIncrementalWhere?: boolean;
    hasInputs?: boolean;
    hasPreOperations?: boolean;
    hasPostOperations?: boolean;
  }) {
    const { sqlxConfig } = actionOptions;
    if (!sqlxConfig.filename && !sqlxConfig.fileName) {
      sqlxConfig.filename = utils.getCallerFile(this.rootDir);
    }
    const actionType = this.processSqlxConfig(actionOptions);

    validateSqlxActionBlocks(
      actionType,
      {
        sqlStatementCount: actionOptions.sqlStatementCount ?? 1,
        hasIncrementalWhere: Boolean(actionOptions.hasIncrementalWhere),
        hasInputs: Boolean(actionOptions.hasInputs),
        hasPreOperations: Boolean(actionOptions.hasPreOperations),
        hasPostOperations: Boolean(actionOptions.hasPostOperations),
        isJit: true,
      },
      (msg) => this.compileError(msg),
    );

    const jitConfig = { ...sqlxConfig };
    delete jitConfig.compilation_mode;

    const resolvedJitCode = actionOptions.jitCodeByType
      ? actionType === "operations"
        ? actionOptions.jitCodeByType.operations
        : actionType === "assertion"
          ? actionOptions.jitCodeByType.assertion
          : actionOptions.jitCodeByType.dataset
      : actionOptions.jitCode;

    switch (actionType) {
      case "view":
        const view = new View(this, jitConfig).jitCode(resolvedJitCode);
        this.actions.push(view);
        break;
      case "incremental":
        const incrementalTable = new IncrementalTable(this, jitConfig).jitCode(resolvedJitCode);
        this.actions.push(incrementalTable);
        break;
      case "table":
        const table = new Table(this, jitConfig).jitCode(resolvedJitCode);
        this.actions.push(table);
        break;
      case "operations":
        this.actions.push(new Operation(this, jitConfig).jitCode(resolvedJitCode));
        break;
      case "assertion":
        this.actions.push(new Assertion(this, jitConfig).jitCode(resolvedJitCode));
        break;
      default:
        throw new Error(`Unsupported by JiT compilation mode action type: ${actionType}`);
    }
  }

  public resolve(ref: Resolvable | string[], ...rest: string[]): string {
    ref = toResolvable(ref, rest);
    const allResolved = this.indexedActions.find(
      utils.resolvableAsTarget(ref, this.projectConfig?.defaultLakehouseConfig),
    );
    if (allResolved.length > 1) {
      this.compileError(new Error(utils.ambiguousActionNameMsg(ref, allResolved)));
      return "";
    }
    const resolved = allResolved.length > 0 ? allResolved[0] : undefined;

    if (resolved && resolved instanceof Operation && !resolved.getHasOutput()) {
      this.compileError(
        new Error("Actions cannot resolve operations which do not produce output."),
      );
      return "";
    }

    const target = this.resolveTarget(ref);
    if (!target) {
      this.compileError(new Error(`Could not resolve ${JSON.stringify(ref)}`));
      return "";
    }
    return this.compilationSql().resolveTarget(target);
  }

  public resolveTarget(
    ref: Resolvable | string[],
    ...rest: string[]
  ): dataform.ITarget | undefined {
    ref = toResolvable(ref, rest);
    const allResolved = this.indexedActions.find(
      utils.resolvableAsTarget(ref, this.projectConfig?.defaultLakehouseConfig),
    );
    if (allResolved.length !== 1) {
      return undefined;
    }
    const resolved = allResolved[0];
    if (resolved instanceof Operation && !resolved.getHasOutput()) {
      return undefined;
    }
    if (resolved instanceof Declaration) {
      return resolved.getTarget();
    }
    return this.finalizeTarget(resolved.getTarget(), { isLakehouse: resolved.isLakehouse() });
  }

  /**
   * Creates an `operations` action. Returns an `Operation` builder (`.queries(ctx => ...)`).
   *
   * Available only in the `/definitions` directory.
   *
   * @see [operation](operation.md) for examples on how to use.
   */
  public operate(
    name: string,
    queriesOrConfig?:
      Contextable<IActionContext, string | string[]> | dataform.ActionConfig.OperationConfig,
  ): Operation {
    const filename = utils.getCallerFile(this.rootDir);
    let operation: Operation;
    if (!!queriesOrConfig && typeof queriesOrConfig === "object") {
      operation = new Operation(this, {
        name,
        ...(!(queriesOrConfig as any).fileName ? { filename } : {}),
        ...queriesOrConfig,
      });
    } else {
      operation = new Operation(this, { name, filename });
      if (queriesOrConfig) {
        operation.queries(queriesOrConfig as AContextable<string>);
      }
    }
    this.actions.push(operation);
    return operation;
  }

  /**
   * Creates a `table`, `view` (default if `type` is omitted), or `incremental` action. Returns a `Table`, `View`, or `IncrementalTable` builder (`.query(ctx => ...)`).
   *
   * Available only in the `/definitions` directory.
   *
   * @see [Table](table.md) for examples on how to make tables.
   * @see [View](view.md) for examples on how to make views.
   * @see [IncrementalTable](incrementaltable.md) for examples on how to make incremental tables.
   */
  public publish(
    name: string,
    queryOrConfig?:
      | Contextable<ITableContext, string>
      | dataform.ActionConfig.TableConfig
      | dataform.ActionConfig.ViewConfig
      | dataform.ActionConfig.IncrementalTableConfig
      | ILegacyTableConfig
      // `any` is used here to facilitate the type merging of legacy table configs, which are very
      // different to the new structures.
      | any,
  ): Table | IncrementalTable | View {
    // In v4, consider replacing publish with separate methods for each action type.
    const filename = utils.getCallerFile(this.rootDir);
    let newTable: Table | IncrementalTable | View = new View(this, {
      type: "view",
      name,
      filename,
    });
    if (!!queryOrConfig) {
      if (typeof queryOrConfig === "object") {
        const defaultFilename = !queryOrConfig.fileName ? { filename } : {};
        if (queryOrConfig?.type === "view" || queryOrConfig.type === undefined) {
          newTable = new View(this, { type: "view", name, ...defaultFilename, ...queryOrConfig });
        } else if (queryOrConfig?.type === "incremental") {
          newTable = new IncrementalTable(this, {
            type: "incremental",
            name,
            ...defaultFilename,
            ...queryOrConfig,
          });
        } else if (queryOrConfig?.type === "table") {
          newTable = new Table(this, {
            type: "table",
            name,
            ...defaultFilename,
            ...queryOrConfig,
          });
        } else {
          throw Error(`Unrecognized table type: ${queryOrConfig.type}`);
        }
      } else {
        // The queryOrConfig is not an object, so it must be a string query.
        newTable.query(queryOrConfig);
      }
    }
    this.actions.push(newTable);
    return newTable;
  }

  /**
   * Creates an `assertion` action. Returns an `Assertion` builder (`.query(ctx => ...)`).
   *
   * Available only in the `/definitions` directory.
   *
   * @see [assertion](assertion.md) for examples on how to use.
   */
  public assert(
    name: string,
    queryOrConfig?: AContextable<string> | dataform.ActionConfig.AssertionConfig,
    // // `any` is used here to facilitate the type merging of legacy declaration configs options,
    // // without breaking typescript consumers of Dataform.
    // | any
  ): Assertion {
    const filename = utils.getCallerFile(this.rootDir);
    let assertion: Assertion;
    if (!!queryOrConfig && typeof queryOrConfig === "object") {
      assertion = new Assertion(this, {
        name,
        ...(!(queryOrConfig as any).fileName ? { filename } : {}),
        ...queryOrConfig,
      });
    } else {
      assertion = new Assertion(this, { name, filename });
      if (queryOrConfig) {
        assertion.query(queryOrConfig as AContextable<string>);
      }
    }
    this.actions.push(assertion);
    return assertion;
  }

  /**
   * Declares an external data source (`{ database?, schema?, name, description?, columns?, tags? }`, or `project?` / `dataset?` aliases).
   *
   * Available only in the `/definitions` directory.
   *
   * @see [Declaration](declaration.md) for examples on how to use.
   */
  public declare(
    config:
      | dataform.ActionConfig.DeclarationConfig
      // `any` is used here to facilitate the type merging of legacy declaration configs options,
      // without breaking typescript consumers of Dataform.
      | any,
  ): Declaration {
    // Shallow-clone so verifyConfig's in-place renames/deletes don't mutate a caller-shared object,
    // matching how publish(), operate() and assert() spread their configs.
    const declaration = new Declaration(
      this,
      !!config && typeof config === "object" ? { ...config } : config,
      utils.getCallerFile(this.rootDir),
    );
    this.actions.push(declaration);
    return declaration;
  }

  /**
   * Creates a unit test action (`.dataset(target).input(refName, sql).expect(sql)`).
   *
   * Available only in the `/definitions` directory.
   *
   * @see [Test](test.md) for examples on how to use.
   *
   * <!-- This doesn't currently support passing of config blocks as the second argument, but it
   * could in the future. -->
   * <!-- Note: this action type isn't very thoroughly tested, so careful with changes -->
   */
  public test(name: string): Test {
    const newTest = new Test(this, { name });
    newTest.session = this;
    newTest.setFilename(utils.getCallerFile(this.rootDir));
    // Add it to global index.
    this.tests.push(newTest);
    return newTest;
  }

  /**
   * Creates a `Notebook` action (`{ name?, filename, location?, project?, dependencyTargets?, tags?, disabled?, description? }`).
   *
   * Available only in the `/definitions` directory.
   *
   * @see [Notebook](notebook.md) for examples on how to use.
   */
  public notebook(config: dataform.ActionConfig.NotebookConfig): Notebook {
    const configFileName = utils.getCallerFile(this.rootDir);
    const notebook = new Notebook(this, config, configFileName);
    this.actions.push(notebook);
    return notebook;
  }

  /**
   * Registers structured data in `CompiledGraph.jitData` for Just-in-Time (JiT) compilation workflows.
   */
  public jitData(key: string, value: unknown): void {
    if (this.jitContextData.fields[key] !== undefined) {
      throw new Error(`JiT context data with key ${key} already exists.`);
    }

    this.jitContextData.fields[key] = unknownToValue(value);
  }
  public compileError(err: Error | string, path?: string, actionTarget?: dataform.ITarget) {
    const fileName =
      path || this.currentActionFile || utils.getCallerFile(this.rootDir) || __filename;

    const compileError = dataform.CompilationError.create({
      fileName,
      actionName: !!actionTarget ? targetAsReadableString(actionTarget) : undefined,
      actionTarget,
    });
    if (typeof err === "string") {
      compileError.message = err;
    } else {
      compileError.message = err.message;
      compileError.stack = err.stack;
    }
    this.graphErrors.compilationErrors.push(compileError);
  }

  public compile(): dataform.CompiledGraph {
    const lakehouseCompiledActions = new Set<ActionProto>();
    this.actions.push(...this.tests);
    this.indexedActions = new ResolvableMap(
      this.actions.map((action) => ({ actionTarget: action.getTarget(), value: action })),
    );

    // defaultLocation is no longer a required parameter to support location auto-selection.
    if (
      !!this.projectConfig.vars &&
      !Object.values(this.projectConfig.vars).every((value) => typeof value === "string")
    ) {
      throw new Error("Custom variables defined in workflow settings can only be strings.");
    }

    const compiledGraph = dataform.CompiledGraph.create({
      projectConfig: this.projectConfig,
      tables: this.compileGraphChunk(
        this.actions.filter(
          (action) =>
            action instanceof Table || action instanceof View || action instanceof IncrementalTable,
        ),
        lakehouseCompiledActions,
      ),
      operations: this.compileGraphChunk(
        this.actions.filter((action) => action instanceof Operation),
        lakehouseCompiledActions,
      ),
      assertions: this.compileGraphChunk(
        this.actions.filter((action) => action instanceof Assertion),
        lakehouseCompiledActions,
      ),
      declarations: this.compileGraphChunk(
        this.actions.filter((action) => action instanceof Declaration),
        lakehouseCompiledActions,
      ),
      tests: this.compileGraphChunk(
        this.actions.filter((action) => action instanceof Test),
        lakehouseCompiledActions,
      ),
      notebooks: this.compileGraphChunk(
        this.actions.filter((action) => action instanceof Notebook),
        lakehouseCompiledActions,
      ),
      dataPreparations: this.compileGraphChunk(
        this.actions.filter((action) => action instanceof DataPreparation),
        lakehouseCompiledActions,
      ),
      propertyGraphs: this.compileGraphChunk(
        this.actions.filter((action) => action instanceof PropertyGraph),
        lakehouseCompiledActions,
      ),
      graphErrors: this.graphErrors,
      dataformCoreVersion,
      jitData: this.jitContextData,
    });

    if (this.projectConfig.includeTestsInCompiledGraph) {
      this.addTestsToCompiledGraph(this.actions);
    }

    this.checkPropertyGraphTargetsHaveDataset(compiledGraph.propertyGraphs);

    if (projectUsesLakehouse(this)) {
      validateLakehouseDefaultDataset(this);
      validateLakehouseDefaultAssertionDataset(this);
      validateLakehouseDeclarations(
        this,
        this.actions
          .filter((action): action is Declaration => action instanceof Declaration)
          .map((declaration) => ({
            configuredDataset: declaration.getConfiguredDataset(),
            fileName: declaration.getFileName(),
            target: declaration.getTarget(),
            isLakehouse: declaration.isLakehouse(),
          })),
      );
    }

    this.fullyQualifyDependencies(
      [].concat(
        compiledGraph.tables,
        compiledGraph.assertions,
        compiledGraph.operations,
        compiledGraph.notebooks,
        compiledGraph.dataPreparations,
        compiledGraph.propertyGraphs,
        compiledGraph.tests,
      ),
    );

    this.alterActionName(
      [].concat(
        compiledGraph.tables,
        compiledGraph.assertions,
        compiledGraph.operations,
        compiledGraph.notebooks,
        compiledGraph.dataPreparations,
        compiledGraph.propertyGraphs,
        compiledGraph.tests,
      ),
      [].concat(compiledGraph.declarations.map((declaration) => declaration.target)),
      lakehouseCompiledActions,
    );

    this.removeNonUniqueActionsFromCompiledGraph(compiledGraph);

    compiledGraph.targets = []
      .concat(
        compiledGraph.tables,
        compiledGraph.assertions,
        compiledGraph.operations,
        compiledGraph.declarations,
        compiledGraph.notebooks,
        compiledGraph.dataPreparations,
        compiledGraph.propertyGraphs,
        compiledGraph.tests,
      )
      .map((action) => action.target);

    this.finalizePropertyGraphs();

    this.checkTestNameUniqueness(compiledGraph.tests);

    this.checkCircularity(
      [].concat(
        compiledGraph.tables,
        compiledGraph.assertions,
        compiledGraph.operations,
        compiledGraph.notebooks,
        compiledGraph.dataPreparations,
        compiledGraph.propertyGraphs,
        compiledGraph.tests,
      ),
    );
    verifyObjectMatchesProto(
      dataform.CompiledGraph,
      compiledGraph,
      VerifyProtoErrorBehaviour.SUGGEST_REPORTING_TO_DATAFORM_TEAM,
    );
    return compiledGraph;
  }

  public compileToBase64() {
    return encode64(dataform.CompiledGraph, this.compile());
  }

  public finalizeDatabase(database: string): string {
    return `${database}${this.getDatabaseSuffixWithUnderscore()}`;
  }

  public finalizeSchema(schema: string, options?: { isLakehouse?: boolean }): string {
    // 4-part Lakehouse targets ("${catalog}.${namespace}") do not take datasetSuffix.
    if (options?.isLakehouse) {
      return schema;
    }
    return `${schema}${this.getSchemaSuffixWithUnderscore()}`;
  }

  public finalizeName(name: string): string {
    return `${this.getTablePrefixWithUnderscore()}${name}`;
  }

  public finalizeTarget(
    target: dataform.ITarget,
    options?: { isLakehouse?: boolean },
  ): dataform.Target {
    return dataform.Target.create({
      ...target,
      database: target.database ? this.finalizeDatabase(target.database) : undefined,
      schema: target.schema ? this.finalizeSchema(target.schema, options) : undefined,
      name: target.name ? this.finalizeName(target.name) : undefined,
    });
  }

  private getDatabaseSuffixWithUnderscore() {
    return !!this.projectConfig.databaseSuffix ? `_${this.projectConfig.databaseSuffix}` : "";
  }

  private getSchemaSuffixWithUnderscore() {
    return !!this.projectConfig.schemaSuffix ? `_${this.projectConfig.schemaSuffix}` : "";
  }

  private getTablePrefixWithUnderscore() {
    return !!this.projectConfig.tablePrefix ? `${this.projectConfig.tablePrefix}_` : "";
  }

  private compileGraphChunk<T>(actions: Action[], lakehouseCompiledActions: Set<ActionProto>): T[] {
    const compiledChunks: T[] = [];

    actions.forEach((action) => {
      // Track the action's file so that compileError() called synchronously
      // from within the action's callback (e.g. Session.resolve) can attribute
      // the error without depending on getCallerFile.
      this.currentActionFile = action.getFileName() || undefined;
      try {
        const compiledChunk = action.compile();
        if (action.isLakehouse()) {
          lakehouseCompiledActions.add(compiledChunk);
        }
        compiledChunks.push(compiledChunk as any);
      } catch (e) {
        this.compileError(e, this.currentActionFile, action.getTarget());
      } finally {
        this.currentActionFile = undefined;
      }
    });

    return compiledChunks;
  }

  // Unlike other actions, property graphs have no fallback for a missing dataset: without one the
  // generated `CREATE PROPERTY GRAPH` DDL is invalid.
  private checkPropertyGraphTargetsHaveDataset(propertyGraphs: dataform.IPropertyGraph[]) {
    propertyGraphs.forEach((propertyGraph) => {
      if (!propertyGraph.target?.schema) {
        this.compileError(
          new Error(
            "Property graph targets must have a dataset. Set defaultDataset in workflow_settings.yaml or a deployment target in the graph definition.",
          ),
          propertyGraph.fileName,
          propertyGraph.target,
        );
      }
    });
  }

  private fullyQualifyDependencies(actions: ActionProto[]) {
    actions.forEach((action) => {
      const fullyQualifiedDependencies: { [name: string]: dataform.ITarget } = {};
      if (action instanceof dataform.Declaration || !action.dependencyTargets) {
        // Declarations cannot have dependencies.
        return;
      }
      for (const dependency of action.dependencyTargets) {
        const possibleDeps = this.indexedActions.find(dependency);
        if (possibleDeps.length === 0) {
          // We couldn't find a matching target.
          this.compileError(
            new Error(
              `Missing dependency detected: Action "${targetAsReadableString(
                action.target,
              )}" depends on "${utils.stringifyResolvable(dependency)}" which does not exist`,
            ),
            action.fileName,
            action.target,
          );
        } else if (possibleDeps.length === 1) {
          // We found a single matching target, and fully-qualify it if it's a normal dependency.
          const dependencyTarget = possibleDeps[0].getTarget();
          fullyQualifiedDependencies[targetAsReadableString(dependencyTarget)] = dependencyTarget;

          if (dependency.includeDependentAssertions) {
            this.actionAssertionMap
              .find(dependency)
              .forEach(
                (assertion) =>
                  (fullyQualifiedDependencies[targetAsReadableString(assertion.getTarget())] =
                    assertion.getTarget()),
              );
          }
        } else {
          // Too many targets matched the dependency.
          this.compileError(
            new Error(utils.ambiguousActionNameMsg(dependency, possibleDeps)),
            action.fileName,
            action.target,
          );
        }
      }
      action.dependencyTargets = Object.values(fullyQualifiedDependencies);
    });
  }

  private processSqlxConfig(actionOptions: { sqlxConfig: any }): string {
    const { sqlxConfig } = actionOptions;

    if (sqlxConfig.hasOwnProperty("compilation_mode")) {
      const mode = sqlxConfig.compilation_mode;
      if (mode !== "jit" && mode !== "aot") {
        this.compileError(
          `Invalid compilation_mode "${mode}" in ${sqlxConfig.filename || "sqlx"}; expected "jit" or "aot".`,
        );
      }
      delete sqlxConfig.compilation_mode;
    }

    const actionType = sqlxConfig.hasOwnProperty("type") ? sqlxConfig.type : "operations";
    if (sqlxConfig.hasOwnProperty("protected") && actionType !== "incremental") {
      this.compileError(
        "Actions may only specify 'protected: true' if they are of type 'incremental'.",
      );
    }

    return actionType;
  }

  private alterActionName(
    actions: ActionProto[],
    declarationTargets: dataform.ITarget[],
    lakehouseCompiledActions: Set<ActionProto>,
  ) {
    const { tablePrefix, schemaSuffix, databaseSuffix } = this.projectConfig;

    if (!tablePrefix && !schemaSuffix && !databaseSuffix) {
      return;
    }

    const newTargetByOriginalTarget = new Map<string, dataform.ITarget>();
    declarationTargets.forEach((declarationTarget) =>
      newTargetByOriginalTarget.set(
        targetStringifier.stringify(declarationTarget),
        declarationTarget,
      ),
    );

    actions.forEach((action) => {
      const originalTargetKey = targetStringifier.stringify(action.target);
      const updatedTarget = this.finalizeTarget(action.target, {
        isLakehouse: lakehouseCompiledActions.has(action),
      });
      newTargetByOriginalTarget.set(originalTargetKey, updatedTarget);
      action.target = updatedTarget;
    });

    // Fix up dependencies in case those dependencies' names have changed.
    const getUpdatedTarget = (originalTarget: dataform.ITarget) => {
      // It's possible that we don't have a new Target for a dependency that failed to compile,
      // so fall back to the original Target.
      if (!newTargetByOriginalTarget.has(targetStringifier.stringify(originalTarget))) {
        return originalTarget;
      }
      return newTargetByOriginalTarget.get(targetStringifier.stringify(originalTarget));
    };
    actions.forEach((action) => {
      if (!(action instanceof dataform.Declaration)) {
        // Declarations cannot have dependencies.
        action.dependencyTargets = (action.dependencyTargets || []).map(getUpdatedTarget);
      }

      if (action instanceof dataform.Assertion && !!action.parentAction) {
        action.parentAction = getUpdatedTarget(action.parentAction);
      }
    });
  }

  private checkTestNameUniqueness(tests: dataform.ITest[]) {
    const allNames: string[] = [];
    tests.forEach((testProto) => {
      if (allNames.includes(testProto.name)) {
        this.compileError(
          new Error(`Duplicate test name detected: "${testProto.name}"`),
          testProto.fileName,
        );
      }
      allNames.push(testProto.name);
    });
  }

  private checkCircularity(actions: ActionProto[]) {
    const allActionsByStringifiedTarget = new Map<string, ActionProto>(
      actions.map((action) => [targetStringifier.stringify(action.target), action]),
    );

    // Type exports for tarjan-graph are unfortunately wrong, so we have to do this minor hack.
    const tarjanGraph: TarjanGraph = new (TarjanGraphConstructor as any)();
    actions.forEach((action) => {
      // Declarations cannot have dependencies.
      const cleanedDependencies = (
        action instanceof dataform.Declaration || !action.dependencyTargets
          ? []
          : action.dependencyTargets
      ).filter(
        (dependency) =>
          !!allActionsByStringifiedTarget.get(targetStringifier.stringify(dependency)),
      );
      tarjanGraph.add(
        targetStringifier.stringify(action.target),
        cleanedDependencies.map((target) => targetStringifier.stringify(target)),
      );
    });
    const cycles = tarjanGraph.getCycles();
    cycles.forEach((cycle) => {
      const firstActionInCycle = allActionsByStringifiedTarget.get(cycle[0].name);
      const message = `Circular dependency detected in chain: [${cycle
        .map((vertex) => vertex.name)
        .join(" > ")} > ${targetAsReadableString(firstActionInCycle.target)}]`;
      this.compileError(new Error(message), firstActionInCycle.fileName, firstActionInCycle.target);
    });
  }

  private addTestsToCompiledGraph(actions: Action[]) {
    actions
      .filter((action) => action instanceof Test)
      .map((test) => test as Test)
      .forEach((currentTest) => {
        const testTargets = this.indexedActions.find(currentTest.getTestTarget());
        testTargets.forEach((action) => {
          if (
            action instanceof Table ||
            action instanceof View ||
            action instanceof IncrementalTable
          ) {
            action.dependencies(utils.resolvableAsTarget(currentTest.getTarget()));
            return;
          }
          this.compileError(
            new Error(
              `Tests are only supported for tables, views and incremental tables. Action "${targetAsReadableString(action.getTarget())}" is not one of these.`,
            ),
            action.getFileName(),
            action.getTarget(),
          );
        });
      });
  }

  private finalizePropertyGraphs() {
    for (const action of this.actions) {
      if (action instanceof PropertyGraph) {
        action.finalize();
      }
    }
  }

  private removeNonUniqueActionsFromCompiledGraph(compiledGraph: dataform.CompiledGraph) {
    function targetIdentityKey(target: dataform.ITarget): string {
      return targetStringifier.stringify({
        database: target.database || "",
        schema: target.schema || "",
        name: target.name || "",
      });
    }

    function getNonUniqueTargets(targets: dataform.ITarget[]): Set<string> {
      const allTargets = new Set<string>();
      const nonUniqueTargets = new Set<string>();

      targets.forEach((target) => {
        const key = targetIdentityKey(target);
        if (allTargets.has(key)) {
          nonUniqueTargets.add(key);
        }
        allTargets.add(key);
      });

      return nonUniqueTargets;
    }

    const actions = [].concat(
      compiledGraph.tables,
      compiledGraph.assertions,
      compiledGraph.operations,
      compiledGraph.declarations,
      compiledGraph.notebooks,
      compiledGraph.dataPreparations,
      compiledGraph.propertyGraphs,
    );

    const nonUniqueActionsTargets = getNonUniqueTargets(actions.map((action) => action.target));
    const nonUniqueActionsCanonicalTargets = getNonUniqueTargets(
      actions.map((action) => action.canonicalTarget),
    );

    const isUniqueAction = (action: ActionProto) => {
      const isNonUniqueTarget = nonUniqueActionsTargets.has(targetIdentityKey(action.target));
      const isNonUniqueCanonicalTarget = nonUniqueActionsCanonicalTargets.has(
        targetIdentityKey(action.canonicalTarget),
      );

      if (isNonUniqueTarget) {
        this.compileError(
          new Error(
            `Duplicate action name detected. Names within a schema must be unique across tables, declarations, assertions, and operations:\n"${JSON.stringify(
              action.target,
            )}"`,
          ),
          action.fileName,
          action.target,
        );
      }
      if (isNonUniqueCanonicalTarget) {
        this.compileError(
          new Error(
            `Duplicate canonical target detected. Canonical targets must be unique across tables, declarations, assertions, and operations:\n"${JSON.stringify(
              action.canonicalTarget,
            )}"`,
          ),
          action.fileName,
          action.target,
        );
      }

      return !isNonUniqueTarget && !isNonUniqueCanonicalTarget;
    };

    compiledGraph.tables = compiledGraph.tables.filter(isUniqueAction);
    compiledGraph.operations = compiledGraph.operations.filter(isUniqueAction);
    compiledGraph.declarations = compiledGraph.declarations.filter(isUniqueAction);
    compiledGraph.assertions = compiledGraph.assertions.filter(isUniqueAction);
    compiledGraph.notebooks = compiledGraph.notebooks.filter(isUniqueAction);
    compiledGraph.dataPreparations = compiledGraph.dataPreparations.filter(isUniqueAction);
    compiledGraph.propertyGraphs = compiledGraph.propertyGraphs.filter(isUniqueAction);
  }
}

function getCanonicalProjectConfig(originalProjectConfig: dataform.ProjectConfig) {
  return dataform.ProjectConfig.create({
    warehouse: originalProjectConfig.warehouse,
    defaultSchema: originalProjectConfig.defaultSchema,
    defaultDatabase: originalProjectConfig.defaultDatabase,
    assertionSchema: originalProjectConfig.assertionSchema,
    defaultLakehouseConfig: originalProjectConfig.defaultLakehouseConfig,
  });
}
