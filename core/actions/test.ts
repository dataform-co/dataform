import { verifyObjectMatchesProto, VerifyProtoErrorBehaviour } from "df/common/protos";
import { Action, ActionBuilder, INamedConfig, TableType } from "df/core/actions";
import { IncrementalTable } from "df/core/actions/incremental_table";
import { Table } from "df/core/actions/table";
import { View } from "df/core/actions/view";
import { Contextable, IActionContext, ITableContext, Resolvable } from "df/core/contextables";
import { Session } from "df/core/session";
import { targetAsReadableString, targetStringifier } from "df/core/targets";
import {
  ambiguousActionNameMsg,
  checkExcessProperties,
  qualifiedAliasErrorMsg,
  resolvableAsTarget,
  setActionJobLabels,
  strictKeysOf,
  stringifyResolvable,
  toResolvable,
} from "df/core/utils";
import { dataform } from "df/protos/ts";

/**
 * Configuration options for unit tests.
 *
 * <!-- In v4, this could be replaced with a proto definition, similar to other actions. -->
 */
export interface ITestConfig extends INamedConfig {
  /**
   * The action (`table`, `view`, or `incremental`) that this unit test tests.
   */
  action?: Resolvable;

  /**
   * @deprecated Legacy alias for `action`. The action (`table`, `view`, or `incremental`) that
   * this unit test tests.
   */
  dataset?: Resolvable;

  /** Name of this action. */
  name?: string;

  /** Path to the source file that the contents of the action is loaded from. */
  filename?: string;

  /** Tags for this test action. */
  tags?: string[];

  /**
   * Key-value pairs for BigQuery job labels applied to the query job(s) executed for this test
   * action. Keys that collide with `defaultJobLabels` in `workflow_settings.yaml` override the
   * default value.
   */
  jobLabels?: { [key: string]: string };

  /**
   * If true, rows are compared regardless of their order. Use this when the tested query has no
   * `ORDER BY`, so the order of its rows isn't defined.
   *
   * Rows are matched as a multiset: each distinct row must appear the same number of times in both
   * results. Values are compared the same way as when order matters, and column names are still
   * matched regardless of case. Elements of an `ARRAY` column are still compared in order.
   */
  ignoreRowOrder?: boolean;
}

/** @hidden */
const ITestConfigProperties = strictKeysOf<Omit<ITestConfig, "dataset">>()([
  "type",
  "action",
  "name",
  "filename",
  "tags",
  "jobLabels",
  "ignoreRowOrder",
]);

/**
 * Dataform test actions can be used to write unit tests for your generated SQL
 *
 * You can create unit tests in the following ways.
 *
 * **Using a SQLX file:**
 *
 * ```sql
 * -- definitions/name.sqlx
 * config {
 *   type: "test",
 *   action: "my_table"
 * }
 *
 * input "foo" {
 *   SELECT 1 AS bar
 * }
 *
 * SELECT 1 AS bar
 * ```
 *
 * **Using the Javascript API:**
 *
 * ```js
 * // definitions/file.js
 * test("name")
 *   .action("sample_data")
 *   .input("foo", `SELECT 1 AS bar`)
 *   .expect(`SELECT 1 AS bar`);
 *
 * publish("sample_data", { type: "table" }).query((ctx) => `SELECT bar FROM ${ctx.ref("foo")}`);
 * ```
 *
 * Tests can target `table`, `view` and `incremental` actions. For an `incremental` action, the
 * test runs its query with `incremental()` set to `false`, which is the full-refresh `SELECT`; the
 * incremental branch, the `incremental_where` predicate and the insert/merge aren't tested. Refs in
 * either argument of `when(incremental(), ...)` still need an `input`, because JavaScript evaluates
 * both arguments.
 *
 * In any test, pre/post operations aren't run and `self()`, `name()`, `schema()` and `database()`
 * return empty strings. Actions that use JiT compilation, or that define no query, can't be
 * tested.
 *
 * Note: When using the Javascript API, methods in this class can be accessed by the returned value.
 * This is where `action`, `input` and `expect` come from.
 */
export class Test extends ActionBuilder<dataform.Test> {
  /** @hidden Hold a reference to the Session instance. */
  public session: Session;

  /** @hidden We delay contextification until the final compile step, so hold these here for now. */
  public contextableInputs = new Map<string, Contextable<IActionContext, string>>();
  private contextableQuery: Contextable<IActionContext, string>;
  private rawTestTarget: dataform.Target;
  private testTarget: dataform.ITarget;
  private aliasTargetResolved = false;

  /**
   * @hidden Stores the generated proto for the compiled graph.
   */
  private proto = dataform.Test.create();

  /** @hidden */
  constructor(session?: Session, config?: ITestConfig) {
    super(session);
    this.session = session;

    if (config) {
      this.config(config);
    }
    if (!config?.hasOwnProperty("jobLabels")) {
      setActionJobLabels(this.proto, undefined, this.session);
    }
  }

  /** @hidden */
  public config(config: ITestConfig) {
    const normalizedConfig: ITestConfig = { ...config };
    const errorFileName = normalizedConfig.filename || this.proto.fileName;
    this.resolveLegacyAlias(normalizedConfig, "dataset", "action", errorFileName);
    if (normalizedConfig.dataset === undefined) {
      delete normalizedConfig.dataset;
    }
    checkExcessProperties(
      (e: Error) => this.session.compileError(e),
      normalizedConfig,
      ITestConfigProperties,
      "test config",
    );
    if (normalizedConfig.name) {
      this.proto.name = normalizedConfig.name;
    }
    if (normalizedConfig.action) {
      this.rawTestTarget = resolvableAsTarget(
        toResolvable(normalizedConfig.action),
        this.session.projectConfig?.defaultLakehouseConfig,
      );
      // Determine target from the tested action name
      this.testTarget = dataform.Target.create(
        this.applySessionToTarget(this.rawTestTarget, this.session.projectConfig),
      );
      const canonicalTestTarget = dataform.Target.create(
        this.applySessionToTarget(
          resolvableAsTarget(
            toResolvable(normalizedConfig.action),
            this.session.canonicalProjectConfig?.defaultLakehouseConfig,
          ),
          this.session.canonicalProjectConfig,
        ),
      );

      // Set the target as the test name, with the tested action database and schema.
      this.proto.target = overrideTargetWithNewName(this.testTarget, this.proto.name);
      this.proto.canonicalTarget = overrideTargetWithNewName(canonicalTestTarget, this.proto.name);
    }
    if (normalizedConfig.filename) {
      this.proto.fileName = normalizedConfig.filename;
    }
    if (normalizedConfig.tags) {
      this.proto.tags = normalizedConfig.tags;
    }
    if (normalizedConfig.hasOwnProperty("jobLabels")) {
      setActionJobLabels(this.proto, normalizedConfig.jobLabels, this.session);
    }
    if (normalizedConfig.ignoreRowOrder !== undefined) {
      if (typeof normalizedConfig.ignoreRowOrder !== "boolean") {
        this.session.compileError(
          new Error("ignoreRowOrder must be true or false."),
          this.proto.fileName,
        );
      } else {
        this.proto.ignoreRowOrder = normalizedConfig.ignoreRowOrder;
      }
    }
    return this;
  }

  /**
   * Sets the action (`table`, `view`, or `incremental`) that this unit test runs against.
   * Accepts a target reference or an unqualified action alias.
   */
  public action(ref: Resolvable): this {
    this.config({ action: ref });
    return this;
  }

  /**
   * @deprecated Deprecated in favor of [action](#action).
   *
   * Sets the action (`table`, `view`, or `incremental`) that this unit test runs against.
   * Accepts a target reference or an unqualified action alias.
   */
  public dataset(ref: Resolvable): this {
    return this.action(ref);
  }

  /**
   * Sets labels to be applied to BigQuery job(s) executed for this test action.
   */
  public jobLabels(jobLabels: { [key: string]: string }): this {
    this.config({ jobLabels });
    return this;
  }

  /**
   * Compares rows regardless of their order, for a tested query without `ORDER BY`. Each distinct
   * row must still appear the same number of times in both results.
   *
   * In a SQLX file, set `ignoreRowOrder: true` in the config block.
   */
  public ignoreRowOrder(ignoreRowOrder = true): this {
    this.config({ ignoreRowOrder });
    return this;
  }

  /**
   * Sets the input query to unit test against. Matches by exact target or, when uniquely resolved,
   * the same underlying action (including unqualified aliases).
   */
  public input(
    refName: string | string[],
    contextableQuery: Contextable<IActionContext, string>,
  ): this {
    this.contextableInputs.set(
      targetStringifier.stringify(
        resolvableAsTarget(
          toResolvable(refName),
          this.session.projectConfig?.defaultLakehouseConfig,
        ),
      ),
      contextableQuery,
    );
    return this;
  }

  /**
   * Sets the expected output of the query to being tested against.
   */
  public expect(contextableQuery: Contextable<IActionContext, string>): this {
    this.contextableQuery = contextableQuery;
    return this;
  }

  /** @hidden */
  public getFileName(): string {
    return this.proto.fileName;
  }

  /** @hidden */
  public getTarget(): dataform.Target {
    return dataform.Target.create(this.proto.target);
  }

  public getTestTarget(): dataform.Target {
    return dataform.Target.create(this.testTarget);
  }

  public setFilename(filename: string) {
    this.proto.fileName = filename;
  }

  /**
   * @hidden Resolves an unqualified alias in `action` before the test itself is inserted into
   * `session.indexedActions`, so the test inherits the aliased action's project and dataset.
   */
  public prepareAliasTarget() {
    if (!this.rawTestTarget || this.rawTestTarget.database || this.rawTestTarget.schema) {
      return;
    }
    if (this.session.getActionsByAlias(this.rawTestTarget.name).length === 0) {
      return;
    }
    const { actions } = this.session.findActionsByTarget(this.rawTestTarget);
    if (actions.length !== 1) {
      return;
    }
    const testedAction = actions[0];
    if (!(
      testedAction instanceof Table ||
      testedAction instanceof View ||
      testedAction instanceof IncrementalTable
    )) {
      return;
    }
    const testedActionTarget = testedAction.getTarget();
    this.testTarget = testedActionTarget;
    this.proto.target = overrideTargetWithNewName(testedActionTarget, this.proto.name);
    this.proto.canonicalTarget = overrideTargetWithNewName(
      testedAction.getCanonicalTarget(),
      this.proto.name,
    );
    this.aliasTargetResolved = true;
  }

  /** @hidden */
  public compile() {
    const testContext = new TestContext(this);
    if (!this.testTarget) {
      if (!this.proto.target) {
        this.proto.target = dataform.Target.create({ name: this.proto.name });
      }
      this.session.compileError(
        new Error("Tests must operate upon a specified action."),
        this.proto.fileName,
      );
      return this.proto;
    } else {
      const isRawQualified = Boolean(this.rawTestTarget?.database || this.rawTestTarget?.schema);
      const aliasMatches =
        !this.aliasTargetResolved && !isRawQualified
          ? this.session.getActionsByAlias(this.rawTestTarget?.name)
          : [];
      let allResolved: Action[];
      let resolvedViaAlias = this.aliasTargetResolved;
      if (this.aliasTargetResolved) {
        allResolved = this.session.indexedActions.find(this.testTarget);
      } else if (aliasMatches.length > 0) {
        allResolved = this.session.findActionsByTarget(this.rawTestTarget).actions;
        resolvedViaAlias = true;
      } else {
        const lookup = this.session.findActionsByTarget(this.testTarget);
        if (isRawQualified && lookup.qualifiedAlias) {
          this.session.compileError(
            new Error(qualifiedAliasErrorMsg(lookup.qualifiedAlias)),
            this.proto.fileName,
          );
          return this.proto;
        }
        allResolved = lookup.actions;
      }
      if (allResolved.length > 1) {
        this.session.compileError(
          new Error(
            ambiguousActionNameMsg(
              resolvedViaAlias ? this.rawTestTarget : this.testTarget,
              allResolved,
            ),
          ),
          this.proto.fileName,
        );
        return this.proto;
      }
      const testedAction = allResolved.length > 0 ? allResolved[0] : undefined;
      if (!(
        testedAction &&
        (testedAction instanceof Table ||
          testedAction instanceof View ||
          testedAction instanceof IncrementalTable)
      )) {
        this.session.compileError(
          new Error(`Action ${stringifyResolvable(this.testTarget)} could not be found.`),
          this.proto.fileName,
        );
        return this.proto;
      }
      if (resolvedViaAlias) {
        const testedActionTarget = testedAction.getTarget();
        this.testTarget = testedActionTarget;
        this.proto.target = overrideTargetWithNewName(testedActionTarget, this.proto.name);
        this.proto.canonicalTarget = overrideTargetWithNewName(
          testedAction.getCanonicalTarget(),
          this.proto.name,
        );
      }
      this.isLakehouseTarget = testedAction.isLakehouse();
      const resolvedTargetType = testedAction.getTarget().targetType;
      if (resolvedTargetType) {
        this.proto.target.targetType = resolvedTargetType;
      }
      if (testedAction instanceof Table || testedAction instanceof IncrementalTable) {
        const canonicalTargetType = testedAction.getCanonicalTarget().targetType;
        if (canonicalTargetType) {
          this.proto.canonicalTarget.targetType = canonicalTargetType;
        }
      }
      if (testedAction.contextableQuery == null) {
        // JiT actions (and actions without a query) have no query to test.
        this.session.compileError(
          new Error(
            `Action ${targetAsReadableString(testedAction.getTarget())} has no query to test. ` +
              `Actions that use JiT compilation, or that define no query, can't be tested.`,
          ),
          this.proto.fileName,
        );
        return this.proto;
      } else {
        const inputByAction = new Map<Action, Contextable<IActionContext, string>>();
        for (const [key, contextableQuery] of this.contextableInputs.entries()) {
          const inputTarget = targetStringifier.parse(key);
          const { actions, qualifiedAlias } = this.session.findActionsByTarget(inputTarget);
          if (qualifiedAlias) {
            this.session.compileError(
              new Error(qualifiedAliasErrorMsg(qualifiedAlias)),
              this.proto.fileName,
            );
            continue;
          }
          if (actions.length === 1) {
            const resolvedAction = actions[0];
            if (inputByAction.has(resolvedAction)) {
              this.session.compileError(
                new Error(
                  `Duplicate test input for action "${targetAsReadableString(resolvedAction.getTarget())}". ` +
                    `Provide only one input per action (by name or alias).`,
                ),
                this.proto.fileName,
              );
              continue;
            }
            inputByAction.set(resolvedAction, contextableQuery);
          }
        }
        // RefReplacingContext.incremental() is false, so incremental actions are tested with their
        // full-refresh query.
        const refReplacingContext = new RefReplacingContext(testContext, inputByAction);
        this.proto.testQuery = refReplacingContext.apply(testedAction.contextableQuery);
      }
    }
    this.proto.expectedOutputQuery = testContext.apply(this.contextableQuery);

    // Check if the test query and expected output query are non-empty.
    if (!this.proto.testQuery.trim()) {
      this.session.compileError(new Error("Test query is empty."), this.proto.fileName);
    }
    if (!this.proto.expectedOutputQuery.trim()) {
      this.session.compileError(new Error("Expected query is empty."), this.proto.fileName);
    }

    return verifyObjectMatchesProto(
      dataform.Test,
      this.proto,
      VerifyProtoErrorBehaviour.SUGGEST_REPORTING_TO_DATAFORM_TEAM,
    );
  }
}

/** @hidden */
export class TestContext {
  public readonly test: Test;
  constructor(test: Test) {
    this.test = test;
  }

  public apply<T>(value: Contextable<IActionContext, T>): T {
    if (typeof value === "function") {
      return (value as any)(this);
    } else {
      return value;
    }
  }
}

/** @hidden */
class RefReplacingContext implements ITableContext {
  private readonly testContext: TestContext;
  private readonly inputByAction: Map<Action, Contextable<IActionContext, string>>;

  constructor(
    testContext: TestContext,
    inputByAction: Map<Action, Contextable<IActionContext, string>>,
  ) {
    this.testContext = testContext;
    this.inputByAction = inputByAction;
  }

  public ref(ref: Resolvable | string[], ...rest: string[]) {
    return this.resolve(ref, ...rest);
  }

  public resolve(ref: Resolvable | string[], ...rest: string[]) {
    const target = resolvableAsTarget(
      toResolvable(ref, rest),
      this.testContext.test.session.projectConfig?.defaultLakehouseConfig,
    );
    const key = targetStringifier.stringify(target);
    if (this.testContext.test.contextableInputs.has(key)) {
      return `(${this.testContext.apply(this.testContext.test.contextableInputs.get(key))})`;
    }
    const { actions, qualifiedAlias } = this.testContext.test.session.findActionsByTarget(target);
    if (qualifiedAlias) {
      this.testContext.test.session.compileError(new Error(qualifiedAliasErrorMsg(qualifiedAlias)));
      return "";
    }
    if (actions.length === 1 && this.inputByAction.has(actions[0])) {
      return `(${this.testContext.apply(this.inputByAction.get(actions[0]))})`;
    }
    this.testContext.test.session.compileError(
      new Error(
        `Input for action "${JSON.stringify(
          target,
        )}" has not been provided. Provided inputs: ${Array.from(
          this.testContext.test.contextableInputs.keys(),
        ).map((providedTarget) => JSON.stringify(providedTarget))}`,
      ),
    );
    return "";
  }

  public apply<T>(value: Contextable<ITableContext, T>): T {
    if (typeof value === "function") {
      return (value as any)(this);
    } else {
      return value;
    }
  }

  public config(config: any) {
    return "";
  }

  public self() {
    return "";
  }

  public name() {
    return "";
  }

  public type(type: TableType) {
    return "";
  }

  public schema() {
    return "";
  }

  public database() {
    return "";
  }

  public where(where: Contextable<ITableContext, string>) {
    return "";
  }

  public when(cond: boolean, trueCase: string, falseCase: string = "") {
    return cond ? trueCase : falseCase;
  }

  public incremental() {
    return false;
  }

  public preOps(statement: Contextable<ITableContext, string | string[]>) {
    return "";
  }

  public postOps(statement: Contextable<ITableContext, string | string[]>) {
    return "";
  }

  public disabled() {
    return "";
  }

  public dependencies(name: string) {
    return "";
  }

  public tags(tags: string[]) {
    return "";
  }
}

function overrideTargetWithNewName(target: dataform.ITarget, testName: string): dataform.Target {
  return dataform.Target.create({
    database: target.database,
    schema: target.schema,
    name: testName,
  });
}
