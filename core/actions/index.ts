import { Assertion } from "df/core/actions/assertion";
import { DataPreparation } from "df/core/actions/data_preparation";
import { Declaration } from "df/core/actions/declaration";
import { IncrementalTable } from "df/core/actions/incremental_table";
import { Notebook } from "df/core/actions/notebook";
import { Operation } from "df/core/actions/operation";
import { PropertyGraph } from "df/core/actions/property_graph";
import { Table } from "df/core/actions/table";
import { Test } from "df/core/actions/test";
import { View } from "df/core/actions/view";
import { IColumnsDescriptor } from "df/core/column_descriptors";
import { Resolvable } from "df/core/contextables";
import { Session } from "df/core/session";
import {
  hasInvalidProjectColonUsage,
  resolvableAsActionConfigTarget,
  stripProjectDomainPrefix,
} from "df/core/targets";
import { dataform } from "df/protos/ts";

export type Action =
  | Table
  | View
  | IncrementalTable
  | Operation
  | Assertion
  | Declaration
  | Notebook
  | DataPreparation
  | PropertyGraph
  | Test;

export type ActionProto =
  | dataform.Table // core.proto's Table represents the Table, View or IncrementalTable action type.
  | dataform.Operation
  | dataform.Assertion
  | dataform.Declaration
  | dataform.Notebook
  | dataform.DataPreparation
  | dataform.PropertyGraph
  | dataform.Test;

/** A field of an action target that `ActionBuilder.applySessionToTarget` can validate. */
export type TargetField = "name" | "schema" | "database";

/** The target fields of an action proto that the fluent `.database()` and `.schema()` setters update. */
interface ITargetedActionProto {
  target?: dataform.ITarget | null;
  canonicalTarget?: dataform.ITarget | null;
  fileName?: string | null;
}

function legacyAliasConflictMessage(legacyKey: string, modernKey: string) {
  return (
    `'${legacyKey}' is a legacy alias for '${modernKey}'; cannot specify both at the same time. ` +
    `It's recommended to use '${modernKey}'.`
  );
}

/** The file to attribute legacy config errors to, before or after `fileName` is normalized. */
function legacyConfigFileName(config: Record<string, any>, fileName?: string): string | undefined {
  return fileName || config.filename || config.fileName;
}

// In v4, consider making methods on inheritors of this private, forcing users to use constructors
// in order to populate actions.
export abstract class ActionBuilder<T> {
  public session: Session;
  public includeAssertionsForDependency: Map<string, boolean> = new Map();
  protected isLakehouseTarget = false;
  protected terminalAction = false;
  private actionAlias?: string;
  private hasConfiguredInlineAssertions = false;
  private uniqueKeyAssertions: Assertion[] = [];
  private rowConditionsAssertion?: Assertion;
  /**
   * The dataset explicitly configured for this action's inline assertions (`assertions.dataset`),
   * if any. Takes precedence over the project-level default assertion dataset.
   */
  private inlineAssertionsDataset?: string;
  /**
   * The project explicitly configured for this action's inline assertions (`assertions.project`),
   * if any. Takes precedence over the project of the action itself.
   */
  private inlineAssertionsProject?: string;

  constructor(session?: Session) {
    this.session = session;
  }

  public applySessionToTarget(
    targetFromConfig: dataform.Target,
    projectConfig: dataform.ProjectConfig,
    fileName?: string,
    options?: {
      validateTarget?: boolean;
      /**
       * The fields of `targetFromConfig` to validate; all of them by default. Setters that change a
       * single field of an already resolved target (`.database()`, `.schema()`) validate only that
       * field, so that each value is checked once and resolved defaults are not checked at all.
       */
      validateFields?: TargetField[];
      useDefaultAssertionDataset?: boolean;
    },
  ): dataform.Target {
    const defaultSchema = options?.useDefaultAssertionDataset
      ? projectConfig.assertionSchema || projectConfig.defaultSchema
      : projectConfig.defaultSchema;
    const target = dataform.Target.create({
      name: targetFromConfig.name,
      schema: targetFromConfig.schema || defaultSchema || undefined,
      database: targetFromConfig.database || projectConfig.defaultDatabase || undefined,
      ...(targetFromConfig.targetType ? { targetType: targetFromConfig.targetType } : {}),
    });
    if (options?.validateTarget) {
      this.validateTarget(targetFromConfig, target, fileName, options.validateFields);
    }
    return target;
  }

  public finalizeTarget(targetFromConfig: dataform.Target): dataform.Target {
    return this.session.finalizeTarget(targetFromConfig, { isLakehouse: this.isLakehouseTarget });
  }

  /** @hidden */
  public finalizeSchema(schema: string): string {
    return this.session.finalizeSchema(schema, { isLakehouse: this.isLakehouseTarget });
  }

  /** @hidden */
  public isLakehouse(): boolean {
    return this.isLakehouseTarget;
  }

  /** @hidden */
  public isTerminal(): boolean {
    return this.terminalAction;
  }

  /** @hidden */
  public getAlias(): string | undefined {
    return this.actionAlias;
  }

  protected configureAlias(
    rawConfig: Record<string, any> | undefined,
    target: dataform.ITarget,
    fileName?: string,
  ): string | undefined {
    if (!rawConfig || !Object.prototype.hasOwnProperty.call(rawConfig, "alias")) {
      return undefined;
    }
    const rawAlias = rawConfig.alias;
    if (rawAlias === undefined) {
      return undefined;
    }
    if (typeof rawAlias !== "string") {
      this.session?.compileError(new Error("Action alias must be a string."), fileName, target);
      return undefined;
    }
    const trimmedAlias = rawAlias.trim();
    if (trimmedAlias.length === 0) {
      this.session?.compileError(new Error("Action alias cannot be empty."), fileName, target);
      return undefined;
    }
    if (trimmedAlias.includes(".")) {
      this.session?.compileError(new Error("Action alias cannot include '.'"), fileName, target);
      return undefined;
    }
    if (trimmedAlias === target.name) {
      this.session?.compileError(
        new Error("Action alias cannot be the same as its name."),
        fileName,
        target,
      );
      return undefined;
    }
    this.actionAlias = trimmedAlias;
    return trimmedAlias;
  }

  protected setTargetDatabase(
    proto: ITargetedActionProto,
    database: string,
    useDefaultAssertionDataset = false,
  ) {
    this.setTargetOverrides(proto, { database }, useDefaultAssertionDataset);
  }

  protected setTargetSchema(
    proto: ITargetedActionProto,
    schema: string,
    useDefaultAssertionDataset = false,
  ) {
    this.setTargetOverrides(proto, { schema }, useDefaultAssertionDataset);
  }

  private setTargetOverrides(
    proto: ITargetedActionProto,
    overrides: { database?: string; schema?: string },
    useDefaultAssertionDataset = false,
  ) {
    // Only the overridden fields are validated, so resolved defaults are not checked again.
    const validateFields = Object.keys(overrides) as TargetField[];
    proto.target = this.applySessionToTarget(
      dataform.Target.create({ ...proto.target, ...overrides }),
      this.session.projectConfig,
      proto.fileName,
      { validateTarget: true, validateFields, useDefaultAssertionDataset },
    );
    proto.canonicalTarget = this.applySessionToTarget(
      dataform.Target.create({ ...(proto.canonicalTarget || proto.target), ...overrides }),
      this.session.canonicalProjectConfig,
      undefined,
      { validateTarget: false, useDefaultAssertionDataset },
    );
  }

  /** Retrieves the filename from the config. */
  public abstract getFileName(): string;

  /** Retrieves the resolved target from the proto. */
  public abstract getTarget(): dataform.Target;

  /** Creates the final protobuf representation. */
  public abstract compile(): T;

  protected checkNoExistingInlineAssertions(): boolean {
    if (!this.hasConfiguredInlineAssertions) {
      return true;
    }
    this.session.compileError(
      new Error(
        "Inline assertions have already been defined for this action. " +
          "Combine all assertions into a single 'assertions' config or '.assertions()' call.",
      ),
      this.getFileName(),
      this.getTarget(),
    );
    return false;
  }

  protected generateInlineAssertions(
    tableAssertionsConfig: dataform.ActionConfig.ITableAssertionsConfig,
    proto: dataform.Table,
  ) {
    this.hasConfiguredInlineAssertions = true;
    this.uniqueKeyAssertions = [];
    this.rowConditionsAssertion = undefined;
    if (!!tableAssertionsConfig.uniqueKey?.length && !!tableAssertionsConfig.uniqueKeys?.length) {
      this.session.compileError(
        new Error("Specify at most one of 'assertions.uniqueKey' and 'assertions.uniqueKeys'."),
      );
    }
    let uniqueKeys = tableAssertionsConfig.uniqueKeys?.map((uniqueKey) =>
      dataform.ActionConfig.TableAssertionsConfig.UniqueKey.create(uniqueKey),
    );
    if (!!tableAssertionsConfig.uniqueKey?.length) {
      uniqueKeys = [
        dataform.ActionConfig.TableAssertionsConfig.UniqueKey.create({
          uniqueKey: tableAssertionsConfig.uniqueKey,
        }),
      ];
    }
    const jobLabels = proto.actionDescriptor?.jobLabels;
    this.inlineAssertionsProject = tableAssertionsConfig.project || undefined;
    // Precedence: action-level assertion project, then the project of the parent action (which
    // itself falls back to the default project). Only an explicitly configured project or dataset
    // is passed in the assertion config, so that inherited values are not validated again as if
    // they were set on the assertion.
    const inheritedProject = !this.inlineAssertionsProject
      ? proto.target.database || undefined
      : undefined;
    this.inlineAssertionsDataset = tableAssertionsConfig.dataset || undefined;
    const inheritedDataset = !this.inlineAssertionsDataset
      ? this.session.projectConfig.assertionSchema || proto.target.schema || undefined
      : undefined;
    if (uniqueKeys) {
      uniqueKeys.forEach(({ uniqueKey }, index) => {
        const uniqueKeyAssertion = this.session
          .assert(
            this.inlineAssertionName(proto.target, `assertions_uniqueKey_${index}`),
            dataform.ActionConfig.AssertionConfig.create({
              filename: proto.fileName,
              project: this.inlineAssertionsProject,
              dataset: this.inlineAssertionsDataset,
              jobLabels,
            }),
          )
          .query((ctx) =>
            this.session.compilationSql().indexAssertion(ctx.ref(proto.target), uniqueKey),
          );
        if (inheritedProject) {
          uniqueKeyAssertion.setDatabase(inheritedProject);
        }
        if (inheritedDataset) {
          uniqueKeyAssertion.setSchema(inheritedDataset);
        }
        if (proto.tags) {
          uniqueKeyAssertion.tags(proto.tags);
        }
        uniqueKeyAssertion.setParentAction(dataform.Target.create(proto.target));
        if (proto.disabled) {
          uniqueKeyAssertion.disabled();
        }
        this.uniqueKeyAssertions.push(uniqueKeyAssertion);
      });
    }
    // Copy, so nonNull conditions are not appended to an array the user may share across actions.
    const mergedRowConditions = [...(tableAssertionsConfig.rowConditions || [])];
    if (!!tableAssertionsConfig.nonNull) {
      tableAssertionsConfig.nonNull.forEach((nonNullCol) =>
        mergedRowConditions.push(`${nonNullCol} IS NOT NULL`),
      );
    }
    if (!!mergedRowConditions && mergedRowConditions.length > 0) {
      this.rowConditionsAssertion = this.session
        .assert(
          this.inlineAssertionName(proto.target, "assertions_rowConditions"),
          dataform.ActionConfig.AssertionConfig.create({
            filename: proto.fileName,
            project: this.inlineAssertionsProject,
            dataset: this.inlineAssertionsDataset,
            jobLabels,
          }),
        )
        .query((ctx) =>
          this.session
            .compilationSql()
            .rowConditionsAssertion(ctx.ref(proto.target), mergedRowConditions),
        );
      if (inheritedProject) {
        this.rowConditionsAssertion.setDatabase(inheritedProject);
      }
      if (inheritedDataset) {
        this.rowConditionsAssertion.setSchema(inheritedDataset);
      }
      this.rowConditionsAssertion.setParentAction(dataform.Target.create(proto.target));
      if (proto.disabled) {
        this.rowConditionsAssertion.disabled();
      }
      if (proto.tags) {
        this.rowConditionsAssertion.tags(proto.tags);
      }
    }
  }

  protected setInlineAssertionsDisabled(disabled: boolean) {
    this.uniqueKeyAssertions.forEach((assertion) => assertion.disabled(disabled));
    this.rowConditionsAssertion?.disabled(disabled);
  }

  protected addInlineAssertionsTags(tags: string | string[]) {
    this.uniqueKeyAssertions.forEach((assertion) => assertion.tags(tags));
    this.rowConditionsAssertion?.tags(tags);
  }

  protected updateInlineAssertionsDatabase(database: string, parentTarget: dataform.ITarget) {
    [...this.uniqueKeyAssertions, this.rowConditionsAssertion]
      .filter(Boolean)
      .forEach((assertion) => {
        if (this.inlineAssertionsFollowActionDatabase()) {
          assertion.database(database);
        }
        assertion.setParentAction(dataform.Target.create(parentTarget));
      });
  }

  protected updateInlineAssertionsSchema(
    schema: string,
    parentTarget: dataform.ITarget,
    parentCanonicalTarget: dataform.ITarget = parentTarget,
  ) {
    const updateAssertion = (assertion: Assertion, suffix: string) => {
      if (this.inlineAssertionsFollowActionSchema()) {
        assertion.schema(schema);
      }
      assertion.setName(
        this.inlineAssertionName(parentTarget, suffix),
        this.inlineAssertionName(parentCanonicalTarget, suffix),
      );
      assertion.setParentAction(dataform.Target.create(parentTarget));
    };
    this.uniqueKeyAssertions.forEach((assertion, index) =>
      updateAssertion(assertion, `assertions_uniqueKey_${index}`),
    );
    if (this.rowConditionsAssertion) {
      updateAssertion(this.rowConditionsAssertion, "assertions_rowConditions");
    }
  }

  private inlineAssertionName(parentTarget: dataform.ITarget, suffix: string): string {
    const assertionPrefix = !!this.session.projectConfig.builtinAssertionNamePrefix
      ? `${this.session.projectConfig.builtinAssertionNamePrefix}_`
      : "";
    const targetSchemaPrefix = parentTarget.schema ? `${parentTarget.schema}_` : "";
    // The name embeds the dataset of the parent action, which can contain '.' when it comes from
    // `defaultDataset`. Action names cannot contain '.', so it is replaced with '_'.
    return `${assertionPrefix}${targetSchemaPrefix}${parentTarget.name}_${suffix}`.replace(
      /\./g,
      "_",
    );
  }

  /**
   * Whether inline assertions should be written to the same dataset as their parent action, i.e.
   * neither an action-level nor a project-level assertion dataset has been configured.
   */
  private inlineAssertionsFollowActionSchema(): boolean {
    return !this.inlineAssertionsDataset && !this.session.projectConfig.assertionSchema;
  }

  /**
   * Whether inline assertions should be written to the same project as their parent action, i.e.
   * no action-level assertion project has been configured.
   */
  private inlineAssertionsFollowActionDatabase(): boolean {
    return !this.inlineAssertionsProject;
  }

  /**
   * Normalizes the legacy config field aliases shared by all actions (`database` -> `project`,
   * `schema` -> `dataset` and `fileName` -> `filename`) on `config` in place, reporting a compile
   * error if both the modern and legacy names are specified in the same config.
   */
  protected normalizeLegacyConfigAliases(config: Record<string, any>, fileName?: string) {
    if (!config) {
      return;
    }
    const resolvedFileName = legacyConfigFileName(config, fileName);
    this.resolveLegacyAlias(config, "database", "project", resolvedFileName);
    this.resolveLegacyAlias(config, "schema", "dataset", resolvedFileName);
    this.resolveLegacyAlias(config, "fileName", "filename", resolvedFileName);
  }

  /**
   * Converts the legacy `dependencies` config field (a single dependency or an array of them) to
   * `dependencyTargets` on `config` in place, reporting a compile error if both are specified.
   * Only for actions that can have dependencies.
   */
  protected normalizeLegacyConfigDependencies(config: Record<string, any>, fileName?: string) {
    if (!config || config.dependencies === undefined) {
      return;
    }
    const resolvedFileName = legacyConfigFileName(config, fileName);
    if (config.dependencyTargets !== undefined) {
      this.session?.compileError(
        new Error(legacyAliasConflictMessage("dependencies", "dependencyTargets")),
        resolvedFileName,
      );
    } else if (config.dependencies === null) {
      // Passed on as is, so that it fails verification the same way a null `dependencyTargets`
      // does.
      config.dependencyTargets = null;
    } else {
      const dependencies = Array.isArray(config.dependencies)
        ? config.dependencies
        : [config.dependencies];
      const dependencyTargets: dataform.ActionConfig.ITarget[] = [];
      dependencies.forEach((dependency: string | object) => {
        try {
          dependencyTargets.push(resolvableAsActionConfigTarget(dependency));
        } catch (e) {
          this.session.compileError(e, resolvedFileName);
        }
      });
      config.dependencyTargets = dependencyTargets;
    }
    delete config.dependencies;
  }

  /**
   * Normalizes legacy inline assertion fields (`database` -> `project`, `schema` -> `dataset`,
   * string `uniqueKey` / `nonNull`, and `string[][]` `uniqueKeys`) on a shallow copy of
   * `assertionsConfig`.
   */
  protected normalizeInlineAssertionsConfig(
    assertionsConfig: dataform.ActionConfig.ITableAssertionsConfig | ILegacyTableAssertions,
    fileName?: string,
  ): dataform.ActionConfig.ITableAssertionsConfig {
    const normalized = LegacyConfigConverter.normalizeInlineAssertions(assertionsConfig);
    this.resolveLegacyInlineAssertionsAliases(normalized, fileName);
    return normalized as dataform.ActionConfig.ITableAssertionsConfig;
  }

  /**
   * Normalizes the legacy field aliases (`database` -> `project` and `schema` -> `dataset`) and
   * legacy field shapes of the inline `assertions` block of `config`, replacing the block with a
   * normalized copy. Only for actions that support inline assertions.
   */
  protected normalizeLegacyConfigInlineAssertions(config: Record<string, any>, fileName?: string) {
    if (!config?.assertions) {
      return;
    }
    config.assertions = this.normalizeInlineAssertionsConfig(
      config.assertions,
      legacyConfigFileName(config, fileName),
    );
  }

  /**
   * Moves the value of `legacyKey` to `modernKey` on `config` in place, reporting a compile error
   * if both keys are present. The check is on presence rather than truthiness, so an empty value
   * under either key still counts as specified.
   */
  protected resolveLegacyAlias(
    config: Record<string, any>,
    legacyKey: string,
    modernKey: string,
    fileName?: string,
    keyPrefix = "",
  ) {
    if (config[legacyKey] !== undefined) {
      if (config[modernKey] !== undefined) {
        this.session?.compileError(
          new Error(
            legacyAliasConflictMessage(`${keyPrefix}${legacyKey}`, `${keyPrefix}${modernKey}`),
          ),
          fileName,
        );
      } else {
        config[modernKey] = config[legacyKey];
      }
      delete config[legacyKey];
    }
  }

  private resolveLegacyInlineAssertionsAliases(
    assertionsConfig: Record<string, any>,
    fileName?: string,
  ) {
    this.resolveLegacyAlias(assertionsConfig, "database", "project", fileName, "assertions.");
    this.resolveLegacyAlias(assertionsConfig, "schema", "dataset", fileName, "assertions.");
  }

  /**
   * Validates an action target.
   *
   * All checks only apply to values set explicitly on the action (in its config, or through
   * `.database()` / `.schema()`). Defaults from workflow settings (`defaultProject`,
   * `defaultDataset`, `defaultAssertionDataset`) are not checked here, so projects that compiled
   * with a '.' in those settings keep compiling.
   *
   * Errors are always reported against the resolved target.
   */
  private validateTarget(
    targetFromConfig: dataform.Target,
    target: dataform.Target,
    fileName: string,
    fields: TargetField[] = ["name", "schema", "database"],
  ) {
    if (fields.includes("name") && (targetFromConfig.name || "").includes(".")) {
      this.session.compileError(
        new Error("Action target names cannot include '.'"),
        fileName,
        target,
      );
    }
    if (
      fields.includes("schema") &&
      !this.isLakehouseTarget &&
      (targetFromConfig.schema || "").includes(".")
    ) {
      this.session.compileError(
        new Error("Action target datasets cannot include '.'"),
        fileName,
        target,
      );
    }
    if (!fields.includes("database")) {
      return;
    }
    const project = targetFromConfig.database || "";
    if (hasInvalidProjectColonUsage(project)) {
      this.session.compileError(
        new Error(
          "Action target projects with ':' must follow '<domain>:<project>' with non-empty segments",
        ),
        fileName,
        target,
      );
      return;
    }
    if (stripProjectDomainPrefix(project).includes(".")) {
      this.session.compileError(
        new Error("Action target projects cannot include '.'"),
        fileName,
        target,
      );
    }
  }
}

export function checkConfigAdditionalOptionsOverlap(
  config: dataform.ActionConfig.TableConfig | dataform.ActionConfig.IncrementalTableConfig,
  session: Session,
) {
  const target = dataform.Target.create({
    database: config.project,
    schema: config.dataset,
    name: config.name,
  });
  if (config.partitionExpirationDays && config.additionalOptions.partition_expiration_days) {
    session.compileError(
      `partitionExpirationDays has been declared twice`,
      config.filename,
      target,
    );
  }
  if (config.requirePartitionFilter && config.additionalOptions.require_partition_filter) {
    session.compileError(`requirePartitionFilter has been declared twice`, config.filename, target);
  }
}

/**
 * @hidden
 * @deprecated
 * Use core.proto config options instead.
 */
export interface INamedConfig {
  /**
   * The type of the action.
   *
   * @hidden
   */
  type?: string;

  /**
   * The name of the action.
   *
   * @hidden
   */
  name?: string;
}

/**
 * @hidden
 * @deprecated
 * Use core.proto config options instead.
 */
export interface IActionConfig {
  /**
   * A list of user-defined tags with which the action should be labeled.
   */
  tags?: string[];

  /**
   * Dependencies of the action.
   *
   * @hidden
   */
  dependencies?: Resolvable | Resolvable[];

  /**
   * If set to true, this action will not be executed. However, the action may still be depended upon.
   * Useful for temporarily turning off broken actions.
   */
  disabled?: boolean;
}

/**
 * @hidden
 * @deprecated
 * Use core.proto config options instead.
 */
export interface ITargetableConfig {
  /**
   * The database in which the output of this action should be created.
   */
  database?: string;

  /**
   * The schema in which the output of this action should be created.
   */
  schema?: string;
}

/**
 * @hidden
 * @deprecated
 * Use core.proto config options instead.
 */
export interface IDependenciesConfig {
  /**
   * One or more explicit dependencies for this action. Dependency actions will run before dependent actions.
   * Typically this would remain unset, because most dependencies are declared as a by-product of using the `ref` function.
   */
  dependencies?: Resolvable | Resolvable[];

  /**
   * Declares whether or not this action is hermetic. An action is hermetic if all of its dependencies are explicitly
   * declared.
   *
   * If this action depends on data from a source which has not been declared as a dependency, then `hermetic`
   * should be explicitly set to `false`. Otherwise, if this action only depends on data from explicitly-declared
   * dependencies, then it should be set to `true`.
   */
  hermetic?: boolean;

  /**
   * If this flag is set to true, assertions dependent upon any of the dependencies are added as dependencies as well.
   */
  dependOnDependencyAssertions?: boolean;
}

/**
 * @hidden
 * @deprecated
 * Use core.proto config options instead.
 */
export interface IDocumentableConfig {
  /**
   * A description of columns within the dataset.
   */
  columns?: IColumnsDescriptor;

  /**
   * A description of the dataset.
   */
  description?: string;
}

/**
 * @hidden
 * @deprecated
 * This is no longer needed other than for legacy backwards compatibility purposes, as tables are
 * now configured in separate actions.
 */
export type TableType = (typeof TableType)[number];

/**
 * @hidden
 * @deprecated
 * This is no longer needed other than for legacy backwards compatibility purposes, as tables are
 * now configured in separate actions.
 */
export const TableType = ["table", "view", "incremental"] as const;

/**
 * @hidden
 * @deprecated
 * These options are only here to preserve backwards compatibility of legacy config options.
 * consider breaking backwards compatability of this in v4.
 */
export interface ILegacyTableConfig
  extends IActionConfig, IDependenciesConfig, IDocumentableConfig, INamedConfig, ITargetableConfig {
  type?: TableType;
  protected?: boolean;
  bigquery?: ILegacyBigQueryOptions;
  assertions?: ILegacyTableAssertions;
  uniqueKey?: string[];
  materialized?: boolean;
  lakehouse?: dataform.ActionConfig.ILakehouseConfig;
  alias?: string;
  terminal?: boolean;
}

/**
 * @hidden
 * @deprecated
 * These options are only here to preserve backwards compatibility of legacy config options.
 * consider breaking backwards compatability of this in v4.
 */
export interface ILegacyBigQueryOptions {
  partitionBy?: string;
  clusterBy?: string[];
  updatePartitionFilter?: string;
  labels?: { [name: string]: string };
  partitionExpirationDays?: number;
  requirePartitionFilter?: boolean;
  additionalOptions?: { [name: string]: string };
  iceberg?: {
    fileFormat?: string;
    tableFormat?: string;
    connection?: string;
    bucketName?: string;
    tableFolderRoot?: string;
    tableFolderSubpath?: string;
  };
  incrementalPredicates?: string[];
}

/**
 * @hidden
 * @deprecated
 * These options are only here to preserve backwards compatibility of legacy config options.
 * consider breaking backwards compatability of this in v4.
 */
export interface ILegacyTableAssertions {
  uniqueKey?: string | string[];
  uniqueKeys?: string[][];
  nonNull?: string | string[];
  rowConditions?: string[];
  schema?: string;
  database?: string;
}

export class LegacyConfigConverter {
  // This is a workaround to make bigquery options output empty fields with the same behaviour as
  // they did previously.
  public static legacyConvertBigQueryOptions(
    bigquery: dataform.IBigQueryOptions,
  ): dataform.IBigQueryOptions {
    let bigqueryFiltered: dataform.IBigQueryOptions = {};
    Object.entries(bigquery).forEach(([key, value]) => {
      if (Array.isArray(value) && value.length === 0) {
        return;
      } else if (typeof value === "object" && Object.entries(value).length === 0) {
        return;
      }
      if (value) {
        bigqueryFiltered = {
          ...bigqueryFiltered,
          [key]: value,
        };
      }
    });
    return bigqueryFiltered;
  }

  public static normalizeInlineAssertions<T extends Record<string, any>>(assertions: T): T {
    // Shallow-clone before in-place coercions so we don't mutate a caller-shared object.
    const normalized: any = { ...assertions };
    if (typeof normalized.uniqueKey === "string") {
      normalized.uniqueKey = [normalized.uniqueKey];
    }
    if (Array.isArray(normalized.uniqueKeys)) {
      normalized.uniqueKeys = normalized.uniqueKeys.map((uniqueKey: any) =>
        Array.isArray(uniqueKey)
          ? dataform.ActionConfig.TableAssertionsConfig.UniqueKey.create({ uniqueKey })
          : uniqueKey,
      );
    }
    if (typeof normalized.nonNull === "string") {
      normalized.nonNull = [normalized.nonNull];
    }
    return normalized;
  }

  public static insertLegacyBigQueryOptionsToConfigProto<T extends ILegacyTableConfig>(
    unverifiedConfig: T,
  ): T {
    // Type `any` is used here to facilitate the type hacking for legacy compatibility.
    const legacyConfig: any = unverifiedConfig;
    if (!legacyConfig?.bigquery) {
      return legacyConfig;
    }
    // Shallow-clone before the delete-loop below so we don't mutate a caller-shared object.
    legacyConfig.bigquery = { ...legacyConfig.bigquery };
    if (!!legacyConfig.bigquery.partitionBy) {
      legacyConfig.partitionBy = legacyConfig.bigquery.partitionBy;
      delete legacyConfig.bigquery.partitionBy;
    }
    if (!!legacyConfig.bigquery.clusterBy) {
      legacyConfig.clusterBy = legacyConfig.bigquery.clusterBy;
      delete legacyConfig.bigquery.clusterBy;
    }
    if (!!legacyConfig.bigquery.updatePartitionFilter) {
      legacyConfig.updatePartitionFilter = legacyConfig.bigquery.updatePartitionFilter;
      delete legacyConfig.bigquery.updatePartitionFilter;
    }
    if (!!legacyConfig.bigquery.labels) {
      legacyConfig.labels = legacyConfig.bigquery.labels;
      delete legacyConfig.bigquery.labels;
    }
    if (!!legacyConfig.bigquery.partitionExpirationDays) {
      legacyConfig.partitionExpirationDays = legacyConfig.bigquery.partitionExpirationDays;
      delete legacyConfig.bigquery.partitionExpirationDays;
    }
    if (!!legacyConfig.bigquery.requirePartitionFilter) {
      legacyConfig.requirePartitionFilter = legacyConfig.bigquery.requirePartitionFilter;
      delete legacyConfig.bigquery.requirePartitionFilter;
    }
    if (!!legacyConfig.bigquery.additionalOptions) {
      legacyConfig.additionalOptions = legacyConfig.bigquery.additionalOptions;
      delete legacyConfig.bigquery.additionalOptions;
    }
    if (!!legacyConfig.bigquery.iceberg) {
      legacyConfig.iceberg = legacyConfig.bigquery.iceberg;
      delete legacyConfig.bigquery.iceberg;
    }
    if (!!legacyConfig.bigquery.incrementalPredicates) {
      legacyConfig.incrementalPredicates = legacyConfig.bigquery.incrementalPredicates;
      delete legacyConfig.bigquery.incrementalPredicates;
    }
    // To prevent skipping throwing an error when there are additional, unused fields, only delete
    // the legacy bigquery object if there are no more fields left on it.
    if (Object.keys(legacyConfig.bigquery).length === 0) {
      delete legacyConfig.bigquery;
    }
    return legacyConfig;
  }
}
