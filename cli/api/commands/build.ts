import { prune } from "df/cli/api/commands/prune";
import { state } from "df/cli/api/commands/state";
import * as dbadapters from "df/cli/api/dbadapters";
import { ExecutionSql } from "df/cli/api/dbadapters/execution_sql";
import { targetIdentityKey } from "df/cli/api/utils/targets";
import { targetStringifier } from "df/core/targets";
import * as utils from "df/core/utils";
import { dataform } from "df/protos/ts";

function collectTargetAliases(
  compiledGraph: dataform.ICompiledGraph,
): Map<string, dataform.ITargetAlias> {
  const aliasesByTarget = new Map<string, dataform.ITargetAlias>();
  const aliasedActions: Array<{ target?: dataform.ITarget | null; alias?: string | null }> = [
    ...(compiledGraph.tables || []),
    ...(compiledGraph.operations || []),
    ...(compiledGraph.assertions || []),
    ...(compiledGraph.declarations || []),
    ...(compiledGraph.notebooks || []),
    ...(compiledGraph.dataPreparations || []),
  ];
  for (const action of aliasedActions) {
    if (action?.target && action.alias) {
      aliasesByTarget.set(targetIdentityKey(action.target), {
        target: action.target,
        alias: action.alias,
      });
    }
  }
  return aliasesByTarget;
}

/**
 * Sets `indirectDependencyTargets` on each action: the closest actions in the run that it depends
 * on through actions that are not in the run (not selected, or never run by the CLI).
 */
function setIndirectDependencyTargets(
  actions: dataform.IExecutionAction[],
  compiledGraph: dataform.ICompiledGraph,
) {
  const compiledActions: dataform.IOperation[] = [].concat(
    compiledGraph.tables || [],
    compiledGraph.operations || [],
    compiledGraph.assertions || [],
    compiledGraph.notebooks || [],
    compiledGraph.dataPreparations || [],
    compiledGraph.propertyGraphs || [],
  );
  const compiledActionsByKey = new Map(
    compiledActions.map((action) => [targetIdentityKey(action.target), action]),
  );
  const keysInRun = new Set(actions.map((action) => targetIdentityKey(action.target)));

  for (const action of actions) {
    action.indirectDependencyTargets = [];
    const visitedKeys = new Set((action.dependencyTargets || []).map(targetIdentityKey));
    const keysToExpand = [...visitedKeys].filter((key) => !keysInRun.has(key));
    while (keysToExpand.length > 0) {
      const dependencies = compiledActionsByKey.get(keysToExpand.pop())?.dependencyTargets || [];
      for (const dependency of dependencies) {
        const key = targetIdentityKey(dependency);
        if (!visitedKeys.has(key)) {
          visitedKeys.add(key);
          if (keysInRun.has(key)) {
            action.indirectDependencyTargets.push(dependency);
          } else {
            keysToExpand.push(key);
          }
        }
      }
    }
  }
}

export async function build(
  compiledGraph: dataform.ICompiledGraph,
  runConfig: dataform.IRunConfig,
  dbadapter: dbadapters.IDbAdapter,
) {
  // Collect aliases before pruning so JiT actions still see aliases for upstream dependencies
  // omitted when running without --include-deps.
  const aliasesByTarget = collectTargetAliases(compiledGraph);
  const prunedGraph = prune(compiledGraph, runConfig);

  const allInvolvedTargets = new Set<string>(
    prunedGraph.tables.map((table) => targetStringifier.stringify(table.target)),
  );

  const executionGraph = new Builder(
    prunedGraph,
    runConfig,
    await state(
      dbadapter,
      Array.from(allInvolvedTargets).map((target) => targetStringifier.parse(target)),
    ),
    aliasesByTarget,
  ).build();
  setIndirectDependencyTargets(executionGraph.actions, compiledGraph);
  return executionGraph;
}

export class Builder {
  private readonly executionSql: ExecutionSql;
  private readonly aliasesByTarget: Map<string, dataform.ITargetAlias>;

  constructor(
    private readonly prunedGraph: dataform.ICompiledGraph,
    private readonly runConfig: dataform.IRunConfig,
    private readonly warehouseState: dataform.IWarehouseState,
    aliasesByTarget?: Map<string, dataform.ITargetAlias>,
  ) {
    this.executionSql = new ExecutionSql(
      prunedGraph.projectConfig,
      prunedGraph.dataformCoreVersion || "1.0.0",
    );
    this.aliasesByTarget = aliasesByTarget || collectTargetAliases(prunedGraph);
    prunedGraph.tables.forEach(utils.setOrValidateTableEnumType);
  }

  public build(): dataform.ExecutionGraph {
    if (utils.graphHasErrors(this.prunedGraph)) {
      throw new Error(`Project has unresolved compilation or validation errors.`);
    }

    const tableMetadataByTarget = new Map<string, dataform.ITableMetadata>();

    this.warehouseState.tables.forEach((tableState) => {
      tableMetadataByTarget.set(targetIdentityKey(tableState.target), tableState);
    });

    const actions: dataform.IExecutionAction[] = [].concat(
      this.prunedGraph.tables.map((t) =>
        this.buildTable(t, tableMetadataByTarget.get(targetIdentityKey(t.target)), this.runConfig),
      ),
      this.prunedGraph.operations.map((o) => this.buildOperation(o)),
      this.prunedGraph.assertions.map((a) => this.buildAssertion(a)),
      this.prunedGraph.propertyGraphs.map((g) => this.buildPropertyGraph(g)),
    );
    const targetAliasesByKey = new Map<string, dataform.ITargetAlias>();
    for (const action of actions) {
      for (const target of [action.target, ...(action.dependencyTargets || [])]) {
        if (!target) {
          continue;
        }
        const key = targetIdentityKey(target);
        const entry = this.aliasesByTarget.get(key);
        if (entry) {
          targetAliasesByKey.set(key, entry);
        }
      }
    }
    const targetAliases = Array.from(targetAliasesByKey.values());
    return dataform.ExecutionGraph.create({
      projectConfig: this.prunedGraph.projectConfig,
      runConfig: this.runConfig,
      warehouseState: this.warehouseState,
      declarationTargets: this.prunedGraph.declarations.map((declaration) => declaration.target),
      actions,
      jitData: this.prunedGraph.jitData,
      ...(targetAliases.length > 0 ? { targetAliases } : {}),
    });
  }

  private buildTable(
    table: dataform.ITable,
    tableMetadata: dataform.ITableMetadata,
    runConfig: dataform.IRunConfig,
  ) {
    return {
      ...this.toPartialExecutionAction(table),
      type: "table",
      tableType: utils.tableTypeEnumToString(table.enumType),
      ...(table.materialized ? { materialized: true } : {}),
      tasks: this.executionSql.createTableTasks(table, runConfig, tableMetadata),
      hermeticity: table.hermeticity || dataform.ActionHermeticity.HERMETIC,
      ...(table.onSchemaChange ? { onSchemaChange: table.onSchemaChange } : {}),
    };
  }

  private buildOperation(operation: dataform.IOperation) {
    return {
      ...this.toPartialExecutionAction(operation),
      type: "operation",
      tasks: this.executionSql.createOperationTasks(operation),
      hermeticity: operation.hermeticity || dataform.ActionHermeticity.NON_HERMETIC,
      hasOutput: !!operation.hasOutput,
    };
  }

  private buildAssertion(assertion: dataform.IAssertion) {
    return {
      ...this.toPartialExecutionAction(assertion),
      type: "assertion",
      tasks: this.executionSql.createAssertionTasks(assertion),
      hermeticity: assertion.hermeticity || dataform.ActionHermeticity.HERMETIC,
    };
  }

  private buildPropertyGraph(propertyGraph: dataform.IPropertyGraph) {
    return {
      ...this.toPartialExecutionAction(propertyGraph),
      type: "propertyGraph",
      tasks: this.executionSql.createPropertyGraphTasks(propertyGraph),
    };
  }

  private toPartialExecutionAction(
    action: dataform.ITable | dataform.IOperation | dataform.IAssertion | dataform.IPropertyGraph,
  ) {
    const jitCode = "jitCode" in action ? action.jitCode : undefined;
    const actionDescriptor = "actionDescriptor" in action ? action.actionDescriptor : undefined;
    const disabled = !!action.disabled;
    const executionAction = dataform.ExecutionAction.create({
      target: action.target,
      fileName: action.fileName,
      dependencyTargets: action.dependencyTargets,
      actionDescriptor,
    });
    if (jitCode && !disabled) {
      executionAction.jitCode = jitCode;
    }
    return executionAction;
  }
}
