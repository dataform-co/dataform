import { prune } from "df/cli/api/commands/prune";
import { state } from "df/cli/api/commands/state";
import * as dbadapters from "df/cli/api/dbadapters";
import { ExecutionSql } from "df/cli/api/dbadapters/execution_sql";
import { targetIdentityKey } from "df/cli/api/utils/targets";
import { targetStringifier } from "df/core/targets";
import * as utils from "df/core/utils";
import { dataform } from "df/protos/ts";

export async function build(
  compiledGraph: dataform.ICompiledGraph,
  runConfig: dataform.IRunConfig,
  dbadapter: dbadapters.IDbAdapter,
) {
  const prunedGraph = prune(compiledGraph, runConfig);

  const allInvolvedTargets = new Set<string>(
    prunedGraph.tables.map((table) => targetStringifier.stringify(table.target)),
  );

  return new Builder(
    prunedGraph,
    runConfig,
    await state(
      dbadapter,
      Array.from(allInvolvedTargets).map((target) => targetStringifier.parse(target)),
    ),
  ).build();
}

export class Builder {
  private readonly executionSql: ExecutionSql;

  constructor(
    private readonly prunedGraph: dataform.ICompiledGraph,
    private readonly runConfig: dataform.IRunConfig,
    private readonly warehouseState: dataform.IWarehouseState,
  ) {
    this.executionSql = new ExecutionSql(
      prunedGraph.projectConfig,
      prunedGraph.dataformCoreVersion || "1.0.0",
    );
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
    return dataform.ExecutionGraph.create({
      projectConfig: this.prunedGraph.projectConfig,
      runConfig: this.runConfig,
      warehouseState: this.warehouseState,
      declarationTargets: this.prunedGraph.declarations.map((declaration) => declaration.target),
      actions,
      jitData: this.prunedGraph.jitData,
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
