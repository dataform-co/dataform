import yargs from "yargs";

import { build, credentials, run, test } from "df/cli/api";
import { compileForRun } from "df/cli/api/commands/compile";
import { findUnmatchedSelectors } from "df/cli/api/commands/prune";
import { checkJobLabelLimit } from "df/cli/api/commands/run";
import { BigQueryDbAdapter } from "df/cli/api/dbadapters/bigquery";
import { LineageEmitter } from "df/cli/api/lineage/emitter";
import { createLineageEmitter as createLineageEmitterFromFactory } from "df/cli/api/lineage/emitter_factory";
import { prettyJsonStringify } from "df/cli/api/utils";
import { buildDryRunValidationQueries } from "df/cli/api/utils/dry_run_validation";
import { targetIdentityKey } from "df/cli/api/utils/targets";
import {
  buildOnlyOption,
  dryRunOption,
  executionTimeoutOption,
  fullRefreshOption,
  IRunArgs,
  overrideProtectedOption,
  runOptions,
  runTestsOption,
  tagsOption,
} from "df/cli/commands/run_options";
import { actionsOption, assertProjectDirExists, projectDirOption } from "df/cli/common_options";
import {
  Logger,
  print,
  printCompiledGraphErrors,
  printError,
  printExecutedAction,
  printExecutionGraph,
  printTestResult,
  printUnmatchedSelectorWarnings,
  printWarning,
} from "df/cli/console";
import { ProjectConfigOptions } from "df/cli/project_config_options";
import { setSignalHandler } from "df/cli/signals";
import {
  actuallyResolve,
  compiledGraphHasErrors,
  warnAboutSetDatasetIdWithoutLocation,
} from "df/cli/util";
import { ICommand } from "df/cli/yargswrapper";
import { targetAsReadableString, targetStringifier } from "df/core/targets";
import { dataform } from "df/protos/ts";

// Maximum time to wait for outstanding lineage emissions to complete before
// `dataform run` returns. Lineage emission is fail-open — if we don't drain
// within this window, in-flight requests are abandoned and the run status is
// unaffected.
const LINEAGE_DRAIN_TIMEOUT_MS = 15_000;

/** Returns the `targetIdentityKey`s of targets that already exist in the warehouse as tables. */
function getExistingTableTargets(executionGraph: dataform.IExecutionGraph): Set<string> {
  return new Set(
    (executionGraph.warehouseState?.tables ?? [])
      .filter((table) => table.target && table.type === dataform.TableMetadata.Type.TABLE)
      .map((table) => targetIdentityKey(table.target!)),
  );
}

/** Returns the `targetIdentityKey`s of the compiled tables that are marked as protected. */
function getProtectedTargets(compiledTables: dataform.ITable[]): Set<string> {
  return new Set(
    compiledTables
      .filter((table) => table.protected && table.target)
      .map((table) => targetIdentityKey(table.target!)),
  );
}

export function warnAboutOverrideProtectedFullRefresh(
  executionGraph: dataform.IExecutionGraph,
  compiledTables: dataform.ITable[] = [],
) {
  const existingTableTargets = getExistingTableTargets(executionGraph);

  const incrementalActions = (executionGraph.actions ?? []).filter(
    (action) =>
      action.type === "table" &&
      action.tableType === "incremental" &&
      ((action.tasks?.length ?? 0) > 0 || !!action.jitCode) &&
      !!action.target &&
      existingTableTargets.has(targetIdentityKey(action.target)),
  );
  if (incrementalActions.length === 0) {
    return;
  }

  const protectedTargets = getProtectedTargets(compiledTables);

  const affectedTables = incrementalActions
    .filter((action) => action.target && protectedTargets.has(targetIdentityKey(action.target)))
    .map((action) => {
      const name = targetAsReadableString(action.target!);
      return `  ${name}`;
    });
  if (affectedTables.length === 0) {
    return;
  }

  printWarning(
    `Warning: --${fullRefreshOption.name} and --${overrideProtectedOption.name} are both set. ` +
      `The following protected incremental tables will be dropped and recreated: \n${affectedTables.join("\n")}`,
  );
}

function createLineageEmitter(
  argv: yargs.Arguments<IRunArgs>,
  executionGraph: dataform.IExecutionGraph,
  readCredentials: dataform.IBigQuery | undefined,
  location?: string,
): LineageEmitter | undefined {
  return createLineageEmitterFromFactory({
    cliEmitLineage: argv.emitLineage,
    workflowLineageEnabled: executionGraph.projectConfig?.lineageEnabled ?? undefined,
    dryRun: !!argv.dryRun,
    projectDir: argv.projectDir || process.cwd(),
    readCredentials,
    location,
  });
}

/**
 * Returns the `targetIdentityKey`s of incremental table actions that update an existing table
 * rather than (re)creating it, matching `ExecutionSql.shouldWriteIncrementally`.
 */
export function getIncrementallyUpdatedTargets(
  executionGraph: dataform.IExecutionGraph,
  compiledTables: dataform.ITable[] = [],
): Set<string> {
  const isFullRefresh = Boolean(executionGraph.runConfig?.fullRefresh);
  const overrideProtected = Boolean(executionGraph.runConfig?.overrideProtected);
  if (isFullRefresh && overrideProtected) {
    return new Set();
  }

  const existingTableTargets = getExistingTableTargets(executionGraph);
  const protectedTargets = isFullRefresh ? getProtectedTargets(compiledTables) : undefined;

  const updatedTargets = new Set<string>();
  for (const action of executionGraph.actions ?? []) {
    if (action.type !== "table" || action.tableType !== "incremental" || !action.target) {
      continue;
    }
    const targetKey = targetIdentityKey(action.target);
    if (!existingTableTargets.has(targetKey)) {
      continue;
    }
    if (!isFullRefresh || protectedTargets!.has(targetKey)) {
      updatedTargets.add(targetKey);
    }
  }
  return updatedTargets;
}

export function createExecutedGraphPrinter(
  actionsByTarget: ReadonlyMap<string, dataform.IExecutionAction>,
  dryRun?: boolean,
  incrementallyUpdatedTargets: ReadonlySet<string> = new Set(),
): (executedGraph: dataform.IRunResult) => void {
  const alreadyPrintedActions = new Set<string>();
  return (executedGraph: dataform.IRunResult) => {
    for (const executedAction of executedGraph.actions || []) {
      if (
        executedAction.status === dataform.ActionResult.ExecutionStatus.RUNNING ||
        !executedAction.target
      ) {
        continue;
      }
      // Two different keys are used for the same target on purpose:
      // - `targetKey` is the full stringified target, matching the keys of `actionsByTarget`.
      // - `incrementallyUpdatedTargets` is keyed by `targetIdentityKey`, which ignores
      //   `targetType` so that action targets match the ones built from warehouse state.
      const targetKey = targetStringifier.stringify(executedAction.target);
      if (alreadyPrintedActions.has(targetKey)) {
        continue;
      }
      printExecutedAction(
        executedAction,
        actionsByTarget.get(targetKey),
        dryRun,
        incrementallyUpdatedTargets.has(targetIdentityKey(executedAction.target)),
      );
      alreadyPrintedActions.add(targetKey);
    }
  };
}

export const runCommand: ICommand<IRunArgs> = {
  format: `run [${projectDirOption.name}]`,
  description: "Run the dataform project.",
  positionalOptions: [projectDirOption],
  check: [assertProjectDirExists],
  options: runOptions,
  processFn: async (argv) => {
    const logger = new Logger(!argv.json);

    if (argv.buildOnly && argv.dryRun) {
      printWarning(
        `Note: --${dryRunOption.name} is ignored because --${buildOnlyOption.name} is set`,
      );
    }

    if (argv.buildOnly && argv.runTests) {
      printWarning(
        `Note: --${runTestsOption.name} is ignored because --${buildOnlyOption.name} is set`,
      );
    }

    if (argv.timeout != null && argv.executionTimeout == null) {
      printWarning(
        "Note: --timeout only bounds project compilation. " +
          "For a whole-run wall-clock deadline, use --execution-timeout.\n",
      );
    }
    logger.log("Compiling...\n");
    // dataformCoreVersion projects are compiled in a temporary directory with the pinned
    // @dataform/core, and JiT compilation must use the same directory. It is removed when the
    // process exits (see createTemporaryDirectory and handleTerminationSignals).
    const { compiledGraph, environment } = await compileForRun({
      projectDir: argv.projectDir,
      projectConfigOverride: ProjectConfigOptions.constructProjectConfigOverride(argv),
      timeoutMillis: argv.timeout || undefined,
    });
    if (compiledGraphHasErrors(compiledGraph)) {
      printCompiledGraphErrors(compiledGraph.graphErrors);
      return 1;
    }
    logger.success("Compiled successfully.\n");
    const hasSelector =
      (argv.actions?.length ?? 0) > 0 || (argv.tags?.length ?? 0) > 0 || !!argv.filter;
    if (hasSelector) {
      // Selector entries that matched nothing are reported on stderr, keeping --json valid. This
      // runs before credentials are read or BigQuery is contacted, so a failure there can't hide it.
      printUnmatchedSelectorWarnings(
        findUnmatchedSelectors(compiledGraph, { actions: argv.actions, tags: argv.tags }),
        { actions: actionsOption.name, tags: tagsOption.name },
      );
    }
    const readCredentials = credentials.read(actuallyResolve(argv.projectDir, argv.credentials));
    const defaultLocation = compiledGraph.projectConfig?.defaultLocation ?? undefined;
    if (
      defaultLocation &&
      readCredentials.location &&
      defaultLocation.toLowerCase() !== readCredentials.location.toLowerCase()
    ) {
      printWarning(
        `Warning: defaultLocation "${defaultLocation}" in the project config differs from ` +
          `location "${readCredentials.location}" in the credentials file. BigQuery jobs and ` +
          `new datasets will use "${defaultLocation}".\n`,
      );
    }
    const location = defaultLocation || readCredentials.location || undefined;

    const dbadapter = new BigQueryDbAdapter(readCredentials);
    const executionGraph = await build(
      compiledGraph,
      {
        fullRefresh: argv.fullRefresh,
        overrideProtected: argv.overrideProtected,
        actions: argv.actions,
        includeDependencies: argv.includeDeps,
        includeDependents: argv.includeDependents,
        tags: argv.tags,
        filter: argv.filter,
        timeoutMillis: argv.executionTimeout || undefined,
        jitTimeoutMillis: argv.jitTimeout || undefined,
      },
      dbadapter,
    );

    // BigQuery rejects jobs with more than 64 labels, so check before anything runs.
    const jobLabelLimitError = checkJobLabelLimit(
      executionGraph.actions,
      argv.runTests ? compiledGraph.tests : [],
      argv.jobLabels,
    );
    if (jobLabelLimitError) {
      printError(jobLabelLimitError);
      return 1;
    }

    if (argv.fullRefresh && argv.overrideProtected) {
      warnAboutOverrideProtectedFullRefresh(executionGraph, compiledGraph.tables);
    }

    if (argv.buildOnly) {
      if (executionGraph.actions.some((action) => !!action.jitCode)) {
        printWarning(`Note: with --${buildOnlyOption.name}, JiT actions are not compiled`);
      }
      printExecutionGraph(executionGraph, argv.json);
      return 0;
    }

    if (argv.runTests) {
      logger.log(`Running ${compiledGraph.tests.length} unit tests...\n`);
      const testResults = await test(dbadapter, compiledGraph.tests, argv.jobLabels);
      if (!argv.json) {
        testResults.forEach((testResult) => printTestResult(testResult));
      } else {
        testResults
          .filter((testResult) => !testResult.successful)
          .forEach((testResult) => {
            printError(`${testResult.name}: failed`);
            testResult.messages?.forEach((message) => printError(message, 1));
          });
      }
      if (testResults.some((testResult) => !testResult.successful)) {
        printError("\nUnit tests did not pass; aborting run.");
        return 1;
      }
      logger.success("Unit tests completed successfully.\n");
    }

    let bigqueryOptions: {} = {
      actionRetryLimit: argv.actionRetryLimit,
    };
    if (argv.dryRun) {
      bigqueryOptions = { ...bigqueryOptions, dryRun: argv.dryRun };
    }
    if (argv.jobPrefix) {
      bigqueryOptions = { ...bigqueryOptions, jobPrefix: argv.jobPrefix };
    }
    if (argv.jobLabels) {
      bigqueryOptions = { ...bigqueryOptions, labels: argv.jobLabels };
    }

    const actionsByTarget = new Map<string, dataform.IExecutionAction>();
    executionGraph.actions.forEach((action) => {
      if (action.target) {
        actionsByTarget.set(targetStringifier.stringify(action.target), action);
      }
    });

    if (actionsByTarget.size === 0) {
      if (argv.json) {
        print(
          prettyJsonStringify({
            status: dataform.RunResult.ExecutionStatus.SUCCESSFUL,
            actions: [],
          }),
        );
      } else {
        logger.log("No actions to run.\n");
      }
      return 0;
    }

    if (argv.dryRun) {
      logger.log("Dry running (no changes to the warehouse will be applied)...");
    } else {
      logger.log("Running...\n");
    }

    const lineageEmitter = createLineageEmitter(
      argv,
      executionGraph,
      readCredentials,
      defaultLocation,
    );

    const runner = run(dbadapter, executionGraph, {
      projectDir: environment.projectDir,
      expectedCoreVersion: compiledGraph.dataformCoreVersion || undefined,
      bigquery: bigqueryOptions,
      lineageEmitter,
      dryRunValidationQueries: argv.dryRun
        ? buildDryRunValidationQueries(compiledGraph)
        : undefined,
    });
    // The first Ctrl+C cancels the run gracefully; a second one exits immediately.
    setSignalHandler("SIGINT", () => runner.cancel());

    const incrementallyUpdatedTargets = getIncrementallyUpdatedTargets(
      executionGraph,
      compiledGraph.tables,
    );
    const printExecutedGraph = createExecutedGraphPrinter(
      actionsByTarget,
      argv.dryRun,
      incrementallyUpdatedTargets,
    );

    if (!argv.json) {
      runner.onChange(printExecutedGraph);
    }
    const runResult = await runner.result();
    if (lineageEmitter) {
      await lineageEmitter.drain(LINEAGE_DRAIN_TIMEOUT_MS);
    }
    if (argv.json) {
      print(prettyJsonStringify(runResult));
    } else {
      printExecutedGraph(runResult);
    }
    warnAboutSetDatasetIdWithoutLocation(executionGraph.actions, location);
    if (runResult.status === dataform.RunResult.ExecutionStatus.TIMED_OUT) {
      const executionTimeoutMillis = argv.executionTimeout;
      const suffix = executionTimeoutMillis
        ? ` after ${executionTimeoutMillis / 1000} seconds (--${executionTimeoutOption.name})`
        : "";
      printError(`Run timed out${suffix}.`);
    } else if (runResult.status === dataform.RunResult.ExecutionStatus.CANCELLED) {
      printError("Run cancelled.");
    }
    return runResult.status === dataform.RunResult.ExecutionStatus.SUCCESSFUL ? 0 : 1;
  },
};
