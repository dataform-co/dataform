import * as readlineSync from "readline-sync";

import { IInitResult } from "df/cli/api/commands/init";
import { DELETE_TABLE_TASK_TYPE } from "df/cli/api/commands/target_type";
import { prettyJsonStringify } from "df/cli/api/utils";
import { targetIdentityKey } from "df/cli/api/utils/targets";
import { mermaidRepresentation, mermaidSizeWarning } from "df/cli/mermaid";
import {
  formatBytesInHumanReadableFormat,
  formatDatasetWarehouseState,
  formatExecutionSuffix,
  tableTypeLabel,
} from "df/cli/util";
import { setOrValidateTableEnumType, tableTypeEnumToString } from "df/core/utils";
import { dataform } from "df/protos/ts";

// Support disabling colors in CLI output by using informal standard from https://no-color.org/
// NO_COLOR=1, NO_COLOR=true, NO_COLOR=yes
const noColor =
  process.env.NO_COLOR && ["1", "true", "yes"].includes(process.env.NO_COLOR.toLowerCase());

const ansiColorCodes = Object.freeze({
  red: 91,
  green: 32,
  yellow: 93,
  cyan: 36,
});

function output(text: string, ansiColorCode: number): string {
  if (noColor) {
    return text;
  }

  // Uses ANSI escape color codes.
  // https://en.wikipedia.org/wiki/ANSI_escape_code#Colors
  return `\x1b[${ansiColorCode}m${text}\x1b[0m`;
}

const successOutput = (text: string) => output(text, ansiColorCodes.green);
const warningOutput = (text: string) => output(text, ansiColorCodes.yellow);
const errorOutput = (text: string) => output(text, ansiColorCodes.red);
const calloutOutput = (text: string) => output(text, ansiColorCodes.cyan);

const write = (stream: NodeJS.WriteStream, text: string, indentCount: number) =>
  stream.write(`${"  ".repeat(indentCount)}${text}\n`);
const writeStdOut = (text: string, indentCount: number = 0) =>
  write(process.stdout, text, indentCount);
const writeStdErr = (text: string, indentCount: number = 0) =>
  write(process.stderr, text, indentCount);

const DEFAULT_PROMPT = "> ";

export class Logger {
  constructor(private readonly shouldLog: boolean) {}

  public log(text: string) {
    if (this.shouldLog) {
      print(text);
    }
  }

  public success(text: string) {
    if (this.shouldLog) {
      printSuccess(text);
    }
  }
}

export function question(questionText: string) {
  return prompt(questionText);
}

/**
 * Test-friendly function that prompts the user for input. If running in a
 * non-TTY (i.e. test) environment and DATAFORM_CLI_TEST_INPUTS is set,
 * it consumes inputs from the environment variable.
 * @param questionText The question text to display.
 * @returns Users's input or test input.
 */
export function interactiveQuestion(questionText: string): string {
  // If running in a non-TTY environment and test inputs are provided
  if (!process.stdin.isTTY && process.env.DATAFORM_CLI_TEST_INPUTS !== undefined) {
    const testInput = getTestInput(questionText);
    print(`${questionText} ${testInput}\n`); // Echo the test input for clarity in logs
    return testInput;
  }

  // If running in TTY environment or if testInputs are not available in non-TTY
  print(`${questionText} `);
  return readlineSync.question("");
}

const testInputUsageCounts = new Map<string, number>();
let lastTestInputsEnvVar: string | undefined;

/** Resets consumed test-input counters between in-process unit tests. */
export function resetTestInputState(): void {
  testInputUsageCounts.clear();
  lastTestInputsEnvVar = undefined;
}

/**
 * Helper function to enable testing interactive CLI. Retrieves testInput from
 * the DATAFORM_CLI_TEST_INPUTS environment variable. Supports both a single
 * string value and an array of sequential string values per question (for
 * testing validation retries without looping infinitely).
 * @param questionText The exact question text displayed to the user.
 * @returns Test input for the provided question.
 */
function getTestInput(questionText: string): string {
  const envVar = process.env.DATAFORM_CLI_TEST_INPUTS;
  if (!envVar) {
    throw new Error("Environment variable DATAFORM_CLI_TEST_INPUTS not set.");
  }
  if (envVar !== lastTestInputsEnvVar) {
    testInputUsageCounts.clear();
    lastTestInputsEnvVar = envVar;
  }
  try {
    const parsed = JSON.parse(envVar);
    if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
      const inputs = new Map<string, unknown>(Object.entries(parsed));
      const trimmedQuestion = questionText.trim();
      if (!inputs.has(trimmedQuestion)) {
        throw new Error(`[MISSING TEST_INPUT for "${trimmedQuestion}"]`);
      }
      const rawValue = inputs.get(trimmedQuestion);
      const usageCount = testInputUsageCounts.get(trimmedQuestion) ?? 0;
      let answer: string;
      if (Array.isArray(rawValue)) {
        if (usageCount >= rawValue.length) {
          throw new Error(`[EXHAUSTED TEST_INPUT for "${trimmedQuestion}"]`);
        }
        answer = String(rawValue[usageCount]);
      } else {
        if (usageCount > 0) {
          throw new Error(`[EXHAUSTED TEST_INPUT for "${trimmedQuestion}"]`);
        }
        answer = String(rawValue);
      }
      testInputUsageCounts.set(trimmedQuestion, usageCount + 1);
      print(`[TEST_INPUT for "${trimmedQuestion}"]: "${answer}"`);
      return answer;
    } else {
      throw new Error(
        `Failed to parse DATAFORM_CLI_TEST_INPUTS: Expected a JSON object, but got ${typeof parsed}.`,
      );
    }
  } catch (e) {
    throw new Error(`Failed to parse DATAFORM_CLI_TEST_INPUTS: ${e.message || e}`);
  }
}

export function passwordQuestion(questionText: string) {
  return prompt(questionText, {
    hideEchoBack: true,
    mask: "",
  });
}

export function ynQuestion(questionText: string, defaultValue: boolean = false): boolean {
  const response = readlineSync.keyInYN(questionText);
  if (typeof response === "string") {
    return defaultValue;
  }
  return response;
}

export function intQuestion(questionText: string, defaultValue?: number) {
  return parseInt(
    prompt(questionText, {
      limit: (value) => {
        const intValue = parseInt(value, 10);
        return !isNaN(intValue);
      },
      limitMessage: errorOutput("Entered value must be an integer."),
      prompt: `[${defaultValue}] `,
      defaultInput: `${defaultValue}`,
    }),
    10,
  );
}

export function selectionQuestion(questionText: string, options: string[]) {
  return readlineSync.keyInSelect(options, `${questionText}\n`, {
    cancel: false,
  });
}

function prompt(questionText: string, options?: readlineSync.BasicOptions) {
  writeStdOut(questionText);
  return readlineSync.prompt({
    ...options,
    prompt: (options && options.prompt && options.prompt + DEFAULT_PROMPT) || DEFAULT_PROMPT,
  });
}

export function print(text: string) {
  writeStdOut(text);
}

export function printSuccess(text: string) {
  writeStdOut(successOutput(text));
}

export function printError(errorText: string, indentCount: number = 0) {
  writeStdErr(errorOutput(errorText), indentCount);
}

export function printWarning(warningText: string, indentCount: number = 0) {
  writeStdErr(warningOutput(warningText), indentCount);
}

// Warns, on stderr, about each selector entry that matched no action, e.g.
// `Warning: --actions entry "nope" matched no actions.`
export function printUnmatchedSelectorWarnings(
  unmatched: { actions: string[]; tags: string[] },
  flags: { actions: string; tags: string },
) {
  unmatched.actions.forEach((entry) =>
    printWarning(`Warning: --${flags.actions} entry ${JSON.stringify(entry)} matched no actions.`),
  );
  unmatched.tags.forEach((entry) =>
    printWarning(`Warning: --${flags.tags} entry ${JSON.stringify(entry)} matched no actions.`),
  );
}

export function printInitResult(result: IInitResult) {
  if (result.dirsCreated && result.dirsCreated.length) {
    writeStdOut(successOutput("Directories successfully created:"));
    result.dirsCreated.forEach((dir) => writeStdOut(dir, 1));
  }
  if (result.filesWritten && result.filesWritten.length) {
    writeStdOut(successOutput("Files successfully written:"));
    result.filesWritten.forEach((file) => writeStdOut(file, 1));
  }
}

export function printInitCredsResult(writtenFilePath: string) {
  writeStdOut(successOutput("Credentials file successfully written:"));
  writeStdOut(writtenFilePath, 1);
  writeStdOut("To change connection settings, edit this file directly.");
}

export enum compiledGraphOutputType {
  Json = "json",
  Dot = "dot",
  Mermaid = "mermaid",
  Summary = "summary",
}

export function printCompiledGraph(
  graph: dataform.ICompiledGraph,
  outputType: compiledGraphOutputType,
  quietCompilation: boolean = false,
) {
  if (outputType === compiledGraphOutputType.Json) {
    writeStdOut(prettyJsonStringify(graph));
  } else if (outputType === compiledGraphOutputType.Dot) {
    writeStdOut(dotRepresentation(graph));
  } else if (outputType === compiledGraphOutputType.Mermaid) {
    const mermaid = mermaidRepresentation(graph);
    writeStdOut(mermaid);
    const sizeWarning = mermaidSizeWarning(mermaid);
    if (sizeWarning) {
      printWarning(sizeWarning);
    }
  } else {
    const actionCount =
      0 +
      (graph.tables ? graph.tables.length : 0) +
      (graph.assertions ? graph.assertions.length : 0) +
      (graph.operations ? graph.operations.length : 0) +
      (graph.propertyGraphs ? graph.propertyGraphs.length : 0);
    writeStdOut(successOutput(`Compiled ${actionCount} action(s).`));
    if (graph.tables && graph.tables.length) {
      graph.tables.forEach(setOrValidateTableEnumType);
      writeStdOut(`${graph.tables.length} dataset(s)${quietCompilation ? "." : ":"}`);
      if (!quietCompilation) {
        graph.tables.forEach((compiledTable) => {
          writeStdOut(
            `${datasetString(
              compiledTable.target,
              tableTypeEnumToString(compiledTable.enumType),
              compiledTable.disabled,
            )}`,
            1,
          );
        });
      }
    }
    if (graph.assertions && graph.assertions.length) {
      writeStdOut(`${graph.assertions.length} assertion(s)${quietCompilation ? "." : ":"}`);
      if (!quietCompilation) {
        graph.assertions.forEach((assertion) => {
          writeStdOut(assertionString(assertion.target, assertion.disabled), 1);
        });
      }
    }
    if (graph.operations && graph.operations.length) {
      writeStdOut(`${graph.operations.length} operation(s)${quietCompilation ? "." : ":"}`);
      if (!quietCompilation) {
        graph.operations.forEach((operation) => {
          writeStdOut(operationString(operation.target, operation.disabled), 1);
        });
      }
    }
    if (graph.propertyGraphs && graph.propertyGraphs.length) {
      writeStdOut(
        `${graph.propertyGraphs.length} property graph(s)${quietCompilation ? "." : ":"}`,
      );
      if (!quietCompilation) {
        graph.propertyGraphs.forEach((propertyGraph) => {
          writeStdOut(propertyGraphString(propertyGraph.target, false), 1);
        });
      }
    }
  }
}

function formatStackTraceForQuietCompilation(compileError: dataform.ICompilationError): string {
  // Show only first 3 or available lines for cleaner error output
  // which contains the information on the file where the error occurred and the sufficient metadata for the user to fix the error. For e.g.
  // (line: 1) Unexpected identifier <file_path>: <line_number>
  // (line: 2) tags: ["<tag_name>"]
  // (line: 3) ^^^^
  if (compileError?.message?.includes("Unexpected identifier")) {
    if (!compileError.stack) {
      return "";
    }
    const stackLines = compileError.stack?.split("\n") || [];
    return stackLines.slice(0, Math.min(3, stackLines.length)).join("\n");
  }
  return "";
}

export function printCompiledGraphErrors(
  graphErrors: dataform.IGraphErrors,
  quietCompilation: boolean = false,
) {
  if (graphErrors.compilationErrors && graphErrors.compilationErrors.length > 0) {
    printError("Compilation errors:", 1);
    graphErrors.compilationErrors.forEach((compileError) => {
      writeStdErr(
        `${calloutOutput(compileError.fileName)}: ${errorOutput(
          quietCompilation
            ? compileError.message + " " + formatStackTraceForQuietCompilation(compileError) ||
                compileError.stack
            : compileError.stack || compileError.message,
        )}`,
        1,
      );
    });
  }
}

export function printTestResult(testResult: dataform.ITestResult) {
  writeStdOut(
    `${testResult.name}: ${testResult.successful ? successOutput("passed") : errorOutput("failed")}`,
  );
  if (!testResult.successful) {
    testResult.messages.forEach((message) => writeStdErr(message, 1));
  }
}

export function printExecutionGraph(executionGraph: dataform.ExecutionGraph, asJson: boolean) {
  if (asJson) {
    writeStdOut(prettyJsonStringify(executionGraph.toJSON()));
  } else {
    const tableMetadataByTarget = new Map<string, dataform.ITableMetadata>();
    executionGraph.warehouseState?.tables?.forEach((tableMetadata) => {
      if (tableMetadata.target) {
        tableMetadataByTarget.set(targetIdentityKey(tableMetadata.target), tableMetadata);
      }
    });

    const actionsByType = {
      table: [] as dataform.IExecutionAction[],
      assertion: [] as dataform.IExecutionAction[],
      operation: [] as dataform.IExecutionAction[],
      propertyGraph: [] as dataform.IExecutionAction[],
    };
    executionGraph.actions.forEach((action) => {
      if (!(
        action.type === "table" ||
        action.type === "assertion" ||
        action.type === "operation" ||
        action.type === "propertyGraph"
      )) {
        throw new Error(`Unrecognized action type: ${action.type}`);
      }
      actionsByType[action.type].push(action);
    });
    const datasetActions = actionsByType.table;
    if (datasetActions && datasetActions.length) {
      writeStdOut(`${datasetActions.length} dataset(s):`);
      datasetActions.forEach((datasetAction) => {
        const tableMetadata = datasetAction.target
          ? tableMetadataByTarget.get(targetIdentityKey(datasetAction.target))
          : undefined;
        const datasetType = datasetAction.tableType || datasetAction.type;
        writeStdOut(
          `${datasetString(
            datasetAction.target,
            datasetType,
            datasetAction.tasks.length === 0,
          )} ${formatDatasetWarehouseState(datasetType, tableMetadata, datasetAction.materialized)}`,
          1,
        );
      });
    }
    const assertionActions = actionsByType.assertion;
    if (assertionActions && assertionActions.length) {
      writeStdOut(`${assertionActions.length} assertion(s):`);
      assertionActions.forEach((assertionAction) =>
        writeStdOut(assertionString(assertionAction.target, assertionAction.tasks.length === 0), 1),
      );
    }
    const operationActions = actionsByType.operation;
    if (operationActions && operationActions.length) {
      writeStdOut(`${operationActions.length} operation(s):`);
      operationActions.forEach((operationAction) =>
        writeStdOut(operationString(operationAction.target, operationAction.tasks.length === 0), 1),
      );
    }
    const propertyGraphActions = actionsByType.propertyGraph;
    if (propertyGraphActions && propertyGraphActions.length) {
      writeStdOut(`${propertyGraphActions.length} property graph(s):`);
      propertyGraphActions.forEach((propertyGraphAction) =>
        writeStdOut(
          propertyGraphString(propertyGraphAction.target, propertyGraphAction.tasks.length === 0),
          1,
        ),
      );
    }
  }
}

export function printExecutedAction(
  executedAction: dataform.IActionResult,
  executionAction: dataform.IExecutionAction,
  dryRun?: boolean,
  isIncrementalUpdate?: boolean,
) {
  const jobIds = executedAction.tasks
    .filter((task) => task.metadata?.bigquery?.jobId)
    .map((task) => task.metadata.bigquery.jobId);
  const bytesBilled = executedAction.tasks
    .filter((task) => task.metadata?.bigquery?.jobId)
    .map((task) => {
      const bytes = task.metadata.bigquery?.totalBytesBilled?.toNumber?.() ?? 0;
      return formatBytesInHumanReadableFormat(bytes);
    });

  const executionSuffix = formatExecutionSuffix(jobIds, bytesBilled);

  switch (executedAction.status) {
    case dataform.ActionResult.ExecutionStatus.SUCCESSFUL: {
      switch (executionAction.type) {
        case "table": {
          writeStdOut(
            `${successOutput(
              `Table ${dryRun ? "dry run success" : isIncrementalUpdate ? "updated" : "created"}: `,
            )} ${datasetString(
              executionAction.target,
              executionAction.tableType,
              executionAction.tasks.length === 0,
            )}${executionSuffix}`,
          );
          printActionStepMessages(executedAction, writeStdOut);
          return;
        }
        case "assertion": {
          writeStdOut(
            `${successOutput(
              `Assertion ${dryRun ? "dry run success" : "passed"}: `,
            )} ${assertionString(
              executionAction.target,
              executionAction.tasks.length === 0,
            )}${executionSuffix}`,
          );
          return;
        }
        case "operation": {
          writeStdOut(
            `${successOutput(
              `Operation ${dryRun ? "dry run success" : "completed successfully"}: `,
            )} ${operationString(
              executionAction.target,
              executionAction.tasks.length === 0,
            )}${executionSuffix}`,
          );
          return;
        }
        case "propertyGraph": {
          writeStdOut(
            `${successOutput(
              `Property graph ${dryRun ? "dry run success" : "created"}: `,
            )} ${propertyGraphString(
              executionAction.target,
              executionAction.tasks.length === 0,
            )}${executionSuffix}`,
          );
          return;
        }
      }
    }
    case dataform.ActionResult.ExecutionStatus.FAILED: {
      switch (executionAction.type) {
        case "table": {
          writeStdErr(
            `${errorOutput(
              `Dataset ${dryRun ? "dry run" : isIncrementalUpdate ? "update" : "creation"} failed: `,
            )} ${datasetString(
              executionAction.target,
              executionAction.tableType,
              executionAction.tasks.length === 0,
            )}${executionSuffix}`,
          );
          break;
        }
        case "assertion": {
          writeStdErr(
            `${errorOutput(`Assertion ${dryRun ? "dry run " : ""}failed: `)} ${assertionString(
              executionAction.target,
              executionAction.tasks.length === 0,
            )}${executionSuffix}`,
          );
          break;
        }
        case "operation": {
          writeStdErr(
            `${errorOutput(`Operation ${dryRun ? "dry run " : ""}failed: `)} ${operationString(
              executionAction.target,
              executionAction.tasks.length === 0,
            )}${executionSuffix}`,
          );
          break;
        }
        case "propertyGraph": {
          writeStdErr(
            `${errorOutput(
              `Property graph ${dryRun ? "dry run" : "creation"} failed: `,
            )} ${propertyGraphString(
              executionAction.target,
              executionAction.tasks.length === 0,
            )}${executionSuffix}`,
          );
          break;
        }
      }
      printActionStepMessages(executedAction, writeStdErr);
      printExecutedActionErrors(executedAction, executionAction);
      return;
    }
    case dataform.ActionResult.ExecutionStatus.SKIPPED: {
      const skipReason = executedAction.tasks?.[0]?.errorMessage;
      const skipSuffix = skipReason ? ` (${skipReason})` : "";
      switch (executionAction.type) {
        case "table": {
          writeStdOut(
            `${warningOutput(
              `Skipping dataset ${isIncrementalUpdate ? "update" : "creation"}: `,
            )} ${datasetString(
              executionAction.target,
              executionAction.tableType,
              executionAction.tasks.length === 0,
            )}${skipSuffix}`,
          );
          return;
        }
        case "assertion": {
          writeStdOut(
            `${warningOutput("Skipping assertion execution: ")} ${assertionString(
              executionAction.target,
              executionAction.tasks.length === 0,
            )}${skipSuffix}`,
          );
          return;
        }
        case "operation": {
          writeStdOut(
            `${warningOutput("Skipping operation execution: ")} ${operationString(
              executionAction.target,
              executionAction.tasks.length === 0,
            )}${skipSuffix}`,
          );
          return;
        }
        case "propertyGraph": {
          writeStdOut(
            `${warningOutput(
              dryRun
                ? "Property graph dry run skipped (upstream tables not materialised): "
                : "Skipping property graph creation: ",
            )} ${propertyGraphString(executionAction.target, executionAction.tasks.length === 0)}`,
          );
          return;
        }
      }
      return;
    }
    case dataform.ActionResult.ExecutionStatus.DISABLED: {
      switch (executionAction.type) {
        case "table": {
          writeStdOut(
            `${warningOutput(
              `Dataset ${isIncrementalUpdate ? "update" : "creation"} disabled: `,
            )} ${datasetString(
              executionAction.target,
              executionAction.tableType,
              executionAction.tasks.length === 0,
            )}`,
          );
          return;
        }
        case "assertion": {
          writeStdOut(
            `${warningOutput(`Assertion execution disabled: `)} ${assertionString(
              executionAction.target,
              executionAction.tasks.length === 0,
            )}`,
          );
          return;
        }
        case "operation": {
          writeStdOut(
            `${warningOutput(`Operation execution disabled: `)} ${operationString(
              executionAction.target,
              executionAction.tasks.length === 0,
            )}`,
          );
          return;
        }
        case "propertyGraph": {
          writeStdOut(
            `${warningOutput(`Property graph creation disabled: `)} ${propertyGraphString(
              executionAction.target,
              executionAction.tasks.length === 0,
            )}`,
          );
          return;
        }
      }
      return;
    }
  }
}

export function printFormatFilesResult(
  formatResults: Array<{
    filename: string;
    err?: Error;
    needsFormatting?: boolean;
  }>,
) {
  const sorted = formatResults.sort((a, b) => a.filename.localeCompare(b.filename));
  const successfulFormatResults = sorted.filter((result) => !result.err && !result.needsFormatting);
  const needsFormattingResults = sorted.filter((result) => !result.err && result.needsFormatting);
  const failedFormatResults = sorted.filter((result) => !!result.err);

  if (successfulFormatResults.length > 0) {
    printSuccess("Successfully formatted:");
    successfulFormatResults.forEach((result) => writeStdOut(result.filename, 1));
  }

  if (needsFormattingResults.length > 0) {
    printError("Files that need formatting:");
    needsFormattingResults.forEach((result) => writeStdErr(result.filename, 1));
  }

  if (failedFormatResults.length > 0) {
    printError("Errors encountered during formatting:");
    failedFormatResults.forEach((result) =>
      writeStdOut(`${result.filename}: ${result.err.message}`, 1),
    );
  }
}

function datasetString(target: dataform.ITarget, datasetType: string, disabled: boolean) {
  return `${targetString(target)} [${datasetType}]${disabled ? " [disabled]" : ""}`;
}

function assertionString(target: dataform.ITarget, disabled: boolean) {
  return `${targetString(target)}${disabled ? " [disabled]" : ""}`;
}

function operationString(target: dataform.ITarget, disabled: boolean) {
  return `${targetString(target)}${disabled ? " [disabled]" : ""}`;
}

function propertyGraphString(target: dataform.ITarget, disabled: boolean) {
  return `${targetString(target)}${disabled ? " [disabled]" : ""}`;
}

function plainTargetString(target: dataform.ITarget) {
  return `${target.schema}.${target.name}`;
}

function targetString(target: dataform.ITarget) {
  return calloutOutput(`${target.schema}.${target.name}`);
}

/**
 * Escapes a string for use inside a Graphviz DOT double-quoted string literal (`"..."`), covering
 * both node identifiers and `escString` `label="..."` attributes.
 *
 * In Graphviz `escString` labels, `\"` produces a literal quote and `\\` produces a literal
 * backslash, whereas single-backslash sequences (`\n`, `\l`, `\r`, `\N`, `\G`, `\E`, `\T`, `\H`)
 * act as formatting or macro directives and unrecognized `\x` sequences drop the backslash.
 * Escaping `\` to `\\` and control or line-separator characters to `\\n`, `\\r`, `\\t` or `\\uXXXX`
 * keeps DOT statements single-line, prevents macro expansion and invalid XML 1.0 control bytes in
 * `dot -Tsvg` output.
 *
 * The escaping is not one-to-one: a control character and the same sequence spelled out with a
 * literal backslash (a line feed and a backslash followed by `n`) produce the same output, so two
 * such names would share a node. BigQuery names cannot contain these characters.
 */
export function escapeDotString(value: string): string {
  return value.replace(/["\\\u0000-\u001f\u007f-\u009f\u2028\u2029]/g, (char) => {
    switch (char) {
      case '"':
        return '\\"';
      case "\\":
        return "\\\\";
      case "\n":
        return "\\\\n";
      case "\r":
        return "\\\\r";
      case "\t":
        return "\\\\t";
      default:
        return `\\\\u${char.charCodeAt(0).toString(16).padStart(4, "0")}`;
    }
  });
}

export function dotRepresentation(graph: dataform.ICompiledGraph): string {
  const nodes: string[] = [];
  const edges: string[] = [];

  const addAction = (
    action: { target?: dataform.ITarget; dependencyTargets?: dataform.ITarget[] },
    tableType?: string,
  ) => {
    const rawTarget = plainTargetString(action.target);
    const escapedNodeId = escapeDotString(rawTarget);
    const rawLabel = tableType === undefined ? rawTarget : `${rawTarget} [${tableType}]`;
    nodes.push(`"${escapedNodeId}" [label="${escapeDotString(rawLabel)}"]`);
    for (const dependencyTarget of action.dependencyTargets ?? []) {
      edges.push(`"${escapeDotString(plainTargetString(dependencyTarget))}" -> "${escapedNodeId}"`);
    }
  };

  for (const table of graph.tables ?? []) {
    addAction(table, tableTypeLabel(table));
  }
  for (const assertion of graph.assertions ?? []) {
    addAction(assertion);
  }
  for (const operation of graph.operations ?? []) {
    addAction(operation);
  }

  return [
    "digraph {",
    ...nodes.map((node) => `${node};`),
    ...edges.map((edge) => `${edge};`),
    "}",
  ].join("\n");
}

function printActionStepMessages(
  executedAction: dataform.IActionResult,
  write: (text: string, indentCount?: number) => void,
) {
  for (const task of executedAction.tasks || []) {
    if (task.type === DELETE_TABLE_TASK_TYPE && task.message) {
      write(task.message, 1);
    }
  }
}

function printExecutedActionErrors(
  executedAction: dataform.IActionResult,
  executionAction: dataform.IExecutionAction,
) {
  executedAction.tasks.forEach((task, i) => {
    if (task.status !== dataform.TaskResult.ExecutionStatus.FAILED) {
      return;
    }
    // For JiT actions, the original executionAction.tasks might be empty
    // since they are generated during re-compilation.
    const statement = task.compiledSql;
    if (statement) {
      statement.split("\n").forEach((line: string) => {
        writeStdErr(`${DEFAULT_PROMPT}${line}`, 1);
      });
    }
    printError(task.errorMessage, 1);
  });
}
