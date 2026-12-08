import chalk from "chalk";
import * as Diff from "diff";
import DeterministicStringify from "json-stable-stringify";
import * as os from "os";
import { performance } from "perf_hooks";
import { format, promisify } from "util";

import { Hook, Suite } from "df/testing";

export interface IRunResult {
  path: string[];
  outcome: "passed" | "timeout" | "failed";
  durationMs?: number;
  err?: any;
}

export interface IRunContext {
  testNameMatcher: RegExp;
  path: string[];
  results: IRunResult[];
  onResult?: (result: IRunResult) => void;
  onTestStart?: (token: symbol, path: string[], startTimeMs: number) => void;
  onTestEnd?: (token: symbol) => void;
  onHookStart?: (token: symbol, path: string[], startTimeMs: number) => void;
  onHookEnd?: (token: symbol) => void;
  beforeEaches: Hook[];
  afterEaches: Hook[];
}

export interface IRunnerOutput {
  writeStdout: (line: string) => void;
  writeStderr: (line: string) => void;
}

const defaultStdoutWrite = process.stdout.write.bind(process.stdout);
const defaultStderrWrite = process.stderr.write.bind(process.stderr);

const defaultOutput: IRunnerOutput = {
  writeStdout: (line: string) => {
    defaultStdoutWrite(`${line}\n`);
  },
  writeStderr: (line: string) => {
    defaultStderrWrite(`${line}\n`);
  },
};

function formatDuration(durationMs: number): string {
  if (durationMs < 1000) {
    return `${durationMs}ms`;
  }
  return `${(durationMs / 1000).toFixed(2)}s`;
}

export class Runner {
  public static readonly topLevelSuites: Set<Suite> = new Set();

  public static registerTopLevelSuite(suite: Suite) {
    Runner.topLevelSuites.add(suite);
    Runner.queueRun();
  }

  public static setNoExit(noExit: boolean) {
    Runner.noExit = noExit;
  }

  /** @internal Intended for unit testing (`testing/runner_observability_test.ts`). */
  public static setOutput(output: IRunnerOutput = defaultOutput) {
    Runner.output = output;
  }

  public static queueRun() {
    if (Runner.resultPromise === undefined) {
      Runner.resultPromise = Runner.run();
    }
  }

  public static async run() {
    chalk.level = 3;
    const activeTests = new Map<symbol, { path: string[]; startTimeMs: number }>();
    const activeHooks = new Map<symbol, { path: string[]; startTimeMs: number }>();
    const onSigterm = () => {
      if (activeTests.size > 0 || activeHooks.size > 0) {
        const runningSummaryParts: string[] = [];
        if (activeTests.size > 0) {
          runningSummaryParts.push(`${activeTests.size} test(s)`);
        }
        if (activeHooks.size > 0) {
          runningSummaryParts.push(`${activeHooks.size} hook(s)`);
        }
        this.output.writeStderr(
          chalk.red(`\nReceived SIGTERM while ${runningSummaryParts.join(" and ")} still running:`),
        );
        for (const active of [...activeTests.values(), ...activeHooks.values()]) {
          const runningFor = formatDuration(Math.round(performance.now() - active.startTimeMs));
          this.output.writeStderr(
            chalk.red(`  ${active.path.join(" > ")} (running for ${runningFor})`),
          );
        }
      } else {
        this.output.writeStderr(chalk.red(`\nReceived SIGTERM.`));
      }
      process.exit(128 + os.constants.signals.SIGTERM);
    };
    process.once("SIGTERM", onSigterm);

    try {
      // We tell the runner to start running at the end of current block of
      // synchronously executed code. This will typically be after all the
      // suite definitions are evaluated. This is equivalent to setTimeout(..., 0).
      await promisify(process.nextTick)();
      const ctx: IRunContext = {
        testNameMatcher: new RegExp(process.env.TESTBRIDGE_TEST_ONLY) || /.*/,
        path: [],
        results: [],
        onResult: (result) => this.printResult(result),
        onTestStart: (token, path, startTimeMs) => {
          activeTests.set(token, { path, startTimeMs });
        },
        onTestEnd: (token) => {
          activeTests.delete(token);
        },
        onHookStart: (token, path, startTimeMs) => {
          activeHooks.set(token, { path, startTimeMs });
        },
        onHookEnd: (token) => {
          activeHooks.delete(token);
        },
        beforeEaches: [],
        afterEaches: [],
      };

      await Promise.all([...this.topLevelSuites].map((suite) => suite.run(ctx)));

      const failedResults = ctx.results.filter((result) => result.outcome !== "passed");
      const hasErrors = failedResults.length > 0;

      if (hasErrors) {
        this.output.writeStdout(chalk.red(`\nFailed tests (${failedResults.length}):`));
        for (const failedResult of failedResults) {
          this.printResult(failedResult, { includeErrorDetails: false });
        }
        this.output.writeStdout(chalk.red(`\nTests failed.`));
      } else {
        this.output.writeStdout(chalk.green(`\nTests passed.`));
      }

      process.exitCode = hasErrors ? 1 : 0;

      if (!Runner.noExit) {
        process.removeListener("SIGTERM", onSigterm);
        process.exit();
      }

      return ctx.results;
    } catch (e) {
      this.output.writeStderr(format(e));
      process.removeListener("SIGTERM", onSigterm);
      process.exit(1);
    } finally {
      process.removeListener("SIGTERM", onSigterm);
    }
  }

  public static async result() {
    return await Runner.resultPromise;
  }
  private static noExit = false;
  private static output: IRunnerOutput = defaultOutput;

  private static resultPromise: Promise<IRunResult[]>;

  private static printResult(result: IRunResult, options: { includeErrorDetails?: boolean } = {}) {
    const includeErrorDetails = options.includeErrorDetails ?? true;
    const pathString = result.path.join(" > ");
    try {
      const outcomeString = (result.outcome || "unknown").toUpperCase();
      const durationString =
        result.durationMs !== undefined ? ` (${formatDuration(result.durationMs)})` : "";
      const statusPlain = `${outcomeString}${durationString}`;

      const colorFn =
        result.outcome === "failed" || result.outcome === "timeout"
          ? chalk.red
          : result.outcome === "passed"
            ? chalk.green
            : chalk.yellow;
      const statusColored = colorFn(statusPlain);

      if (pathString.length + statusPlain.length + 1 <= 80) {
        const padding = Math.max(1, 80 - pathString.length - statusPlain.length);
        this.output.writeStdout(`${pathString}${" ".repeat(padding)}${statusColored}`);
      } else {
        this.output.writeStdout(pathString);
        const padding = Math.max(0, 80 - statusPlain.length);
        this.output.writeStdout(`${" ".repeat(padding)}${statusColored}`);
      }

      if (includeErrorDetails && result.err) {
        const errString = result.err.stack
          ? result.err.stack && this.indent(result.err.stack as string)
          : `    ${DeterministicStringify(result.err, { space: "  " })}`;

        this.output.writeStderr(`\n${errString}\n`);
        if (result.err.showDiff) {
          this.logExpectedVsActual(result);
        }
      }
    } catch (printErr) {
      this.output.writeStderr(
        `    Failed to format result for ${pathString}: ${format(printErr)}\n`,
      );
    }
  }

  private static indent(value: string, levels = 4) {
    return value
      .split("\n")
      .map((line) => `${" ".repeat(levels)}${line}`)
      .join("\n");
  }

  private static logExpectedVsActual(result: IRunResult) {
    const expected = result.err.expected;
    const actual = result.err.actual;
    const comparingObjects = !(typeof expected === "string");

    if (expected) {
      this.output.writeStderr(`\n    ${chalk.green("Expected")}:\n`);
      this.output.writeStderr(
        comparingObjects
          ? this.indent(DeterministicStringify(expected, { space: "  " }))
          : expected,
      );
    }
    if (actual) {
      this.output.writeStderr(`\n    ${chalk.red("Actual")}:\n`);
      this.output.writeStderr(
        comparingObjects ? this.indent(DeterministicStringify(actual, { space: "  " })) : actual,
      );
    }
    if (actual && expected) {
      const diffs = comparingObjects
        ? Diff.diffJson(
            DeterministicStringify(expected, { space: "  " }),
            DeterministicStringify(actual, { space: "  " }),
          )
        : Diff.diffLines(expected, actual);
      if (diffs.length === 1 && !diffs[0].added && !diffs[0].removed) {
        this.output.writeStderr(
          `\n    ${chalk.yellow(
            "Objects appear identical! Are you comparing objects with functions?",
          )}`,
        );
      } else {
        this.output.writeStderr(
          `\n    Overall diff (${chalk.green("expected -")}, ${chalk.red("actual +")}):\n`,
        );
        let toLog = "";
        diffs.forEach((diff, diffIndex, diffArr) => {
          // This diff won't show well for users with either default green or red text.
          const colorFn = diff.added ? chalk.red : diff.removed ? chalk.green : chalk.reset;
          const indentMarker = `${diff.added ? "+" : diff.removed ? "-" : " "}${
            comparingObjects ? "   " : "|"
          }`;
          toLog += diff.value
            .split("\n")
            // Add indent markers and colors only once per line.
            .map((line, splitIndex, splitArr) =>
              splitIndex < splitArr.length - 1 || diffIndex === diffArr.length - 1
                ? colorFn(`${indentMarker}${line}`)
                : line,
            )
            .join("\n");
        });
        this.output.writeStderr(`${comparingObjects ? this.indent(toLog) : toLog}\n`);
      }
    }
  }
}
