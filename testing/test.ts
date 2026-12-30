import { AsyncLocalStorage } from "async_hooks";
import { performance } from "perf_hooks";

import { IRunContext, IRunResult, Runner, Suite } from "df/testing";

interface ITestExecutionContext {
  scope: symbol;
  abortSignal?: AbortSignal;
}

const testExecutionContextStorage = new AsyncLocalStorage<ITestExecutionContext>();

/**
 * Returns a unique token identifying the currently executing test attempt (covering its
 * `beforeEach` hooks, body, and `afterEach` hooks), or `undefined` outside a test execution
 * (e.g. in suite-level `before` / `after` hooks).
 */
export function getCurrentTestExecutionScope(): symbol | undefined {
  return testExecutionContextStorage.getStore()?.scope;
}

/**
 * Returns an AbortSignal that aborts when the currently running test attempt times out,
 * or `undefined` outside a test body / `beforeEach` hook (e.g. in `afterEach` or suite hooks).
 */
export function getCurrentTestAbortSignal(): AbortSignal | undefined {
  return testExecutionContextStorage.getStore()?.abortSignal;
}

/**
 * Executes `fn` outside any active test execution context (clearing both execution scope and
 * timeout abort signal). Use for lazily initialized, process-wide shared fixtures (such as
 * `getBaseProjectTemplate()`) whose setup must not be tied to or aborted by the first test that
 * triggers it.
 */
export function runOutsideTestContext<T>(fn: () => T): T {
  return testExecutionContextStorage.exit(fn);
}

interface ITestOptions {
  name: string;
  timeout?: number;
  retries?: number;
}

export function test(name: string | ITestOptions, fn: (ctx?: ITestOptions) => void): void;
export function test(
  name: string,
  options: Omit<ITestOptions, "name">,
  fn: (ctx?: ITestOptions) => void,
): void;
export function test(
  nameOrOptions: ITestOptions | string,
  optionsOrFn: Omit<ITestOptions, "name"> | (() => void),
  fn?: () => void,
): void {
  const newTest = Test.create(nameOrOptions, optionsOrFn, fn);
  if (Suite.globalStack.length > 0) {
    Suite.globalStack.slice(-1)[0].addTest(newTest);
  } else {
    throw new Error("Cannot create a top level test, must be created in a suite.");
  }
}

export class Test {
  public static readonly DEFAULT_TIMEOUT_MILLIS = 30000;

  public static create(
    nameOrOptions: ITestOptions | string,
    optionsOrFn: Omit<ITestOptions, "name"> | (() => void),
    fn?: () => void,
  ) {
    let options: ITestOptions =
      typeof nameOrOptions === "string" ? { name: nameOrOptions } : { ...nameOrOptions };
    if (typeof optionsOrFn === "function") {
      fn = optionsOrFn;
    } else {
      options = { ...options, ...optionsOrFn };
    }
    return new Test(options, fn);
  }

  constructor(
    public readonly options: ITestOptions,
    private readonly fn: () => any,
  ) {}

  public async run(ctx: IRunContext) {
    const path = [...ctx.path, this.options.name];
    if (!path.join(" > ").match(ctx.testNameMatcher)) {
      return;
    }
    const retries = this.options.retries || 0;
    let lastResult: IRunResult;
    for (let i = 0; i <= retries; i++) {
      let timer: NodeJS.Timeout;
      const timeout = this.options.timeout || Test.DEFAULT_TIMEOUT_MILLIS;
      const startTimeMs = performance.now();
      const executionScope = Symbol(path.join(" > "));
      const abortController = new AbortController();
      const result: IRunResult = {
        path,
        outcome: "failed",
      };
      ctx.onTestStart?.(executionScope, path, startTimeMs);
      try {
        await Promise.race([
          testExecutionContextStorage.run(
            { scope: executionScope, abortSignal: abortController.signal },
            async () => {
              const hookCtx = {
                ...ctx,
                path,
              };
              for (const beforeEach of ctx.beforeEaches) {
                await beforeEach.run(hookCtx);
              }
              try {
                // Run the test.
                await this.fn();
              } finally {
                // Keep `scope` so TmpDirFixture(afterEach) cleans up only this attempt's dirs,
                // while clearing `abortSignal` so cleanup hooks are not immediately aborted.
                await testExecutionContextStorage.run(
                  { scope: executionScope, abortSignal: undefined },
                  async () => {
                    for (const afterEach of ctx.afterEaches) {
                      await afterEach.run(hookCtx);
                    }
                  },
                );
              }
            },
          ),
          new Promise((_, reject) => {
            timer = setTimeout(() => {
              result.outcome = "timeout";
              const timeoutError = new Error(`Timed out (${timeout}ms).`);
              abortController.abort(timeoutError);
              reject(timeoutError);
            }, timeout);
          }),
        ]);
        result.outcome = "passed";
      } catch (e) {
        result.err = e;
      } finally {
        clearTimeout(timer);
        ctx.onTestEnd?.(executionScope);
        result.durationMs = Math.round(performance.now() - startTimeMs);
      }

      lastResult = result;
      if (result.outcome === "passed") {
        break;
      }
    }

    ctx.results.push(lastResult);
    ctx.onResult?.(lastResult);
  }
}
