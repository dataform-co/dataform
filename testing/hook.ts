import { performance } from "perf_hooks";

import { IRunContext, IRunResult } from "df/testing";

export type IHookFunction = () => any;

export interface IHookOptions {
  name: string;
  timeout?: number;
}

export function hook(name: string | IHookOptions, fn: IHookFunction): Hook;
export function hook(name: string, options: Omit<IHookOptions, "name">, fn: IHookFunction): Hook;
export function hook(
  nameOrOptions: IHookOptions | string,
  optionsOrFn: Omit<IHookOptions, "name"> | IHookFunction,
  fn?: IHookFunction,
): Hook {
  return Hook.create(nameOrOptions, optionsOrFn, fn);
}

export type IHookHandler = typeof Hook.create;

export class Hook {
  public static readonly DEFAULT_TIMEOUT_MILLIS = 300000;

  public static create(
    nameOrOptions: IHookOptions | string,
    optionsOrFn: Omit<IHookOptions, "name"> | IHookFunction,
    fn?: IHookFunction,
  ): Hook {
    let options: IHookOptions =
      typeof nameOrOptions === "string" ? { name: nameOrOptions } : nameOrOptions;
    if (typeof optionsOrFn === "function") {
      fn = optionsOrFn;
    } else {
      options = { ...options, ...optionsOrFn };
    }
    return new Hook(options, fn);
  }

  constructor(
    public readonly options: IHookOptions,
    private readonly fn: IHookFunction,
  ) {}

  public async run(ctx: IRunContext) {
    let timer: NodeJS.Timeout;
    const timeout = this.options.timeout || Hook.DEFAULT_TIMEOUT_MILLIS;
    const startTimeMs = performance.now();
    const hookPath = [...ctx.path, `${this.options.name} (hook)`];
    const hookToken = Symbol(hookPath.join(" > "));
    const result: IRunResult = {
      path: hookPath,
      outcome: "failed",
    };
    ctx.onHookStart?.(hookToken, hookPath, startTimeMs);
    try {
      await Promise.race([
        this.fn(),
        new Promise((_, reject) => {
          timer = setTimeout(() => {
            result.outcome = "timeout";
            reject(new Error(`Timed out (${timeout}ms).`));
          }, timeout);
        }),
      ]);
      result.outcome = "passed";
    } catch (err) {
      const failedResult: IRunResult = {
        ...result,
        durationMs: Math.round(performance.now() - startTimeMs),
        err,
      };
      ctx.results.push(failedResult);
      ctx.onResult?.(failedResult);
      // If hooks fail, we throw anyway.
      throw err;
    } finally {
      clearTimeout(timer);
      ctx.onHookEnd?.(hookToken);
    }
  }
}
