import { ChildProcess } from "child_process";
import * as fs from "fs-extra";
import { dump as dumpYaml } from "js-yaml";
import * as path from "path";

import { dataform } from "df/protos/ts";
import { getCurrentTestAbortSignal } from "df/testing/test";

export * from "df/testing/hook";
export * from "df/testing/suite";
export * from "df/testing/test";
export * from "df/testing/runner";
export * from "df/testing/streams";

export const nodePath = path.resolve(process.env.JS_BINARY__NODE_BINARY || process.execPath);
export const npmPath = process.env.JS_BINARY__NPM_BINARY || "npm";
export const corePackageTarPath = path.resolve("packages/@dataform/core/package.tar.gz");

const CHILD_PROCESS_FORCE_KILL_GRACE_MS = 5000;
const abortedLiveChildren = new Set<ChildProcess>();
let abortedChildExitCleanupRegistered = false;

function registerAbortedChildExitCleanup() {
  if (abortedChildExitCleanupRegistered) {
    return;
  }
  abortedChildExitCleanupRegistered = true;
  process.once("exit", () => {
    for (const child of abortedLiveChildren) {
      if (child.exitCode === null && child.signalCode === null) {
        try {
          child.kill("SIGKILL");
        } catch {
          // Process already exited.
        }
      }
    }
    abortedLiveChildren.clear();
  });
}

export interface IGetProcessResultOptions {
  /** @internal Intended for unit testing (`testing/runner_observability_test.ts`). */
  forceKillGraceMs?: number;
}

export function getProcessResult(
  childProcess: ChildProcess,
  options?: IGetProcessResultOptions,
): Promise<{ exitCode: number; stdout: string; stderr: string }> {
  let stderr = "";
  childProcess.stderr.pipe(process.stderr);
  childProcess.stderr.on("data", (chunk) => (stderr += String(chunk)));
  let stdout = "";
  childProcess.stdout.pipe(process.stdout);
  childProcess.stdout.on("data", (chunk) => (stdout += String(chunk)));

  const forceKillGraceMs = options?.forceKillGraceMs ?? CHILD_PROCESS_FORCE_KILL_GRACE_MS;
  const signal = getCurrentTestAbortSignal();
  let forceKillTimer: NodeJS.Timeout | undefined;
  let aborted = false;
  let markAbortRejectionHandled = () => {};
  const terminateChild = () => {
    aborted = true;
    markAbortRejectionHandled();
    if (!childProcess.pid || childProcess.exitCode !== null || childProcess.signalCode !== null) {
      return;
    }
    try {
      if (!childProcess.kill("SIGTERM")) {
        return;
      }
    } catch {
      return;
    }
    registerAbortedChildExitCleanup();
    abortedLiveChildren.add(childProcess);
    forceKillTimer = setTimeout(() => {
      if (childProcess.exitCode === null && childProcess.signalCode === null) {
        try {
          childProcess.kill("SIGKILL");
        } catch {
          // Process already exited.
        }
      }
    }, forceKillGraceMs);
    forceKillTimer.unref();
  };

  const resultPromise = new Promise<{ exitCode: number; stdout: string; stderr: string }>(
    (resolve, reject) => {
      let settled = false;
      const cleanup = () => {
        signal?.removeEventListener("abort", terminateChild);
        abortedLiveChildren.delete(childProcess);
        if (forceKillTimer !== undefined) {
          clearTimeout(forceKillTimer);
        }
      };
      childProcess.once("close", (code) => {
        cleanup();
        if (settled) {
          return;
        }
        settled = true;
        if (aborted || signal?.aborted) {
          const reason = signal?.reason;
          reject(reason instanceof Error ? reason : new Error(String(reason || "Test timed out.")));
          return;
        }
        resolve({ exitCode: code, stdout, stderr });
      });
      childProcess.once("error", (err) => {
        cleanup();
        if (settled) {
          return;
        }
        settled = true;
        reject(err);
      });
    },
  );
  markAbortRejectionHandled = () => {
    // When a test creates `const p = getProcessResult(child)` before awaiting something else
    // (e.g. a readiness poll) and times out before reaching `await p`, the test has already been
    // reported as TIMEOUT. Attach a no-op handler only on the abort path so Node does not crash
    // the entire test process with UnhandledPromiseRejection, while any caller that does await `p`
    // still receives the rejection and non-timeout spawn errors remain unhandled if unawaited.
    resultPromise.catch(() => {});
  };

  if (signal) {
    if (signal.aborted) {
      terminateChild();
    } else {
      signal.addEventListener("abort", terminateChild, { once: true });
    }
  }

  return resultPromise;
}

export function asPlainObject<T>(object: T): T {
  return JSON.parse(JSON.stringify(object)) as T;
}

export function cleanSql(value: string) {
  let cleanValue = value;
  while (true) {
    const newCleanVal = cleanValue
      .replace("  ", " ")
      .replace("\t", " ")
      .replace("\n", " ")
      .replace("( ", "(")
      .replace(" )", ")");
    if (newCleanVal !== cleanValue) {
      cleanValue = newCleanVal;
      continue;
    }
    return newCleanVal.toLowerCase().trim();
  }
}

export function writeDefinitionFile(projectDir: string, filename: string, content: string): void {
  const fullPath = path.join(projectDir, "definitions", filename);
  fs.ensureFileSync(fullPath);
  fs.writeFileSync(fullPath, content);
}

/**
 * Writes a minimal `@dataform/core` package to `projectDir/node_modules`, with `bundle` as the
 * contents of its `bundle.js`. Without `bundle`, no `bundle.js` is written.
 */
export function writeCorePackage(projectDir: string, bundle?: string): void {
  const coreDir = path.join(projectDir, "node_modules", "@dataform", "core");
  fs.ensureDirSync(coreDir);
  fs.writeJsonSync(path.join(coreDir, "package.json"), {
    name: "@dataform/core",
    main: "bundle.js",
  });
  if (bundle !== undefined) {
    fs.writeFileSync(path.join(coreDir, "bundle.js"), bundle);
  }
}

export function writeWorkflowSettingsFile(
  projectDir: string,
  settings: string | dataform.IWorkflowSettings,
): void {
  const fullPath = path.join(projectDir, "workflow_settings.yaml");
  const content = typeof settings === "string" ? settings : dumpYaml(asPlainObject(settings));
  fs.ensureFileSync(fullPath);
  fs.writeFileSync(fullPath, content);
}
