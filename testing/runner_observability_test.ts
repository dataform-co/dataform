import { expect } from "chai";
import { ChildProcess, execFile, execFileSync, spawn } from "child_process";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";

import {
  getCurrentTestAbortSignal,
  getCurrentTestExecutionScope,
  getProcessResult,
  nodePath,
  Runner,
  runOutsideTestContext,
  stripAnsi,
  suite,
  test,
} from "df/testing";
import { TmpDirFixture } from "df/testing/fixtures";

const TEST_MODE_ENV = "RUNNER_OBS_TEST_MODE";
const SIGTERM_READY_FILE_ENV = "RUNNER_OBS_SIGTERM_READY_FILE";
const EXIT_CHILD_PID_FILE_ENV = "RUNNER_OBS_EXIT_CHILD_PID_FILE";

function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "ESRCH") {
      return false;
    }
    throw e;
  }
  if (process.platform === "linux") {
    try {
      const stat = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
      const closeParen = stat.lastIndexOf(")");
      if (closeParen !== -1 && stat.slice(closeParen + 2, closeParen + 3) === "Z") {
        return false;
      }
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code === "ENOENT") {
        return false;
      }
    }
  }
  return true;
}

function createBarrier() {
  let resolve!: () => void;
  const promise = new Promise<void>((res) => {
    resolve = res;
  });
  return { promise, resolve };
}

function hasAdjacentOutputMatch(lines: string[], pathPart: string, statusRegex: RegExp): boolean {
  for (let i = 0; i < lines.length; i++) {
    if (!lines[i].includes(pathPart)) {
      continue;
    }
    if (statusRegex.test(lines[i])) {
      return true;
    }
    if (i + 1 < lines.length && statusRegex.test(lines[i + 1])) {
      return true;
    }
  }
  return false;
}

void (async () => {
  const mode = process.env[TEST_MODE_ENV];

  if (mode === "stream-stub") {
    // Subprocess mode A: hold stubbed process.stdout.write / process.stderr.write in one top-level
    // suite while another top-level suite completes PASSED and FAILED tests.
    Runner.setNoExit(true);
    const stubCapturedChunks: string[] = [];
    const streamsStubbed = createBarrier();
    const concurrentSuiteDone = createBarrier();

    suite("stubbing suite", () => {
      test("holds stubbed stdout and stderr during concurrent suite", async () => {
        const originalStdoutWrite = process.stdout.write;
        const originalStderrWrite = process.stderr.write;
        process.stdout.write = ((chunk: string | Uint8Array) => {
          stubCapturedChunks.push(String(chunk));
          return true;
        }) as typeof process.stdout.write;
        process.stderr.write = ((chunk: string | Uint8Array) => {
          stubCapturedChunks.push(String(chunk));
          return true;
        }) as typeof process.stderr.write;
        streamsStubbed.resolve();
        try {
          await concurrentSuiteDone.promise;
        } finally {
          process.stdout.write = originalStdoutWrite;
          process.stderr.write = originalStderrWrite;
        }
      });
    });

    suite("concurrent emitting suite", ({ after }) => {
      after("release stubbing suite after emitting tests finish", () => {
        concurrentSuiteDone.resolve();
      });

      test("waits until streams are stubbed", async () => {
        await streamsStubbed.promise;
      });

      test("second suite passes while streams are stubbed", () => {});

      test("second suite fails while streams are stubbed", () => {
        throw new Error("second-suite-failure");
      });
    });

    try {
      await Runner.result();
      process.exitCode = 0;
      const stubbedText = stripAnsi(stubCapturedChunks.join(""));
      expect(stubbedText).to.not.include("second suite passes while streams are stubbed");
      expect(stubbedText).to.not.include("second suite fails while streams are stubbed");
      expect(stubbedText).to.not.include("second-suite-failure");
      expect(stubbedText).to.not.include("PASSED");
      expect(stubbedText).to.not.include("FAILED");
    } catch (e) {
      console.error(e);
      process.exit(1);
    }
    process.exit(0);
  }

  if (mode === "sigterm") {
    // Subprocess mode B: leave Runner exit behavior active so SIGTERM prints running tests and
    // exits with 128 + SIGTERM.
    const readyFile = process.env[SIGTERM_READY_FILE_ENV]!;
    suite("sigterm active test suite", () => {
      test("active sigterm test stays in progress", { timeout: 15000 }, async () => {
        fs.writeFileSync(readyFile, "ready", "utf8");
        await new Promise(() => {});
      });
    });
    return;
  }

  if (mode === "sigterm-hook") {
    // Subprocess mode C: SIGTERM arrives while a suite-level before() hook is running.
    const readyFile = process.env[SIGTERM_READY_FILE_ENV]!;
    suite("sigterm active hook suite", ({ before }) => {
      before("warm up shared template", async () => {
        fs.writeFileSync(readyFile, "ready", "utf8");
        await new Promise(() => {});
      });
      test("never starts", () => {});
    });
    return;
  }

  if (mode === "unawaited-abort") {
    // Subprocess mode D: reproduces cli/index_compile_test.ts where getProcessResult(child)
    // is created before a readiness poll and awaited only later. Timing out during the poll must
    // NOT trigger an unhandled rejection that crashes the Node process before later tests run.
    suite("unawaited process promise on timeout", () => {
      test("times out before awaiting getProcessResult", { timeout: 150 }, async () => {
        const result = getProcessResult(spawn(nodePath, ["-e", "setInterval(() => {}, 1000)"]));
        await new Promise((resolve) => setTimeout(resolve, 1500));
        await result;
      });
      test("subsequent test still runs after timeout", async () => {
        await new Promise((resolve) => setTimeout(resolve, 250));
      });
      test("final test also completes", () => {});
    });
    return;
  }

  if (mode === "exit-sigkill-last-test") {
    // Subprocess mode E: leave Runner exit behavior active (no Runner.setNoExit(true)).
    // When the last test in the suite times out on a child ignoring SIGTERM, Runner.run()
    // calls process.exit() before the unref'd forceKillTimer can fire; the synchronous
    // process.once("exit") hook in testing/index.ts must SIGKILL the child so it is not orphaned.
    const childPidFile = process.env[EXIT_CHILD_PID_FILE_ENV]!;
    suite("exit sigkill last test suite", ({ before }) => {
      let grandchild: ChildProcess;

      before("spawn child ignoring SIGTERM", async () => {
        grandchild = spawn(nodePath, [
          "-e",
          "process.on('SIGTERM', () => {}); console.log('READY'); setInterval(() => {}, 1000);",
        ]);
        await new Promise<void>((resolve, reject) => {
          const onData = (chunk: string | Buffer) => {
            if (String(chunk).includes("READY")) {
              grandchild.stdout?.off("data", onData);
              grandchild.off("error", onError);
              grandchild.off("exit", onExit);
              resolve();
            }
          };
          const onError = (err: Error) => {
            grandchild.stdout?.off("data", onData);
            grandchild.off("exit", onExit);
            reject(err);
          };
          const onExit = (code: number | null, signal: NodeJS.Signals | null) => {
            grandchild.stdout?.off("data", onData);
            grandchild.off("error", onError);
            reject(new Error(`Grandchild exited before READY (code=${code}, signal=${signal}).`));
          };
          grandchild.stdout?.on("data", onData);
          grandchild.once("error", onError);
          grandchild.once("exit", onExit);
        });
        fs.writeFileSync(childPidFile, String(grandchild.pid), "utf8");
      });

      test("last test times out on child ignoring SIGTERM", { timeout: 150 }, async () => {
        // Use a grace period far longer than Runner's immediate process.exit() so only the
        // synchronous process.once("exit") hook can SIGKILL the child.
        await getProcessResult(grandchild, { forceKillGraceMs: 60000 });
      });
    });
    return;
  }

  Runner.setNoExit(true);
  const rawStreamedStdoutLines: string[] = [];
  const streamedStdoutLines: string[] = [];
  const streamedStderrLines: string[] = [];
  const defaultStdoutWrite = process.stdout.write.bind(process.stdout);
  const defaultStderrWrite = process.stderr.write.bind(process.stderr);
  Runner.setOutput({
    writeStdout: (line: string) => {
      rawStreamedStdoutLines.push(line);
      streamedStdoutLines.push(stripAnsi(line));
      defaultStdoutWrite(`${line}\n`);
    },
    writeStderr: (line: string) => {
      streamedStderrLines.push(stripAnsi(line));
      defaultStderrWrite(`${line}\n`);
    },
  });

  try {
    let sawFirstTestStreamedDuringSecondTest = false;
    let ranAfterCircularDiffFormatError = false;

    let hungChildProcess: ChildProcess | undefined;
    let hungChildClosedPromise: Promise<{ code: number | null; signal: NodeJS.Signals | null }> =
      Promise.resolve({ code: null, signal: null });
    let ranAfterKilledChild = false;
    let afterEachChildExitCode: number | null = null;

    let firstLateTestError: Error | undefined;
    let secondLateChildError: Error | undefined;
    let lateChildClosedPromise: Promise<{ code: number | null; signal: NodeJS.Signals | null }> =
      Promise.resolve({ code: null, signal: null });

    let sigkillChildClosedPromise: Promise<{ code: number | null; signal: NodeJS.Signals | null }> =
      Promise.resolve({ code: null, signal: null });

    let spawnError: NodeJS.ErrnoException | undefined;

    let tmpDir1Path: string | undefined;
    let tmpDir2Content: string | undefined;

    let sharedInitBuilds = 0;
    let sharedInitSeenSignal: AbortSignal | undefined;
    let sharedInitSeenScope: symbol | undefined;
    let sharedInitStep2SeenSignal: AbortSignal | undefined;
    let callerPreservedSignalAfterExit = false;
    let callerPreservedScopeAfterExit = false;
    let sharedInitResultTest2: string | undefined;
    let sharedInitResultTest3: string | undefined;
    let sharedInitPromise: Promise<string> | undefined;
    const getSharedResource = () => {
      if (sharedInitPromise === undefined) {
        sharedInitPromise = runOutsideTestContext(async () => {
          sharedInitBuilds++;
          sharedInitSeenSignal = getCurrentTestAbortSignal();
          sharedInitSeenScope = getCurrentTestExecutionScope();
          try {
            // Two sequential child processes mirroring `dataform init` + `npm install`.
            await getProcessResult(execFile(nodePath, ["-e", "setTimeout(() => {}, 200)"]));
            sharedInitStep2SeenSignal = getCurrentTestAbortSignal();
            await getProcessResult(execFile(nodePath, ["-e", "setTimeout(() => {}, 200)"]));
            return "shared-template-ready";
          } catch (e) {
            sharedInitPromise = undefined;
            throw e;
          }
        });
      }
      return sharedInitPromise;
    };

    suite("runner observability and child process cleanup", () => {
      test("first test streams output with duration immediately on completion", async () => {
        await new Promise((resolve) => setTimeout(resolve, 35));
      });

      test("second test observes first test result already streamed", () => {
        sawFirstTestStreamedDuringSecondTest = hasAdjacentOutputMatch(
          streamedStdoutLines,
          "first test streams output with duration immediately on completion",
          /PASSED \(\d+(?:\.\d+)?(?:ms|s)\)/,
        );
        expect(sawFirstTestStreamedDuringSecondTest).to.equal(true);
      });

      suite(
        "kills child processes on test timeout while allowing afterEach to run",
        ({ afterEach }) => {
          afterEach("run short child process in cleanup", async () => {
            const cleanupResult = await getProcessResult(
              execFile(nodePath, ["-e", "process.exit(0)"]),
            );
            afterEachChildExitCode = cleanupResult.exitCode;
          });

          test("times out and kills hanging child process", { timeout: 150 }, async () => {
            const child = execFile(nodePath, ["-e", "setInterval(() => {}, 1000)"]);
            hungChildProcess = child;
            hungChildClosedPromise = new Promise((resolve) => {
              child.once("close", (code, signal) => resolve({ code, signal }));
            });
            await getProcessResult(child);
            ranAfterKilledChild = true;
          });
        },
      );

      test(
        "immediately aborts a late child process started after timeout",
        { timeout: 150 },
        async () => {
          const firstChild = execFile(nodePath, ["-e", "setInterval(() => {}, 1000)"]);
          try {
            await getProcessResult(firstChild);
          } catch (e) {
            firstLateTestError = e as Error;
          }
          const lateChild = execFile(nodePath, ["-e", "setInterval(() => {}, 1000)"]);
          lateChildClosedPromise = new Promise((resolve) => {
            lateChild.once("close", (code, signal) => resolve({ code, signal }));
          });
          try {
            await getProcessResult(lateChild);
          } catch (e) {
            secondLateChildError = e as Error;
          }
        },
      );

      if (process.platform !== "win32") {
        test(
          "force-kills child process ignoring SIGTERM with SIGKILL",
          { timeout: 250 },
          async () => {
            const child = execFile(nodePath, [
              "-e",
              "process.on('SIGTERM', () => {}); console.log('READY'); setInterval(() => {}, 1000);",
            ]);
            sigkillChildClosedPromise = new Promise((resolve) => {
              child.once("close", (code, signal) => resolve({ code, signal }));
            });
            await new Promise<void>((resolve) => {
              const onData = (chunk: string | Buffer) => {
                if (String(chunk).includes("READY")) {
                  child.stdout?.off("data", onData);
                  resolve();
                }
              };
              child.stdout?.on("data", onData);
            });
            await getProcessResult(child, { forceKillGraceMs: 100 });
          },
        );
      }

      test("rejects when spawning a nonexistent binary fails", async () => {
        const missingBin = path.join(
          process.env.TEST_TMPDIR || os.tmpdir(),
          "nonexistent-binary-runner-obs-test",
        );
        try {
          await getProcessResult(spawn(missingBin));
        } catch (e) {
          spawnError = e as NodeJS.ErrnoException;
        }
      });

      suite("preserves TmpDirFixture isolation when timed-out child is killed", ({ afterEach }) => {
        const tmpDirFixture = new TmpDirFixture(afterEach);

        test("test 1 times out on child process", { timeout: 150 }, async () => {
          tmpDir1Path = tmpDirFixture.createNewTmpDir();
          await getProcessResult(execFile(nodePath, ["-e", "setInterval(() => {}, 1000)"]));
        });

        test("test 2 keeps its own tmpdir alive while test 1 unwinds", async () => {
          const dir2 = tmpDirFixture.createNewTmpDir();
          const marker = path.join(dir2, "marker.txt");
          fs.writeFileSync(marker, "alive", "utf8");
          await new Promise((resolve) => setTimeout(resolve, 250));
          tmpDir2Content = fs.readFileSync(marker, "utf8");
        });
      });

      suite("runOutsideTestContext isolates shared lazy initialization", () => {
        test(
          "test 1 times out during shared init without aborting it",
          { timeout: 150 },
          async () => {
            const p = getSharedResource();
            callerPreservedSignalAfterExit = getCurrentTestAbortSignal() !== undefined;
            callerPreservedScopeAfterExit = getCurrentTestExecutionScope() !== undefined;
            await p;
          },
        );

        test("test 2 reuses the in-flight shared init and passes", async () => {
          sharedInitResultTest2 = await getSharedResource();
        });

        test("test 3 reuses the resolved shared init and passes", async () => {
          sharedInitResultTest3 = await getSharedResource();
        });
      });

      suite("formatting errors in printResult do not abort remaining tests", () => {
        test("fails with circular expected object in diff", () => {
          const circular: Record<string, unknown> = { label: "loop" };
          circular.self = circular;
          const err = new Error("circular-diff-failure") as Error & {
            showDiff: boolean;
            expected: unknown;
            actual: unknown;
          };
          err.showDiff = true;
          err.expected = circular;
          err.actual = { label: "other" };
          throw err;
        });

        test("subsequent test still runs after formatting error", () => {
          ranAfterCircularDiffFormatError = true;
        });
      });
    });

    const results = await Runner.result();
    process.exitCode = 0;

    // Verify per-test streaming occurred before the second test finished.
    expect(sawFirstTestStreamedDuringSecondTest).to.equal(true);

    // Verify durationMs is recorded on all results and printed with units.
    const firstResult = results.find(
      (r) =>
        r.path[r.path.length - 1] ===
        "first test streams output with duration immediately on completion",
    );
    expect(firstResult).to.not.equal(undefined);
    expect(firstResult.outcome).to.equal("passed");
    expect(firstResult.durationMs).to.be.a("number").and.at.least(20);

    const timedOutResult = results.find(
      (r) => r.path[r.path.length - 1] === "times out and kills hanging child process",
    );
    expect(timedOutResult).to.not.equal(undefined);
    expect(timedOutResult.outcome).to.equal("timeout");
    expect(timedOutResult.durationMs).to.be.a("number").and.at.least(100);

    // Verify body did NOT continue after getProcessResult rejected on timeout.
    expect(ranAfterKilledChild).to.equal(false);

    // Verify the hanging child process was terminated promptly on test timeout.
    expect(hungChildProcess).to.not.equal(undefined);
    const closed = await Promise.race([
      hungChildClosedPromise,
      new Promise<never>((_, reject) =>
        setTimeout(
          () => reject(new Error("Hanging child process was not killed on timeout")),
          3000,
        ),
      ),
    ]);
    if (process.platform !== "win32") {
      expect(closed.signal).to.equal("SIGTERM");
    } else {
      expect(closed.signal !== null || closed.code !== 0).to.equal(true);
    }

    // Wait briefly for the timed-out test's finally/afterEach to finish and verify it ran cleanly.
    const deadline = Date.now() + 3000;
    while (afterEachChildExitCode === null && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    expect(afterEachChildExitCode).to.equal(0);

    // Verify late child process started after timeout was immediately killed and rejected.
    expect(firstLateTestError?.message).to.include("Timed out");
    expect(secondLateChildError?.message).to.include("Timed out");
    const lateClosed = await Promise.race([
      lateChildClosedPromise,
      new Promise<never>((_, reject) =>
        setTimeout(() => reject(new Error("Late child process was not killed immediately")), 3000),
      ),
    ]);
    if (process.platform !== "win32") {
      expect(lateClosed.signal).to.equal("SIGTERM");
    }

    // Verify SIGKILL fallback when child ignores SIGTERM.
    if (process.platform !== "win32") {
      const sigkillClosed = await Promise.race([
        sigkillChildClosedPromise,
        new Promise<never>((_, reject) =>
          setTimeout(() => reject(new Error("SIGKILL fallback did not fire")), 3000),
        ),
      ]);
      expect(sigkillClosed.signal).to.equal("SIGKILL");
    }

    // Verify spawn ENOENT rejects instead of resolving with exitCode -2.
    expect(spawnError?.code).to.equal("ENOENT");

    // Verify TmpDirFixture isolation when timed-out child process is killed promptly.
    expect(tmpDir2Content).to.equal("alive");
    expect(tmpDir1Path).to.not.equal(undefined);
    const tmpCleanupDeadline = Date.now() + 3000;
    while (fs.existsSync(tmpDir1Path) && Date.now() < tmpCleanupDeadline) {
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    expect(fs.existsSync(tmpDir1Path)).to.equal(false);

    // Verify runOutsideTestContext isolates shared lazy init across multiple child processes
    // without clearing the calling test's own execution context.
    expect(sharedInitBuilds).to.equal(1);
    expect(sharedInitSeenSignal).to.equal(undefined);
    expect(sharedInitSeenScope).to.equal(undefined);
    expect(sharedInitStep2SeenSignal).to.equal(undefined);
    expect(callerPreservedSignalAfterExit).to.equal(true);
    expect(callerPreservedScopeAfterExit).to.equal(true);
    expect(sharedInitResultTest2).to.equal("shared-template-ready");
    expect(sharedInitResultTest3).to.equal("shared-template-ready");
    const sharedInitT1 = results.find(
      (r) =>
        r.path[r.path.length - 1] === "test 1 times out during shared init without aborting it",
    );
    const sharedInitT2 = results.find(
      (r) => r.path[r.path.length - 1] === "test 2 reuses the in-flight shared init and passes",
    );
    const sharedInitT3 = results.find(
      (r) => r.path[r.path.length - 1] === "test 3 reuses the resolved shared init and passes",
    );
    expect(sharedInitT1?.outcome).to.equal("timeout");
    expect(sharedInitT2?.outcome).to.equal("passed");
    expect(sharedInitT3?.outcome).to.equal("passed");

    // Verify streamed stdout included formatted durations (with a single ANSI color wrap so raw
    // logs match `PASSED (` directly) AND end-of-run failure summary without duplicating stacks.
    expect(
      hasAdjacentOutputMatch(
        streamedStdoutLines,
        "first test streams output with duration immediately on completion",
        /PASSED \(\d+(?:\.\d+)?(?:ms|s)\)/,
      ),
    ).to.equal(true);
    expect(
      rawStreamedStdoutLines.some((line) => /PASSED \(\d+(?:\.\d+)?(?:ms|s)\)/.test(line)),
    ).to.equal(true);
    expect(
      hasAdjacentOutputMatch(
        streamedStdoutLines,
        "times out and kills hanging child process",
        /TIMEOUT \(\d+(?:\.\d+)?(?:ms|s)\)/,
      ),
    ).to.equal(true);
    expect(ranAfterCircularDiffFormatError).to.equal(true);
    const circularStderrCount = streamedStderrLines.filter((line) =>
      line.includes("circular-diff-failure"),
    ).length;
    expect(circularStderrCount).to.equal(1);
    const failedSummaryIdx = streamedStdoutLines.findIndex((line) =>
      /^Failed tests \(\d+\):$/.test(line.trim()),
    );
    expect(failedSummaryIdx).to.be.at.least(0);
    expect(
      streamedStdoutLines
        .slice(failedSummaryIdx + 1)
        .some((line) => line.includes("times out and kills hanging child process")),
    ).to.equal(true);
    expect(
      streamedStdoutLines
        .slice(failedSummaryIdx + 1)
        .some((line) => line.includes("fails with circular expected object in diff")),
    ).to.equal(true);
    expect(streamedStdoutLines.some((line) => line.trim() === "Tests failed.")).to.equal(true);

    // End-to-end subprocess check A: bound stdout/stderr resists concurrent suite stubbing.
    const streamStubOutput = execFileSync(
      process.execPath,
      [...process.execArgv, process.argv[1]],
      {
        env: {
          ...process.env,
          [TEST_MODE_ENV]: "stream-stub",
        },
        encoding: "utf8",
      },
    );
    const cleanSubprocessStdout = stripAnsi(streamStubOutput);
    expect(cleanSubprocessStdout).to.include("second suite passes while streams are stubbed");
    expect(cleanSubprocessStdout).to.include("second suite fails while streams are stubbed");
    expect(cleanSubprocessStdout).to.include("Failed tests (1):");
    expect(cleanSubprocessStdout).to.include("Tests failed.");

    // End-to-end subprocess check B: SIGTERM reports running test paths and durations.
    if (process.platform !== "win32") {
      const childTmpDir = fs.mkdtempSync(
        path.join(process.env.TEST_TMPDIR || os.tmpdir(), "runner_obs_sigterm_"),
      );
      const readyFile = path.join(childTmpDir, "ready");
      try {
        const child = execFile(process.execPath, [...process.execArgv, process.argv[1]], {
          env: {
            ...process.env,
            [TEST_MODE_ENV]: "sigterm",
            [SIGTERM_READY_FILE_ENV]: readyFile,
          },
        });
        let childStderr = "";
        child.stderr?.on("data", (chunk) => {
          childStderr += String(chunk);
        });
        const closedPromise = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>(
          (resolve) => {
            child.once("close", (code, signal) => resolve({ code, signal }));
          },
        );
        const readyDeadline = Date.now() + 5000;
        while (!fs.existsSync(readyFile) && Date.now() < readyDeadline) {
          await new Promise((resolve) => setTimeout(resolve, 20));
        }
        expect(fs.existsSync(readyFile)).to.equal(true);
        child.kill("SIGTERM");
        const sigtermResult = await Promise.race([
          closedPromise,
          new Promise<never>((_, reject) =>
            setTimeout(() => reject(new Error("SIGTERM subprocess did not exit")), 3000),
          ),
        ]);
        expect(sigtermResult.code).to.equal(128 + os.constants.signals.SIGTERM);
        const cleanStderr = stripAnsi(childStderr);
        expect(cleanStderr).to.include("Received SIGTERM while 1 test(s) still running:");
        expect(cleanStderr).to.include(
          "sigterm active test suite > active sigterm test stays in progress (running for ",
        );
      } finally {
        fs.rmSync(childTmpDir, { recursive: true, force: true });
      }
    }

    // End-to-end subprocess check C: SIGTERM reports running suite hooks (e.g. before()) with
    // their elapsed duration.
    if (process.platform !== "win32") {
      const childTmpDir = fs.mkdtempSync(
        path.join(process.env.TEST_TMPDIR || os.tmpdir(), "runner_obs_sigterm_hook_"),
      );
      const readyFile = path.join(childTmpDir, "ready");
      try {
        const child = execFile(process.execPath, [...process.execArgv, process.argv[1]], {
          env: {
            ...process.env,
            [TEST_MODE_ENV]: "sigterm-hook",
            [SIGTERM_READY_FILE_ENV]: readyFile,
          },
        });
        let childStderr = "";
        child.stderr?.on("data", (chunk) => {
          childStderr += String(chunk);
        });
        const closedPromise = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>(
          (resolve) => {
            child.once("close", (code, signal) => resolve({ code, signal }));
          },
        );
        const readyDeadline = Date.now() + 5000;
        while (!fs.existsSync(readyFile) && Date.now() < readyDeadline) {
          await new Promise((resolve) => setTimeout(resolve, 20));
        }
        expect(fs.existsSync(readyFile)).to.equal(true);
        child.kill("SIGTERM");
        const sigtermHookResult = await Promise.race([
          closedPromise,
          new Promise<never>((_, reject) =>
            setTimeout(() => reject(new Error("SIGTERM hook subprocess did not exit")), 3000),
          ),
        ]);
        expect(sigtermHookResult.code).to.equal(128 + os.constants.signals.SIGTERM);
        const cleanStderr = stripAnsi(childStderr);
        expect(cleanStderr).to.include("Received SIGTERM while 1 hook(s) still running:");
        expect(cleanStderr).to.include(
          "sigterm active hook suite > warm up shared template (hook) (running for ",
        );
      } finally {
        fs.rmSync(childTmpDir, { recursive: true, force: true });
      }
    }

    // End-to-end subprocess check D: unawaited getProcessResult() aborted by timeout does NOT
    // crash the Node process with UnhandledPromiseRejection; later tests still run and report.
    {
      const child = execFile(process.execPath, [...process.execArgv, process.argv[1]], {
        env: {
          ...process.env,
          [TEST_MODE_ENV]: "unawaited-abort",
        },
      });
      let childStdout = "";
      let childStderr = "";
      child.stdout?.on("data", (chunk) => {
        childStdout += String(chunk);
      });
      child.stderr?.on("data", (chunk) => {
        childStderr += String(chunk);
      });
      const unawaitedResult = await Promise.race([
        new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve) => {
          child.once("close", (code, signal) => resolve({ code, signal }));
        }),
        new Promise<never>((_, reject) =>
          setTimeout(() => reject(new Error("Unawaited abort subprocess did not exit")), 5000),
        ),
      ]);
      expect(unawaitedResult.code).to.equal(1);
      const cleanStdout = stripAnsi(childStdout);
      const unawaitedLines = cleanStdout.split("\n");
      expect(
        hasAdjacentOutputMatch(
          unawaitedLines,
          "times out before awaiting getProcessResult",
          /TIMEOUT \(\d+(?:\.\d+)?(?:ms|s)\)/,
        ),
      ).to.equal(true);
      expect(
        hasAdjacentOutputMatch(
          unawaitedLines,
          "subsequent test still runs after timeout",
          /PASSED \(\d+(?:\.\d+)?(?:ms|s)\)/,
        ),
      ).to.equal(true);
      expect(
        hasAdjacentOutputMatch(
          unawaitedLines,
          "final test also completes",
          /PASSED \(\d+(?:\.\d+)?(?:ms|s)\)/,
        ),
      ).to.equal(true);
      expect(cleanStdout).to.include("Failed tests (1):");
      expect(cleanStdout).to.include("Tests failed.");
      expect(stripAnsi(childStderr)).to.not.include("UnhandledPromiseRejection");
    }

    // End-to-end subprocess check E: without Runner.setNoExit(true), when the last test in the
    // suite times out on a child ignoring SIGTERM, Runner.run() calls process.exit() before the
    // unref'd forceKillTimer can fire, and the synchronous process.once("exit") hook SIGKILLs the
    // child so it is not left orphaned.
    if (process.platform !== "win32") {
      const childTmpDir = fs.mkdtempSync(
        path.join(process.env.TEST_TMPDIR || os.tmpdir(), "runner_obs_exit_sigkill_"),
      );
      const childPidFile = path.join(childTmpDir, "grandchild.pid");
      let child: ChildProcess | undefined;
      let grandchildPid: number | undefined;
      let grandchildConfirmedDead = false;
      try {
        child = execFile(process.execPath, [...process.execArgv, process.argv[1]], {
          env: {
            ...process.env,
            [TEST_MODE_ENV]: "exit-sigkill-last-test",
            [EXIT_CHILD_PID_FILE_ENV]: childPidFile,
          },
        });
        let childStdout = "";
        child.stdout?.on("data", (chunk) => {
          childStdout += String(chunk);
        });
        const exitSigkillResult = await Promise.race([
          new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve) => {
            child!.once("close", (code, signal) => resolve({ code, signal }));
          }),
          new Promise<never>((_, reject) =>
            setTimeout(
              () => reject(new Error("Last-test exit SIGKILL subprocess did not exit")),
              10000,
            ),
          ),
        ]);
        expect(exitSigkillResult.code).to.equal(1);
        expect(fs.existsSync(childPidFile)).to.equal(true);
        grandchildPid = Number.parseInt(fs.readFileSync(childPidFile, "utf8").trim(), 10);
        expect(Number.isInteger(grandchildPid) && grandchildPid > 0).to.equal(true);

        const cleanStdout = stripAnsi(childStdout);
        const exitLines = cleanStdout.split("\n");
        expect(
          hasAdjacentOutputMatch(
            exitLines,
            "last test times out on child ignoring SIGTERM",
            /TIMEOUT \(\d+(?:\.\d+)?(?:ms|s)\)/,
          ),
        ).to.equal(true);
        expect(cleanStdout).to.include("Failed tests (1):");
        expect(cleanStdout).to.include("Tests failed.");

        // Allow brief kernel reap time after the runner's synchronous SIGKILL on exit.
        const deadDeadline = Date.now() + 3000;
        while (isProcessAlive(grandchildPid) && Date.now() < deadDeadline) {
          await new Promise((resolve) => setTimeout(resolve, 20));
        }
        expect(isProcessAlive(grandchildPid)).to.equal(false);
        grandchildConfirmedDead = true;
      } finally {
        if (child && child.exitCode === null && child.signalCode === null) {
          try {
            child.kill("SIGKILL");
          } catch {
            // Already terminated.
          }
        }
        if (grandchildPid === undefined && fs.existsSync(childPidFile)) {
          const parsed = Number.parseInt(fs.readFileSync(childPidFile, "utf8").trim(), 10);
          if (Number.isInteger(parsed) && parsed > 0) {
            grandchildPid = parsed;
          }
        }
        if (
          !grandchildConfirmedDead &&
          grandchildPid !== undefined &&
          Number.isInteger(grandchildPid) &&
          grandchildPid > 0
        ) {
          try {
            process.kill(grandchildPid, "SIGKILL");
          } catch {
            // Already terminated.
          }
        }
        fs.rmSync(childTmpDir, { recursive: true, force: true });
      }
    }
  } catch (e) {
    Runner.setOutput();
    console.error(e);
    process.exit(1);
  } finally {
    Runner.setOutput();
  }

  process.exit(0);
})();
