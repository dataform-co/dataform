import { expect } from "chai";
import { execFileSync } from "child_process";
import * as fs from "fs";
import * as path from "path";

import { Runner, suite, test } from "df/testing";
import { TmpDirFixture } from "df/testing/fixtures";

const EXIT_SUBPROCESS_MARKER_ENV = "TMPDIR_FIXTURE_EXIT_SUBPROCESS_MARKER_FILE";

Runner.setNoExit(true);

function createBarrier() {
  let resolve!: () => void;
  const promise = new Promise<void>((res) => {
    resolve = res;
  });
  return { promise, resolve };
}

void (async () => {
  const exitSubprocessMarkerFile = process.env[EXIT_SUBPROCESS_MARKER_ENV];
  if (exitSubprocessMarkerFile) {
    // Subprocess mode: verify that Node's real `process.exit()` runs the registered exit
    // listener and removes a directory left behind by a failing `beforeEach`.
    try {
      let orphanDir = "";
      suite("exit-cleanup-subprocess", ({ beforeEach, afterEach }) => {
        const tmpDirFixture = new TmpDirFixture(afterEach);

        beforeEach("create dir then fail", () => {
          orphanDir = tmpDirFixture.createNewTmpDir();
          fs.writeFileSync(path.join(orphanDir, "orphan.txt"), "orphan");
          throw new Error("intentional beforeEach failure");
        });

        test("skipped due to beforeEach failure", () => {
          expect.fail("should not execute");
        });
      });

      await Runner.result();
      process.exitCode = 0;
      expect(orphanDir).to.not.equal("");
      expect(fs.existsSync(orphanDir)).to.equal(true);
      fs.writeFileSync(exitSubprocessMarkerFile, orphanDir, "utf8");
    } catch (e) {
      console.error(e);
      process.exit(1);
    }
    process.exit(0);
  }

  try {
    let subsequentCreateListenerDelta = -1;

    let timedOutTestDir = "";
    let subsequentTestDir = "";

    let retryAttempt1Dir = "";
    let retryAttempt2Dir = "";

    let parallelFastDir = "";
    let parallelSlowDir = "";

    let beforeEachDir = "";

    let suiteBeforeDir = "";
    let suiteTestDir = "";

    let failingRmDir = "";
    let siblingRmDir = "";
    let subsequentAfterEachRan = false;
    const capturedRmErrors: string[] = [];

    let failingBeforeEachDir = "";

    let unscopedBeforeDir = "";
    let unscopedScopedTestDir = "";

    suite("TmpDirFixture", () => {
      suite(
        "delayed afterEach from timed-out test does not delete next test dir",
        ({ afterEach }) => {
          const tmpDirFixture = new TmpDirFixture(afterEach);
          const allowTimedOutTestToFinish = createBarrier();
          const timedOutAfterEachFinished = createBarrier();
          let afterEachCount = 0;

          afterEach("signal delayed afterEach completion", () => {
            afterEachCount++;
            if (afterEachCount === 1) {
              timedOutAfterEachFinished.resolve();
            }
          });

          test("times out while holding a tmp dir", { timeout: 25 }, async () => {
            timedOutTestDir = tmpDirFixture.createNewTmpDir();
            fs.writeFileSync(path.join(timedOutTestDir, "first.txt"), "first");
            await allowTimedOutTestToFinish.promise;
          });

          test("subsequent test keeps its tmp dir after timed-out test cleans up", async () => {
            subsequentTestDir = tmpDirFixture.createNewTmpDir();
            const markerPath = path.join(subsequentTestDir, "second.txt");
            fs.writeFileSync(markerPath, "second");

            // Let the timed-out test exit and run its afterEach while this test is still active.
            allowTimedOutTestToFinish.resolve();
            await timedOutAfterEachFinished.promise;

            expect(fs.existsSync(timedOutTestDir)).to.equal(false);
            expect(fs.existsSync(subsequentTestDir)).to.equal(true);
            expect(fs.readFileSync(markerPath, "utf8")).to.equal("second");
          });
        },
      );

      suite(
        "delayed afterEach from timed-out attempt does not delete retry attempt dir",
        ({ afterEach }) => {
          const tmpDirFixture = new TmpDirFixture(afterEach);
          const allowAttempt1ToFinish = createBarrier();
          const attempt1AfterEachFinished = createBarrier();
          let attempt = 0;
          let afterEachCount = 0;

          afterEach("signal attempt 1 delayed afterEach completion", () => {
            afterEachCount++;
            if (afterEachCount === 1) {
              attempt1AfterEachFinished.resolve();
            }
          });

          test(
            "isolates retry attempt after first attempt times out",
            { timeout: 25, retries: 1 },
            async () => {
              attempt++;
              if (attempt === 1) {
                retryAttempt1Dir = tmpDirFixture.createNewTmpDir();
                fs.writeFileSync(path.join(retryAttempt1Dir, "attempt1.txt"), "attempt1");
                await allowAttempt1ToFinish.promise;
                return;
              }

              retryAttempt2Dir = tmpDirFixture.createNewTmpDir();
              const markerPath = path.join(retryAttempt2Dir, "attempt2.txt");
              fs.writeFileSync(markerPath, "attempt2");

              allowAttempt1ToFinish.resolve();
              await attempt1AfterEachFinished.promise;

              expect(fs.existsSync(retryAttempt1Dir)).to.equal(false);
              expect(fs.existsSync(retryAttempt2Dir)).to.equal(true);
              expect(fs.readFileSync(markerPath, "utf8")).to.equal("attempt2");
            },
          );
        },
      );

      suite("parallel tests with afterEach stay isolated", { parallel: true }, ({ afterEach }) => {
        const tmpDirFixture = new TmpDirFixture(afterEach);
        const slowCreatedDir = createBarrier();
        const fastAfterEachFinished = createBarrier();
        let afterEachCount = 0;

        afterEach("signal fast afterEach completion", () => {
          afterEachCount++;
          if (afterEachCount === 1) {
            fastAfterEachFinished.resolve();
          }
        });

        test("fast test cleans up only its own dir", async () => {
          parallelFastDir = tmpDirFixture.createNewTmpDir();
          fs.writeFileSync(path.join(parallelFastDir, "fast.txt"), "fast");
          await slowCreatedDir.promise;
        });

        test("slow test keeps its dir after fast test finishes", async () => {
          parallelSlowDir = tmpDirFixture.createNewTmpDir();
          const markerPath = path.join(parallelSlowDir, "slow.txt");
          fs.writeFileSync(markerPath, "slow");
          slowCreatedDir.resolve();

          await fastAfterEachFinished.promise;

          expect(fs.existsSync(parallelFastDir)).to.equal(false);
          expect(fs.existsSync(parallelSlowDir)).to.equal(true);
          expect(fs.readFileSync(markerPath, "utf8")).to.equal("slow");
        });
      });

      suite("beforeEach and test share the same cleanup scope", ({ beforeEach, afterEach }) => {
        const tmpDirFixture = new TmpDirFixture(afterEach);

        beforeEach("create dir in beforeEach", () => {
          beforeEachDir = tmpDirFixture.createNewTmpDir();
          fs.writeFileSync(path.join(beforeEachDir, "shared.txt"), "from-before-each");
        });

        test("reads dir created in beforeEach", () => {
          expect(fs.readFileSync(path.join(beforeEachDir, "shared.txt"), "utf8")).to.equal(
            "from-before-each",
          );
        });
      });

      suite("suite-level after cleans up both suite and test dirs", ({ before, after }) => {
        const tmpDirFixture = new TmpDirFixture(after);

        before("create suite dir", () => {
          suiteBeforeDir = tmpDirFixture.createNewTmpDir();
        });

        test("creates test dir under suite-level after fixture", () => {
          suiteTestDir = tmpDirFixture.createNewTmpDir();
          expect(fs.existsSync(suiteBeforeDir)).to.equal(true);
          expect(fs.existsSync(suiteTestDir)).to.equal(true);
        });
      });

      suite(
        "rmSync failure on one dir logs to stderr, deletes siblings, and runs later afterEach hooks",
        ({ afterEach }) => {
          const originalStderrWrite = process.stderr.write.bind(process.stderr);
          let stderrPatched = false;

          const tmpDirFixture = new TmpDirFixture(afterEach, (targetPath, options) => {
            if (targetPath === failingRmDir) {
              throw new Error("EBUSY");
            }
            fs.rmSync(targetPath, options);
          });

          afterEach("restore stderr and verify subsequent afterEach runs", () => {
            if (stderrPatched) {
              process.stderr.write = originalStderrWrite;
              stderrPatched = false;
            }
            subsequentAfterEachRan = true;
          });

          test("creates two dirs where first removal throws", () => {
            failingRmDir = tmpDirFixture.createNewTmpDir();
            siblingRmDir = tmpDirFixture.createNewTmpDir();
            stderrPatched = true;
            process.stderr.write = ((chunk: string | Uint8Array, ...args: any[]) => {
              const text = typeof chunk === "string" ? chunk : Buffer.from(chunk).toString("utf8");
              if (text.includes(failingRmDir)) {
                capturedRmErrors.push(text);
                return true;
              }
              return originalStderrWrite(chunk, ...args);
            }) as typeof process.stderr.write;
          });
        },
      );

      suite(
        "failing beforeEach dir is swept on remaining-dir cleanup",
        ({ beforeEach, afterEach }) => {
          const tmpDirFixture = new TmpDirFixture(afterEach);

          beforeEach("create dir then throw", () => {
            failingBeforeEachDir = tmpDirFixture.createNewTmpDir();
            throw new Error("beforeEach setup failure");
          });

          test("never runs because beforeEach failed", () => {
            expect.fail("should not execute");
          });
        },
      );

      suite(
        "unscoped before dir with afterEach fixture survives tests and is swept on exit",
        ({ before, afterEach }) => {
          const tmpDirFixture = new TmpDirFixture(afterEach);

          before("create unscoped suite dir", () => {
            unscopedBeforeDir = tmpDirFixture.createNewTmpDir();
            fs.writeFileSync(path.join(unscopedBeforeDir, "suite.txt"), "shared");
          });

          test("first test creates scoped dir without removing before dir", () => {
            unscopedScopedTestDir = tmpDirFixture.createNewTmpDir();
            expect(fs.existsSync(unscopedBeforeDir)).to.equal(true);
          });

          test("second test still sees unscoped before dir", () => {
            expect(fs.existsSync(unscopedScopedTestDir)).to.equal(false);
            expect(fs.readFileSync(path.join(unscopedBeforeDir, "suite.txt"), "utf8")).to.equal(
              "shared",
            );
          });
        },
      );

      suite(
        "additional fixture instances do not register extra exit listeners",
        ({ afterEach }) => {
          const fixtures = Array.from({ length: 12 }, () => new TmpDirFixture(afterEach));

          test("listener count stays constant across many fixtures", () => {
            fixtures[0].createNewTmpDir();
            const listenersBefore = process.listenerCount("exit");
            for (const fixture of fixtures.slice(1)) {
              fixture.createNewTmpDir();
            }
            subsequentCreateListenerDelta = process.listenerCount("exit") - listenersBefore;
          });
        },
      );
    });

    const results = await Runner.result();
    process.exitCode = 0;

    const outcomesByPath = results.map((result) => ({
      path: result.path,
      outcome: result.outcome,
    }));

    expect(outcomesByPath).to.deep.equal([
      {
        path: [
          "TmpDirFixture",
          "delayed afterEach from timed-out test does not delete next test dir",
          "times out while holding a tmp dir",
        ],
        outcome: "timeout",
      },
      {
        path: [
          "TmpDirFixture",
          "delayed afterEach from timed-out test does not delete next test dir",
          "subsequent test keeps its tmp dir after timed-out test cleans up",
        ],
        outcome: "passed",
      },
      {
        path: [
          "TmpDirFixture",
          "delayed afterEach from timed-out attempt does not delete retry attempt dir",
          "isolates retry attempt after first attempt times out",
        ],
        outcome: "passed",
      },
      {
        path: [
          "TmpDirFixture",
          "parallel tests with afterEach stay isolated",
          "fast test cleans up only its own dir",
        ],
        outcome: "passed",
      },
      {
        path: [
          "TmpDirFixture",
          "parallel tests with afterEach stay isolated",
          "slow test keeps its dir after fast test finishes",
        ],
        outcome: "passed",
      },
      {
        path: [
          "TmpDirFixture",
          "beforeEach and test share the same cleanup scope",
          "reads dir created in beforeEach",
        ],
        outcome: "passed",
      },
      {
        path: [
          "TmpDirFixture",
          "suite-level after cleans up both suite and test dirs",
          "creates test dir under suite-level after fixture",
        ],
        outcome: "passed",
      },
      {
        path: [
          "TmpDirFixture",
          "rmSync failure on one dir logs to stderr, deletes siblings, and runs later afterEach hooks",
          "creates two dirs where first removal throws",
        ],
        outcome: "passed",
      },
      {
        path: [
          "TmpDirFixture",
          "failing beforeEach dir is swept on remaining-dir cleanup",
          "never runs because beforeEach failed",
          "create dir then throw (hook)",
        ],
        outcome: "failed",
      },
      {
        path: [
          "TmpDirFixture",
          "failing beforeEach dir is swept on remaining-dir cleanup",
          "never runs because beforeEach failed",
        ],
        outcome: "failed",
      },
      {
        path: [
          "TmpDirFixture",
          "unscoped before dir with afterEach fixture survives tests and is swept on exit",
          "first test creates scoped dir without removing before dir",
        ],
        outcome: "passed",
      },
      {
        path: [
          "TmpDirFixture",
          "unscoped before dir with afterEach fixture survives tests and is swept on exit",
          "second test still sees unscoped before dir",
        ],
        outcome: "passed",
      },
      {
        path: [
          "TmpDirFixture",
          "additional fixture instances do not register extra exit listeners",
          "listener count stays constant across many fixtures",
        ],
        outcome: "passed",
      },
    ]);

    // Subsequent fixtures must not register additional process exit listeners.
    expect(subsequentCreateListenerDelta).to.equal(0);

    // Sibling dir and later afterEach hook must succeed, and the error must be logged to stderr.
    expect(subsequentAfterEachRan).to.equal(true);
    expect(fs.existsSync(siblingRmDir)).to.equal(false);
    expect(capturedRmErrors).to.have.lengthOf(1);
    expect(capturedRmErrors[0]).to.include(`Could not remove ${failingRmDir}: Error: EBUSY`);

    // Directories cleaned up by normal afterEach / after hooks must already be gone.
    for (const dir of [
      timedOutTestDir,
      subsequentTestDir,
      retryAttempt1Dir,
      retryAttempt2Dir,
      parallelFastDir,
      parallelSlowDir,
      beforeEachDir,
      suiteBeforeDir,
      suiteTestDir,
      siblingRmDir,
      unscopedScopedTestDir,
    ]) {
      expect(dir).to.not.equal("");
      expect(fs.existsSync(dir)).to.equal(false);
    }

    // Directories left behind by failed rmSync, failing beforeEach, or unscoped before()
    // remain tracked and are swept by the process-exit cleanup helper.
    for (const dir of [failingRmDir, failingBeforeEachDir, unscopedBeforeDir]) {
      expect(dir).to.not.equal("");
      expect(fs.existsSync(dir)).to.equal(true);
    }

    TmpDirFixture.cleanupRemainingTmpDirs();

    for (const dir of [failingRmDir, failingBeforeEachDir, unscopedBeforeDir]) {
      expect(fs.existsSync(dir)).to.equal(false);
    }

    // End-to-end verification of the real `process.once("exit")` path in a child Node process.
    const childTmpRoot = fs.mkdtempSync(path.join(process.env.TEST_TMPDIR, "exit_cleanup_child_"));
    const markerFile = path.join(childTmpRoot, "orphan_path.txt");
    try {
      execFileSync(process.execPath, [...process.execArgv, process.argv[1]], {
        env: {
          ...process.env,
          TEST_TMPDIR: childTmpRoot,
          [EXIT_SUBPROCESS_MARKER_ENV]: markerFile,
        },
        stdio: "pipe",
      });
      const childOrphanDir = fs.readFileSync(markerFile, "utf8").trim();
      expect(childOrphanDir).to.not.equal("");
      expect(childOrphanDir.startsWith(childTmpRoot)).to.equal(true);
      expect(fs.existsSync(childOrphanDir)).to.equal(false);
    } finally {
      fs.rmSync(childTmpRoot, { recursive: true, force: true });
    }
  } catch (e) {
    console.error(e);
    process.exit(1);
  }

  process.exit(0);
})();
