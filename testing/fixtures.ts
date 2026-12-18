import * as fs from "fs";
import * as path from "path";

import { getCurrentTestExecutionScope, IHookHandler } from "df/testing";

const RM_SYNC_OPTIONS: fs.RmOptions = { recursive: true, force: true, maxRetries: 2 };

// TmpDirFixture can be used to create unique temporary directories which will be cleaned up
// at the end of a test run. Intended for use within bazel tests.
// When wired to `afterEach`, cleanup is scoped to directories created by the current test
// execution so timed-out or parallel tests cannot delete another active test's directory.
// Directories created outside a test execution (e.g. in `before()` or the suite body) on an
// `afterEach`-wired fixture are not removed by `afterEach`; they remain available across tests
// and are swept at process exit.
// When wired to `after`, all tracked directories (suite-level and any remaining test-scoped ones)
// are cleaned up at suite teardown.
// Scoping relies on AsyncLocalStorage: if createNewTmpDir() is ever called from a callback
// executed on a shared queue or pool created outside the test, it may see a wrong or missing
// test scope.
// Any directories left behind (e.g. from a failing `beforeEach`, an unsettled timed-out test, or a
// transient filesystem lock during teardown) are swept on a best-effort basis at process exit.
export class TmpDirFixture {
  private static dirCounter = 0;
  private static activeTmpDirPaths = new Set<string>();
  private static exitCleanupRegistered = false;

  private static registerExitCleanup() {
    if (TmpDirFixture.exitCleanupRegistered) {
      return;
    }
    TmpDirFixture.exitCleanupRegistered = true;
    process.once("exit", () => {
      TmpDirFixture.cleanupRemainingTmpDirs();
    });
  }

  /**
   * @internal Intended for unit testing only (`testing/fixtures_test.ts`).
   * Best-effort removal of any directories still tracked across all `TmpDirFixture` instances.
   * Registered automatically on `process.once("exit")` when the first directory is created.
   */
  public static cleanupRemainingTmpDirs() {
    TmpDirFixture.rmPaths([...TmpDirFixture.activeTmpDirPaths]);
  }

  private static rmPaths(paths: Iterable<string>, rmSync: typeof fs.rmSync = fs.rmSync) {
    for (const tmpPath of paths) {
      try {
        rmSync(tmpPath, RM_SYNC_OPTIONS);
        TmpDirFixture.activeTmpDirPaths.delete(tmpPath);
      } catch (e) {
        // Best-effort cleanup: log the failure, continue removing remaining paths, and keep
        // failed ones in activeTmpDirPaths so process-exit cleanup can retry.
        process.stderr.write(`Could not remove ${tmpPath}: ${e}\n`);
      }
    }
  }

  private scopedTmpDirPaths = new Map<symbol, Set<string>>();
  private unscopedTmpDirPaths = new Set<string>();

  /**
   * @param tearDown Suite teardown hook (`afterEach` or `after`).
   * @param rmSync `@internal` Intended for unit testing only (`testing/fixtures_test.ts`).
   */
  constructor(
    tearDown: IHookHandler,
    private readonly rmSync: typeof fs.rmSync = fs.rmSync,
  ) {
    tearDown("delete tmp directories", () => this.rmTmpDirs());
  }

  public createNewTmpDir() {
    // TEST_TMPDIR is set by bazel.
    const tmpDirPath = path.resolve(
      path.join(process.env.TEST_TMPDIR, `tmp_dir_${TmpDirFixture.dirCounter++}`),
    );
    fs.mkdirSync(tmpDirPath);
    TmpDirFixture.registerExitCleanup();
    TmpDirFixture.activeTmpDirPaths.add(tmpDirPath);
    const scope = getCurrentTestExecutionScope();
    if (scope) {
      let scopeDirs = this.scopedTmpDirPaths.get(scope);
      if (!scopeDirs) {
        scopeDirs = new Set<string>();
        this.scopedTmpDirPaths.set(scope, scopeDirs);
      }
      scopeDirs.add(tmpDirPath);
    } else {
      this.unscopedTmpDirPaths.add(tmpDirPath);
    }
    return tmpDirPath;
  }

  private rmTmpDirs() {
    const scope = getCurrentTestExecutionScope();
    if (scope) {
      const scopeDirs = this.scopedTmpDirPaths.get(scope);
      if (!scopeDirs) {
        return;
      }
      this.scopedTmpDirPaths.delete(scope);
      TmpDirFixture.rmPaths(scopeDirs, this.rmSync);
      return;
    }

    const pathsToRemove = [...this.unscopedTmpDirPaths];
    this.unscopedTmpDirPaths.clear();
    for (const scopeDirs of this.scopedTmpDirPaths.values()) {
      for (const tmpPath of scopeDirs) {
        pathsToRemove.push(tmpPath);
      }
    }
    this.scopedTmpDirPaths.clear();
    TmpDirFixture.rmPaths(pathsToRemove, this.rmSync);
  }
}
