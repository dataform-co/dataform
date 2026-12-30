import { expect } from "chai";
import { execFile } from "child_process";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";

import { cliEntryPointPath } from "df/cli/index_test_base";
import { getProcessResult, suite, test } from "df/testing";

async function runCliWithNodeVersion(nodeVersion: string | undefined) {
  const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "df-node-version-test-"));
  const preloadPath = path.join(tempDir, "preload.js");
  const nextVersions =
    nodeVersion === undefined
      ? `{ ...process.versions, node: undefined }`
      : `{ ...process.versions, node: ${JSON.stringify(nodeVersion)} }`;
  fs.writeFileSync(
    preloadPath,
    `Object.defineProperty(process, "versions", { value: ${nextVersions}, configurable: true });\n`,
    "utf8",
  );
  try {
    return await getProcessResult(
      execFile(process.execPath, ["--require", preloadPath, cliEntryPointPath]),
    );
  } finally {
    fs.rmSync(tempDir, { recursive: true, force: true });
  }
}

suite("binary run", () => {
  test("CLI runs successfully when invoked directly as a binary", async () => {
    const result = await getProcessResult(execFile(cliEntryPointPath));
    expect(result.exitCode).equals(0);
    const err = result.stderr;
    expect(err).to.include("dataform [command]");
  });

  ["20.18.3", "22.12.0", "22.24.0", "24.14.1", undefined].forEach((unsupportedVersion) => {
    test(`CLI fails cleanly below Node 24.15.0 (${unsupportedVersion ?? "missing"})`, async () => {
      const result = await runCliWithNodeVersion(unsupportedVersion);
      expect(result.exitCode).equals(1);
      expect(result.stderr).to.include("24.15.0");
      expect(result.stderr).to.include(unsupportedVersion ? `v${unsupportedVersion}` : "unknown");
      expect(result.stderr).to.not.include("ERR_REQUIRE_ESM");
    });
  });

  test("CLI runs cleanly at exact minimum Node 24.15.0", async () => {
    const result = await runCliWithNodeVersion("24.15.0");
    expect(result.exitCode).equals(0);
    expect(result.stderr).to.include("dataform [command]");
  });
});
