import { expect } from "chai";
import * as fs from "fs-extra";
import * as path from "path";
import { pathToFileURL } from "url";

import { suite, test } from "df/testing";
import { TmpDirFixture } from "df/testing/fixtures";

const collector = require("df/testing/coverage-collector");

/** Encodes a single signed integer as Base64-VLQ for test source maps. */
function encodeVlq(value: number): string {
  const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let vlq = value < 0 ? (-value << 1) + 1 : value << 1;
  let out = "";
  do {
    let digit = vlq & 31;
    vlq >>>= 5;
    if (vlq > 0) {
      digit |= 32;
    }
    out += alphabet[digit];
  } while (vlq > 0);
  return out;
}

/** Encodes an array of per-line 4-tuple segments `[genCol, srcIdx, origLine, origCol]` into v3 mappings. */
function encodeMappings(lines: Array<Array<[number, number, number, number]>>): string {
  let prevSrc = 0;
  let prevOrigLine = 0;
  let prevOrigCol = 0;
  return lines
    .map((row) => {
      let prevGenCol = 0;
      return row
        .map(([genCol, srcIdx, origLine, origCol]) => {
          const seg =
            encodeVlq(genCol - prevGenCol) +
            encodeVlq(srcIdx - prevSrc) +
            encodeVlq(origLine - prevOrigLine) +
            encodeVlq(origCol - prevOrigCol);
          prevGenCol = genCol;
          prevSrc = srcIdx;
          prevOrigLine = origLine;
          prevOrigCol = origCol;
          return seg;
        })
        .join(",");
    })
    .join(";");
}

suite("coverage-collector", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  test("decodeVlqMappings decodes multi-line source map mappings including negative deltas", () => {
    const mappings = encodeMappings([
      [],
      [
        [0, 0, 2, 0],
        [9, 0, 2, 12],
      ],
      [[2, 0, 1, 4]],
    ]);
    expect(collector.decodeVlqMappings(mappings)).to.deep.equal([
      [],
      [
        { genCol: 0, sourceIdx: 0, origLine: 2, origCol: 0 },
        { genCol: 9, sourceIdx: 0, origLine: 2, origCol: 12 },
      ],
      [{ genCol: 2, sourceIdx: 0, origLine: 1, origCol: 4 }],
    ]);
  });

  test("flattenV8Ranges resolves nested ranges so innermost overrides outer", () => {
    const functions = [
      { functionName: "", ranges: [{ startOffset: 0, endOffset: 100, count: 1 }] },
      { functionName: "uncovered", ranges: [{ startOffset: 20, endOffset: 50, count: 0 }] },
      {
        functionName: "branchy",
        ranges: [
          { startOffset: 60, endOffset: 90, count: 3 },
          { startOffset: 70, endOffset: 80, count: 0 },
        ],
      },
    ];
    const { segments, prefixOffset } = collector.flattenV8Ranges(functions, 100);
    expect(prefixOffset).to.equal(0);
    expect(segments).to.deep.equal([
      { start: 0, end: 20, count: 1 },
      { start: 20, end: 50, count: 0 },
      { start: 50, end: 60, count: 1 },
      { start: 60, end: 70, count: 3 },
      { start: 70, end: 80, count: 0 },
      { start: 80, end: 90, count: 3 },
      { start: 90, end: 100, count: 1 },
    ]);
    expect(collector.lookupCount(segments, 10)).to.equal(1);
    expect(collector.lookupCount(segments, 25)).to.equal(0);
    expect(collector.lookupCount(segments, 65)).to.equal(3);
    expect(collector.lookupCount(segments, 75)).to.equal(0);
  });

  test("flattenV8Ranges adjusts for VmRunner strict-mode prefix offset", () => {
    const prefix = '"use strict";\n';
    const sourceLength = 80;
    const functions = [
      {
        functionName: "",
        ranges: [{ startOffset: 0, endOffset: sourceLength + prefix.length, count: 1 }],
      },
      {
        functionName: "uncalled",
        ranges: [{ startOffset: 10 + prefix.length, endOffset: 40 + prefix.length, count: 0 }],
      },
    ];
    const { segments, prefixOffset } = collector.flattenV8Ranges(functions, sourceLength);
    expect(prefixOffset).to.equal(prefix.length);
    expect(collector.lookupCount(segments, 5)).to.equal(1);
    expect(collector.lookupCount(segments, 15)).to.equal(0);
    expect(collector.lookupCount(segments, 50)).to.equal(1);
  });

  test("parseManifest normalizes bazel-out bin prefixes while preserving manifest SF paths", () => {
    const map = collector.parseManifest(
      "sqlx/lexer.ts\nbazel-out/k8-fastbuild/bin/core/version.ts\n\n",
    );
    expect(map.get("sqlx/lexer.ts")).to.equal("sqlx/lexer.ts");
    expect(map.get("core/version.ts")).to.equal("bazel-out/k8-fastbuild/bin/core/version.ts");
  });

  test("collectCoverage maps executed, child-process, VM, and uncovered files to LCOV", () => {
    const tmpDir = tmpDirFixture.createNewTmpDir();
    const runfilesRoot = path.join(tmpDir, "runfiles", "_main");
    const execroot = path.join(tmpDir, "execroot", "_main");
    const coverageDir = path.join(tmpDir, "coverage");
    const manifestPath = path.join(tmpDir, "manifest.txt");
    const outputFile = path.join(tmpDir, "out", "coverage.dat");

    fs.ensureDirSync(path.join(runfilesRoot, "pkg"));
    fs.ensureDirSync(path.join(execroot, "bazel-out", "k8-fastbuild", "bin", "pkg"));
    fs.ensureDirSync(coverageDir);

    // File 1: executed via require() in root + child process.
    const js1 = [
      '"use strict";',
      "function add(a, b) {",
      "  return a + b;",
      "}",
      "function unused(x) {",
      "  return x * 2;",
      "}",
      "",
    ].join("\n");
    const map1 = {
      version: 3,
      file: "math.js",
      sources: ["math.ts"],
      mappings: encodeMappings([
        [], // "use strict"; (generated boilerplate)
        [[0, 0, 0, 0]], // function add -> TS line 1
        [[2, 0, 1, 2]], // return a + b -> TS line 2
        [[0, 0, 2, 0]], // } (pure punctuation, skipped)
        [[0, 0, 4, 0]], // function unused -> TS line 5
        [[2, 0, 5, 2]], // return x * 2 -> TS line 6
        [[0, 0, 6, 0]], // } (pure punctuation, skipped)
      ]),
    };
    const js1Path = path.join(runfilesRoot, "pkg", "math.js");
    fs.writeFileSync(js1Path, `${js1}//# sourceMappingURL=math.js.map\n`);
    fs.writeFileSync(`${js1Path}.map`, JSON.stringify(map1));

    // File 2: executed inside VmRunner from execroot bin path (raw path, not file://, + 14-byte prefix).
    const js2 = ["function vmFn() {", "  return 42;", "}", ""].join("\n");
    const map2 = {
      version: 3,
      file: "vm_lib.js",
      sources: ["vm_lib.ts"],
      mappings: encodeMappings([[[0, 0, 0, 0]], [[2, 0, 1, 2]], [[0, 0, 2, 0]]]),
    };
    const js2ExecPath = path.join(execroot, "bazel-out", "k8-fastbuild", "bin", "pkg", "vm_lib.js");
    fs.writeFileSync(js2ExecPath, `${js2}//# sourceMappingURL=vm_lib.js.map\n`);
    fs.writeFileSync(`${js2ExecPath}.map`, JSON.stringify(map2));

    // File 3: listed in manifest, never executed (should emit 0-hit DA entries).
    const js3 = ["function neverRun() {", "  return 0;", "}", ""].join("\n");
    const map3 = {
      version: 3,
      file: "uncovered.js",
      sources: ["uncovered.ts"],
      mappings: encodeMappings([[[0, 0, 0, 0]], [[2, 0, 1, 2]], [[0, 0, 2, 0]]]),
    };
    const js3Path = path.join(runfilesRoot, "pkg", "uncovered.js");
    fs.writeFileSync(js3Path, `${js3}//# sourceMappingURL=uncovered.js.map\n`);
    fs.writeFileSync(`${js3Path}.map`, JSON.stringify(map3));

    fs.writeFileSync(manifestPath, "pkg/math.ts\npkg/vm_lib.ts\npkg/uncovered.ts\n");

    const js1Full = fs.readFileSync(js1Path, "utf8");
    const addStart = js1Full.indexOf("function add");
    const addEnd = js1Full.indexOf("\nfunction unused");
    const unusedStart = js1Full.indexOf("function unused");
    const unusedEnd = js1Full.indexOf("\n//#");

    // Profile 1 (root): calls add() once, never calls unused().
    fs.writeJsonSync(path.join(coverageDir, "coverage-1.json"), {
      result: [
        {
          scriptId: "1",
          url: pathToFileURL(js1Path).href,
          functions: [
            { functionName: "", ranges: [{ startOffset: 0, endOffset: js1Full.length, count: 1 }] },
            {
              functionName: "add",
              ranges: [{ startOffset: addStart, endOffset: addEnd, count: 1 }],
            },
            {
              functionName: "unused",
              ranges: [{ startOffset: unusedStart, endOffset: unusedEnd, count: 0 }],
            },
          ],
        },
        {
          // Ignored third-party script outside manifest.
          scriptId: "2",
          url: pathToFileURL(path.join(runfilesRoot, "node_modules", "foo", "index.js")).href,
          functions: [{ functionName: "", ranges: [{ startOffset: 0, endOffset: 10, count: 1 }] }],
        },
      ],
    });

    // Profile 2 (child + VM): calls add() 2 more times and executes vmFn() once with 14-byte VM prefix.
    const js2Full = fs.readFileSync(js2ExecPath, "utf8");
    const vmPrefix = '"use strict";\n'.length;
    fs.writeJsonSync(path.join(coverageDir, "coverage-2.json"), {
      result: [
        {
          scriptId: "1",
          url: pathToFileURL(js1Path).href,
          functions: [
            { functionName: "", ranges: [{ startOffset: 0, endOffset: js1Full.length, count: 1 }] },
            {
              functionName: "add",
              ranges: [{ startOffset: addStart, endOffset: addEnd, count: 2 }],
            },
            {
              functionName: "unused",
              ranges: [{ startOffset: unusedStart, endOffset: unusedEnd, count: 0 }],
            },
          ],
        },
        {
          scriptId: "2",
          url: js2ExecPath,
          functions: [
            {
              functionName: "",
              ranges: [{ startOffset: 0, endOffset: js2Full.length + vmPrefix, count: 1 }],
            },
            {
              functionName: "vmFn",
              ranges: [
                { startOffset: vmPrefix, endOffset: js2Full.indexOf("\n//#") + vmPrefix, count: 1 },
              ],
            },
          ],
        },
      ],
    });

    const lcov = collector.collectCoverage({
      coverageDir,
      manifestPath,
      outputFile,
      runfilesRoot,
      execroot,
    });

    expect(fs.readFileSync(outputFile, "utf8")).to.equal(lcov);
    expect(lcov).to.equal(
      [
        "TN:",
        "SF:pkg/math.ts",
        "FN:1,add",
        "FN:5,unused",
        "FNDA:3,add",
        "FNDA:0,unused",
        "FNF:2",
        "FNH:1",
        "DA:1,3",
        "DA:2,3",
        "DA:5,0",
        "DA:6,0",
        "LF:4",
        "LH:2",
        "end_of_record",
        "TN:",
        "SF:pkg/uncovered.ts",
        "FNF:0",
        "FNH:0",
        "DA:1,0",
        "DA:2,0",
        "LF:2",
        "LH:0",
        "end_of_record",
        "TN:",
        "SF:pkg/vm_lib.ts",
        "FN:1,vmFn",
        "FNDA:1,vmFn",
        "FNF:1",
        "FNH:1",
        "DA:1,1",
        "DA:2,1",
        "LF:2",
        "LH:2",
        "end_of_record",
        "",
      ].join("\n"),
    );
  });
});
