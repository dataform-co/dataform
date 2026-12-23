// Converts V8 precise coverage profiles written under `bazel coverage` into
// TypeScript-mapped LCOV written to COVERAGE_OUTPUT_FILE.
//
// aspect_rules_js's bootstrap (`coverage.cjs`) collects V8 coverage profiles into
// COVERAGE_DIR for the root test process and its children, then runs its bundled c8
// report generator on process exit. Because that c8 setup filters against
// COVERAGE_MANIFEST (which lists .ts sources from ts_project) before source-map
// remapping, compiled .js files are dropped and its generated report is empty.
// Registering our exit listener via `process.on("exit", ...)` runs after `coverage.cjs`
// has flushed the root process's V8 profile to COVERAGE_DIR and populates
// COVERAGE_OUTPUT_FILE (and `_rules_js_report.lcov` under split post-processing)
// before Bazel's `_lcov_merger` combines all per-test reports.

"use strict";

const fs = require("fs");
const Module = require("module");
const path = require("path");
const { fileURLToPath } = require("url");
const { isMainThread } = require("worker_threads");

const BAZEL_OUT_BIN_RE = /^bazel-out\/[^/]+\/bin\/(.+)$/;
const BAZEL_OUT_BIN_ABS_RE = /\/bazel-out\/[^/]+\/bin\/(.+)$/;
const PURE_PUNCTUATION_RE = /^[\s{};,)\]]+$/;
const SOURCE_MAP_URL_RE = /\/\/[#@]\s*sourceMappingURL=([^\s'"]+)\s*$/gm;

const BASE64_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const BASE64_LOOKUP = new Int8Array(128).fill(-1);
for (let i = 0; i < BASE64_CHARS.length; i++) {
  BASE64_LOOKUP[BASE64_CHARS.charCodeAt(i)] = i;
}

/**
 * Decodes a Source Map v3 VLQ `mappings` string into per-generated-line arrays of
 * `{ genCol, sourceIdx, origLine, origCol }` (all 0-based).
 */
function decodeVlqMappings(mappings) {
  const lines = [];
  if (!mappings) {
    return lines;
  }

  let sourceIdx = 0;
  let origLine = 0;
  let origCol = 0;
  let line = [];
  let genCol = 0;
  let pos = 0;
  const len = mappings.length;

  function decodeVlq() {
    let result = 0;
    let shift = 0;
    let continuation = true;
    while (continuation) {
      if (pos >= len) {
        throw new Error("Unexpected end of VLQ mapping");
      }
      const code = mappings.charCodeAt(pos++);
      const digit = code < 128 ? BASE64_LOOKUP[code] : -1;
      if (digit < 0) {
        throw new Error(`Invalid base64 character in VLQ mapping: ${mappings[pos - 1]}`);
      }
      continuation = (digit & 32) !== 0;
      result += (digit & 31) << shift;
      shift += 5;
    }
    const isNegative = (result & 1) === 1;
    const magnitude = result >> 1;
    return isNegative ? -magnitude : magnitude;
  }

  while (pos < len) {
    const ch = mappings[pos];
    if (ch === ";") {
      lines.push(line);
      line = [];
      genCol = 0;
      pos++;
      continue;
    }
    if (ch === ",") {
      pos++;
      continue;
    }

    genCol += decodeVlq();
    if (pos < len && mappings[pos] !== "," && mappings[pos] !== ";") {
      sourceIdx += decodeVlq();
      origLine += decodeVlq();
      origCol += decodeVlq();
      if (pos < len && mappings[pos] !== "," && mappings[pos] !== ";") {
        // Optional name index; unused for line/function coverage.
        decodeVlq();
      }
      line.push({ genCol, sourceIdx, origLine, origCol });
    } else {
      // 1-field unmapped segment terminates the preceding mapped span.
      line.push({ genCol, sourceIdx: -1, origLine: -1, origCol: -1 });
    }
  }
  lines.push(line);
  return lines;
}

/**
 * Returns byte offsets of the start of every 0-based line in `text`.
 */
function buildLineStarts(text) {
  const starts = [0];
  for (let i = 0; i < text.length; i++) {
    if (text.charCodeAt(i) === 10) {
      starts.push(i + 1);
    }
  }
  return starts;
}

/**
 * Computes the V8 script prefix offset (e.g. 0 for Node CJS compileFunction, 14 for
 * VmRunner's `"use strict";\n` prefix, or Module.wrapper[0].length on legacy CJS) so
 * V8 byte offsets align with `jsSource` byte offsets.
 */
function computePrefixOffset(functions, sourceLength) {
  if (!functions || functions.length === 0) {
    return 0;
  }
  const rootRanges = functions[0].ranges;
  if (!rootRanges || rootRanges.length === 0) {
    return 0;
  }
  const root = rootRanges[0];
  if (root.startOffset !== 0 || root.endOffset <= sourceLength) {
    return 0;
  }
  if (
    Array.isArray(Module.wrapper) &&
    Module.wrapper.length === 2 &&
    root.endOffset === sourceLength + Module.wrapper[0].length + Module.wrapper[1].length
  ) {
    return Module.wrapper[0].length;
  }
  return root.endOffset - sourceLength;
}

/**
 * Flattens nested V8 coverage ranges across all functions of a single script execution
 * into sorted, non-overlapping `{ start, end, count }` segments in `jsSource` offsets.
 * Innermost ranges override outer ranges (matching V8's block coverage model).
 */
function flattenV8Ranges(functions, sourceLength) {
  const prefixOffset = computePrefixOffset(functions, sourceLength);
  const raw = [];
  let order = 0;

  for (const fn of functions || []) {
    for (const r of fn.ranges || []) {
      const start = Math.max(0, Math.min(sourceLength, r.startOffset - prefixOffset));
      const end = Math.max(0, Math.min(sourceLength, r.endOffset - prefixOffset));
      if (start < end) {
        raw.push({ start, end, count: r.count, order: order++ });
      }
    }
  }

  raw.sort((a, b) => a.start - b.start || b.end - a.end || a.order - b.order);

  const segments = [];
  const stack = [];
  let pos = 0;

  function emit(to) {
    if (to <= pos) {
      return;
    }
    if (stack.length > 0) {
      const count = stack[stack.length - 1].count;
      const last = segments.length > 0 ? segments[segments.length - 1] : null;
      if (last && last.end === pos && last.count === count) {
        last.end = to;
      } else {
        segments.push({ start: pos, end: to, count });
      }
    }
    pos = to;
  }

  for (const r of raw) {
    while (stack.length > 0 && stack[stack.length - 1].end <= r.start) {
      emit(stack[stack.length - 1].end);
      stack.pop();
    }
    emit(r.start);
    stack.push(r);
  }

  while (stack.length > 0) {
    emit(stack[stack.length - 1].end);
    stack.pop();
  }

  return { segments, prefixOffset };
}

/**
 * Binary-searches sorted disjoint segments for the execution count at `offset`.
 */
function lookupCount(segments, offset) {
  let lo = 0;
  let hi = segments.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    const seg = segments[mid];
    if (offset < seg.start) {
      hi = mid - 1;
    } else if (offset >= seg.end) {
      lo = mid + 1;
    } else {
      return seg.count;
    }
  }
  return 0;
}

/**
 * Binary-searches `lineStarts` to convert a byte `offset` into 0-based `{ line, col }`.
 */
function offsetToLineCol(lineStarts, offset) {
  let lo = 0;
  let hi = lineStarts.length - 1;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (lineStarts[mid] <= offset) {
      lo = mid;
    } else {
      hi = mid - 1;
    }
  }
  return { line: lo, col: offset - lineStarts[lo] };
}

function toPosix(p) {
  return p.split(path.sep).join("/");
}

/**
 * Resolves each entry in `sourceMap.sources` relative to `relJsPath`'s directory into a
 * workspace-relative POSIX path.
 */
function resolveSourceMapSources(relJsPath, sourceMap) {
  const jsDir = path.posix.dirname(relJsPath);
  const sourceRoot = sourceMap.sourceRoot ? toPosix(sourceMap.sourceRoot) : "";
  return (sourceMap.sources || []).map((src) => {
    const combined = sourceRoot ? path.posix.join(sourceRoot, toPosix(src)) : toPosix(src);
    return path.posix.normalize(jsDir === "." ? combined : path.posix.join(jsDir, combined));
  });
}

/**
 * Maps a compiled JS file and its V8 function coverage (or `null` for an unexecuted file)
 * through `sourceMap` into per-original-source `{ lines: Map<line1, hits>, functions: Map<key, { line, name, hits }> }`.
 * Only original sources present in `allowedLogicalPaths` are recorded.
 */
function mapScriptCoverage(relJsPath, jsSource, sourceMap, functions, allowedLogicalPaths) {
  const resolvedSources = resolveSourceMapSources(relJsPath, sourceMap);
  const matchingSourceIndices = new Map();
  for (let i = 0; i < resolvedSources.length; i++) {
    if (allowedLogicalPaths.has(resolvedSources[i])) {
      matchingSourceIndices.set(i, resolvedSources[i]);
    }
  }
  if (matchingSourceIndices.size === 0) {
    return new Map();
  }

  const decodedLines = decodeVlqMappings(sourceMap.mappings);
  const lineStarts = buildLineStarts(jsSource);
  const flattened = functions ? flattenV8Ranges(functions, jsSource.length) : null;
  const segments = flattened ? flattened.segments : null;
  const prefixOffset = flattened ? flattened.prefixOffset : 0;

  const perSource = new Map();
  function getRecord(logicalPath) {
    let rec = perSource.get(logicalPath);
    if (!rec) {
      rec = { lines: new Map(), functions: new Map() };
      perSource.set(logicalPath, rec);
    }
    return rec;
  }

  for (let genLine = 0; genLine < decodedLines.length && genLine < lineStarts.length; genLine++) {
    const row = decodedLines[genLine];
    if (row.length === 0) {
      continue;
    }
    const lineStart = lineStarts[genLine];
    const lineEnd = genLine + 1 < lineStarts.length ? lineStarts[genLine + 1] : jsSource.length;

    for (let i = 0; i < row.length; i++) {
      const seg = row[i];
      const logicalPath = seg.sourceIdx >= 0 ? matchingSourceIndices.get(seg.sourceIdx) : undefined;
      if (!logicalPath) {
        continue;
      }

      const segStart = lineStart + seg.genCol;
      const segEnd = i + 1 < row.length ? lineStart + row[i + 1].genCol : lineEnd;
      if (segStart >= lineEnd || segStart >= segEnd) {
        continue;
      }

      const slice = jsSource.slice(segStart, Math.min(segEnd, lineEnd));
      if (PURE_PUNCTUATION_RE.test(slice)) {
        continue;
      }

      let tokOffset = segStart;
      while (tokOffset < segEnd && /\s/.test(jsSource[tokOffset])) {
        tokOffset++;
      }

      const hits = segments ? lookupCount(segments, tokOffset) : 0;
      const line1 = seg.origLine + 1;
      const rec = getRecord(logicalPath);
      const prev = rec.lines.get(line1);
      if (prev === undefined || hits > prev) {
        rec.lines.set(line1, hits);
      }
    }
  }

  if (functions) {
    for (const fn of functions) {
      if (!fn.ranges || fn.ranges.length === 0) {
        continue;
      }
      const r = fn.ranges[0];
      if (!fn.functionName && r.startOffset === 0) {
        // Top-level module wrapper, not a user function.
        continue;
      }
      const jsOffset = Math.max(0, Math.min(jsSource.length, r.startOffset - prefixOffset));
      const { line: genLine, col: genCol } = offsetToLineCol(lineStarts, jsOffset);
      const row = decodedLines[genLine];
      if (!row || row.length === 0) {
        continue;
      }
      // Pick the first mapped segment at or after genCol on this line, or fall back to
      // the last mapped segment before it (skipping 1-field unmapped sentinels).
      let mapped = null;
      for (let i = 0; i < row.length; i++) {
        if (row[i].sourceIdx < 0) {
          continue;
        }
        mapped = row[i];
        if (row[i].genCol >= genCol) {
          break;
        }
      }
      if (!mapped) {
        continue;
      }
      const logicalPath = matchingSourceIndices.get(mapped.sourceIdx);
      if (!logicalPath) {
        continue;
      }
      const origLine1 = mapped.origLine + 1;
      const baseName = (fn.functionName || "(anonymous)").replace(/[\r\n]+/g, " ");
      // Always qualify with line:col so function names stay identical across tests even
      // when V8 lazy-parses different subsets of nested functions per test target.
      const name = `${baseName}@L${origLine1}:${mapped.origCol}`;
      const rec = getRecord(logicalPath);
      const existing = rec.functions.get(name);
      if (existing) {
        existing.hits += r.count;
      } else {
        rec.functions.set(name, { line: origLine1, name, hits: r.count });
      }
    }
  }

  return perSource;
}

/**
 * Merges `srcRecord` into `dstRecord` by summing line and function hit counts.
 */
function mergeRecords(dstRecord, srcRecord) {
  for (const [line, hits] of srcRecord.lines.entries()) {
    dstRecord.lines.set(line, (dstRecord.lines.get(line) || 0) + hits);
  }
  for (const [key, fn] of srcRecord.functions.entries()) {
    const existing = dstRecord.functions.get(key);
    if (existing) {
      existing.hits += fn.hits;
    } else {
      dstRecord.functions.set(key, { line: fn.line, name: fn.name, hits: fn.hits });
    }
  }
}

/**
 * Formats merged per-file coverage records as a deterministic LCOV string.
 * `recordsBySf` maps the LCOV `SF:` path to `{ lines: Map<line1, hits>, functions: Map<key, { line, name, hits }> }`.
 */
function formatLcov(recordsBySf) {
  const out = [];
  const sortedSfs = Array.from(recordsBySf.keys()).sort();

  for (const sf of sortedSfs) {
    const rec = recordsBySf.get(sf);
    out.push("TN:");
    out.push(`SF:${sf}`);

    const fns = Array.from(rec.functions.values()).sort(
      (a, b) => a.line - b.line || a.name.localeCompare(b.name),
    );
    let fnHit = 0;
    for (const fn of fns) {
      if (fn.hits > 0) {
        fnHit++;
      }
      out.push(`FN:${fn.line},${fn.name}`);
    }
    for (const fn of fns) {
      out.push(`FNDA:${fn.hits},${fn.name}`);
    }
    out.push(`FNF:${fns.length}`);
    out.push(`FNH:${fnHit}`);

    const sortedLines = Array.from(rec.lines.keys()).sort((a, b) => a - b);
    let linesHit = 0;
    for (const line of sortedLines) {
      const hits = rec.lines.get(line);
      if (hits > 0) {
        linesHit++;
      }
      out.push(`DA:${line},${hits}`);
    }
    out.push(`LF:${sortedLines.length}`);
    out.push(`LH:${linesHit}`);
    out.push("end_of_record");
  }

  return out.length > 0 ? `${out.join("\n")}\n` : "";
}

/**
 * Parses Bazel's COVERAGE_MANIFEST into a map from workspace-relative logical POSIX path
 * (stripping any `bazel-out/<cfg>/bin/` prefix for generated .ts files) to the exact
 * manifest entry path.
 */
function parseManifest(manifestText) {
  const logicalToManifest = new Map();
  for (const rawLine of manifestText.split(/\r?\n/)) {
    const entry = rawLine.trim();
    if (!entry) {
      continue;
    }
    const posix = toPosix(entry);
    const match = BAZEL_OUT_BIN_RE.exec(posix);
    const logical = match ? match[1] : posix;
    if (!logicalToManifest.has(logical)) {
      logicalToManifest.set(logical, posix);
    }
  }
  return logicalToManifest;
}

/**
 * Converts a V8 script URL (either `file://...` or raw absolute filesystem path from
 * `vm.compileFunction`) into `{ absPath, relJsPath }` if it points to a compiled JS file
 * in the workspace runfiles or execroot bin tree; returns `null` otherwise.
 */
function resolveScriptPath(scriptUrl, runfilesRootPosix) {
  if (!scriptUrl) {
    return null;
  }
  let absPath;
  if (scriptUrl.startsWith("file://")) {
    try {
      absPath = fileURLToPath(scriptUrl);
    } catch {
      return null;
    }
  } else if (path.isAbsolute(scriptUrl)) {
    absPath = scriptUrl;
  } else {
    return null;
  }

  const posixAbs = toPosix(absPath);
  const runfilesPrefix = runfilesRootPosix.endsWith("/")
    ? runfilesRootPosix
    : `${runfilesRootPosix}/`;

  let relJsPath = null;
  if (posixAbs.startsWith(runfilesPrefix)) {
    relJsPath = posixAbs.slice(runfilesPrefix.length);
  } else {
    // Fallback for realpath-resolved symlinks or VM files pointing into bazel-out/<cfg>/bin.
    const match = BAZEL_OUT_BIN_ABS_RE.exec(posixAbs);
    if (match) {
      relJsPath = match[1];
    }
  }

  if (!relJsPath || !relJsPath.endsWith(".js") || relJsPath.startsWith("node_modules/")) {
    return null;
  }
  return { absPath, relJsPath };
}

/**
 * Loads the source map for `jsAbsPath` from its last `//# sourceMappingURL=...`
 * comment (per the Source Map v3 spec) or sibling `.map` file. Returns `null` if
 * unavailable or malformed.
 */
function loadSourceMap(jsAbsPath, jsSource) {
  let lastUrl = null;
  SOURCE_MAP_URL_RE.lastIndex = 0;
  let match;
  while ((match = SOURCE_MAP_URL_RE.exec(jsSource)) !== null) {
    lastUrl = match[1];
  }
  if (lastUrl !== null && lastUrl.startsWith("data:")) {
    const base64Idx = lastUrl.indexOf("base64,");
    if (base64Idx < 0) {
      return null;
    }
    try {
      return JSON.parse(Buffer.from(lastUrl.slice(base64Idx + 7), "base64").toString("utf8"));
    } catch {
      return null;
    }
  }
  const mapPath =
    lastUrl !== null ? path.resolve(path.dirname(jsAbsPath), lastUrl) : `${jsAbsPath}.map`;
  if (!fs.existsSync(mapPath)) {
    return null;
  }
  try {
    return JSON.parse(fs.readFileSync(mapPath, "utf8"));
  } catch {
    return null;
  }
}

/**
 * Collects V8 coverage JSON files from `coverageDir`, remaps them against `manifestPath`
 * using `.js.map` source maps, includes 0-hit records for unexecuted manifest files whose
 * compiled `.js` + `.js.map` exist in `runfilesRoot`, and writes LCOV to `outputFile`.
 */
function collectCoverage({ coverageDir, manifestPath, outputFile, runfilesRoot }) {
  const manifestText = fs.readFileSync(manifestPath, "utf8");
  const logicalToManifest = parseManifest(manifestText);
  if (logicalToManifest.size === 0) {
    return "";
  }

  const allowedLogicalPaths = new Set(logicalToManifest.keys());
  const runfilesRootPosix = toPosix(path.resolve(runfilesRoot));

  // Map logical .js path -> logical .ts/.tsx path for fast pre-filtering of V8 scripts.
  const candidateJsPaths = new Set();
  for (const logicalTs of allowedLogicalPaths) {
    if (logicalTs.endsWith(".ts") || logicalTs.endsWith(".tsx")) {
      candidateJsPaths.add(logicalTs.replace(/\.tsx?$/, ".js"));
    }
  }

  const fileCache = new Map();
  function readJsAndMap(absPath) {
    if (fileCache.has(absPath)) {
      return fileCache.get(absPath);
    }
    let entry = null;
    if (fs.existsSync(absPath)) {
      const jsSource = fs.readFileSync(absPath, "utf8");
      const sourceMap = loadSourceMap(absPath, jsSource);
      if (sourceMap) {
        entry = { jsSource, sourceMap };
      }
    }
    fileCache.set(absPath, entry);
    return entry;
  }

  const mergedByLogical = new Map();

  if (fs.existsSync(coverageDir)) {
    const entries = fs
      .readdirSync(coverageDir)
      .filter((name) => name.startsWith("coverage-") && name.endsWith(".json"))
      .sort();

    for (const filename of entries) {
      let profile;
      try {
        profile = JSON.parse(fs.readFileSync(path.join(coverageDir, filename), "utf8"));
      } catch {
        continue;
      }
      if (!profile || !Array.isArray(profile.result)) {
        continue;
      }

      for (const script of profile.result) {
        const resolved = resolveScriptPath(script.url, runfilesRootPosix);
        if (!resolved || !candidateJsPaths.has(resolved.relJsPath)) {
          continue;
        }
        const loaded = readJsAndMap(resolved.absPath);
        if (!loaded) {
          continue;
        }
        const mapped = mapScriptCoverage(
          resolved.relJsPath,
          loaded.jsSource,
          loaded.sourceMap,
          script.functions,
          allowedLogicalPaths,
        );
        for (const [logicalPath, rec] of mapped.entries()) {
          const existing = mergedByLogical.get(logicalPath);
          if (existing) {
            mergeRecords(existing, rec);
          } else {
            mergedByLogical.set(logicalPath, rec);
          }
        }
      }
    }
  }

  // Emit 0-hit line entries for any manifest .ts file that was not executed in this test
  // but has its compiled .js and .js.map in runfiles.
  for (const logicalTs of allowedLogicalPaths) {
    if (mergedByLogical.has(logicalTs)) {
      continue;
    }
    if (!logicalTs.endsWith(".ts") && !logicalTs.endsWith(".tsx")) {
      continue;
    }
    const relJsPath = logicalTs.replace(/\.tsx?$/, ".js");
    const absJsPath = path.join(runfilesRoot, relJsPath);
    const loaded = readJsAndMap(absJsPath);
    if (!loaded) {
      continue;
    }
    const mapped = mapScriptCoverage(
      relJsPath,
      loaded.jsSource,
      loaded.sourceMap,
      null,
      allowedLogicalPaths,
    );
    for (const [logicalPath, rec] of mapped.entries()) {
      if (!mergedByLogical.has(logicalPath)) {
        mergedByLogical.set(logicalPath, rec);
      }
    }
  }

  const recordsBySf = new Map();
  for (const [logicalPath, rec] of mergedByLogical.entries()) {
    const sf = logicalToManifest.get(logicalPath) || logicalPath;
    recordsBySf.set(sf, rec);
  }

  const lcov = formatLcov(recordsBySf);
  if (outputFile) {
    fs.mkdirSync(path.dirname(outputFile), { recursive: true });
    fs.writeFileSync(outputFile, lcov, "utf8");
  }
  return lcov;
}

function registerExitHook() {
  if (!isMainThread || global.__DF_COVERAGE_COLLECTOR_REGISTERED) {
    return;
  }
  const coverageDir = process.env.COVERAGE_DIR;
  const manifestPath = process.env.COVERAGE_MANIFEST;
  const outputFile = process.env.COVERAGE_OUTPUT_FILE;
  if (!coverageDir || !manifestPath || !outputFile) {
    return;
  }

  // Only the root test process owns LCOV generation; forked children inherit
  // NODE_V8_COVERAGE and flush their V8 profiles into COVERAGE_DIR for the root to merge.
  if (process.env.DF_COVERAGE_OWNER_PID && process.env.DF_COVERAGE_OWNER_PID !== String(process.pid)) {
    return;
  }
  process.env.DF_COVERAGE_OWNER_PID = String(process.pid);
  global.__DF_COVERAGE_COLLECTOR_REGISTERED = true;

  const resolvedCoverageDir = path.resolve(coverageDir);
  const resolvedManifestPath = path.resolve(manifestPath);
  const resolvedOutputFile = path.resolve(outputFile);
  const runfilesBase = process.env.JS_BINARY__RUNFILES || process.env.RUNFILES_DIR;
  const workspaceName = process.env.TEST_WORKSPACE || process.env.JS_BINARY__WORKSPACE || "_main";
  const resolvedRunfilesRoot = runfilesBase
    ? path.resolve(runfilesBase, workspaceName)
    : path.resolve(process.cwd());
  const splitPostProcessing = process.env.SPLIT_COVERAGE_POST_PROCESSING === "1";

  // Run after aspect_rules_js's coverage.cjs exit listeners so the root process's V8
  // profile has been flushed to COVERAGE_DIR, then write the TypeScript-mapped LCOV for
  // Bazel's _lcov_merger to combine across test targets.
  process.on("exit", function onExitTypeScriptCoverage() {
    try {
      const lcov = collectCoverage({
        coverageDir: resolvedCoverageDir,
        manifestPath: resolvedManifestPath,
        outputFile: resolvedOutputFile,
        runfilesRoot: resolvedRunfilesRoot,
      });
      if (splitPostProcessing && lcov) {
        fs.mkdirSync(resolvedCoverageDir, { recursive: true });
        fs.writeFileSync(path.join(resolvedCoverageDir, "_rules_js_report.lcov"), lcov, "utf8");
      }
    } catch (err) {
      process.stderr.write(
        `ERROR: testing/coverage-collector.js failed: ${err && err.stack ? err.stack : err}\n`,
      );
      if (!process.exitCode) {
        process.exitCode = 1;
      }
    }
  });
}

registerExitHook();

module.exports = {
  buildLineStarts,
  collectCoverage,
  computePrefixOffset,
  decodeVlqMappings,
  flattenV8Ranges,
  formatLcov,
  lookupCount,
  mapScriptCoverage,
  mergeRecords,
  offsetToLineCol,
  parseManifest,
  resolveScriptPath,
};
