import { expect } from "chai";

import { extractSqlxTopLevelConfigProperties } from "df/core/sqlx_config_scanner";
import { suite, test } from "df/testing";

suite("core/sqlx_config_scanner", () => {
  test("extracts identifier and quoted top-level compilation_mode and type", () => {
    expect(
      extractSqlxTopLevelConfigProperties(`{ type: "table", compilation_mode: "jit" }`),
    ).deep.equals({
      type: { kind: "string", value: "table" },
      compilationMode: { kind: "string", value: "jit" },
    });

    expect(
      extractSqlxTopLevelConfigProperties(`{ "type": 'view', 'compilation_mode': 'aot' }`),
    ).deep.equals({
      type: { kind: "string", value: "view" },
      compilationMode: { kind: "string", value: "aot" },
    });
  });

  test("preserves properties after same-line URLs and block-comment tokens inside strings", () => {
    expect(
      extractSqlxTopLevelConfigProperties(
        `{ description: "https://example.com/docs", compilation_mode: "jit", type: "table" }`,
      ),
    ).deep.equals({
      compilationMode: { kind: "string", value: "jit" },
      type: { kind: "string", value: "table" },
    });

    expect(
      extractSqlxTopLevelConfigProperties(
        `{ compilation_mode: "jit", description: "gs://bucket/path", type: "table" }`,
      ),
    ).deep.equals({
      compilationMode: { kind: "string", value: "jit" },
      type: { kind: "string", value: "table" },
    });

    expect(
      extractSqlxTopLevelConfigProperties(`{
        description: "glob /* matches all",
        compilation_mode: "jit",
        type: "table",
        tags: ["end */"]
      }`),
    ).deep.equals({
      compilationMode: { kind: "string", value: "jit" },
      type: { kind: "string", value: "table" },
    });
  });

  test("ignores nested objects, arrays, methods, computed keys and description prose", () => {
    expect(
      extractSqlxTopLevelConfigProperties(`{
        compilation_mode: "jit",
        type: "table",
        description: "Use compilation_mode: 'aot' or compilation_mode: custom, type: view",
        columns: {
          type: "Event type description",
          compilation_mode: "Either jit or aot",
          nested: { type: "nested" }
        },
        bigquery: {
          labels: { type: "analytics" }
        },
        tags: ["compilation_mode: 'aot'", "type: 'assertion'"],
        [dynamicKey]: { compilation_mode: "bad", type: "bad" },
        ["type"]: "view",
        get type() { return "declaration"; },
        helper() { return { compilation_mode: "aot", type: "view" }; }
      }`),
    ).deep.equals({
      compilationMode: { kind: "string", value: "jit" },
      type: { kind: "string", value: "table" },
    });

    expect(
      extractSqlxTopLevelConfigProperties(`{
        description: "Use compilation_mode: 'jit' for dynamic SQL",
        columns: {
          type: "Event type",
          compilation_mode: "Either jit or aot"
        },
        ["type"]: "view",
        get type() { return "declaration"; },
        helper() { return { compilation_mode: "jit" }; }
      }`),
    ).deep.equals({});
  });

  test("tracks top-level spreads that may define or override type", () => {
    expect(
      extractSqlxTopLevelConfigProperties(`{ ...baseDefaults, compilation_mode: "jit" }`),
    ).deep.equals({
      compilationMode: { kind: "string", value: "jit" },
      hasTopLevelSpreadAfterType: true,
    });

    expect(
      extractSqlxTopLevelConfigProperties(
        `{ type: "table", ...overrides, compilation_mode: "jit" }`,
      ),
    ).deep.equals({
      type: { kind: "string", value: "table" },
      compilationMode: { kind: "string", value: "jit" },
      hasTopLevelSpreadAfterType: true,
    });

    expect(
      extractSqlxTopLevelConfigProperties(
        `{ ...baseDefaults, type: "table", compilation_mode: "jit" }`,
      ),
    ).deep.equals({
      type: { kind: "string", value: "table" },
      compilationMode: { kind: "string", value: "jit" },
    });

    expect(
      extractSqlxTopLevelConfigProperties(`{ ...baseDefaults, type, compilation_mode: "jit" }`),
    ).deep.equals({
      type: { kind: "expression", raw: "type" },
      compilationMode: { kind: "string", value: "jit" },
    });

    expect(
      extractSqlxTopLevelConfigProperties(
        `{ type: "table", bigquery: { ...bqDefaults }, compilation_mode: "jit" }`,
      ),
    ).deep.equals({
      type: { kind: "string", value: "table" },
      compilationMode: { kind: "string", value: "jit" },
    });

    expect(
      extractSqlxTopLevelConfigProperties(
        `{ ...(cond ? { type: "table" } : { type: "view" }), compilation_mode: "jit" }`,
      ),
    ).deep.equals({
      compilationMode: { kind: "string", value: "jit" },
      hasTopLevelSpreadAfterType: true,
    });
  });

  test("decodes static template literals and classifies interpolated templates as expressions", () => {
    expect(
      extractSqlxTopLevelConfigProperties("{ type: `table`, compilation_mode: `jit` }"),
    ).deep.equals({
      type: { kind: "string", value: "table" },
      compilationMode: { kind: "string", value: "jit" },
    });

    expect(
      extractSqlxTopLevelConfigProperties(
        "{ type: `${mode}`, compilation_mode: `${ { a: '}', b: `inner ${1}` } }` }",
      ),
    ).deep.equals({
      type: { kind: "expression", raw: "`${mode}`" },
      compilationMode: {
        kind: "expression",
        raw: "`${ { a: '}', b: `inner ${1}` } }`",
      },
    });
  });

  test("skips real single-line and block comments everywhere", () => {
    expect(
      extractSqlxTopLevelConfigProperties(`/* leading */ {
        // compilation_mode: "jit",
        /* type: "view", */
        type: /* inline */ "table" /* trailing */,
        compilation_mode /* key comment */ : // line comment
          "aot"
      }`),
    ).deep.equals({
      type: { kind: "string", value: "table" },
      compilationMode: { kind: "string", value: "aot" },
    });
  });

  test("handles regex literals containing slashes, commas and braces alongside division and hex literals", () => {
    expect(
      extractSqlxTopLevelConfigProperties(`{
        pattern: /https:\\/\\/a[/],b}/gi,
        ratio: 10 / 2,
        otherRatio: a / b,
        propRatio: obj.return / 2,
        groupedRatio: (1 + 2) / 3,
        hexPlusRegex: 0x1e+/foo,}/.test(x),
        flag: !/foo,bar}/.test(x),
        compilation_mode: "jit",
        type: "table"
      }`),
    ).deep.equals({
      compilationMode: { kind: "string", value: "jit" },
      type: { kind: "string", value: "table" },
    });
  });

  test("captures multi-token, comma-containing, shorthand and scalar expressions", () => {
    expect(
      extractSqlxTopLevelConfigProperties(`{
        type: "ta" + "ble",
        compilation_mode: modeVar
      }`),
    ).deep.equals({
      type: { kind: "expression", raw: '"ta" + "ble"' },
      compilationMode: { kind: "expression", raw: "modeVar" },
    });

    expect(
      extractSqlxTopLevelConfigProperties(`{
        type: pick("a", "table"),
        compilation_mode: isJit ? "jit" : "aot"
      }`),
    ).deep.equals({
      type: { kind: "expression", raw: 'pick("a", "table")' },
      compilationMode: { kind: "expression", raw: 'isJit ? "jit" : "aot"' },
    });

    expect(extractSqlxTopLevelConfigProperties(`{ type, compilation_mode }`)).deep.equals({
      type: { kind: "expression", raw: "type" },
      compilationMode: { kind: "expression", raw: "compilation_mode" },
    });

    expect(extractSqlxTopLevelConfigProperties(`{ type: -42, compilation_mode: 123 }`)).deep.equals(
      {
        type: { kind: "expression", raw: "-42" },
        compilationMode: { kind: "expression", raw: "123" },
      },
    );

    expect(extractSqlxTopLevelConfigProperties(`{ type: cfg?.type ?? "table" }`)).deep.equals({
      type: { kind: "expression", raw: 'cfg?.type ?? "table"' },
    });
  });

  test("handles ES2019 U+2028/U+2029 inside quoted strings and non-ASCII whitespace around keys", () => {
    expect(
      extractSqlxTopLevelConfigProperties(
        `{ description: "line1\u2028line2\u2029line3", compilation_mode: "jit", type: "table" }`,
      ),
    ).deep.equals({
      compilationMode: { kind: "string", value: "jit" },
      type: { kind: "string", value: "table" },
    });

    expect(
      extractSqlxTopLevelConfigProperties(
        `{\uFEFF type\u00A0: "table", compilation_mode\u3000: "jit" }`,
      ),
    ).deep.equals({
      type: { kind: "string", value: "table" },
      compilationMode: { kind: "string", value: "jit" },
    });
  });

  test("uses last top-level value for duplicate keys and decodes string escapes", () => {
    expect(
      extractSqlxTopLevelConfigProperties(`{
        type: "view",
        compilation_mode: "aot",
        "ty\\x70e": "ta\\u0062le",
        compilation_mode: "\\u{6a}it"
      }`),
    ).deep.equals({
      type: { kind: "string", value: "table" },
      compilationMode: { kind: "string", value: "jit" },
    });

    expect(
      extractSqlxTopLevelConfigProperties(
        `{ description: "line1\\\\" + "\\'quoted\\'", type: "ta\\\nble" }`,
      ),
    ).deep.equals({
      type: { kind: "string", value: "table" },
    });
  });

  test("handles empty, missing and malformed configs in linear time", () => {
    expect(extractSqlxTopLevelConfigProperties("")).deep.equals({});
    expect(extractSqlxTopLevelConfigProperties("   ")).deep.equals({});
    expect(extractSqlxTopLevelConfigProperties("{}")).deep.equals({});
    expect(extractSqlxTopLevelConfigProperties("{ /* comment only */ }")).deep.equals({});
    expect(extractSqlxTopLevelConfigProperties(`{ type: "unclosed`)).deep.equals({
      type: { kind: "expression", raw: '"unclosed' },
    });

    // Repeated unterminated regexes and unclosed \u{ escapes must scan in linear time.
    const malformedRegex = `{ pattern: ${"/[".repeat(5000)}\n, type: "table" }`;
    expect(extractSqlxTopLevelConfigProperties(malformedRegex)).deep.equals({
      type: { kind: "string", value: "table" },
    });

    const malformedUnicode = `{ description: "${"\\u{".repeat(5000)}", type: "table" }`;
    expect(extractSqlxTopLevelConfigProperties(malformedUnicode)).deep.equals({
      type: { kind: "string", value: "table" },
    });
  });
});
