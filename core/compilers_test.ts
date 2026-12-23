import { expect } from "chai";

import { compile } from "df/core/compilers";
import { suite, test } from "df/testing";

suite("core/compilers", () => {
  suite("compile", () => {
    test("compiles sqlx to js", () => {
      const code = `config { type: "table" } select 1`;
      const path = "definitions/foo.sqlx";
      const result = compile(code, path);
      expect(result).to.include("dataform.sqlxAction");
      expect(result).to.include('name: "foo"');
      expect(result).to.include('{ type: "table" }');
      // The sqlx compiler will format the query.
      expect(result).to.include("select 1");
    });

    test("escapes the action name derived from the file name", () => {
      const result = compile("select 1", 'definitions/a"b.sqlx');
      expect(result).to.include('name: "a\\"b"');
    });

    test("compiles yml to js", () => {
      const code = "foo: bar";
      const path = "definitions/foo.yml";
      const result = compile(code, path);
      expect(result).to.equal(`exports.asJson = {"foo":"bar"}`);
    });

    test("compiles yaml to js", () => {
      const code = `
- item1
- item2`;
      const path = "definitions/foo.yaml";
      const result = compile(code, path);
      expect(result).to.equal(`exports.asJson = ["item1","item2"]`);
    });

    test("throws error for invalid yaml", () => {
      const code = "foo: : bar";
      const path = "definitions/foo.yaml";
      expect(() => compile(code, path)).to.throw(
        `${path} is not a valid YAML file: YAMLException: bad indentation of a mapping entry (1:6)`,
      );
    });

    test("compiles empty and comment-only yaml to undefined", () => {
      expect(compile("", "definitions/empty.yaml")).to.equal("exports.asJson = undefined");
      expect(compile("  \n", "definitions/ws.yaml")).to.equal("exports.asJson = undefined");
      expect(compile("# only a comment\n", "definitions/comment.yaml")).to.equal(
        "exports.asJson = undefined",
      );
    });

    test("throws error for multi-document yaml", () => {
      const path = "definitions/multi.yaml";
      expect(() => compile("a: 1\n---\nb: 2", path)).to.throw(
        `${path} is not a valid YAML file: YAMLException: expected a single document in the stream, but found more`,
      );
    });

    test("compiles yaml with merge keys and keeps unquoted dates as strings", () => {
      const code = `
defaults: &defaults
  env: prod
  releaseDate: 2024-01-15
action:
  <<: *defaults
  enabled: yes
`;
      expect(compile(code, "definitions/foo.yaml")).to.equal(
        `exports.asJson = {"defaults":{"env":"prod","releaseDate":"2024-01-15"},"action":{"env":"prod","releaseDate":"2024-01-15","enabled":"yes"}}`,
      );
    });

    test("compiles ipynb to js", () => {
      const code = '{"cells": []}';
      const path = "definitions/foo.ipynb";
      const result = compile(code, path);
      expect(result).to.equal('exports.asJson = {"cells":[]}');
    });

    test("throws error for invalid ipynb json", () => {
      const code = '{"cells": [}';
      const path = "definitions/foo.ipynb";
      expect(() => compile(code, path)).to.throw(`Error parsing ${path} as JSON:`);
    });

    test("compiles sql to js", () => {
      const code = "select 1";
      const path = "definitions/foo.sql";
      const result = compile(code, path);
      expect(result).to.equal("exports.query = `select 1`;");
    });

    test("escapes backticks in sql", () => {
      const code = "select `a` from `b`";
      const path = "definitions/foo.sql";
      const result = compile(code, path);
      expect(result).to.equal("exports.query = `select \\`a\\` from \\`b\\``;");
    });

    test("escapes backslashes in sql", () => {
      const code = "select ''";
      const path = "definitions/foo.sql";
      const result = compile(code, path);
      expect(result).to.equal("exports.query = `select ''`;");
    });

    test("escapes template literals in sql", () => {
      const code = "select ${foo}";
      const path = "definitions/foo.sql";
      const result = compile(code, path);
      expect(result).to.equal("exports.query = `select \\${foo}`;");
    });

    test("returns raw code for other file types", () => {
      const code = "const a = 1;";
      const path = "definitions/foo.js";
      const result = compile(code, path);
      expect(result).to.equal(code);
    });

    test("returns raw code for files with no extension", () => {
      const code = "const a = 1;";
      const path = "definitions/foo";
      const result = compile(code, path);
      expect(result).to.equal(code);
    });

    test("compiles md to js contents export", () => {
      const code = "# this table defines";
      const path = "definitions/foo.md";
      const result = compile(code, path);
      expect(result).to.equal("exports.contents = `# this table defines`;");
    });

    test("escapes backslashes in md", () => {
      const code = "select ''";
      const path = "definitions/foo.md";
      const result = compile(code, path);
      expect(result).to.equal("exports.contents = `select ''`;");
    });
    test("escapes newlines in md", () => {
      const code = `
- item1
- item2`;
      const path = "definitions/foo.md";
      const result = compile(code, path);
      expect(result).to.equal("exports.contents = `\n- item1\n- item2`;");
    });
    test("escapes template literals in md", () => {
      const code = "select ${foo}";
      const path = "definitions/foo.md";
      const result = compile(code, path);
      expect(result).to.equal("exports.contents = `select \\${foo}`;");
    });
    test("escapes backslashes and backticks in md", () => {
      const code = "c = '\\'";
      const path = "definitions/foo.md";
      const result = compile(code, path);
      expect(result).to.equal("exports.contents = `c = '\\\\'`;");
    });
    test("escapes backticks in md", () => {
      const code = "select `a` from `b`";
      const path = "definitions/foo.md";
      const result = compile(code, path);
      expect(result).to.equal("exports.contents = `select \\`a\\` from \\`b\\``;");
    });

    test("compiles uppercase and mixed-case file extensions identically to lowercase", () => {
      expect(compile(`config { type: "table" } select 1`, "definitions/foo.SQLX")).to.equal(
        compile(`config { type: "table" } select 1`, "definitions/foo.sqlx"),
      );
      expect(compile("foo: bar", "definitions/foo.YAML")).to.equal(
        `exports.asJson = {"foo":"bar"}`,
      );
      expect(compile("foo: bar", "definitions/foo.Yml")).to.equal(`exports.asJson = {"foo":"bar"}`);
      expect(compile('{"cells": []}', "definitions/foo.IPYNB")).to.equal(
        'exports.asJson = {"cells":[]}',
      );
      expect(compile("select 1", "definitions/foo.SQL")).to.equal("exports.query = `select 1`;");
      expect(compile("# heading", "definitions/foo.MD")).to.equal(
        "exports.contents = `# heading`;",
      );
    });

    suite("sqlx jit compilation", () => {
      test("compiles sqlx with compilation_mode: 'jit' to sqlxJitAction", () => {
        const code = `config { type: "table", compilation_mode: "jit" } select 1`;
        const result = compile(code, "definitions/foo.sqlx");
        expect(result).to.include("dataform.sqlxJitAction");
        expect(result).to.include('name: "foo"');
        expect(result).to.include(
          "const executionData = jctx.executionData ? jctx.executionData : undefined;",
        );
      });

      test("escapes multiple backslashes and quotes in sqlx jit compilation", () => {
        const code = `config { type: "table", compilation_mode: "jit" }
js {
  const re = /\\d+\\.\\w+/;
  const quoted = "hello \\"world\\"";
}
SELECT REGEXP_EXTRACT('a_123', r'\\d+'), '\\n'`;
        const result = compile(code, "definitions/escaped.sqlx");
        // Evaluate the generated jitCode string literal to verify it parses back cleanly.
        const jitCodeMatch = result.match(/jitCode:\s*("(?:[^"\\]|\\.)*")/);
        expect(jitCodeMatch).to.not.equal(null);
        const parsedJitCode = JSON.parse(jitCodeMatch[1]);
        expect(parsedJitCode).to.include("const re = /\\d+\\.\\w+/;");
        expect(parsedJitCode).to.include('const quoted = "hello \\"world\\"";');
        expect(parsedJitCode).to.include("SELECT REGEXP_EXTRACT('a_123', r'\\\\d+'), '\\\\n'");
      });

      test("throws error when incremental_where is used with jit compilation", () => {
        const code = `config { type: "incremental", compilation_mode: "jit" }
SELECT 1
incremental_where {
  ts > '2024-01-01'
}`;
        expect(() => compile(code, "definitions/inc.sqlx")).to.throw(
          "incremental_where is not supported with JiT compilation.",
        );
      });

      test("throws error when multiple SQL statements are used in non-operations jit sqlx", () => {
        for (const actionType of ["table", "view", "incremental", "assertion"]) {
          const code = `config { type: "${actionType}", compilation_mode: "jit" }
SELECT 1
---
SELECT 2`;
          expect(() => compile(code, `definitions/${actionType}.sqlx`)).to.throw(
            "Actions may only contain more than one SQL statement if they are of type 'operations'.",
          );
        }
      });

      test("throws error when pre_operations or post_operations are used on jit sqlx without BigQuery output", () => {
        for (const actionType of ["operations", "assertion"]) {
          const preCode = `config { type: "${actionType}", compilation_mode: "jit" }
SELECT 1
pre_operations {
  SELECT 0
}`;
          expect(() => compile(preCode, `definitions/${actionType}.sqlx`)).to.throw(
            "Actions may only include pre_operations if they have BigQuery output.",
          );

          const postCode = `config { type: "${actionType}", compilation_mode: "jit" }
SELECT 1
post_operations {
  SELECT 2
}`;
          expect(() => compile(postCode, `definitions/${actionType}.sqlx`)).to.throw(
            "Actions may only include post_operations if they have BigQuery output.",
          );
        }
      });

      test("throws error when input block is used on non-test jit sqlx", () => {
        const code = `config { type: "table", compilation_mode: "jit" }
input "other" {
  SELECT 1
}
SELECT 1`;
        expect(() => compile(code, "definitions/table.sqlx")).to.throw(
          "input blocks are not supported with JiT compilation.",
        );
      });

      test("throws error for unsupported action type in jit sqlx", () => {
        for (const actionType of ["declaration", "test", "notebook", "unknown"]) {
          const code = `config { type: "${actionType}", compilation_mode: "jit" }
SELECT 1`;
          expect(() => compile(code, `definitions/${actionType}.sqlx`)).to.throw(
            `Unsupported by JiT compilation mode action type: ${actionType}`,
          );
        }
      });

      test("accepts compilation_mode: 'aot' and throws clear error for invalid compilation_mode", () => {
        const aotCode = `config { type: "table", compilation_mode: "aot" } SELECT 1`;
        const aotResult = compile(aotCode, "definitions/aot.sqlx");
        expect(aotResult).to.include("dataform.sqlxAction");

        for (const invalidMode of ["JIT", "Jit", "jti"]) {
          const badCode = `config { type: "table", compilation_mode: "${invalidMode}" } SELECT 1`;
          expect(() => compile(badCode, "definitions/bad.sqlx")).to.throw(
            `Invalid compilation_mode "${invalidMode}" in definitions/bad.sqlx; expected "jit" or "aot".`,
          );
        }
      });

      test("syntax-checks jitCode at compile time (including redeclaring const data)", () => {
        const duplicateConstData = `config { type: "table", compilation_mode: "jit" }
js { const data = ["a", "b"]; }
SELECT \${data.length} AS n`;
        expect(() => compile(duplicateConstData, "definitions/dup_data.sqlx")).to.throw(
          SyntaxError,
          /Identifier 'data' has already been declared/,
        );

        const syntaxErrorCode = `config { type: "table", compilation_mode: "jit" }
js { const x = ; }
SELECT 1`;
        expect(() => compile(syntaxErrorCode, "definitions/syntax_err.sqlx")).to.throw(SyntaxError);
      });

      test("supports non-literal config referencing includes and dataform.* in jit sqlx", () => {
        const includesConfig = `config { type: "view", compilation_mode: "jit", tags: constants.TAGS }
SELECT 1`;
        const includesResult = compile(includesConfig, "definitions/inc_cfg.sqlx");
        expect(includesResult).to.include("dataform.sqlxJitAction");
        expect(includesResult).to.include("tags: constants.TAGS");

        const dynamicTypeConfig = `config { type: dataform.projectConfig.vars.prod ? "table" : "view", compilation_mode: "jit" }
SELECT 1`;
        const dynamicTypeResult = compile(dynamicTypeConfig, "definitions/dyn_type.sqlx");
        expect(dynamicTypeResult).to.include("dataform.sqlxJitAction");
        expect(dynamicTypeResult).to.include("jitCodeByType:");
      });

      test("does not strip URLs or block-comment tokens inside strings in config", () => {
        const httpsSingleLine = `config { description: "https://example.com/docs", compilation_mode: "jit", type: "table" }
SELECT 1`;
        const httpsResult = compile(httpsSingleLine, "definitions/https_jit.sqlx");
        expect(httpsResult).to.include("dataform.sqlxJitAction");
        expect(httpsResult).to.include("query: (");

        const gsWithPreOps = `config { compilation_mode: "jit", description: "gs://bucket/path", type: "table" }
pre_operations { SELECT 1 }
SELECT 1`;
        const gsResult = compile(gsWithPreOps, "definitions/gs_jit.sqlx");
        expect(gsResult).to.include("dataform.sqlxJitAction");
        expect(gsResult).to.include("query: (");

        const blockCommentInStrings = `config {
  description: "glob /* matches all",
  compilation_mode: "jit",
  type: "table",
  tags: ["end */"]
}
SELECT 1`;
        const blockCommentResult = compile(blockCommentInStrings, "definitions/glob_jit.sqlx");
        expect(blockCommentResult).to.include("dataform.sqlxJitAction");
        expect(blockCommentResult).to.include("query: (");
      });

      test("ignores nested columns keys and description prose when detecting compilation_mode and type", () => {
        const nestedColumnsBeforeType = `config {
  compilation_mode: "jit",
  columns: {
    type: "Event type description"
  },
  type: "table"
}
SELECT 1`;
        const nestedBeforeResult = compile(
          nestedColumnsBeforeType,
          "definitions/nested_before_type.sqlx",
        );
        expect(nestedBeforeResult).to.include("dataform.sqlxJitAction");
        expect(nestedBeforeResult).to.include("query: (");

        const typeBeforeNestedColumns = `config {
  compilation_mode: "jit",
  type: "table",
  columns: {
    type: "Event type description"
  }
}
SELECT 1`;
        const typeBeforeResult = compile(
          typeBeforeNestedColumns,
          "definitions/type_before_nested.sqlx",
        );
        expect(typeBeforeResult).to.include("dataform.sqlxJitAction");
        expect(typeBeforeResult).to.include("query: (");

        const nestedColumnsMode = `config {
  type: "table",
  columns: {
    compilation_mode: "Either jit or aot"
  }
}
SELECT 1`;
        expect(compile(nestedColumnsMode, "definitions/nested_mode.sqlx")).to.include(
          "dataform.sqlxAction",
        );

        const descriptionInvalidMode = `config {
  type: "table",
  description: "See docs, compilation_mode: custom"
}
SELECT 1`;
        expect(compile(descriptionInvalidMode, "definitions/desc_invalid.sqlx")).to.include(
          "dataform.sqlxAction",
        );

        const descriptionJitMode = `config {
  type: "table",
  description: "Use compilation_mode: 'jit' for dynamic SQL"
}
SELECT 1`;
        const aotResult = compile(descriptionJitMode, "definitions/desc_jit.sqlx");
        expect(aotResult).to.include("dataform.sqlxAction");
        expect(aotResult).to.not.include("dataform.sqlxJitAction");

        const commentedOutJit = `config {
  type: "table",
  // compilation_mode: "jit"
}
SELECT 1`;
        expect(compile(commentedOutJit, "definitions/commented_jit.sqlx")).to.include(
          "dataform.sqlxAction",
        );
      });

      test("supports static template literals, dynamic expressions with commas and error paths", () => {
        const templateLiteralConfig = `config { type: \`table\`, compilation_mode: \`jit\` }
SELECT 1`;
        const templateResult = compile(templateLiteralConfig, "definitions/tpl_jit.sqlx");
        expect(templateResult).to.include("dataform.sqlxJitAction");
        expect(templateResult).to.include("query: (");

        for (const nonStringMode of ["modeVar", "123", "`${mode}`"]) {
          const badModeConfig = `config { type: "table", compilation_mode: ${nonStringMode} }
SELECT 1`;
          expect(() => compile(badModeConfig, "definitions/bad_expr_mode.sqlx")).to.throw(
            `Invalid compilation_mode "${nonStringMode}" in definitions/bad_expr_mode.sqlx; expected "jit" or "aot".`,
          );
        }

        const dynamicWithNestedAndComma = `config {
  compilation_mode: "jit",
  columns: { type: "Event type" },
  type: pick("a", "table")
}
SELECT 1`;
        const dynamicResult = compile(dynamicWithNestedAndComma, "definitions/dyn_comma.sqlx");
        expect(dynamicResult).to.include("dataform.sqlxJitAction");
        expect(dynamicResult).to.include("jitCodeByType:");

        const concatType = `config { compilation_mode: "jit", type: "ta" + "ble" }
SELECT 1`;
        expect(compile(concatType, "definitions/concat_type.sqlx")).to.include("jitCodeByType:");

        for (const scalarType of ["true", "null", "123"]) {
          const scalarConfig = `config { compilation_mode: "jit", type: ${scalarType} }
SELECT 1`;
          expect(() => compile(scalarConfig, "definitions/scalar.sqlx")).to.throw(
            `Invalid action type: ${scalarType} at definitions/scalar.sqlx.`,
          );
        }
      });

      test("defers action type to jitCodeByType when a top-level spread may set or override type", () => {
        const spreadBeforeJit = `config { ...baseConfig, compilation_mode: "jit" }
pre_operations { SELECT 1 }
SELECT 1`;
        const spreadBeforeResult = compile(spreadBeforeJit, "definitions/spread_before.sqlx");
        expect(spreadBeforeResult).to.include("dataform.sqlxJitAction");
        expect(spreadBeforeResult).to.include("jitCodeByType:");

        const spreadAfterType = `config { type: "table", ...overrides, compilation_mode: "jit" }
SELECT 1`;
        const spreadAfterResult = compile(spreadAfterType, "definitions/spread_after.sqlx");
        expect(spreadAfterResult).to.include("dataform.sqlxJitAction");
        expect(spreadAfterResult).to.include("jitCodeByType:");

        const typeAfterSpread = `config { ...baseConfig, type: "table", compilation_mode: "jit" }
SELECT 1`;
        const typeAfterResult = compile(typeAfterSpread, "definitions/type_after_spread.sqlx");
        expect(typeAfterResult).to.include("dataform.sqlxJitAction");
        expect(typeAfterResult).to.include("query: (");
        expect(typeAfterResult).to.not.include("jitCodeByType:");

        const nestedSpread = `config { type: "table", bigquery: { ...bqDefaults }, compilation_mode: "jit" }
SELECT 1`;
        const nestedSpreadResult = compile(nestedSpread, "definitions/nested_spread.sqlx");
        expect(nestedSpreadResult).to.include("dataform.sqlxJitAction");
        expect(nestedSpreadResult).to.include("query: (");
        expect(nestedSpreadResult).to.not.include("jitCodeByType:");

        const aotSpread = `config { ...baseConfig }
SELECT 1`;
        expect(compile(aotSpread, "definitions/aot_spread.sqlx")).to.include("dataform.sqlxAction");
      });
    });
  });
});
