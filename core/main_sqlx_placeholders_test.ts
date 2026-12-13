import { expect } from "chai";

import { jitCompile } from "df/core/jit_compiler";
import { dataform } from "df/protos/ts";
import { suite, test, writeDefinitionFile, writeWorkflowSettingsFile } from "df/testing";
import { TmpDirFixture } from "df/testing/fixtures";
import {
  coreExecutionRequestFromPath,
  runMainInVm,
  WorkflowSettingsTemplates,
} from "df/testing/run_core";

suite("sqlx placeholders", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  function compile(sqlx: string, otherFiles: { [fileName: string]: string } = {}) {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, WorkflowSettingsTemplates.bigquery);
    writeDefinitionFile(projectDir, "file.sqlx", sqlx);
    Object.entries(otherFiles).forEach(([fileName, contents]) =>
      writeDefinitionFile(projectDir, fileName, contents),
    );
    return runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
  }

  const undefinedPlaceholderMessage = "SQL placeholder ${info.missing} evaluated to undefined.";

  suite("that evaluate to undefined fail compilation", () => {
    const sqlxByBlock: { [block: string]: string } = {
      query: `
config { type: "table" }
js { const info = { column: "a" }; }
SELECT \${info.missing} AS a`,
      "string literal": `
config { type: "table" }
js { const info = { column: "a" }; }
SELECT '\${info.missing}' AS a`,
      "multiline string literal": `
config { type: "table" }
js { const info = { column: "a" }; }
SELECT '''\${info.missing}''' AS a`,
      pre_operations: `
config { type: "table" }
js { const info = { column: "a" }; }
pre_operations {
  SELECT \${info.missing}
}
SELECT 1 AS a`,
      post_operations: `
config { type: "table" }
js { const info = { column: "a" }; }
post_operations {
  SELECT \${info.missing}
}
SELECT 1 AS a`,
      incremental_where: `
config { type: "incremental" }
js { const info = { column: "a" }; }
incremental_where {
  a > \${info.missing}
}
SELECT 1 AS a`,
      "operations statement": `
config { type: "operations" }
js { const info = { column: "a" }; }
SELECT 1
---
SELECT \${info.missing}`,
    };

    Object.entries(sqlxByBlock).forEach(([block, sqlx]) => {
      test(`in ${block}`, () => {
        const compilationErrors = compile(sqlx).graphErrors.compilationErrors;

        expect(compilationErrors.map((error) => error.message)).deep.equals([
          undefinedPlaceholderMessage,
        ]);
        expect(compilationErrors[0].fileName).equals("definitions/file.sqlx");
      });
    });
  });

  test("that evaluate to undefined fail compilation in a test input", () => {
    const compilationErrors = compile(
      `
config { type: "test", dataset: "dataset" }
js { const info = { column: "a" }; }
input "upstream" {
  SELECT \${info.missing} AS a
}
SELECT 1 AS a`,
      {
        "upstream.sqlx": `config { type: "table" } SELECT 1 AS a`,
        "dataset.sqlx": `config { type: "table" } SELECT a FROM \${ref("upstream")}`,
      },
    ).graphErrors.compilationErrors;

    expect(compilationErrors.map((error) => error.message)).deep.equals([
      undefinedPlaceholderMessage,
    ]);
  });

  test("a comma expression is checked as a whole", () => {
    const compiledGraph = compile(`
config { type: "table" }
js { const info = { column: "a" }; }
SELECT \${1, info.column} AS a`);
    expect(compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(compiledGraph.tables[0].query.trim()).equals("SELECT a AS a");

    const compilationErrors = compile(`
config { type: "table" }
js { const info = { column: "a" }; }
SELECT \${1, info.missing} AS a`).graphErrors.compilationErrors;
    expect(compilationErrors.map((error) => error.message)).deep.equals([
      "SQL placeholder ${1, info.missing} evaluated to undefined.",
    ]);
  });

  suite("that are not closed fail compilation", () => {
    const unclosedSql: { [name: string]: string } = {
      "at the end of the file": "SELECT ${info.column\n",
      "in a string literal": "SELECT '${info.column'",
      "after a number": "SELECT ${12",
      "with the closing brace in a comment": "SELECT ${info.column // }",
      "with an object literal": "SELECT ${ { a: info.column }",
    };

    Object.entries(unclosedSql).forEach(([name, sql]) => {
      test(name, () => {
        const compiledGraph = compile(
          `config { type: "table" }\njs { const info = { column: "a" }; }\n${sql}`,
        );

        expect(compiledGraph.graphErrors.compilationErrors.length).equals(1);
        expect(compiledGraph.tables).deep.equals([]);
      });
    });
  });

  test("other falsy values and placeholders in comments are unchanged", () => {
    const compiledGraph = compile(`
config { type: "table" }
js { const info = { column: "a" }; }
SELECT \${null} AS a, '\${""}' AS b, \${0} AS c, \${false} AS d -- \${info.missing}`);

    expect(compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(compiledGraph.tables[0].query.trim()).equals(
      "SELECT null AS a, '' AS b, 0 AS c, false AS d -- ${info.missing}",
    );
  });

  test("expressions with comments, commas and line breaks compile as written", () => {
    const compiledGraph = compile(`
config { type: "table" }
js { const info = { column: "a" }; }
SELECT \${
  info.column // the column
} AS first, \${info.column /* the column */} AS second, \${(1, info.column)} AS third`);

    expect(compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(compiledGraph.tables[0].query.trim()).equals(
      "SELECT a AS first, a AS second, a AS third",
    );
  });

  test("that evaluate to undefined fail JiT compilation", async () => {
    const compiledGraph = compile(`
config { type: "operations", compilation_mode: "jit" }
js { const info = { column: "a" }; }
SELECT \${info.missing}`);
    expect(compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    const operation = compiledGraph.operations[0];

    let errorMessage: string;
    try {
      await jitCompile(
        dataform.JitCompilationRequest.create({
          jitCode: operation.jitCode,
          target: operation.target,
          dependencies: operation.dependencyTargets,
          compilationTargetType:
            dataform.JitCompilationTargetType.JIT_COMPILATION_TARGET_TYPE_OPERATION,
        }),
        (_method, _request, callback) => callback(null, new Uint8Array()),
      );
    } catch (e) {
      errorMessage = e.message;
    }

    expect(errorMessage).equals(undefinedPlaceholderMessage);
  });
});
