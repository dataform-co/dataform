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

  function compile(sqlx: string) {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, WorkflowSettingsTemplates.bigquery);
    writeDefinitionFile(projectDir, "file.sqlx", sqlx);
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
