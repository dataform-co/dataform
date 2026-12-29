import { expect } from "chai";

import {
  asPlainObject,
  suite,
  test,
  writeDefinitionFile,
  writeWorkflowSettingsFile,
} from "df/testing";
import { TmpDirFixture } from "df/testing/fixtures";
import {
  coreExecutionRequestFromPath,
  runMainInVm,
  WorkflowSettingsTemplates,
} from "df/testing/run_core";

suite("sqlx special characters", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);
  test("extract blocks", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, WorkflowSettingsTemplates.bigquery);
    writeDefinitionFile(
      projectDir,
      "file.sqlx",
      `
config {
  type: "table"
}
js {
  var a = 1;
}
/*
A multiline comment
*/
pre_operations {
  SELECT 2;
}
post_operations {
  SELECT 3;
}
-- A single line comment.
SELECT \${a}`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(result.compile.compiledGraph.tables[0].query).equals(`


/*
A multiline comment
*/


-- A single line comment.
SELECT 1`);
    expect(result.compile.compiledGraph.tables[0].preOps[0]).equals(`
  SELECT 2;
`);
    expect(result.compile.compiledGraph.tables[0].postOps[0]).equals(`
  SELECT 3;
`);
  });

  test("backticks appear to users as written", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, WorkflowSettingsTemplates.bigquery);
    const fileContents = `select
  "\`",
  """\`"",
from \`location\``;
    writeDefinitionFile(projectDir, "file.sqlx", fileContents);

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(result.compile.compiledGraph.operations[0].queries[0]).equals(fileContents);
  });

  test("backslashes appear to users as written", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, WorkflowSettingsTemplates.bigquery);
    const sqlContents = `select
  regexp_extract('01a_data_engine', '^(\\d{2}\\w)'),
  regexp_extract('01a_data_engine', '^(\\\\d{2}\\\\w)'),
  regexp_extract('\\\\', ''),
  regexp_extract("", r"[0-9]\\"*"),
  """\\ \\? \\\\"""`;
    writeDefinitionFile(
      projectDir,
      "file.sqlx",
      `config { type: "table" }` + sqlContents + `pre_operations { ${sqlContents} }`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(result.compile.compiledGraph.tables[0].query.trim()).equals(sqlContents);
    expect(result.compile.compiledGraph.tables[0].preOps[0].trim()).equals(sqlContents);
  });

  test("strings appear to users as written", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, WorkflowSettingsTemplates.bigquery);
    const sqlContents = `select
"""
triple
quotes
""",
"asd\\"123'def",
'asd\\'123"def',

select
"""
triple
quotes
""",
"asd\\"123'def",
'asd\\'123"def'`;
    writeDefinitionFile(
      projectDir,
      "file.sqlx",
      `config { type: "table" }` + sqlContents + `post_operations { ${sqlContents} }`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(result.compile.compiledGraph.tables[0].query.trim()).equals(sqlContents);
    expect(result.compile.compiledGraph.tables[0].postOps[0].trim()).equals(sqlContents);
  });

  test("backticks and dollar signs are escaped in sql comments", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, WorkflowSettingsTemplates.bigquery);
    const sqlContents = `-- Evaluated interpolation inside comment: \${1 + 1}
-- Evaluated interpolation inside comment with backslashes: \\\${1+1}
-- Comment with backticks \`
-- Comment with backslash and backtick \\\`
SELECT 1`;
    writeDefinitionFile(
      projectDir,
      "file.sqlx",
      `config { type: "table" }` + sqlContents + `pre_operations { ${sqlContents} }`,
    );
    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));
    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(result.compile.compiledGraph.tables[0].query.trim()).equals(sqlContents);
    expect(result.compile.compiledGraph.tables[0].preOps[0].trim()).equals(sqlContents);
  });

  test("double-quoted SQL strings with JS placeholders compile without corrupting trailing comments", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, WorkflowSettingsTemplates.bigquery);
    writeDefinitionFile(
      projectDir,
      "file.sqlx",
      [
        'config { type: "table" }',
        'SELECT "${`hello`}" AS greeting, "${\'a"b\'}" AS quoted',
        "-- comment with ${1 + 1}",
      ].join("\n"),
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(asPlainObject(result.compile.compiledGraph.graphErrors)).deep.equals(asPlainObject({}));
    expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals(
      asPlainObject([
        {
          target: {
            schema: "defaultDataset",
            name: "file",
          },
          canonicalTarget: {
            schema: "defaultDataset",
            name: "file",
          },
          fileName: "definitions/file.sqlx",
          type: "table",
          query: '\nSELECT "hello" AS greeting, "a"b" AS quoted\n-- comment with ${1 + 1}',
          enumType: "TABLE",
          hermeticity: "NON_HERMETIC",
        },
      ]),
    );
  });

  test("JS template strings and escaped quoted strings in js and config blocks compile cleanly", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, WorkflowSettingsTemplates.bigquery);
    writeDefinitionFile(
      projectDir,
      "file.sqlx",
      [
        'config { type: "table", description: "line1\\n}line2" }',
        "js {",
        "  const price = `price is \\${amount`;",
        "  const tick = `tick \\` and brace } end`;",
        '  const multiline = "a\\n}b";',
        "}",
        "SELECT '${price}' AS price, '${tick}' AS tick, '${multiline}' AS multiline",
      ].join("\n"),
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(asPlainObject(result.compile.compiledGraph.graphErrors)).deep.equals(asPlainObject({}));
    expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals(
      asPlainObject([
        {
          target: {
            schema: "defaultDataset",
            name: "file",
          },
          canonicalTarget: {
            schema: "defaultDataset",
            name: "file",
          },
          fileName: "definitions/file.sqlx",
          type: "table",
          actionDescriptor: {
            description: "line1\n}line2",
          },
          query:
            "\n\nSELECT 'price is ${amount' AS price, 'tick ` and brace } end' AS tick, 'a\n}b' AS multiline",
          enumType: "TABLE",
          hermeticity: "NON_HERMETIC",
        },
      ]),
    );
  });

  test("triple-quoted SQL strings with escaped quotes preserve trailing comments", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, WorkflowSettingsTemplates.bigquery);
    const sqlContents = [
      "SELECT",
      "  '''abc\\'''' AS a,",
      '  """abc\\"""" AS b,',
      "  '''a\\'''b''' AS c,",
      "  '''abc\\\\''' AS d,",
      "  r'''a\\'''' AS e",
      "-- comment with ${1 + 1}",
    ].join("\n");
    writeDefinitionFile(projectDir, "file.sqlx", `config { type: "table" }\n${sqlContents}`);

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(asPlainObject(result.compile.compiledGraph.graphErrors)).deep.equals(asPlainObject({}));
    expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals(
      asPlainObject([
        {
          target: {
            schema: "defaultDataset",
            name: "file",
          },
          canonicalTarget: {
            schema: "defaultDataset",
            name: "file",
          },
          fileName: "definitions/file.sqlx",
          type: "table",
          query: `\n${sqlContents}`,
          enumType: "TABLE",
          hermeticity: "NON_HERMETIC",
        },
      ]),
    );
  });

  test("backtick-quoted identifiers preserve comment markers, escapes, and interpolation", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, WorkflowSettingsTemplates.bigquery);
    const sqlContents = `SELECT \`unclosed
SELECT
  \`TEMPERATURE--BODY\`,
  \`a\\\`--b\`,
  \`c\\\\\`,
  \`d/*e*/f\`,
  \`col--\${suffix}\`
FROM \`my-project.\${dataset}.tbl\``;
    const expectedSql = `SELECT \`unclosed
SELECT
  \`TEMPERATURE--BODY\`,
  \`a\\\`--b\`,
  \`c\\\\\`,
  \`d/*e*/f\`,
  \`col--v1\`
FROM \`my-project.ds.tbl\``;
    writeDefinitionFile(
      projectDir,
      "file.sqlx",
      `config { type: "table" }
js { const suffix = "v1"; const dataset = "ds"; }
pre_operations {
  SELECT \`k}--\${suffix}\`
}
${sqlContents}`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(asPlainObject(result.compile.compiledGraph.graphErrors)).deep.equals(asPlainObject({}));
    expect(result.compile.compiledGraph.tables[0].query.trim()).equals(expectedSql);
    expect(result.compile.compiledGraph.tables[0].preOps[0].trim()).equals("SELECT `k}--v1`");
  });

  test("hash comments preserve apostrophes, escapes, and commented-out pre_operations blocks", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, WorkflowSettingsTemplates.bigquery);
    writeDefinitionFile(
      projectDir,
      "hash_comments.sqlx",
      `config { type: "table" }
# pre_operations { SELECT 'don\\'t' }
pre_operations {
  # don't split here \` \\ \${not_evaluated}
  SELECT 2
}
SELECT 1 AS a # trailing \` \\ \${not_evaluated}`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(asPlainObject(result.compile.compiledGraph.graphErrors)).deep.equals(asPlainObject({}));
    expect(result.compile.compiledGraph.tables[0].preOps).deep.equals([
      "\n  # don't split here ` \\ ${not_evaluated}\n  SELECT 2\n",
    ]);
    expect(result.compile.compiledGraph.tables[0].query.trim()).equals(
      "# pre_operations { SELECT 'don\\'t' }\n\nSELECT 1 AS a # trailing ` \\ ${not_evaluated}",
    );
  });
});
