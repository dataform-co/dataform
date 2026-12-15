import { expect } from "chai";
import * as fs from "fs-extra";
import * as path from "path";

import { exampleActionDescriptor } from "df/core/actions/index_test";
import { asPlainObject, suite, test } from "df/testing";
import { TmpDirFixture } from "df/testing/fixtures";
import {
  coreExecutionRequestFromPath,
  runMainInVm,
  VALID_WORKFLOW_SETTINGS_YAML,
} from "df/testing/run_core";

suite("operation", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  suite("action configs", () => {
    test(`operations can be loaded`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/actions.yaml"),
        `
actions:
- operation:
    filename: action.sql`,
      );
      fs.writeFileSync(path.join(projectDir, "definitions/action.sql"), "SELECT 1");

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.operations)).deep.equals(
        asPlainObject([
          {
            target: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "action",
            },
            canonicalTarget: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "action",
            },
            fileName: "definitions/action.sql",
            queries: ["SELECT 1"],
            hermeticity: "NON_HERMETIC",
          },
        ]),
      );
    });
  });

  suite("sqlx and JS API config options", () => {
    const operationConfig = `{
    type: "operations",
    name: "name",
    schema: "dataset",
    database: "project",
    dependencies: ["table"],
    tags: ["tagA", "tagB"],
    disabled: true,
    description: "description",
    hermetic: true,
    hasOutput: true,
    dependOnDependencyAssertions: true,
    reservation: "reservation",
    jobLabels: {"job_key": "job_val"},
    ${exampleActionDescriptor.inputSqlxConfigBlock}
}`;

    [
      {
        filename: "operation.sqlx",
        fileContents: `
config ${operationConfig}
SELECT 1`,
      },
      {
        filename: "operation.js",
        fileContents: `operate("name", ${operationConfig}).queries(ctx => \`\n\nSELECT 1\`)`,
      },
    ].forEach((testParameters) => {
      test(`for operations configured in a ${testParameters.filename} file`, () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        fs.writeFileSync(
          path.join(projectDir, "workflow_settings.yaml"),
          VALID_WORKFLOW_SETTINGS_YAML,
        );
        fs.mkdirSync(path.join(projectDir, "definitions"));
        fs.writeFileSync(
          path.join(projectDir, "definitions/table.sqlx"),
          `config {type: "view"} SELECT 1`,
        );
        fs.writeFileSync(
          path.join(projectDir, `definitions/${testParameters.filename}`),
          testParameters.fileContents,
        );

        const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

        expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
        expect(asPlainObject(result.compile.compiledGraph.operations)).deep.equals(
          asPlainObject([
            {
              target: {
                database: "project",
                schema: "dataset",
                name: "name",
              },
              canonicalTarget: {
                database: "project",
                schema: "dataset",
                name: "name",
              },
              dependencyTargets: [
                {
                  database: "defaultProject",
                  schema: "defaultDataset",
                  name: "table",
                },
              ],
              disabled: true,
              fileName: `definitions/${testParameters.filename}`,
              hermeticity: "HERMETIC",
              hasOutput: true,
              tags: ["tagA", "tagB"],
              queries: ["\n\nSELECT 1"],
              actionDescriptor: {
                ...exampleActionDescriptor.outputActionDescriptor,
                reservation: "reservation",
                jobLabels: {
                  job_key: "job_val",
                },
              },
            },
          ]),
        );
      });
    });
  });

  test(`action config options`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "workflow_settings.yaml"), VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(path.join(projectDir, "definitions"));
    fs.writeFileSync(
      path.join(projectDir, "definitions/table.sqlx"),
      `config {type: "view"} SELECT 1`,
    );
    fs.writeFileSync(path.join(projectDir, "definitions/filename.sql"), "SELECT 1");
    fs.writeFileSync(
      path.join(projectDir, "definitions/actions.yaml"),
      `
actions:
- operation:
    name: name
    dataset: dataset
    project: project
    dependencyTargets:
    - name: table
    filename: filename.sql
    tags:
    - tagA
    - tagB
    disabled: true
    hasOutput: true
    description: description
    dependOnDependencyAssertions: true
    hermetic: true
    reservation: reservation
    jobLabels:
      job_key: job_val
`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.operations)).deep.equals(
      asPlainObject([
        {
          target: {
            database: "project",
            schema: "dataset",
            name: "name",
          },
          canonicalTarget: {
            database: "project",
            schema: "dataset",
            name: "name",
          },
          dependencyTargets: [
            {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "table",
            },
          ],
          disabled: true,
          fileName: "definitions/filename.sql",
          hermeticity: "HERMETIC",
          hasOutput: true,
          tags: ["tagA", "tagB"],
          queries: ["SELECT 1"],
          actionDescriptor: {
            description: "description",
            reservation: "reservation",
            jobLabels: {
              job_key: "job_val",
            },
          },
        },
      ]),
    );
  });

  suite("jit compilation", () => {
    test("jit compilation is supported", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/op.js"),
        `operate("op").jitCode((ctx) => Promise.resolve("select 1"))`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.operations)).deep.equals([
        {
          target: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "op",
          },
          canonicalTarget: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "op",
          },
          hermeticity: "NON_HERMETIC",
          fileName: "definitions/op.js",
          jitCode: '(ctx) => Promise.resolve("select 1")',
          actionDescriptor: {
            compilationMode: "ACTION_COMPILATION_MODE_JIT",
          },
        },
      ]);
    });

    test("jit compilation fails if queries is also provided", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/op.js"),
        `operate("op").jitCode((ctx) => "select 1").queries("select 1")`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors.length).greaterThan(0);
      expect(
        result.compile.compiledGraph.graphErrors.compilationErrors.some((e) =>
          e.message.includes("Cannot mix AoT and JiT compilation"),
        ),
      ).equals(true);
    });

    test("jit compilation is supported in sqlx", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/op.sqlx"),
        `config { type: "operations", compilation_mode: "jit" }
js {
  const foo = "bar";
}
SELECT 1
---
SELECT 2`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.operations)).deep.equals([
        {
          target: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "op",
          },
          canonicalTarget: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "op",
          },
          hermeticity: "NON_HERMETIC",
          fileName: "definitions/op.sqlx",
          jitCode: `async (jctx) => {
    const self = jctx.self ? jctx.self.bind(jctx) : undefined;
    const ref = jctx.ref ? jctx.ref.bind(jctx) : undefined;
    const resolve = jctx.resolve ? jctx.resolve.bind(jctx) : undefined;
    const name = jctx.name ? jctx.name.bind(jctx) : undefined;
    const when = jctx.when ? jctx.when.bind(jctx) : undefined;
    const incremental = jctx.incremental ? jctx.incremental.bind(jctx) : undefined;
    const schema = jctx.schema ? jctx.schema.bind(jctx) : undefined;
    const database = jctx.database ? jctx.database.bind(jctx) : undefined;
    const adapter = jctx.adapter ? jctx.adapter : undefined;
    const data = jctx.data ? jctx.data : undefined;
    const executionData = jctx.executionData ? jctx.executionData : undefined;
    const __dataformSqlPlaceholder = (source, value) => { if (value === undefined) { throw new Error("SQL placeholder \${" + source + "} evaluated to undefined."); } return value; };
    
  const foo = "bar";

    return {
        queries: [
          \`

SELECT 1
\`, \`
SELECT 2\`
        ],
      };
    }`,
          actionDescriptor: {
            compilationMode: "ACTION_COMPILATION_MODE_JIT",
          },
        },
      ]);
    });
  });

  suite("Lakehouse (4-part) targets", () => {
    test("compiles operation with lakehouse block and hasOutput: true", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/op_lh.sqlx"),
        `
config {
  type: "operations",
  hasOutput: true,
  project: "p",
  lakehouse: { catalog: "c", namespace: "n" },
  name: "op_tbl"
}
CREATE OR REPLACE TABLE \${self()} AS SELECT 1 AS id
`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      const op = result.compile.compiledGraph.operations[0];
      expect(asPlainObject(op.target)).deep.equals({
        database: "p",
        schema: "c.n",
        name: "op_tbl",
        targetType: "TARGET_TYPE_LAKEHOUSE",
      });
      expect(op.queries[0].trim()).equals(
        "CREATE OR REPLACE TABLE `p.c.n.op_tbl` AS SELECT 1 AS id",
      );
    });

    test("fails when operation specifies lakehouse without hasOutput: true", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/op_lh_err.sqlx"),
        `
config {
  type: "operations",
  lakehouse: { catalog: "c", namespace: "n" },
  name: "op_tbl"
}
SELECT 1
`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors.length).greaterThan(0);
      expect(result.compile.compiledGraph.graphErrors.compilationErrors[0].message).contains(
        "Actions of type 'operations' may only specify 'lakehouse' if they specify 'hasOutput: true'.",
      );
    });
  });

  test("fluent .database() and .schema() update both target and canonicalTarget with suffixes and prefixes", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(
      path.join(projectDir, "workflow_settings.yaml"),
      `
defaultProject: defaultProject
defaultDataset: defaultDataset
projectSuffix: ps
datasetSuffix: ds
namePrefix: tp
`,
    );
    fs.mkdirSync(path.join(projectDir, "definitions"));
    fs.writeFileSync(
      path.join(projectDir, "definitions/fluent_op.js"),
      `
operate("custom_op")
  .hasOutput(true)
  .database("customProject")
  .schema("customDataset")
  .queries(ctx => \`CREATE OR REPLACE TABLE \${ctx.self()} AS SELECT 1 AS id\`);
`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.operations)).deep.equals([
      {
        target: {
          database: "customProject_ps",
          schema: "customDataset_ds",
          name: "tp_custom_op",
        },
        canonicalTarget: {
          database: "customProject",
          schema: "customDataset",
          name: "custom_op",
        },
        fileName: "definitions/fluent_op.js",
        hasOutput: true,
        hermeticity: "NON_HERMETIC",
        queries: [
          "CREATE OR REPLACE TABLE `customProject_ps.customDataset_ds.tp_custom_op` AS SELECT 1 AS id",
        ],
      },
    ]);
  });
});
