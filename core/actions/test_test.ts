import { expect } from "chai";
import * as fs from "fs-extra";
import * as path from "path";

import { asPlainObject, suite, test } from "df/testing";
import { TmpDirFixture } from "df/testing/fixtures";
import {
  coreExecutionRequestFromPath,
  runMainInVm,
  VALID_WORKFLOW_SETTINGS_YAML,
} from "df/testing/run_core";

suite("test", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  test(`test with no inputs`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    const workflowSettingsPath = path.join(projectDir, "workflow_settings.yaml");
    const definitionsDir = path.join(projectDir, "definitions");
    const actionsYamlPath = path.join(definitionsDir, "actions.yaml");
    const actionSqlPath = path.join(definitionsDir, "action.sql");
    const actionTestSqlxPath = path.join(definitionsDir, "action_test.sqlx");

    fs.writeFileSync(workflowSettingsPath, VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(definitionsDir);
    fs.writeFileSync(
      actionsYamlPath,
      `
actions:
- table:
    filename: action.sql`,
    );
    fs.writeFileSync(actionSqlPath, "SELECT 1");
    fs.writeFileSync(
      actionTestSqlxPath,
      `
config {
  type: "test",
  action: "action",
  tags: ["tag1", "tag2"]
}
SELECT 1`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.tests)).deep.equals(
      asPlainObject([
        {
          // Original test properties
          name: "action_test",
          testQuery: "SELECT 1",
          expectedOutputQuery: "\n\nSELECT 1",
          fileName: "definitions/action_test.sqlx",
          tags: ["tag1", "tag2"],
          target: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "action_test",
          },
          canonicalTarget: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "action_test",
          },
        },
      ]),
    );
    expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals(
      asPlainObject([
        {
          target: {
            database: "defaultProject",
            name: "action",
            schema: "defaultDataset",
          },
          canonicalTarget: {
            database: "defaultProject",
            name: "action",
            schema: "defaultDataset",
          },
          enumType: "TABLE",
          fileName: "definitions/action.sql",
          hermeticity: "NON_HERMETIC",
          query: "SELECT 1",
          type: "table",
        },
      ]),
    );
  });

  test(`test with multiple_inputs input`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    const workflowSettingsPath = path.join(projectDir, "workflow_settings.yaml");
    const definitionsDir = path.join(projectDir, "definitions");
    const actionsYamlPath = path.join(definitionsDir, "actions.yaml");
    const action1SqlxPath = path.join(definitionsDir, "action1.sqlx");
    const action1TestSqlxPath = path.join(definitionsDir, "action1_test.sqlx");
    const action2SqlxPath = path.join(definitionsDir, "action2.sqlx");
    const action2TestSqlxPath = path.join(definitionsDir, "action2_test.sqlx");

    fs.writeFileSync(workflowSettingsPath, VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(definitionsDir);

    // Add a declaration
    fs.writeFileSync(
      actionsYamlPath,
      `
actions:
- declaration:
    name: a_declaration`,
    );

    // Add an action with a test, reads from declaration
    fs.writeFileSync(
      action1SqlxPath,
      `
config {
  type: "table",
}
SELECT a,b,c FROM \${ref("a_declaration")}
    `,
    );
    fs.writeFileSync(
      action1TestSqlxPath,
      `
config {
  type: "test",
  action: "action1"
}
input "a_declaration" {
  SELECT 1 AS a, 2 AS b, 3 AS c, 4 AS d
}
SELECT 1 AS a, 2 AS b, 3 AS c`,
    );

    // Add an action with a test, reads from previous action
    fs.writeFileSync(
      action2SqlxPath,
      `
config {
  type: "table",
}
SELECT a,b FROM \${ref("action1")}
    `,
    );
    fs.writeFileSync(
      action2TestSqlxPath,
      `
config {
  type: "test",
  action: "action2"
}
input "action1" {
  SELECT 1 AS a, 2 AS b, 3 AS c
}
SELECT 1 AS a, 2 AS b`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.tests)).deep.equals(
      asPlainObject([
        {
          // Original test properties
          name: "action1_test",
          testQuery: "\n\nSELECT a,b,c FROM (\n  SELECT 1 AS a, 2 AS b, 3 AS c, 4 AS d\n)\n    ",
          expectedOutputQuery: "\n\n\nSELECT 1 AS a, 2 AS b, 3 AS c",
          fileName: "definitions/action1_test.sqlx",
          target: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "action1_test",
          },
          canonicalTarget: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "action1_test",
          },
        },
        {
          // Original test properties
          name: "action2_test",
          testQuery: "\n\nSELECT a,b FROM (\n  SELECT 1 AS a, 2 AS b, 3 AS c\n)\n    ",
          expectedOutputQuery: "\n\n\nSELECT 1 AS a, 2 AS b",
          fileName: "definitions/action2_test.sqlx",
          target: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "action2_test",
          },
          canonicalTarget: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "action2_test",
          },
        },
      ]),
    );
    expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals(
      asPlainObject([
        {
          target: {
            database: "defaultProject",
            name: "action1",
            schema: "defaultDataset",
          },
          canonicalTarget: {
            database: "defaultProject",
            name: "action1",
            schema: "defaultDataset",
          },
          dependencyTargets: [
            {
              database: "defaultProject",
              name: "a_declaration",
              schema: "defaultDataset",
            },
          ],
          enumType: "TABLE",
          fileName: "definitions/action1.sqlx",
          hermeticity: "NON_HERMETIC",
          query: "\n\nSELECT a,b,c FROM `defaultProject.defaultDataset.a_declaration`\n    ",
          type: "table",
        },
        {
          target: {
            database: "defaultProject",
            name: "action2",
            schema: "defaultDataset",
          },
          canonicalTarget: {
            database: "defaultProject",
            name: "action2",
            schema: "defaultDataset",
          },
          dependencyTargets: [
            {
              database: "defaultProject",
              name: "action1",
              schema: "defaultDataset",
            },
          ],
          enumType: "TABLE",
          fileName: "definitions/action2.sqlx",
          hermeticity: "NON_HERMETIC",
          query: "\n\nSELECT a,b FROM `defaultProject.defaultDataset.action1`\n    ",
          type: "table",
        },
      ]),
    );
  });

  test(`test with two actions with same name and different schema`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    const workflowSettingsPath = path.join(projectDir, "workflow_settings.yaml");
    const definitionsDir = path.join(projectDir, "definitions");
    const schema1actionSqlxPath = path.join(definitionsDir, "schema1_action.sqlx");
    const schema2actionSqlxPath = path.join(definitionsDir, "schema2_action.sqlx");
    const schema1actionTestSqlxPath = path.join(definitionsDir, "schema1_action_test.sqlx");
    const schema2actionTestSqlxPath = path.join(definitionsDir, "schema2_action_test.sqlx");

    fs.writeFileSync(workflowSettingsPath, VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(definitionsDir);
    fs.writeFileSync(
      schema1actionSqlxPath,
      `
config {
  schema: "schema1",
  name: "action",
  type: "table",
}
SELECT 1
    `,
    );
    fs.writeFileSync(
      schema2actionSqlxPath,
      `
config {
  schema: "schema2",
  name: "action",
  type: "table",
}
SELECT 2
    `,
    );
    fs.writeFileSync(
      schema1actionTestSqlxPath,
      `
config {
  type: "test",
  action: {
    dataset: "schema1",
    name: "action",
  },
}
SELECT 1`,
    );
    fs.writeFileSync(
      schema2actionTestSqlxPath,
      `
config {
  type: "test",
  action: {
    dataset: "schema2",
    name: "action",
  },
}
SELECT 2`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.tests)).deep.equals(
      asPlainObject([
        {
          // Original test properties
          name: "schema1_action_test",
          testQuery: "\n\nSELECT 1\n    ",
          expectedOutputQuery: "\n\nSELECT 1",
          fileName: "definitions/schema1_action_test.sqlx",

          // New properties
          target: {
            database: "defaultProject",
            schema: "schema1",
            name: "schema1_action_test",
          },
          canonicalTarget: {
            database: "defaultProject",
            schema: "schema1",
            name: "schema1_action_test",
          },
        },
        {
          // Original test properties
          name: "schema2_action_test",
          testQuery: "\n\nSELECT 2\n    ",
          expectedOutputQuery: "\n\nSELECT 2",
          fileName: "definitions/schema2_action_test.sqlx",

          // New properties
          target: {
            database: "defaultProject",
            schema: "schema2",
            name: "schema2_action_test",
          },
          canonicalTarget: {
            database: "defaultProject",
            schema: "schema2",
            name: "schema2_action_test",
          },
        },
      ]),
    );
    expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals(
      asPlainObject([
        {
          target: {
            database: "defaultProject",
            name: "action",
            schema: "schema1",
          },
          canonicalTarget: {
            database: "defaultProject",
            name: "action",
            schema: "schema1",
          },
          enumType: "TABLE",
          fileName: "definitions/schema1_action.sqlx",
          hermeticity: "NON_HERMETIC",
          query: "\n\nSELECT 1\n    ",
          type: "table",
        },
        {
          target: {
            database: "defaultProject",
            name: "action",
            schema: "schema2",
          },
          canonicalTarget: {
            database: "defaultProject",
            name: "action",
            schema: "schema2",
          },
          enumType: "TABLE",
          fileName: "definitions/schema2_action.sqlx",
          hermeticity: "NON_HERMETIC",
          query: "\n\nSELECT 2\n    ",
          type: "table",
        },
      ]),
    );
  });

  test(`test with empty test sql`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    const workflowSettingsPath = path.join(projectDir, "workflow_settings.yaml");
    const definitionsDir = path.join(projectDir, "definitions");
    const actionsYamlPath = path.join(definitionsDir, "actions.yaml");
    const action1SqlxPath = path.join(definitionsDir, "action1.sqlx");
    const action1TestSqlxPath = path.join(definitionsDir, "action1_test.sqlx");
    const action2SqlxPath = path.join(definitionsDir, "action2.sqlx");
    const action2TestSqlxPath = path.join(definitionsDir, "action2_test.sqlx");

    fs.writeFileSync(workflowSettingsPath, VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(definitionsDir);

    // Add a declaration
    fs.writeFileSync(
      actionsYamlPath,
      `
actions:
- declaration:
    name: a_declaration`,
    );

    // Add an action with a test, reads from declaration
    fs.writeFileSync(
      action1SqlxPath,
      `
config {
  type: "table",
}
SELECT a,b,c FROM \${ref("a_declaration")}
    `,
    );
    fs.writeFileSync(
      action1TestSqlxPath,
      `
config {
  type: "test",
  action: "action1"
}
input "a_declaration" {
  SELECT 1 AS a, 2 AS b, 3 AS c, 4 AS d
}
`,
    );

    // Add an action with a test, reads from previous action
    fs.writeFileSync(
      action2SqlxPath,
      `
config {
  type: "table",
}
SELECT a,b FROM \${ref("action1")}
    `,
    );
    fs.writeFileSync(
      action2TestSqlxPath,
      `
config {
  type: "test",
  action: "action2"
}
input "action1" {
  SELECT 1 AS a, 2 AS b, 3 AS c
}
SELECT 1 AS a, 2 AS b`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors.length).equals(1);
    expect(result.compile.compiledGraph.graphErrors.compilationErrors[0].message).contains(
      `Expected query is empty.`,
    );
  });

  suite("incremental actions", () => {
    test(`sqlx test uses the full-refresh query`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      const workflowSettingsPath = path.join(projectDir, "workflow_settings.yaml");
      const definitionsDir = path.join(projectDir, "definitions");
      const actionsYamlPath = path.join(definitionsDir, "actions.yaml");
      const actionSqlxPath = path.join(definitionsDir, "action.sqlx");
      const actionTestSqlxPath = path.join(definitionsDir, "action_test.sqlx");

      fs.writeFileSync(workflowSettingsPath, VALID_WORKFLOW_SETTINGS_YAML);
      fs.mkdirSync(definitionsDir);
      fs.writeFileSync(
        actionsYamlPath,
        `
actions:
- declaration:
    name: source`,
      );
      fs.writeFileSync(
        actionSqlxPath,
        `
config {
  type: "incremental"
}
pre_operations {
  DECLARE max_ts TIMESTAMP DEFAULT (SELECT MAX(ts) FROM \${self()})
}
SELECT id, ts FROM \${ref("source")}
\${when(incremental(), \`WHERE ts > max_ts\`, \`WHERE ts IS NOT NULL\`)}
incremental_where {
  ts > TIMESTAMP("2000-01-01")
}
post_operations {
  SELECT "post_op"
}`,
      );
      fs.writeFileSync(
        actionTestSqlxPath,
        `
config {
  type: "test",
  action: "action"
}
input "source" {
  SELECT 1 AS id, TIMESTAMP("2026-01-01") AS ts
}
SELECT 1 AS id, TIMESTAMP("2026-01-01") AS ts`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      // The ref is replaced by the input and the false branch of when(incremental()) is used. The
      // pre-operation, incremental_where predicate and post-operation are not part of the query.
      expect(asPlainObject(result.compile.compiledGraph.tests)).deep.equals(
        asPlainObject([
          {
            name: "action_test",
            testQuery:
              '\n\n\nSELECT id, ts FROM (\n  SELECT 1 AS id, TIMESTAMP("2026-01-01") AS ts\n)\nWHERE ts IS NOT NULL\n\n',
            expectedOutputQuery: '\n\n\nSELECT 1 AS id, TIMESTAMP("2026-01-01") AS ts',
            fileName: "definitions/action_test.sqlx",
            target: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "action_test",
            },
            canonicalTarget: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "action_test",
            },
          },
        ]),
      );
    });

    test(`js api test uses the full-refresh query`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      const workflowSettingsPath = path.join(projectDir, "workflow_settings.yaml");
      const definitionsDir = path.join(projectDir, "definitions");
      const fileJsPath = path.join(definitionsDir, "file.js");

      fs.writeFileSync(workflowSettingsPath, VALID_WORKFLOW_SETTINGS_YAML);
      fs.mkdirSync(definitionsDir);
      fs.writeFileSync(
        fileJsPath,
        `
declare({ name: "source" });
publish("action", { type: "incremental" }).query(
  (ctx) =>
    \`SELECT id FROM \${ctx.ref("source")} \${ctx.when(
      ctx.incremental(),
      \`WHERE id > (SELECT MAX(id) FROM \${ctx.self()})\`,
      "WHERE TRUE",
    )}\`,
);
test("action_test")
  .action("action")
  .input("source", "SELECT 1 AS id")
  .expect("SELECT 1 AS id");
`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.tests)).deep.equals(
        asPlainObject([
          {
            name: "action_test",
            testQuery: "SELECT id FROM (SELECT 1 AS id) WHERE TRUE",
            expectedOutputQuery: "SELECT 1 AS id",
            fileName: "definitions/file.js",
            target: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "action_test",
            },
            canonicalTarget: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "action_test",
            },
          },
        ]),
      );
    });

    test(`refs in either argument of when() need an input`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      const workflowSettingsPath = path.join(projectDir, "workflow_settings.yaml");
      const definitionsDir = path.join(projectDir, "definitions");
      const actionsYamlPath = path.join(definitionsDir, "actions.yaml");
      const actionSqlxPath = path.join(definitionsDir, "action.sqlx");
      const actionTestSqlxPath = path.join(definitionsDir, "action_test.sqlx");

      fs.writeFileSync(workflowSettingsPath, VALID_WORKFLOW_SETTINGS_YAML);
      fs.mkdirSync(definitionsDir);
      fs.writeFileSync(
        actionsYamlPath,
        `
actions:
- declaration:
    name: source
- declaration:
    name: other`,
      );
      fs.writeFileSync(
        actionSqlxPath,
        `
config { type: "incremental" }
SELECT id FROM \${ref("source")}
\${when(incremental(), \`WHERE id IN (SELECT id FROM \${ref("other")})\`)}`,
      );
      fs.writeFileSync(
        actionTestSqlxPath,
        `
config { type: "test", action: "action" }
input "source" { SELECT 1 AS id }
SELECT 1 AS id`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      const errors = result.compile.compiledGraph.graphErrors.compilationErrors;
      expect(errors.length).equals(1);
      expect(errors[0].message).contains(
        `Input for action "{"name":"other"}" has not been provided.`,
      );
    });

    test(`includeTestsInCompiledGraph makes the incremental table depend on its test`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      const workflowSettingsPath = path.join(projectDir, "workflow_settings.yaml");
      const definitionsDir = path.join(projectDir, "definitions");
      const actionSqlxPath = path.join(definitionsDir, "action.sqlx");
      const actionTestSqlxPath = path.join(definitionsDir, "action_test.sqlx");

      fs.writeFileSync(
        workflowSettingsPath,
        `
defaultProject: defaultProject
defaultDataset: defaultDataset
defaultLocation: US
includeTestsInCompiledGraph: true
`,
      );
      fs.mkdirSync(definitionsDir);
      fs.writeFileSync(
        actionSqlxPath,
        `
config { type: "incremental" }
SELECT 1 AS id`,
      );
      fs.writeFileSync(
        actionTestSqlxPath,
        `
config { type: "test", action: "action" }
SELECT 1 AS id`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals(
        asPlainObject([
          {
            target: { database: "defaultProject", schema: "defaultDataset", name: "action" },
            canonicalTarget: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "action",
            },
            dependencyTargets: [
              { database: "defaultProject", schema: "defaultDataset", name: "action_test" },
            ],
            enumType: "INCREMENTAL",
            fileName: "definitions/action.sqlx",
            hermeticity: "NON_HERMETIC",
            incrementalQuery: "\n\nSELECT 1 AS id",
            query: "\n\nSELECT 1 AS id",
            type: "incremental",
          },
        ]),
      );
    });
  });

  suite("actions without an ahead-of-time query", () => {
    ["table", "view", "incremental"].forEach((actionType) => {
      test(`test on a JiT-compiled ${actionType} fails to compile with a clear error`, () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        const workflowSettingsPath = path.join(projectDir, "workflow_settings.yaml");
        const definitionsDir = path.join(projectDir, "definitions");
        const actionSqlxPath = path.join(definitionsDir, "action.sqlx");
        const actionTestSqlxPath = path.join(definitionsDir, "action_test.sqlx");

        fs.writeFileSync(workflowSettingsPath, VALID_WORKFLOW_SETTINGS_YAML);
        fs.mkdirSync(definitionsDir);
        fs.writeFileSync(
          actionSqlxPath,
          `config { type: "${actionType}", compilation_mode: "jit" }
js {
  const foo = "bar";
}
SELECT 1 AS id`,
        );
        fs.writeFileSync(
          actionTestSqlxPath,
          `
config { type: "test", action: "action" }
SELECT 1 AS id`,
        );

        const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

        const errors = result.compile.compiledGraph.graphErrors.compilationErrors;
        expect(errors.map((error) => error.message)).deep.equals([
          `Action defaultProject.defaultDataset.action has no query to test. Actions that use JiT compilation, or that define no query, can't be tested.`,
        ]);
      });
    });
    ["table", "view", "incremental"].forEach((actionType) => {
      [
        { description: "no query", queryCall: "", actionErrors: [] },
        {
          description: "a null query",
          queryCall: ".query(null)",
          // Validating the action's compiled proto also rejects the null query.
          actionErrors: [`Unexpected empty value for "query".`],
        },
      ].forEach(({ description, queryCall, actionErrors }) => {
        test(`test on a js ${actionType} with ${description} fails to compile with a clear error`, () => {
          const projectDir = tmpDirFixture.createNewTmpDir();
          const workflowSettingsPath = path.join(projectDir, "workflow_settings.yaml");
          const definitionsDir = path.join(projectDir, "definitions");
          const fileJsPath = path.join(definitionsDir, "file.js");

          fs.writeFileSync(workflowSettingsPath, VALID_WORKFLOW_SETTINGS_YAML);
          fs.mkdirSync(definitionsDir);
          fs.writeFileSync(
            fileJsPath,
            `
publish("action", { type: "${actionType}" })${queryCall};
test("action_test").action("action").expect("SELECT 1 AS id");
`,
          );

          const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

          const errors = result.compile.compiledGraph.graphErrors.compilationErrors;
          expect(errors.map((error) => error.message)).deep.equals([
            ...actionErrors,
            `Action defaultProject.defaultDataset.action has no query to test. Actions that use JiT compilation, or that define no query, can't be tested.`,
          ]);
        });
      });
    });
  });

  test(`test with includeTestsInCompiledGraph set`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    const workflowSettingsPath = path.join(projectDir, "workflow_settings.yaml");
    const definitionsDir = path.join(projectDir, "definitions");
    const actionsYamlPath = path.join(definitionsDir, "actions.yaml");
    const actionSqlPath = path.join(definitionsDir, "action.sql");
    const actionTestSqlxPath = path.join(definitionsDir, "action_test.sqlx");

    fs.writeFileSync(
      workflowSettingsPath,
      `
defaultProject: defaultProject
defaultDataset: defaultDataset
defaultLocation: US
includeTestsInCompiledGraph: true
`,
    );
    fs.mkdirSync(definitionsDir);
    fs.writeFileSync(
      actionsYamlPath,
      `
actions:
- table:
    filename: action.sql`,
    );
    fs.writeFileSync(actionSqlPath, "SELECT 1");
    fs.writeFileSync(
      actionTestSqlxPath,
      `
config {
  type: "test",
  action: "action",
  tags: ["tag1", "tag2"]
}
SELECT 1`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.tests)).deep.equals(
      asPlainObject([
        {
          // Original test properties
          name: "action_test",
          testQuery: "SELECT 1",
          expectedOutputQuery: "\n\nSELECT 1",
          fileName: "definitions/action_test.sqlx",
          tags: ["tag1", "tag2"],
          target: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "action_test",
          },
          canonicalTarget: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "action_test",
          },
        },
      ]),
    );
    expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals(
      asPlainObject([
        {
          target: {
            database: "defaultProject",
            name: "action",
            schema: "defaultDataset",
          },
          canonicalTarget: {
            database: "defaultProject",
            name: "action",
            schema: "defaultDataset",
          },
          enumType: "TABLE",
          fileName: "definitions/action.sql",
          hermeticity: "NON_HERMETIC",
          query: "SELECT 1",
          type: "table",
          dependencyTargets: [
            {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "action_test",
            },
          ],
        },
      ]),
    );
  });

  const nonTestableTarget = {
    database: "defaultProject",
    schema: "defaultDataset",
    name: "action",
  };
  [
    {
      actionType: "operations",
      actionSqlx: `config { type: "operations" }\nSELECT 1`,
      compiledGraphField: "operations" as const,
      expectedCompiledAction: { queries: ["\nSELECT 1"], hermeticity: "NON_HERMETIC" },
    },
    {
      actionType: "assertion",
      actionSqlx: `config { type: "assertion" }\nSELECT 1`,
      compiledGraphField: "assertions" as const,
      expectedCompiledAction: { query: "\nSELECT 1" },
    },
    {
      actionType: "declaration",
      actionSqlx: `config { type: "declaration" }`,
      compiledGraphField: "declarations" as const,
      expectedCompiledAction: {},
    },
  ].forEach(({ actionType, actionSqlx, compiledGraphField, expectedCompiledAction }) => {
    test(`test with includeTestsInCompiledGraph set on an untestable ${actionType} action fails to compile`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      const workflowSettingsPath = path.join(projectDir, "workflow_settings.yaml");
      const definitionsDir = path.join(projectDir, "definitions");
      const actionSqlxPath = path.join(definitionsDir, "action.sqlx");
      const actionTestSqlxPath = path.join(definitionsDir, "action_test.sqlx");

      fs.writeFileSync(
        workflowSettingsPath,
        `
defaultProject: defaultProject
defaultDataset: defaultDataset
defaultLocation: US
includeTestsInCompiledGraph: true
`,
      );
      fs.mkdirSync(definitionsDir);
      fs.writeFileSync(actionSqlxPath, actionSqlx);
      fs.writeFileSync(
        actionTestSqlxPath,
        `
config { type: "test", action: "action" }
SELECT 1`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));
      const compiledGraph = result.compile.compiledGraph;

      expect(compiledGraph.graphErrors.compilationErrors.map((error) => error.message)).deep.equals(
        [
          `Action {"schema":"defaultDataset","name":"action","database":"defaultProject"} could not be found.`,
          `Tests are only supported for tables, views and incremental tables. Action "defaultProject.defaultDataset.action" is not one of these.`,
        ],
      );
      // The action still compiles, and the test is not added as its dependency.
      expect(asPlainObject(compiledGraph[compiledGraphField])).deep.equals(
        asPlainObject([
          {
            target: nonTestableTarget,
            canonicalTarget: nonTestableTarget,
            fileName: "definitions/action.sqlx",
            ...expectedCompiledAction,
          },
        ]),
      );
    });
  });

  test(`test supports defaultJobLabels and jobLabels in sqlx and js`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    const workflowSettingsPath = path.join(projectDir, "workflow_settings.yaml");
    const definitionsDir = path.join(projectDir, "definitions");

    fs.writeFileSync(
      workflowSettingsPath,
      `
defaultProject: defaultProject
defaultDataset: defaultDataset
defaultLocation: US
defaultJobLabels:
  env: dev
  team: test_team
`,
    );
    fs.mkdirSync(definitionsDir);
    fs.writeFileSync(
      path.join(definitionsDir, "actions.yaml"),
      `
actions:
- table:
    filename: action.sql`,
    );
    fs.writeFileSync(path.join(definitionsDir, "action.sql"), "SELECT 1");
    fs.writeFileSync(
      path.join(definitionsDir, "sqlx_test.sqlx"),
      `
config {
  type: "test",
  action: "action",
  jobLabels: {
    env: "prod",
    cost_center: "analytics"
  }
}
SELECT 1`,
    );
    // Tests that don't set jobLabels must still inherit defaultJobLabels.
    fs.writeFileSync(
      path.join(definitionsDir, "sqlx_defaults_test.sqlx"),
      `
config {
  type: "test",
  action: "action"
}
SELECT 1`,
    );
    fs.writeFileSync(
      path.join(definitionsDir, "js_test.js"),
      `
test("js_test")
  .action("action")
  .jobLabels({ env: "staging" })
  .expect("SELECT 1");

test("js_defaults_test")
  .action("action")
  .expect("SELECT 1");
`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    const testByName = new Map(result.compile.compiledGraph.tests.map((t) => [t.name, t]));
    expect(asPlainObject(testByName.get("sqlx_test")?.actionDescriptor)).deep.equals({
      jobLabels: {
        env: "prod",
        team: "test_team",
        cost_center: "analytics",
      },
    });
    expect(asPlainObject(testByName.get("js_test")?.actionDescriptor)).deep.equals({
      jobLabels: {
        env: "staging",
        team: "test_team",
      },
    });
    expect(asPlainObject(testByName.get("sqlx_defaults_test")?.actionDescriptor)).deep.equals({
      jobLabels: {
        env: "dev",
        team: "test_team",
      },
    });
    expect(asPlainObject(testByName.get("js_defaults_test")?.actionDescriptor)).deep.equals({
      jobLabels: {
        env: "dev",
        team: "test_team",
      },
    });
  });

  suite("ignoreRowOrder", () => {
    function compileProject(files: { [path: string]: string }) {
      const projectDir = tmpDirFixture.createNewTmpDir();
      const definitionsDir = path.join(projectDir, "definitions");
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(definitionsDir);
      Object.entries(files).forEach(([filename, contents]) =>
        fs.writeFileSync(path.join(definitionsDir, filename), contents),
      );
      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));
      return {
        errors: result.compile.compiledGraph.graphErrors.compilationErrors,
        tests: new Map(result.compile.compiledGraph.tests.map((t) => [t.name, t])),
      };
    }

    test(`sqlx config sets the field and leaves the queries unchanged`, () => {
      const { errors, tests } = compileProject({
        "action.sqlx": `
config { type: "view" }
SELECT 1 AS id`,
        "on_test.sqlx": `
config { type: "test", action: "action", ignoreRowOrder: true }
SELECT 1 AS id`,
        "off_test.sqlx": `
config { type: "test", action: "action", ignoreRowOrder: false }
SELECT 1 AS id`,
        "unset_test.sqlx": `
config { type: "test", action: "action" }
SELECT 1 AS id`,
      });

      expect(errors).deep.equals([]);
      expect(tests.get("on_test").ignoreRowOrder).equals(true);
      expect(tests.get("off_test").ignoreRowOrder).equals(false);
      expect(tests.get("unset_test").ignoreRowOrder).equals(false);
      // The option doesn't change the compiled queries, so a test without it compiles as before.
      for (const name of ["on_test", "off_test", "unset_test"]) {
        expect(tests.get(name).testQuery).equals("\n\nSELECT 1 AS id");
        expect(tests.get(name).expectedOutputQuery).equals("\n\nSELECT 1 AS id");
      }
      expect(asPlainObject(tests.get("unset_test"))).not.to.have.property("ignoreRowOrder");
    });

    test(`js api method sets and clears the field`, () => {
      const { errors, tests } = compileProject({
        "file.js": `
publish("action", { type: "view" }).query("SELECT 1 AS id");
test("on_test").action("action").ignoreRowOrder().expect("SELECT 1 AS id");
test("off_test").action("action").ignoreRowOrder().ignoreRowOrder(false).expect("SELECT 1 AS id");`,
      });

      expect(errors).deep.equals([]);
      expect(tests.get("on_test").ignoreRowOrder).equals(true);
      expect(tests.get("off_test").ignoreRowOrder).equals(false);
      expect(tests.get("on_test").testQuery).equals("SELECT 1 AS id");
    });

    test(`a non-boolean value is a compile error`, () => {
      const { errors, tests } = compileProject({
        "action.sqlx": `
config { type: "view" }
SELECT 1 AS id`,
        "string_test.sqlx": `
config { type: "test", action: "action", ignoreRowOrder: "true" }
SELECT 1 AS id`,
      });

      expect(errors.map((e) => [e.fileName, e.message])).deep.equals([
        ["definitions/string_test.sqlx", "ignoreRowOrder must be true or false."],
      ]);
      expect(tests.get("string_test").ignoreRowOrder).equals(false);
    });

    test(`an undefined value is treated as unset`, () => {
      const { errors, tests } = compileProject({
        "action.sqlx": `
config { type: "view" }
SELECT 1 AS id`,
        "sqlx_test.sqlx": `
config { type: "test", action: "action", ignoreRowOrder: undefined }
SELECT 1 AS id`,
        "file.js": `
function forwardingTest(name, { ignoreRowOrder } = {}) {
  return test(name).action("action").config({ ignoreRowOrder });
}
forwardingTest("js_test").expect("SELECT 1 AS id");`,
      });

      expect(errors).deep.equals([]);
      for (const name of ["sqlx_test", "js_test"]) {
        expect(asPlainObject(tests.get(name))).not.to.have.property("ignoreRowOrder");
      }
    });

    test(`null and number values are compile errors`, () => {
      const { errors, tests } = compileProject({
        "action.sqlx": `
config { type: "view" }
SELECT 1 AS id`,
        "null_test.sqlx": `
config { type: "test", action: "action", ignoreRowOrder: null }
SELECT 1 AS id`,
        "number_test.sqlx": `
config { type: "test", action: "action", ignoreRowOrder: 1 }
SELECT 1 AS id`,
      });

      expect(errors.map((e) => [e.fileName, e.message])).deep.equals([
        ["definitions/null_test.sqlx", "ignoreRowOrder must be true or false."],
        ["definitions/number_test.sqlx", "ignoreRowOrder must be true or false."],
      ]);
      expect(tests.get("null_test").ignoreRowOrder).equals(false);
      expect(tests.get("number_test").ignoreRowOrder).equals(false);
    });
  });

  suite("action config and legacy dataset alias", () => {
    function compileProject(files: { [path: string]: string }) {
      const projectDir = tmpDirFixture.createNewTmpDir();
      const definitionsDir = path.join(projectDir, "definitions");
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(definitionsDir);
      Object.entries(files).forEach(([filename, contents]) =>
        fs.writeFileSync(path.join(definitionsDir, filename), contents),
      );
      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));
      return {
        errors: result.compile.compiledGraph.graphErrors.compilationErrors,
        tests: new Map(result.compile.compiledGraph.tests.map((t) => [t.name, t])),
      };
    }

    test("legacy dataset config and .dataset() JS method remain valid aliases for action", () => {
      const { errors, tests } = compileProject({
        "action.sqlx": `
config { type: "table", dataset: "analytics" }
SELECT 1 AS id`,
        "legacy_sqlx_test.sqlx": `
config { type: "test", dataset: { dataset: "analytics", name: "action" } }
SELECT 1 AS id`,
        "modern_sqlx_test.sqlx": `
config { type: "test", action: { dataset: "analytics", name: "action" } }
SELECT 1 AS id`,
        "js_tests.js": `
const sharedConfig = { dataset: { dataset: "analytics", name: "action" } };
test("legacy_js_method_test").dataset({ dataset: "analytics", name: "action" }).expect("SELECT 1 AS id");
test("legacy_js_config_test_1").config(sharedConfig).expect("SELECT 1 AS id");
test("legacy_js_config_test_2").config(sharedConfig).expect("SELECT 1 AS id");
if (sharedConfig.dataset === undefined || "action" in sharedConfig) {
  throw new Error("config() mutated caller-owned object");
}`,
      });

      expect(errors).deep.equals([]);
      const modern = asPlainObject(tests.get("modern_sqlx_test"));
      const legacy = asPlainObject(tests.get("legacy_sqlx_test"));
      expect(legacy.testQuery).equals(modern.testQuery);
      expect(legacy.expectedOutputQuery).equals(modern.expectedOutputQuery);
      expect(legacy.target).deep.equals({
        database: "defaultProject",
        schema: "analytics",
        name: "legacy_sqlx_test",
      });
      for (const name of [
        "legacy_js_method_test",
        "legacy_js_config_test_1",
        "legacy_js_config_test_2",
      ]) {
        expect(tests.get(name).testQuery).equals("\n\nSELECT 1 AS id");
        expect(asPlainObject(tests.get(name).target)).deep.equals({
          database: "defaultProject",
          schema: "analytics",
          name,
        });
      }
    });

    test("specifying both action and dataset in the same config reports a compile error and uses action", () => {
      const { errors, tests } = compileProject({
        "a.sqlx": `config { type: "table" }\nSELECT 1 AS id`,
        "b.sqlx": `config { type: "table" }\nSELECT 2 AS id`,
        "both_values_test.sqlx": `
config { type: "test", action: "a", dataset: "b" }
SELECT 1 AS id`,
        "empty_legacy_test.sqlx": `
config { type: "test", action: "a", dataset: "" }
SELECT 1 AS id`,
      });

      expect(errors.map((e) => ({ fileName: e.fileName, message: e.message }))).deep.equals([
        {
          fileName: "definitions/both_values_test.sqlx",
          message:
            "'dataset' is a legacy alias for 'action'; cannot specify both at the same time. It's recommended to use 'action'.",
        },
        {
          fileName: "definitions/empty_legacy_test.sqlx",
          message:
            "'dataset' is a legacy alias for 'action'; cannot specify both at the same time. It's recommended to use 'action'.",
        },
      ]);
      expect(tests.get("both_values_test").testQuery).equals("\nSELECT 1 AS id");
      expect(tests.get("empty_legacy_test").testQuery).equals("\nSELECT 1 AS id");
    });

    test("treats undefined action or dataset as unset when forwarding configs", () => {
      const { errors, tests } = compileProject({
        "a.sqlx": `config { type: "table" }\nSELECT 1 AS id`,
        "action_with_undef_dataset.sqlx": `
config { type: "test", action: "a", dataset: undefined }
SELECT 1 AS id`,
        "dataset_with_undef_action.sqlx": `
config { type: "test", action: undefined, dataset: "a" }
SELECT 1 AS id`,
      });

      expect(errors).deep.equals([]);
      expect(tests.get("action_with_undef_dataset").testQuery).equals("\nSELECT 1 AS id");
      expect(tests.get("dataset_with_undef_action").testQuery).equals("\nSELECT 1 AS id");
    });

    test("reports compile error when neither action nor dataset is specified", () => {
      const { errors } = compileProject({
        "missing_action_test.sqlx": `
config { type: "test" }
SELECT 1 AS id`,
      });

      expect(errors.map((e) => ({ fileName: e.fileName, message: e.message }))).deep.equals([
        {
          fileName: "definitions/missing_action_test.sqlx",
          message: "Tests must operate upon a specified action.",
        },
      ]);
    });
  });
});
