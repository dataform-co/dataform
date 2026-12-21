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

suite("declaration", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  test(`declarations can be loaded`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "workflow_settings.yaml"), VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(path.join(projectDir, "definitions"));
    fs.writeFileSync(
      path.join(projectDir, "definitions/actions.yaml"),
      `
actions:
- declaration:
    name: action`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.declarations)).deep.equals(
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
        },
      ]),
    );
  });

  test(`declarations can be loaded with tags`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "workflow_settings.yaml"), VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(path.join(projectDir, "definitions"));
    fs.writeFileSync(
      path.join(projectDir, "definitions/actions.yaml"),
      `
actions:
- declaration:
    name: action
    tags: ["tag1"]`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.declarations)).deep.equals(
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
          tags: ["tag1"],
        },
      ]),
    );
  });

  test(`fails when filename is defined for declaration`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "workflow_settings.yaml"), VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(path.join(projectDir, "definitions"));
    fs.writeFileSync(
      path.join(projectDir, "definitions/actions.yaml"),
      `
actions:
- declaration:
    fileName: doesnotexist.sql
    name: name`,
    );

    expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
      `Unexpected property "fileName", or property value type of "string" is incorrect. See https://dataform-co.github.io/dataform/docs/reference/configs#dataform-ActionConfigs for allowed properties.`,
    );
  });

  test(`fails when target name is not defined for declaration`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "workflow_settings.yaml"), VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(path.join(projectDir, "definitions"));
    fs.writeFileSync(
      path.join(projectDir, "definitions/actions.yaml"),
      `
actions:
- declaration:
    dataset: test`,
    );

    expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
      "Declarations must have a populated 'name' field.",
    );
  });

  suite("sqlx and JS API config options", () => {
    const declarationConfig = `{
    type: "declaration",
    name: "name",
    schema: "dataset",
    database: "project",
    description: "description",
    ${exampleActionDescriptor.inputSqlxConfigBlock}
}`;
    [
      {
        filename: "declaration.sqlx",
        fileContents: `
config ${declarationConfig}`,
      },
      {
        filename: "declaration.js",
        fileContents: `declare(${declarationConfig})`,
      },
    ].forEach((testParameters) => {
      test(`for declarations configured in a ${testParameters.filename} file`, () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        fs.writeFileSync(
          path.join(projectDir, "workflow_settings.yaml"),
          VALID_WORKFLOW_SETTINGS_YAML,
        );
        fs.mkdirSync(path.join(projectDir, "definitions"));
        fs.writeFileSync(
          path.join(projectDir, `definitions/${testParameters.filename}`),
          testParameters.fileContents,
        );

        const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

        expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
        expect(asPlainObject(result.compile.compiledGraph.declarations)).deep.equals(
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
              fileName: `definitions/${testParameters.filename}`,
              actionDescriptor: exampleActionDescriptor.outputActionDescriptor,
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
    fs.writeFileSync(path.join(projectDir, "definitions/operation.sqlx"), "SELECT 1");
    fs.writeFileSync(
      path.join(projectDir, "definitions/actions.yaml"),
      `
actions:
- declaration:
    name: name
    dataset: dataset
    project: project
    description: description
`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.declarations)).deep.equals(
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
          actionDescriptor: {
            description: "description",
          },
        },
      ]),
    );
  });

  suite("shared config", () => {
    test("declare() does not mutate the caller's config object", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/shared.js"),
        `
const src = {
  database: "defaultProject",
  schema: "defaultDataset",
  name: "orders",
  columns: { id: "Order id", total: "Order total" }
};
declare(src);

publish("stg_orders", { type: "view", columns: src.columns })
  .query(_ => \`SELECT '\${src.database}.\${src.schema}.\${src.name}' AS declared_from\`);
`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);

      const stgOrders = result.compile.compiledGraph.tables.find(
        (t) => t.target.name === "stg_orders",
      );
      expect(stgOrders.query).equals(
        "SELECT 'defaultProject.defaultDataset.orders' AS declared_from",
      );
      expect(asPlainObject(stgOrders.actionDescriptor.columns)).deep.equals([
        { path: ["id"], description: "Order id" },
        { path: ["total"], description: "Order total" },
      ]);
    });
  });

  test(`SQLx backward compatible with LegacyConfig`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "workflow_settings.yaml"), VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(path.join(projectDir, "definitions"));
    fs.writeFileSync(
      path.join(projectDir, "definitions/legacy.sqlx"),
      `config { 
  type: "declaration",
  name: "legacy",
  dataset: "legacyDataset",
  project: "legacyProject"
}`,
    );
    fs.writeFileSync(
      path.join(projectDir, "definitions/current.sqlx"),
      `config { 
  type: "declaration",
  name: "current",
  schema: "currentSchema",
  database: "currentDatabase"
}`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.declarations)).deep.equals(
      asPlainObject([
        {
          target: {
            database: "currentDatabase",
            schema: "currentSchema",
            name: "current",
          },
          canonicalTarget: {
            database: "currentDatabase",
            schema: "currentSchema",
            name: "current",
          },
          fileName: "definitions/current.sqlx",
        },
        {
          target: {
            database: "legacyProject",
            schema: "legacyDataset",
            name: "legacy",
          },
          canonicalTarget: {
            database: "legacyProject",
            schema: "legacyDataset",
            name: "legacy",
          },
          fileName: "definitions/legacy.sqlx",
        },
      ]),
    );
  });

  suite("Lakehouse (4-part) declarations", () => {
    test("compiles declaration with lakehouse block and resolves downstream via ref()", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/lh_src.sqlx"),
        `
config {
  type: "declaration",
  project: "p",
  lakehouse: { catalog: "c", namespace: "n" },
  name: "src"
}
`,
      );
      fs.writeFileSync(
        path.join(projectDir, "definitions/downstream.sqlx"),
        `
config { type: "table" }
SELECT * FROM \${ref("src")}
`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.declarations[0].target)).deep.equals({
        database: "p",
        schema: "c.n",
        name: "src",
        targetType: "TARGET_TYPE_LAKEHOUSE",
      });
      const table = result.compile.compiledGraph.tables[0];
      expect(table.query.trim()).equals("SELECT * FROM `p.c.n.src`");
      expect(asPlainObject(table.dependencyTargets)).deep.equals([
        {
          database: "p",
          schema: "c.n",
          name: "src",
          targetType: "TARGET_TYPE_LAKEHOUSE",
        },
      ]);
    });

    test("preserves backwards compatibility for declaration with dotted schema", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/dotted_decl.sqlx"),
        `
config {
  type: "declaration",
  database: "p",
  schema: "c.n",
  name: "src"
}
`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.declarations[0].target)).deep.equals({
        database: "p",
        schema: "c.n",
        name: "src",
      });
    });

    test("fails when declaration combines lakehouse and schema", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/bad_decl.sqlx"),
        `
config {
  type: "declaration",
  schema: "some_schema",
  lakehouse: { catalog: "c", namespace: "n" },
  name: "src"
}
`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors.length).greaterThan(0);
      expect(result.compile.compiledGraph.graphErrors.compilationErrors[0].message).contains(
        "Cannot specify both 'lakehouse' and 'dataset'/'schema' on the same action.",
      );
    });
  });

  test("declare preserves frozen ColumnDescriptor arrays without mutating caller config", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "workflow_settings.yaml"), VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(path.join(projectDir, "definitions"));
    fs.writeFileSync(
      path.join(projectDir, "definitions/decls.js"),
      `
const sharedColumns = Object.freeze([
  Object.freeze({ path: Object.freeze(["user_id"]), description: "User key" }),
]);
declare(Object.freeze({ database: "p", schema: "s", name: "d1", columns: sharedColumns }));
declare(Object.freeze({ database: "p", schema: "s", name: "d2", columns: sharedColumns }));
publish("t1", { type: "table", columns: sharedColumns }).query("SELECT 1 AS user_id");
`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.declarations)).deep.equals(
      asPlainObject([
        {
          target: { database: "p", schema: "s", name: "d1" },
          canonicalTarget: { database: "p", schema: "s", name: "d1" },
          fileName: "definitions/decls.js",
          actionDescriptor: {
            columns: [{ path: ["user_id"], description: "User key" }],
          },
        },
        {
          target: { database: "p", schema: "s", name: "d2" },
          canonicalTarget: { database: "p", schema: "s", name: "d2" },
          fileName: "definitions/decls.js",
          actionDescriptor: {
            columns: [{ path: ["user_id"], description: "User key" }],
          },
        },
      ]),
    );
    expect(asPlainObject(result.compile.compiledGraph.tables[0].actionDescriptor)).deep.equals({
      columns: [{ path: ["user_id"], description: "User key" }],
    });
  });

  test("declare rejects non-object primitive columns config", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "workflow_settings.yaml"), VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(path.join(projectDir, "definitions"));
    fs.writeFileSync(
      path.join(projectDir, "definitions/bad_decl.js"),
      `declare({ database: "p", schema: "s", name: "bad", columns: 123 });`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(
      result.compile.compiledGraph.graphErrors.compilationErrors.map((e) => e.message),
    ).to.deep.equal([
      'Unexpected property "columns", or property value type of "number" is incorrect. See https://dataform-co.github.io/dataform/docs/reference/configs#dataform-ActionConfig-DeclarationConfig for allowed properties.',
    ]);
  });
});
