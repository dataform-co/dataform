import { expect } from "chai";

import {
  asPlainObject,
  suite,
  test,
  writeDefinitionFile,
  writeWorkflowSettingsFile,
} from "df/testing";
import { TmpDirFixture } from "df/testing/fixtures";
import { coreExecutionRequestFromPath, runMainInVm } from "df/testing/run_core";

suite("datasetSuffix with dataset names that contain a dot", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  [".name", "a.b"].forEach((defaultDataset) => {
    test(`applies datasetSuffix to defaultDataset "${defaultDataset}" across table, view, incremental, operation, and assertion`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `
defaultProject: my-project
defaultDataset: "${defaultDataset}"
datasetSuffix: dev
defaultLocation: US
`,
      );
      writeDefinitionFile(
        projectDir,
        "tbl.sqlx",
        `config { type: "table" }\nSELECT "\${self()}" AS self_ref, "\${schema()}" AS s`,
      );
      writeDefinitionFile(
        projectDir,
        "vw.sqlx",
        `config { type: "view" }\nSELECT "\${self()}" AS self_ref, "\${schema()}" AS s FROM \${ref("tbl")}`,
      );
      writeDefinitionFile(
        projectDir,
        "inc.sqlx",
        `config { type: "incremental" }\nSELECT "\${self()}" AS self_ref, "\${schema()}" AS s FROM \${ref("vw")}`,
      );
      writeDefinitionFile(
        projectDir,
        "op.sqlx",
        `config { type: "operations", hasOutput: true }\nCREATE TABLE \${self()} AS SELECT "\${schema()}" AS s FROM \${ref("inc")}`,
      );
      writeDefinitionFile(
        projectDir,
        "chk.sqlx",
        `config { type: "assertion" }\nSELECT "\${self()}" AS self_ref, "\${schema()}" AS s FROM \${ref("op")}`,
      );

      const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
      const expectedSchema = `${defaultDataset}_dev`;

      expect(graph.graphErrors.compilationErrors).deep.equals([]);

      const byName = new Map(graph.tables.map((t) => [t.target.name, t]));
      expect(asPlainObject(byName.get("tbl")!.target)).deep.equals({
        database: "my-project",
        schema: expectedSchema,
        name: "tbl",
      });
      expect(byName.get("tbl")!.query.trim()).equals(
        `SELECT "\`my-project.${expectedSchema}.tbl\`" AS self_ref, "${expectedSchema}" AS s`,
      );

      expect(asPlainObject(byName.get("vw")!.target)).deep.equals({
        database: "my-project",
        schema: expectedSchema,
        name: "vw",
      });
      expect(byName.get("vw")!.query.trim()).equals(
        `SELECT "\`my-project.${expectedSchema}.vw\`" AS self_ref, "${expectedSchema}" AS s FROM \`my-project.${expectedSchema}.tbl\``,
      );
      expect(asPlainObject(byName.get("vw")!.dependencyTargets)).deep.equals([
        { database: "my-project", schema: expectedSchema, name: "tbl" },
      ]);

      expect(asPlainObject(byName.get("inc")!.target)).deep.equals({
        database: "my-project",
        schema: expectedSchema,
        name: "inc",
      });
      expect(byName.get("inc")!.query.trim()).equals(
        `SELECT "\`my-project.${expectedSchema}.inc\`" AS self_ref, "${expectedSchema}" AS s FROM \`my-project.${expectedSchema}.vw\``,
      );
      expect(byName.get("inc")!.incrementalQuery.trim()).equals(
        `SELECT "\`my-project.${expectedSchema}.inc\`" AS self_ref, "${expectedSchema}" AS s FROM \`my-project.${expectedSchema}.vw\``,
      );

      expect(asPlainObject(graph.operations[0].target)).deep.equals({
        database: "my-project",
        schema: expectedSchema,
        name: "op",
      });
      expect(graph.operations[0].queries[0].trim()).equals(
        `CREATE TABLE \`my-project.${expectedSchema}.op\` AS SELECT "${expectedSchema}" AS s FROM \`my-project.${expectedSchema}.inc\``,
      );

      expect(asPlainObject(graph.assertions[0].target)).deep.equals({
        database: "my-project",
        schema: expectedSchema,
        name: "chk",
      });
      expect(graph.assertions[0].query.trim()).equals(
        `SELECT "\`my-project.${expectedSchema}.chk\`" AS self_ref, "${expectedSchema}" AS s FROM \`my-project.${expectedSchema}.op\``,
      );
    });
  });

  test("applies datasetSuffix to defaultAssertionDataset containing a dot", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `
defaultProject: my-project
defaultDataset: plain_ds
defaultAssertionDataset: .name
datasetSuffix: dev
defaultLocation: US
`,
    );
    writeDefinitionFile(
      projectDir,
      "chk.sqlx",
      `config { type: "assertion" }\nSELECT "\${self()}" AS self_ref, "\${schema()}" AS s`,
    );

    const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
    expect(graph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(graph.assertions[0].target)).deep.equals({
      database: "my-project",
      schema: ".name_dev",
      name: "chk",
    });
    expect(graph.assertions[0].query.trim()).equals(
      'SELECT "`my-project..name_dev.chk`" AS self_ref, ".name_dev" AS s',
    );
  });

  [
    {
      label: "with datasetSuffix only",
      extraSettings: `datasetSuffix: dev`,
      expectedProject: "my-project",
      namePrefix: "",
    },
    {
      label: "with projectSuffix, datasetSuffix, and namePrefix",
      extraSettings: `projectSuffix: psuf\ndatasetSuffix: dev\nnamePrefix: npref`,
      expectedProject: "my-project_psuf",
      namePrefix: "npref_",
    },
  ].forEach(({ label, extraSettings, expectedProject, namePrefix }) => {
    test(`applies datasetSuffix to plain defaultDataset while keeping Lakehouse table, incremental, operation, and declarations unsuffixed (${label})`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `
defaultProject: my-project
defaultDataset: plain_ds
${extraSettings}
defaultLocation: US
`,
      );
      writeDefinitionFile(
        projectDir,
        "std_tbl.sqlx",
        `
config { type: "table" }
SELECT "\${schema()}" AS s FROM \${ref({ catalog: "cat", namespace: "ns", name: "lh_tbl" })}
`,
      );
      writeDefinitionFile(
        projectDir,
        "lh_tbl.sqlx",
        `
config { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } }
SELECT "\${self()}" AS self_ref, "\${schema()}" AS s
`,
      );
      writeDefinitionFile(
        projectDir,
        "lh_inc.sqlx",
        `
config { type: "incremental", lakehouse: { catalog: "cat", namespace: "ns" } }
SELECT "\${self()}" AS self_ref, "\${schema()}" AS s FROM \${ref("std_tbl")}
`,
      );
      writeDefinitionFile(
        projectDir,
        "lh_op.sqlx",
        `
config { type: "operations", hasOutput: true, lakehouse: { catalog: "cat", namespace: "ns" } }
CREATE TABLE \${self()} AS SELECT "\${schema()}" AS s
`,
      );
      writeDefinitionFile(
        projectDir,
        "decl_std.sqlx",
        `config { type: "declaration", schema: "ext_ds", name: "ext_std" }`,
      );
      writeDefinitionFile(
        projectDir,
        "decl_lh.sqlx",
        `config { type: "declaration", lakehouse: { catalog: "cat", namespace: "ns" }, name: "ext_lh" }`,
      );

      const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
      expect(graph.graphErrors.compilationErrors).deep.equals([]);

      const stdTbl = graph.tables.find((t) => t.target.name === `${namePrefix}std_tbl`)!;
      const lhTbl = graph.tables.find((t) => t.target.name === `${namePrefix}lh_tbl`)!;
      const lhInc = graph.tables.find((t) => t.target.name === `${namePrefix}lh_inc`)!;
      const lhOp = graph.operations[0];

      expect(asPlainObject(stdTbl.target)).deep.equals({
        database: expectedProject,
        schema: "plain_ds_dev",
        name: `${namePrefix}std_tbl`,
      });
      expect(stdTbl.query.trim()).equals(
        `SELECT "plain_ds_dev" AS s FROM \`${expectedProject}.cat.ns.${namePrefix}lh_tbl\``,
      );
      expect(asPlainObject(stdTbl.dependencyTargets)).deep.equals([
        {
          database: expectedProject,
          schema: "cat.ns",
          name: `${namePrefix}lh_tbl`,
          targetType: "TARGET_TYPE_LAKEHOUSE",
        },
      ]);

      expect(asPlainObject(lhTbl.target)).deep.equals({
        database: expectedProject,
        schema: "cat.ns",
        name: `${namePrefix}lh_tbl`,
        targetType: "TARGET_TYPE_LAKEHOUSE",
      });
      expect(lhTbl.query.trim()).equals(
        `SELECT "\`${expectedProject}.cat.ns.${namePrefix}lh_tbl\`" AS self_ref, "cat.ns" AS s`,
      );

      expect(asPlainObject(lhInc.target)).deep.equals({
        database: expectedProject,
        schema: "cat.ns",
        name: `${namePrefix}lh_inc`,
        targetType: "TARGET_TYPE_LAKEHOUSE",
      });
      expect(lhInc.query.trim()).equals(
        `SELECT "\`${expectedProject}.cat.ns.${namePrefix}lh_inc\`" AS self_ref, "cat.ns" AS s FROM \`${expectedProject}.plain_ds_dev.${namePrefix}std_tbl\``,
      );
      expect(lhInc.incrementalQuery.trim()).equals(
        `SELECT "\`${expectedProject}.cat.ns.${namePrefix}lh_inc\`" AS self_ref, "cat.ns" AS s FROM \`${expectedProject}.plain_ds_dev.${namePrefix}std_tbl\``,
      );
      expect(asPlainObject(lhInc.dependencyTargets)).deep.equals([
        { database: expectedProject, schema: "plain_ds_dev", name: `${namePrefix}std_tbl` },
      ]);

      expect(asPlainObject(lhOp.target)).deep.equals({
        database: expectedProject,
        schema: "cat.ns",
        name: `${namePrefix}lh_op`,
        targetType: "TARGET_TYPE_LAKEHOUSE",
      });
      expect(lhOp.queries[0].trim()).equals(
        `CREATE TABLE \`${expectedProject}.cat.ns.${namePrefix}lh_op\` AS SELECT "cat.ns" AS s`,
      );

      // Declarations never take datasetSuffix, projectSuffix, or namePrefix.
      expect(
        graph.declarations
          .map((d) => asPlainObject(d.target))
          .sort((a, b) => a.name.localeCompare(b.name)),
      ).deep.equals([
        {
          database: "my-project",
          schema: "cat.ns",
          name: "ext_lh",
          targetType: "TARGET_TYPE_LAKEHOUSE",
        },
        { database: "my-project", schema: "ext_ds", name: "ext_std" },
      ]);
    });

    test(`applies datasetSuffix to dotted defaultDataset and keeps dotted declaration unsuffixed without Lakehouse (${label})`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `
defaultProject: my-project
defaultDataset: .name
${extraSettings}
defaultLocation: US
`,
      );
      writeDefinitionFile(projectDir, "dotted_tbl.sqlx", `config { type: "table" }\nSELECT 1 AS x`);
      writeDefinitionFile(
        projectDir,
        "dotted_inc.sqlx",
        `config { type: "incremental" }\nSELECT 1 AS x`,
      );
      writeDefinitionFile(
        projectDir,
        "decl_dotted.sqlx",
        `config { type: "declaration", schema: "ext.ds", name: "ext_std" }`,
      );
      writeDefinitionFile(
        projectDir,
        "ut.js",
        `
test("ut_dotted")
  .dataset("dotted_tbl")
  .expect("SELECT 1 AS x");

test("ut_dotted_inc")
  .dataset("dotted_inc")
  .expect("SELECT 1 AS x");
`,
      );

      const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
      expect(graph.graphErrors.compilationErrors).deep.equals([]);

      const dottedTable = graph.tables.find((t) => t.target.name === `${namePrefix}dotted_tbl`)!;
      expect(asPlainObject(dottedTable.target)).deep.equals({
        database: expectedProject,
        schema: ".name_dev",
        name: `${namePrefix}dotted_tbl`,
      });
      expect(asPlainObject(graph.declarations[0].target)).deep.equals({
        database: "my-project",
        schema: "ext.ds",
        name: "ext_std",
      });

      const testByName = new Map(graph.tests.map((t) => [t.name, t]));
      expect(asPlainObject(testByName.get("ut_dotted")?.target)).deep.equals({
        database: expectedProject,
        schema: ".name_dev",
        name: `${namePrefix}ut_dotted`,
      });
      expect(asPlainObject(testByName.get("ut_dotted")?.canonicalTarget)).deep.equals({
        database: "my-project",
        schema: ".name",
        name: "ut_dotted",
      });
      expect(asPlainObject(testByName.get("ut_dotted_inc")?.target)).deep.equals({
        database: expectedProject,
        schema: ".name_dev",
        name: `${namePrefix}ut_dotted_inc`,
      });
    });
  });

  [
    {
      label: "with datasetSuffix only",
      extraSettings: "datasetSuffix: dev",
      expectedProject: "my-project",
      namePrefix: "",
    },
    {
      label: "with projectSuffix, datasetSuffix, and namePrefix",
      extraSettings: `projectSuffix: psuf\ndatasetSuffix: dev\nnamePrefix: npref`,
      expectedProject: "my-project_psuf",
      namePrefix: "npref_",
    },
  ].forEach(({ label, extraSettings, expectedProject, namePrefix }) => {
    test(`unit tests of tables and incremental tables keep Lakehouse dataset unsuffixed while applying datasetSuffix to plain defaultDataset (${label})`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `
defaultProject: my-project
defaultDataset: plain_ds
${extraSettings}
defaultLocation: US
`,
      );
      writeDefinitionFile(
        projectDir,
        "lh.sqlx",
        `config { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1 AS x`,
      );
      writeDefinitionFile(projectDir, "plain.sqlx", `config { type: "table" }\nSELECT 1 AS x`);
      writeDefinitionFile(
        projectDir,
        "lh_inc.sqlx",
        `config { type: "incremental", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1 AS x`,
      );
      writeDefinitionFile(
        projectDir,
        "plain_inc.sqlx",
        `config { type: "incremental" }\nSELECT 1 AS x`,
      );
      writeDefinitionFile(
        projectDir,
        "ut.js",
        `
test("ut_lh")
  .dataset({ catalog: "cat", namespace: "ns", name: "lh" })
  .expect("SELECT 1 AS x");

test("ut_plain")
  .dataset("plain")
  .expect("SELECT 1 AS x");

test("ut_lh_inc")
  .dataset({ catalog: "cat", namespace: "ns", name: "lh_inc" })
  .expect("SELECT 1 AS x");

test("ut_plain_inc")
  .dataset("plain_inc")
  .expect("SELECT 1 AS x");
`,
      );
      writeDefinitionFile(
        projectDir,
        "ut_lh_sqlx.sqlx",
        `
config {
  type: "test",
  dataset: { catalog: "cat", namespace: "ns", name: "lh" }
}
SELECT 1 AS x
`,
      );

      const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
      expect(graph.graphErrors.compilationErrors).deep.equals([]);

      const lhTable = graph.tables.find((t) => t.target.name === `${namePrefix}lh`)!;
      const plainTable = graph.tables.find((t) => t.target.name === `${namePrefix}plain`)!;
      expect(asPlainObject(lhTable.target)).deep.equals({
        database: expectedProject,
        schema: "cat.ns",
        name: `${namePrefix}lh`,
        targetType: "TARGET_TYPE_LAKEHOUSE",
      });
      expect(asPlainObject(plainTable.target)).deep.equals({
        database: expectedProject,
        schema: "plain_ds_dev",
        name: `${namePrefix}plain`,
      });

      const testByName = new Map(graph.tests.map((t) => [t.name, t]));
      expect(asPlainObject(testByName.get("ut_lh")?.target)).deep.equals({
        database: expectedProject,
        schema: "cat.ns",
        name: `${namePrefix}ut_lh`,
        targetType: "TARGET_TYPE_LAKEHOUSE",
      });
      expect(asPlainObject(testByName.get("ut_lh")?.canonicalTarget)).deep.equals({
        database: "my-project",
        schema: "cat.ns",
        name: "ut_lh",
        targetType: "TARGET_TYPE_LAKEHOUSE",
      });
      expect(asPlainObject(testByName.get("ut_lh_sqlx")?.target)).deep.equals({
        database: expectedProject,
        schema: "cat.ns",
        name: `${namePrefix}ut_lh_sqlx`,
        targetType: "TARGET_TYPE_LAKEHOUSE",
      });
      expect(asPlainObject(testByName.get("ut_plain")?.target)).deep.equals({
        database: expectedProject,
        schema: "plain_ds_dev",
        name: `${namePrefix}ut_plain`,
      });
      expect(asPlainObject(testByName.get("ut_plain")?.canonicalTarget)).deep.equals({
        database: "my-project",
        schema: "plain_ds",
        name: "ut_plain",
      });
      expect(asPlainObject(testByName.get("ut_lh_inc")?.target)).deep.equals({
        database: expectedProject,
        schema: "cat.ns",
        name: `${namePrefix}ut_lh_inc`,
        targetType: "TARGET_TYPE_LAKEHOUSE",
      });
      expect(asPlainObject(testByName.get("ut_plain_inc")?.target)).deep.equals({
        database: expectedProject,
        schema: "plain_ds_dev",
        name: `${namePrefix}ut_plain_inc`,
      });
    });
  });

  [
    { defaultDataset: ".name", assertionPrefix: "_name" },
    { defaultDataset: "a.b", assertionPrefix: "a_b" },
  ].forEach(({ defaultDataset, assertionPrefix }) => {
    test(`applies datasetSuffix to inline assertions under dotted defaultDataset "${defaultDataset}"`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `
defaultProject: my-project
defaultDataset: "${defaultDataset}"
datasetSuffix: dev
defaultLocation: US
`,
      );
      writeDefinitionFile(
        projectDir,
        "t.sqlx",
        `config { type: "table", assertions: { nonNull: ["x"], uniqueKey: ["x"] } }\nSELECT 1 AS x`,
      );
      writeDefinitionFile(
        projectDir,
        "v.sqlx",
        `config { type: "view", assertions: { nonNull: ["x"] } }\nSELECT 1 AS x`,
      );
      writeDefinitionFile(
        projectDir,
        "inc.sqlx",
        `config { type: "incremental", assertions: { uniqueKey: ["x"] } }\nSELECT 1 AS x`,
      );

      const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
      const expectedSchema = `${defaultDataset}_dev`;

      expect(graph.graphErrors.compilationErrors).deep.equals([]);

      const tableByName = new Map(graph.tables.map((tbl) => [tbl.target.name, tbl]));
      for (const actionName of ["t", "v", "inc"]) {
        expect(asPlainObject(tableByName.get(actionName)?.target)).deep.equals({
          database: "my-project",
          schema: expectedSchema,
          name: actionName,
        });
      }

      const assertionByName = new Map(graph.assertions.map((a) => [a.target.name, a]));
      expect(Array.from(assertionByName.keys()).sort()).deep.equals([
        `${assertionPrefix}_inc_assertions_uniqueKey_0`,
        `${assertionPrefix}_t_assertions_rowConditions`,
        `${assertionPrefix}_t_assertions_uniqueKey_0`,
        `${assertionPrefix}_v_assertions_rowConditions`,
      ]);

      for (const { assertionName, parentName } of [
        { assertionName: `${assertionPrefix}_t_assertions_uniqueKey_0`, parentName: "t" },
        { assertionName: `${assertionPrefix}_t_assertions_rowConditions`, parentName: "t" },
        { assertionName: `${assertionPrefix}_v_assertions_rowConditions`, parentName: "v" },
        { assertionName: `${assertionPrefix}_inc_assertions_uniqueKey_0`, parentName: "inc" },
      ]) {
        const assertion = assertionByName.get(assertionName)!;
        expect(asPlainObject(assertion.target)).deep.equals({
          database: "my-project",
          schema: expectedSchema,
          name: assertionName,
        });
        expect(asPlainObject(assertion.parentAction)).deep.equals({
          database: "my-project",
          schema: expectedSchema,
          name: parentName,
        });
        expect(assertion.query).to.include(`\`my-project.${expectedSchema}.${parentName}\``);
      }
    });
  });
});
