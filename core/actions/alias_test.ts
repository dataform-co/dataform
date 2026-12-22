import { expect } from "chai";
import * as fs from "fs-extra";
import * as path from "path";

import { dataform } from "df/protos/ts";
import { asPlainObject, suite, test, writeDefinitionFile } from "df/testing";
import { TmpDirFixture } from "df/testing/fixtures";
import {
  coreExecutionRequestFromPath,
  runMainInVm,
  VALID_WORKFLOW_SETTINGS_YAML,
} from "df/testing/run_core";

const EMPTY_NOTEBOOK_CONTENTS = '{ "cells": [] }';

suite("action aliases", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  function createProject(workflowSettings = VALID_WORKFLOW_SETTINGS_YAML): string {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "workflow_settings.yaml"), workflowSettings);
    fs.mkdirSync(path.join(projectDir, "definitions"), { recursive: true });
    return projectDir;
  }

  function compileProject(
    projectDir: string,
    projectConfigOverride?: dataform.IProjectConfig,
  ): dataform.ICompiledGraph {
    return runMainInVm(
      coreExecutionRequestFromPath(
        projectDir,
        projectConfigOverride ? dataform.ProjectConfig.create(projectConfigOverride) : undefined,
      ),
    ).compile.compiledGraph;
  }

  function errorMessages(graph: dataform.ICompiledGraph): string[] {
    return (graph.graphErrors?.compilationErrors || []).map((e) => e.message);
  }

  test("persists alias on all 8 supported action types and omits it when unset", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "long_table.sqlx",
      `config { type: "table", alias: "tbl" } SELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "long_view.sqlx",
      `config { type: "view", alias: "vw" } SELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "long_inc.sqlx",
      `config { type: "incremental", alias: "inc" } SELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "long_assert.sqlx",
      `config { type: "assertion", alias: "asrt" } SELECT 1 AS id WHERE FALSE`,
    );
    writeDefinitionFile(
      projectDir,
      "long_op.sqlx",
      `config { type: "operations", hasOutput: true, alias: "op" } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "long_decl.sqlx",
      `config { type: "declaration", dataset: "ext", name: "raw_events_2025", alias: "decl" }`,
    );
    writeDefinitionFile(
      projectDir,
      "long_dp.dp.sqlx",
      `config { type: "dataPreparation", alias: "dp_sqlx" } SELECT 1 AS id`,
    );
    writeDefinitionFile(projectDir, "nb.ipynb", EMPTY_NOTEBOOK_CONTENTS);
    writeDefinitionFile(projectDir, "dp_yaml.dp.yaml", "");
    writeDefinitionFile(projectDir, "plain.sql", "SELECT 1");
    writeDefinitionFile(
      projectDir,
      "actions.yaml",
      `
actions:
- notebook:
    filename: nb.ipynb
    name: long_nb
    alias: nb
- dataPreparation:
    filename: dp_yaml.dp.yaml
    name: long_dp_yaml
    alias: dp_yaml
- table:
    filename: plain.sql
    name: no_alias_table
`,
    );

    const graph = asPlainObject(compileProject(projectDir));
    expect(errorMessages(graph)).deep.equals([]);

    const tableByName = new Map(graph.tables.map((t: any) => [t.target.name, t]));
    expect((tableByName.get("long_table") as any).alias).equals("tbl");
    expect((tableByName.get("long_view") as any).alias).equals("vw");
    expect((tableByName.get("long_inc") as any).alias).equals("inc");
    expect(tableByName.get("no_alias_table")).to.not.have.property("alias");

    expect(graph.assertions[0].alias).equals("asrt");
    expect(graph.operations[0].alias).equals("op");
    expect(graph.declarations[0].alias).equals("decl");
    expect(graph.notebooks[0].alias).equals("nb");
    expect(graph.dataPreparations.map((d: any) => d.alias).sort()).deep.equals([
      "dp_sqlx",
      "dp_yaml",
    ]);
  });

  test("resolves aliases via ref, resolve, dependencies, dependencyTargets, and JS API alongside real name", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "sources.js",
      `
declare({
  database: "ext_proj",
  schema: "ext_ds",
  name: "very_long_external_users_table",
  alias: "users",
});
publish("very_long_orders_table", {
  type: "table",
  schema: "core",
  alias: "orders",
}).query("SELECT 1 AS id");
`,
    );
    writeDefinitionFile(
      projectDir,
      "consumer.sqlx",
      `
config {
  type: "table",
  dependencies: ["orders"],
}
SELECT u.id
FROM \${ref("users")} AS u
JOIN \${ref({ name: "very_long_external_users_table" })} AS u2 ON u.id = u2.id
JOIN \${ref({ name: "users" })} AS u3 ON u.id = u3.id
JOIN \${resolve("orders")} AS o ON u.id = o.id
`,
    );
    writeDefinitionFile(
      projectDir,
      "resolve_only.sqlx",
      `config { type: "view" } SELECT * FROM \${resolve("users")}`,
    );
    writeDefinitionFile(projectDir, "yaml_dep.sql", "SELECT 1");
    writeDefinitionFile(
      projectDir,
      "actions.yaml",
      `
actions:
- view:
    filename: yaml_dep.sql
    dependencyTargets:
      - name: users
`,
    );

    const graph = compileProject(projectDir);
    expect(errorMessages(graph)).deep.equals([]);

    const consumer = graph.tables.find((t) => t.target.name === "consumer");
    expect(consumer.query).to.include("`ext_proj.ext_ds.very_long_external_users_table`");
    expect(consumer.query).to.include("`defaultProject.core.very_long_orders_table`");
    expect(asPlainObject(consumer.dependencyTargets)).deep.equals([
      { database: "defaultProject", schema: "core", name: "very_long_orders_table" },
      { database: "ext_proj", schema: "ext_ds", name: "very_long_external_users_table" },
    ]);

    const resolveOnly = graph.tables.find((t) => t.target.name === "resolve_only");
    expect(resolveOnly.query.trim()).equals(
      "SELECT * FROM `ext_proj.ext_ds.very_long_external_users_table`",
    );
    expect(resolveOnly.dependencyTargets).deep.equals([]);

    const yamlDep = graph.tables.find((t) => t.target.name === "yaml_dep");
    expect(asPlainObject(yamlDep.dependencyTargets)).deep.equals([
      { database: "ext_proj", schema: "ext_ds", name: "very_long_external_users_table" },
    ]);
  });

  test("resolves aliases across JS, actions.yaml, chained setters, and deprecated .type()", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "defs.js",
      `
publish("very_long_chained", { type: "view", alias: "chained" })
  .database("alt_proj")
  .schema("alt_ds")
  .query("SELECT 1");
publish("very_long_converted", { type: "view", alias: "converted" })
  .type("table");
`,
    );
    writeDefinitionFile(projectDir, "consumer.sql", "SELECT 1");
    writeDefinitionFile(
      projectDir,
      "actions.yaml",
      `
actions:
- declaration:
    project: p
    dataset: d
    name: yaml_decl_long
    alias: ydecl
- table:
    filename: consumer.sql
    alias: ytbl
    dependencyTargets:
      - name: chained
      - name: converted
      - name: ydecl
`,
    );

    const graph = compileProject(projectDir);
    expect(errorMessages(graph)).deep.equals([]);
    const consumer = graph.tables.find((t) => t.target.name === "consumer");
    expect(consumer.alias).equals("ytbl");
    expect(asPlainObject(consumer.dependencyTargets)).deep.equals([
      { database: "alt_proj", schema: "alt_ds", name: "very_long_chained" },
      { database: "defaultProject", schema: "defaultDataset", name: "very_long_converted" },
      { database: "p", schema: "d", name: "yaml_decl_long" },
    ]);
  });

  test("supports aliases on operations without hasOutput for dependencies only", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "cleanup_very_long_name.sqlx",
      `config { type: "operations", alias: "cleanup" } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "dep_ok.sqlx",
      `config { type: "table", dependencies: ["cleanup"] } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "ref_bad.sqlx",
      `config { type: "table" } SELECT * FROM \${ref("cleanup")}`,
    );

    const graph = compileProject(projectDir);
    expect(errorMessages(graph)).deep.equals([
      "Actions cannot resolve operations which do not produce output.",
    ]);
    const depOk = graph.tables.find((t) => t.target.name === "dep_ok");
    expect(asPlainObject(depOk.dependencyTargets)).deep.equals([
      { database: "defaultProject", schema: "defaultDataset", name: "cleanup_very_long_name" },
    ]);
  });

  test("supports aliases on property graph source.ref and rejects qualified source.ref", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "customers.sqlx",
      `config { type: "table", name: "very_long_customers_tbl", alias: "cust" } SELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "graph.yaml",
      `
version: 0.2.0.dev0/google
semantic_model:
- name: SalesGraph
  entities:
  - name: Customer
    source:
      ref: cust
    primary_key:
    - id
`,
    );

    const graph = compileProject(projectDir);
    expect(errorMessages(graph)).deep.equals([]);
    expect(asPlainObject(graph.propertyGraphs[0].dependencyTargets)).deep.equals([
      { database: "defaultProject", schema: "defaultDataset", name: "very_long_customers_tbl" },
    ]);
    expect(asPlainObject(graph.propertyGraphs[0].nodes[0].dataSource)).deep.equals({
      database: "defaultProject",
      schema: "defaultDataset",
      name: "very_long_customers_tbl",
    });

    const badProjectDir = createProject();
    writeDefinitionFile(
      badProjectDir,
      "customers.sqlx",
      `config { type: "table", name: "very_long_customers_tbl", alias: "cust" } SELECT 1 AS id`,
    );
    writeDefinitionFile(
      badProjectDir,
      "graph.yaml",
      `
version: 0.2.0.dev0/google
semantic_model:
- name: SalesGraph
  entities:
  - name: Customer
    source:
      ref:
        schema: defaultDataset
        name: cust
    primary_key:
    - id
`,
    );
    const badGraph = compileProject(badProjectDir);
    expect(errorMessages(badGraph)).deep.equals([
      `Action alias "cust" cannot be qualified with a project, dataset, or catalog/namespace. Reference it using "cust" directly.`,
    ]);
  });

  test("rejects qualified alias references across ref, resolve, dependencies, and dependencyTargets", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "src.sqlx",
      `config { type: "table", schema: "ds", name: "very_long_src", alias: "src_alias" } SELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "lake.sqlx",
      `config { type: "table", lakehouse: { catalog: "cat", namespace: "ns" }, name: "very_long_lake", alias: "lake_alias" } SELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "bad_refs.sqlx",
      `
config {
  type: "table",
  dependencies: ["ds.src_alias"],
}
SELECT
  (SELECT count(*) FROM \${resolve("ds", "src_alias")}) AS a,
  (SELECT count(*) FROM \${resolve("defaultProject", "ds", "src_alias")}) AS b,
  (SELECT count(*) FROM \${resolve({ database: "defaultProject", name: "src_alias" })}) AS c,
  (SELECT count(*) FROM \${resolve("defaultProject", "cat", "ns", "lake_alias")}) AS d,
  (SELECT count(*) FROM \${resolve({ catalog: "cat", namespace: "ns", name: "lake_alias" })}) AS e
`,
    );
    writeDefinitionFile(projectDir, "bad_yaml.sql", "SELECT 1");
    writeDefinitionFile(
      projectDir,
      "actions.yaml",
      `
actions:
- view:
    filename: bad_yaml.sql
    dependencyTargets:
      - dataset: ds
        name: src_alias
`,
    );

    const graph = compileProject(projectDir);
    const messages = errorMessages(graph);
    expect(messages).deep.equals([
      `Action alias "src_alias" cannot be qualified with a project, dataset, or catalog/namespace. Reference it using "src_alias" directly.`,
      `Action alias "src_alias" cannot be qualified with a project, dataset, or catalog/namespace. Reference it using "src_alias" directly.`,
      `Action alias "src_alias" cannot be qualified with a project, dataset, or catalog/namespace. Reference it using "src_alias" directly.`,
      `Action alias "lake_alias" cannot be qualified with a project, dataset, or catalog/namespace. Reference it using "lake_alias" directly.`,
      `Action alias "lake_alias" cannot be qualified with a project, dataset, or catalog/namespace. Reference it using "lake_alias" directly.`,
      `Action alias "src_alias" cannot be qualified with a project, dataset, or catalog/namespace. Reference it using "src_alias" directly.`,
      `Action alias "src_alias" cannot be qualified with a project, dataset, or catalog/namespace. Reference it using "src_alias" directly.`,
    ]);
  });

  test("preserves Lakehouse targetType and skips datasetSuffix when resolved via alias", () => {
    const projectDir = createProject(`
defaultProject: proj
defaultDataset: ds
defaultLocation: US
datasetSuffix: sfx
namePrefix: pfx
`);
    writeDefinitionFile(
      projectDir,
      "lake.sqlx",
      `config { type: "table", lakehouse: { catalog: "cat", namespace: "ns" }, name: "very_long_lake", alias: "lake" } SELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "consumer.sqlx",
      `config { type: "table" } SELECT * FROM \${ref("lake")}`,
    );

    const graph = compileProject(projectDir);
    expect(errorMessages(graph)).deep.equals([]);
    const consumer = graph.tables.find((t) => t.target.name === "pfx_consumer");
    expect(consumer.query.trim()).equals("SELECT * FROM `proj.cat.ns.pfx_very_long_lake`");
    expect(asPlainObject(consumer.dependencyTargets)).deep.equals([
      {
        database: "proj",
        schema: "cat.ns",
        name: "pfx_very_long_lake",
        targetType: "TARGET_TYPE_LAKEHOUSE",
      },
    ]);
  });

  test("applies namePrefix/datasetSuffix/projectSuffix to real targets while leaving alias unprefixed", () => {
    const projectDir = createProject(`
defaultProject: proj
defaultDataset: ds
defaultLocation: US
projectSuffix: ps
datasetSuffix: dsfx
namePrefix: tp
defaultIcebergConfig:
  bucketName: my-bucket
`);
    writeDefinitionFile(
      projectDir,
      "tbl.sqlx",
      `
config {
  type: "table",
  name: "very_long_tbl",
  alias: "short_tbl",
  iceberg: { fileFormat: "PARQUET" },
  assertions: { nonNull: ["id"] },
}
SELECT 1 AS id
`,
    );
    writeDefinitionFile(
      projectDir,
      "decl.sqlx",
      `config { type: "declaration", name: "very_long_decl", alias: "short_decl" }`,
    );
    writeDefinitionFile(
      projectDir,
      "consumer.sqlx",
      `
config { type: "view", alias: "short_view" }
SELECT * FROM \${ref("short_tbl")} JOIN \${ref("short_decl")} USING (id)
`,
    );
    writeDefinitionFile(
      projectDir,
      "self_check.sqlx",
      `
config { type: "table", name: "very_long_self", alias: "short_self" }
SELECT '\${name()}' AS n, '\${self()}' AS s
`,
    );

    const graph = compileProject(projectDir);
    expect(errorMessages(graph)).deep.equals([]);

    const tbl = graph.tables.find((t) => t.alias === "short_tbl");
    expect(tbl.target.name).equals("tp_very_long_tbl");
    expect(tbl.bigquery.storageUri).equals("gs://my-bucket/_dataform/ds/very_long_tbl");
    expect(graph.assertions[0].target.name).equals("tp_ds_very_long_tbl_assertions_rowConditions");

    const consumer = graph.tables.find((t) => t.alias === "short_view");
    expect(consumer.query).to.include("`proj_ps.ds_dsfx.tp_very_long_tbl`");
    expect(consumer.query).to.include("`proj.ds.very_long_decl`");

    const selfCheck = graph.tables.find((t) => t.alias === "short_self");
    expect(selfCheck.query).to.include("'tp_very_long_self'");
    expect(selfCheck.query).to.include("'`proj_ps.ds_dsfx.tp_very_long_self`'");
  });

  test("validates invalid alias values and ignores alias: undefined", () => {
    const projectDir = createProject();
    writeDefinitionFile(projectDir, "empty.sqlx", `config { type: "table", alias: "" } SELECT 1`);
    writeDefinitionFile(
      projectDir,
      "spaces.sqlx",
      `config { type: "table", alias: "   " } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "dotted.sqlx",
      `config { type: "table", alias: "a.b" } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "self_explicit.sqlx",
      `config { type: "table", name: "same", alias: "same" } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "self_filename.sqlx",
      `config { type: "table", alias: "self_filename" } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "self_padded.sqlx",
      `config { type: "table", name: "padded_same", alias: "  padded_same  " } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "padded_ok.sqlx",
      `config { type: "table", alias: "  padded  " } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "padded_consumer.sqlx",
      `config { type: "table" } SELECT * FROM \${ref("padded")}`,
    );
    writeDefinitionFile(
      projectDir,
      "null_alias.sqlx",
      `config { type: "table", alias: null } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "num_dp.dp.sqlx",
      `config { type: "dataPreparation", alias: 123 } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "undef_alias.js",
      `publish("undef_ok", { type: "table", alias: undefined }).query("SELECT 1");`,
    );
    writeDefinitionFile(
      projectDir,
      "test_alias.sqlx",
      `config { type: "test", dataset: "undef_ok", alias: "nope" } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "actions.yaml",
      `
actions:
- declaration:
    name: yaml_empty_decl
    alias: ""
`,
    );

    const graph = compileProject(projectDir);
    const errors = graph.graphErrors.compilationErrors;
    expect(errors.map((e) => [e.fileName, e.message])).deep.equals([
      ["definitions/actions.yaml", "Action alias cannot be empty."],
      ["definitions/dotted.sqlx", "Action alias cannot include '.'"],
      ["definitions/empty.sqlx", "Action alias cannot be empty."],
      [
        "definitions/null_alias.sqlx",
        'Unexpected empty value for "alias". See https://dataform-co.github.io/dataform/docs/reference/configs#dataform-ActionConfig-TableConfig for allowed properties.',
      ],
      ["definitions/num_dp.dp.sqlx", "Action alias must be a string."],
      ["definitions/self_explicit.sqlx", "Action alias cannot be the same as its name."],
      ["definitions/self_filename.sqlx", "Action alias cannot be the same as its name."],
      ["definitions/self_padded.sqlx", "Action alias cannot be the same as its name."],
      ["definitions/spaces.sqlx", "Action alias cannot be empty."],
      [
        "definitions/test_alias.sqlx",
        'Unexpected property "alias" in test config. Supported properties are: ["type","dataset","name","filename","tags","jobLabels","ignoreRowOrder"]',
      ],
    ]);
    const undefOk = graph.tables.find((t) => t.target.name === "undef_ok");
    expect(asPlainObject(undefOk)).to.not.have.property("alias");
    const paddedOk = graph.tables.find((t) => t.target.name === "padded_ok");
    expect(paddedOk.alias).equals("padded");
    const paddedConsumer = graph.tables.find((t) => t.target.name === "padded_consumer");
    expect(paddedConsumer.query.trim()).equals(
      "SELECT * FROM `defaultProject.defaultDataset.padded_ok`",
    );
  });

  test("rejects duplicate aliases and alias-vs-name collisions globally across all action types", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "a.sqlx",
      `config { type: "table", schema: "ds1", alias: "shared_alias" } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "b.sqlx",
      `config { type: "view", schema: "ds2", alias: "shared_alias" } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "c.sqlx",
      `config { type: "table", schema: "ds3", alias: "MyGraph" } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "d.sqlx",
      `config { type: "declaration", project: "p2", dataset: "ds4", name: "existing_decl" }`,
    );
    writeDefinitionFile(
      projectDir,
      "e.sqlx",
      `config { type: "table", schema: "ds5", alias: "existing_decl" } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "f.sqlx",
      `config { type: "table", schema: "ds6", alias: "existing_test" } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "existing_test.sqlx",
      `config { type: "test", dataset: { schema: "s1", name: "plain_shared" } } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "same_name_1.sqlx",
      `config { type: "table", schema: "s1", name: "plain_shared" } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "same_name_2.sqlx",
      `config { type: "table", schema: "s2", name: "plain_shared" } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "graph.yaml",
      `
version: 0.2.0.dev0/google
semantic_model:
- name: MyGraph
  entities:
  - name: E
    source: bigquery:defaultProject.s1.plain_shared
    primary_key:
    - id
`,
    );

    const graph = compileProject(projectDir);
    const messages = errorMessages(graph);
    expect(messages).to.have.members([
      `Duplicate action alias detected. Aliases must be globally unique across all actions:\n"shared_alias" (used by "defaultProject.ds1.a", "defaultProject.ds2.b")`,
      `Duplicate action alias detected. Aliases must be globally unique across all actions:\n"shared_alias" (used by "defaultProject.ds1.a", "defaultProject.ds2.b")`,
      `Action alias "MyGraph" conflicts with existing action name on "defaultProject.defaultDataset.MyGraph".`,
      `Action name "MyGraph" conflicts with alias "MyGraph" on "defaultProject.ds3.c".`,
      `Action alias "existing_decl" conflicts with existing action name on "p2.ds4.existing_decl".`,
      `Action name "existing_decl" conflicts with alias "existing_decl" on "defaultProject.ds5.e".`,
      `Action alias "existing_test" conflicts with existing action name on "defaultProject.s1.existing_test".`,
      `Action name "existing_test" conflicts with alias "existing_test" on "defaultProject.ds6.f".`,
    ]);
    // Unrelated same-named tables in different schemas remain untouched.
    expect(graph.tables.map((t) => `${t.target.schema}.${t.target.name}`).sort()).deep.equals([
      "s1.plain_shared",
      "s2.plain_shared",
    ]);
    expect(graph.tests).deep.equals([]);
  });

  test("checks collisions against pre-finalization names under namePrefix and datasetSuffix", () => {
    const projectDir = createProject(`
defaultProject: proj
defaultDataset: ds
defaultLocation: US
namePrefix: dev
datasetSuffix: sfx
`);
    writeDefinitionFile(projectDir, "a.sqlx", `config { type: "table", alias: "b" } SELECT 1`);
    writeDefinitionFile(projectDir, "b.sqlx", `config { type: "table" } SELECT 1`);
    writeDefinitionFile(projectDir, "c.sqlx", `config { type: "table", alias: "ext" } SELECT 1`);
    writeDefinitionFile(projectDir, "ext.sqlx", `config { type: "declaration" }`);
    writeDefinitionFile(projectDir, "d.sqlx", `config { type: "table", alias: "dev_ok" } SELECT 1`);
    writeDefinitionFile(projectDir, "ok.sqlx", `config { type: "table" } SELECT 1`);

    const graph = compileProject(projectDir);
    const messages = errorMessages(graph);
    expect(messages).to.have.members([
      `Action alias "b" conflicts with existing action name on "proj.ds.b".`,
      `Action name "b" conflicts with alias "b" on "proj.ds.a".`,
      `Action alias "ext" conflicts with existing action name on "proj.ds.ext".`,
      `Action name "ext" conflicts with alias "ext" on "proj.ds.c".`,
    ]);
    // alias "dev_ok" does not collide with pre-finalization name "ok".
    expect(graph.tables.map((t) => t.target.name).sort()).deep.equals(["dev_d", "dev_ok"]);
  });

  test("detects swapped aliases, circular dependencies, and self-dependencies via alias", () => {
    const swappedDir = createProject();
    writeDefinitionFile(swappedDir, "a.sqlx", `config { type: "table", alias: "b" } SELECT 1`);
    writeDefinitionFile(swappedDir, "b.sqlx", `config { type: "table", alias: "a" } SELECT 1`);
    const swappedGraph = compileProject(swappedDir);
    expect(swappedGraph.tables).deep.equals([]);
    expect(errorMessages(swappedGraph).length).equals(4);

    const cycleDir = createProject();
    writeDefinitionFile(
      cycleDir,
      "a.sqlx",
      `config { type: "table", alias: "a_alias" } SELECT * FROM \${ref("b_alias")}`,
    );
    writeDefinitionFile(
      cycleDir,
      "b.sqlx",
      `config { type: "table", alias: "b_alias" } SELECT * FROM \${ref("a_alias")}`,
    );
    writeDefinitionFile(
      cycleDir,
      "self_ref.sqlx",
      `config { type: "table", alias: "sr" } SELECT * FROM \${ref("sr")}`,
    );
    const cycleGraph = compileProject(cycleDir);
    expect(
      errorMessages(cycleGraph).filter((m) => m.startsWith("Circular dependency detected")).length,
    ).equals(2);
  });

  test("includes alias hint in ambiguousActionNameMsg and avoids false ambiguity on real self()", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "foo.sqlx",
      `config { type: "table", schema: "ds1" } SELECT '\${self()}' AS s`,
    );
    writeDefinitionFile(
      projectDir,
      "bar.sqlx",
      `config { type: "table", schema: "ds2", alias: "foo" } SELECT 1 AS s`,
    );
    writeDefinitionFile(
      projectDir,
      "consumer.sqlx",
      `config { type: "view" } SELECT * FROM \${resolve("foo")}`,
    );

    const graph = compileProject(projectDir);
    const messages = errorMessages(graph);
    expect(
      messages.filter((m) =>
        m.includes(
          "Ambiguous Action name: foo. Did you mean one of: ds1.foo, ds2.bar (alias: foo).",
        ),
      ).length,
    ).equals(1);
  });

  test("resolves dependent assertions across name and alias and rejects conflicting flags", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "long_a.sqlx",
      `
config {
  type: "table",
  alias: "a",
  assertions: { nonNull: ["id"] },
}
SELECT 1 AS id
`,
    );
    writeDefinitionFile(
      projectDir,
      "manual_a_assert.sqlx",
      `config { type: "assertion" } SELECT * FROM \${ref("a")} WHERE id < 0`,
    );
    writeDefinitionFile(
      projectDir,
      "by_alias.sqlx",
      `config { type: "table", dependOnDependencyAssertions: true } SELECT * FROM \${ref("a")}`,
    );
    writeDefinitionFile(
      projectDir,
      "by_name.sqlx",
      `config { type: "table", dependOnDependencyAssertions: true } SELECT * FROM \${ref("long_a")}`,
    );
    writeDefinitionFile(
      projectDir,
      "conflict.sqlx",
      `
config {
  type: "table",
  dependencies: [{ name: "long_a", includeDependentAssertions: false }],
}
SELECT * FROM \${ref({ name: "a", includeDependentAssertions: true })}
`,
    );

    const graph = compileProject(projectDir);
    expect(errorMessages(graph)).deep.equals([
      'Conflicting "includeDependentAssertions" properties are not allowed. Dependency long_a has different values set for this property.',
    ]);

    const expectedDeps = [
      "long_a",
      "defaultDataset_long_a_assertions_rowConditions",
      "manual_a_assert",
    ];
    expect(
      graph.tables.find((t) => t.target.name === "by_alias").dependencyTargets.map((d) => d.name),
    ).deep.equals(expectedDeps);
    expect(
      graph.tables.find((t) => t.target.name === "by_name").dependencyTargets.map((d) => d.name),
    ).deep.equals(expectedDeps);
  });

  test("supports unit test dataset and input matching via aliases", () => {
    const projectDir = createProject(`
defaultProject: defaultProject
defaultDataset: defaultDataset
defaultLocation: US
includeTestsInCompiledGraph: true
`);
    writeDefinitionFile(
      projectDir,
      "raw.sqlx",
      `config { type: "declaration", dataset: "ext", name: "very_long_raw", alias: "raw" }`,
    );
    writeDefinitionFile(
      projectDir,
      "model.sqlx",
      `
config { type: "table", schema: "analytics", name: "very_long_model", alias: "mdl" }
SELECT id FROM \${ref("raw")}
`,
    );
    writeDefinitionFile(
      projectDir,
      "model_by_name.sqlx",
      `
config { type: "view", schema: "analytics", name: "very_long_view", alias: "vw" }
SELECT id FROM \${ref("very_long_raw")}
`,
    );
    writeDefinitionFile(
      projectDir,
      "test_cross_name.sqlx",
      `
config { type: "test", dataset: "mdl" }
input "very_long_raw" { SELECT 1 AS id }
SELECT 1 AS id
`,
    );
    writeDefinitionFile(
      projectDir,
      "test_cross_alias.sqlx",
      `
config { type: "test", dataset: "vw" }
input "raw" { SELECT 2 AS id }
SELECT 2 AS id
`,
    );

    const graph = compileProject(projectDir);
    expect(errorMessages(graph)).deep.equals([]);

    const test1 = graph.tests.find((t) => t.name === "test_cross_name");
    expect(asPlainObject(test1.target)).deep.equals({
      database: "defaultProject",
      schema: "analytics",
      name: "test_cross_name",
    });
    expect(test1.testQuery).to.include("( SELECT 1 AS id )");

    const test2 = graph.tests.find((t) => t.name === "test_cross_alias");
    expect(asPlainObject(test2.target)).deep.equals({
      database: "defaultProject",
      schema: "analytics",
      name: "test_cross_alias",
    });
    expect(test2.testQuery).to.include("( SELECT 2 AS id )");

    // includeTestsInCompiledGraph wires the test dependency onto the aliased table.
    const model = graph.tables.find((t) => t.target.name === "very_long_model");
    expect(model.dependencyTargets.map((d) => d.name)).to.include("test_cross_name");
  });

  test("preserves exact matching for unindexed mock unit test inputs", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "test_js_unindexed.js",
      `
publish("with_missing_input", { type: "table" }).query((ctx) => \`SELECT * FROM \${ctx.resolve("not_in_graph")}\`);
test("unindexed_input_test")
  .dataset("with_missing_input")
  .input("not_in_graph", "SELECT 3 AS id")
  .expect("SELECT 3 AS id");
`,
    );

    const graph = compileProject(projectDir);
    expect(errorMessages(graph)).deep.equals(['Could not resolve "not_in_graph"']);
    const unindexedTest = graph.tests.find((t) => t.name === "unindexed_input_test");
    expect(unindexedTest.testQuery).equals("SELECT * FROM (SELECT 3 AS id)");
  });

  test("rejects qualified alias in test dataset/input, duplicate inputs, and preserves non-alias dataset scoping", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "raw.sqlx",
      `config { type: "declaration", dataset: "ext", name: "very_long_raw", alias: "raw" }`,
    );
    writeDefinitionFile(
      projectDir,
      "model.sqlx",
      `
config { type: "table", schema: "analytics", name: "very_long_model", alias: "mdl" }
SELECT id FROM \${ref("raw")}
`,
    );
    writeDefinitionFile(
      projectDir,
      "other_schema_plain.sqlx",
      `config { type: "table", schema: "other" } SELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "bad_dataset.sqlx",
      `config { type: "test", dataset: { schema: "analytics", name: "mdl" } } SELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "bad_plain_scope.sqlx",
      `config { type: "test", dataset: "other_schema_plain" } SELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "dup_input.sqlx",
      `
config { type: "test", dataset: "mdl" }
input "raw" { SELECT 1 AS id }
input "very_long_raw" { SELECT 2 AS id }
SELECT 1 AS id
`,
    );
    writeDefinitionFile(
      projectDir,
      "qual_input.sqlx",
      `
config { type: "test", dataset: "mdl" }
input "ext", "raw" { SELECT 1 AS id }
SELECT 1 AS id
`,
    );

    const graph = compileProject(projectDir);
    const messages = errorMessages(graph);
    expect(messages).to.include(
      `Action alias "mdl" cannot be qualified with a project, dataset, or catalog/namespace. Reference it using "mdl" directly.`,
    );
    expect(messages).to.include(
      `Dataset {"schema":"defaultDataset","name":"other_schema_plain","database":"defaultProject"} could not be found.`,
    );
    expect(messages).to.include(
      `Duplicate test input for dataset "defaultProject.ext.very_long_raw". Provide only one input per dataset (by name or alias).`,
    );
    expect(messages).to.include(
      `Action alias "raw" cannot be qualified with a project, dataset, or catalog/namespace. Reference it using "raw" directly.`,
    );
  });
});
