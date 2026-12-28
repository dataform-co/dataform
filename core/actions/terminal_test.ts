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

function terminalError(dependent: string, terminal: string): string {
  return (
    `Action "defaultProject.defaultDataset.${dependent}" cannot depend on ` +
    `"defaultProject.defaultDataset.${terminal}" because it is marked as terminal. ` +
    `Terminal actions can only be referenced by assertions and tests.`
  );
}

suite("terminal actions", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  function createProject(): string {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "workflow_settings.yaml"), VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(path.join(projectDir, "definitions"), { recursive: true });
    return projectDir;
  }

  function createProjectWithTerminalTable(): string {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "terminal_tbl.sqlx",
      `config { type: "table", terminal: true } SELECT 1 AS id`,
    );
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

  function errors(graph: dataform.ICompiledGraph): string[][] {
    return (graph.graphErrors?.compilationErrors || []).map((e) => [e.fileName, e.message]).sort();
  }

  function dependencyNames(action: { dependencyTargets?: dataform.ITarget[] }): string[] {
    return (action.dependencyTargets || []).map((target) => target.name);
  }

  test("persists terminal on supported action types and omits it when unset", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "tbl.sqlx",
      `config { type: "table", terminal: true } SELECT 1`,
    );
    writeDefinitionFile(projectDir, "vw.sqlx", `config { type: "view", terminal: true } SELECT 1`);
    writeDefinitionFile(
      projectDir,
      "inc.sqlx",
      `config { type: "incremental", terminal: true } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "op.sqlx",
      `config { type: "operations", hasOutput: true, terminal: true } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "op_no_output.sqlx",
      `config { type: "operations", terminal: true } SELECT 1`,
    );
    writeDefinitionFile(projectDir, "plain_tbl.sqlx", `config { type: "table" } SELECT 1`);
    writeDefinitionFile(
      projectDir,
      "not_terminal.sqlx",
      `config { type: "view", terminal: false } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "plain_op.sqlx",
      `config { type: "operations", hasOutput: true } SELECT 1`,
    );
    writeDefinitionFile(projectDir, "yaml_tbl.sql", "SELECT 1");
    writeDefinitionFile(
      projectDir,
      "actions.yaml",
      `
actions:
- table:
    filename: yaml_tbl.sql
    terminal: true
`,
    );
    writeDefinitionFile(
      projectDir,
      "defs.js",
      `publish("js_tbl", { type: "table", terminal: true }).query("SELECT 1");`,
    );

    const graph = asPlainObject(compileProject(projectDir));
    expect(errors(graph)).deep.equals([]);

    const terminalByName: { [name: string]: any } = {};
    [...graph.tables, ...graph.operations].forEach((action: any) => {
      terminalByName[action.target.name] = action.terminal;
    });
    expect(terminalByName).deep.equals({
      tbl: true,
      vw: true,
      inc: true,
      op: true,
      op_no_output: true,
      yaml_tbl: true,
      js_tbl: true,
      plain_tbl: undefined,
      not_terminal: undefined,
      plain_op: undefined,
    });
  });

  test("rejects ref() to a terminal action from tables, views, incremental tables and operations", () => {
    const projectDir = createProjectWithTerminalTable();
    for (const [name, config] of [
      ["down_tbl", `type: "table"`],
      ["down_vw", `type: "view"`],
      ["down_inc", `type: "incremental"`],
      ["down_op", `type: "operations"`],
    ]) {
      writeDefinitionFile(
        projectDir,
        `${name}.sqlx`,
        // Referenced twice: the error is still reported once per action.
        `config { ${config} } SELECT * FROM \${ref("terminal_tbl")} JOIN \${ref("terminal_tbl")}`,
      );
    }

    const graph = compileProject(projectDir);
    expect(errors(graph)).deep.equals([
      ["definitions/down_inc.sqlx", terminalError("down_inc", "terminal_tbl")],
      ["definitions/down_op.sqlx", terminalError("down_op", "terminal_tbl")],
      ["definitions/down_tbl.sqlx", terminalError("down_tbl", "terminal_tbl")],
      ["definitions/down_vw.sqlx", terminalError("down_vw", "terminal_tbl")],
    ]);
    // The rejected edge is dropped from the compiled graph.
    graph.tables
      .filter((table) => table.target.name.startsWith("down_"))
      .forEach((table) => expect(dependencyNames(table)).deep.equals([]));
  });

  test("rejects ref() to terminal views, incremental tables and operations with output", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "t_vw.sqlx",
      `config { type: "view", terminal: true } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "t_inc.sqlx",
      `config { type: "incremental", terminal: true } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "t_op.sqlx",
      `config { type: "operations", hasOutput: true, terminal: true } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "down.sqlx",
      `config { type: "view" }
SELECT * FROM \${ref("t_vw")}, \${ref("t_inc")}, \${ref("t_op")}`,
    );

    expect(errors(compileProject(projectDir))).deep.equals([
      ["definitions/down.sqlx", terminalError("down", "t_inc")],
      ["definitions/down.sqlx", terminalError("down", "t_op")],
      ["definitions/down.sqlx", terminalError("down", "t_vw")],
    ]);
  });

  test("rejects dependencies declared through config, the JS API, actions.yaml and aliases", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "terminal_tbl.sqlx",
      `config { type: "table", terminal: true, alias: "term" } SELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "config_dep.sqlx",
      `config { type: "view", dependencies: ["terminal_tbl"] } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "alias_dep.sqlx",
      `config { type: "view" } SELECT * FROM \${ref("term")}`,
    );
    writeDefinitionFile(
      projectDir,
      "defs.js",
      `
publish("js_setter_dep", { type: "view" }).dependencies("terminal_tbl").query("SELECT 1");
publish("js_ref_dep", { type: "view" }).query(ctx => \`SELECT * FROM \${ctx.ref("terminal_tbl")}\`);
operate("js_op_dep").dependencies(["terminal_tbl"]).queries("SELECT 1");
`,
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
      - name: terminal_tbl
`,
    );

    expect(errors(compileProject(projectDir))).deep.equals([
      ["definitions/alias_dep.sqlx", terminalError("alias_dep", "terminal_tbl")],
      ["definitions/config_dep.sqlx", terminalError("config_dep", "terminal_tbl")],
      ["definitions/defs.js", terminalError("js_op_dep", "terminal_tbl")],
      ["definitions/defs.js", terminalError("js_ref_dep", "terminal_tbl")],
      ["definitions/defs.js", terminalError("js_setter_dep", "terminal_tbl")],
      ["definitions/yaml_dep.sql", terminalError("yaml_dep", "terminal_tbl")],
    ]);
  });

  test("rejects dependencies from notebooks, data preparations and property graphs", () => {
    const projectDir = createProjectWithTerminalTable();
    writeDefinitionFile(projectDir, "nb.ipynb", EMPTY_NOTEBOOK_CONTENTS);
    writeDefinitionFile(
      projectDir,
      "actions.yaml",
      `
actions:
- notebook:
    filename: nb.ipynb
    dependencyTargets:
      - name: terminal_tbl
`,
    );
    writeDefinitionFile(
      projectDir,
      "dp.dp.sqlx",
      `config { type: "dataPreparation" } FROM \${ref("terminal_tbl")} |> SELECT *`,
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
    source:
      ref: terminal_tbl
    primary_key:
    - id
`,
    );

    expect(errors(compileProject(projectDir))).deep.equals([
      ["definitions/dp.dp.sqlx", terminalError("dp", "terminal_tbl")],
      ["definitions/graph.yaml", terminalError("MyGraph", "terminal_tbl")],
      ["definitions/nb.ipynb", terminalError("nb", "terminal_tbl")],
    ]);
  });

  test("rejects a JiT action that declares a terminal dependency", () => {
    const projectDir = createProjectWithTerminalTable();
    writeDefinitionFile(
      projectDir,
      "jit_tbl.sqlx",
      `config {
  type: "table",
  compilation_mode: "jit",
  dependencies: ["terminal_tbl"]
}
SELECT * FROM \${ref("terminal_tbl")}`,
    );

    expect(errors(compileProject(projectDir))).deep.equals([
      ["definitions/jit_tbl.sqlx", terminalError("jit_tbl", "terminal_tbl")],
    ]);
  });

  test("rejects a dependency that includes dependent assertions", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "terminal_tbl.sqlx",
      `config { type: "table", terminal: true, assertions: { nonNull: ["id"] } } SELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "down.sqlx",
      `config {
  type: "view",
  dependencies: [{ name: "terminal_tbl", includeDependentAssertions: true }]
}
SELECT 1`,
    );

    const graph = compileProject(projectDir);
    expect(errors(graph)).deep.equals([
      ["definitions/down.sqlx", terminalError("down", "terminal_tbl")],
    ]);
    expect(dependencyNames(graph.tables.find((t) => t.target.name === "down"))).deep.equals([]);
  });

  test("allows built-in assertions, manual assertions and unit tests on a terminal action", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "terminal_tbl.sqlx",
      `config {
  type: "table",
  terminal: true,
  assertions: { uniqueKey: ["id"], nonNull: ["id"] }
}
SELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "manual_assertion.sqlx",
      `config { type: "assertion" } SELECT * FROM \${ref("terminal_tbl")} WHERE id < 0`,
    );
    writeDefinitionFile(
      projectDir,
      "config_dep_assertion.sqlx",
      `config { type: "assertion", dependencies: ["terminal_tbl"] } SELECT 1 WHERE FALSE`,
    );
    writeDefinitionFile(
      projectDir,
      "unit_test.sqlx",
      `config { type: "test", dataset: "terminal_tbl" } SELECT 1 AS id`,
    );

    const graph = compileProject(projectDir, { includeTestsInCompiledGraph: true });
    expect(errors(graph)).deep.equals([]);
    expect(
      graph.assertions.map((assertion) => [assertion.target.name, dependencyNames(assertion)]),
    ).to.have.deep.members([
      ["defaultDataset_terminal_tbl_assertions_uniqueKey_0", ["terminal_tbl"]],
      ["defaultDataset_terminal_tbl_assertions_rowConditions", ["terminal_tbl"]],
      ["manual_assertion", ["terminal_tbl"]],
      ["config_dep_assertion", ["terminal_tbl"]],
    ]);
    expect(graph.tests.map((unitTest) => unitTest.name)).deep.equals(["unit_test"]);
  });

  test("does not restrict resolve() or self()", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "terminal_inc.sqlx",
      `config { type: "incremental", terminal: true }
SELECT 1 AS id \${when(incremental(), \`WHERE id > (SELECT MAX(id) FROM \${self()})\`)}`,
    );
    writeDefinitionFile(
      projectDir,
      "resolver.sqlx",
      `config { type: "view" } SELECT * FROM \${resolve("terminal_inc")}`,
    );

    const graph = compileProject(projectDir);
    expect(errors(graph)).deep.equals([]);
    const resolver = graph.tables.find((table) => table.target.name === "resolver");
    expect(resolver.query).to.include("`defaultProject.defaultDataset.terminal_inc`");
    expect(dependencyNames(resolver)).deep.equals([]);
  });

  test("applies with tablePrefix and schemaSuffix overrides", () => {
    const projectDir = createProjectWithTerminalTable();
    writeDefinitionFile(
      projectDir,
      "down.sqlx",
      `config { type: "view" } SELECT * FROM \${ref("terminal_tbl")}`,
    );

    const graph = compileProject(projectDir, {
      defaultDatabase: "defaultProject",
      defaultSchema: "defaultDataset",
      defaultLocation: "us",
      tablePrefix: "pre",
      schemaSuffix: "suf",
    });
    expect(errors(graph)).deep.equals([
      ["definitions/down.sqlx", terminalError("down", "terminal_tbl")],
    ]);
  });

  test("supports terminal operations without hasOutput", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "no_output.sqlx",
      `config { type: "operations", terminal: true } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "defs.js",
      `operate("js_no_output", { terminal: true }).queries("SELECT 1");`,
    );
    writeDefinitionFile(
      projectDir,
      "down.sqlx",
      `config { type: "view", dependencies: ["no_output", "js_no_output"] } SELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "assertion_dep.sqlx",
      `config { type: "assertion", dependencies: ["no_output"] } SELECT 1 WHERE FALSE`,
    );

    const graph = compileProject(projectDir);
    expect(errors(graph)).deep.equals([
      ["definitions/down.sqlx", terminalError("down", "js_no_output")],
      ["definitions/down.sqlx", terminalError("down", "no_output")],
    ]);
    expect(
      dependencyNames(graph.assertions.find((a) => a.target.name === "assertion_dep")),
    ).deep.equals(["no_output"]);
  });

  test("rejects terminal on unsupported action types", () => {
    const projectDir = createProject();
    writeDefinitionFile(
      projectDir,
      "assertion.sqlx",
      `config { type: "assertion", terminal: true } SELECT 1 WHERE FALSE`,
    );
    writeDefinitionFile(
      projectDir,
      "declaration.sqlx",
      `config { type: "declaration", dataset: "ext", name: "src", terminal: true }`,
    );

    const messages = errors(compileProject(projectDir));
    expect(messages.map(([fileName]) => fileName)).deep.equals([
      "definitions/assertion.sqlx",
      "definitions/declaration.sqlx",
    ]);
    messages.forEach(([, message]) => expect(message).to.include('"terminal"'));
  });
});
