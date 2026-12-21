import { expect } from "chai";

import { jitCompile } from "df/core/jit_compiler";
import { Session } from "df/core/session";
import { dataform } from "df/protos/ts";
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
  VALID_WORKFLOW_SETTINGS_YAML,
} from "df/testing/run_core";

suite("Lakehouse compiled graph mark", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  function expectNoTargetType(target?: dataform.ITarget | null) {
    expect(target).to.not.equal(undefined);
    expect(target).to.not.equal(null);
    expect("targetType" in asPlainObject(target)).equals(false);
  }

  test("sets Target.targetType = TARGET_TYPE_LAKEHOUSE on table, incremental, operation, declaration, unit tests, and CompiledGraph.targets", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `
defaultProject: my-project
defaultDataset: plain_ds
defaultLocation: US
defaultLakehouseConfig:
  catalog: def_cat
  namespace: def_ns
`,
    );
    writeDefinitionFile(
      projectDir,
      "tbl_full.sqlx",
      `config { type: "table", lakehouse: { catalog: "c1", namespace: "n1" } }\nSELECT 1 AS x`,
    );
    writeDefinitionFile(
      projectDir,
      "tbl_def.sqlx",
      `config { type: "table", lakehouse: {} }\nSELECT 1 AS x`,
    );
    writeDefinitionFile(
      projectDir,
      "inc_full.sqlx",
      `config { type: "incremental", lakehouse: { catalog: "c2", namespace: "n2" } }\nSELECT 1 AS x`,
    );
    writeDefinitionFile(
      projectDir,
      "inc_def.sqlx",
      `config { type: "incremental", lakehouse: {} }\nSELECT 1 AS x`,
    );
    writeDefinitionFile(
      projectDir,
      "op_full.sqlx",
      `config { type: "operations", hasOutput: true, lakehouse: { catalog: "c3", namespace: "n3" } }\nSELECT 1 AS x`,
    );
    writeDefinitionFile(
      projectDir,
      "op_def.sqlx",
      `config { type: "operations", hasOutput: true, lakehouse: {} }\nSELECT 1 AS x`,
    );
    writeDefinitionFile(
      projectDir,
      "decl_full.sqlx",
      `config { type: "declaration", name: "decl_full", lakehouse: { catalog: "c4", namespace: "n4" } }`,
    );
    writeDefinitionFile(
      projectDir,
      "decl_def.sqlx",
      `config { type: "declaration", name: "decl_def", lakehouse: {} }`,
    );
    writeDefinitionFile(
      projectDir,
      "ut_tbl.sqlx",
      `config { type: "test", dataset: { catalog: "c1", namespace: "n1", name: "tbl_full" } }\nSELECT 1 AS x`,
    );
    writeDefinitionFile(
      projectDir,
      "ut_inc.sqlx",
      `config { type: "test", dataset: { catalog: "c2", namespace: "n2", name: "inc_full" } }\nSELECT 1 AS x`,
    );

    const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
    expect(graph.graphErrors.compilationErrors).deep.equals([]);

    const tableByName = new Map(graph.tables.map((t) => [t.target.name, t]));
    expect(asPlainObject(tableByName.get("tbl_full")!.target)).deep.equals({
      database: "my-project",
      schema: "c1.n1",
      name: "tbl_full",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });
    expect(asPlainObject(tableByName.get("tbl_full")!.canonicalTarget)).deep.equals({
      database: "my-project",
      schema: "c1.n1",
      name: "tbl_full",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });
    expect(asPlainObject(tableByName.get("tbl_def")!.target).targetType).equals(
      "TARGET_TYPE_LAKEHOUSE",
    );
    expect(asPlainObject(tableByName.get("tbl_def")!.canonicalTarget).targetType).equals(
      "TARGET_TYPE_LAKEHOUSE",
    );
    expect(asPlainObject(tableByName.get("inc_full")!.target)).deep.equals({
      database: "my-project",
      schema: "c2.n2",
      name: "inc_full",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });
    expect(asPlainObject(tableByName.get("inc_def")!.target).targetType).equals(
      "TARGET_TYPE_LAKEHOUSE",
    );

    const opByName = new Map(graph.operations.map((o) => [o.target.name, o]));
    expect(asPlainObject(opByName.get("op_full")!.target)).deep.equals({
      database: "my-project",
      schema: "c3.n3",
      name: "op_full",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });
    expect(asPlainObject(opByName.get("op_def")!.target).targetType).equals(
      "TARGET_TYPE_LAKEHOUSE",
    );

    const declByName = new Map(graph.declarations.map((d) => [d.target.name, d]));
    expect(asPlainObject(declByName.get("decl_full")!.target)).deep.equals({
      database: "my-project",
      schema: "c4.n4",
      name: "decl_full",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });
    expect(asPlainObject(declByName.get("decl_def")!.target).targetType).equals(
      "TARGET_TYPE_LAKEHOUSE",
    );

    const testByName = new Map(graph.tests.map((t) => [t.name, t]));
    expect(asPlainObject(testByName.get("ut_tbl")!.target)).deep.equals({
      database: "my-project",
      schema: "c1.n1",
      name: "ut_tbl",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });
    expect(asPlainObject(testByName.get("ut_tbl")!.canonicalTarget)).deep.equals({
      database: "my-project",
      schema: "c1.n1",
      name: "ut_tbl",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });
    expect(asPlainObject(testByName.get("ut_inc")!.target)).deep.equals({
      database: "my-project",
      schema: "c2.n2",
      name: "ut_inc",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });
    expect(asPlainObject(testByName.get("ut_inc")!.canonicalTarget)).deep.equals({
      database: "my-project",
      schema: "c2.n2",
      name: "ut_inc",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });

    for (const target of graph.targets) {
      expect(asPlainObject(target)).to.deep.include({ targetType: "TARGET_TYPE_LAKEHOUSE" });
    }
  });

  test("leaves Target.targetType unset when catalog or namespace fails to resolve", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
    writeDefinitionFile(
      projectDir,
      "incomplete.sqlx",
      `config { type: "table", lakehouse: { catalog: "only_cat" } }\nSELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "incomplete_inc.sqlx",
      `config { type: "incremental", lakehouse: { namespace: "only_ns" } }\nSELECT 1`,
    );

    const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
    expect(graph.graphErrors.compilationErrors.length).greaterThan(0);
    for (const tbl of graph.tables) {
      expectNoTargetType(tbl.target);
      expectNoTargetType(tbl.canonicalTarget);
    }
    for (const target of graph.targets) {
      expectNoTargetType(target);
    }
  });

  test("omits Target.targetType on actions without a lakehouse block across plain, dotted-default, and defaultLakehouseConfig projects", () => {
    // Case A: defaultLakehouseConfig alone without action lakehouse block on plain table, view, assertion, and inline assertion.
    const lhDefaultsDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      lhDefaultsDir,
      `
defaultProject: my-project
defaultDataset: plain_ds
defaultLocation: US
defaultLakehouseConfig:
  catalog: def_cat
  namespace: def_ns
`,
    );
    writeDefinitionFile(
      lhDefaultsDir,
      "lh_dep.sqlx",
      `config { type: "declaration", name: "lh_dep", lakehouse: {} }`,
    );
    writeDefinitionFile(
      lhDefaultsDir,
      "plain_tbl.sqlx",
      `config { type: "table", dependencies: [{ name: "lh_dep", lakehouse: {} }], assertions: { nonNull: ["x"] } }\nSELECT 1 AS x`,
    );
    writeDefinitionFile(lhDefaultsDir, "plain_vw.sqlx", `config { type: "view" }\nSELECT 1 AS x`);
    writeDefinitionFile(
      lhDefaultsDir,
      "plain_assert.sqlx",
      `config { type: "assertion" }\nSELECT 1 WHERE FALSE`,
    );
    writeDefinitionFile(
      lhDefaultsDir,
      "plain_decl.sqlx",
      `config { type: "declaration", name: "plain_decl", schema: "other.ds" }`,
    );
    writeDefinitionFile(
      lhDefaultsDir,
      "plain_dep_tbl.sqlx",
      `config { type: "table", dependencies: ["plain_decl", { catalog: "def_cat", namespace: "def_ns", name: "nonexistent_lh" }] }\nSELECT 1 AS x`,
    );

    const lhDefaultsGraph = runMainInVm(coreExecutionRequestFromPath(lhDefaultsDir)).compile
      .compiledGraph;
    expect(lhDefaultsGraph.tables).to.have.lengthOf(3);
    for (const tbl of lhDefaultsGraph.tables) {
      expectNoTargetType(tbl.target);
      expectNoTargetType(tbl.canonicalTarget);
    }
    for (const assertion of lhDefaultsGraph.assertions) {
      expectNoTargetType(assertion.target);
      expectNoTargetType(assertion.canonicalTarget);
    }
    const plainTbl = lhDefaultsGraph.tables.find((t) => t.target.name === "plain_tbl")!;
    expect(asPlainObject(plainTbl.dependencyTargets)).deep.equals([
      {
        database: "my-project",
        schema: "def_cat.def_ns",
        name: "lh_dep",
        targetType: "TARGET_TYPE_LAKEHOUSE",
      },
    ]);
    const plainDepTbl = lhDefaultsGraph.tables.find((t) => t.target.name === "plain_dep_tbl")!;
    expect(asPlainObject(plainDepTbl.dependencyTargets)).deep.equals([
      { database: "my-project", schema: "other.ds", name: "plain_decl" },
    ]);
    expectNoTargetType(plainDepTbl.dependencyTargets[0]);
    // Check compiled dependencyTargets directly for an unresolved { catalog, namespace, name } dependency.
    const testSession = new Session(
      __dirname,
      dataform.ProjectConfig.create({
        defaultDatabase: "my-project",
        defaultSchema: "plain_ds",
        defaultLocation: "US",
      }),
    );
    const testTbl = testSession
      .publish("direct_unresolved", {
        type: "table",
        dependencies: [{ catalog: "def_cat", namespace: "def_ns", name: "nonexistent_lh" }],
      })
      .query("SELECT 1");
    expectNoTargetType(testTbl.compile().dependencyTargets[0]);

    // Case B: defaultDataset ".name" and declaration with schema "c.n" (no Lakehouse in project).
    const dottedDefaultDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      dottedDefaultDir,
      `defaultProject: my-project\ndefaultDataset: .name\ndefaultLocation: US\n`,
    );
    writeDefinitionFile(dottedDefaultDir, "t.sqlx", `config { type: "table" }\nSELECT 1 AS id`);
    writeDefinitionFile(
      dottedDefaultDir,
      "v.sqlx",
      `config { type: "view" }\nSELECT * FROM \${ref("t")}`,
    );
    writeDefinitionFile(
      dottedDefaultDir,
      "op.sqlx",
      `config { type: "operations", hasOutput: true }\nSELECT 1`,
    );
    writeDefinitionFile(
      dottedDefaultDir,
      "decl.sqlx",
      `config { type: "declaration", name: "ext", schema: "c.n" }`,
    );

    const dottedDefaultGraph = runMainInVm(coreExecutionRequestFromPath(dottedDefaultDir)).compile
      .compiledGraph;
    expect(dottedDefaultGraph.graphErrors.compilationErrors).deep.equals([]);
    for (const action of [
      ...dottedDefaultGraph.tables,
      ...dottedDefaultGraph.operations,
      ...dottedDefaultGraph.declarations,
    ]) {
      expectNoTargetType(action.target);
      expectNoTargetType(action.canonicalTarget);
    }
    for (const t of dottedDefaultGraph.targets) {
      expectNoTargetType(t);
    }
    const viewInDotted = dottedDefaultGraph.tables.find((t) => t.target.name === "v")!;
    expectNoTargetType(viewInDotted.dependencyTargets[0]);

    // Case C: other-project.name without defaultProject (no Lakehouse in project).
    const crossProjDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      crossProjDir,
      `defaultDataset: other-project.name\ndefaultLocation: US\n`,
    );
    writeDefinitionFile(crossProjDir, "t.sqlx", `config { type: "table" }\nSELECT 1`);

    const crossProjGraph = runMainInVm(coreExecutionRequestFromPath(crossProjDir)).compile
      .compiledGraph;
    expect(crossProjGraph.graphErrors.compilationErrors).deep.equals([]);
    expectNoTargetType(crossProjGraph.tables[0].target);
    expectNoTargetType(crossProjGraph.tables[0].canonicalTarget);
  });

  test("keeps Target.targetType = TARGET_TYPE_LAKEHOUSE across suffixes, prefixes, fluent .database(), and compile error on fluent .schema()", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `
defaultProject: my-project
defaultDataset: plain_ds
projectSuffix: psuf
datasetSuffix: dsuf
namePrefix: npref
defaultLocation: US
`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_tbl.sqlx",
      `config { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1 AS x`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_inc.sqlx",
      `config { type: "incremental", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1 AS x`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_op.sqlx",
      `config { type: "operations", hasOutput: true, lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_fluent.js",
      `
publish("lh_js_db", { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } })
  .database("other_proj")
  .query("SELECT 1 AS x");
publish("lh_js_inc_db", { type: "incremental", lakehouse: { catalog: "cat", namespace: "ns" } })
  .database("other_proj")
  .query("SELECT 1 AS x");
operate("lh_js_op_db", { hasOutput: true, lakehouse: { catalog: "cat", namespace: "ns" } })
  .database("other_proj")
  .queries(["SELECT 1"]);
test("ut_lh_tbl").dataset({ catalog: "cat", namespace: "ns", name: "lh_tbl" }).expect("SELECT 1 AS x");
test("ut_lh_inc").dataset({ catalog: "cat", namespace: "ns", name: "lh_inc" }).expect("SELECT 1 AS x");
`,
    );

    const graph = runMainInVm(
      coreExecutionRequestFromPath(
        projectDir,
        dataform.ProjectConfig.create({ includeTestsInCompiledGraph: true }),
      ),
    ).compile.compiledGraph;
    expect(graph.graphErrors.compilationErrors).deep.equals([]);

    for (const action of [...graph.tables, ...graph.operations, ...graph.tests]) {
      expect(asPlainObject(action.target).targetType).equals("TARGET_TYPE_LAKEHOUSE");
      expect(asPlainObject(action.canonicalTarget).targetType).equals("TARGET_TYPE_LAKEHOUSE");
      expect(action.target.schema).equals("cat.ns");
    }
    const fluentTbl = graph.tables.find((t) => t.target.name === "npref_lh_js_db")!;
    expect(asPlainObject(fluentTbl.target)).deep.equals({
      database: "other_proj_psuf",
      schema: "cat.ns",
      name: "npref_lh_js_db",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });
    expect(asPlainObject(fluentTbl.canonicalTarget)).deep.equals({
      database: "other_proj",
      schema: "cat.ns",
      name: "lh_js_db",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });
    const fluentInc = graph.tables.find((t) => t.target.name === "npref_lh_js_inc_db")!;
    expect(asPlainObject(fluentInc.target)).deep.equals({
      database: "other_proj_psuf",
      schema: "cat.ns",
      name: "npref_lh_js_inc_db",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });
    expect(asPlainObject(fluentInc.canonicalTarget)).deep.equals({
      database: "other_proj",
      schema: "cat.ns",
      name: "lh_js_inc_db",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });
    const fluentOp = graph.operations.find((o) => o.target.name === "npref_lh_js_op_db")!;
    expect(asPlainObject(fluentOp.target)).deep.equals({
      database: "other_proj_psuf",
      schema: "cat.ns",
      name: "npref_lh_js_op_db",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });
    expect(asPlainObject(fluentOp.canonicalTarget)).deep.equals({
      database: "other_proj",
      schema: "cat.ns",
      name: "lh_js_op_db",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });

    // Confirm table dependency on unit test (added by includeTestsInCompiledGraph) also keeps targetType.
    const lhTbl = graph.tables.find((t) => t.target.name === "npref_lh_tbl")!;
    expect(asPlainObject(lhTbl.dependencyTargets)).deep.equals([
      {
        database: "my-project_psuf",
        schema: "cat.ns",
        name: "npref_ut_lh_tbl",
        targetType: "TARGET_TYPE_LAKEHOUSE",
      },
    ]);

    // Fluent .schema() on a Lakehouse action records a compile error and leaves target untouched (with targetType).
    const badSchemaDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(badSchemaDir, VALID_WORKFLOW_SETTINGS_YAML);
    writeDefinitionFile(
      badSchemaDir,
      "bad_schema.js",
      `publish("bad_lh_schema", { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } }).schema("other_ds").query("SELECT 1");`,
    );
    const badGraph = runMainInVm(coreExecutionRequestFromPath(badSchemaDir)).compile.compiledGraph;
    expect(badGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
      "Cannot specify both 'lakehouse' and 'dataset'/'schema' on the same action.",
    ]);
    expect(asPlainObject(badGraph.tables[0].target)).deep.equals({
      database: "defaultProject",
      schema: "cat.ns",
      name: "bad_lh_schema",
      targetType: "TARGET_TYPE_LAKEHOUSE",
    });
  });

  test("sets Target.targetType = TARGET_TYPE_LAKEHOUSE on Just-in-Time (JiT) table, incremental, and operation and compiles JiT request with targetType", async () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
    writeDefinitionFile(
      projectDir,
      "jit_tbl.sqlx",
      `config { type: "table", compilation_mode: "jit", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "jit_inc.sqlx",
      `config { type: "incremental", compilation_mode: "jit", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "jit_op.sqlx",
      `config { type: "operations", compilation_mode: "jit", hasOutput: true, lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1`,
    );

    const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
    expect(graph.graphErrors.compilationErrors).deep.equals([]);
    for (const tbl of graph.tables) {
      expect(asPlainObject(tbl.target).targetType).equals("TARGET_TYPE_LAKEHOUSE");
      expect(asPlainObject(tbl.canonicalTarget).targetType).equals("TARGET_TYPE_LAKEHOUSE");
      expect(tbl.jitCode).to.be.a("string").and.not.equal("");
    }
    expect(asPlainObject(graph.operations[0].target).targetType).equals("TARGET_TYPE_LAKEHOUSE");
    expect(asPlainObject(graph.operations[0].canonicalTarget).targetType).equals(
      "TARGET_TYPE_LAKEHOUSE",
    );
    expect(graph.operations[0].jitCode).to.be.a("string").and.not.equal("");

    const jitTbl = graph.tables.find((t) => t.target.name === "jit_tbl")!;
    const request = dataform.JitCompilationRequest.create({
      target: jitTbl.target,
      dependencies: [
        dataform.Target.create({
          database: "defaultProject",
          schema: "cat.ns",
          name: "upstream_lh",
          targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
        }),
      ],
      jitCode: `async (ctx) => \`SELECT * FROM \${ctx.ref("upstream_lh")} -- \${ctx.self()} \${ctx.request.target.targetType}\``,
      jitData: {},
      compilationTargetType: dataform.JitCompilationTargetType.JIT_COMPILATION_TARGET_TYPE_TABLE,
    });
    const jitResp = await jitCompile(request, (_m, _r, cb) => cb(null, new Uint8Array()));
    expect(jitResp.table.query).equals(
      `SELECT * FROM \`defaultProject.cat.ns.upstream_lh\` -- \`defaultProject.cat.ns.jit_tbl\` ${dataform.TargetType.TARGET_TYPE_LAKEHOUSE}`,
    );
  });

  test("Target.targetType follows resolved target vs canonicalTarget when compilation overrides defaultLakehouseConfig", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `
defaultProject: my-project
defaultDataset: plain_ds
defaultLocation: US
`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_tbl.sqlx",
      `config { type: "table", lakehouse: {} }\nSELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_inc.sqlx",
      `config { type: "incremental", lakehouse: {} }\nSELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_op.sqlx",
      `config { type: "operations", hasOutput: true, lakehouse: {} }\nSELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_decl.sqlx",
      `config { type: "declaration", name: "lh_decl", lakehouse: {} }`,
    );
    writeDefinitionFile(
      projectDir,
      "ut_lh_tbl.sqlx",
      `config { type: "test", dataset: { catalog: "override_cat", namespace: "override_ns", name: "lh_tbl" } }\nSELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "ut_lh_inc.sqlx",
      `config { type: "test", dataset: { catalog: "override_cat", namespace: "override_ns", name: "lh_inc" } }\nSELECT 1`,
    );

    const graph = runMainInVm(
      coreExecutionRequestFromPath(
        projectDir,
        dataform.ProjectConfig.create({
          defaultLakehouseConfig: { catalog: "override_cat", namespace: "override_ns" },
        }),
      ),
    ).compile.compiledGraph;
    expect(graph.graphErrors.compilationErrors).deep.equals([]);

    for (const action of [
      ...graph.tables,
      ...graph.operations,
      ...graph.declarations,
      ...graph.tests,
    ]) {
      expect(action.target.schema).equals("override_cat.override_ns");
      expect(asPlainObject(action.target).targetType).equals("TARGET_TYPE_LAKEHOUSE");
    }

    // When workspace has no defaultLakehouseConfig and Session receives an override projectConfig
    // vs wsConfig as originalProjectConfig, target resolves TARGET_TYPE_LAKEHOUSE while canonicalTarget does not.
    const splitSession = new Session(
      __dirname,
      dataform.ProjectConfig.create({
        defaultDatabase: "my-project",
        defaultSchema: "plain_ds",
        defaultLocation: "US",
        defaultLakehouseConfig: { catalog: "override_cat", namespace: "override_ns" },
      }),
      dataform.ProjectConfig.create({
        defaultDatabase: "my-project",
        defaultSchema: "plain_ds",
        defaultLocation: "US",
      }),
    );
    splitSession.publish("split_tbl", { type: "table", lakehouse: {} }).query("SELECT 1 AS x");
    splitSession
      .publish("split_inc", { type: "incremental", lakehouse: {} })
      .query("SELECT 1 AS x");
    splitSession
      .operate(
        "split_op",
        dataform.ActionConfig.OperationConfig.create({
          name: "split_op",
          hasOutput: true,
          lakehouse: {},
        }),
      )
      .queries(["SELECT 1"]);
    splitSession.declare({ name: "split_decl", lakehouse: {} });
    splitSession
      .test("ut_split_tbl")
      .dataset({ catalog: "override_cat", namespace: "override_ns", name: "split_tbl" })
      .expect("SELECT 1 AS x");
    splitSession
      .test("ut_split_inc")
      .dataset({ catalog: "override_cat", namespace: "override_ns", name: "split_inc" })
      .expect("SELECT 1 AS x");
    const splitGraph = splitSession.compile();
    expect(splitGraph.graphErrors.compilationErrors).deep.equals([]);
    for (const action of [
      ...splitGraph.tables,
      ...splitGraph.operations,
      ...splitGraph.declarations,
      ...splitGraph.tests,
    ]) {
      expect(action.target.schema).equals("override_cat.override_ns");
      expect(asPlainObject(action.target).targetType).equals("TARGET_TYPE_LAKEHOUSE");
      expectNoTargetType(action.canonicalTarget);
    }

    const session = new Session(
      __dirname,
      dataform.ProjectConfig.create({
        defaultDatabase: "my-project",
        defaultSchema: "plain_ds",
        defaultLocation: "US",
        defaultLakehouseConfig: { catalog: "override_cat", namespace: "override_ns" },
      }),
      dataform.ProjectConfig.create({
        defaultDatabase: "my-project",
        defaultSchema: "plain_ds",
        defaultLocation: "US",
        defaultLakehouseConfig: { catalog: "ws_cat", namespace: "ws_ns" },
      }),
    );
    session.publish("lh_session_tbl", { type: "table", lakehouse: {} }).query("SELECT 1");
    session.publish("lh_session_inc", { type: "incremental", lakehouse: {} }).query("SELECT 1");
    session
      .operate(
        "lh_session_op",
        dataform.ActionConfig.OperationConfig.create({
          name: "lh_session_op",
          hasOutput: true,
          lakehouse: {},
        }),
      )
      .queries(["SELECT 1"]);
    session.declare({ name: "lh_session_decl", lakehouse: {} });
    const sessionGraph = session.compile();
    expect(sessionGraph.graphErrors.compilationErrors).deep.equals([]);
    for (const action of [
      ...sessionGraph.tables,
      ...sessionGraph.operations,
      ...sessionGraph.declarations,
    ]) {
      expect(action.canonicalTarget.schema).equals("ws_cat.ws_ns");
      expect(asPlainObject(action.canonicalTarget).targetType).equals("TARGET_TYPE_LAKEHOUSE");
      expect(action.target.schema).equals("override_cat.override_ns");
      expect(asPlainObject(action.target).targetType).equals("TARGET_TYPE_LAKEHOUSE");
    }
  });

  test("view reading a Lakehouse table and declaration has Target.targetType only on those dependencyTargets and not on itself", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
    writeDefinitionFile(
      projectDir,
      "lh_tbl.sqlx",
      `config { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1 AS id`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_decl.sqlx",
      `config { type: "declaration", lakehouse: { catalog: "cat", namespace: "ns" }, name: "ext_lh" }`,
    );
    writeDefinitionFile(
      projectDir,
      "plain_view.sqlx",
      `
config { type: "view" }
SELECT * FROM \${ref({ catalog: "cat", namespace: "ns", name: "lh_tbl" })}
UNION ALL
SELECT * FROM \${ref({ catalog: "cat", namespace: "ns", name: "ext_lh" })}
`,
    );

    const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
    expect(graph.graphErrors.compilationErrors).deep.equals([]);

    const view = graph.tables.find((t) => t.target.name === "plain_view")!;
    expectNoTargetType(view.target);
    expectNoTargetType(view.canonicalTarget);
    expect(asPlainObject(view.dependencyTargets)).deep.equals([
      {
        database: "defaultProject",
        schema: "cat.ns",
        name: "lh_tbl",
        targetType: "TARGET_TYPE_LAKEHOUSE",
      },
      {
        database: "defaultProject",
        schema: "cat.ns",
        name: "ext_lh",
        targetType: "TARGET_TYPE_LAKEHOUSE",
      },
    ]);

    const targetsByName = new Map(graph.targets.map((t) => [t.name, t]));
    expect(asPlainObject(targetsByName.get("lh_tbl")).targetType).equals("TARGET_TYPE_LAKEHOUSE");
    expect(asPlainObject(targetsByName.get("ext_lh")).targetType).equals("TARGET_TYPE_LAKEHOUSE");
    expectNoTargetType(targetsByName.get("plain_view"));
  });

  test("view reading a table in defaultDataset '.name' has no targetType anywhere in the graph", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `
defaultProject: my-project
defaultDataset: ".name"
defaultLocation: US
`,
    );
    writeDefinitionFile(projectDir, "tbl.sqlx", `config { type: "table" }\nSELECT 1 AS id`);
    writeDefinitionFile(
      projectDir,
      "vw.sqlx",
      `config { type: "view" }\nSELECT * FROM \${ref("tbl")}`,
    );

    const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
    expect(graph.graphErrors.compilationErrors).deep.equals([]);
    for (const tbl of graph.tables) {
      expectNoTargetType(tbl.target);
      expectNoTargetType(tbl.canonicalTarget);
      for (const dep of tbl.dependencyTargets || []) {
        expectNoTargetType(dep);
      }
    }
    for (const target of graph.targets) {
      expectNoTargetType(target);
    }
  });

  test("duplicate detection reports a Lakehouse action colliding with a non-Lakehouse action of the same database, schema, and name", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `
defaultProject: my-project
defaultDataset: "cat.ns"
defaultLocation: US
`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_tbl.sqlx",
      `config { type: "table", lakehouse: { catalog: "cat", namespace: "ns" }, name: "dup" }\nSELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "plain_decl.sqlx",
      `config { type: "declaration", schema: "cat.ns", name: "dup" }`,
    );

    const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
    const messages = graph.graphErrors.compilationErrors.map((e) => e.message);
    expect(messages.some((m) => m.includes("Duplicate action name detected"))).equals(true);
    expect(messages.some((m) => m.includes("Duplicate canonical target detected"))).equals(true);
    expect(graph.tables).deep.equals([]);
    expect(graph.declarations).deep.equals([]);
  });

  test("passing a Lakehouse action target object to ref() resolves without failing resolvableAsTarget", () => {
    const session = new Session(
      __dirname,
      dataform.ProjectConfig.create({
        defaultDatabase: "my-project",
        defaultSchema: "plain_ds",
        defaultLocation: "US",
      }),
    );
    const lhTable = session
      .publish("lh_src", { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } })
      .query("SELECT 1 AS id");
    session
      .publish("downstream_vw", { type: "view" })
      .query((ctx) => `SELECT * FROM ${ctx.ref(lhTable.getTarget())}`);

    const graph = session.compile();
    expect(graph.graphErrors.compilationErrors).deep.equals([]);
    const vw = graph.tables.find((t) => t.target.name === "downstream_vw")!;
    expect(vw.query).equals("SELECT * FROM `my-project.cat.ns.lh_src`");
    expect(asPlainObject(vw.dependencyTargets)).deep.equals([
      {
        database: "my-project",
        schema: "cat.ns",
        name: "lh_src",
        targetType: "TARGET_TYPE_LAKEHOUSE",
      },
    ]);
  });
});
