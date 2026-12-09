import { expect } from "chai";

import { Declaration } from "df/core/actions/declaration";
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
import { coreExecutionRequestFromPath, runMainInVm } from "df/testing/run_core";

suite("Lakehouse strict dataset naming rules", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  function expectNoTargetType(target?: dataform.ITarget | null) {
    expect(target).to.not.equal(undefined);
    expect(target).to.not.equal(null);
    expect("targetType" in asPlainObject(target)).equals(false);
  }

  const lakehouseTriggerModes = [
    {
      modeLabel: "action lakehouse block without defaultLakehouseConfig",
      extraSettings: "",
      addLakehouseAction: (projectDir: string) => {
        writeDefinitionFile(
          projectDir,
          "lh_trigger.sqlx",
          `config { type: "table", project: "lh-proj", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1`,
        );
      },
    },
    {
      modeLabel: "defaultLakehouseConfig alone without any lakehouse block",
      extraSettings: `defaultLakehouseConfig:\n  catalog: def_cat\n  namespace: def_ns\n`,
      addLakehouseAction: (_projectDir: string) => {},
    },
  ];

  const invalidDatasetNames = [
    { label: "leading dot", value: ".name" },
    { label: "trailing dot", value: "name." },
    { label: "dotted name", value: "a.b" },
    { label: "project-qualified name", value: "other-project.name" },
    { label: "hyphenated name", value: "my-dataset" },
    { label: "space in name", value: "my dataset" },
    { label: "1,025 characters", value: "a".repeat(1025) },
  ];

  const validDatasetNames = [
    { label: "standard letters", value: "dataform" },
    { label: "leading underscore", value: "_hidden" },
    { label: "mixed case and digit", value: "Mixed_Case_1" },
    { label: "1,024 characters", value: "a".repeat(1024) },
  ];

  lakehouseTriggerModes.forEach(({ modeLabel, extraSettings, addLakehouseAction }) => {
    invalidDatasetNames.forEach(({ label, value }) => {
      test(`rejects invalid defaultDataset (${label}) when project uses Lakehouse (${modeLabel}) and allows it without Lakehouse`, () => {
        const lhDir = tmpDirFixture.createNewTmpDir();
        const defaultProjectLine =
          value === "other-project.name" ? "" : "defaultProject: my-project\n";
        writeWorkflowSettingsFile(
          lhDir,
          `${defaultProjectLine}defaultDataset: "${value}"\ndefaultLocation: US\n${extraSettings}`,
        );
        addLakehouseAction(lhDir);
        writeDefinitionFile(lhDir, "t1.sqlx", `config { type: "table" }\nSELECT 1`);
        writeDefinitionFile(lhDir, "t2.sqlx", `config { type: "table" }\nSELECT 2`);

        const lhGraph = runMainInVm(coreExecutionRequestFromPath(lhDir)).compile.compiledGraph;
        expect(lhGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
          `defaultDataset ("${value}") is not a valid BigQuery dataset name in a project that uses Lakehouse. BigQuery dataset names may only contain letters, digits, and underscores, and must be 1 to 1,024 characters.`,
        ]);
        expect(lhGraph.graphErrors.compilationErrors[0].fileName).equals("workflow_settings.yaml");

        const plainDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(
          plainDir,
          `${defaultProjectLine}defaultDataset: "${value}"\ndefaultLocation: US\n`,
        );
        writeDefinitionFile(plainDir, "t1.sqlx", `config { type: "table" }\nSELECT 1`);
        const plainGraph = runMainInVm(coreExecutionRequestFromPath(plainDir)).compile
          .compiledGraph;
        expect(plainGraph.graphErrors.compilationErrors).deep.equals([]);
        expect(plainGraph.tables[0].target.schema).equals(value);
      });

      test(`rejects invalid defaultAssertionDataset (${label}) when project uses Lakehouse (${modeLabel}) and allows it without Lakehouse`, () => {
        const lhDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(
          lhDir,
          `defaultProject: my-project\ndefaultDataset: plain_ds\ndefaultAssertionDataset: "${value}"\ndefaultLocation: US\n${extraSettings}`,
        );
        addLakehouseAction(lhDir);
        writeDefinitionFile(lhDir, "a1.sqlx", `config { type: "assertion" }\nSELECT 1 WHERE FALSE`);
        writeDefinitionFile(lhDir, "a2.sqlx", `config { type: "assertion" }\nSELECT 2 WHERE FALSE`);

        const lhGraph = runMainInVm(coreExecutionRequestFromPath(lhDir)).compile.compiledGraph;
        expect(lhGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
          `defaultAssertionDataset ("${value}") is not a valid BigQuery dataset name in a project that uses Lakehouse. BigQuery dataset names may only contain letters, digits, and underscores, and must be 1 to 1,024 characters.`,
        ]);
        expect(lhGraph.graphErrors.compilationErrors[0].fileName).equals("workflow_settings.yaml");

        const plainDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(
          plainDir,
          `defaultProject: my-project\ndefaultDataset: plain_ds\ndefaultAssertionDataset: "${value}"\ndefaultLocation: US\n`,
        );
        writeDefinitionFile(
          plainDir,
          "a1.sqlx",
          `config { type: "assertion" }\nSELECT 1 WHERE FALSE`,
        );
        const plainGraph = runMainInVm(coreExecutionRequestFromPath(plainDir)).compile
          .compiledGraph;
        expect(plainGraph.graphErrors.compilationErrors).deep.equals([]);
        expect(plainGraph.assertions[0].target.schema).equals(value);
      });
    });

    validDatasetNames.forEach(({ label, value }) => {
      test(`allows valid BigQuery dataset names (${label}) for both defaults in a project that uses Lakehouse (${modeLabel})`, () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(
          projectDir,
          `defaultProject: my-project\ndefaultDataset: "${value}"\ndefaultAssertionDataset: "${value}"\ndefaultLocation: US\n${extraSettings}`,
        );
        addLakehouseAction(projectDir);
        writeDefinitionFile(projectDir, "t1.sqlx", `config { type: "table" }\nSELECT 1`);
        writeDefinitionFile(
          projectDir,
          "a1.sqlx",
          `config { type: "assertion" }\nSELECT 1 WHERE FALSE`,
        );

        const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
        expect(graph.graphErrors.compilationErrors).deep.equals([]);
      });
    });

    [
      "c.n",
      ".name",
      "other-project.dataset",
      ".INFORMATION_SCHEMA",
      "a.b.INFORMATION_SCHEMA",
    ].forEach((declSchema) => {
      test(`rejects declaration with schema "${declSchema}" and no lakehouse block when project uses Lakehouse (${modeLabel}) and allows it without Lakehouse`, () => {
        const lhDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(
          lhDir,
          `defaultProject: my-project\ndefaultDataset: plain_ds\ndefaultLocation: US\n${extraSettings}`,
        );
        addLakehouseAction(lhDir);
        writeDefinitionFile(
          lhDir,
          "bad_decl.sqlx",
          `config { type: "declaration", schema: "${declSchema}", name: "ext_tbl" }`,
        );

        const lhGraph = runMainInVm(coreExecutionRequestFromPath(lhDir)).compile.compiledGraph;
        expect(lhGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
          `Declaration dataset ("${declSchema}") cannot include '.' in a project that uses Lakehouse. Use a 'lakehouse' block to declare a Lakehouse table, or set 'project' and 'dataset' separately to reference another project.`,
        ]);
        expect(lhGraph.graphErrors.compilationErrors[0].fileName).equals(
          "definitions/bad_decl.sqlx",
        );

        const plainDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(
          plainDir,
          `defaultProject: my-project\ndefaultDataset: plain_ds\ndefaultLocation: US\n`,
        );
        writeDefinitionFile(
          plainDir,
          "ok_decl.sqlx",
          `config { type: "declaration", schema: "${declSchema}", name: "ext_tbl" }`,
        );
        const plainGraph = runMainInVm(coreExecutionRequestFromPath(plainDir)).compile
          .compiledGraph;
        expect(plainGraph.graphErrors.compilationErrors).deep.equals([]);
        expect(asPlainObject(plainGraph.declarations[0].target)).deep.equals({
          database: "my-project",
          schema: declSchema,
          name: "ext_tbl",
        });
      });
    });

    [
      "region-us.INFORMATION_SCHEMA",
      "my_dataset.INFORMATION_SCHEMA",
      "my_dataset.information_schema",
    ].forEach((infoSchema) => {
      test(`allows INFORMATION_SCHEMA declaration "${infoSchema}" in a project that uses Lakehouse (${modeLabel})`, () => {
        const lhDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(
          lhDir,
          `defaultProject: my-project\ndefaultDataset: plain_ds\ndefaultLocation: US\n${extraSettings}`,
        );
        addLakehouseAction(lhDir);
        writeDefinitionFile(
          lhDir,
          "info_decl.sqlx",
          `config { type: "declaration", schema: "${infoSchema}", name: "TABLES" }`,
        );
        writeDefinitionFile(
          lhDir,
          "consumer.sqlx",
          `config { type: "view" }\nSELECT * FROM \${ref("${infoSchema}", "TABLES")}`,
        );

        const graph = runMainInVm(coreExecutionRequestFromPath(lhDir)).compile.compiledGraph;
        expect(graph.graphErrors.compilationErrors).deep.equals([]);
        expect(asPlainObject(graph.declarations[0].target)).deep.equals({
          database: "my-project",
          schema: infoSchema,
          name: "TABLES",
        });
      });
    });
  });

  [
    { label: "catalog only", yamlConfig: `defaultLakehouseConfig:\n  catalog: def_cat\n` },
    { label: "namespace only", yamlConfig: `defaultLakehouseConfig:\n  namespace: def_ns\n` },
  ].forEach(({ label, yamlConfig }) => {
    test(`triggers strict validation when defaultLakehouseConfig sets ${label} without any lakehouse block`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `defaultProject: my-project\ndefaultDataset: ".name"\ndefaultAssertionDataset: "a.b"\ndefaultLocation: US\n${yamlConfig}`,
      );
      writeDefinitionFile(projectDir, "t1.sqlx", `config { type: "table" }\nSELECT 1`);
      writeDefinitionFile(
        projectDir,
        "decl.sqlx",
        `config { type: "declaration", schema: "ext.ds", name: "ext_tbl" }`,
      );

      const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
      expect(graph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
        `defaultDataset (".name") is not a valid BigQuery dataset name in a project that uses Lakehouse. BigQuery dataset names may only contain letters, digits, and underscores, and must be 1 to 1,024 characters.`,
        `defaultAssertionDataset ("a.b") is not a valid BigQuery dataset name in a project that uses Lakehouse. BigQuery dataset names may only contain letters, digits, and underscores, and must be 1 to 1,024 characters.`,
        `Declaration dataset ("ext.ds") cannot include '.' in a project that uses Lakehouse. Use a 'lakehouse' block to declare a Lakehouse table, or set 'project' and 'dataset' separately to reference another project.`,
      ]);
    });
  });

  test("does not trigger strict validation when defaultLakehouseConfig is empty and there are no lakehouse blocks", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `defaultProject: my-project\ndefaultDataset: ".name"\ndefaultAssertionDataset: "a.b"\ndefaultLocation: US\ndefaultLakehouseConfig: {}\n`,
    );
    writeDefinitionFile(projectDir, "t1.sqlx", `config { type: "table" }\nSELECT 1`);
    writeDefinitionFile(
      projectDir,
      "a1.sqlx",
      `config { type: "assertion" }\nSELECT 1 WHERE FALSE`,
    );
    writeDefinitionFile(
      projectDir,
      "decl.sqlx",
      `config { type: "declaration", schema: "ext.ds", name: "ext_tbl" }`,
    );

    const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
    expect(graph.graphErrors.compilationErrors).deep.equals([]);
    expectNoTargetType(graph.tables[0].target);
    expectNoTargetType(graph.assertions[0].target);
    expectNoTargetType(graph.declarations[0].target);
  });

  test("evaluates defaultDataset, defaultAssertionDataset, and datasetSuffix after compilation overrides and detects JiT Lakehouse actions", () => {
    // Invalid YAML with only defaultDataset/defaultAssertionDataset overridden -> still rejects bad datasetSuffix from YAML.
    const partialOverrideDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      partialOverrideDir,
      `defaultProject: my-project\ndefaultDataset: "my-bad-ds"\ndefaultAssertionDataset: "c.d"\ndatasetSuffix: "bad-suf"\ndefaultLocation: US\n`,
    );
    writeDefinitionFile(
      partialOverrideDir,
      "jit_lh.sqlx",
      `config { type: "table", compilation_mode: "jit", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1`,
    );
    const partialOverrideGraph = runMainInVm(
      coreExecutionRequestFromPath(
        partialOverrideDir,
        dataform.ProjectConfig.create({
          defaultSchema: "clean_ds",
          assertionSchema: "clean_assertions",
        }),
      ),
    ).compile.compiledGraph;
    expect(partialOverrideGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
      `datasetSuffix ("bad-suf") is not valid in a project that uses Lakehouse. BigQuery dataset suffixes may only contain letters, digits, and underscores, and must be at most 1,022 characters.`,
    ]);
    expect(partialOverrideGraph.graphErrors.compilationErrors[0].fileName).equals(
      "workflow_settings.yaml",
    );

    // Invalid YAML with all three overridden to valid values -> succeeds.
    const cleanOverrideGraph = runMainInVm(
      coreExecutionRequestFromPath(
        partialOverrideDir,
        dataform.ProjectConfig.create({
          defaultSchema: "clean_ds",
          assertionSchema: "clean_assertions",
          schemaSuffix: "good_suf",
        }),
      ),
    ).compile.compiledGraph;
    expect(cleanOverrideGraph.graphErrors.compilationErrors).deep.equals([]);

    // Clean YAML overridden to invalid values with JiT Lakehouse table -> fails on all three settings.
    const invalidOverrideDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      invalidOverrideDir,
      `defaultProject: my-project\ndefaultDataset: plain_ds\ndefaultAssertionDataset: plain_assertions\ndefaultLocation: US\n`,
    );
    writeDefinitionFile(
      invalidOverrideDir,
      "jit_lh.sqlx",
      `config { type: "table", compilation_mode: "jit", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1`,
    );
    const invalidGraph = runMainInVm(
      coreExecutionRequestFromPath(
        invalidOverrideDir,
        dataform.ProjectConfig.create({
          defaultSchema: "my-bad-override",
          assertionSchema: "ovr.assertions",
          schemaSuffix: "ovr-suf",
        }),
      ),
    ).compile.compiledGraph;
    expect(invalidGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
      `defaultDataset ("my-bad-override") is not a valid BigQuery dataset name in a project that uses Lakehouse. BigQuery dataset names may only contain letters, digits, and underscores, and must be 1 to 1,024 characters.`,
      `defaultAssertionDataset ("ovr.assertions") is not a valid BigQuery dataset name in a project that uses Lakehouse. BigQuery dataset names may only contain letters, digits, and underscores, and must be 1 to 1,024 characters.`,
      `datasetSuffix ("ovr-suf") is not valid in a project that uses Lakehouse. BigQuery dataset suffixes may only contain letters, digits, and underscores, and must be at most 1,022 characters.`,
    ]);

    const soloSuffixOverrideGraph = runMainInVm(
      coreExecutionRequestFromPath(
        invalidOverrideDir,
        dataform.ProjectConfig.create({
          schemaSuffix: "ovr.suf",
        }),
      ),
    ).compile.compiledGraph;
    expect(soloSuffixOverrideGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals(
      [
        `datasetSuffix ("ovr.suf") is not valid in a project that uses Lakehouse. BigQuery dataset suffixes may only contain letters, digits, and underscores, and must be at most 1,022 characters.`,
      ],
    );
    expect(soloSuffixOverrideGraph.graphErrors.compilationErrors[0].fileName).equals(
      "workflow_settings.yaml",
    );
  });

  lakehouseTriggerModes.forEach(({ modeLabel, extraSettings, addLakehouseAction }) => {
    [
      { label: "hyphenated", value: "bad-suf" },
      { label: "dotted", value: "a.b" },
      { label: "space", value: "bad suf" },
    ].forEach(({ label, value }) => {
      test(`rejects invalid datasetSuffix (${label}) in workflow_settings.yaml when project uses Lakehouse (${modeLabel}) and allows it without Lakehouse`, () => {
        const lhDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(
          lhDir,
          `defaultProject: my-project\ndefaultDataset: plain_ds\ndatasetSuffix: "${value}"\ndefaultLocation: US\n${extraSettings}`,
        );
        addLakehouseAction(lhDir);
        writeDefinitionFile(lhDir, "t1.sqlx", `config { type: "table" }\nSELECT 1`);

        const lhGraph = runMainInVm(coreExecutionRequestFromPath(lhDir)).compile.compiledGraph;
        expect(lhGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
          `datasetSuffix ("${value}") is not valid in a project that uses Lakehouse. BigQuery dataset suffixes may only contain letters, digits, and underscores, and must be at most 1,022 characters.`,
        ]);
        expect(lhGraph.graphErrors.compilationErrors[0].fileName).equals("workflow_settings.yaml");

        const plainDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(
          plainDir,
          `defaultProject: my-project\ndefaultDataset: ".name"\ndatasetSuffix: "${value}"\ndefaultLocation: US\n`,
        );
        writeDefinitionFile(plainDir, "t1.sqlx", `config { type: "table" }\nSELECT 1`);
        const plainGraph = runMainInVm(coreExecutionRequestFromPath(plainDir)).compile
          .compiledGraph;
        expect(plainGraph.graphErrors.compilationErrors).deep.equals([]);
        expect(plainGraph.tables[0].target.schema).equals(`.name_${value}`);
      });
    });

    test(`allows valid datasetSuffix, empty datasetSuffix, and unchecked projectSuffix/namePrefix in Lakehouse (${modeLabel})`, () => {
      for (const suffixLine of [`datasetSuffix: "dev_1"\n`, `datasetSuffix: ""\n`, ""]) {
        const projectDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(
          projectDir,
          `defaultProject: my-project\ndefaultDataset: plain_ds\n${suffixLine}projectSuffix: "bad-proj"\nnamePrefix: "bad-pref"\ndefaultLocation: US\n${extraSettings}`,
        );
        addLakehouseAction(projectDir);
        writeDefinitionFile(projectDir, "t1.sqlx", `config { type: "table" }\nSELECT 1`);

        const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
        expect(graph.graphErrors.compilationErrors).deep.equals([]);
      }
    });
  });

  test("rejects dotted declaration in definitions/actions.yaml and attributes the error to actions.yaml while preserving compiled fileName", () => {
    const lhDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      lhDir,
      `defaultProject: my-project\ndefaultDataset: plain_ds\ndefaultLocation: US\n`,
    );
    writeDefinitionFile(
      lhDir,
      "lh_tbl.sqlx",
      `config { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1`,
    );
    writeDefinitionFile(
      lhDir,
      "actions.yaml",
      `actions:\n  - declaration:\n      name: ext_tbl\n      dataset: ext.ds\n`,
    );
    const lhGraph = runMainInVm(coreExecutionRequestFromPath(lhDir)).compile.compiledGraph;
    expect(lhGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
      `Declaration dataset ("ext.ds") cannot include '.' in a project that uses Lakehouse. Use a 'lakehouse' block to declare a Lakehouse table, or set 'project' and 'dataset' separately to reference another project.`,
    ]);
    expect(lhGraph.graphErrors.compilationErrors[0].fileName).equals("definitions/actions.yaml");

    const plainDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      plainDir,
      `defaultProject: my-project\ndefaultDataset: plain_ds\ndefaultLocation: US\n`,
    );
    writeDefinitionFile(
      plainDir,
      "actions.yaml",
      `actions:\n  - declaration:\n      name: ext_tbl\n      dataset: ext.ds\n`,
    );
    const plainGraph = runMainInVm(coreExecutionRequestFromPath(plainDir)).compile.compiledGraph;
    expect(plainGraph.graphErrors.compilationErrors).deep.equals([]);
    expect("fileName" in asPlainObject(plainGraph.declarations[0])).equals(false);

    const validLhDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      validLhDir,
      `defaultProject: my-project\ndefaultDataset: plain_ds\ndefaultLocation: US\n`,
    );
    writeDefinitionFile(
      validLhDir,
      "lh_tbl.sqlx",
      `config { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1`,
    );
    writeDefinitionFile(
      validLhDir,
      "actions.yaml",
      `actions:\n  - declaration:\n      name: ext_tbl\n      dataset: ext_ds\n`,
    );
    const validLhGraph = runMainInVm(coreExecutionRequestFromPath(validLhDir)).compile
      .compiledGraph;
    expect(validLhGraph.graphErrors.compilationErrors).deep.equals([]);
    expect("fileName" in asPlainObject(validLhGraph.declarations[0])).equals(false);
  });

  test("rejects dotted declaration via JavaScript declare() and attributes the error to the JS file", () => {
    const lhDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      lhDir,
      `defaultProject: my-project\ndefaultDataset: plain_ds\ndefaultLocation: US\n`,
    );
    writeDefinitionFile(
      lhDir,
      "lh_tbl.sqlx",
      `config { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1`,
    );
    writeDefinitionFile(lhDir, "decls.js", `declare({ dataset: "ext.ds", name: "ext_tbl" });\n`);
    const lhGraph = runMainInVm(coreExecutionRequestFromPath(lhDir)).compile.compiledGraph;
    expect(lhGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
      `Declaration dataset ("ext.ds") cannot include '.' in a project that uses Lakehouse. Use a 'lakehouse' block to declare a Lakehouse table, or set 'project' and 'dataset' separately to reference another project.`,
    ]);
    expect(lhGraph.graphErrors.compilationErrors[0].fileName).equals("definitions/decls.js");

    const plainDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      plainDir,
      `defaultProject: my-project\ndefaultDataset: plain_ds\ndefaultLocation: US\n`,
    );
    writeDefinitionFile(plainDir, "decls.js", `declare({ dataset: "ext.ds", name: "ext_tbl" });\n`);
    const plainGraph = runMainInVm(coreExecutionRequestFromPath(plainDir)).compile.compiledGraph;
    expect(plainGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(plainGraph.declarations[0].target)).deep.equals({
      database: "my-project",
      schema: "ext.ds",
      name: "ext_tbl",
    });
  });

  test("allows a Lakehouse project with defaultDataset omitted and a non-incremental Lakehouse table", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, `defaultProject: my-project\ndefaultLocation: US\n`);
    writeDefinitionFile(
      projectDir,
      "lh_tbl.sqlx",
      `config { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1`,
    );

    const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
    expect(graph.graphErrors.compilationErrors).deep.equals([]);
    expect(graph.tables[0].target.targetType).equals(dataform.TargetType.TARGET_TYPE_LAKEHOUSE);
  });

  test("falls back to workflow_settings.yaml when a Declaration without a file name fails outside VM", () => {
    const projectConfig = dataform.ProjectConfig.create({
      defaultDatabase: "my-project",
      defaultSchema: "plain_ds",
      defaultLakehouseConfig: { catalog: "cat", namespace: "ns" },
    });
    const session = new Session("/tmp/nonexistent-project", projectConfig, projectConfig);
    session.actions.push(new Declaration(session, { dataset: "ext.ds", name: "ext_tbl" }));

    const graph = session.compile();
    expect(graph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
      `Declaration dataset ("ext.ds") cannot include '.' in a project that uses Lakehouse. Use a 'lakehouse' block to declare a Lakehouse table, or set 'project' and 'dataset' separately to reference another project.`,
    ]);
    expect(graph.graphErrors.compilationErrors[0].fileName).equals("workflow_settings.yaml");
  });

  test("compiles a mixed Lakehouse project that follows the rule with TARGET_TYPE_LAKEHOUSE marks only on Lakehouse actions", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `defaultProject: my-project\ndefaultDataset: plain_ds\ndefaultAssertionDataset: plain_assertions\ndefaultLocation: US\n`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_tbl.sqlx",
      `config { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT * FROM \${ref({ catalog: "cat", namespace: "ns", name: "lh_decl" })}`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_decl.sqlx",
      `config { type: "declaration", name: "lh_decl", lakehouse: { catalog: "cat", namespace: "ns" } }`,
    );
    writeDefinitionFile(projectDir, "plain_tbl_1.sqlx", `config { type: "table" }\nSELECT 1 AS id`);
    writeDefinitionFile(
      projectDir,
      "plain_tbl_2.sqlx",
      `config { type: "table" }\nSELECT * FROM \${ref("plain_tbl_1")}`,
    );
    writeDefinitionFile(
      projectDir,
      "plain_decl.sqlx",
      `config { type: "declaration", name: "plain_decl", schema: "raw_ds" }`,
    );
    writeDefinitionFile(
      projectDir,
      "plain_vw.sqlx",
      `config { type: "view" }\nSELECT * FROM \${ref({ catalog: "cat", namespace: "ns", name: "lh_tbl" })}`,
    );
    writeDefinitionFile(
      projectDir,
      "plain_assert.sqlx",
      `config { type: "assertion" }\nSELECT * FROM \${ref("plain_vw")} WHERE FALSE`,
    );

    const graph = runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
    expect(graph.graphErrors.compilationErrors).deep.equals([]);

    const markedTables = graph.tables.filter(
      (t) => t.target?.targetType === dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
    );
    const unmarkedTables = graph.tables.filter(
      (t) => t.target?.targetType !== dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
    );
    expect(markedTables.map((t) => t.target.name)).deep.equals(["lh_tbl"]);
    expect(unmarkedTables.map((t) => t.target.name).sort()).deep.equals([
      "plain_tbl_1",
      "plain_tbl_2",
      "plain_vw",
    ]);
    unmarkedTables.forEach((t) => expectNoTargetType(t.target));

    const markedDecls = graph.declarations.filter(
      (d) => d.target?.targetType === dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
    );
    const unmarkedDecls = graph.declarations.filter(
      (d) => d.target?.targetType !== dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
    );
    expect(markedDecls.map((d) => d.target.name)).deep.equals(["lh_decl"]);
    expect(unmarkedDecls.map((d) => d.target.name)).deep.equals(["plain_decl"]);
    unmarkedDecls.forEach((d) => expectNoTargetType(d.target));
  });

  test("validates datasetSuffix max length (1,022) and combined suffixed defaultDataset / defaultAssertionDataset max length (1,024) in Lakehouse", () => {
    const baseSettings = `defaultProject: my-project\ndefaultLocation: US\ndefaultLakehouseConfig:\n  catalog: def_cat\n  namespace: def_ns\n`;

    // defaultDataset of 1,020 chars + datasetSuffix "dev" = 1,024 chars -> allowed.
    const okDefaultDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      okDefaultDir,
      `${baseSettings}defaultDataset: "${"a".repeat(1020)}"\ndatasetSuffix: "dev"\n`,
    );
    writeDefinitionFile(okDefaultDir, "t1.sqlx", `config { type: "table" }\nSELECT 1`);
    expect(
      runMainInVm(coreExecutionRequestFromPath(okDefaultDir)).compile.compiledGraph.graphErrors
        .compilationErrors,
    ).deep.equals([]);

    // defaultDataset of 1,021 chars + datasetSuffix "dev" = 1,025 chars -> 1 error for defaultDataset.
    const badDefaultDir = tmpDirFixture.createNewTmpDir();
    const dataset1021 = "a".repeat(1021);
    writeWorkflowSettingsFile(
      badDefaultDir,
      `${baseSettings}defaultDataset: "${dataset1021}"\ndatasetSuffix: "dev"\n`,
    );
    writeDefinitionFile(badDefaultDir, "t1.sqlx", `config { type: "table" }\nSELECT 1`);
    const badDefaultGraph = runMainInVm(coreExecutionRequestFromPath(badDefaultDir)).compile
      .compiledGraph;
    expect(badDefaultGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
      `defaultDataset with datasetSuffix ("${dataset1021}_dev") is not a valid BigQuery dataset name in a project that uses Lakehouse. BigQuery dataset names must be 1 to 1,024 characters.`,
    ]);
    expect(badDefaultGraph.graphErrors.compilationErrors[0].fileName).equals(
      "workflow_settings.yaml",
    );

    // defaultAssertionDataset of 1,020 chars + datasetSuffix "dev" = 1,024 chars -> allowed.
    const okAssertDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      okAssertDir,
      `${baseSettings}defaultDataset: "plain_ds"\ndefaultAssertionDataset: "${"a".repeat(1020)}"\ndatasetSuffix: "dev"\n`,
    );
    writeDefinitionFile(
      okAssertDir,
      "a1.sqlx",
      `config { type: "assertion" }\nSELECT 1 WHERE FALSE`,
    );
    expect(
      runMainInVm(coreExecutionRequestFromPath(okAssertDir)).compile.compiledGraph.graphErrors
        .compilationErrors,
    ).deep.equals([]);

    // defaultAssertionDataset of 1,021 chars + datasetSuffix "dev" = 1,025 chars -> 1 error for defaultAssertionDataset.
    const badAssertDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      badAssertDir,
      `${baseSettings}defaultDataset: "plain_ds"\ndefaultAssertionDataset: "${dataset1021}"\ndatasetSuffix: "dev"\n`,
    );
    writeDefinitionFile(
      badAssertDir,
      "a1.sqlx",
      `config { type: "assertion" }\nSELECT 1 WHERE FALSE`,
    );
    const badAssertGraph = runMainInVm(coreExecutionRequestFromPath(badAssertDir)).compile
      .compiledGraph;
    expect(badAssertGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
      `defaultAssertionDataset with datasetSuffix ("${dataset1021}_dev") is not a valid BigQuery dataset name in a project that uses Lakehouse. BigQuery dataset names must be 1 to 1,024 characters.`,
    ]);
    expect(badAssertGraph.graphErrors.compilationErrors[0].fileName).equals(
      "workflow_settings.yaml",
    );

    // datasetSuffix of 1,022 chars with defaultDataset "d" and no defaultAssertionDataset -> allowed.
    const okSuffixDir = tmpDirFixture.createNewTmpDir();
    const suffix1022 = "s".repeat(1022);
    writeWorkflowSettingsFile(
      okSuffixDir,
      `defaultProject: my-project\ndefaultDataset: "d"\ndatasetSuffix: "${suffix1022}"\ndefaultLocation: US\n`,
    );
    writeDefinitionFile(
      okSuffixDir,
      "lh_tbl.sqlx",
      `config { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1`,
    );
    expect(
      runMainInVm(coreExecutionRequestFromPath(okSuffixDir)).compile.compiledGraph.graphErrors
        .compilationErrors,
    ).deep.equals([]);

    // datasetSuffix of 1,023 chars -> 1 error for datasetSuffix only, none for suffixed dataset names.
    const badSuffixDir = tmpDirFixture.createNewTmpDir();
    const suffix1023 = "s".repeat(1023);
    writeWorkflowSettingsFile(
      badSuffixDir,
      `defaultProject: my-project\ndefaultDataset: "d"\ndatasetSuffix: "${suffix1023}"\ndefaultLocation: US\n`,
    );
    writeDefinitionFile(
      badSuffixDir,
      "lh_tbl.sqlx",
      `config { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } }\nSELECT 1`,
    );
    const badSuffixGraph = runMainInVm(coreExecutionRequestFromPath(badSuffixDir)).compile
      .compiledGraph;
    expect(badSuffixGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
      `datasetSuffix ("${suffix1023}") is not valid in a project that uses Lakehouse. BigQuery dataset suffixes may only contain letters, digits, and underscores, and must be at most 1,022 characters.`,
    ]);
    expect(badSuffixGraph.graphErrors.compilationErrors[0].fileName).equals(
      "workflow_settings.yaml",
    );

    // Suffix via compilation override pushing defaultDataset past 1,024 chars -> fails on suffixed length.
    const overrideDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(overrideDir, `${baseSettings}defaultDataset: "${dataset1021}"\n`);
    writeDefinitionFile(overrideDir, "t1.sqlx", `config { type: "table" }\nSELECT 1`);
    const overrideGraph = runMainInVm(
      coreExecutionRequestFromPath(
        overrideDir,
        dataform.ProjectConfig.create({ schemaSuffix: "dev" }),
      ),
    ).compile.compiledGraph;
    expect(overrideGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
      `defaultDataset with datasetSuffix ("${dataset1021}_dev") is not a valid BigQuery dataset name in a project that uses Lakehouse. BigQuery dataset names must be 1 to 1,024 characters.`,
    ]);
    expect(overrideGraph.graphErrors.compilationErrors[0].fileName).equals(
      "workflow_settings.yaml",
    );

    // Default dataset invalid on its own + valid suffix that would also exceed 1,024 -> only defaultDataset error.
    const invalidBaseDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      invalidBaseDir,
      `${baseSettings}defaultDataset: "my-dataset"\ndatasetSuffix: "${"s".repeat(1020)}"\n`,
    );
    writeDefinitionFile(invalidBaseDir, "t1.sqlx", `config { type: "table" }\nSELECT 1`);
    const invalidBaseGraph = runMainInVm(coreExecutionRequestFromPath(invalidBaseDir)).compile
      .compiledGraph;
    expect(invalidBaseGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
      `defaultDataset ("my-dataset") is not a valid BigQuery dataset name in a project that uses Lakehouse. BigQuery dataset names may only contain letters, digits, and underscores, and must be 1 to 1,024 characters.`,
    ]);

    // Without Lakehouse -> suffixed name over 1,024 chars compiles without error with <dataset>_<suffix>.
    const plainDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      plainDir,
      `defaultProject: my-project\ndefaultDataset: "${dataset1021}"\ndefaultAssertionDataset: "${dataset1021}"\ndatasetSuffix: "dev"\ndefaultLocation: US\n`,
    );
    writeDefinitionFile(plainDir, "t1.sqlx", `config { type: "table" }\nSELECT 1`);
    writeDefinitionFile(plainDir, "a1.sqlx", `config { type: "assertion" }\nSELECT 1 WHERE FALSE`);
    const plainGraph = runMainInVm(coreExecutionRequestFromPath(plainDir)).compile.compiledGraph;
    expect(plainGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(plainGraph.tables[0].target.schema).equals(`${dataset1021}_dev`);
    expect(plainGraph.assertions[0].target.schema).equals(`${dataset1021}_dev`);
  });

  test('rejects declaration with dataset "my dataset.INFORMATION_SCHEMA" in Lakehouse and allows it without Lakehouse', () => {
    const infoDataset = "my dataset.INFORMATION_SCHEMA";

    const lhDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      lhDir,
      `defaultProject: my-project\ndefaultDataset: plain_ds\ndefaultLocation: US\ndefaultLakehouseConfig:\n  catalog: def_cat\n  namespace: def_ns\n`,
    );
    writeDefinitionFile(
      lhDir,
      "bad_info_decl.sqlx",
      `config { type: "declaration", schema: "${infoDataset}", name: "TABLES" }`,
    );
    const lhGraph = runMainInVm(coreExecutionRequestFromPath(lhDir)).compile.compiledGraph;
    expect(lhGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
      `Declaration dataset ("${infoDataset}") cannot include '.' in a project that uses Lakehouse. Use a 'lakehouse' block to declare a Lakehouse table, or set 'project' and 'dataset' separately to reference another project.`,
    ]);
    expect(lhGraph.graphErrors.compilationErrors[0].fileName).equals(
      "definitions/bad_info_decl.sqlx",
    );

    const plainDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      plainDir,
      `defaultProject: my-project\ndefaultDataset: plain_ds\ndefaultLocation: US\n`,
    );
    writeDefinitionFile(
      plainDir,
      "ok_info_decl.sqlx",
      `config { type: "declaration", schema: "${infoDataset}", name: "TABLES" }`,
    );
    const plainGraph = runMainInVm(coreExecutionRequestFromPath(plainDir)).compile.compiledGraph;
    expect(plainGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(plainGraph.declarations[0].target)).deep.equals({
      database: "my-project",
      schema: infoDataset,
      name: "TABLES",
    });
  });
});
