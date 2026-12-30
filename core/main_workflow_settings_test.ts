import { expect } from "chai";
import * as fs from "fs-extra";
import * as path from "path";

import { version } from "df/core/version";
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
  VALID_DATAFORM_JSON,
  VALID_WORKFLOW_SETTINGS_YAML,
} from "df/testing/run_core";

suite("workflow settings", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);
  test("strict config validation is enabled from workflow settings", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      VALID_WORKFLOW_SETTINGS_YAML + "\nstrictConfigValidation: true\n",
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(result.compile.compiledGraph.projectConfig.strictConfigValidation).to.equal(true);
  });

  test(`valid workflow_settings.yaml is present`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.projectConfig)).deep.equals(
      asPlainObject({
        warehouse: "bigquery",
        defaultDatabase: "defaultProject",
        defaultSchema: "defaultDataset",
        defaultLocation: "US",
      }),
    );
  });

  // dataform.json for workflow settings is deprecated, but still currently supported.
  test(`a valid dataform.json is present`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "dataform.json"), VALID_DATAFORM_JSON);

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.projectConfig)).deep.equals(
      asPlainObject({
        defaultDatabase: "defaultProject",
        defaultLocation: "US",
        defaultSchema: "defaultDataset",
      }),
    );
  });

  test(`fails when no workflow settings file is present`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();

    expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
      "Failed to resolve workflow_settings.yaml",
    );
  });

  test(`fails when both workflow settings and dataform.json files are present`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "dataform.json"), VALID_DATAFORM_JSON);
    writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);

    expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
      "dataform.json has been deprecated and cannot be defined alongside workflow_settings.yaml",
    );
  });

  test(`fails when workflow_settings.yaml cannot be represented in JSON format`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, "&*19132sdS:asd:");

    expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
      "workflow_settings.yaml is invalid",
    );
  });

  test(`fails when workflow settings fails to be parsed`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `
someKey: and an extra: colon
`,
    );

    expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
      "workflow_settings.yaml is not a valid YAML file: YAMLException: bad indentation",
    );
  });

  test(`fails when dataform.json is an invalid json file`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "dataform.json"), '{keyWithNoQuotes: "validValue"}');

    expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
      "Expected property name or '}' in JSON at position 1 (line 1 column 2)",
    );
  });

  test(`fails when a valid workflow_settings.yaml contains unknown fields`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, "notAProjectConfigField: value");

    expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
      `Workflow settings error: Unexpected property "notAProjectConfigField", or property value type of "string" is incorrect. See https://dataform-co.github.io/dataform/docs/reference/configs#dataform-WorkflowSettings for allowed properties.`,
    );
  });

  test(`fails when a valid workflow_settings.yaml base level is an array`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, "- someArrayEntry");

    expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
      "Expected a top-level object, but found an array",
    );
  });

  test(`fails when a valid dataform.json contains unknown fields`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "dataform.json"), `{"notAProjectConfigField": "value"}`);

    expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
      `Dataform json error: Unexpected property "notAProjectConfigField", or property value type of "string" is incorrect.`,
    );
  });

  test(`does not fail when defaultLocation is not present in workflow_settings.yaml`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `
dataformCoreVersion: ${version}
defaultProject: project`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.projectConfig)).deep.equals(
      asPlainObject({
        warehouse: "bigquery",
        defaultDatabase: "project",
      }),
    );
  });

  suite("lineage settings", () => {
    function compiledLineageEnabled(lineageYaml: string): boolean | null | undefined {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `
dataformCoreVersion: ${version}
defaultProject: project
${lineageYaml}`,
      );
      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));
      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      return result.compile.compiledGraph.projectConfig.lineageEnabled;
    }

    test(`lineage.enabled: false compiles to lineageEnabled false`, () => {
      expect(compiledLineageEnabled("lineage:\n  enabled: false")).equals(false);
    });

    test(`lineage.enabled: true compiles to lineageEnabled true`, () => {
      expect(compiledLineageEnabled("lineage:\n  enabled: true")).equals(true);
    });

    test(`an empty lineage block leaves lineageEnabled unset`, () => {
      expect(compiledLineageEnabled("lineage: {}")).equals(null);
    });
  });

  test(`workflow settings and project config overrides are merged and applied within SQLX files`, () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `
defaultProject: defaultProject
defaultDataset: defaultDataset
defaultLocation: locationInWorkflowSettings
vars:
  selectVar: selectVal
`,
    );
    writeDefinitionFile(
      projectDir,
      "file.sqlx",
      `
config {
  type: "table",
  database: dataform.projectConfig.vars.projectVar,
}
select 1 AS \${dataform.projectConfig.vars.selectVar}`,
    );
    const coreExecutionRequest = dataform.CoreExecutionRequest.create({
      compile: {
        compileConfig: {
          projectDir,
          filePaths: ["definitions/file.sqlx"],
          projectConfigOverride: {
            defaultLocation: "locationInOverride",
            vars: {
              projectVar: "projectVal",
            },
          },
        },
      },
    });

    const result = runMainInVm(coreExecutionRequest);

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph)).deep.equals(
      asPlainObject({
        dataformCoreVersion: version,
        graphErrors: {},
        jitData: {},
        projectConfig: {
          defaultDatabase: "defaultProject",
          defaultSchema: "defaultDataset",
          defaultLocation: "locationInOverride",
          vars: {
            projectVar: "projectVal",
            selectVar: "selectVal",
          },
          warehouse: "bigquery",
        },
        tables: [
          {
            canonicalTarget: {
              database: "projectVal",
              name: "file",
              schema: "defaultDataset",
            },
            enumType: "TABLE",
            fileName: "definitions/file.sqlx",
            hermeticity: "NON_HERMETIC",
            query: "\n\nselect 1 AS selectVal",
            target: {
              database: "projectVal",
              name: "file",
              schema: "defaultDataset",
            },
            type: "table",
          },
        ],
        targets: [
          {
            database: "projectVal",
            name: "file",
            schema: "defaultDataset",
          },
        ],
      }),
    );
  });

  suite("dataform core version", () => {
    test(`main fails when the workflow settings version is not the installed current version`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `
dataformCoreVersion: 1.0.0
defaultProject: dataform`,
      );

      expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
        `Version mismatch: workflow settings specifies version 1.0.0, but ${version} was found`,
      );
    });

    test(`main succeeds when workflow settings contains the matching version`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `
dataformCoreVersion: ${version}
defaultProject: project
defaultLocation: US`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.projectConfig)).deep.equals(
        asPlainObject({
          warehouse: "bigquery",
          defaultDatabase: "project",
          defaultLocation: "US",
        }),
      );
    });
  });

  suite("variables", () => {
    test(`variables in workflow_settings.yaml must be strings`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `
vars:
  intValue: 1
  strValue: "str"`,
      );

      expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
        "Custom variables defined in workflow settings can only be strings.",
      );
    });

    test(`variables in dataform.json must be strings`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "dataform.json"),
        `{"vars": { "intVar": 1, "strVar": "str" } }`,
      );

      expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
        "Custom variables defined in workflow settings can only be strings.",
      );
    });

    test(`variables can be referenced in SQLX`, () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `
defaultDataset: "defaultDataset"
defaultLocation: "us"
vars:
  descriptionVar: descriptionValue
  columnVar: columnValue`,
      );
      writeDefinitionFile(
        projectDir,
        "file.sqlx",
        `
config {
  type: "table",
  database: dataform.projectConfig.vars.databaseVar,
  schema: "tableSchema",
  description: dataform.projectConfig.vars.descriptionVar,
  assertions: {
    nonNull: [dataform.projectConfig.vars.columnVar],
  }
}
select 1 AS \${dataform.projectConfig.vars.columnVar}`,
      );
      const coreExecutionRequest = dataform.CoreExecutionRequest.create({
        compile: {
          compileConfig: {
            projectDir,
            filePaths: ["definitions/file.sqlx"],
            projectConfigOverride: {
              vars: {
                databaseVar: "databaseVal",
              },
            },
          },
        },
      });

      const result = runMainInVm(coreExecutionRequest);

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph)).deep.equals(
        asPlainObject({
          assertions: [
            {
              canonicalTarget: {
                database: "databaseVal",
                name: "tableSchema_file_assertions_rowConditions",
                schema: "tableSchema",
              },
              dependencyTargets: [
                {
                  database: "databaseVal",
                  name: "file",
                  schema: "tableSchema",
                },
              ],
              fileName: "definitions/file.sqlx",
              parentAction: {
                database: "databaseVal",
                name: "file",
                schema: "tableSchema",
              },
              query:
                "\nSELECT\n  'columnValue IS NOT NULL' AS failing_row_condition,\n  *\nFROM `databaseVal.tableSchema.file`\nWHERE NOT (columnValue IS NOT NULL)\n",
              target: {
                database: "databaseVal",
                name: "tableSchema_file_assertions_rowConditions",
                schema: "tableSchema",
              },
            },
          ],
          dataformCoreVersion: version,
          graphErrors: {},
          jitData: {},
          projectConfig: {
            defaultSchema: "defaultDataset",
            defaultLocation: "us",
            vars: {
              databaseVar: "databaseVal",
              descriptionVar: "descriptionValue",
              columnVar: "columnValue",
            },
            warehouse: "bigquery",
          },
          tables: [
            {
              actionDescriptor: {
                description: "descriptionValue",
              },
              canonicalTarget: {
                database: "databaseVal",
                name: "file",
                schema: "tableSchema",
              },
              enumType: "TABLE",
              fileName: "definitions/file.sqlx",
              query: "\n\nselect 1 AS columnValue",
              target: {
                database: "databaseVal",
                name: "file",
                schema: "tableSchema",
              },
              type: "table",
              hermeticity: "NON_HERMETIC",
            },
          ],
          targets: [
            {
              database: "databaseVal",
              name: "file",
              schema: "tableSchema",
            },
            {
              database: "databaseVal",
              name: "tableSchema_file_assertions_rowConditions",
              schema: "tableSchema",
            },
          ],
        }),
      );
    });
  });

  suite("defaultJobLabels", () => {
    test("valid defaultJobLabels in workflow_settings.yaml", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `
defaultProject: defaultProject
defaultDataset: defaultDataset
defaultLocation: US
defaultJobLabels:
  env: prod
  cost-center: analytics_1
  empty-val: ""
`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.projectConfig)).deep.equals(
        asPlainObject({
          warehouse: "bigquery",
          defaultDatabase: "defaultProject",
          defaultSchema: "defaultDataset",
          defaultLocation: "US",
          defaultJobLabels: {
            env: "prod",
            "cost-center": "analytics_1",
            "empty-val": "",
          },
        }),
      );
    });

    test("valid defaultJobLabels in dataform.json", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "dataform.json"),
        JSON.stringify({
          defaultDatabase: "defaultProject",
          defaultSchema: "defaultDataset",
          defaultLocation: "US",
          defaultJobLabels: {
            env: "staging",
            team: "data_eng",
          },
        }),
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.projectConfig)).deep.equals(
        asPlainObject({
          defaultDatabase: "defaultProject",
          defaultSchema: "defaultDataset",
          defaultLocation: "US",
          defaultJobLabels: {
            env: "staging",
            team: "data_eng",
          },
        }),
      );
    });

    test("defaultJobLabels in workflow_settings.yaml coerces numbers and booleans to strings", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `
defaultProject: defaultProject
defaultLocation: US
defaultJobLabels:
  int_label: 1
  bool_label: true
`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(
        asPlainObject(result.compile.compiledGraph.projectConfig.defaultJobLabels),
      ).deep.equals({
        int_label: "1",
        bool_label: "true",
      });
    });

    test("defaultJobLabels in dataform.json coerces numbers and booleans to strings", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "dataform.json"),
        `{"defaultDatabase": "defaultProject", "defaultLocation": "US", "defaultJobLabels": { "int_label": 1, "bool_label": false } }`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(
        asPlainObject(result.compile.compiledGraph.projectConfig.defaultJobLabels),
      ).deep.equals({
        int_label: "1",
        bool_label: "false",
      });
    });

    [
      {
        key: "dataform_internal",
        expectedMessage:
          'Invalid job label key "dataform_internal" in defaultJobLabels: key cannot start with reserved prefix "dataform_".',
      },
      {
        key: "origin",
        expectedMessage:
          'Invalid job label key "origin" in defaultJobLabels: "origin" is a reserved label key.',
      },
      {
        key: "InvalidKey",
        expectedMessage:
          'Invalid job label key "InvalidKey" in defaultJobLabels: keys must start with a lowercase ASCII letter and contain only lowercase ASCII letters, numbers, underscores, and hyphens.',
      },
    ].forEach(({ key, expectedMessage }) => {
      test(`defaultJobLabels fails on reserved or invalid key "${key}"`, () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(
          projectDir,
          `
defaultProject: defaultProject
defaultJobLabels:
  ${key}: val
`,
        );

        expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
          expectedMessage,
        );
      });
    });

    test("defaultJobLabels merges with projectConfigOverride", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `
defaultProject: defaultProject
defaultLocation: US
defaultJobLabels:
  env: dev
  team: core
`,
      );
      const coreExecutionRequest = dataform.CoreExecutionRequest.create({
        compile: {
          compileConfig: {
            projectDir,
            projectConfigOverride: {
              defaultJobLabels: {
                env: "prod",
                cost_center: "123",
              },
            },
          },
        },
      });

      const result = runMainInVm(coreExecutionRequest);

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(
        asPlainObject(result.compile.compiledGraph.projectConfig.defaultJobLabels),
      ).deep.equals({
        env: "prod",
        team: "core",
        cost_center: "123",
      });
    });

    test("defaultJobLabels fails when projectConfigOverride has invalid labels", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(
        projectDir,
        `
defaultProject: defaultProject
defaultLocation: US
`,
      );
      const coreExecutionRequest = dataform.CoreExecutionRequest.create({
        compile: {
          compileConfig: {
            projectDir,
            projectConfigOverride: {
              defaultJobLabels: {
                "goog-reserved": "val",
              },
            },
          },
        },
      });

      expect(() => runMainInVm(coreExecutionRequest)).to.throw(
        'Invalid job label key "goog-reserved" in defaultJobLabels: key cannot start with reserved prefix "goog-".',
      );
    });
  });

  test("preserves unquoted dates and YAML 1.1 boolean words as strings in workflow_settings.yaml vars", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `
defaultProject: defaultProject
defaultDataset: defaultDataset
defaultLocation: US
vars:
  startDate: 2024-01-15
  country: NO
  flagWord: yes
`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.projectConfig.vars)).deep.equals({
      startDate: "2024-01-15",
      country: "NO",
      flagWord: "yes",
    });
  });

  test("fails with invalid error for empty or comment-only workflow_settings.yaml", () => {
    for (const content of ["", "# comment only\n"]) {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(projectDir, content);

      expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
        "workflow_settings.yaml is invalid",
      );
    }
  });
});
