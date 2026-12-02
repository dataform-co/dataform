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

suite("Lakehouse table options", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  const setupFiles = (
    projectDir: string,
    filename: string,
    fileContents: string,
    wsContent: string = VALID_WORKFLOW_SETTINGS_YAML,
  ) => {
    writeWorkflowSettingsFile(projectDir, wsContent);
    writeDefinitionFile(projectDir, filename, fileContents);
  };

  const CUSTOM_WORKFLOW_SETTINGS_WITH_LAKEHOUSE_DEFAULTS = `
defaultProject: "defaultProject"
defaultDataset: "defaultDataset"
defaultLocation: "us-central1"
defaultLakehouseConfig:
  catalog: "ws_default_catalog"
  namespace: "ws_default_namespace"
`;

  const testCases = [
    {
      testName: "with explicit catalog and namespace",
      configBlock: `
        name: "table1",
        lakehouse: {
          catalog: "my_catalog",
          namespace: "my_namespace",
        }`,
      expected: {
        target: {
          name: "table1",
          schema: "my_catalog.my_namespace",
          database: "project",
          isLakehouse: true,
        },
        canonicalTarget: {
          name: "table1",
          schema: "my_catalog.my_namespace",
          database: "project",
          isLakehouse: true,
        },
      },
      expectError: false,
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName:
        "uses default catalog and namespace from workflow_settings.yaml when lakehouse is empty",
      wsContent: CUSTOM_WORKFLOW_SETTINGS_WITH_LAKEHOUSE_DEFAULTS,
      configBlock: `
        name: "table_ws_all",
        lakehouse: {}`,
      expected: {
        target: {
          name: "table_ws_all",
          schema: "ws_default_catalog.ws_default_namespace",
          database: "project",
          isLakehouse: true,
        },
        canonicalTarget: {
          name: "table_ws_all",
          schema: "ws_default_catalog.ws_default_namespace",
          database: "project",
          isLakehouse: true,
        },
      },
      expectError: false,
    },
    {
      testName: "uses default catalog from workflow_settings.yaml when only namespace is set",
      wsContent: CUSTOM_WORKFLOW_SETTINGS_WITH_LAKEHOUSE_DEFAULTS,
      configBlock: `
        name: "table_ws_cat",
        lakehouse: {
          namespace: "custom_ns",
        }`,
      expected: {
        target: {
          name: "table_ws_cat",
          schema: "ws_default_catalog.custom_ns",
          database: "project",
          isLakehouse: true,
        },
        canonicalTarget: {
          name: "table_ws_cat",
          schema: "ws_default_catalog.custom_ns",
          database: "project",
          isLakehouse: true,
        },
      },
      expectError: false,
    },
    {
      testName: "uses default namespace from workflow_settings.yaml when only catalog is set",
      wsContent: CUSTOM_WORKFLOW_SETTINGS_WITH_LAKEHOUSE_DEFAULTS,
      configBlock: `
        name: "table_ws_ns",
        lakehouse: {
          catalog: "custom_cat",
        }`,
      expected: {
        target: {
          name: "table_ws_ns",
          schema: "custom_cat.ws_default_namespace",
          database: "project",
          isLakehouse: true,
        },
        canonicalTarget: {
          name: "table_ws_ns",
          schema: "custom_cat.ws_default_namespace",
          database: "project",
          isLakehouse: true,
        },
      },
      expectError: false,
    },
    {
      testName: "action lakehouse values override workflow_settings.yaml defaults",
      wsContent: CUSTOM_WORKFLOW_SETTINGS_WITH_LAKEHOUSE_DEFAULTS,
      configBlock: `
        name: "table_override",
        lakehouse: {
          catalog: "override_cat",
          namespace: "override_ns",
        }`,
      expected: {
        target: {
          name: "table_override",
          schema: "override_cat.override_ns",
          database: "project",
          isLakehouse: true,
        },
        canonicalTarget: {
          name: "table_override",
          schema: "override_cat.override_ns",
          database: "project",
          isLakehouse: true,
        },
      },
      expectError: false,
    },
    {
      testName: "supports partitionBy and additionalOptions on Lakehouse table",
      configBlock: `
        name: "table_opts",
        lakehouse: {
          catalog: "my_catalog",
          namespace: "my_namespace",
        },
        bigquery: {
          partitionBy: "ts_col",
          additionalOptions: {
            storage_uri: "gs://my-bucket/my_namespace/table_opts",
          },
        }`,
      expected: {
        target: {
          name: "table_opts",
          schema: "my_catalog.my_namespace",
          database: "project",
          isLakehouse: true,
        },
        canonicalTarget: {
          name: "table_opts",
          schema: "my_catalog.my_namespace",
          database: "project",
          isLakehouse: true,
        },
        bigquery: {
          partitionBy: "ts_col",
          additionalOptions: {
            storage_uri: "gs://my-bucket/my_namespace/table_opts",
          },
        },
      },
      expectError: false,
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName: "fails when lakehouse is combined with dataset",
      configBlock: `
        name: "table_err_dataset",
        dataset: "some_dataset",
        lakehouse: {
          catalog: "my_catalog",
          namespace: "my_namespace",
        }`,
      expectError: "Cannot specify both 'lakehouse' and 'dataset'/'schema' on the same action.",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName: "fails when lakehouse is combined with schema",
      configBlock: `
        name: "table_err_schema",
        schema: "some_schema",
        lakehouse: {
          catalog: "my_catalog",
          namespace: "my_namespace",
        }`,
      expectError: "Cannot specify both 'lakehouse' and 'dataset'/'schema' on the same action.",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName: "fails when lakehouse is combined with iceberg",
      configBlock: `
        name: "table_err_iceberg",
        lakehouse: {
          catalog: "my_catalog",
          namespace: "my_namespace",
        },
        bigquery: {
          iceberg: {
            bucketName: "my-bucket",
          },
        }`,
      expectError: "Cannot specify both 'lakehouse' and 'iceberg' on the same action.",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName: "fails when catalog is missing and no default is configured",
      configBlock: `
        name: "table_no_cat",
        lakehouse: {
          namespace: "my_namespace",
        }`,
      expectError:
        "When defining a Lakehouse target, 'catalog' must be defined in workflow_settings.yaml or the lakehouse config block.",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName: "fails when namespace is missing and no default is configured",
      configBlock: `
        name: "table_no_ns",
        lakehouse: {
          catalog: "my_catalog",
        }`,
      expectError:
        "When defining a Lakehouse target, 'namespace' must be defined in workflow_settings.yaml or the lakehouse config block.",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName: "fails when catalog contains a dot",
      configBlock: `
        name: "table_dot_cat",
        lakehouse: {
          catalog: "my.catalog",
          namespace: "my_namespace",
        }`,
      expectError: "Action target catalog cannot include '.'",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName: "fails when namespace contains a dot",
      configBlock: `
        name: "table_dot_ns",
        lakehouse: {
          catalog: "my_catalog",
          namespace: "my.namespace",
        }`,
      expectError: "Action target namespace cannot include '.'",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName: "fails when inline assertions are configured on a Lakehouse table",
      configBlock: `
        name: "table_assertions",
        lakehouse: {
          catalog: "my_catalog",
          namespace: "my_namespace",
        },
        assertions: {
          nonNull: ["id"],
        }`,
      expectError: "Inline assertions are not supported for Lakehouse (4-part) targets",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName: "fails when labels are configured on a Lakehouse table",
      configBlock: `
        name: "table_labels",
        lakehouse: {
          catalog: "my_catalog",
          namespace: "my_namespace",
        },
        bigquery: {
          labels: { env: "prod" },
        }`,
      expectError: "BigQuery labels are not supported for Lakehouse (4-part) targets",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName: "fails when clusterBy is configured on a Lakehouse table",
      configBlock: `
        name: "table_cluster",
        lakehouse: {
          catalog: "my_catalog",
          namespace: "my_namespace",
        },
        bigquery: {
          clusterBy: ["id"],
        }`,
      expectError: "clusterBy is not supported for Lakehouse (4-part) targets",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName: "fails when requirePartitionFilter is configured on a Lakehouse table",
      configBlock: `
        name: "table_rpf",
        lakehouse: {
          catalog: "my_catalog",
          namespace: "my_namespace",
        },
        bigquery: {
          partitionBy: "ts",
          requirePartitionFilter: true,
        }`,
      expectError: "requirePartitionFilter is not supported for Lakehouse (4-part) targets",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName:
        "fails when require_partition_filter in additionalOptions is configured on a Lakehouse table",
      configBlock: `
        name: "table_rpf_add",
        lakehouse: {
          catalog: "my_catalog",
          namespace: "my_namespace",
        },
        bigquery: {
          additionalOptions: {
            require_partition_filter: "true",
          },
        }`,
      expectError: "requirePartitionFilter is not supported for Lakehouse (4-part) targets",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName: "fails when partitionExpirationDays is configured on a Lakehouse table",
      configBlock: `
        name: "table_ped",
        lakehouse: {
          catalog: "my_catalog",
          namespace: "my_namespace",
        },
        bigquery: {
          partitionBy: "ts",
          partitionExpirationDays: 7,
        }`,
      expectError: "partitionExpirationDays is not supported for Lakehouse (4-part) targets",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName:
        "fails when partition_expiration_days in additionalOptions is configured on a Lakehouse table",
      configBlock: `
        name: "table_ped_add",
        lakehouse: {
          catalog: "my_catalog",
          namespace: "my_namespace",
        },
        bigquery: {
          additionalOptions: {
            partition_expiration_days: "7",
          },
        }`,
      expectError: "partitionExpirationDays is not supported for Lakehouse (4-part) targets",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
    {
      testName:
        "fails when column policy tags (bigqueryPolicyTags) are configured on a Lakehouse table",
      configBlock: `
        name: "table_policy_tags",
        lakehouse: {
          catalog: "my_catalog",
          namespace: "my_namespace",
        },
        columns: {
          id: {
            description: "Primary key",
            bigqueryPolicyTags: ["projects/p/locations/us/taxonomies/1/policyTags/2"],
          },
        }`,
      expectError:
        "Column policy tags (bigqueryPolicyTags) are not supported for Lakehouse (4-part) targets",
      wsContent: VALID_WORKFLOW_SETTINGS_YAML,
    },
  ];

  testCases.forEach((testCase, index) => {
    const fileName = `lakehouse_test_${index}`;
    const tableConfig = `{
        type: "table",
        database: "project",
        ${testCase.configBlock}
    }`;

    const paramsToTest = [
      {
        filename: `${fileName}.sqlx`,
        fileContents: `config ${tableConfig}\nSELECT 1`,
      },
      {
        filename: `${fileName}.js`,
        fileContents: `publish("${fileName}", ${tableConfig}).query(ctx => "SELECT 1")`,
      },
    ];

    paramsToTest.forEach((params) => {
      test(`${testCase.testName} in ${params.filename}`, () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        setupFiles(projectDir, params.filename, params.fileContents, testCase.wsContent);

        const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

        if (testCase.expectError) {
          expect(result.compile.compiledGraph.graphErrors.compilationErrors.length).greaterThan(0);
          const error = result.compile.compiledGraph.graphErrors.compilationErrors[0];
          expect(error.message).contains(testCase.expectError);
          expect(error.fileName).equals(`definitions/${params.filename}`);
        } else {
          expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
          const compiledTable = result.compile.compiledGraph.tables[0];
          expect(asPlainObject(compiledTable.target)).deep.equals(testCase.expected!.target);
          expect(asPlainObject(compiledTable.canonicalTarget)).deep.equals(
            testCase.expected!.canonicalTarget,
          );
          if (testCase.expected!.bigquery) {
            expect(asPlainObject(compiledTable.bigquery)).deep.equals(
              asPlainObject(testCase.expected!.bigquery),
            );
          }
        }
      });
    });
  });

  test("resolves ${self()} in query, pre_operations, and post_operations for 4-part Lakehouse table", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    setupFiles(
      projectDir,
      "lakehouse_self.sqlx",
      `
config {
  type: "table",
  project: "p",
  lakehouse: { catalog: "c", namespace: "n" },
  name: "t"
}
SELECT 1 AS id FROM \${self()}
pre_operations {
  SELECT COUNT(*) FROM \${self()}
}
post_operations {
  ASSERT ((SELECT COUNT(1) FROM \${self()}) = 1)
}
`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    const compiledTable = result.compile.compiledGraph.tables[0];
    expect(asPlainObject(compiledTable.target)).deep.equals({
      database: "p",
      schema: "c.n",
      name: "t",
      isLakehouse: true,
    });
    expect(compiledTable.query.trim()).equals("SELECT 1 AS id FROM `p.c.n.t`");
    expect(compiledTable.preOps[0].trim()).equals("SELECT COUNT(*) FROM `p.c.n.t`");
    expect(compiledTable.postOps[0].trim()).equals("ASSERT ((SELECT COUNT(1) FROM `p.c.n.t`) = 1)");
  });

  test("actions without a lakehouse block are not affected by defaultLakehouseConfig", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, CUSTOM_WORKFLOW_SETTINGS_WITH_LAKEHOUSE_DEFAULTS);
    writeDefinitionFile(
      projectDir,
      "regular_table.sqlx",
      `config { type: "table", name: "reg_tbl" }\nSELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "lakehouse_table.sqlx",
      `config { type: "table", name: "lh_tbl", lakehouse: {} }\nSELECT * FROM \${ref("reg_tbl")}`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    const regTable = result.compile.compiledGraph.tables.find((t) => t.target.name === "reg_tbl");
    const lhTable = result.compile.compiledGraph.tables.find((t) => t.target.name === "lh_tbl");
    expect(asPlainObject(regTable.target)).deep.equals({
      database: "defaultProject",
      schema: "defaultDataset",
      name: "reg_tbl",
    });
    expect(asPlainObject(lhTable.target)).deep.equals({
      database: "defaultProject",
      schema: "ws_default_catalog.ws_default_namespace",
      name: "lh_tbl",
      isLakehouse: true,
    });
  });

  test("datasetSuffix is not applied to Lakehouse targets while projectSuffix and namePrefix still apply", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `
defaultProject: "defaultProject"
defaultDataset: "defaultDataset"
defaultLocation: "us-central1"
projectSuffix: "psuf"
datasetSuffix: "dsuf"
namePrefix: "npref"
`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_table.sqlx",
      `
config {
  type: "table",
  lakehouse: { catalog: "cat", namespace: "ns" },
  name: "tbl"
}
SELECT "\${self()}" AS self_ref
`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    const compiledTable = result.compile.compiledGraph.tables[0];
    expect(asPlainObject(compiledTable.target)).deep.equals({
      database: "defaultProject_psuf",
      schema: "cat.ns",
      name: "npref_tbl",
      isLakehouse: true,
    });
    expect(asPlainObject(compiledTable.canonicalTarget)).deep.equals({
      database: "defaultProject",
      schema: "cat.ns",
      name: "tbl",
      isLakehouse: true,
    });
    expect(compiledTable.query.trim()).equals(
      'SELECT "`defaultProject_psuf.cat.ns.npref_tbl`" AS self_ref',
    );
  });

  test("partial Lakehouse ref applies defaultLakehouseConfig and does not fall back to 3-part table", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `
defaultProject: defaultProject
defaultDataset: defaultDataset
defaultLocation: US
defaultLakehouseConfig:
  catalog: default_cat
  namespace: default_ns
`,
    );
    writeDefinitionFile(
      projectDir,
      "bq_tbl.sqlx",
      `
config {
  type: "table",
  name: "shared_name"
}
SELECT 1
`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_tbl.sqlx",
      `
config {
  type: "table",
  name: "shared_name",
  lakehouse: {
    catalog: "custom_cat"
  }
}
SELECT 2
`,
    );
    writeDefinitionFile(
      projectDir,
      "consumer.sqlx",
      `
config {
  type: "table"
}
SELECT * FROM \${ref({ catalog: "custom_cat", name: "shared_name" })}
`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));
    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    const consumer = result.compile.compiledGraph.tables.find((t) => t.target.name === "consumer");
    expect(consumer.query.trim()).equals(
      "SELECT * FROM `defaultProject.custom_cat.default_ns.shared_name`",
    );
    expect(asPlainObject(consumer.dependencyTargets)).deep.equals([
      {
        database: "defaultProject",
        schema: "custom_cat.default_ns",
        name: "shared_name",
        isLakehouse: true,
      },
    ]);
  });

  test("partial Lakehouse ref without defaultLakehouseConfig fails instead of matching 3-part table by name", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
    writeDefinitionFile(
      projectDir,
      "bq_tbl.sqlx",
      `
config {
  type: "table",
  name: "shared_name"
}
SELECT 1
`,
    );
    writeDefinitionFile(
      projectDir,
      "consumer.sqlx",
      `
config {
  type: "table"
}
SELECT * FROM \${ref({ catalog: "custom_cat", name: "shared_name" })}
`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));
    const errors = result.compile.compiledGraph.graphErrors.compilationErrors.map((e) => e.message);
    expect(errors).to.include(
      "Lakehouse target reference must specify both 'catalog' and 'namespace' (or set defaultLakehouseConfig in workflow_settings.yaml).",
    );
  });

  test("fails when neither defaultProject nor action project is set on Lakehouse table, operations, and declaration", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `
defaultDataset: defaultDataset
defaultLocation: US
`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_table.sqlx",
      `config { type: "table", lakehouse: { catalog: "c", namespace: "n" } }\nSELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_op.sqlx",
      `config { type: "operations", hasOutput: true, lakehouse: { catalog: "c", namespace: "n" } }\nSELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_decl.sqlx",
      `config { type: "declaration", name: "ext_tbl", lakehouse: { catalog: "c", namespace: "n" } }`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));
    const expectedMessage =
      "When defining a Lakehouse target, 'defaultProject' must be defined in workflow_settings.yaml or 'project' in the action config.";
    const errors = result.compile.compiledGraph.graphErrors.compilationErrors
      .map((e) => ({ fileName: e.fileName, message: e.message }))
      .sort((a, b) => (a.fileName ?? "").localeCompare(b.fileName ?? ""));
    expect(errors).deep.equals([
      { fileName: "definitions/lh_decl.sqlx", message: expectedMessage },
      { fileName: "definitions/lh_op.sqlx", message: expectedMessage },
      { fileName: "definitions/lh_table.sqlx", message: expectedMessage },
    ]);
  });

  test("succeeds without defaultProject in workflow_settings.yaml when project is set on action, via .database(), or via compilation override", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(
      projectDir,
      `
defaultDataset: defaultDataset
defaultLocation: US
`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_explicit_proj.sqlx",
      `config { type: "table", project: "explicit_proj", lakehouse: { catalog: "c", namespace: "n" } }\nSELECT 1`,
    );
    writeDefinitionFile(
      projectDir,
      "lh_js_db.js",
      `publish("lh_js_db", { type: "table", lakehouse: { catalog: "c", namespace: "n" } }).database("js_proj").query(() => "SELECT 1");`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));
    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    const targets = result.compile.compiledGraph.tables.map((t) => asPlainObject(t.target));
    expect(targets).to.deep.include({
      database: "explicit_proj",
      schema: "c.n",
      name: "lh_explicit_proj",
      isLakehouse: true,
    });
    expect(targets).to.deep.include({
      database: "js_proj",
      schema: "c.n",
      name: "lh_js_db",
      isLakehouse: true,
    });

    const overrideDir = tmpDirFixture.createNewTmpDir();
    writeWorkflowSettingsFile(overrideDir, "defaultDataset: defaultDataset\n");
    writeDefinitionFile(
      overrideDir,
      "lh_override.sqlx",
      `config { type: "table", lakehouse: { catalog: "c", namespace: "n" } }\nSELECT 1`,
    );
    const overrideResult = runMainInVm(
      coreExecutionRequestFromPath(
        overrideDir,
        dataform.ProjectConfig.create({ defaultDatabase: "override_proj" }),
      ),
    );
    expect(overrideResult.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(overrideResult.compile.compiledGraph.tables[0].target)).deep.equals({
      database: "override_proj",
      schema: "c.n",
      name: "lh_override",
      isLakehouse: true,
    });
  });

  suite("Lakehouse compiled graph mark", () => {
    function expectNoLakehouseFlag(target?: dataform.ITarget | null) {
      expect(target).to.not.equal(undefined);
      expect(target).to.not.equal(null);
      expect("isLakehouse" in asPlainObject(target)).equals(false);
    }

    test("sets Target.isLakehouse = true on table, incremental, operation, declaration, unit tests, and CompiledGraph.targets", () => {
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
        isLakehouse: true,
      });
      expect(asPlainObject(tableByName.get("tbl_full")!.canonicalTarget)).deep.equals({
        database: "my-project",
        schema: "c1.n1",
        name: "tbl_full",
        isLakehouse: true,
      });
      expect(asPlainObject(tableByName.get("tbl_def")!.target).isLakehouse).equals(true);
      expect(asPlainObject(tableByName.get("tbl_def")!.canonicalTarget).isLakehouse).equals(true);
      expect(asPlainObject(tableByName.get("inc_full")!.target)).deep.equals({
        database: "my-project",
        schema: "c2.n2",
        name: "inc_full",
        isLakehouse: true,
      });
      expect(asPlainObject(tableByName.get("inc_def")!.target).isLakehouse).equals(true);

      const opByName = new Map(graph.operations.map((o) => [o.target.name, o]));
      expect(asPlainObject(opByName.get("op_full")!.target)).deep.equals({
        database: "my-project",
        schema: "c3.n3",
        name: "op_full",
        isLakehouse: true,
      });
      expect(asPlainObject(opByName.get("op_def")!.target).isLakehouse).equals(true);

      const declByName = new Map(graph.declarations.map((d) => [d.target.name, d]));
      expect(asPlainObject(declByName.get("decl_full")!.target)).deep.equals({
        database: "my-project",
        schema: "c4.n4",
        name: "decl_full",
        isLakehouse: true,
      });
      expect(asPlainObject(declByName.get("decl_def")!.target).isLakehouse).equals(true);

      const testByName = new Map(graph.tests.map((t) => [t.name, t]));
      expect(asPlainObject(testByName.get("ut_tbl")!.target)).deep.equals({
        database: "my-project",
        schema: "c1.n1",
        name: "ut_tbl",
        isLakehouse: true,
      });
      expect(asPlainObject(testByName.get("ut_tbl")!.canonicalTarget)).deep.equals({
        database: "my-project",
        schema: "c1.n1",
        name: "ut_tbl",
        isLakehouse: true,
      });
      expect(asPlainObject(testByName.get("ut_inc")!.target)).deep.equals({
        database: "my-project",
        schema: "c2.n2",
        name: "ut_inc",
        isLakehouse: true,
      });
      expect(asPlainObject(testByName.get("ut_inc")!.canonicalTarget)).deep.equals({
        database: "my-project",
        schema: "c2.n2",
        name: "ut_inc",
        isLakehouse: true,
      });

      expect(graph.targets.every((t) => asPlainObject(t).isLakehouse === true)).equals(true);
    });

    test("leaves Target.isLakehouse unset when catalog or namespace fails to resolve", () => {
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
        expectNoLakehouseFlag(tbl.target);
        expectNoLakehouseFlag(tbl.canonicalTarget);
      }
      for (const target of graph.targets) {
        expectNoLakehouseFlag(target);
      }
    });

    test("omits Target.isLakehouse on actions without a lakehouse block across plain, dotted-default, and defaultLakehouseConfig projects", () => {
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
        expectNoLakehouseFlag(tbl.target);
        expectNoLakehouseFlag(tbl.canonicalTarget);
      }
      for (const assertion of lhDefaultsGraph.assertions) {
        expectNoLakehouseFlag(assertion.target);
        expectNoLakehouseFlag(assertion.canonicalTarget);
      }
      const plainTbl = lhDefaultsGraph.tables.find((t) => t.target.name === "plain_tbl")!;
      expect(asPlainObject(plainTbl.dependencyTargets)).deep.equals([
        { database: "my-project", schema: "def_cat.def_ns", name: "lh_dep", isLakehouse: true },
      ]);
      const plainDepTbl = lhDefaultsGraph.tables.find((t) => t.target.name === "plain_dep_tbl")!;
      expect(asPlainObject(plainDepTbl.dependencyTargets)).deep.equals([
        { database: "my-project", schema: "other.ds", name: "plain_decl" },
      ]);
      expectNoLakehouseFlag(plainDepTbl.dependencyTargets[0]);
      // And check resolvableAsTarget directly for an unresolved { catalog, namespace, name } dependency.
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
      expectNoLakehouseFlag((testTbl as any).proto.dependencyTargets[0]);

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
        expectNoLakehouseFlag(action.target);
        expectNoLakehouseFlag(action.canonicalTarget);
      }
      for (const t of dottedDefaultGraph.targets) {
        expectNoLakehouseFlag(t);
      }
      const viewInDotted = dottedDefaultGraph.tables.find((t) => t.target.name === "v")!;
      expectNoLakehouseFlag(viewInDotted.dependencyTargets[0]);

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
      expectNoLakehouseFlag(crossProjGraph.tables[0].target);
      expectNoLakehouseFlag(crossProjGraph.tables[0].canonicalTarget);
    });

    test("keeps Target.isLakehouse = true across suffixes, prefixes, fluent .database(), and compile error on fluent .schema()", () => {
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
        expect(asPlainObject(action.target).isLakehouse).equals(true);
        expect(asPlainObject(action.canonicalTarget).isLakehouse).equals(true);
        expect(action.target.schema).equals("cat.ns");
      }
      const fluentTbl = graph.tables.find((t) => t.target.name === "npref_lh_js_db")!;
      expect(asPlainObject(fluentTbl.target)).deep.equals({
        database: "other_proj_psuf",
        schema: "cat.ns",
        name: "npref_lh_js_db",
        isLakehouse: true,
      });
      // Confirm table dependency on unit test (added by includeTestsInCompiledGraph) also keeps isLakehouse: true.
      const lhTbl = graph.tables.find((t) => t.target.name === "npref_lh_tbl")!;
      expect(asPlainObject(lhTbl.dependencyTargets)).deep.equals([
        {
          database: "my-project_psuf",
          schema: "cat.ns",
          name: "npref_ut_lh_tbl",
          isLakehouse: true,
        },
      ]);

      // Fluent .schema() on a Lakehouse action records a compile error and leaves target untouched (with isLakehouse: true).
      const badSchemaDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(badSchemaDir, VALID_WORKFLOW_SETTINGS_YAML);
      writeDefinitionFile(
        badSchemaDir,
        "bad_schema.js",
        `publish("bad_lh_schema", { type: "table", lakehouse: { catalog: "cat", namespace: "ns" } }).schema("other_ds").query("SELECT 1");`,
      );
      const badGraph = runMainInVm(coreExecutionRequestFromPath(badSchemaDir)).compile
        .compiledGraph;
      expect(badGraph.graphErrors.compilationErrors.map((e) => e.message)).deep.equals([
        "Cannot specify both 'lakehouse' and 'dataset'/'schema' on the same action.",
      ]);
      expect(asPlainObject(badGraph.tables[0].target)).deep.equals({
        database: "defaultProject",
        schema: "cat.ns",
        name: "bad_lh_schema",
        isLakehouse: true,
      });
    });

    test("sets Target.isLakehouse = true on Just-in-Time (JiT) table, incremental, and operation and compiles JiT request with isLakehouse flag", async () => {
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
        expect(asPlainObject(tbl.target).isLakehouse).equals(true);
        expect(asPlainObject(tbl.canonicalTarget).isLakehouse).equals(true);
        expect(tbl.jitCode).to.be.a("string").and.not.equal("");
      }
      expect(asPlainObject(graph.operations[0].target).isLakehouse).equals(true);
      expect(asPlainObject(graph.operations[0].canonicalTarget).isLakehouse).equals(true);
      expect(graph.operations[0].jitCode).to.be.a("string").and.not.equal("");

      const jitTbl = graph.tables.find((t) => t.target.name === "jit_tbl")!;
      const request = dataform.JitCompilationRequest.create({
        target: jitTbl.target,
        dependencies: [
          dataform.Target.create({
            database: "defaultProject",
            schema: "cat.ns",
            name: "upstream_lh",
            isLakehouse: true,
          }),
        ],
        jitCode: `async (ctx) => \`SELECT * FROM \${ctx.ref("upstream_lh")} -- \${ctx.self()} \${ctx.request.target.isLakehouse}\``,
        jitData: {},
        compilationTargetType: dataform.JitCompilationTargetType.JIT_COMPILATION_TARGET_TYPE_TABLE,
      });
      const jitResp = await jitCompile(request, (_m, _r, cb) => cb(null, new Uint8Array()));
      expect(jitResp.table.query).equals(
        "SELECT * FROM `defaultProject.cat.ns.upstream_lh` -- `defaultProject.cat.ns.jit_tbl` true",
      );
    });

    test("Target.isLakehouse follows resolved target vs canonicalTarget when compilation overrides defaultLakehouseConfig", () => {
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
        expect(asPlainObject(action.target).isLakehouse).equals(true);
      }

      // When workspace has no defaultLakehouseConfig and Session receives an override projectConfig
      // vs wsConfig as originalProjectConfig, target resolves isLakehouse: true while canonicalTarget does not.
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
        expect(asPlainObject(action.target).isLakehouse).equals(true);
        expectNoLakehouseFlag(action.canonicalTarget);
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
        expect(asPlainObject(action.canonicalTarget).isLakehouse).equals(true);
        expect(action.target.schema).equals("override_cat.override_ns");
        expect(asPlainObject(action.target).isLakehouse).equals(true);
      }
    });

    test("view reading a Lakehouse table and declaration has Target.isLakehouse only on those dependencyTargets and not on itself", () => {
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
      expectNoLakehouseFlag(view.target);
      expectNoLakehouseFlag(view.canonicalTarget);
      expect(asPlainObject(view.dependencyTargets)).deep.equals([
        { database: "defaultProject", schema: "cat.ns", name: "lh_tbl", isLakehouse: true },
        { database: "defaultProject", schema: "cat.ns", name: "ext_lh", isLakehouse: true },
      ]);

      const targetsByName = new Map(graph.targets.map((t) => [t.name, t]));
      expect(asPlainObject(targetsByName.get("lh_tbl")).isLakehouse).equals(true);
      expect(asPlainObject(targetsByName.get("ext_lh")).isLakehouse).equals(true);
      expectNoLakehouseFlag(targetsByName.get("plain_view"));
    });

    test("view reading a table in defaultDataset '.name' has no isLakehouse flag anywhere in the graph", () => {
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
        expectNoLakehouseFlag(tbl.target);
        expectNoLakehouseFlag(tbl.canonicalTarget);
        for (const dep of tbl.dependencyTargets || []) {
          expectNoLakehouseFlag(dep);
        }
      }
      for (const target of graph.targets) {
        expectNoLakehouseFlag(target);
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
        { database: "my-project", schema: "cat.ns", name: "lh_src", isLakehouse: true },
      ]);
    });
  });
});
