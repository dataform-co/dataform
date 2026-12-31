import { expect } from "chai";
import * as fs from "fs-extra";
import * as path from "path";

import {
  exampleActionDescriptor,
  exampleBuiltInAssertions,
  exampleBuiltInAssertionsAsYaml,
} from "df/core/actions/index_test";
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

suite("view", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  suite("action configs", () => {
    test(`views can be loaded`, () => {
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
- view:
    filename: action.sql`,
      );
      fs.writeFileSync(path.join(projectDir, "definitions/action.sql"), "SELECT 1");

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals(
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
            hermeticity: "NON_HERMETIC",
            query: "SELECT 1",
            type: "view",
            enumType: "VIEW",
          },
        ]),
      );
    });
  });

  suite("sqlx and JS API config options", () => {
    const viewConfig = `{
    type: "view",
    name: "name",
    schema: "dataset",
    database: "project",
    dependencies: ["operation"],
    tags: ["tag1", "tag2"],
    disabled: true,
    materialized: true,
    description: "description",
    ${exampleActionDescriptor.inputSqlxConfigBlock}
    bigquery: {
    partitionBy: "partitionBy",
    clusterBy: ["clusterBy"],
    labels: {"key": "val"},
    additionalOptions: {
        option1Key: "option1",
        option2Key: "option2",
    }
    },
    dependOnDependencyAssertions: true,
    hermetic: true,
    reservation: "reservation",
    jobLabels: {"job_key": "job_val"},
    ${exampleBuiltInAssertions.inputAssertionBlock}
    metadata: {
        overview: "view overview",
        extraProperties: {
            fields: {
                priority: { stringValue: "high" }
            }
        }
    },
}`;
    [
      {
        filename: "view.sqlx",
        fileContents: `
config ${viewConfig}
SELECT 1`,
      },
      {
        filename: "view.js",
        fileContents: `publish("name", ${viewConfig}).query(ctx => \`\n\nSELECT 1\`)`,
      },
    ].forEach((testParameters) => {
      test(`for views configured in a ${testParameters.filename} file`, () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        fs.writeFileSync(
          path.join(projectDir, "workflow_settings.yaml"),
          VALID_WORKFLOW_SETTINGS_YAML,
        );
        fs.mkdirSync(path.join(projectDir, "definitions"));
        fs.writeFileSync(path.join(projectDir, "definitions/operation.sqlx"), "SELECT 1");
        fs.writeFileSync(
          path.join(projectDir, `definitions/${testParameters.filename}`),
          testParameters.fileContents,
        );

        const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

        expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
        expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals([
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
            type: "view",
            disabled: true,
            hermeticity: "HERMETIC",
            bigquery: {
              clusterBy: ["clusterBy"],
              partitionBy: "partitionBy",
              additionalOptions: {
                option1Key: "option1",
                option2Key: "option2",
              },
              labels: {
                key: "val",
              },
            },
            tags: ["tag1", "tag2"],
            dependencyTargets: [
              {
                database: "defaultProject",
                schema: "defaultDataset",
                name: "operation",
              },
            ],
            enumType: "VIEW",
            fileName: `definitions/${testParameters.filename}`,
            query: "\n\nSELECT 1",
            actionDescriptor: {
              ...exampleActionDescriptor.outputActionDescriptor,
              reservation: "reservation",
              jobLabels: {
                job_key: "job_val",
              },
              // sqlxConfig.bigquery.labels are placed as bigqueryLabels.
              bigqueryLabels: {
                key: "val",
              },
              metadata: {
                overview: "view overview",
                extraProperties: {
                  fields: {
                    priority: { stringValue: "high" },
                  },
                },
              },
            },
            materialized: true,
          },
        ]);
        expect(asPlainObject(result.compile.compiledGraph.assertions)).deep.equals(
          exampleBuiltInAssertions.outputAssertions(testParameters.filename),
        );
      });
    });

    test("views can be configured with a plain object for extraProperties", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/view.sqlx"),
        `config {
    type: "view",
    metadata: {
        extraProperties: {
            priority: "high"
        }
    }
}
SELECT 1`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(
        asPlainObject(result.compile.compiledGraph.tables[0].actionDescriptor.metadata),
      ).deep.equals({
        extraProperties: {
          fields: {
            priority: { stringValue: "high" },
          },
        },
      });
    });
  });

  test("action config options", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "workflow_settings.yaml"), VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(path.join(projectDir, "definitions"));
    fs.writeFileSync(path.join(projectDir, "definitions/operation.sqlx"), "SELECT 1");
    fs.writeFileSync(path.join(projectDir, "definitions/filename.sql"), "SELECT 1");
    fs.writeFileSync(
      path.join(projectDir, "definitions/actions.yaml"),
      `
actions:
- view:
    name: name
    dataset: dataset
    project: project
    dependencyTargets:
    - name: operation
    filename: filename.sql
    tags:
    - tag1
    - tag2
    disabled: true
    materialized: true
    partitionBy: partitionBy
    clusterBy:
    - clusterBy
    description: description
    labels:
      key: val
    additionalOptions:
      option1Key: option1
      option2Key: option2
    dependOnDependencyAssertions: true
${exampleBuiltInAssertionsAsYaml.inputActionConfigBlock}
    hermetic: true
    reservation: reservation
    jobLabels:
      job_key: job_val
`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals([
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
        type: "view",
        disabled: true,
        hermeticity: "HERMETIC",
        bigquery: {
          clusterBy: ["clusterBy"],
          partitionBy: "partitionBy",
          additionalOptions: {
            option1Key: "option1",
            option2Key: "option2",
          },
          labels: {
            key: "val",
          },
        },
        tags: ["tag1", "tag2"],
        dependencyTargets: [
          {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "operation",
          },
        ],
        enumType: "VIEW",
        fileName: "definitions/filename.sql",
        query: "SELECT 1",
        actionDescriptor: {
          bigqueryLabels: {
            key: "val",
          },
          description: "description",
          reservation: "reservation",
          jobLabels: {
            job_key: "job_val",
          },
        },
        materialized: true,
      },
    ]);
    expect(asPlainObject(result.compile.compiledGraph.assertions)).deep.equals(
      exampleBuiltInAssertionsAsYaml.outputAssertions,
    );
  });

  test("fails compilation if incrementalStrategy is set on view", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "workflow_settings.yaml"), VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(path.join(projectDir, "definitions"));
    fs.writeFileSync(
      path.join(projectDir, "definitions/view.sqlx"),
      `config {
        type: "view",
        incrementalStrategy: "merge"
      }
      SELECT 1`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors.length).greaterThan(0);
    expect(result.compile.compiledGraph.graphErrors.compilationErrors[0].message).contains(
      'Unexpected property "incrementalStrategy"',
    );
  });

  test("accepts empty legacy bigquery block on view", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "workflow_settings.yaml"), VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(path.join(projectDir, "definitions"));
    fs.writeFileSync(
      path.join(projectDir, "definitions/valid_view.sqlx"),
      `config {
        type: "view",
        bigquery: {}
      }
      SELECT 1`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
    expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals([
      {
        target: {
          database: "defaultProject",
          schema: "defaultDataset",
          name: "valid_view",
        },
        canonicalTarget: {
          database: "defaultProject",
          schema: "defaultDataset",
          name: "valid_view",
        },
        type: "view",
        enumType: "VIEW",
        hermeticity: "NON_HERMETIC",
        fileName: "definitions/valid_view.sqlx",
        query: "\n      SELECT 1",
      },
    ]);
  });

  suite("falsy options in legacy bigquery block on view", () => {
    const compile = (config: string, definition = "definition.sqlx") => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
      writeDefinitionFile(
        projectDir,
        definition,
        definition.endsWith(".js")
          ? config
          : `config { type: "view", materialized: true, ${config} }\nSELECT 1 AS id`,
      );
      return runMainInVm(coreExecutionRequestFromPath(projectDir)).compile.compiledGraph;
    };
    const errorMessages = (graph: dataform.ICompiledGraph) =>
      graph.graphErrors.compilationErrors.map(({ message }) => message);

    [
      `partitionBy: ""`,
      `partitionBy: undefined`,
      `clusterBy: undefined`,
      `labels: undefined`,
      `additionalOptions: undefined`,
    ].forEach((options) => {
      test(`{ ${options} } compiles as it does at the top level`, () => {
        const nested = compile(`bigquery: { ${options} }`);
        const topLevel = compile(options);

        expect(errorMessages(topLevel)).deep.equals([]);
        expect(errorMessages(nested)).deep.equals([]);
        expect(asPlainObject(nested.tables)).deep.equals(asPlainObject(topLevel.tables));
      });
    });

    test("undefined does not override the top-level option", () => {
      const graph = compile(`partitionBy: "d", bigquery: { partitionBy: undefined }`);

      expect(errorMessages(graph)).deep.equals([]);
      expect(graph.tables[0].bigquery.partitionBy).equals("d");
    });

    test("other values override the top-level option", () => {
      const graph = compile(
        `partitionBy: "a", clusterBy: ["b"], bigquery: { partitionBy: "", clusterBy: ["c"] }`,
      );

      expect(errorMessages(graph)).deep.equals([]);
      expect(graph.tables[0].bigquery.partitionBy).equals("");
      expect(graph.tables[0].bigquery.clusterBy).deep.equals(["c"]);
    });

    test("unknown options are rejected by name", () => {
      ["undefined", "false", "true"].forEach((value) => {
        const messages = errorMessages(compile(`bigquery: { unknownOption: ${value} }`));

        expect(messages.length).equals(1);
        expect(messages[0]).contains('Unexpected property "unknownOption" in BigQuery');
      });
    });

    test("empty values of the wrong type are rejected by name", () => {
      [
        ["partitionBy", "null"],
        ["labels", "null"],
        ["labels", `""`],
        ["clusterBy", "false"],
      ].forEach(([option, value]) => {
        const messages = errorMessages(compile(`bigquery: { ${option}: ${value} }`));

        expect(messages.length).equals(1);
        expect(messages[0]).contains(`Unexpected empty value for "${option}"`);
      });
    });

    test("a config object shared between actions is not modified", () => {
      const graph = compile(
        `
const bigquery = { clusterBy: ["c"], partitionBy: "", labels: undefined };
publish("a", { type: "view", materialized: true, bigquery }).query("SELECT 1 AS id");
publish("b", { type: "view", materialized: true, bigquery }).query(JSON.stringify(Object.keys(bigquery)));`,
        "definition.js",
      );

      expect(errorMessages(graph)).deep.equals([]);
      expect(graph.tables.map((table) => table.bigquery.clusterBy)).deep.equals([["c"], ["c"]]);
      expect(graph.tables[1].query).equals('["clusterBy","partitionBy","labels"]');
    });
  });

  test("rejects unknown empty object block on view", () => {
    const projectDir = tmpDirFixture.createNewTmpDir();
    fs.writeFileSync(path.join(projectDir, "workflow_settings.yaml"), VALID_WORKFLOW_SETTINGS_YAML);
    fs.mkdirSync(path.join(projectDir, "definitions"));
    fs.writeFileSync(
      path.join(projectDir, "definitions/invalid_view.sqlx"),
      `config {
        type: "view",
        unknownEmptyBlock: {}
      }
      SELECT 1`,
    );

    const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

    expect(result.compile.compiledGraph.graphErrors.compilationErrors.length).equals(1);
    expect(result.compile.compiledGraph.graphErrors.compilationErrors[0].message).contains(
      'Unexpected property "unknownEmptyBlock", or property value type of "object" is incorrect.',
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
        path.join(projectDir, "definitions/view.js"),
        `function jitF(jctx) {
          return Promise.resolve("select 1");
        }
        publish("viewF", {type: "view"}).jitCode(jitF);
        publish("viewArrow", {type: "view"}).jitCode((jctx) => Promise.resolve("select 1"));
        publish("viewStr", {type: "view"}).jitCode('(jctx) => Promise.resolve("select 1")')
        `,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals([
        {
          target: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "viewF",
          },
          canonicalTarget: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "viewF",
          },
          type: "view",
          enumType: "VIEW",
          hermeticity: "NON_HERMETIC",
          fileName: "definitions/view.js",
          jitCode:
            'function jitF(jctx) {\n          return Promise.resolve(\"select 1\");\n        }',
          actionDescriptor: {
            compilationMode: "ACTION_COMPILATION_MODE_JIT",
          },
        },
        {
          target: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "viewArrow",
          },
          canonicalTarget: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "viewArrow",
          },
          type: "view",
          enumType: "VIEW",
          hermeticity: "NON_HERMETIC",
          fileName: "definitions/view.js",
          jitCode: '(jctx) => Promise.resolve(\"select 1\")',
          actionDescriptor: {
            compilationMode: "ACTION_COMPILATION_MODE_JIT",
          },
        },
        {
          target: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "viewStr",
          },
          canonicalTarget: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "viewStr",
          },
          type: "view",
          enumType: "VIEW",
          hermeticity: "NON_HERMETIC",
          fileName: "definitions/view.js",
          jitCode: '(jctx) => Promise.resolve(\"select 1\")',
          actionDescriptor: {
            compilationMode: "ACTION_COMPILATION_MODE_JIT",
          },
        },
      ]);
    });

    test("jit compilation fails if query is also provided", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/view.js"),
        `publish("view", {type: "view"}).jitCode((ctx) => Promise.resolve("select 1")).query("select 1")`,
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
        path.join(projectDir, "definitions/view.sqlx"),
        `config { type: "view", compilation_mode: "jit" }
js {
  const foo = "bar";
}
SELECT 1`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals([
        {
          target: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "view",
          },
          canonicalTarget: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "view",
          },
          type: "view",
          enumType: "VIEW",
          hermeticity: "NON_HERMETIC",
          fileName: "definitions/view.sqlx",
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
        query: (
          \`

SELECT 1\`
        ),
        postOps: (
          undefined
        ),
        preOps: (
          undefined
        ),
      };
    }`,
          actionDescriptor: {
            compilationMode: "ACTION_COMPILATION_MODE_JIT",
          },
        },
      ]);
    });

    test("jit compilation with pre/post ops is supported in sqlx", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/view.sqlx"),
        `config { type: "view", compilation_mode: "jit" }
js {
  const foo = "bar";
}
SELECT 1
pre_operations {
  SELECT 10;
}
post_operations {
  SELECT 20;
}`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals([
        {
          target: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "view",
          },
          canonicalTarget: {
            database: "defaultProject",
            schema: "defaultDataset",
            name: "view",
          },
          type: "view",
          enumType: "VIEW",
          hermeticity: "NON_HERMETIC",
          fileName: "definitions/view.sqlx",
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
        query: (
          \`

SELECT 1

\`
        ),
        postOps: (
          [\`
  SELECT 20;
\`]
        ),
        preOps: (
          [\`
  SELECT 10;
\`]
        ),
      };
    }`,
          actionDescriptor: {
            compilationMode: "ACTION_COMPILATION_MODE_JIT",
          },
        },
      ]);
    });
  });

  suite("shared config", () => {
    test("a shared config object can be reused across publish() calls without losing fields", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/shared.js"),
        `
const shared = {
  type: "view",
  materialized: true,
  bigquery: { partitionBy: "event_date", clusterBy: ["user_id"] }
};
publish("v1", shared).query(_ => "SELECT 1 AS id, DATE '2024-01-01' AS event_date, 'u1' AS user_id");
publish("v2", shared).query(_ => "SELECT 2 AS id, DATE '2024-01-01' AS event_date, 'u2' AS user_id");
publish("v3", shared).query(_ => "SELECT 3 AS id, DATE '2024-01-01' AS event_date, 'u3' AS user_id");
`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);

      const bigqueryBlocks = result.compile.compiledGraph.tables.map((t) =>
        asPlainObject(t.bigquery),
      );
      const expectedBigquery = { partitionBy: "event_date", clusterBy: ["user_id"] };
      expect(bigqueryBlocks).deep.equals([expectedBigquery, expectedBigquery, expectedBigquery]);
    });
  });

  suite("Lakehouse (4-part) support and validation", () => {
    test("fails compilation when a view is configured with a lakehouse block", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/lh_view.sqlx"),
        `
config {
  type: "view",
  lakehouse: { catalog: "c", namespace: "n" },
  name: "v"
}
SELECT 1
`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors.length).greaterThan(0);
      expect(result.compile.compiledGraph.graphErrors.compilationErrors[0].message).contains(
        "Lakehouse (4-part) targets are not supported for views and assertions",
      );
    });

    test("3-part view referencing a 4-part Lakehouse table via 4-arg and object ref() compiles", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      fs.writeFileSync(
        path.join(projectDir, "workflow_settings.yaml"),
        VALID_WORKFLOW_SETTINGS_YAML,
      );
      fs.mkdirSync(path.join(projectDir, "definitions"));
      fs.writeFileSync(
        path.join(projectDir, "definitions/lh_table.sqlx"),
        `
config {
  type: "table",
  project: "p",
  lakehouse: { catalog: "c", namespace: "n" },
  name: "t"
}
SELECT 1 AS id
`,
      );
      fs.writeFileSync(
        path.join(projectDir, "definitions/my_view.sqlx"),
        `
config { type: "view" }
SELECT * FROM \${ref("p", "c", "n", "t")}
UNION ALL
SELECT * FROM \${ref({ project: "p", catalog: "c", namespace: "n", name: "t" })}
`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      const view = result.compile.compiledGraph.tables.find((t) => t.target.name === "my_view");
      expect(asPlainObject(view.target)).deep.equals({
        database: "defaultProject",
        schema: "defaultDataset",
        name: "my_view",
      });
      expect(view.query.trim()).equals(
        "SELECT * FROM `p.c.n.t`\nUNION ALL\nSELECT * FROM `p.c.n.t`",
      );
      expect(asPlainObject(view.dependencyTargets)).deep.equals([
        {
          database: "p",
          schema: "c.n",
          name: "t",
          targetType: "TARGET_TYPE_LAKEHOUSE",
        },
      ]);
    });
  });
});
