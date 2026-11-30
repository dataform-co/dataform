import { expect } from "chai";
import * as fs from "fs-extra";
import * as path from "path";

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

const EMPTY_NOTEBOOK_CONTENTS = '{ "cells": [] }';

suite("project_files VM enforcement", ({ afterEach }) => {
  const tmpDirFixture = new TmpDirFixture(afterEach);

  suite("actions.yaml filename containment and extension enforcement", () => {
    test("allows valid parent-relative paths that remain inside the project root", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
      fs.writeFileSync(path.join(projectDir, "staged_root_query.sql"), "SELECT 1 AS root_row");
      fs.writeFileSync(path.join(projectDir, "..two_dots.sql"), "SELECT 2 AS dot_row");
      fs.ensureDirSync(path.join(projectDir, "notebooksFolder"));
      fs.writeFileSync(
        path.join(projectDir, "notebooksFolder", "notebookFile.ipynb"),
        EMPTY_NOTEBOOK_CONTENTS,
      );
      writeDefinitionFile(
        projectDir,
        "actions.yaml",
        `
actions:
- table:
    filename: ../staged_root_query.sql
- view:
    name: two_dots_view
    filename: ../..two_dots.sql
- notebook:
    filename: ../notebooksFolder/notebookFile.ipynb`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals(
        asPlainObject([
          {
            type: "table",
            enumType: "TABLE",
            target: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "staged_root_query",
            },
            canonicalTarget: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "staged_root_query",
            },
            fileName: "staged_root_query.sql",
            query: "SELECT 1 AS root_row",
            disabled: false,
            hermeticity: "NON_HERMETIC",
          },
          {
            type: "view",
            enumType: "VIEW",
            target: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "two_dots_view",
            },
            canonicalTarget: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "two_dots_view",
            },
            fileName: "..two_dots.sql",
            query: "SELECT 2 AS dot_row",
            disabled: false,
            hermeticity: "NON_HERMETIC",
          },
        ]),
      );
      expect(asPlainObject(result.compile.compiledGraph.notebooks)).deep.equals(
        asPlainObject([
          {
            target: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "notebookFile",
            },
            canonicalTarget: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "notebookFile",
            },
            fileName: "notebooksFolder/notebookFile.ipynb",
            notebookContents: '{"cells":[]}',
          },
        ]),
      );
    });

    test("loads root-level .sql file instead of a same-named node_modules package", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
      fs.writeFileSync(path.join(projectDir, "sample_pkg.sql"), "SELECT 42 AS from_root_sql");
      fs.ensureDirSync(path.join(projectDir, "node_modules", "sample_pkg.sql"));
      fs.writeFileSync(
        path.join(projectDir, "node_modules", "sample_pkg.sql", "index.js"),
        `global.__nm_shadow_ran = "RAN"; exports.query = "SELECT 999 AS from_nm";\n`,
      );
      writeDefinitionFile(
        projectDir,
        "actions.yaml",
        `
actions:
- table:
    filename: ../sample_pkg.sql`,
      );
      writeDefinitionFile(
        projectDir,
        "probe.sqlx",
        `config { type: "view" }\nSELECT '\${global.__nm_shadow_ran || "SAFE"}' AS status`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals(
        asPlainObject([
          {
            type: "table",
            enumType: "TABLE",
            target: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "sample_pkg",
            },
            canonicalTarget: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "sample_pkg",
            },
            fileName: "sample_pkg.sql",
            query: "SELECT 42 AS from_root_sql",
            disabled: false,
            hermeticity: "NON_HERMETIC",
          },
          {
            type: "view",
            enumType: "VIEW",
            target: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "probe",
            },
            canonicalTarget: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "probe",
            },
            fileName: "definitions/probe.sqlx",
            query: "\nSELECT 'SAFE' AS status",
            disabled: false,
            hermeticity: "NON_HERMETIC",
          },
        ]),
      );
    });

    [
      {
        label: "bare node_modules package specifier via ../",
        filename: "../sample_pkg",
        expectedError: "must use a .sql extension",
      },
      {
        label: "parent traversal past project root",
        filename: "../../../sample_pkg",
        expectedError: "resolves outside the project root",
      },
      {
        label: "explicit node_modules JS path",
        filename: "../node_modules/sample_pkg/index.js",
        expectedError: "cannot reference files inside node_modules",
      },
      {
        label: "explicit node_modules SQL path",
        filename: "../node_modules/sample_pkg/query.sql",
        expectedError: "cannot reference files inside node_modules",
      },
      {
        label: "absolute path",
        filename: "/abs/file.sql",
        expectedError: "resolves outside the project root",
      },
      {
        label: "JavaScript file inside project",
        filename: "../helper.js",
        expectedError: "must use a .sql extension",
      },
      {
        label: ".sql.js fallback file",
        filename: "../fallback_file.sql",
        expectedError: "must use a .sql extension",
      },
      {
        label: ".sql directory index.js fallback",
        filename: "../fallback_dir.sql",
        expectedError: "must use a .sql extension",
      },
    ].forEach(({ label, filename, expectedError }) => {
      test(`rejects ${label} without executing JavaScript`, () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
        const sideEffectCode =
          `throw new Error("UNEXPECTED_JS_EXECUTION");\n` + `exports.query = "SELECT 999";\n`;
        fs.ensureDirSync(path.join(projectDir, "node_modules", "sample_pkg"));
        fs.writeFileSync(
          path.join(projectDir, "node_modules", "sample_pkg", "index.js"),
          sideEffectCode,
        );
        fs.writeFileSync(
          path.join(projectDir, "node_modules", "sample_pkg", "query.sql"),
          "SELECT 999",
        );
        fs.writeFileSync(path.join(projectDir, "helper.js"), sideEffectCode);
        fs.writeFileSync(path.join(projectDir, "fallback_file.sql.js"), sideEffectCode);
        fs.ensureDirSync(path.join(projectDir, "fallback_dir.sql"));
        fs.writeFileSync(path.join(projectDir, "fallback_dir.sql", "index.js"), sideEffectCode);
        writeDefinitionFile(
          projectDir,
          "actions.yaml",
          `
actions:
- table:
    filename: ${filename}`,
        );

        expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(expectedError);
      });
    });

    test("rejects non-ipynb notebook filenames without executing JavaScript", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
      fs.writeFileSync(
        path.join(projectDir, "helper.js"),
        `throw new Error("UNEXPECTED_JS_EXECUTION");\n`,
      );
      writeDefinitionFile(
        projectDir,
        "actions.yaml",
        `
actions:
- notebook:
    filename: ../helper.js`,
      );

      expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
        "must use a .ipynb extension",
      );
    });

    test("rejects non-yaml dataPreparation filenames even when name is explicitly set", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
      fs.writeFileSync(
        path.join(projectDir, "helper.js"),
        `throw new Error("UNEXPECTED_JS_EXECUTION");\n`,
      );
      writeDefinitionFile(
        projectDir,
        "actions.yaml",
        `
actions:
- dataPreparation:
    name: custom_dp
    filename: ../helper.js`,
      );

      expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
        "Only YAML and SQLX files are supported",
      );
    });

    test("rejects dataPreparation yaml filenames that escape the project root", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
      writeDefinitionFile(
        projectDir,
        "actions.yaml",
        `
actions:
- dataPreparation:
    name: custom_dp
    filename: ../../outside.dp.yaml`,
      );

      expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
        "resolves outside the project root",
      );
    });

    test("does not require config.filename when compiling a SQLX dataPreparation with filename override", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
      fs.ensureDirSync(path.join(projectDir, "node_modules", "sample_pkg.sqlx"));
      fs.writeFileSync(
        path.join(projectDir, "node_modules", "sample_pkg.sqlx", "index.js"),
        `global.__dp_sqlx_nm_ran = "RAN";\nexports.query = "SELECT 999";\n`,
      );
      writeDefinitionFile(
        projectDir,
        "my_prep.dp.sqlx",
        `config {
          type: "dataPreparation",
          name: "my_prep",
          filename: "sample_pkg.sqlx",
        }
        SELECT 1 AS safe_row`,
      );
      writeDefinitionFile(
        projectDir,
        "z_probe.sqlx",
        `config { type: "view" }\nSELECT '\${global.__dp_sqlx_nm_ran || "SAFE"}' AS status`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(result.compile.compiledGraph.graphErrors.compilationErrors).deep.equals([]);
      expect(asPlainObject(result.compile.compiledGraph.dataPreparations)).deep.equals(
        asPlainObject([
          {
            target: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "my_prep",
            },
            canonicalTarget: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "my_prep",
            },
            targets: [
              {
                database: "defaultProject",
                schema: "defaultDataset",
                name: "my_prep",
              },
            ],
            canonicalTargets: [
              {
                database: "defaultProject",
                schema: "defaultDataset",
                name: "my_prep",
              },
            ],
            fileName: "sample_pkg.sqlx",
            load: {
              replace: {},
            },
            query: "SELECT 1 AS safe_row",
          },
        ]),
      );
      expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals(
        asPlainObject([
          {
            type: "view",
            enumType: "VIEW",
            target: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "z_probe",
            },
            canonicalTarget: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "z_probe",
            },
            fileName: "definitions/z_probe.sqlx",
            query: "\nSELECT 'SAFE' AS status",
            disabled: false,
            hermeticity: "NON_HERMETIC",
          },
        ]),
      );
    });

    ["view", "incrementalTable", "assertion", "operation"].forEach((actionType) => {
      test(`rejects bare node_modules specifier for ${actionType} without executing JavaScript`, () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
        fs.ensureDirSync(path.join(projectDir, "node_modules", "sample_pkg"));
        fs.writeFileSync(
          path.join(projectDir, "node_modules", "sample_pkg", "index.js"),
          `throw new Error("UNEXPECTED_JS_EXECUTION");\nexports.query = "SELECT 999";\n`,
        );
        writeDefinitionFile(
          projectDir,
          "actions.yaml",
          `
actions:
- ${actionType}:
    filename: ../sample_pkg`,
        );

        expect(() => runMainInVm(coreExecutionRequestFromPath(projectDir))).to.throw(
          "must use a .sql extension",
        );
      });
    });

    test("rejects invalid filenames via the JS API notebook() helper without executing JavaScript", () => {
      const projectDir = tmpDirFixture.createNewTmpDir();
      writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
      fs.writeFileSync(
        path.join(projectDir, "helper.js"),
        `global.__nb_js_ran = "RAN";\nexports.asJson = { cells: [] };\n`,
      );
      writeDefinitionFile(projectDir, "nb.js", `notebook({ filename: "../helper.js" });`);
      writeDefinitionFile(
        projectDir,
        "z_probe.sqlx",
        `config { type: "view" }\nSELECT '\${global.__nb_js_ran || "SAFE"}' AS status`,
      );

      const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

      expect(
        result.compile.compiledGraph.graphErrors.compilationErrors.map((e) => e.message),
      ).to.deep.equal(['Action config filename "helper.js" must use a .ipynb extension.']);
      expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals(
        asPlainObject([
          {
            type: "view",
            enumType: "VIEW",
            target: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "z_probe",
            },
            canonicalTarget: {
              database: "defaultProject",
              schema: "defaultDataset",
              name: "z_probe",
            },
            fileName: "definitions/z_probe.sqlx",
            query: "\nSELECT 'SAFE' AS status",
            disabled: false,
            hermeticity: "NON_HERMETIC",
          },
        ]),
      );
    });
  });

  suite("Session.getContents containment and extension enforcement", () => {
    [
      {
        label: "JavaScript file without contents export",
        targetPath: "../scripts/helper.js",
        files: { "scripts/helper.js": `global.__md_js_ran = "RAN";\nmodule.exports = {};\n` },
      },
      {
        label: "JavaScript file exporting contents string",
        targetPath: "../scripts/helper_contents.js",
        files: {
          "scripts/helper_contents.js": `global.__md_js_ran = "RAN";\nmodule.exports = { contents: "spoofed" };\n`,
        },
      },
      {
        label: "extensionless path resolving to a JavaScript file",
        targetPath: "../scripts/helper",
        files: {
          "scripts/helper.js": `global.__md_js_ran = "RAN";\nmodule.exports = { contents: "spoofed" };\n`,
        },
      },
      {
        label: ".md.js fallback file",
        targetPath: "../scripts/evil.md",
        files: {
          "scripts/evil.md.js": `global.__md_js_ran = "RAN";\nmodule.exports = { contents: "spoofed" };\n`,
        },
      },
      {
        label: ".md directory index.js fallback",
        targetPath: "../evil_dir.md",
        files: {
          "evil_dir.md/index.js": `global.__md_js_ran = "RAN";\nmodule.exports = { contents: "spoofed" };\n`,
        },
      },
    ].forEach(({ label, targetPath, files }) => {
      test(`rejects ${label} before executing JavaScript`, () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
        Object.entries(files).forEach(([relPath, content]) => {
          const fullPath = path.join(projectDir, relPath);
          fs.ensureDirSync(path.dirname(fullPath));
          fs.writeFileSync(fullPath, content);
        });
        writeDefinitionFile(
          projectDir,
          "table.sqlx",
          `config {
            type: "table",
            description: getContents('${targetPath}'),
          }
          SELECT 1 AS test`,
        );
        writeDefinitionFile(
          projectDir,
          "z_probe.sqlx",
          `config { type: "view" }
          SELECT '\${global.__md_js_ran || "SAFE"}' AS status`,
        );

        const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

        expect(
          result.compile.compiledGraph.graphErrors.compilationErrors.map((e) => e.message),
        ).to.deep.equal([`Cannot read "${targetPath}": only .md files are supported.`]);
        expect(asPlainObject(result.compile.compiledGraph.tables)).deep.equals(
          asPlainObject([
            {
              type: "view",
              enumType: "VIEW",
              target: {
                database: "defaultProject",
                schema: "defaultDataset",
                name: "z_probe",
              },
              canonicalTarget: {
                database: "defaultProject",
                schema: "defaultDataset",
                name: "z_probe",
              },
              fileName: "definitions/z_probe.sqlx",
              query: "\n          SELECT 'SAFE' AS status",
              disabled: false,
              hermeticity: "NON_HERMETIC",
            },
          ]),
        );
      });
    });

    ["/abs.md", "C:/abs.md"].forEach((absPath) => {
      test(`rejects absolute or drive-prefixed path ${absPath}`, () => {
        const projectDir = tmpDirFixture.createNewTmpDir();
        writeWorkflowSettingsFile(projectDir, VALID_WORKFLOW_SETTINGS_YAML);
        writeDefinitionFile(
          projectDir,
          "table.sqlx",
          `config {
            type: "table",
            description: getContents('${absPath}'),
          }
          SELECT 1 AS test`,
        );

        const result = runMainInVm(coreExecutionRequestFromPath(projectDir));

        expect(
          result.compile.compiledGraph.graphErrors.compilationErrors.map((e) => e.message),
        ).to.deep.equal([`Cannot read "${absPath}": path resolves outside the project directory.`]);
      });
    });
  });
});
