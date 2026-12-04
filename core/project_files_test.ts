import { expect } from "chai";

import {
  ModuleRequire,
  requireActionsConfigFile,
  requireProjectMarkdownFile,
  resolveActionsConfigFilename,
} from "df/core/project_files";
import { suite, test } from "df/testing";

function createFakeRequire(options: {
  resolve?: (id: string) => string;
  load?: (id: string) => any;
}): {
  requireFn: ModuleRequire;
  resolvedTargets: string[];
  loadedTargets: string[];
} {
  const resolvedTargets: string[] = [];
  const loadedTargets: string[] = [];
  const requireFn: ModuleRequire = (id: string) => {
    loadedTargets.push(id);
    if (options.load) {
      return options.load(id);
    }
    return {};
  };
  if (options.resolve) {
    requireFn.resolve = (id: string) => {
      resolvedTargets.push(id);
      return options.resolve(id);
    };
  }
  return { requireFn, resolvedTargets, loadedTargets };
}

suite("project_files", () => {
  suite("resolveActionsConfigFilename", () => {
    test("resolves valid project-relative paths including root-level and sibling files", () => {
      expect(resolveActionsConfigFilename("table.sql", "definitions/actions.yaml")).to.equal(
        "definitions/table.sql",
      );
      expect(
        resolveActionsConfigFilename("../staged_root_query.sql", "definitions/actions.yaml"),
      ).to.equal("staged_root_query.sql");
      expect(
        resolveActionsConfigFilename(
          "../notebooksFolder/notebookFile.ipynb",
          "definitions/actions.yaml",
        ),
      ).to.equal("notebooksFolder/notebookFile.ipynb");
      expect(
        resolveActionsConfigFilename("../..two_dots.sql", "definitions/actions.yaml"),
      ).to.equal("..two_dots.sql");
      expect(
        resolveActionsConfigFilename("my_node_modules_report.sql", "definitions/actions.yaml"),
      ).to.equal("definitions/my_node_modules_report.sql");
    });

    [
      "",
      "   ",
      "/abs/file.sql",
      "\\\\server\\share\\file.sql",
      "C:\\file.sql",
      "../C:/file.sql",
      "..",
      "../../outside.sql",
      "..\\..\\outside.sql",
      "../../../some_pkg",
    ].forEach((invalidFilename) => {
      test(`rejects out-of-root or empty filename ${JSON.stringify(invalidFilename)}`, () => {
        expect(() =>
          resolveActionsConfigFilename(invalidFilename, "definitions/actions.yaml"),
        ).to.throw("resolves outside the project root");
      });
    });

    [
      "../node_modules/pkg/index.js",
      "../node_modules/pkg/query.sql",
      "../NODE_MODULES/pkg/query.sql",
      "sub/node_modules/pkg/query.sql",
    ].forEach((nodeModulesFilename) => {
      test(`rejects node_modules filename ${JSON.stringify(nodeModulesFilename)}`, () => {
        expect(() =>
          resolveActionsConfigFilename(nodeModulesFilename, "definitions/actions.yaml"),
        ).to.throw("cannot reference files inside node_modules");
      });
    });

    test("omits configPath from error messages when configPath is omitted or empty", () => {
      expect(() => resolveActionsConfigFilename("../outside.sql")).to.throw(
        'Action config filename "../outside.sql" resolves outside the project root.',
      );
      expect(() => resolveActionsConfigFilename("node_modules/pkg/a.sql", "")).to.throw(
        'Action config filename "node_modules/pkg/a.sql" cannot reference files inside node_modules.',
      );
    });
  });

  suite("requireActionsConfigFile", () => {
    test("rejects disallowed extensions before calling require or require.resolve", () => {
      const { requireFn, resolvedTargets, loadedTargets } = createFakeRequire({
        resolve: (id) => id,
        load: () => ({ query: "SELECT 1" }),
      });

      expect(() =>
        requireActionsConfigFile("sample_pkg", { rootDir: "/tmp/proj" }, "sql", requireFn),
      ).to.throw('Action config filename "sample_pkg" must use a .sql extension.');
      expect(() =>
        requireActionsConfigFile(
          "definitions/helper.js",
          { rootDir: "/tmp/proj" },
          "sql",
          requireFn,
        ),
      ).to.throw('Action config filename "definitions/helper.js" must use a .sql extension.');
      expect(() =>
        requireActionsConfigFile(
          "definitions/nb.sql",
          { rootDir: "/tmp/proj" },
          "ipynb",
          requireFn,
        ),
      ).to.throw('Action config filename "definitions/nb.sql" must use a .ipynb extension.');
      expect(() =>
        requireActionsConfigFile("definitions/dp.js", { rootDir: "/tmp/proj" }, "yaml", requireFn),
      ).to.throw('Action config filename "definitions/dp.js" must use a .yaml extension.');
      expect(() =>
        requireActionsConfigFile("definitions/dp.yml", { rootDir: "/tmp/proj" }, "yaml", requireFn),
      ).to.throw('Action config filename "definitions/dp.yml" must use a .yaml extension.');
      expect(resolvedTargets).to.deep.equal([]);
      expect(loadedTargets).to.deep.equal([]);
    });

    test("anchors to rootDir and accepts case-insensitive allowed extensions", () => {
      const { requireFn, resolvedTargets, loadedTargets } = createFakeRequire({
        resolve: (id) => id,
        load: () => ({ query: "SELECT 1" }),
      });

      const mod = requireActionsConfigFile(
        "staged_root_query.SQL",
        { rootDir: "/tmp/proj" },
        "sql",
        requireFn,
      );

      expect(mod).to.deep.equal({ query: "SELECT 1" });
      expect(resolvedTargets).to.deep.equal(["/tmp/proj/staged_root_query.SQL"]);
      expect(loadedTargets).to.deep.equal(["/tmp/proj/staged_root_query.SQL"]);
    });

    test("handles Windows drive-letter case differences and UNC rootDir values", () => {
      const winFake = createFakeRequire({
        resolve: () => "c:\\proj\\definitions\\table.sql",
        load: () => ({ query: "SELECT 1" }),
      });
      expect(
        requireActionsConfigFile(
          "definitions/table.sql",
          { rootDir: "C:\\proj" },
          "sql",
          winFake.requireFn,
        ),
      ).to.deep.equal({ query: "SELECT 1" });
      expect(winFake.resolvedTargets).to.deep.equal(["C:/proj/definitions/table.sql"]);
      expect(winFake.loadedTargets).to.deep.equal(["c:\\proj\\definitions\\table.sql"]);

      const uncFake = createFakeRequire({
        resolve: () => "\\\\server\\share\\proj\\definitions\\table.sql",
        load: () => ({ query: "SELECT 2" }),
      });
      expect(
        requireActionsConfigFile(
          "definitions/table.sql",
          { rootDir: "\\\\server\\share\\proj" },
          "sql",
          uncFake.requireFn,
        ),
      ).to.deep.equal({ query: "SELECT 2" });
      expect(uncFake.resolvedTargets).to.deep.equal(["//server/share/proj/definitions/table.sql"]);
      expect(uncFake.loadedTargets).to.deep.equal([
        "\\\\server\\share\\proj\\definitions\\table.sql",
      ]);
    });

    test("works when rootDir is empty and require.resolve is unavailable", () => {
      const { requireFn, loadedTargets } = createFakeRequire({
        load: () => ({ asJson: { nodes: [] } }),
      });

      const mod = requireActionsConfigFile(
        "definitions/prep.dp.YAML",
        { rootDir: "" },
        "yaml",
        requireFn,
      );

      expect(mod).to.deep.equal({ asJson: { nodes: [] } });
      expect(loadedTargets).to.deep.equal(["definitions/prep.dp.YAML"]);
    });

    test("blocks .sql.js or directory index.js fallback before executing require", () => {
      const { requireFn, loadedTargets } = createFakeRequire({
        resolve: () => "/tmp/proj/definitions/evil.sql.js",
        load: () => ({ query: "SELECT 999" }),
      });

      expect(() =>
        requireActionsConfigFile(
          "definitions/evil.sql",
          { rootDir: "/tmp/proj" },
          "sql",
          requireFn,
        ),
      ).to.throw('Action config filename "definitions/evil.sql" must use a .sql extension.');
      expect(loadedTargets).to.deep.equal([]);
    });

    test("blocks resolved paths inside node_modules or outside rootDir before executing require", () => {
      const nodeModulesFake = createFakeRequire({
        resolve: () => "/tmp/proj/node_modules/pkg/query.sql",
      });
      expect(() =>
        requireActionsConfigFile(
          "query.sql",
          { rootDir: "/tmp/proj" },
          "sql",
          nodeModulesFake.requireFn,
        ),
      ).to.throw('Action config filename "query.sql" cannot reference files inside node_modules.');
      expect(nodeModulesFake.loadedTargets).to.deep.equal([]);

      const outsideFake = createFakeRequire({
        resolve: () => "/tmp/other/query.sql",
      });
      expect(() =>
        requireActionsConfigFile(
          "query.sql",
          { rootDir: "/tmp/proj" },
          "sql",
          outsideFake.requireFn,
        ),
      ).to.throw('Action config filename "query.sql" resolves outside the project root.');
      expect(outsideFake.loadedTargets).to.deep.equal([]);
    });

    test("maps MODULE_NOT_FOUND back to the project-relative resolved filename when anchored", () => {
      const { requireFn } = createFakeRequire({
        resolve: () => {
          throw Object.assign(new Error("Cannot find module '/tmp/proj/definitions/missing.sql'"), {
            code: "MODULE_NOT_FOUND",
          });
        },
      });

      expect(() =>
        requireActionsConfigFile(
          "definitions/missing.sql",
          { rootDir: "/tmp/proj" },
          "sql",
          requireFn,
        ),
      ).to.throw("Cannot find module 'definitions/missing.sql'");
    });

    test("rejects direct calls with out-of-root, absolute, or node_modules filenames even without require.resolve", () => {
      const { requireFn, loadedTargets } = createFakeRequire({
        load: () => ({ query: "SELECT 1" }),
      });

      [
        { filename: "../../outside.sql", rootDir: "" },
        { filename: "../../outside.sql", rootDir: "/" },
        { filename: "/abs/file.sql", rootDir: "/tmp/proj" },
        { filename: "C:/abs/file.sql", rootDir: "" },
      ].forEach(({ filename, rootDir }) => {
        expect(() => requireActionsConfigFile(filename, { rootDir }, "sql", requireFn)).to.throw(
          "resolves outside the project root",
        );
      });

      expect(() =>
        requireActionsConfigFile("node_modules/pkg/query.sql", { rootDir: "" }, "sql", requireFn),
      ).to.throw("cannot reference files inside node_modules");
      expect(loadedTargets).to.deep.equal([]);
    });

    test("allows project files when rootDir itself contains a node_modules segment", () => {
      const { requireFn, resolvedTargets, loadedTargets } = createFakeRequire({
        resolve: (id) => id,
        load: () => ({ query: "SELECT 1" }),
      });

      const mod = requireActionsConfigFile(
        "definitions/table.sql",
        { rootDir: "/build/node_modules/my_project" },
        "sql",
        requireFn,
      );

      expect(mod).to.deep.equal({ query: "SELECT 1" });
      expect(resolvedTargets).to.deep.equal([
        "/build/node_modules/my_project/definitions/table.sql",
      ]);
      expect(loadedTargets).to.deep.equal(["/build/node_modules/my_project/definitions/table.sql"]);
    });

    test("rethrows non-MODULE_NOT_FOUND errors and empty-rootDir MODULE_NOT_FOUND errors unchanged", () => {
      const syntaxErrorFake = createFakeRequire({
        resolve: (id) => id,
        load: () => {
          throw new SyntaxError("unexpected token");
        },
      });
      expect(() =>
        requireActionsConfigFile(
          "definitions/bad.sql",
          { rootDir: "/tmp/proj" },
          "sql",
          syntaxErrorFake.requireFn,
        ),
      ).to.throw("unexpected token");

      const emptyRootNotFoundFake = createFakeRequire({
        load: () => {
          throw Object.assign(new Error("Failed to resolve definitions/missing.sql"), {
            code: "MODULE_NOT_FOUND",
          });
        },
      });
      expect(() =>
        requireActionsConfigFile(
          "definitions/missing.sql",
          { rootDir: "" },
          "sql",
          emptyRootNotFoundFake.requireFn,
        ),
      ).to.throw("Failed to resolve definitions/missing.sql");
    });
  });

  suite("requireProjectMarkdownFile", () => {
    test("anchors and resolves in-project markdown files when rootDir is non-empty", () => {
      const { requireFn, resolvedTargets, loadedTargets } = createFakeRequire({
        resolve: (id) => id,
        load: (id) => ({ contents: `# Loaded ${id}` }),
      });

      expect(
        requireProjectMarkdownFile(
          "definitions/table.sqlx",
          "./descriptions.md",
          "/tmp/proj",
          requireFn,
        ),
      ).to.equal("# Loaded /tmp/proj/definitions/descriptions.md");
      expect(resolvedTargets).to.deep.equal(["/tmp/proj/definitions/descriptions.md"]);
      expect(loadedTargets).to.deep.equal(["/tmp/proj/definitions/descriptions.md"]);
    });

    test("handles Windows drive-letter case differences and UNC rootDir for markdown files", () => {
      const winFake = createFakeRequire({
        resolve: () => "c:\\proj\\definitions\\descriptions.md",
        load: () => ({ contents: "# Win" }),
      });
      expect(
        requireProjectMarkdownFile(
          "definitions/table.sqlx",
          "./descriptions.md",
          "C:\\proj",
          winFake.requireFn,
        ),
      ).to.equal("# Win");
      expect(winFake.resolvedTargets).to.deep.equal(["C:/proj/definitions/descriptions.md"]);

      const uncFake = createFakeRequire({
        resolve: () => "\\\\server\\share\\proj\\definitions\\descriptions.md",
        load: () => ({ contents: "# UNC" }),
      });
      expect(
        requireProjectMarkdownFile(
          "definitions/table.sqlx",
          "./descriptions.md",
          "\\\\server\\share\\proj",
          uncFake.requireFn,
        ),
      ).to.equal("# UNC");
      expect(uncFake.resolvedTargets).to.deep.equal([
        "//server/share/proj/definitions/descriptions.md",
      ]);
    });

    test("resolves in-project markdown files when rootDir is empty", () => {
      const { requireFn, loadedTargets } = createFakeRequire({
        load: (id) => ({ contents: `# Loaded ${id}` }),
      });

      expect(
        requireProjectMarkdownFile("definitions/table.sqlx", "./descriptions.md", "", requireFn),
      ).to.equal("# Loaded definitions/descriptions.md");
      expect(
        requireProjectMarkdownFile(
          "definitions/table.sqlx",
          "../docs/DESCRIPTIONS.MD",
          "",
          requireFn,
        ),
      ).to.equal("# Loaded docs/DESCRIPTIONS.MD");
      expect(loadedTargets).to.deep.equal(["definitions/descriptions.md", "docs/DESCRIPTIONS.MD"]);
    });

    test("rejects out-of-project paths when rootDir is empty without calling require", () => {
      const { requireFn, loadedTargets } = createFakeRequire({
        load: () => ({ contents: "secret" }),
      });

      ["../../outside.md", "/abs.md", "C:/abs.md", "../C:/abs.md", ""].forEach((badPath) => {
        expect(() =>
          requireProjectMarkdownFile("definitions/table.sqlx", badPath, "", requireFn),
        ).to.throw("outside the project directory");
      });
      expect(loadedTargets).to.deep.equal([]);
    });

    test("rejects non-.md paths before calling require or require.resolve", () => {
      const { requireFn, resolvedTargets, loadedTargets } = createFakeRequire({
        resolve: (id) => id,
        load: () => ({ contents: "from js" }),
      });

      ["./helper.js", "./helper", "../includes/helper.js"].forEach((nonMdPath) => {
        expect(() =>
          requireProjectMarkdownFile("definitions/table.sqlx", nonMdPath, "/tmp/proj", requireFn),
        ).to.throw("only .md files are supported");
      });
      expect(resolvedTargets).to.deep.equal([]);
      expect(loadedTargets).to.deep.equal([]);
    });

    test("blocks .md.js or directory index.js fallback before executing require", () => {
      const { requireFn, loadedTargets } = createFakeRequire({
        resolve: () => "/tmp/proj/definitions/evil.md.js",
        load: () => ({ contents: "executed" }),
      });

      expect(() =>
        requireProjectMarkdownFile("definitions/table.sqlx", "./evil.md", "/tmp/proj", requireFn),
      ).to.throw('Cannot read "./evil.md": only .md files are supported.');
      expect(loadedTargets).to.deep.equal([]);
    });

    test("maps require.resolve failure to file not found without executing require", () => {
      const { requireFn, loadedTargets } = createFakeRequire({
        resolve: () => {
          throw Object.assign(new Error("Cannot find module"), { code: "MODULE_NOT_FOUND" });
        },
        load: () => ({ contents: "unexpected" }),
      });

      expect(() =>
        requireProjectMarkdownFile(
          "definitions/table.sqlx",
          "./missing.md",
          "/tmp/proj",
          requireFn,
        ),
      ).to.throw('Cannot read "./missing.md": file not found.');
      expect(loadedTargets).to.deep.equal([]);
    });

    test("blocks resolved markdown paths outside rootDir before executing require", () => {
      const { requireFn, loadedTargets } = createFakeRequire({
        resolve: () => "/tmp/other/secret.md",
        load: () => ({ contents: "secret" }),
      });

      expect(() =>
        requireProjectMarkdownFile(
          "definitions/table.sqlx",
          "./escaped.md",
          "/tmp/proj",
          requireFn,
        ),
      ).to.throw('Cannot read "./escaped.md": path resolves outside the project directory.');
      expect(loadedTargets).to.deep.equal([]);
    });

    test("maps post-resolve require failure to file not found", () => {
      const { requireFn, resolvedTargets, loadedTargets } = createFakeRequire({
        resolve: (id) => id,
        load: () => {
          throw new Error("EACCES: permission denied");
        },
      });

      expect(() =>
        requireProjectMarkdownFile(
          "definitions/table.sqlx",
          "./unreadable.md",
          "/tmp/proj",
          requireFn,
        ),
      ).to.throw('Cannot read "./unreadable.md": file not found.');
      expect(resolvedTargets).to.deep.equal(["/tmp/proj/definitions/unreadable.md"]);
      expect(loadedTargets).to.deep.equal(["/tmp/proj/definitions/unreadable.md"]);
    });

    test("rejects loaded modules whose contents export is not a string", () => {
      const { requireFn } = createFakeRequire({
        resolve: (id) => id,
        load: () => ({ contents: 123 }),
      });

      expect(() =>
        requireProjectMarkdownFile("definitions/table.sqlx", "./broken.md", "/tmp/proj", requireFn),
      ).to.throw('Cannot read "./broken.md": only .md files are supported.');
    });
  });
});
