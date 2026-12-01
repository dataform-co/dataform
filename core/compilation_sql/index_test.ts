import { expect } from "chai";

import { CompilationSql, quoteIdentifierPath } from "df/core/compilation_sql";
import { suite, test } from "df/testing";

suite("compilation_sql", () => {
  suite("quoteIdentifierPath", () => {
    test("leaves paths without special characters unchanged", () => {
      expect(quoteIdentifierPath("project.dataset.table")).equals("`project.dataset.table`");
      expect(quoteIdentifierPath("domain.com:project.dataset.my table-1")).equals(
        "`domain.com:project.dataset.my table-1`",
      );
    });

    test("escapes backticks", () => {
      expect(quoteIdentifierPath("project.dataset.ta`ble")).equals("`project.dataset.ta\\`ble`");
    });

    test("escapes backslashes before backticks", () => {
      expect(quoteIdentifierPath("table\\")).equals("`table\\\\`");
      expect(quoteIdentifierPath("ta\\`ble")).equals("`ta\\\\\\`ble`");
    });

    test("escapes line breaks", () => {
      expect(quoteIdentifierPath("ta\nb\rle")).equals("`ta\\nb\\rle`");
    });
  });

  suite("resolveTarget", () => {
    const compilationSql = new CompilationSql(
      { defaultDatabase: "default-project", defaultSchema: "default_dataset" },
      "3.0.0",
    );

    test("resolves the project, dataset and name of the target", () => {
      expect(
        compilationSql.resolveTarget({ database: "project", schema: "dataset", name: "table" }),
      ).equals("`project.dataset.table`");
    });

    test("falls back to the default project and dataset", () => {
      expect(compilationSql.resolveTarget({ name: "table" })).equals(
        "`default-project.default_dataset.table`",
      );
    });

    test("omits the project when neither the target nor the defaults set one", () => {
      expect(
        new CompilationSql({ defaultSchema: "default_dataset" }, "3.0.0").resolveTarget({
          name: "table",
        }),
      ).equals("`default_dataset.table`");
    });

    test("keeps a dataset containing '.' as is", () => {
      expect(
        compilationSql.resolveTarget({ database: "project", schema: "cata.log", name: "table" }),
      ).equals("`project.cata.log.table`");
    });

    [
      {
        field: "project",
        target: { database: "pro`ject\\", schema: "dataset", name: "table" },
        expected: "`pro\\`ject\\\\.dataset.table`",
      },
      {
        field: "dataset",
        target: { database: "project", schema: "data`set\\", name: "table" },
        expected: "`project.data\\`set\\\\.table`",
      },
      {
        field: "name",
        target: { database: "project", schema: "dataset", name: "ta`ble\\" },
        expected: "`project.dataset.ta\\`ble\\\\`",
      },
    ].forEach(({ field, target, expected }) => {
      test(`escapes backticks and backslashes in the ${field}`, () => {
        expect(compilationSql.resolveTarget(target)).equals(expected);
      });
    });
  });
});
