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

  suite("indexAssertion", () => {
    const compilationSql = new CompilationSql({ defaultSchema: "dataset" }, "3.0.0");
    const indexAssertion = (keys: string[]) => compilationSql.indexAssertion("`t`", keys);
    const expectedSql = (columns: string, groupBy: string) => `
SELECT
  *
FROM (
  SELECT
    ${columns},
    COUNT(1) AS index_row_count
  FROM \`t\`
  GROUP BY ${groupBy}
  ) AS data
WHERE index_row_count > 1
`;

    [
      ["user_id"],
      ["user_id", "info.id"],
      ["`info`.`id`", "other.name"],
      ["info . id", "event_ts"],
      ["unique_key_1"],
      ["a, b"],
      ["(info).id"],
      ["DATE(event_ts) AS event_date"],
      ["info.id", "other.id", "DATE(event_ts)"],
    ].forEach((keys) => {
      test(`keeps the SQL unchanged for ${keys.join(", ")}`, () => {
        expect(indexAssertion(keys)).equals(expectedSql(keys.join(", "), keys.join(", ")));
      });
    });

    [
      {
        description: "fields of different structs with the same name",
        keys: ["info.id", "other.id"],
        expected: expectedSql("info.id, other.id AS unique_key_2", "1, 2"),
      },
      {
        description: "field names that differ only in case",
        keys: ["info.id", "other.ID"],
        expected: expectedSql("info.id, other.ID AS unique_key_2", "1, 2"),
      },
      {
        description: "backticked field paths",
        keys: ["`info`.`id`", "other.id"],
        expected: expectedSql("`info`.`id`, other.id AS unique_key_2", "1, 2"),
      },
      {
        description: "a path with spaces around the dot",
        keys: ["info . id", "other.id"],
        expected: expectedSql("info . id, other.id AS unique_key_2", "1, 2"),
      },
      {
        description: "a column named index_row_count",
        keys: ["index_row_count"],
        expected: expectedSql("index_row_count AS unique_key_1", "1"),
      },
      {
        description: "a repeated key",
        keys: ["user_id", "user_id"],
        expected: expectedSql("user_id, user_id AS unique_key_2", "1, 2"),
      },
      {
        description: "an alias that would repeat a key's name in another case",
        keys: ["a.id", "b.id", "UNIQUE_KEY_2", "c.unique_key_3"],
        expected: expectedSql(
          "a.id, b.id AS unique_key_4, UNIQUE_KEY_2, c.unique_key_3",
          "1, 2, 3, 4",
        ),
      },
    ].forEach(({ description, keys, expected }) => {
      test(`aliases clashing keys and groups by position for ${description}`, () => {
        expect(indexAssertion(keys)).equals(expected);
      });
    });
  });
});
