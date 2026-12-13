import { BigQuery } from "@google-cloud/bigquery";
import { expect } from "chai";

import { test as runTests } from "df/cli/api/commands/test";
import * as dbadapters from "df/cli/api/dbadapters";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";

function fakeDbAdapter(resultsByQuery: { [query: string]: any[] }): dbadapters.IDbAdapter {
  return {
    execute: async (query: string) => ({ rows: resultsByQuery[query], metadata: {} }),
  } as any;
}

async function runOne(
  actualRows: any[],
  expectedRows: any[],
  ignoreRowOrder?: boolean,
): Promise<dataform.ITestResult> {
  const [result] = await runTests(fakeDbAdapter({ actual: actualRows, expected: expectedRows }), [
    { name: "t", testQuery: "actual", expectedOutputQuery: "expected", ignoreRowOrder },
  ]);
  return result;
}

suite("test command", () => {
  suite("positional comparison (ignoreRowOrder unset or false)", () => {
    test("reports reordered rows by position, as before", async () => {
      const rows: [any[], any[]] = [
        [
          { k: "b", v: 2 },
          { k: "a", v: 1 },
        ],
        [
          { k: "a", v: 1 },
          { k: "b", v: 2 },
        ],
      ];
      const result = await runOne(...rows);
      expect(await runOne(...rows, false)).deep.equals(result);
      expect(result).deep.equals({
        name: "t",
        successful: false,
        messages: [
          `For row 0 and column "k": expected "a", but saw "b".`,
          `For row 0 and column "v": expected "1", but saw "2".`,
          `For row 1 and column "k": expected "b", but saw "a".`,
          `For row 1 and column "v": expected "2", but saw "1".`,
        ],
      });
    });
  });

  suite("ignoreRowOrder", () => {
    test("passes when rows only differ in order", async () => {
      const result = await runOne(
        [
          { k: "b", v: 2 },
          { k: "a", v: 1 },
          { k: "c", v: null },
        ],
        [
          { k: "c", v: null },
          { k: "a", v: 1 },
          { k: "b", v: 2 },
        ],
        true,
      );
      expect(result).deep.equals({ name: "t", successful: true });
    });

    test("matches column names regardless of case and column order", async () => {
      const result = await runOne(
        [
          { V: 1, K: "a" },
          { V: 2, K: "b" },
        ],
        [
          { k: "b", v: 2 },
          { k: "a", v: 1 },
        ],
        true,
      );
      expect(result).deep.equals({ name: "t", successful: true });
    });

    test("compares duplicates by count", async () => {
      const result = await runOne(
        [{ k: "a" }, { k: "a" }, { k: "b" }],
        [{ k: "a" }, { k: "b" }, { k: "b" }],
        true,
      );
      expect(result).deep.equals({
        name: "t",
        successful: false,
        messages: [
          "Ignoring row order, 1 expected row was missing and 1 unexpected row was found.",
          `Missing row (expected 2, saw 1): {"k": "b"}`,
          `Unexpected row (expected 1, saw 2): {"k": "a"}`,
        ],
      });
      // The row-count check still runs first.
      expect((await runOne([{ k: "a" }], [{ k: "a" }, { k: "a" }], true)).messages).deep.equals([
        "Expected 2 rows, but saw 1 rows.",
      ]);
    });

    test("reports a wrong value as one missing and one unexpected row", async () => {
      const result = await runOne(
        [
          { k: "a", v: 1 },
          { k: "b", v: 3 },
        ],
        [
          { k: "b", v: 2 },
          { k: "a", v: 1 },
        ],
        true,
      );
      expect(result.messages).deep.equals([
        "Ignoring row order, 1 expected row was missing and 1 unexpected row was found.",
        `Missing row (expected 1, saw 0): {"k": "b", "v": 2}`,
        `Unexpected row (expected 0, saw 1): {"k": "b", "v": 3}`,
      ]);
    });

    test("uses the positional value rules", async () => {
      // Each pair differs under the positional rules, so it must differ here too: null vs "null",
      // number vs string, NaN, which never equals itself, and ARRAY elements in another order.
      for (const [i, [actual, expected]] of [
        [null, "null"],
        [1, "1"],
        [NaN, NaN],
        [
          [2, 1],
          [1, 2],
        ],
      ].entries()) {
        const positional = await runOne([{ v: actual }], [{ v: expected }]);
        const multiset = await runOne([{ v: actual }], [{ v: expected }], true);
        expect(positional.successful, `pair ${i}`).equals(false);
        expect(multiset.successful, `pair ${i}`).equals(false);
      }
      // And each pair matches under the positional rules, so it must match here too: -0 and 0,
      // and objects (ARRAY, STRUCT, NUMERIC, dates) that serialize to the same JSON.
      for (const [i, [actual, expected]] of [
        [-0, 0],
        [
          [1, 2],
          [1, 2],
        ],
        [
          { a: 1, b: [{ c: "x" }] },
          { a: 1, b: [{ c: "x" }] },
        ],
        [{ toJSON: () => "1.10" }, { toJSON: () => "1.10" }],
      ].entries()) {
        const positional = await runOne([{ v: actual }], [{ v: expected }]);
        const multiset = await runOne([{ v: actual }], [{ v: expected }], true);
        expect(positional.successful, `pair ${i}`).equals(true);
        expect(multiset.successful, `pair ${i}`).equals(true);
      }
    });

    test("caps the rows it lists, counting duplicates in the rows not listed", async () => {
      // 12 distinct missing rows, the last missing twice, so 2 distinct rows (3 rows) aren't listed.
      // 11 distinct unexpected rows, the first found 3 times, so 1 row isn't listed.
      const expected = [...Array.from({ length: 12 }, (_, i) => ({ v: i })), { v: 11 }];
      const actual = [
        ...Array.from({ length: 11 }, (_, i) => ({ v: i + 100 })),
        { v: 100 },
        { v: 100 },
      ];
      const result = await runOne(actual, expected, true);
      expect(result.messages.length).equals(1 + 10 + 1 + 10 + 1);
      expect(result.messages[0]).equals(
        "Ignoring row order, 13 expected rows were missing and 13 unexpected rows were found.",
      );
      expect(result.messages[11]).equals("... and 3 more missing rows not listed.");
      expect(result.messages[12]).equals(`Unexpected row (expected 0, saw 3): {"v": 100}`);
      expect(result.messages[22]).equals("... and 1 more unexpected row not listed.");
    });

    test("shows values that JSON can't, and caps long rows", async () => {
      const result = await runOne(
        [{ v: Infinity }, { v: -0 }, { v: "1" }],
        [{ v: -Infinity }, { v: NaN }, { v: 1 }],
        true,
      );
      expect(result.messages).deep.equals([
        "Ignoring row order, 3 expected rows were missing and 3 unexpected rows were found.",
        `Missing row (expected 1, saw 0): {"v": -Infinity}`,
        `Missing row (expected 1, saw 0): {"v": NaN}`,
        `Missing row (expected 1, saw 0): {"v": 1}`,
        `Unexpected row (expected 0, saw 1): {"v": Infinity}`,
        `Unexpected row (expected 0, saw 1): {"v": -0}`,
        `Unexpected row (expected 0, saw 1): {"v": "1"}`,
      ]);
      const long = await runOne([{ v: "x".repeat(1000) }], [{ v: "y" }], true);
      expect(long.messages[2]).equals(
        `Unexpected row (expected 0, saw 1): {"v": "${"x".repeat(493)}... (509 more characters)`,
      );
    });

    test("distinguishes decimal objects from strings", async () => {
      for (const type of ["NUMERIC", "BIGNUMERIC"]) {
        const actualRows = BigQuery.mergeSchemaWithRows_(
          { fields: [{ name: "v", type }] },
          [{ f: [{ v: "1.1" }] }],
          { wrapIntegers: false },
        );
        const result = await runOne(actualRows, [{ v: "1.1" }], true);

        expect(result.messages, type).deep.equals([
          "Ignoring row order, 1 expected row was missing and 1 unexpected row was found.",
          'Missing row (expected 1, saw 0): {"v": "1.1"}',
          'Unexpected row (expected 0, saw 1): {"v": object("1.1")}',
        ]);
      }
    });

    test("shows each row as its own side returned it", async () => {
      const result = await runOne([{ K: "a" }, { K: "a" }], [{ k: "a" }, { k: "b" }], true);
      expect(result.messages).deep.equals([
        "Ignoring row order, 1 expected row was missing and 1 unexpected row was found.",
        `Missing row (expected 1, saw 0): {"k": "b"}`,
        `Unexpected row (expected 1, saw 2): {"K": "a"}`,
      ]);
    });
  });
});
