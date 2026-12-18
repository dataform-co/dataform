import { expect } from "chai";

import {
  FilterParseError,
  MAX_NESTING,
  matchesFilter,
  parseFilter,
} from "df/cli/api/commands/filter";
import { suite, test } from "df/testing";

const ACTIONS: Array<[string, string[]]> = [
  ["only_a", ["A"]],
  ["only_b", ["B"]],
  ["a_and_b", ["A", "B"]],
  ["a_b_c", ["A", "B", "C"]],
  ["only_c", ["C"]],
  ["none", []],
];

function select(filter: string): string[] {
  const parsed = parseFilter(filter);
  return ACTIONS.filter(([, tags]) => matchesFilter(parsed, tags)).map(([name]) => name);
}

suite("filter", () => {
  test("tag intersection, union and negation", () => {
    expect(select("tags:A AND tags:B")).deep.equals(["a_and_b", "a_b_c"]);
    expect(select("tags:A OR tags:B")).deep.equals(["only_a", "only_b", "a_and_b", "a_b_c"]);
    expect(select("tags:A AND NOT tags:C")).deep.equals(["only_a", "a_and_b"]);
    expect(select("tags:A AND -tags:C")).deep.equals(["only_a", "a_and_b"]);
    expect(select("NOT tags:A")).deep.equals(["only_b", "only_c", "none"]);
  });

  test("OR binds tighter than AND", () => {
    expect(select("tags:A AND tags:B OR tags:C")).deep.equals(["a_and_b", "a_b_c"]);
    expect(select("(tags:A AND tags:B) OR tags:C")).deep.equals(["a_and_b", "a_b_c", "only_c"]);
    expect(select("NOT tags:A OR tags:B")).deep.equals([
      "only_b",
      "a_and_b",
      "a_b_c",
      "only_c",
      "none",
    ]);
  });

  test("quoted values are literal", () => {
    expect(matchesFilter(parseFilter('tags:"AND"'), ["AND"])).equals(true);
    expect(matchesFilter(parseFilter('tags:""'), [""])).equals(true);
    expect(matchesFilter(parseFilter('tags:"daily-run"'), ["daily-run"])).equals(true);
    expect(matchesFilter(parseFilter('tags:"a\\"b\\\\c"'), ['a"b\\c'])).equals(true);
  });

  for (const invalid of [
    "",
    "  ",
    "A",
    "tags:A tags:B",
    "tags:A and tags:B",
    "name:x",
    "tags=A",
    "tags:fin*",
    'tags:"fin*"',
    'tags:"*"',
    "tags:AND",
    "tags:OR",
    "tags:NOT",
    "tags:*",
    "tags:v1.2",
    "tags:daily-run",
    "tags:'A'",
    'tags:"x\\ny"',
    "tags:A AND",
    "(tags:A",
    "(tags:A)AND(tags:B)",
    "NOT(tags:A)",
    "NOT NOT tags:A",
    "tags:A)",
  ]) {
    test(`rejects ${JSON.stringify(invalid)}`, () => {
      expect(() => parseFilter(invalid)).throws(FilterParseError);
    });
  }

  test("whitespace is allowed around ':'", () => {
    expect(matchesFilter(parseFilter("tags :A"), ["A"])).equals(true);
    expect(matchesFilter(parseFilter('tags: "x y"'), ["x y"])).equals(true);
  });

  test("NOT can be nested with parentheses", () => {
    expect(select("NOT (NOT tags:A)")).deep.equals(["only_a", "a_and_b", "a_b_c"]);
  });

  test("tabs and newlines count as whitespace", () => {
    expect(select("tags:A\tAND\ntags:B")).deep.equals(["a_and_b", "a_b_c"]);
  });

  test("negation and nesting with parentheses", () => {
    expect(select("-(tags:A OR tags:C)")).deep.equals(["only_b", "none"]);
    expect(select("((tags:A AND (tags:B OR tags:C)))")).deep.equals(["a_and_b", "a_b_c"]);
  });

  test("values starting with a digit can be matched when quoted", () => {
    expect(matchesFilter(parseFilter('tags:"2024"'), ["2024"])).equals(true);
    expect(matchesFilter(parseFilter("tags:v2024"), ["v2024"])).equals(true);
  });

  test(`parentheses can be nested ${MAX_NESTING} levels deep, but not more`, () => {
    const nested = (depth: number) => "(".repeat(depth) + "tags:A" + ")".repeat(depth);
    expect(matchesFilter(parseFilter(nested(MAX_NESTING)), ["A"])).equals(true);
    expect(() => parseFilter(nested(MAX_NESTING + 1))).throws(
      FilterParseError,
      `nested at most ${MAX_NESTING} levels deep`,
    );
  });

  test("a long AND chain doesn't overflow the stack", () => {
    const chain = Array.from({ length: 20000 }, (_, i) => `tags:t${i}`).join(" AND ");
    expect(matchesFilter(parseFilter(chain), ["t0"])).equals(false);
  });

  test("unquoted lower-case keywords are tag values, not operators", () => {
    expect(matchesFilter(parseFilter("tags:and"), ["and"])).equals(true);
  });

  for (const [filter, message] of [
    ["tags:daily-run", `tag values containing '-' must be double-quoted`],
    ["tags:v1.2", `tag values containing '.' must be double-quoted`],
    ["tags.x:a", "only the top-level field 'tags' is supported"],
    ["tags:a,b", "tag values containing it must be double-quoted"],
    ["tags:*", "'*' is not supported"],
    ["tags:'a'", "single quotes are not supported; use double quotes"],
    ["tags=a", "comparison operators are not supported"],
    ["tags:a > 1", "comparison operators are not supported"],
    ["NOT -tags:A", "'-' cannot directly follow NOT or '-'"],
    ["--tags:A", "'-' cannot directly follow NOT or '-'"],
    ["(tags:A)AND(tags:B)", "AND must be preceded by whitespace"],
    ["(tags:A) AND(tags:B)", "AND must be followed by whitespace"],
    ["tags:A AND tags:B OR", "expected a condition after OR"],
    ["AND tags:A", "expected a condition before AND"],
    ["NOT NOT tags:A", "use parentheses, e.g. NOT (NOT tags:x)"],
    ["NOT(tags:A)", "NOT must be followed by whitespace"],
    ["tags:A and tags:B", "write AND instead of 'and'"],
    ["(tags:A or tags:B)", "write OR instead of 'or'"],
    ["not tags:A", "write NOT instead of 'not'"],
    ["tags:AND", "quote it to match a tag with that name"],
    ["tags:A tags:B", "join conditions with AND or OR"],
    ["tags:A)", "unmatched ')'"],
    ["name:x", "only 'tags' is supported"],
    ['tags:"fin*"', "'*' is not supported"],
    ["tags:2024", `tag values starting with a digit must be double-quoted, e.g. tags:"2024"`],
    ["tags:1a", "starting with a digit must be double-quoted"],
    ["NOT", "expected a condition after NOT"],
    ["tags:A AND NOT", "expected a condition after NOT"],
    ["(tags:A AND)", "expected a condition after AND"],
    ["(tags:A AND NOT)", "expected a condition after NOT"],
    ['tags:"a"(', "expected whitespace or ')' after the quoted tag"],
    ["name :x", "only 'tags' is supported"],
  ]) {
    test(`explains why ${JSON.stringify(filter)} is rejected`, () => {
      expect(() => parseFilter(filter)).throws(FilterParseError, message);
    });
  }

  test("errors report a 1-based position", () => {
    expect(() => parseFilter("tags:A AND name:x")).throws("Invalid filter at position 12:");
    expect(() => parseFilter("(tags:A AND NOT)")).throws(
      "Invalid filter at position 16: expected a condition after NOT",
    );
  });
});
