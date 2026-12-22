import { resolveJobLabels } from "df/cli/api/commands/run";
import * as dbadapters from "df/cli/api/dbadapters";
import { dataform } from "df/protos/ts";

export async function test(
  dbadapter: dbadapters.IDbAdapter,
  tests: dataform.ITest[],
  executionLabels?: { [label: string]: string },
): Promise<dataform.ITestResult[]> {
  return await Promise.all(tests.map((testCase) => runTest(dbadapter, testCase, executionLabels)));
}

async function runTest(
  dbadapter: dbadapters.IDbAdapter,
  testCase: dataform.ITest,
  executionLabels?: { [label: string]: string },
): Promise<dataform.ITestResult> {
  // TODO: Test results are currently limited to 1MB.
  // We should paginate test results to remove this limit.
  let actualResults;
  let expectedResults;
  const labels = resolveJobLabels(testCase.actionDescriptor, executionLabels);
  const executeOptions = {
    byteLimit: 1024 * 1024,
    ...(Object.keys(labels).length > 0 ? { bigquery: { labels } } : {}),
  };
  try {
    [actualResults, expectedResults] = await Promise.all([
      dbadapter.execute(testCase.testQuery, executeOptions),
      dbadapter.execute(testCase.expectedOutputQuery, executeOptions),
    ]);
  } catch (e) {
    return {
      name: testCase.name,
      successful: false,
      messages: [`Error thrown: ${e.message}.`],
    };
  }

  // Check row counts.
  if (actualResults.rows.length !== expectedResults.rows.length) {
    return {
      name: testCase.name,
      successful: false,
      messages: [
        `Expected ${expectedResults.rows.length} rows, but saw ${actualResults.rows.length} rows.`,
      ],
    };
  }
  // If the result set is empty and the number of actual rows is equal to the number of expected rows
  // (asserted above), this test is therefore successful.
  if (actualResults.rows.length === 0) {
    return {
      name: testCase.name,
      successful: true,
    };
  }

  // Check column sets.
  const actualColumns = Object.keys(actualResults.rows[0]);
  const expectedColumns = Object.keys(expectedResults.rows[0]);
  if (actualColumns.length !== expectedColumns.length) {
    return {
      name: testCase.name,
      successful: false,
      messages: [`Expected columns "${expectedColumns}", but saw "${actualColumns}".`],
    };
  }
  // We assume: (a) column order does not matter, and (b) column names are unique.
  for (const expectedColumn of expectedColumns) {
    if (
      !actualColumns.some(
        (actualColumn) => normalizeColumnName(actualColumn) === normalizeColumnName(expectedColumn),
      )
    ) {
      return {
        name: testCase.name,
        successful: false,
        messages: [`Expected columns "${expectedColumns}", but saw "${actualColumns}".`],
      };
    }
  }

  if (testCase.ignoreRowOrder) {
    const multisetMessages = compareRowsIgnoringOrder(
      actualResults.rows,
      expectedResults.rows,
      actualColumns,
    );
    return multisetMessages.length > 0
      ? { name: testCase.name, successful: false, messages: multisetMessages }
      : { name: testCase.name, successful: true };
  }

  // Check row contents.
  const rowMessages: string[] = [];
  for (let i = 0; i < actualResults.rows.length; i++) {
    const actualResultRow = normalizeRow(actualResults.rows[i]);
    const expectedResultRow = normalizeRow(expectedResults.rows[i]);

    for (const column of actualColumns) {
      const normalizedColumn = normalizeColumnName(column);
      const expectedValue = expectedResultRow[normalizedColumn];
      const actualValue = actualResultRow[normalizedColumn];
      // Null value check
      if (expectedValue === null && actualValue !== null) {
        rowMessages.push(
          `For row ${i} and column "${column}": expected null, but saw "${actualValue}".`,
        );
        break;
      }
      if (expectedValue !== null && actualValue === null) {
        rowMessages.push(
          `For row ${i} and column "${column}": expected "${expectedValue}", but saw null.`,
        );
        break;
      }
      if (typeof expectedValue !== typeof actualValue) {
        rowMessages.push(
          `For row ${i} and column "${column}": expected type "${typeof expectedValue}", but saw type "${typeof actualValue}".`,
        );
        break;
      }
      const comparableExpectedValue =
        typeof expectedValue === "object" ? JSON.stringify(expectedValue) : expectedValue;
      const comparableActualValue =
        typeof actualValue === "object" ? JSON.stringify(actualValue) : actualValue;
      if (comparableExpectedValue !== comparableActualValue) {
        rowMessages.push(
          `For row ${i} and column "${column}": expected "${comparableExpectedValue}", but saw "${comparableActualValue}".`,
        );
      }
    }
  }
  if (rowMessages.length > 0) {
    return {
      name: testCase.name,
      successful: false,
      messages: rowMessages,
    };
  }

  return {
    name: testCase.name,
    successful: true,
  };
}

function normalizeColumnName(name: string) {
  return name.toUpperCase();
}

function normalizeRow(row: any) {
  const newRow: { [col: string]: any } = {};
  Object.keys(row).forEach((colName) => {
    newRow[normalizeColumnName(colName)] = row[colName];
  });
  return newRow;
}

/** The most missing rows, and the most unexpected rows, listed when rows are compared as a multiset. */
const MAX_LISTED_ROWS = 10;

/**
 * Compares rows as a multiset: order is ignored, but each distinct row must appear the same number
 * of times. Two rows are the same exactly when the positional comparison in runTest would report no
 * difference between them.
 */
function compareRowsIgnoringOrder(actualRows: any[], expectedRows: any[], columns: string[]) {
  // For each distinct row, the first row seen on each side, so a row is shown as that side returned it.
  const counts = new Map<
    string,
    { rows: { expected?: any; actual?: any }; expected: number; actual: number }
  >();
  // NaN never equals itself under the positional rules, so each NaN gets its own key.
  let nanCount = 0;
  const nextNaNId = () => nanCount++;
  const countRow = (row: any, side: "expected" | "actual") => {
    const key = rowKey(row, columns, nextNaNId);
    const entry = counts.get(key) || { rows: {}, expected: 0, actual: 0 };
    entry[side]++;
    entry.rows[side] = entry.rows[side] ?? row;
    counts.set(key, entry);
  };
  expectedRows.forEach((row) => countRow(row, "expected"));
  actualRows.forEach((row) => countRow(row, "actual"));

  const missing = [...counts.values()].filter((entry) => entry.expected > entry.actual);
  const unexpected = [...counts.values()].filter((entry) => entry.actual > entry.expected);
  if (missing.length === 0 && unexpected.length === 0) {
    return [];
  }
  const sum = (entries: typeof missing, count: (entry: (typeof missing)[0]) => number) =>
    entries.reduce((total, entry) => total + count(entry), 0);
  const missingCount = sum(missing, (entry) => entry.expected - entry.actual);
  const unexpectedCount = sum(unexpected, (entry) => entry.actual - entry.expected);
  const messages = [
    `Ignoring row order, ${missingCount} expected ${pluralRows(missingCount)} ` +
      `${missingCount === 1 ? "was" : "were"} missing and ${unexpectedCount} unexpected ` +
      `${pluralRows(unexpectedCount)} ${unexpectedCount === 1 ? "was" : "were"} found.`,
  ];
  const listRows = (
    entries: typeof missing,
    label: string,
    side: "expected" | "actual",
    count: (entry: (typeof missing)[0]) => number,
  ) => {
    entries
      .slice(0, MAX_LISTED_ROWS)
      .forEach((entry) =>
        messages.push(
          `${label} row (expected ${entry.expected}, saw ${entry.actual}): ` +
            displayRow(entry.rows[side]),
        ),
      );
    const notListed = sum(entries.slice(MAX_LISTED_ROWS), count);
    if (notListed > 0) {
      messages.push(
        `... and ${notListed} more ${label.toLowerCase()} ${pluralRows(notListed)} not listed.`,
      );
    }
  };
  listRows(missing, "Missing", "expected", (entry) => entry.expected - entry.actual);
  listRows(unexpected, "Unexpected", "actual", (entry) => entry.actual - entry.expected);
  return messages;
}

/**
 * Returns a string that two rows share exactly when runTest's positional comparison would find no
 * difference between them: for each column, both values are null, or they have the same type and
 * the same value, with objects compared as JSON.
 */
function rowKey(row: any, columns: string[], nextNaNId: () => number): string {
  const normalizedRow = normalizeRow(row);
  return JSON.stringify(
    columns.map((column) => {
      const value = normalizedRow[normalizeColumnName(column)];
      if (value === null) {
        return ["null"];
      }
      if (typeof value === "number" && isNaN(value)) {
        return ["NaN", nextNaNId()];
      }
      if (typeof value === "object") {
        return ["object", JSON.stringify(value)];
      }
      // String() keeps distinct values of one type distinct, except -0 and 0, which === treats as
      // equal too.
      return [typeof value, String(value)];
    }),
  );
}

/** The most characters shown for one listed row. */
const MAX_DISPLAYED_ROW_LENGTH = 500;

/**
 * Shows a row as `{column: value, ...}`. Strings are quoted. Numbers are written as JavaScript
 * writes them, so Infinity, NaN and -0 stay visible. Objects (ARRAY, STRUCT, dates) are shown as
 * JSON, which is how they are compared. An object whose JSON is a single value, such as a NUMERIC
 * or BIGNUMERIC, is shown as `object(...)`, so it can't be confused with a string or number.
 */
function displayRow(row: any) {
  const shown =
    "{" +
    Object.keys(row)
      .map((column) => `${JSON.stringify(column)}: ${displayValue(row[column])}`)
      .join(", ") +
    "}";
  return shown.length > MAX_DISPLAYED_ROW_LENGTH
    ? `${shown.slice(0, MAX_DISPLAYED_ROW_LENGTH)}... (${
        shown.length - MAX_DISPLAYED_ROW_LENGTH
      } more characters)`
    : shown;
}

function displayValue(value: any): string {
  if (value === null) {
    return "null";
  }
  if (typeof value === "string") {
    return JSON.stringify(value);
  }
  if (typeof value === "number") {
    return Object.is(value, -0) ? "-0" : String(value);
  }
  if (typeof value === "object") {
    const json = JSON.stringify(value);
    return json?.startsWith("{") || json?.startsWith("[") ? json : `object(${json})`;
  }
  return String(value);
}

function pluralRows(count: number) {
  return count === 1 ? "row" : "rows";
}
