import { expect } from "chai";

import { parseBigqueryEvalError } from "df/cli/api/utils/error_parsing";
import { suite, test } from "df/testing";

suite("error_parsing", () => {
  suite("bigquery", () => {
    test("successfully extracts line and column", () => {
      const SAMPLE_BIGQUERY_ERROR = {
        message: "Syntax error: Unexpected identifier '[3:4]' at [2:1]",
      };
      const parsedError = parseBigqueryEvalError(SAMPLE_BIGQUERY_ERROR);
      expect(parsedError.errorLocation).to.deep.equal({ line: 2, column: 1 });
    });

    test("if no message, return", () => {
      const SAMPLE_BIGQUERY_ERROR = {
        message: "",
      };
      const parsedError = parseBigqueryEvalError(SAMPLE_BIGQUERY_ERROR);
      expect(parsedError.errorLocation).equals(null);
    });

    test("leaves errorLocation unset when message has no bracketed location", () => {
      const parsedError = parseBigqueryEvalError({
        message: "Not found: Dataset project-123:my_dataset",
      });
      expect(parsedError.errorLocation).equals(null);
    });

    test("leaves errorLocation unset when trailing brackets do not start with a line number", () => {
      const parsedError = parseBigqueryEvalError({
        message: "Error in [foo] near 42",
      });
      expect(parsedError.errorLocation).equals(null);
    });

    test("defaults column to 0 when only a line number is present in brackets", () => {
      const parsedError = parseBigqueryEvalError({
        message: "Syntax error at [5]",
      });
      expect(parsedError.errorLocation).to.deep.equal({ line: 5, column: 0 });
    });
  });
});
