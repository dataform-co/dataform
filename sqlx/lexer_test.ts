import { expect } from "chai";

import { SyntaxTreeNode, SyntaxTreeNodeType } from "df/sqlx/lexer";
import { suite, test } from "df/testing";

suite("@dataform/sqlx", () => {
  suite("syntax tree construction", () => {
    test("SQL strings don't affect the tree", () => {
      const actual = SyntaxTreeNode.create("SELECT SUM(IF(track.event = 'example', 1, 0)) js { }");
      const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        "SELECT SUM(IF(track.event = ",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_LITERAL_STRING, ["'example'"]),
        ", 1, 0)) ",
        new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT, ["js { }"]),
      ]);
      expect(actual.equals(expected)).equals(true);
    });
    test("inline js blocks tokenized", () => {
      const actual = SyntaxTreeNode.create("select * from ${ref('dab')}");
      const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        "select * from ",
        new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER, [
          "${ref('dab')}",
        ]),
      ]);
      expect(actual.equals(expected)).equals(true);
    });
    test("inline js blocks tokenized correctly if string present beforehand", () => {
      const actual = SyntaxTreeNode.create('select regexp("^/([0-9]+)\\"/.*", ${ref("dab")})');
      const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        "select regexp(",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_LITERAL_STRING, ['"^/([0-9]+)\\"/.*"']),
        ", ",
        new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER, [
          '${ref("dab")}',
        ]),
        ")",
      ]);
      expect(actual.equals(expected)).equals(true);
    });
    test("double-quoted SQL strings tokenize embedded JS placeholders with template backticks", () => {
      const actual = SyntaxTreeNode.create('SELECT "${`hello`}" AS v');
      const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        "SELECT ",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_LITERAL_STRING, [
          '"',
          new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER, [
            "${`hello`}",
          ]),
          '"',
        ]),
        " AS v",
      ]);
      expect(actual.equals(expected)).equals(true);
    });
    test("double-quoted SQL strings keep inner quotes inside JS placeholders from terminating the string", () => {
      const actual = SyntaxTreeNode.create('SELECT "${\'a"b\'}" AS v\n-- comment with ${1 + 1}');
      const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        "SELECT ",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_LITERAL_STRING, [
          '"',
          new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER, [
            "${'a\"b'}",
          ]),
          '"',
        ]),
        " AS v\n",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_COMMENT, ["-- comment with ${1 + 1}"]),
      ]);
      expect(actual.equals(expected)).equals(true);
    });
    test("JS template strings handle escaped dollar-brace without closing brace", () => {
      const actual = SyntaxTreeNode.create("js { const msg = `price is \\${amount`; }\nSELECT 1");
      const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT, [
          "js { const msg = `price is \\${amount`; }",
        ]),
        "\nSELECT 1",
      ]);
      expect(actual.equals(expected)).equals(true);
    });
    test("JS template strings handle escaped backticks before closing braces", () => {
      const actual = SyntaxTreeNode.create(
        "js { const msg = `tick \\` and brace } end`; }\nSELECT 1",
      );
      const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT, [
          "js { const msg = `tick \\` and brace } end`; }",
        ]),
        "\nSELECT 1",
      ]);
      expect(actual.equals(expected)).equals(true);
    });
    test("JS template strings respect backslash parity before backticks and interpolations", () => {
      const actual = SyntaxTreeNode.create(
        "js { const a = `path\\\\`; const b = `\\\\${x}`; const c = `\\\\\\${y`; const d = `\\\\\\` } end`; }\nSELECT 1",
      );
      const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT, [
          "js { const a = `path\\\\`; const b = `\\\\",
          new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT, ["${x}"]),
          "`; const c = `\\\\\\${y`; const d = `\\\\\\` } end`; }",
        ]),
        "\nSELECT 1",
      ]);
      expect(actual.equals(expected)).equals(true);
    });
    test("JS and config blocks handle escape sequences and line continuations in quoted strings", () => {
      const actual = SyntaxTreeNode.create(
        'config { description: "line1\\n}line2\\t}\\u007d" }\n' +
          "js { const a = 'line1\\n}line2\\\n}'; const b = \"crlf\\\r\n}\"; }\n" +
          "SELECT 1",
      );
      const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT, [
          'config { description: "line1\\n}line2\\t}\\u007d" }',
        ]),
        "\n",
        new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT, [
          "js { const a = 'line1\\n}line2\\\n}'; const b = \"crlf\\\r\n}\"; }",
        ]),
        "\nSELECT 1",
      ]);
      expect(actual.equals(expected)).equals(true);
    });
    test("triple-single-quoted SQL strings handle escaped quotes and backslash parity", () => {
      for (const literal of [
        "'''abc\\''''",
        "'''a\\'''b'''",
        "'''abc\\\\'''",
        "'''abc\\\\\\''''",
      ]) {
        const actual = SyntaxTreeNode.create(`SELECT ${literal}\n-- comment with \${1 + 1}`);
        const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
          "SELECT ",
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_LITERAL_MULTILINE_STRING, [literal]),
          "\n",
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_COMMENT, ["-- comment with ${1 + 1}"]),
        ]);
        expect(actual.equals(expected), `Failed for literal: ${literal}`).equals(true);
      }

      const rawActual = SyntaxTreeNode.create("SELECT r'''a\\''''\n-- comment with ${1 + 1}");
      const rawExpected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        "SELECT r",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_LITERAL_MULTILINE_STRING, ["'''a\\''''"]),
        "\n",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_COMMENT, ["-- comment with ${1 + 1}"]),
      ]);
      expect(rawActual.equals(rawExpected)).equals(true);
    });
    test("triple-double-quoted SQL strings handle escaped quotes and backslash parity", () => {
      for (const literal of [
        '"""abc\\""""',
        '"""a\\"""b"""',
        '"""abc\\\\"""',
        '"""abc\\\\\\""""',
      ]) {
        const actual = SyntaxTreeNode.create(`SELECT ${literal}\n-- comment with \${1 + 1}`);
        const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
          "SELECT ",
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_LITERAL_MULTILINE_STRING, [literal]),
          "\n",
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_COMMENT, ["-- comment with ${1 + 1}"]),
        ]);
        expect(actual.equals(expected), `Failed for literal: ${literal}`).equals(true);
      }
    });
    test("inner SQL blocks share double-quoted and triple-quoted string escaping", () => {
      const actual = SyntaxTreeNode.create(
        "pre_operations {\n  SELECT \"${'a\"b'}\", '''abc\\''''\n  -- comment with ${1 + 1}\n}\nSELECT 1",
      );
      const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
          "pre_operations {\n  SELECT ",
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_LITERAL_STRING, [
            '"',
            new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER, [
              "${'a\"b'}",
            ]),
            '"',
          ]),
          ", ",
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_LITERAL_MULTILINE_STRING, ["'''abc\\''''"]),
          "\n  ",
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_COMMENT, ["-- comment with ${1 + 1}"]),
          "\n}",
        ]),
        "\nSELECT 1",
      ]);
      expect(actual.equals(expected)).equals(true);
    });
  });
});
