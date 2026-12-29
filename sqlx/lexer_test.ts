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
    test("SyntaxTreeNode.isClosed() distinguishes closed and unclosed placeholder nodes", () => {
      const closedRoot = SyntaxTreeNode.create("SELECT ${a}, '${b}'");
      const topLevelPlaceholder = closedRoot
        .children()
        .find(
          (child): child is SyntaxTreeNode =>
            SyntaxTreeNode.isSyntaxTreeNode(child) &&
            child.type === SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER,
        );
      expect(topLevelPlaceholder?.isClosed()).equals(true);

      const sqlString = closedRoot
        .children()
        .find(
          (child): child is SyntaxTreeNode =>
            SyntaxTreeNode.isSyntaxTreeNode(child) &&
            child.type === SyntaxTreeNodeType.SQL_LITERAL_STRING,
        );
      const nestedPlaceholder = sqlString
        ?.children()
        .find(
          (child): child is SyntaxTreeNode =>
            SyntaxTreeNode.isSyntaxTreeNode(child) &&
            child.type === SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER,
        );
      expect(nestedPlaceholder?.isClosed()).equals(true);

      for (const unclosed of [
        "SELECT ${a",
        "SELECT ${a // }",
        "SELECT ${ { a: 1 }",
        "SELECT '${a'",
      ]) {
        const root = SyntaxTreeNode.create(unclosed);
        const placeholders: SyntaxTreeNode[] = [];
        const collect = (node: SyntaxTreeNode) => {
          for (const child of node.children()) {
            if (!SyntaxTreeNode.isSyntaxTreeNode(child)) {
              continue;
            }
            if (child.type === SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER) {
              placeholders.push(child);
            }
            collect(child);
          }
        };
        collect(root);
        expect(placeholders.length, `Expected placeholder in: ${unclosed}`).equals(1);
        expect(placeholders[0].isClosed(), `Expected unclosed in: ${unclosed}`).equals(false);
      }
    });
    test("JS regex literals with braces, quotes and character classes stay inside placeholders and JS blocks", () => {
      for (const expr of [
        's.replace(/}/g, "")',
        's.replace(/\\}/g, "")',
        "s.replace(/[/}'\\]]/g, '')",
        "s.replace(/\\\\}/g, '')",
        "cond ? /}/ : /{/g",
        "!/}/.test(s)",
        "/}/g.test(s)",
      ]) {
        const actual = SyntaxTreeNode.create(`SELECT \${${expr}} AS v`);
        const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
          "SELECT ",
          new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER, [
            `\${${expr}}`,
          ]),
          " AS v",
        ]);
        expect(actual.equals(expected), `Failed for expr: ${expr}`).equals(true);
        const placeholder = actual.children()[1] as SyntaxTreeNode;
        expect(placeholder.isClosed(), `Expected closed for expr: ${expr}`).equals(true);
      }

      const singleQuotedActual = SyntaxTreeNode.create(
        `SELECT '\${s.replace(/'/g, "''")}', \${info.missing}`,
      );
      const singleQuotedExpected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        "SELECT ",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_LITERAL_STRING, [
          "'",
          new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER, [
            `\${s.replace(/'/g, "''")}`,
          ]),
          "'",
        ]),
        ", ",
        new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER, [
          "${info.missing}",
        ]),
      ]);
      expect(singleQuotedActual.equals(singleQuotedExpected)).equals(true);

      const jsBlockCode = [
        'config { type: "table", description: "a}b".replace(/}/g, "") }',
        "js {",
        "  function clean(s) {",
        "    if (s) /}/.test(s);",
        '    if (s) { s = s.replace(/}/g, ""); } /}/.test(s);',
        "    return /}/g;",
        "  }",
        "}",
        "SELECT 1",
      ].join("\n");
      const jsBlockActual = SyntaxTreeNode.create(jsBlockCode);
      const jsChildren = jsBlockActual
        .children()
        .filter(
          (child): child is SyntaxTreeNode =>
            SyntaxTreeNode.isSyntaxTreeNode(child) && child.type === SyntaxTreeNodeType.JAVASCRIPT,
        );
      expect(jsChildren.length).equals(2);
      expect(jsChildren[0].isClosed()).equals(true);
      expect(jsChildren[1].isClosed()).equals(true);
    });
    test("JS division operators are not treated as regex literals across placeholders", () => {
      const cases = [
        "SELECT ${a / 2}, ${b / 2}",
        "SELECT ${10 / 2}, ${20 / 2}",
        "SELECT ${(a + b) / 2}, ${(c + d) / 2}",
        "SELECT ${arr[0] / 2}, ${arr[1] / 2}",
        "SELECT ${foo() / 2}, ${bar() / 2}",
        "SELECT ${obj.return / 2}, ${obj?.in / 2}",
        "SELECT ${`10` / 2}, ${`20` / 2}",
        "SELECT ${\"10\" / 2}, ${'20' / 2}",
        "SELECT ${a++ / 2}, ${b-- / 2}",
        "SELECT ${{ a: 1 } / 2}, ${b / 2}",
      ];
      for (const sql of cases) {
        const actual = SyntaxTreeNode.create(sql);
        const placeholders = actual
          .children()
          .filter(
            (child): child is SyntaxTreeNode =>
              SyntaxTreeNode.isSyntaxTreeNode(child) &&
              child.type === SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER,
          );
        expect(placeholders.length, `Expected 2 placeholders in: ${sql}`).equals(2);
        expect(placeholders[0].isClosed(), `Expected first closed in: ${sql}`).equals(true);
        expect(placeholders[1].isClosed(), `Expected second closed in: ${sql}`).equals(true);
      }
    });
    test("unterminated JS regexes stop at line breaks and handle malformed input in linear time", () => {
      const withTrailingBackslash = SyntaxTreeNode.create("js {\n  const x = /abc\\\n}\nSELECT 1");
      const jsBlock = withTrailingBackslash.children()[0] as SyntaxTreeNode;
      expect(jsBlock.type).equals(SyntaxTreeNodeType.JAVASCRIPT);
      expect(jsBlock.isClosed()).equals(true);

      const malformed = `js { const x = ${"/[".repeat(5000)}\n}\nSELECT 1`;
      const malformedTree = SyntaxTreeNode.create(malformed);
      const malformedJs = malformedTree.children()[0] as SyntaxTreeNode;
      expect(malformedJs.type).equals(SyntaxTreeNodeType.JAVASCRIPT);
      expect(malformedJs.isClosed()).equals(true);
    });
    test("backtick-quoted SQL identifiers keep comment markers, quotes, and escapes intact", () => {
      for (const ident of [
        "`TEMPERATURE--BODY`",
        "`a/*b*/c`",
        "`a'b\"c`",
        "`a---b`",
        "`a\\`--b`",
        "`a\\\\`",
        "`a\\\\\\`--b`",
      ]) {
        const actual = SyntaxTreeNode.create(`SELECT t.${ident},\n-- comment with \${1 + 1}`);
        const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
          "SELECT t.",
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_QUOTED_IDENTIFIER, [ident]),
          ",\n",
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_COMMENT, ["-- comment with ${1 + 1}"]),
        ]);
        expect(actual.equals(expected), `Failed for ident: ${ident}`).equals(true);
        const identNode = actual.children()[1] as SyntaxTreeNode;
        expect(identNode.isClosed(), `Expected closed for ident: ${ident}`).equals(true);
      }

      const commentWithBacktick = SyntaxTreeNode.create(
        "-- stray ` in comment\n/* another ` */\nSELECT `a--b`",
      );
      const expectedCommentTree = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_COMMENT, ["-- stray ` in comment"]),
        "\n",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_COMMENT, ["/* another ` */"]),
        "\nSELECT ",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_QUOTED_IDENTIFIER, ["`a--b`"]),
      ]);
      expect(commentWithBacktick.equals(expectedCommentTree)).equals(true);
    });
    test("backtick-quoted SQL identifiers handle embedded JS placeholders and inner SQL blocks", () => {
      const actual = SyntaxTreeNode.create(
        "SELECT `proj.${`hello`}.tbl`, `a--${'x`y'}`, `${a / 2}_${b / 2}`, `${s.replace(/}/g, '')}`",
      );
      const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        "SELECT ",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_QUOTED_IDENTIFIER, [
          "`proj.",
          new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER, [
            "${`hello`}",
          ]),
          ".tbl`",
        ]),
        ", ",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_QUOTED_IDENTIFIER, [
          "`a--",
          new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER, [
            "${'x`y'}",
          ]),
          "`",
        ]),
        ", ",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_QUOTED_IDENTIFIER, [
          "`",
          new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER, [
            "${a / 2}",
          ]),
          "_",
          new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER, [
            "${b / 2}",
          ]),
          "`",
        ]),
        ", ",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_QUOTED_IDENTIFIER, [
          "`",
          new SyntaxTreeNode(SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER, [
            "${s.replace(/}/g, '')}",
          ]),
          "`",
        ]),
      ]);
      expect(actual.equals(expected)).equals(true);

      const innerBlock = SyntaxTreeNode.create(
        "pre_operations {\n  SELECT `a}--b`\n}\nSELECT `c--d`",
      );
      const expectedInnerBlock = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
          "pre_operations {\n  SELECT ",
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_QUOTED_IDENTIFIER, ["`a}--b`"]),
          "\n}",
        ]),
        "\nSELECT ",
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL_QUOTED_IDENTIFIER, ["`c--d`"]),
      ]);
      expect(innerBlock.equals(expectedInnerBlock)).equals(true);
    });
    test("hash comments run to end of line in SQL and inner SQL blocks", () => {
      for (const eol of ["\n", "\r\n"]) {
        const actual = SyntaxTreeNode.create(
          `# don't parse pre_operations { SELECT 1 }${eol}SELECT 1 AS a # inline ${eol}pre_operations {${eol}  # stray \` and 'quote' with \${1 + 1}${eol}  SELECT 2${eol}}`,
        );
        const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_COMMENT, [
            "# don't parse pre_operations { SELECT 1 }",
          ]),
          `${eol}SELECT 1 AS a `,
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_COMMENT, ["# inline "]),
          `${eol}`,
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
            `pre_operations {${eol}  `,
            new SyntaxTreeNode(SyntaxTreeNodeType.SQL_COMMENT, [
              "# stray ` and 'quote' with ${1 + 1}",
            ]),
            `${eol}  SELECT 2${eol}}`,
          ]),
        ]);
        expect(actual.equals(expected), `Failed for eol: ${JSON.stringify(eol)}`).equals(true);
      }
    });
    test("unclosed backtick-quoted SQL identifiers stop at line breaks without consuming the file", () => {
      for (const eol of ["\n", "\r\n"]) {
        const actual = SyntaxTreeNode.create(`SELECT \`note${eol}SELECT \`a--b\``);
        const expected = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
          "SELECT ",
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_QUOTED_IDENTIFIER, ["`note"]),
          `${eol}SELECT `,
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_QUOTED_IDENTIFIER, ["`a--b`"]),
        ]);
        expect(actual.equals(expected), `Failed for eol: ${JSON.stringify(eol)}`).equals(true);
        expect((actual.children()[1] as SyntaxTreeNode).isClosed()).equals(false);
        expect((actual.children()[3] as SyntaxTreeNode).isClosed()).equals(true);
      }

      const innerUnclosed = SyntaxTreeNode.create("pre_operations {\n  SELECT `\n  SELECT 1\n}");
      const expectedInner = new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
        new SyntaxTreeNode(SyntaxTreeNodeType.SQL, [
          "pre_operations {\n  SELECT ",
          new SyntaxTreeNode(SyntaxTreeNodeType.SQL_QUOTED_IDENTIFIER, ["`"]),
          "\n  SELECT 1\n}",
        ]),
      ]);
      expect(innerUnclosed.equals(expectedInner)).equals(true);
      const preOpsNode = innerUnclosed.children()[0] as SyntaxTreeNode;
      expect(preOpsNode.isClosed()).equals(true);
      expect((preOpsNode.children()[1] as SyntaxTreeNode).isClosed()).equals(false);

      const eofUnclosed = SyntaxTreeNode.create("SELECT `eof");
      const eofIdent = eofUnclosed.children()[1] as SyntaxTreeNode;
      expect(eofIdent.type).equals(SyntaxTreeNodeType.SQL_QUOTED_IDENTIFIER);
      expect(eofIdent.isClosed()).equals(false);
    });
  });
});
