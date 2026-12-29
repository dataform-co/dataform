import { expect } from "chai";
import * as fs from "fs";
import * as path from "path";

import { format, formatFile } from "df/sqlx/format";
import { suite, test } from "df/testing";

suite("@dataform/sqlx", () => {
  suite("formatter", () => {
    test("formats JavaScript consistently", () => {
      const input = "function foo(){return 1;}";
      const expected = "function foo() {\n  return 1;\n}\n";

      const formatted = format(input, "js");

      expect(formatted).equal(expected);
      expect(format(formatted, "js")).equal(formatted);
    });

    test("correctly formats a simple SQLX file", async () => {
      const filePath = path.join(process.env.TEST_TMPDIR, "simple.sqlx");
      const fileContents = `config { type: "view",
      tags: ["tag1", "tag2"]
}

js {
const foo = 
  jsFunction("table");
}

select 
1 from \${ref({ schema: "df_integration_test", name: "sample_data" })}
`;
      fs.writeFileSync(filePath, fileContents);
      expect(await formatFile(filePath)).eql(`config {
  type: "view",
  tags: ["tag1", "tag2"]
}

js {
  const foo =
    jsFunction("table");
}

SELECT
  1
FROM
  \${
    ref({
      schema: "df_integration_test",
      name: "sample_data"
    })
  }
`);
    });

    test("correctly formats multiple_queries", async () => {
      const fileContents = `js {
    var tempTable = "yay"
           const colname =         "column";



           let finalTableName = 'dkaodihwada';
}

drop something


     ---


     alter table \${tempTable} rename to \${finalTableName}

---

SELECT
  SUM(
  IF
    ( session_start_event,
      1,
      0 ) ) AS session_index
`;
      expect(format(fileContents, "sqlx")).eql(`js {
  var tempTable = "yay"
  const colname = "column";

  let finalTableName = 'dkaodihwada';
}

  DROP something

---

ALTER TABLE
  \${tempTable} RENAME TO \${finalTableName}

---

SELECT
  SUM(
  IF
    ( session_start_event, 1, 0 ) ) AS session_index
`);
    });

    test("correctly formats bigquery regexps", async () => {
      const fileContents = `config { type: "operation",
                      tags: ["tag1", "tag2"]
}

select CAST(REGEXP_EXTRACT("", r'^/([0-9]+)\\'\\"/.*') AS INT64) AS id,
       CAST(REGEXP_EXTRACT("", r"^/([0-9]+)\\"\\'/.*") AS INT64) AS id2,
       IFNULL (
         regexp_extract('', r'\\a?query=([^&]+)&*'),
         regexp_extract('', r'\\a?q=([^&]+)&*')
       ) AS id3,
       regexp_extract('bar', r'bar') as ID4 from \${ref("dab")}

where sample = 100`;
      expect(format(fileContents, "sqlx")).eql(`config {
  type: "operation",
  tags: ["tag1", "tag2"]
}

SELECT
  CAST(REGEXP_EXTRACT("", r'^/([0-9]+)\\'\\"/.*') AS INT64) AS id,
  CAST(REGEXP_EXTRACT("", r"^/([0-9]+)\\"\\'/.*") AS INT64) AS id2,
  IFNULL ( REGEXP_EXTRACT('', r'\\a?query=([^&]+)&*'), REGEXP_EXTRACT('', r'\\a?q=([^&]+)&*') ) AS id3,
  REGEXP_EXTRACT('bar', r'bar') AS ID4
FROM
  \${ref("dab")}
WHERE
  sample = 100
`);
    });

    test("correctly formats comments", async () => {
      const fileContents = `

SELECT
    MAX((SELECT SUM(IF(track.event="event_viewed_project_with_connection",1,0)) FROM UNNEST(records)))>0 as created_project,

/* multi line
     comment      */ 2 as
     foo


input "something" {





    select 1
as test
   /* something */
/* something
     else      */
          -- and another thing







          
}

       config { type: "test",
}
`;
      expect(format(fileContents, "sqlx")).eql(`config {
  type: "test",
}

SELECT
  MAX((
    SELECT
      SUM(
      IF
        (track.event="event_viewed_project_with_connection",1,0))
    FROM
      UNNEST(records)))>0 AS created_project,
  /* multi line
  comment      */
  2 AS foo

input "something" {
  SELECT
    1 AS test
    /* something */
    /* something
    else      */
    -- and another thing
}
`);
    });
    test("formats a line comment trailing a closing parenthesis idempotently", async () => {
      const filePath = path.join(process.env.TEST_TMPDIR, "comment_after_parenthesis.sqlx");
      const fileContents = `config { type: "view"} 
WITH int_table AS (
SELECT 1 as id) -- test
SELECT 1`;
      const expected = `config {
  type: "view"
}

WITH
  int_table AS (
  SELECT
    1 AS id)
  -- test
SELECT
  1
`;
      fs.writeFileSync(filePath, fileContents);
      expect(await formatFile(filePath)).equal(expected);
      expect(format(expected, "sqlx")).equal(expected);
    });

    test("Backslashes within regex don't cause 'r' prefix to separate.", async () => {
      const fileContents = `select regexp_extract("", r'abc\\de\\'fg select * from self()'), 'bar'`;
      expect(format(fileContents, "sqlx")).equal(`SELECT
  REGEXP_EXTRACT("", r'abc\\de\\'fg select * from self()'),
  'bar'
`);
    });
    test("doesn't care about special string replacement characters", async () => {
      const fileContents = `
      '^.*(bot|crawl|slurp|spider|archiv|spinn|sniff|seo|audit|survey|pingdom|worm|capture|(browser|screen)shots|analyz|index|thumb|check|facebook|PhantomJS|a_archiver|facebookexternalhit|BingPreview|360User-agent|semalt).*$'
`;
      expect(format(fileContents, "sqlx"))
        .equal(`'^.*(bot|crawl|slurp|spider|archiv|spinn|sniff|seo|audit|survey|pingdom|worm|capture|(browser|screen)shots|analyz|index|thumb|check|facebook|PhantomJS|a_archiver|facebookexternalhit|BingPreview|360User-agent|semalt).*$'
`);
    });

    test("formats named arguments", async () => {
      const fileContents = `config { type: "operations" }

SELECT MAKE_INTERVAL(1,  day=>2, minute => 3)`;
      expect(format(fileContents, "sqlx")).equal(`config {
  type: "operations"
}

SELECT
  MAKE_INTERVAL(1, day=>2, minute => 3)
`);
    });

    test("formats QUALIFY clause", async () => {
      const fileContents = `
config { type: "operations" }

SELECT * FROM UNNEST([0,1,2,3,4,5,6,7,8,9]) AS n
WHERE n < 8
QUALIFY MOD(ROW_NUMBER() OVER (), 2) = 0`;
      expect(format(fileContents, "sqlx")).equal(`config {
  type: "operations"
}

SELECT
  *
FROM
  UNNEST([0,1,2,3,4,5,6,7,8,9]) AS n
WHERE
  n < 8
QUALIFY
  MOD(ROW_NUMBER() OVER (), 2) = 0
`);
    });

    test("format triple quoted string", async () => {
      const fileContents = `config { type: "table" }

SELECT

'''1''' AS single_line,

"""multi
  line
    string
      with indent"""
AS multi_line,

REGEXP_CONTAINS(
  "\\n  abc\\n  ",
  r'''
abc
''') AS multi_line_regex,

"""
This project is ...
  "\${database()}"!!
""" AS with_js

post_operations { select """1""" as inner_sql }`;
      expect(format(fileContents, "sqlx")).equal(`config {
  type: "table"
}

SELECT
  '''1''' AS single_line,
  """multi
  line
    string
      with indent""" AS multi_line,
  REGEXP_CONTAINS( "\\n  abc\\n  ", r'''
abc
''') AS multi_line_regex,
  """
This project is ...
  "\${database()}"!!
""" AS with_js

post_operations {
  SELECT
    """1""" AS inner_sql
}
`);
    });

    test("preserves backtick-quoted identifiers containing comment syntax and escapes", async () => {
      const filePath = path.join(process.env.TEST_TMPDIR, "backtick_identifiers.sqlx");
      const fileContents = `config {
  type: "table",
}

SELECT
  source_data_json.timestamp,
  source_data_json.\`TEMPERATURE--BODY\`,
  source_data_json.\`ENERGY_ACTIVE_IMPORT_REGISTER--BODY\`,

   FROM
  \`XXX.YYY.ZZZ\`
`;
      const expected = `config {
  type: "table",
}

SELECT
  source_data_json.timestamp,
  source_data_json.\`TEMPERATURE--BODY\`,
  source_data_json.\`ENERGY_ACTIVE_IMPORT_REGISTER--BODY\`,
FROM
  \`XXX.YYY.ZZZ\`
`;
      fs.writeFileSync(filePath, fileContents);
      expect(await formatFile(filePath)).equal(expected);

      const edgeCases = `SELECT \`unclosed
SELECT
  \`a/*b*/c\`,
  \`d#e\`,
  \`f\\\`--g\`,
  \`h'i"j\`,
  \`select\`,
  \`col_$&_$$\`,
  \`col--\${suffix}\`
FROM
  \`my-project.\${dataset}.my_table\`

pre_operations {
  select \`k}--m\` from t
}
`;
      const expectedEdgeCases = `SELECT
  \`unclosed
SELECT
  \`a/*b*/c\`,
  \`d#e\`,
  \`f\\\`--g\`,
  \`h'i"j\`,
  \`select\`,
  \`col_$&_$$\`,
  \`col--\${suffix}\`
FROM
  \`my-project.\${dataset}.my_table\`

pre_operations {
  SELECT
    \`k}--m\`
  FROM
    t
}
`;
      const formatted = format(edgeCases, "sqlx");
      expect(formatted).equal(expectedEdgeCases);
      expect(format(formatted, "sqlx")).equal(formatted);
    });

    test("preserves multiline JS and SQL strings inside queries and inner SQL blocks", async () => {
      const filePath = path.join(process.env.TEST_TMPDIR, "multiline_strings_blocks.sqlx");
      const fileContents = `SELECT
  \${when(incremental(),
    \`SELECT * FROM
\${ref("a")}
WHERE x = 1\`,
    "hello \\
world"
  )},
  \${
    /* unaligned
block comment */
    1
  }

pre_operations {
  SELECT
    \${when(incremental(),
      \`1\`,
      \`2
+ 3\`
    )}
}

post_operations {
  SELECT """multi
line
string""" AS s
}`;
      const expected = `SELECT
  \${
    when(incremental(),
      \`SELECT * FROM
\${ref("a")}
WHERE x = 1\`,
      "hello \\
world"
    )
  }
  ,
  \${
    /* unaligned
block comment */
    1
  }

pre_operations {
  SELECT
    \${
      when(incremental(),
        \`1\`,
        \`2
+ 3\`
      )
    }
}

post_operations {
  SELECT
    """multi
line
string""" AS s
}
`;
      fs.writeFileSync(filePath, fileContents);
      expect(await formatFile(filePath)).equal(expected);
      expect(format(expected, "sqlx")).equal(expected);
    });

    test("formats hash comments without swallowing code on CRLF lines or splitting apostrophes", async () => {
      const crlfInput = [
        'config { type: "table" }',
        "SELECT",
        "  1 AS a, # first",
        "  2 AS b,",
        "  3 AS c",
      ].join("\r\n");
      const crlfExpected = `config {
  type: "table"
}

SELECT
  1 AS a,
  # first
  2 AS b,
  3 AS c
`;
      const formattedCrlf = format(crlfInput, "sqlx");
      expect(formattedCrlf).equal(crlfExpected);
      expect(format(formattedCrlf, "sqlx")).equal(crlfExpected);

      const crlfCtePath = path.join(process.env.TEST_TMPDIR, "crlf_hash_cte.sqlx");
      const crlfCteInput = ["WITH a AS ( # comment", "  SELECT 1", ")", "SELECT * FROM a"].join(
        "\r\n",
      );
      const crlfCteExpected = `WITH
  a AS (
    # comment
  SELECT
    1 )
SELECT
  *
FROM
  a
`;
      fs.writeFileSync(crlfCtePath, crlfCteInput);
      expect(await formatFile(crlfCtePath)).equal(crlfCteExpected);
      expect(format(crlfCteExpected, "sqlx")).equal(crlfCteExpected);

      const apostropheInput = `config { type: "table" }

pre_operations {
  # don't
  SELECT 2
}

SELECT 1 AS x
`;
      const apostropheExpected = `config {
  type: "table"
}

SELECT
  1 AS x

pre_operations {
  # don't
  SELECT
    2
}
`;
      const formattedApostrophe = format(apostropheInput, "sqlx");
      expect(formattedApostrophe).equal(apostropheExpected);
      expect(format(formattedApostrophe, "sqlx")).equal(apostropheExpected);
    });
  });

  suite("formatter with dollar signs", () => {
    // String.prototype.replace expands $', $`, $& and $$ in a replacement string. The formatter
    // must insert text literally, wherever on the line these sequences appear.
    const cases: Array<{ name: string; input: string; expected: string }> = [
      {
        name: "$' in a string literal before a trailing comment",
        input: `SELECT JSON_EXTRACT(j, '$') AS root -- doc\n`,
        expected: `SELECT\n  JSON_EXTRACT(j, '$') AS root\n  -- doc\n`,
      },
      {
        name: "$' in a comment on its own line",
        input: `SELECT\n  -- JSON_EXTRACT(x, '$')\n  a\nFROM t\n`,
        expected: `SELECT\n  -- JSON_EXTRACT(x, '$')\n  a\nFROM\n  t\n`,
      },
      {
        name: "$` in a comment",
        input: `SELECT\n  a, -- x $\` y\n  b\nFROM t\n`,
        expected: `SELECT\n  a,\n  -- x $\` y\n  b\nFROM\n  t\n`,
      },
      {
        name: "$& in a comment",
        input: `SELECT\n  a, -- see $& here\n  b\nFROM t\n`,
        expected: `SELECT\n  a,\n  -- see $& here\n  b\nFROM\n  t\n`,
      },
      {
        name: "$$ in a comment",
        input: `SELECT\n  a, -- costs $$\n  b\nFROM t\n`,
        expected: `SELECT\n  a,\n  -- costs $$\n  b\nFROM\n  t\n`,
      },
      {
        name: "$$ in a string literal on the same line as a comment",
        input: `SELECT '$$' AS a -- plain\n`,
        expected: `SELECT\n  '$$' AS a\n  -- plain\n`,
      },
      {
        name: "$$ in a placeholder on the same line as a comment",
        input: `SELECT \${"$$"} /* plain */ AS a\n`,
        expected: `SELECT\n  \${"$$"}\n  /* plain */\n  AS a\n`,
      },
      {
        name: "$' in a multi-line placeholder",
        input: `SELECT\n  \${[\n  "$'"].join()}\nFROM t\n`,
        expected: `SELECT\n  \${\n    [\n      "$'"\n    ].join()\n  }\nFROM\n  t\n`,
      },
      {
        name: "$ followed by a digit",
        input: `SELECT\n  a, -- costs $5\n  b\nFROM t\n`,
        expected: `SELECT\n  a,\n  -- costs $5\n  b\nFROM\n  t\n`,
      },
    ];

    for (const { name, input, expected } of cases) {
      test(name, () => {
        const formatted = format(input, "sqlx");
        expect(formatted).equal(expected);
        expect(format(formatted, "sqlx")).equal(formatted);
      });
    }

    test("writes $& followed by $$ unchanged", async () => {
      // The text added by $& and removed by each $$ used to cancel out, so the corrupted
      // result passed formatFile's checks and was written to the file.
      const comment = `-- x $& ${Array(17).fill("$$").join(" ")}`;
      const filePath = path.join(process.env.TEST_TMPDIR, "dollar_signs.sqlx");
      fs.writeFileSync(filePath, `SELECT\n  a, ${comment}\n  b\nFROM t\n`);
      await formatFile(filePath, { overwriteFile: true });
      expect(fs.readFileSync(filePath, "utf8")).equal(
        `SELECT\n  a,\n  ${comment}\n  b\nFROM\n  t\n`,
      );
    });
  });

  suite("formatter todos", () => {
    test("formats template strings in a string", async () => {
      const fileContents = `
config {
  type: "view"
}
SELECT
  "ok" AS \${  "here"+  "works"  },
  "1 + 2 = \${ 1+2  }" AS TODO_in_string,
  '''\${1  +2  }''' AS TODO_in_triple_quoted_string
`;
      expect(format(fileContents, "sqlx")).eql(`config {
  type: "view"
}

SELECT
  "ok" AS \${"here" + "works"},
  "1 + 2 = \${ 1+2  }" AS TODO_in_string,
  '''\${1  +2  }''' AS TODO_in_triple_quoted_string
`);
    });
  });
});
