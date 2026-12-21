import { expect } from "chai";
import * as fs from "fs-extra";

import { ExecutionSql } from "df/cli/api/dbadapters/execution_sql";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";

suite("ExecutionSql with 'onSchemaChange'", () => {
  const executionSql = new ExecutionSql(
    {
      defaultDatabase: "project-id",
      defaultSchema: "dataset-id",
    },
    "2.0.0",
    () => "test_uuid",
  );

  const baseTable: dataform.ITable = {
    type: "incremental",
    enumType: dataform.TableType.INCREMENTAL,
    target: {
      database: "project-id",
      schema: "dataset-id",
      name: "incremental_on_schema_change",
    },
    query: "select 1 as id, 'a' as field1",
    incrementalQuery: "select 1 as id, 'a' as field1, 'new' as field2",
  };

  const tableMetadata: dataform.ITableMetadata = {
    type: dataform.TableMetadata.Type.TABLE,
    fields: [
      {
        name: "id",
        primitive: dataform.Field.Primitive.INTEGER,
      },
      {
        name: "field1",
        primitive: dataform.Field.Primitive.STRING,
      },
    ],
  };

  test("generates script for FAIL strategy", () => {
    const table = {
      ...baseTable,
      onSchemaChange: dataform.OnSchemaChange.FAIL,
    };
    const tasks = executionSql.publishTasks(table, { fullRefresh: false }, tableMetadata);
    const sql = tasks
      .build()
      .map((t) => t.statement)
      .join("\n;\n");
    const expectedSql = fs.readFileSync("cli/api/goldens/on_schema_change_fail.sql", "utf8");
    expect(sql).to.equal(expectedSql.trim());
  });

  test("generates script for EXTEND strategy", () => {
    const table = {
      ...baseTable,
      onSchemaChange: dataform.OnSchemaChange.EXTEND,
    };
    const tasks = executionSql.publishTasks(table, { fullRefresh: false }, tableMetadata);
    const sql = tasks
      .build()
      .map((t) => t.statement)
      .join("\n;\n");
    const expectedSql = fs.readFileSync("cli/api/goldens/on_schema_change_extend.sql", "utf8");
    expect(sql).to.equal(expectedSql.trim());
  });

  test("generates script for SYNCHRONIZE strategy", () => {
    const table = {
      ...baseTable,
      onSchemaChange: dataform.OnSchemaChange.SYNCHRONIZE,
      uniqueKey: ["id"],
    };
    const tasks = executionSql.publishTasks(table, { fullRefresh: false }, tableMetadata);
    const sql = tasks
      .build()
      .map((t) => t.statement)
      .join("\n;\n");
    const expectedSql = fs.readFileSync("cli/api/goldens/on_schema_change_synchronize.sql", "utf8");
    expect(sql).to.equal(expectedSql.trim());
  });

  test("generates simple merge for IGNORE strategy", () => {
    const table = {
      ...baseTable,
      onSchemaChange: dataform.OnSchemaChange.IGNORE,
      uniqueKey: ["id"],
    };
    const tasks = executionSql.publishTasks(table, { fullRefresh: false }, tableMetadata);
    const sql = tasks
      .build()
      .map((t) => t.statement)
      .join("\n;\n");
    const expectedSql = fs.readFileSync("cli/api/goldens/on_schema_change_ignore.sql", "utf8");
    expect(sql).to.equal(expectedSql.trim());
  });

  test("generates INSERT_OVERWRITE script for IGNORE strategy", () => {
    const table = {
      ...baseTable,
      incrementalStrategy: dataform.IncrementalStrategy.INSERT_OVERWRITE,
      bigquery: {
        partitionBy: "DATE(ts)",
        incrementalPredicates: [
          "DATAFORM_DEST.ts >= '2024-01-01'",
          "DATAFORM_SOURCE.ts >= '2024-01-01'",
        ],
      },
    };
    const tasks = executionSql.publishTasks(table, { fullRefresh: false }, tableMetadata);
    const sql = tasks
      .build()
      .map((t) => t.statement)
      .join("\n;\n");
    const expectedSql = fs.readFileSync("cli/api/goldens/insert_overwrite_ignore.sql", "utf8");
    expect(sql).to.equal(expectedSql.trim());
  });

  test("generates INSERT_OVERWRITE script for EXTEND strategy", () => {
    const table = {
      ...baseTable,
      incrementalStrategy: dataform.IncrementalStrategy.INSERT_OVERWRITE,
      onSchemaChange: dataform.OnSchemaChange.EXTEND,
      bigquery: {
        partitionBy: "DATE(ts)",
      },
    };
    const tasks = executionSql.publishTasks(table, { fullRefresh: false }, tableMetadata);
    const sql = tasks
      .build()
      .map((t) => t.statement)
      .join("\n;\n");
    const expectedSql = fs.readFileSync("cli/api/goldens/insert_overwrite_extend.sql", "utf8");
    expect(sql).to.equal(expectedSql.trim());
  });

  test("places all DECLARE statements before any executable statement in generated script body", () => {
    for (const strategy of [
      dataform.OnSchemaChange.FAIL,
      dataform.OnSchemaChange.EXTEND,
      dataform.OnSchemaChange.SYNCHRONIZE,
    ]) {
      const table = {
        ...baseTable,
        onSchemaChange: strategy,
        uniqueKey: ["id"],
      };
      const tasks = executionSql.publishTasks(table, { fullRefresh: false }, tableMetadata);
      const scriptSql = tasks.build()[0].statement;
      expect(scriptSql).to.match(/^BEGIN\n/);

      const scriptBody = scriptSql.split("BEGIN\n")[1].split("\nEXCEPTION WHEN ERROR THEN")[0];
      const statements = scriptBody
        .split(";")
        .map((s) =>
          s
            .split("\n")
            .filter((line) => !line.trim().startsWith("--"))
            .join("\n")
            .trim(),
        )
        .filter((s) => s.length > 0);

      let seenNonDeclare = false;
      for (const stmt of statements) {
        if (stmt.toUpperCase().startsWith("DECLARE ")) {
          expect(
            seenNonDeclare,
            `DECLARE statement appeared after non-DECLARE statement in strategy ${dataform.OnSchemaChange[strategy]}: "${stmt}"`,
          ).to.equal(false);
        } else {
          seenNonDeclare = true;
        }
      }
    }
  });

  test("executes dynamic DML inside the script block for onSchemaChange", () => {
    for (const strategy of [
      dataform.OnSchemaChange.FAIL,
      dataform.OnSchemaChange.EXTEND,
      dataform.OnSchemaChange.SYNCHRONIZE,
    ]) {
      const table = {
        ...baseTable,
        onSchemaChange: strategy,
        uniqueKey: ["id"],
      };
      const tasks = executionSql.publishTasks(table, { fullRefresh: false }, tableMetadata);
      const builtTasks = tasks.build();
      expect(builtTasks.length).to.equal(1);

      const fullSql = builtTasks[0].statement;

      const parts = fullSql.split("\nEXCEPTION WHEN ERROR THEN\n");
      expect(parts.length).to.equal(2);
      const [bodyPart, errorHandlerPart] = parts;
      expect(bodyPart).to.match(/^BEGIN\n/);
      expect(bodyPart).to.include("SET dataform_columns_list =");
      expect(bodyPart).to.include("SET dataform_columns_merge =");
      expect(bodyPart).to.include("EXECUTE IMMEDIATE");
      expect(errorHandlerPart).to.match(/\n  RAISE;\nEND;$/);
      expect(errorHandlerPart).to.not.include("insert into");
      expect(errorHandlerPart).to.not.include("merge ");
      expect(errorHandlerPart).to.not.include("field1");
    }
  });

  test("error handler only drops fully qualified tables", () => {
    // The handler only needs to drop the empty temp table used for the schema comparison. The
    // staging table is a script-scoped temporary table, which BigQuery drops with the script.
    for (const strategy of [
      dataform.OnSchemaChange.FAIL,
      dataform.OnSchemaChange.EXTEND,
      dataform.OnSchemaChange.SYNCHRONIZE,
    ]) {
      const table = {
        ...baseTable,
        onSchemaChange: strategy,
        uniqueKey: ["id"],
      };
      const fullSql = executionSql
        .publishTasks(table, { fullRefresh: false }, tableMetadata)
        .build()[0].statement;

      const errorHandler = fullSql.split("EXCEPTION WHEN ERROR THEN")[1];
      const droppedTables = [...errorHandler.matchAll(/DROP TABLE IF EXISTS `([^`]+)`/g)].map(
        (match) => match[1],
      );
      expect(droppedTables).to.have.lengthOf(1);
      for (const droppedTable of droppedTables) {
        expect(
          droppedTable,
          `error handler for ${dataform.OnSchemaChange[strategy]} drops an unqualified table`,
        ).to.match(/^[^.]+\.[^.]+\.[^.]+$/);
      }
    }
  });

  test("escapes double quotes and backslashes of updatePartitionFilter and incrementalPredicates in dynamic DML for onSchemaChange", () => {
    const updatePartitionFilter = String.raw`region = "EU"`;
    // The triple quotes would terminate the EXECUTE IMMEDIATE string literal if left unescaped.
    const incrementalPredicate = String.raw`DATAFORM_DEST.field1 != """a\\b"""`;
    const bigquery = { updatePartitionFilter, incrementalPredicates: [incrementalPredicate] };

    const tables: { [name: string]: dataform.ITable } = {
      MERGE: {
        ...baseTable,
        onSchemaChange: dataform.OnSchemaChange.EXTEND,
        uniqueKey: ["id"],
        bigquery,
      },
      INSERT_OVERWRITE: {
        ...baseTable,
        onSchemaChange: dataform.OnSchemaChange.EXTEND,
        incrementalStrategy: dataform.IncrementalStrategy.INSERT_OVERWRITE,
        bigquery: { ...bigquery, partitionBy: "DATE(ts)" },
      },
    };

    for (const [name, table] of Object.entries(tables)) {
      const fullSql = executionSql
        .publishTasks(table, { fullRefresh: false }, tableMetadata)
        .build()[0].statement;

      const dynamicDmlBlocks = fullSql.split('EXECUTE IMMEDIATE ("""');
      expect(dynamicDmlBlocks.length, `${name}: number of dynamic DML blocks`).to.equal(2);
      // The part of the string literal up to its first closing triple quote (which precedes the
      // concatenated column list) holds the whole condition built from the user-provided values.
      const literal = dynamicDmlBlocks[1].split('"""')[0];

      expect(literal, name).to.include(String.raw`and DATAFORM_DEST.region = \"EU\"`);
      expect(literal, name).to.include(
        String.raw`and (DATAFORM_DEST.field1 != \"\"\"a\\\\b\"\"\")`,
      );

      // Evaluating the escape sequences of the literal yields the original values back.
      const evaluatedLiteral = literal.replace(/\\(.)/g, "$1");
      expect(evaluatedLiteral, name).to.include(`and DATAFORM_DEST.${updatePartitionFilter}`);
      expect(evaluatedLiteral, name).to.include(`and (${incrementalPredicate})`);
    }
  });

  test("places incrementalPreOps and incrementalPostOps inside script block with inner BEGIN...END block for onSchemaChange", () => {
    const table: dataform.ITable = {
      ...baseTable,
      onSchemaChange: dataform.OnSchemaChange.EXTEND,
      incrementalPreOps: ["DECLARE watermark TIMESTAMP;\nSET watermark = CURRENT_TIMESTAMP();"],
      incrementalPostOps: ["SELECT watermark;"],
    };
    const builtTasks = executionSql
      .publishTasks(table, { fullRefresh: false }, tableMetadata)
      .build();
    expect(builtTasks.length).to.equal(1);

    const fullSql = builtTasks[0].statement;
    expect(fullSql).to.match(/^BEGIN\nDECLARE watermark TIMESTAMP;/);
    expect(fullSql).to.include(
      "BEGIN\nDECLARE watermark TIMESTAMP;\nSET watermark = CURRENT_TIMESTAMP();\n\nBEGIN\n\n-- Declare variables for schema comparison and strategy execution.",
    );
    expect(fullSql).to.include(
      "-- Cleanup staging table\nDROP TABLE IF EXISTS `staging_table_temp_test_uuid`;\nEND;\n\nSELECT watermark;\nEXCEPTION WHEN ERROR THEN",
    );
  });

  test("wraps core body in inner BEGIN...END block when only incrementalPostOps are set for onSchemaChange", () => {
    const table: dataform.ITable = {
      ...baseTable,
      onSchemaChange: dataform.OnSchemaChange.SYNCHRONIZE,
      incrementalPostOps: ["SELECT 1;"],
    };
    const builtTasks = executionSql
      .publishTasks(table, { fullRefresh: false }, tableMetadata)
      .build();
    expect(builtTasks.length).to.equal(1);

    const fullSql = builtTasks[0].statement;
    // The internal variables are declared at the start of the inner block...
    expect(fullSql).to.match(
      /^BEGIN\nBEGIN\n\n-- Declare variables for schema comparison and strategy execution.\nDECLARE dataform_columns ARRAY<STRING>;/,
    );
    // ...which is closed before the post-operations, so they are out of scope there.
    const [beforePostOps] = fullSql.split("SELECT 1;");
    expect(beforePostOps).to.match(/\nEND;\n\n$/);
    expect((beforePostOps.match(/^BEGIN$/gm) || []).length).to.equal(
      (beforePostOps.match(/^END;$/gm) || []).length + 1,
    );
    const declaredVariables = [...fullSql.matchAll(/^\s*DECLARE (\w+)/gm)].map((match) => match[1]);
    expect(declaredVariables.length).to.be.greaterThan(0);
    for (const declaredVariable of declaredVariables) {
      expect(declaredVariable).to.match(/^dataform_/);
    }
  });

  test("extracts lowercased top-level column names from uniqueKey entries in SYNCHRONIZE drop guard while keeping MERGE ON keys intact", () => {
    const table: dataform.ITable = {
      ...baseTable,
      onSchemaChange: dataform.OnSchemaChange.SYNCHRONIZE,
      uniqueKey: [
        "`My-Id`",
        " `First Name` ",
        "`X`",
        "`My-Rec`.`sub-id`",
        "`my-rec`.other",
        "Other_Rec.`sub-id`",
        "SAFE.PARSE_DATE('%Y', dt)",
        "`",
        "``",
        "Plain_Id",
      ],
    };
    const fullSql = executionSql
      .publishTasks(table, { fullRefresh: false }, tableMetadata)
      .build()[0].statement;

    expect(fullSql).to.include(
      `WHERE LOWER(col) IN UNNEST(["my-id","first name","x","my-rec","other_rec","safe.parse_date('%y', dt)","\`","\`\`","plain_id"])`,
    );
    expect(fullSql).to.include(
      "on DATAFORM_DEST.`My-Id` = DATAFORM_SOURCE.`My-Id` " +
        "and DATAFORM_DEST. `First Name`  = DATAFORM_SOURCE. `First Name`  " +
        "and DATAFORM_DEST.`X` = DATAFORM_SOURCE.`X` " +
        "and DATAFORM_DEST.`My-Rec`.`sub-id` = DATAFORM_SOURCE.`My-Rec`.`sub-id` " +
        "and DATAFORM_DEST.`my-rec`.other = DATAFORM_SOURCE.`my-rec`.other " +
        "and DATAFORM_DEST.Other_Rec.`sub-id` = DATAFORM_SOURCE.Other_Rec.`sub-id` " +
        "and DATAFORM_DEST.SAFE.PARSE_DATE('%Y', dt) = DATAFORM_SOURCE.SAFE.PARSE_DATE('%Y', dt) " +
        "and DATAFORM_DEST.` = DATAFORM_SOURCE.` " +
        "and DATAFORM_DEST.`` = DATAFORM_SOURCE.`` " +
        "and DATAFORM_DEST.Plain_Id = DATAFORM_SOURCE.Plain_Id",
    );
  });
});

suite("ExecutionSql for property graphs", () => {
  const executionSql = new ExecutionSql(
    {
      defaultDatabase: "project-id",
      defaultSchema: "dataset-id",
    },
    "2.0.0",
    () => "test_uuid",
  );

  test("emits CREATE OR REPLACE PROPERTY GRAPH for FinGraph", () => {
    const graphBody = `NODE TABLES (
  \`project-id.dataset-id.account\` AS Account KEY (id) LABEL Account PROPERTIES ARE ALL COLUMNS,
  \`project-id.dataset-id.person\` AS Person KEY (id) LABEL Person PROPERTIES ARE ALL COLUMNS
)
EDGE TABLES (
  \`project-id.dataset-id.person_own_account\` AS PersonOwnAccount SOURCE KEY (id) REFERENCES Person (id) DESTINATION KEY (account_id) REFERENCES Account (id) LABEL Owns PROPERTIES ARE ALL COLUMNS,
  \`project-id.dataset-id.account_transfer_account\` AS AccountTransferAccount SOURCE KEY (id) REFERENCES Account (id) DESTINATION KEY (to_id) REFERENCES Account (id) LABEL Transfers PROPERTIES (amount, create_time)
)`;
    const propertyGraph: dataform.IPropertyGraph = {
      target: { database: "project-id", schema: "dataset-id", name: "FinGraph" },
      graphBody,
    };
    const tasks = executionSql.createPropertyGraphTasks(propertyGraph);
    const sql = tasks.map((t) => t.statement).join("\n;\n");
    const expectedSql = fs.readFileSync("cli/api/goldens/property_graph_fingraph.sql", "utf8");
    expect(sql).to.equal(expectedSql.trim());
  });

  test("emits CREATE OR REPLACE PROPERTY GRAPH for HRGraph", () => {
    const graphBody = `NODE TABLES (
  \`project-id.dataset-id.employee\` AS Employee KEY (id) LABEL Employee PROPERTIES ARE ALL COLUMNS EXCEPT (ssn, salary),
  \`project-id.dataset-id.manager\` AS Manager KEY (id) LABEL Manager PROPERTIES ARE ALL COLUMNS EXCEPT (bonus)
)
EDGE TABLES (
  \`project-id.dataset-id.reports\` AS Reports SOURCE KEY (employee_id) REFERENCES Employee (id) DESTINATION KEY (manager_id) REFERENCES Manager (id) LABEL Reports PROPERTIES ARE ALL COLUMNS
)`;
    const propertyGraph: dataform.IPropertyGraph = {
      target: { database: "project-id", schema: "dataset-id", name: "HRGraph" },
      graphBody,
    };
    const tasks = executionSql.createPropertyGraphTasks(propertyGraph);
    const sql = tasks.map((t) => t.statement).join("\n;\n");
    const expectedSql = fs.readFileSync("cli/api/goldens/property_graph_hrgraph.sql", "utf8");
    expect(sql).to.equal(expectedSql.trim());
  });
});

suite("ExecutionSql target identifiers", () => {
  const executionSql = new ExecutionSql(
    { defaultDatabase: "project-id", defaultSchema: "dataset-id" },
    "2.0.0",
    () => "test_uuid",
  );

  test("escapes the target when creating a table", () => {
    // The name contains every character that could end a quoted identifier or a string literal.
    const target = { database: "project-id", schema: "dataset-id", name: "a`b\"c'd\\" };
    // The target as a quoted identifier: backslashes and backticks are escaped.
    const identifier = "`project-id.dataset-id.a\\`b\"c'd\\\\`";

    expect(executionSql.resolveTarget(target)).equals(identifier);
    expect(
      executionSql
        .publishTasks(
          { type: "table", enumType: dataform.TableType.TABLE, target, query: "select 1" },
          {},
        )
        .build()
        .map((task) => task.statement),
    ).deep.equals([`create or replace table ${identifier} as select 1`]);
  });

  test("escapes the project, dataset and name everywhere in the onSchemaChange script", () => {
    const table: dataform.ITable = {
      type: "incremental",
      enumType: dataform.TableType.INCREMENTAL,
      target: { database: "p`r", schema: "d\\s", name: "a`b\"c'd\\" },
      query: "select 1 as id, 'a' as field1",
      incrementalQuery: "select 1 as id, 'a' as field1, 'new' as field2",
      onSchemaChange: dataform.OnSchemaChange.SYNCHRONIZE,
      uniqueKey: ["id"],
    };
    const tableMetadata: dataform.ITableMetadata = {
      type: dataform.TableMetadata.Type.TABLE,
      fields: [
        { name: "id", primitive: dataform.Field.Primitive.INTEGER },
        { name: "field1", primitive: dataform.Field.Primitive.STRING },
      ],
    };

    const sql = executionSql
      .publishTasks(table, { fullRefresh: false }, tableMetadata)
      .build()
      .map((task) => task.statement)
      .join("\n;\n");

    // The script must be the SYNCHRONIZE golden with nothing but the target changed.
    const expectedSql = [
      [
        "`project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty`",
        "`p\\`r.d\\\\s.a\\`b\"c'd\\\\_df_temp_test_uuid_empty`",
      ],
      [
        "`project-id.dataset-id.INFORMATION_SCHEMA.COLUMNS`",
        "`p\\`r.d\\\\s.INFORMATION_SCHEMA.COLUMNS`",
      ],
      [
        "'incremental_on_schema_change_df_temp_test_uuid_empty'",
        "'a`b\"c\\'d\\\\_df_temp_test_uuid_empty'",
      ],
      ["'incremental_on_schema_change'", "'a`b\"c\\'d\\\\'"],
      // Every other use of the target is inside a string literal, where the backslashes and
      // double quotes of the quoted identifier are escaped once more.
      [
        "`project-id.dataset-id.incremental_on_schema_change`",
        "`p\\\\`r.d\\\\\\\\s.a\\\\`b\\\"c'd\\\\\\\\`",
      ],
    ].reduce(
      (script, [plain, escaped]) => script.split(plain).join(escaped),
      fs.readFileSync("cli/api/goldens/on_schema_change_synchronize.sql", "utf8"),
    );
    expect(expectedSql).not.to.include("project-id");
    expect(expectedSql).not.to.include("incremental_on_schema_change");
    expect(sql).to.equal(expectedSql.trim());
  });
});

suite("ExecutionSql for operations", () => {
  const executionSql = new ExecutionSql(
    { defaultDatabase: "project-id", defaultSchema: "dataset-id" },
    "2.0.0",
  );
  const target = { database: "project-id", schema: "dataset-id", name: "op" };

  test("runs all queries as a single script", () => {
    expect(
      executionSql.createOperationTasks({
        target,
        queries: ["DECLARE min_id INT64 DEFAULT 0", "SELECT * FROM t WHERE id >= min_id -- c"],
      }),
    ).deep.equals([
      dataform.ExecutionTask.create({
        type: "statement",
        statement: "DECLARE min_id INT64 DEFAULT 0;\nSELECT * FROM t WHERE id >= min_id -- c",
      }),
    ]);
  });

  test("terminates queries ending with a comment, and keeps existing semicolons", () => {
    expect(
      executionSql.createOperationTasks({
        target,
        queries: ["\n  CREATE TABLE a AS SELECT 1 -- comment\n", "DROP TABLE b;", "SELECT 2"],
      })[0].statement,
    ).equals("CREATE TABLE a AS SELECT 1; -- comment\nDROP TABLE b;\nSELECT 2");
  });

  test("uses a single query as is", () => {
    const query = "\nSELECT '--' AS dashes -- comment\n";
    expect(executionSql.createOperationTasks({ target, queries: [query] })).deep.equals([
      dataform.ExecutionTask.create({ type: "statement", statement: query }),
    ]);
  });

  test("skips empty queries", () => {
    expect(
      executionSql.createOperationTasks({ target, queries: ["  \n", "SELECT 1", ""] }),
    ).deep.equals([dataform.ExecutionTask.create({ type: "statement", statement: "SELECT 1" })]);
    expect(executionSql.createOperationTasks({ target, queries: [] })).deep.equals([]);
  });

  test("returns no tasks for disabled operations", () => {
    expect(
      executionSql.createOperationTasks({ target, queries: ["SELECT 1"], disabled: true }),
    ).deep.equals([]);
  });
});

suite("ExecutionSql for 4-part Lakehouse targets", () => {
  const executionSql = new ExecutionSql(
    {
      defaultDatabase: "project-id",
      defaultSchema: "default_dataset",
    },
    "3.1.5",
    () => "test_uuid",
  );

  const lakehouseTarget: dataform.ITarget = {
    database: "project-id",
    schema: "ecommerce_catalog.sales_dw",
    name: "customer_orders",
    targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
  };

  const lakehouseMetadata: dataform.ITableMetadata = {
    type: dataform.TableMetadata.Type.TABLE,
    target: lakehouseTarget,
    fields: [
      { name: "order_id", primitive: dataform.Field.Primitive.INTEGER },
      { name: "customer_id", primitive: dataform.Field.Primitive.INTEGER },
    ],
  };

  test("emits 4-part CREATE OR REPLACE TABLE and skips incompatible-type DROP VIEW IF EXISTS", () => {
    const table: dataform.ITable = {
      type: "table",
      enumType: dataform.TableType.TABLE,
      target: lakehouseTarget,
      query: "SELECT 1 AS order_id, 2 AS customer_id",
      bigquery: {
        partitionBy: "BUCKET(order_id, 16)",
      },
    };
    const incompatibleMetadata: dataform.ITableMetadata = {
      type: dataform.TableMetadata.Type.UNKNOWN,
      target: lakehouseTarget,
      fields: [],
    };

    const tasks = executionSql
      .publishTasks(table, { fullRefresh: false }, incompatibleMetadata)
      .build();

    expect(tasks.length).to.equal(1);
    expect(tasks[0].statement).to.not.include("drop view");
    expect(tasks[0].statement).to.equal(
      "create or replace table `project-id.ecommerce_catalog.sales_dw.customer_orders` " +
        "partition by BUCKET(order_id, 16) as SELECT 1 AS order_id, 2 AS customer_id",
    );
  });

  test("emits plain CREATE TABLE on first run / protected and CREATE OR REPLACE TABLE on fullRefresh (or overrideProtected) of 4-part incremental table", () => {
    const incTable: dataform.ITable = {
      type: "incremental",
      enumType: dataform.TableType.INCREMENTAL,
      target: lakehouseTarget,
      query: "SELECT 1 AS order_id, 2 AS customer_id",
      incrementalQuery: "SELECT 3 AS order_id, 4 AS customer_id",
    };
    const firstRunSql = executionSql
      .publishTasks(incTable, { fullRefresh: false })
      .build()[0].statement;
    const protectedFullRefreshSql = executionSql
      .publishTasks({ ...incTable, protected: true }, { fullRefresh: true })
      .build()[0].statement;
    const protectedOverrideFullRefreshSql = executionSql
      .publishTasks(
        { ...incTable, protected: true },
        { fullRefresh: true, overrideProtected: true },
        lakehouseMetadata,
      )
      .build()[0].statement;
    const fullRefreshSql = executionSql
      .publishTasks(incTable, { fullRefresh: true }, lakehouseMetadata)
      .build()[0].statement;
    expect(firstRunSql).to.equal(
      "create table `project-id.ecommerce_catalog.sales_dw.customer_orders` " +
        "as SELECT 1 AS order_id, 2 AS customer_id",
    );
    expect(protectedFullRefreshSql).to.equal(
      "create table `project-id.ecommerce_catalog.sales_dw.customer_orders` " +
        "as SELECT 1 AS order_id, 2 AS customer_id",
    );
    expect(protectedOverrideFullRefreshSql).to.equal(
      "create or replace table `project-id.ecommerce_catalog.sales_dw.customer_orders` " +
        "as SELECT 1 AS order_id, 2 AS customer_id",
    );
    expect(fullRefreshSql).to.equal(
      "create or replace table `project-id.ecommerce_catalog.sales_dw.customer_orders` " +
        "as SELECT 1 AS order_id, 2 AS customer_id",
    );
  });

  test("emits valid 4-part DML for incremental INSERT, MERGE, and INSERT_OVERWRITE", () => {
    const baseIncTable: dataform.ITable = {
      type: "incremental",
      enumType: dataform.TableType.INCREMENTAL,
      target: lakehouseTarget,
      query: "SELECT 1 AS order_id, 2 AS customer_id",
      incrementalQuery: "SELECT 3 AS order_id, 4 AS customer_id",
    };

    const insertSql = executionSql
      .publishTasks(baseIncTable, { fullRefresh: false }, lakehouseMetadata)
      .build()[0].statement;
    expect(insertSql).to.include(
      "insert into `project-id.ecommerce_catalog.sales_dw.customer_orders`",
    );
    expect(insertSql).to.include("(`order_id`,`customer_id`)");

    const mergeSql = executionSql
      .publishTasks(
        { ...baseIncTable, uniqueKey: ["order_id"] },
        { fullRefresh: false },
        lakehouseMetadata,
      )
      .build()[0].statement;
    expect(mergeSql).to.include(
      "merge `project-id.ecommerce_catalog.sales_dw.customer_orders` DATAFORM_DEST",
    );

    const insertOverwriteSql = executionSql
      .publishTasks(
        {
          ...baseIncTable,
          incrementalStrategy: dataform.IncrementalStrategy.INSERT_OVERWRITE,
          bigquery: { partitionBy: "DATE(ts)" },
        },
        { fullRefresh: false },
        lakehouseMetadata,
      )
      .build()[0].statement;
    expect(insertOverwriteSql).to.include(
      "CREATE OR REPLACE TEMP TABLE `staging_table_temp_test_uuid`",
    );
    expect(insertOverwriteSql).to.include(
      "MERGE `project-id.ecommerce_catalog.sales_dw.customer_orders` DATAFORM_DEST",
    );
  });

  test("handles onSchemaChange = FAIL on 4-part target without procedure in catalog.namespace or 5-part INFORMATION_SCHEMA", () => {
    const table: dataform.ITable = {
      type: "incremental",
      enumType: dataform.TableType.INCREMENTAL,
      target: lakehouseTarget,
      query: "SELECT 1 AS order_id, 2 AS customer_id",
      incrementalQuery: "SELECT 1 AS order_id, 2 AS customer_id, 'new' AS status",
      onSchemaChange: dataform.OnSchemaChange.FAIL,
    };

    const sql = executionSql
      .publishTasks(table, { fullRefresh: false }, lakehouseMetadata)
      .build()[0].statement;

    expect(sql).to.not.include("CREATE OR REPLACE PROCEDURE");
    expect(sql).to.not.include("ecommerce_catalog.sales_dw.INFORMATION_SCHEMA");
    expect(sql).to.not.include("ecommerce_catalog.sales_dw.df_osc_");
    expect(sql).to.include(
      "CREATE OR REPLACE TABLE `project-id.default_dataset.customer_orders_df_temp_test_uuid_empty`",
    );
    expect(sql).to.include("SET dataform_columns = ARRAY<STRING>['order_id', 'customer_id'];");
    expect(sql).to.include("FROM `project-id.default_dataset.INFORMATION_SCHEMA.COLUMNS`");
    expect(sql).to.include("Schema mismatch defined by on_schema_change = 'FAIL'.");
    expect(sql).to.include(
      "EXCEPTION WHEN ERROR THEN\n  DROP TABLE IF EXISTS `project-id.default_dataset.customer_orders_df_temp_test_uuid_empty`;\n  RAISE;\nEND;",
    );
    expect(sql).to.include(
      "OPTIONS(expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 1 DAY))",
    );
    expect(sql).to.include("SET dataform_columns_list =");
    expect(sql).to.include("EXECUTE IMMEDIATE");
    const afterScript = sql.split("EXCEPTION WHEN ERROR THEN")[1];
    expect(afterScript).to.not.include("insert into");
    expect(afterScript).to.not.include("merge ");
  });

  test("handles onSchemaChange = EXTEND on 4-part target and applies schemaSuffix to scratch dataset", () => {
    const suffixedExecutionSql = new ExecutionSql(
      {
        defaultDatabase: "project-id",
        defaultSchema: "default_dataset",
        schemaSuffix: "staging",
      },
      "3.1.5",
      () => "test_uuid",
    );
    const table: dataform.ITable = {
      type: "incremental",
      enumType: dataform.TableType.INCREMENTAL,
      target: lakehouseTarget,
      query: "SELECT 1 AS order_id, 2 AS customer_id",
      incrementalQuery: "SELECT 1 AS order_id, 2 AS customer_id, 'new' AS status",
      onSchemaChange: dataform.OnSchemaChange.EXTEND,
    };

    const sql = suffixedExecutionSql
      .publishTasks(table, { fullRefresh: false }, lakehouseMetadata)
      .build()[0].statement;

    expect(sql).to.not.include("CREATE OR REPLACE PROCEDURE");
    expect(sql).to.not.include("ecommerce_catalog.sales_dw.INFORMATION_SCHEMA");
    expect(sql).to.include(
      "CREATE OR REPLACE TABLE `project-id.default_dataset_staging.customer_orders_df_temp_test_uuid_empty`",
    );
    expect(sql).to.include("FROM `project-id.default_dataset_staging.INFORMATION_SCHEMA.COLUMNS`");
    expect(sql).to.include(
      '"ALTER TABLE `project-id.ecommerce_catalog.sales_dw.customer_orders` "',
    );
    expect(sql).to.include("ADD COLUMN IF NOT EXISTS");
  });

  test("handles onSchemaChange = SYNCHRONIZE on 4-part target with DECLARE statements first in BEGIN block", () => {
    const table: dataform.ITable = {
      type: "incremental",
      enumType: dataform.TableType.INCREMENTAL,
      target: lakehouseTarget,
      uniqueKey: ["order_id"],
      query: "SELECT 1 AS order_id, 2 AS customer_id",
      incrementalQuery: "SELECT 1 AS order_id, 'new' AS status",
      onSchemaChange: dataform.OnSchemaChange.SYNCHRONIZE,
    };

    const sql = executionSql
      .publishTasks(table, { fullRefresh: false }, lakehouseMetadata)
      .build()[0].statement;

    expect(sql).to.not.include("CREATE OR REPLACE PROCEDURE");
    expect(sql).to.not.include("ecommerce_catalog.sales_dw.INFORMATION_SCHEMA");
    expect(sql).to.include("DECLARE dataform_invalid_removed_columns ARRAY<STRING>;");
    expect(sql).to.include(
      "Cannot drop columns %T as they are part of the unique key for table `project-id.ecommerce_catalog.sales_dw.customer_orders`",
    );
    expect(sql).to.include("DROP COLUMN IF EXISTS");
    expect(sql).to.include("ADD COLUMN IF NOT EXISTS");
    expect(sql).to.include("SET dataform_columns_list =");
    expect(sql).to.include("SET dataform_columns_merge =");
    expect(sql).to.include("EXECUTE IMMEDIATE");
    const afterScript = sql.split("EXCEPTION WHEN ERROR THEN")[1];
    expect(afterScript).to.not.include("insert into");
    expect(afterScript).to.not.include("merge ");

    const scriptBody = sql.split("BEGIN\n")[1].split("\nEXCEPTION WHEN ERROR THEN")[0];
    const statements = scriptBody
      .split(";")
      .map((s) =>
        s
          .split("\n")
          .filter((line) => !line.trim().startsWith("--"))
          .join("\n")
          .trim(),
      )
      .filter((s) => s.length > 0);

    let seenNonDeclare = false;
    for (const stmt of statements) {
      if (stmt.toUpperCase().startsWith("DECLARE ")) {
        expect(seenNonDeclare).to.equal(false);
      } else {
        seenNonDeclare = true;
      }
    }
  });

  test("creates operation tasks for 4-part Lakehouse operation target", () => {
    const tasks = executionSql.createOperationTasks({
      target: lakehouseTarget,
      hasOutput: true,
      queries: [
        "CREATE OR REPLACE TABLE `project-id.ecommerce_catalog.sales_dw.customer_orders` (order_id INT64)",
      ],
    });
    expect(tasks).deep.equals([
      dataform.ExecutionTask.create({
        type: "statement",
        statement:
          "CREATE OR REPLACE TABLE `project-id.ecommerce_catalog.sales_dw.customer_orders` (order_id INT64)",
      }),
    ]);
  });

  test("throws on incremental Lakehouse write with missing schema fields across all onSchemaChange modes including IGNORE", () => {
    for (const onSchemaChange of [
      dataform.OnSchemaChange.IGNORE,
      dataform.OnSchemaChange.FAIL,
      dataform.OnSchemaChange.EXTEND,
      dataform.OnSchemaChange.SYNCHRONIZE,
    ]) {
      const table: dataform.ITable = {
        type: "incremental",
        enumType: dataform.TableType.INCREMENTAL,
        target: lakehouseTarget,
        query: "SELECT 1 AS order_id",
        incrementalQuery: "SELECT 1 AS order_id",
        onSchemaChange,
      };
      expect(() =>
        executionSql.publishTasks(
          table,
          { fullRefresh: false },
          dataform.TableMetadata.create({
            type: dataform.TableMetadata.Type.TABLE,
            target: lakehouseTarget,
          }),
        ),
      ).to.throw(/missing schema fields/);
    }
  });

  test("places scratch table in defaultDatabase when Lakehouse catalog lives in another project and throws if defaultProject is unset", () => {
    const crossProjectExecutionSql = new ExecutionSql(
      {
        defaultDatabase: "default-project",
        databaseSuffix: "dev",
        defaultSchema: "default_dataset",
        schemaSuffix: "staging",
      },
      "3.1.5",
      () => "test_uuid",
    );
    const crossProjectTable: dataform.ITable = {
      type: "incremental",
      enumType: dataform.TableType.INCREMENTAL,
      target: {
        database: "catalog-project",
        schema: "ecommerce_catalog.sales_dw",
        name: "customer_orders",
        targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
      },
      query: "SELECT 1 AS order_id",
      incrementalQuery: "SELECT 1 AS order_id",
      onSchemaChange: dataform.OnSchemaChange.EXTEND,
    };

    const sql = crossProjectExecutionSql
      .publishTasks(crossProjectTable, { fullRefresh: false }, lakehouseMetadata)
      .build()[0].statement;

    expect(sql).to.include(
      "CREATE OR REPLACE TABLE `default-project_dev.default_dataset_staging.customer_orders_df_temp_test_uuid_empty`",
    );
    expect(sql).to.include(
      "FROM `default-project_dev.default_dataset_staging.INFORMATION_SCHEMA.COLUMNS`",
    );
    expect(sql).to.include(
      '"ALTER TABLE `catalog-project.ecommerce_catalog.sales_dw.customer_orders` "',
    );

    const noDefaultDbExecutionSql = new ExecutionSql({ defaultSchema: "default_dataset" }, "3.1.5");
    expect(() =>
      noDefaultDbExecutionSql.publishTasks(
        crossProjectTable,
        { fullRefresh: false },
        lakehouseMetadata,
      ),
    ).to.throw(/'defaultProject' must be defined/);
  });

  test("matches golden SQL for 4-part Lakehouse onSchemaChange = EXTEND with incremental pre/post ops and single DML", () => {
    const table: dataform.ITable = {
      type: "incremental",
      enumType: dataform.TableType.INCREMENTAL,
      target: lakehouseTarget,
      uniqueKey: ["order_id"],
      query: "SELECT 1 AS order_id, 2 AS customer_id",
      incrementalQuery: "SELECT 1 AS order_id, 2 AS customer_id, 'new' AS status",
      preOps: ["SELECT 'regular_pre_op'"],
      postOps: ["SELECT 'regular_post_op'"],
      incrementalPreOps: ["SELECT 'inc_pre_op'"],
      incrementalPostOps: ["SELECT 'inc_post_op'"],
      onSchemaChange: dataform.OnSchemaChange.EXTEND,
    };

    const sql = executionSql
      .publishTasks(table, { fullRefresh: false }, lakehouseMetadata)
      .build()
      .map((t) => t.statement)
      .join("\n;\n");

    const expectedSql = fs.readFileSync(
      "cli/api/goldens/lakehouse_on_schema_change_extend.sql",
      "utf8",
    );
    expect(sql).to.equal(expectedSql.trim());
    expect(sql.match(/\bmerge\b/gi)?.length).to.equal(1);
  });

  test("treats standard targets with dotted schema without TARGET_TYPE_LAKEHOUSE as regular 3-part targets", () => {
    const dottedTarget: dataform.ITarget = {
      database: "project-id",
      schema: ".dotted_dataset",
      name: "std_orders",
    };
    const incompatibleMetadata: dataform.ITableMetadata = {
      type: dataform.TableMetadata.Type.VIEW,
      target: dottedTarget,
      fields: [],
    };
    const regularTable: dataform.ITable = {
      type: "table",
      enumType: dataform.TableType.TABLE,
      target: dottedTarget,
      query: "SELECT 1 AS order_id",
    };
    const tableSql = executionSql
      .publishTasks(regularTable, { fullRefresh: false }, incompatibleMetadata)
      .build()[0].statement;
    expect(tableSql).to.not.include("drop view");
    expect(tableSql).to.equal(
      "create or replace table `project-id..dotted_dataset.std_orders` as SELECT 1 AS order_id",
    );

    const incTable: dataform.ITable = {
      type: "incremental",
      enumType: dataform.TableType.INCREMENTAL,
      target: dottedTarget,
      query: "SELECT 1 AS order_id",
      incrementalQuery: "SELECT 1 AS order_id, 'new' AS status",
      onSchemaChange: dataform.OnSchemaChange.EXTEND,
    };
    // Initial incremental creation still uses CREATE OR REPLACE TABLE for standard targets.
    const firstRunSql = executionSql
      .publishTasks(incTable, { fullRefresh: false })
      .build()[0].statement;
    expect(firstRunSql).to.include(
      "create or replace table `project-id..dotted_dataset.std_orders`",
    );

    // Incremental onSchemaChange queries the target dataset's own INFORMATION_SCHEMA (no scratch dataset).
    const existingMetadata: dataform.ITableMetadata = {
      type: dataform.TableMetadata.Type.TABLE,
      target: dottedTarget,
      fields: [{ name: "order_id", primitive: dataform.Field.Primitive.INTEGER }],
    };
    const oscSql = executionSql
      .publishTasks(incTable, { fullRefresh: false }, existingMetadata)
      .build()[0].statement;
    expect(oscSql).to.include("FROM `project-id..dotted_dataset.INFORMATION_SCHEMA.COLUMNS`");
    expect(oscSql).to.not.include("default_dataset");
    expect(oscSql).to.not.include("expiration_timestamp");
  });
});

suite("ExecutionSql default uniqueIdGenerator", () => {
  const executionSql = new ExecutionSql(
    { defaultDatabase: "project-id", defaultSchema: "dataset-id" },
    "2.0.0",
  );
  const tableMetadata: dataform.ITableMetadata = {
    type: dataform.TableMetadata.Type.TABLE,
    fields: [{ name: "id", primitive: dataform.Field.Primitive.INTEGER }],
  };
  const baseTable: dataform.ITable = {
    type: "incremental",
    enumType: dataform.TableType.INCREMENTAL,
    target: { database: "project-id", schema: "dataset-id", name: "tbl" },
    query: "SELECT 1 AS id, TIMESTAMP '2024-01-01 00:00:00 UTC' AS ts",
    incrementalQuery: "SELECT 2 AS id, TIMESTAMP '2024-01-02 00:00:00 UTC' AS ts",
    incrementalStrategy: dataform.IncrementalStrategy.INSERT_OVERWRITE,
    bigquery: { partitionBy: "DATE(ts)" },
  };

  test("generates 16-character lowercase hex temporary identifiers for onSchemaChange and staging tables", () => {
    const table: dataform.ITable = {
      ...baseTable,
      onSchemaChange: dataform.OnSchemaChange.EXTEND,
    };

    const sql = executionSql
      .publishTasks(table, { fullRefresh: false }, tableMetadata)
      .build()[0].statement;

    const emptyTempMatches = sql.match(/tbl_df_temp_[0-9a-f]{16}_empty/g);
    const stagingMatches = sql.match(/`staging_table_temp_[0-9a-f]{16}`/g);

    expect(emptyTempMatches).to.have.lengthOf(4);
    expect(new Set(emptyTempMatches).size).to.equal(1);
    expect(stagingMatches).to.have.lengthOf(4);
    expect(new Set(stagingMatches).size).to.equal(1);

    const emptyTempId = emptyTempMatches[0].slice("tbl_df_temp_".length, -"_empty".length);
    const stagingId = stagingMatches[0].slice("`staging_table_temp_".length, -"`".length);
    expect(stagingId).to.not.equal(emptyTempId);
  });

  test("generates distinct temporary identifiers across consecutive invocations", () => {
    const firstSql = executionSql
      .publishTasks(baseTable, { fullRefresh: false }, tableMetadata)
      .build()[0].statement;
    const secondSql = executionSql
      .publishTasks(baseTable, { fullRefresh: false }, tableMetadata)
      .build()[0].statement;

    const firstId = firstSql.match(/`staging_table_temp_([0-9a-f]{16})`/)?.[1];
    const secondId = secondSql.match(/`staging_table_temp_([0-9a-f]{16})`/)?.[1];

    expect(firstId).to.match(/^[0-9a-f]{16}$/);
    expect(secondId).to.match(/^[0-9a-f]{16}$/);
    expect(firstId).to.not.equal(secondId);
  });
});

suite("ExecutionSql table types and clean SQL", () => {
  const executionSql = new ExecutionSql(
    {
      defaultDatabase: "project-id",
      defaultSchema: "dataset-id",
    },
    "3.0.0",
  );
  const target: dataform.ITarget = {
    database: "project-id",
    schema: "dataset-id",
    name: "my_model",
  };
  const allExistingTypes = [
    dataform.TableMetadata.Type.TABLE,
    dataform.TableMetadata.Type.VIEW,
    dataform.TableMetadata.Type.MATERIALIZED_VIEW,
    dataform.TableMetadata.Type.EXTERNAL,
    dataform.TableMetadata.Type.SNAPSHOT,
    dataform.TableMetadata.Type.UNKNOWN,
  ];

  test("emits no DROP or DECLARE/IF type-detection logic for table, view, or materialized view", () => {
    const actions: dataform.ITable[] = [
      { target, type: "table", enumType: dataform.TableType.TABLE, query: "select 1 as id" },
      { target, type: "view", enumType: dataform.TableType.VIEW, query: "select 1 as id" },
      {
        target,
        type: "view",
        enumType: dataform.TableType.VIEW,
        materialized: true,
        query: "select 1 as id",
      },
      {
        target,
        type: "incremental",
        enumType: dataform.TableType.INCREMENTAL,
        query: "select 1 as id",
        incrementalQuery: "select 2 as id",
      },
    ];

    for (const action of actions) {
      for (const existingType of allExistingTypes) {
        const sql = executionSql
          .publishTasks(action, {}, { target, type: existingType, fields: [{ name: "id" }] })
          .build()
          .map((t) => t.statement)
          .join("\n")
          .toLowerCase();
        expect(sql).to.not.include("drop ");
        expect(sql).to.not.include("declare ");
        expect(sql).to.not.include("information_schema");
      }
    }
  });

  test("shouldWriteIncrementally is true only when existing object is a TABLE", () => {
    const incrementalTable: dataform.ITable = {
      target,
      type: "incremental",
      enumType: dataform.TableType.INCREMENTAL,
      query: "select 1 as id",
      incrementalQuery: "select 2 as id",
    };

    expect(
      executionSql.shouldWriteIncrementally(
        incrementalTable,
        {},
        { target, type: dataform.TableMetadata.Type.TABLE },
      ),
    ).to.equal(true);

    for (const nonTableType of [
      dataform.TableMetadata.Type.VIEW,
      dataform.TableMetadata.Type.MATERIALIZED_VIEW,
      dataform.TableMetadata.Type.EXTERNAL,
      dataform.TableMetadata.Type.SNAPSHOT,
      dataform.TableMetadata.Type.UNKNOWN,
    ]) {
      expect(
        executionSql.shouldWriteIncrementally(incrementalTable, {}, { target, type: nonTableType }),
        `type ${dataform.TableMetadata.Type[nonTableType]} should not write incrementally`,
      ).to.equal(false);
    }

    expect(executionSql.shouldWriteIncrementally(incrementalTable, {}, undefined)).to.equal(false);
  });

  test("incremental action over existing MATERIALIZED_VIEW uses non-incremental preOps and CREATE OR REPLACE TABLE", () => {
    const incrementalTable: dataform.ITable = {
      target,
      type: "incremental",
      enumType: dataform.TableType.INCREMENTAL,
      protected: true,
      query: "select 1 as id",
      incrementalQuery: "select 2 as id",
      preOps: ["select 'full_pre'"],
      incrementalPreOps: ["select 'inc_pre'"],
      postOps: ["select 'full_post'"],
      incrementalPostOps: ["select 'inc_post'"],
    };

    const sql = executionSql
      .publishTasks(
        incrementalTable,
        { fullRefresh: false },
        { target, type: dataform.TableMetadata.Type.MATERIALIZED_VIEW, fields: [{ name: "id" }] },
      )
      .build()[0].statement;

    expect(sql).to.equal(
      "select 'full_pre';\ncreate or replace table `project-id.dataset-id.my_model` as select 1 as id;\nselect 'full_post'",
    );
  });
});
