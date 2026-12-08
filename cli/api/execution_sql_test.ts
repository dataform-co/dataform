import { expect } from "chai";
import * as fs from "fs-extra";
import * as vm from "vm";

import { ExecutionSql, FORMAT_DATA_TYPE_JS } from "df/cli/api/dbadapters/execution_sql";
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

      const errorHandler = fullSql.split("\nEXCEPTION WHEN ERROR THEN\n")[1];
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
      /^BEGIN\nBEGIN\n\n-- Declare variables for schema comparison and strategy execution.\nDECLARE dataform_columns ARRAY<STRUCT<column_name STRING, data_type STRING, is_partitioning_column STRING, clustering_ordinal_position INT64>>;/,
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

  test("filters narrowing type changes before validating and applies ALTER COLUMN before DROP/ADD without IF EXISTS", () => {
    const emptyAlterLiteral =
      '"ALTER TABLE `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty` "';
    const emptyCreateLiteral =
      '"CREATE OR REPLACE TABLE `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty` ("';

    for (const strategy of [
      dataform.OnSchemaChange.FAIL,
      dataform.OnSchemaChange.EXTEND,
      dataform.OnSchemaChange.SYNCHRONIZE,
    ]) {
      const sql = executionSql
        .publishTasks(
          { ...baseTable, onSchemaChange: strategy, uniqueKey: ["id"] },
          { fullRefresh: false },
          tableMetadata,
        )
        .build()[0].statement;

      const formatUdfIdx = sql.indexOf("CREATE TEMP FUNCTION dataform_format_data_type");
      const dropUdfIdx = sql.indexOf("DROP FUNCTION IF EXISTS dataform_format_data_type;");
      const reverseAlterIdx = sql.indexOf(emptyAlterLiteral);
      const stagingIdx = sql.indexOf("CREATE OR REPLACE TEMP TABLE `staging_table_temp_test_uuid`");
      expect(formatUdfIdx).to.be.greaterThan(-1);
      expect(dropUdfIdx).to.be.greaterThan(formatUdfIdx);
      expect(reverseAlterIdx).to.be.greaterThan(dropUdfIdx);
      expect(stagingIdx).to.be.greaterThan(reverseAlterIdx);
      expect(sql).to.not.include("ALTER COLUMN IF EXISTS");

      if (strategy === dataform.OnSchemaChange.FAIL) {
        const raiseIdx = sql.indexOf("Schema mismatch defined by on_schema_change = 'FAIL'.");
        expect(raiseIdx).to.be.greaterThan(reverseAlterIdx);
        expect(sql).to.not.include(emptyCreateLiteral);
        expect(sql).to.not.include("INFORMATION_SCHEMA.KEY_COLUMN_USAGE");
        expect(sql).to.not.include("Cannot change data type of partitioning columns");
        continue;
      }

      const partGuardIdx = sql.indexOf("Cannot change data type of partitioning columns");
      const preValidateCreateIdx = sql.indexOf(emptyCreateLiteral);
      const kcuIdx = sql.indexOf("INFORMATION_SCHEMA.KEY_COLUMN_USAGE");
      const clusterByIdx = sql.indexOf(" CLUSTER BY ");
      const forwardAlterIdx = sql.indexOf(emptyAlterLiteral, preValidateCreateIdx);
      const applySection = sql.slice(stagingIdx);
      const alterTypeIdx = applySection.indexOf("ALTER COLUMN `%s` SET DATA TYPE %s");
      const addColIdx = applySection.indexOf("ADD COLUMN IF NOT EXISTS");

      expect(partGuardIdx).to.be.greaterThan(reverseAlterIdx);
      expect(preValidateCreateIdx).to.be.greaterThan(partGuardIdx);
      expect(kcuIdx).to.be.greaterThan(preValidateCreateIdx);
      expect(clusterByIdx).to.be.greaterThan(kcuIdx);
      expect(forwardAlterIdx).to.be.greaterThan(clusterByIdx);
      expect(stagingIdx).to.be.greaterThan(forwardAlterIdx);
      expect(alterTypeIdx).to.be.greaterThan(-1);
      expect(addColIdx).to.be.greaterThan(alterTypeIdx);

      if (strategy === dataform.OnSchemaChange.SYNCHRONIZE) {
        const dropColIdx = applySection.indexOf("DROP COLUMN IF EXISTS");
        expect(dropColIdx).to.be.greaterThan(alterTypeIdx);
        expect(addColIdx).to.be.greaterThan(dropColIdx);
      }
    }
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

  test("escapes the target when creating and dropping a table", () => {
    // The name contains every character that could end a quoted identifier or a string literal.
    const target = { database: "project-id", schema: "dataset-id", name: "a`b\"c'd\\" };
    // The target as a quoted identifier: backslashes and backticks are escaped.
    const identifier = "`project-id.dataset-id.a\\`b\"c'd\\\\`";

    expect(executionSql.resolveTarget(target)).equals(identifier);
    expect(executionSql.dropIfExists(target, dataform.TableMetadata.Type.TABLE)).equals(
      `drop table if exists ${identifier}`,
    );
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
      // Inside EXECUTE IMMEDIATE string literals, the backslashes and double quotes of the quoted
      // identifier are escaped once more.
      [
        '"CREATE OR REPLACE TABLE `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty` ("',
        '"CREATE OR REPLACE TABLE `p\\\\`r.d\\\\\\\\s.a\\\\`b\\"c\'d\\\\\\\\_df_temp_test_uuid_empty` ("',
      ],
      [
        '"ALTER TABLE `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty` "',
        '"ALTER TABLE `p\\\\`r.d\\\\\\\\s.a\\\\`b\\"c\'d\\\\\\\\_df_temp_test_uuid_empty` "',
      ],
      [
        "`project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty`",
        "`p\\`r.d\\\\s.a\\`b\"c'd\\\\_df_temp_test_uuid_empty`",
      ],
      [
        "`project-id.dataset-id.INFORMATION_SCHEMA.COLUMNS`",
        "`p\\`r.d\\\\s.INFORMATION_SCHEMA.COLUMNS`",
      ],
      [
        "`project-id.dataset-id.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS`",
        "`p\\`r.d\\\\s.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS`",
      ],
      [
        "`project-id.dataset-id.INFORMATION_SCHEMA.KEY_COLUMN_USAGE`",
        "`p\\`r.d\\\\s.INFORMATION_SCHEMA.KEY_COLUMN_USAGE`",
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

    expect(emptyTempMatches).to.have.lengthOf(10);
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

suite("FORMAT_DATA_TYPE_JS", () => {
  type FieldPathEntry = {
    field_path: string;
    data_type: string;
    collation_name?: string | null;
  };

  const formatDataType = (
    rootPath: string,
    rawType: string,
    fieldEntries: FieldPathEntry[] | null,
    collationEntries: FieldPathEntry[] | null = fieldEntries,
  ): string =>
    vm.runInNewContext(`(() => {\n${FORMAT_DATA_TYPE_JS}\n})()`, {
      root_path: rootPath,
      raw_type: rawType,
      field_entries: fieldEntries,
      collation_entries: collationEntries,
    }) as string;

  test("re-quotes flexible and reserved subfield names in exact raw_type order even when field_entries are shuffled", () => {
    const rawType =
      "STRUCT<sub-a INT64, my field STRING, a<b INT64, a>b INT64, `order` STRING, foo int64 STRING>";
    const shuffledEntries = [
      { field_path: "s.foo int64", data_type: "STRING" },
      { field_path: "s.order", data_type: "STRING" },
      { field_path: "s", data_type: rawType },
      { field_path: "s.a>b", data_type: "INT64" },
      { field_path: "s.a<b", data_type: "INT64" },
      { field_path: "s.my field", data_type: "STRING" },
      { field_path: "s.sub-a", data_type: "INT64" },
    ];
    expect(formatDataType("s", rawType, shuffledEntries)).to.equal(
      "STRUCT<`sub-a` INT64, `my field` STRING, `a<b` INT64, `a>b` INT64, `order` STRING, `foo int64` STRING>",
    );
  });

  test("re-quotes nested STRUCTs, ARRAY<STRUCT<...>>, parameterized types, and arbitrary scalar types", () => {
    const innerType = "STRUCT<z-1 NUMERIC(10, 2), a 2 RANGE<DATE>, fut FUTURE_TYPE>";
    const rawType = `ARRAY<STRUCT<outer-f ${innerType}, arr-f ARRAY<STRUCT<k>v STRING(5)>>>>`;
    const entries = [
      { field_path: "col.outer-f.fut", data_type: "FUTURE_TYPE" },
      { field_path: "col.outer-f.a 2", data_type: "RANGE<DATE>" },
      { field_path: "col.outer-f.z-1", data_type: "NUMERIC(10, 2)" },
      { field_path: "col.outer-f", data_type: innerType },
      { field_path: "col.arr-f.k>v", data_type: "STRING(5)" },
      { field_path: "col.arr-f", data_type: "ARRAY<STRUCT<k>v STRING(5)>>" },
      { field_path: "col", data_type: rawType },
    ];
    expect(formatDataType("col", rawType, entries)).to.equal(
      "ARRAY<STRUCT<`outer-f` STRUCT<`z-1` NUMERIC(10, 2), `a 2` RANGE<DATE>, `fut` FUTURE_TYPE>, `arr-f` ARRAY<STRUCT<`k>v` STRING(5)>>>>",
    );
  });

  test("handles backticked path segments, prototype property names, and backtracking on ambiguous angle-bracket names", () => {
    expect(
      formatDataType("`order`", "STRUCT<constructor INT64, toString STRING>", [
        { field_path: "`order`.toString", data_type: "STRING" },
        { field_path: "`order`.constructor", data_type: "INT64" },
      ]),
    ).to.equal("STRUCT<`constructor` INT64, `toString` STRING>");

    const ambiguousType = "STRUCT<a STRUCT<x INT64> INT64, a STRUCT<x INT64>>";
    expect(
      formatDataType("s", ambiguousType, [
        { field_path: "s.a", data_type: "STRUCT<x INT64>" },
        { field_path: "s.a.x", data_type: "INT64" },
        { field_path: "s.a STRUCT<x INT64>", data_type: "INT64" },
      ]),
    ).to.equal("STRUCT<`a STRUCT<x INT64>` INT64, `a` STRUCT<`x` INT64>>");
  });

  test("attaches COLLATE clauses for STRING, STRING(L), ARRAY<STRING>, and nested STRUCT paths", () => {
    expect(
      formatDataType("c", "STRING", [
        { field_path: "c", data_type: "STRING", collation_name: "und:ci" },
      ]),
    ).to.equal("STRING COLLATE 'und:ci'");
    expect(
      formatDataType("c", "STRING(5)", [
        { field_path: "c", data_type: "STRING(5)", collation_name: "und:ci" },
      ]),
    ).to.equal("STRING(5) COLLATE 'und:ci'");
    expect(
      formatDataType("c", "STRING(5)", [
        { field_path: "c", data_type: "STRING(5)", collation_name: "" },
      ]),
    ).to.equal("STRING(5) COLLATE ''");
    expect(
      formatDataType("c", "STRING", [
        { field_path: "c", data_type: "STRING", collation_name: "NULL" },
      ]),
    ).to.equal("STRING");
    expect(
      formatDataType("c", "STRING", [
        { field_path: "c", data_type: "STRING", collation_name: null },
      ]),
    ).to.equal("STRING");
    expect(formatDataType("c", "STRING", [{ field_path: "c", data_type: "STRING" }])).to.equal(
      "STRING",
    );
    expect(
      formatDataType("arr", "ARRAY<STRING>", [
        { field_path: "arr", data_type: "ARRAY<STRING>", collation_name: "und:ci" },
      ]),
    ).to.equal("ARRAY<STRING COLLATE 'und:ci'>");
    expect(
      formatDataType("arr", "ARRAY<STRING(5)>", [
        { field_path: "arr", data_type: "ARRAY<STRING(5)>", collation_name: "" },
      ]),
    ).to.equal("ARRAY<STRING(5) COLLATE ''>");

    const structType =
      "STRUCT<sub-a STRING, arr ARRAY<STRING>, empty_c STRING(10), plain STRING, items ARRAY<STRUCT<label STRING>>>";
    const structEntries: FieldPathEntry[] = [
      { field_path: "s", data_type: structType, collation_name: "NULL" },
      { field_path: "s.sub-a", data_type: "STRING", collation_name: "und:ci" },
      { field_path: "s.arr", data_type: "ARRAY<STRING>", collation_name: "und:ci" },
      { field_path: "s.empty_c", data_type: "STRING(10)", collation_name: "" },
      { field_path: "s.plain", data_type: "STRING", collation_name: "NULL" },
      { field_path: "s.items", data_type: "ARRAY<STRUCT<label STRING>>", collation_name: "NULL" },
      { field_path: "s.items.label", data_type: "STRING", collation_name: "und:ci" },
    ];
    expect(formatDataType("s", structType, structEntries)).to.equal(
      "STRUCT<`sub-a` STRING COLLATE 'und:ci', `arr` ARRAY<STRING COLLATE 'und:ci'>, `empty_c` STRING(10) COLLATE '', `plain` STRING, `items` ARRAY<STRUCT<`label` STRING COLLATE 'und:ci'>>>",
    );
  });

  test("applies separate collation_entries case-insensitively, skips non-STRING types, and escapes quotes/backslashes", () => {
    const newEntries: FieldPathEntry[] = [
      { field_path: "s.A", data_type: "STRING", collation_name: "NULL" },
      { field_path: "s.B", data_type: "INT64", collation_name: "NULL" },
      { field_path: "s.c", data_type: "NUMERIC", collation_name: "NULL" },
    ];
    const oldEntries: FieldPathEntry[] = [
      { field_path: "s.a", data_type: "STRING(5)", collation_name: "und:ci" },
      { field_path: "s.b", data_type: "STRING", collation_name: "und:ci" },
      { field_path: "s.c", data_type: "INT64", collation_name: "NULL" },
    ];
    expect(
      formatDataType("s", "STRUCT<A STRING, B INT64, c NUMERIC>", newEntries, oldEntries),
    ).to.equal("STRUCT<`A` STRING COLLATE 'und:ci', `B` INT64, `c` NUMERIC>");

    expect(
      formatDataType("c", "STRING", null, [
        { field_path: "c", data_type: "STRING", collation_name: String.raw`a\b'c` },
      ]),
    ).to.equal(String.raw`STRING COLLATE 'a\\b\'c'`);
  });

  test("returns scalar types unchanged and throws on mismatched field_entries", () => {
    expect(formatDataType("id", "INT64", null)).to.equal("INT64");
    expect(() =>
      formatDataType("s", "STRUCT<a INT64, b STRING>", [{ field_path: "s.a", data_type: "INT64" }]),
    ).to.throw("Failed to parse STRUCT data_type");
  });
});
