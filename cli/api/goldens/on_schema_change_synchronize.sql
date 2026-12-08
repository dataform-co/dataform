BEGIN

-- Declare variables for schema comparison and strategy execution.
DECLARE dataform_columns ARRAY<STRUCT<column_name STRING, data_type STRING, is_partitioning_column STRING, clustering_ordinal_position INT64>>;
DECLARE dataform_columns_list STRING;
DECLARE dataform_columns_merge STRING;
DECLARE dataform_temp_table_columns ARRAY<STRUCT<column_name STRING, data_type STRING>>;
DECLARE dataform_columns_added ARRAY<STRUCT<column_name STRING, data_type STRING>>;
DECLARE dataform_columns_removed ARRAY<STRING>;
DECLARE dataform_columns_type_candidates ARRAY<STRUCT<column_name STRING, old_data_type STRING, new_data_type STRING, reverse_old_data_type STRING>>;
DECLARE dataform_columns_type_changed ARRAY<STRUCT<column_name STRING, old_data_type STRING, new_data_type STRING>> DEFAULT [];
DECLARE dataform_invalid_removed_columns ARRAY<STRING>;


-- Create empty table to extract schema of new query.
CREATE OR REPLACE TABLE `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty` AS (
  SELECT * FROM (select 1 as id, 'a' as field1, 'new' as field2
) AS insertions LIMIT 0
);


-- Compare schemas
SET dataform_columns = (
  SELECT IFNULL(ARRAY_AGG(STRUCT(column_name, data_type, is_partitioning_column, clustering_ordinal_position)), [])
  FROM `project-id.dataset-id.INFORMATION_SCHEMA.COLUMNS`
  WHERE table_name = 'incremental_on_schema_change'
);

SET dataform_temp_table_columns = (
  SELECT IFNULL(ARRAY_AGG(STRUCT(column_name, data_type)), [])
  FROM `project-id.dataset-id.INFORMATION_SCHEMA.COLUMNS`
  WHERE table_name = 'incremental_on_schema_change_df_temp_test_uuid_empty'
);

SET dataform_columns_added = (
  SELECT IFNULL(ARRAY_AGG(column_info), [])
  FROM UNNEST(dataform_temp_table_columns) AS column_info
  WHERE column_info.column_name NOT IN (SELECT col.column_name FROM UNNEST(dataform_columns) AS col)
);
SET dataform_columns_removed = (
  SELECT IFNULL(ARRAY_AGG(column_info.column_name), [])
  FROM UNNEST(dataform_columns) AS column_info
  WHERE column_info.column_name NOT IN (SELECT col.column_name FROM UNNEST(dataform_temp_table_columns) AS col)
);
SET dataform_columns_type_candidates = (
  SELECT IFNULL(
    ARRAY_AGG(STRUCT(old_col.column_name, old_col.data_type AS old_data_type, new_col.data_type AS new_data_type, old_col.data_type AS reverse_old_data_type)),
    []
  )
  FROM UNNEST(dataform_columns) AS old_col
  INNER JOIN UNNEST(dataform_temp_table_columns) AS new_col
    ON old_col.column_name = new_col.column_name
  WHERE old_col.data_type != new_col.data_type
);


-- Validate schema change strategy (SYNCHRONIZE).
SET dataform_invalid_removed_columns = (
  SELECT IFNULL(ARRAY_AGG(col), []) FROM UNNEST(dataform_columns_removed) AS col WHERE LOWER(col) IN UNNEST(["id"])
);

IF ARRAY_LENGTH(dataform_invalid_removed_columns) > 0 THEN
  RAISE USING MESSAGE = FORMAT(
    "Cannot drop columns %T as they are part of the unique key for table `project-id.dataset-id.incremental_on_schema_change`",
    dataform_invalid_removed_columns
  );
END IF;

IF EXISTS (SELECT 1 FROM UNNEST(dataform_columns_type_candidates) WHERE STRPOS(old_data_type, 'STRUCT<') > 0 OR STRPOS(old_data_type, 'STRING') > 0 OR STRPOS(new_data_type, 'STRUCT<') > 0 OR STRPOS(new_data_type, 'STRING') > 0) OR EXISTS (SELECT 1 FROM UNNEST(dataform_columns_added) WHERE STRPOS(data_type, 'STRUCT<') > 0 OR STRPOS(data_type, 'STRING') > 0) THEN
  CREATE TEMP FUNCTION dataform_format_data_type(
    root_path STRING,
    raw_type STRING,
    field_entries ARRAY<STRUCT<field_path STRING, data_type STRING, collation_name STRING>>,
    collation_entries ARRAY<STRUCT<field_path STRING, data_type STRING, collation_name STRING>>
  )
  RETURNS STRING
  LANGUAGE js AS r"""
const stripTicks = (s) =>
  s.length >= 2 && s[0] === "`" && s[s.length - 1] === "`" ? s.slice(1, -1) : s;
const normalizePath = (p) => p.split(".").map(stripTicks).join(".");
const escapeSqlSingleQuoted = (s) => s.replace(/\\/g, "\\\\").replace(/'/g, "\\'");
const root = normalizePath(root_path);
const childrenByParent = Object.create(null);
for (const entry of field_entries || []) {
  const normPath = normalizePath(entry.field_path);
  if (normPath === root) continue;
  const lastDot = normPath.lastIndexOf(".");
  if (lastDot === -1) continue;
  const parent = normPath.slice(0, lastDot);
  const name = normPath.slice(lastDot + 1);
  if (!childrenByParent[parent]) childrenByParent[parent] = [];
  childrenByParent[parent].push({ name, path: normPath, rawType: entry.data_type });
}
const collationByPath = Object.create(null);
for (const entry of collation_entries || []) {
  if (
    entry.collation_name !== null &&
    entry.collation_name !== undefined &&
    entry.collation_name !== "NULL"
  ) {
    collationByPath[normalizePath(entry.field_path).toLowerCase()] = entry.collation_name;
  }
}
function matchFields(inner, pos, remaining) {
  if (remaining.length === 0) {
    return pos === inner.length ? [] : null;
  }
  for (let i = 0; i < remaining.length; i++) {
    const child = remaining[i];
    const variants = [child.name + " " + child.rawType, "`" + child.name + "` " + child.rawType];
    for (const variant of variants) {
      if (!inner.startsWith(variant, pos)) continue;
      let nextPos = pos + variant.length;
      if (remaining.length > 1) {
        if (!inner.startsWith(", ", nextPos)) continue;
        nextPos += 2;
      } else if (nextPos !== inner.length) {
        continue;
      }
      const rest = remaining.slice(0, i).concat(remaining.slice(i + 1));
      const tail = matchFields(inner, nextPos, rest);
      if (tail !== null) {
        return [child].concat(tail);
      }
    }
  }
  return null;
}
function formatType(path, typeStr) {
  if (typeStr.startsWith("ARRAY<") && typeStr.endsWith(">")) {
    return "ARRAY<" + formatType(path, typeStr.slice(6, -1)) + ">";
  }
  if (typeStr.startsWith("STRUCT<") && typeStr.endsWith(">")) {
    const children = childrenByParent[path];
    if (!children || children.length === 0) {
      return typeStr;
    }
    const ordered = matchFields(typeStr.slice(7, -1), 0, children);
    if (ordered === null) {
      throw new Error("Failed to parse STRUCT data_type for " + path + ": " + typeStr);
    }
    return (
      "STRUCT<" +
      ordered.map((c) => "`" + c.name + "` " + formatType(c.path, c.rawType)).join(", ") +
      ">"
    );
  }
  if (typeStr === "STRING" || typeStr.startsWith("STRING(")) {
    const collation = collationByPath[path.toLowerCase()];
    if (collation !== undefined) {
      return typeStr + " COLLATE '" + escapeSqlSingleQuoted(collation) + "'";
    }
  }
  return typeStr;
}
return formatType(root, raw_type);
""";
  IF EXISTS (SELECT 1 FROM UNNEST(dataform_columns_added) WHERE STRPOS(data_type, 'STRUCT<') > 0 OR STRPOS(data_type, 'STRING') > 0) THEN
    SET dataform_columns_added = (
      WITH new_fp AS (
        SELECT column_name, ARRAY_AGG(STRUCT(field_path, data_type, collation_name)) AS entries
        FROM `project-id.dataset-id.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS`
        WHERE table_name = 'incremental_on_schema_change_df_temp_test_uuid_empty'
        GROUP BY column_name
      )
      SELECT IFNULL(
        ARRAY_AGG(
          STRUCT(
            col.column_name,
            IF(
              STRPOS(col.data_type, 'STRUCT<') > 0 OR STRPOS(col.data_type, 'STRING') > 0,
              dataform_format_data_type(col.column_name, col.data_type, new_fp.entries, new_fp.entries),
              col.data_type
            ) AS data_type
          )
        ),
        []
      )
      FROM UNNEST(dataform_columns_added) AS col
      LEFT JOIN new_fp
        ON new_fp.column_name = col.column_name
    );
  END IF;
  IF EXISTS (SELECT 1 FROM UNNEST(dataform_columns_type_candidates) WHERE STRPOS(old_data_type, 'STRUCT<') > 0 OR STRPOS(old_data_type, 'STRING') > 0 OR STRPOS(new_data_type, 'STRUCT<') > 0 OR STRPOS(new_data_type, 'STRING') > 0) THEN
    SET dataform_columns_type_candidates = (
      WITH old_fp AS (
        SELECT column_name, ARRAY_AGG(STRUCT(field_path, data_type, collation_name)) AS entries
        FROM `project-id.dataset-id.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS`
        WHERE table_name = 'incremental_on_schema_change'
        GROUP BY column_name
      ),
      new_fp AS (
        SELECT column_name, ARRAY_AGG(STRUCT(field_path, data_type, collation_name)) AS entries
        FROM `project-id.dataset-id.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS`
        WHERE table_name = 'incremental_on_schema_change_df_temp_test_uuid_empty'
        GROUP BY column_name
      )
      SELECT IFNULL(
        ARRAY_AGG(
          STRUCT(
            col.column_name,
            IF(
              STRPOS(col.old_data_type, 'STRUCT<') > 0 OR STRPOS(col.old_data_type, 'STRING') > 0,
              dataform_format_data_type(col.column_name, col.old_data_type, old_fp.entries, old_fp.entries),
              col.old_data_type
            ) AS old_data_type,
            IF(
              STRPOS(col.new_data_type, 'STRUCT<') > 0 OR STRPOS(col.new_data_type, 'STRING') > 0,
              dataform_format_data_type(col.column_name, col.new_data_type, new_fp.entries, old_fp.entries),
              col.new_data_type
            ) AS new_data_type,
            IF(
              STRPOS(col.old_data_type, 'STRUCT<') > 0 OR STRPOS(col.old_data_type, 'STRING') > 0,
              dataform_format_data_type(col.column_name, col.old_data_type, old_fp.entries, new_fp.entries),
              col.old_data_type
            ) AS reverse_old_data_type
          )
        ),
        []
      )
      FROM UNNEST(dataform_columns_type_candidates) AS col
      LEFT JOIN old_fp
        ON old_fp.column_name = col.column_name
      LEFT JOIN new_fp
        ON new_fp.column_name = col.column_name
    );
  END IF;
  DROP FUNCTION IF EXISTS dataform_format_data_type;
END IF;

IF ARRAY_LENGTH(dataform_columns_type_candidates) > 0 THEN
  FOR dataform_col IN (
    SELECT column_name, old_data_type, new_data_type, reverse_old_data_type
    FROM UNNEST(dataform_columns_type_candidates)
  ) DO
    BEGIN
      EXECUTE IMMEDIATE (
        "ALTER TABLE `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty` " ||
        FORMAT("ALTER COLUMN `%s` SET DATA TYPE %s", dataform_col.column_name, dataform_col.reverse_old_data_type)
      );
    EXCEPTION WHEN ERROR THEN
      SET dataform_columns_type_changed = ARRAY_CONCAT(
        dataform_columns_type_changed,
        [STRUCT(dataform_col.column_name, dataform_col.old_data_type, dataform_col.new_data_type)]
      );
    END;
  END FOR;
END IF;

IF ARRAY_LENGTH(dataform_columns_type_changed) > 0 THEN
  IF EXISTS (
    SELECT 1
    FROM UNNEST(dataform_columns_type_changed) AS changed
    INNER JOIN UNNEST(dataform_columns) AS orig
      ON orig.column_name = changed.column_name
    WHERE orig.is_partitioning_column = 'YES'
  ) THEN
    RAISE USING MESSAGE = FORMAT(
      "Cannot change data type of partitioning columns %T for table `project-id.dataset-id.incremental_on_schema_change`",
      (
        SELECT ARRAY_AGG(changed.column_name)
        FROM UNNEST(dataform_columns_type_changed) AS changed
        INNER JOIN UNNEST(dataform_columns) AS orig
          ON orig.column_name = changed.column_name
        WHERE orig.is_partitioning_column = 'YES'
      )
    );
  END IF;
  DROP TABLE IF EXISTS `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty`;
  EXECUTE IMMEDIATE (
    "CREATE OR REPLACE TABLE `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty` (" ||
    (
      SELECT STRING_AGG(FORMAT("`%s` %s", col.column_name, col.old_data_type), ", ")
      FROM UNNEST(dataform_columns_type_changed) AS col
    ) ||
    IFNULL(
      (
        SELECT ", PRIMARY KEY (" || STRING_AGG(FORMAT("`%s`", column_name), ", ") || ") NOT ENFORCED"
        FROM (
          SELECT DISTINCT changed.column_name
          FROM `project-id.dataset-id.INFORMATION_SCHEMA.KEY_COLUMN_USAGE` AS kcu
          INNER JOIN UNNEST(dataform_columns_type_changed) AS changed
            ON LOWER(kcu.column_name) = LOWER(changed.column_name)
          WHERE kcu.table_name = 'incremental_on_schema_change'
          LIMIT 16
        )
      ),
      ""
    ) ||
    ")" ||
    IFNULL(
      (
        SELECT " CLUSTER BY " || STRING_AGG(FORMAT("`%s`", changed.column_name), ", " ORDER BY orig.clustering_ordinal_position)
        FROM UNNEST(dataform_columns_type_changed) AS changed
        INNER JOIN UNNEST(dataform_columns) AS orig
          ON orig.column_name = changed.column_name
        WHERE orig.clustering_ordinal_position IS NOT NULL
      ),
      ""
    )
  );
  FOR dataform_col IN (
    SELECT column_name, new_data_type
    FROM UNNEST(dataform_columns_type_changed)
  ) DO
    EXECUTE IMMEDIATE (
      "ALTER TABLE `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty` " ||
      FORMAT("ALTER COLUMN `%s` SET DATA TYPE %s", dataform_col.column_name, dataform_col.new_data_type)
    );
  END FOR;
END IF;


-- Cleanup empty temp table
DROP TABLE IF EXISTS `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty`;
    

CREATE OR REPLACE TEMP TABLE `staging_table_temp_test_uuid` AS (
  select 1 as id, 'a' as field1, 'new' as field2
);

-- Apply schema changes (SYNCHRONIZE).
IF ARRAY_LENGTH(dataform_columns_type_changed) > 0 THEN
  FOR dataform_col IN (
    SELECT column_name, new_data_type
    FROM UNNEST(dataform_columns_type_changed)
  ) DO
    EXECUTE IMMEDIATE (
      "ALTER TABLE `project-id.dataset-id.incremental_on_schema_change` " ||
      FORMAT("ALTER COLUMN `%s` SET DATA TYPE %s", dataform_col.column_name, dataform_col.new_data_type)
    );
  END FOR;
END IF;

IF ARRAY_LENGTH(dataform_columns_removed) > 0 THEN
  EXECUTE IMMEDIATE (
    "ALTER TABLE `project-id.dataset-id.incremental_on_schema_change` " ||
    (
      SELECT STRING_AGG(FORMAT("DROP COLUMN IF EXISTS `%s`", col), ", ")
      FROM UNNEST(dataform_columns_removed) AS col
    )
  );
END IF;

IF ARRAY_LENGTH(dataform_columns_added) > 0 THEN
  EXECUTE IMMEDIATE (
    "ALTER TABLE `project-id.dataset-id.incremental_on_schema_change` " ||
    (
      SELECT STRING_AGG(FORMAT("ADD COLUMN IF NOT EXISTS `%s` %s", column_info.column_name, column_info.data_type), ", ")
      FROM UNNEST(dataform_columns_added) AS column_info
    )
  );
END IF;

-- Prepare dynamic column lists for DML.
SET dataform_columns_list = (
  SELECT STRING_AGG(FORMAT("`%s`", column_info.column_name), ", ")
  FROM UNNEST(dataform_temp_table_columns) AS column_info
);
SET dataform_columns_merge = (
  SELECT STRING_AGG(FORMAT("`%s` = DATAFORM_SOURCE.`%s`", column_info.column_name, column_info.column_name), ", ")
  FROM UNNEST(dataform_temp_table_columns) AS column_info
);

EXECUTE IMMEDIATE ("""
merge `project-id.dataset-id.incremental_on_schema_change` DATAFORM_DEST
using `staging_table_temp_test_uuid` DATAFORM_SOURCE
on DATAFORM_DEST.id = DATAFORM_SOURCE.id 

when matched then
  update set """ || dataform_columns_merge || """
when not matched then
  insert (""" || dataform_columns_list || """) values (""" || dataform_columns_list || """)""");

-- Cleanup staging table
DROP TABLE IF EXISTS `staging_table_temp_test_uuid`;
EXCEPTION WHEN ERROR THEN
  DROP TABLE IF EXISTS `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty`;
  RAISE;
END;
