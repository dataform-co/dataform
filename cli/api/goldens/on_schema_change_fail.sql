BEGIN

-- Declare variables for schema comparison and strategy execution.
DECLARE dataform_columns ARRAY<STRUCT<column_name STRING, data_type STRING>>;
DECLARE dataform_columns_list STRING;
DECLARE dataform_temp_table_columns ARRAY<STRUCT<column_name STRING, data_type STRING>>;
DECLARE dataform_columns_added ARRAY<STRUCT<column_name STRING, data_type STRING>>;
DECLARE dataform_columns_removed ARRAY<STRING>;
DECLARE dataform_columns_type_candidates ARRAY<STRUCT<column_name STRING, old_data_type STRING, new_data_type STRING>>;
DECLARE dataform_columns_type_changed ARRAY<STRUCT<column_name STRING, old_data_type STRING, new_data_type STRING>> DEFAULT [];


-- Create empty table to extract schema of new query.
CREATE OR REPLACE TABLE `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty` AS (
  SELECT * FROM (select 1 as id, 'a' as field1, 'new' as field2
) AS insertions LIMIT 0
);


-- Compare schemas
SET dataform_columns = (
  SELECT IFNULL(ARRAY_AGG(STRUCT(column_name, data_type)), [])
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
    ARRAY_AGG(STRUCT(old_col.column_name, old_col.data_type AS old_data_type, new_col.data_type AS new_data_type)),
    []
  )
  FROM UNNEST(dataform_columns) AS old_col
  INNER JOIN UNNEST(dataform_temp_table_columns) AS new_col
    ON old_col.column_name = new_col.column_name
  WHERE old_col.data_type != new_col.data_type
);


-- Validate schema change strategy (FAIL).
IF ARRAY_LENGTH(dataform_columns_type_candidates) > 0 THEN
  FOR dataform_col IN (
    SELECT column_name, old_data_type, new_data_type
    FROM UNNEST(dataform_columns_type_candidates)
  ) DO
    BEGIN
      EXECUTE IMMEDIATE (
        "ALTER TABLE `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty` " ||
        FORMAT("ALTER COLUMN `%s` SET DATA TYPE %s", dataform_col.column_name, dataform_col.old_data_type)
      );
    EXCEPTION WHEN ERROR THEN
      SET dataform_columns_type_changed = ARRAY_CONCAT(dataform_columns_type_changed, [dataform_col]);
    END;
  END FOR;
END IF;

IF ARRAY_LENGTH(dataform_columns_added) > 0 OR ARRAY_LENGTH(dataform_columns_removed) > 0 OR ARRAY_LENGTH(dataform_columns_type_changed) > 0 THEN
  RAISE USING MESSAGE = FORMAT(
    "Schema mismatch defined by on_schema_change = 'FAIL'. Added columns: %T, removed columns: %T, changed column types: %T",
    dataform_columns_added,
    dataform_columns_removed,
    dataform_columns_type_changed
  );
END IF;


-- Cleanup empty temp table
DROP TABLE IF EXISTS `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty`;
    

CREATE OR REPLACE TEMP TABLE `staging_table_temp_test_uuid` AS (
  select 1 as id, 'a' as field1, 'new' as field2
);

-- Prepare dynamic column lists for DML.
SET dataform_columns_list = (
  SELECT STRING_AGG(FORMAT("`%s`", column_info.column_name), ", ")
  FROM UNNEST(dataform_temp_table_columns) AS column_info
);

EXECUTE IMMEDIATE ("""	
insert into `project-id.dataset-id.incremental_on_schema_change`
(""" || dataform_columns_list || """)
select """ || dataform_columns_list || """
from `staging_table_temp_test_uuid`""");

-- Cleanup staging table
DROP TABLE IF EXISTS `staging_table_temp_test_uuid`;
EXCEPTION WHEN ERROR THEN
  DROP TABLE IF EXISTS `project-id.dataset-id.incremental_on_schema_change_df_temp_test_uuid_empty`;
  RAISE;
END;
