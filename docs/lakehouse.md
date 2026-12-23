# BigQuery Lakehouse (4-Part) Targets in Dataform

[<- Back to Home](https://dataform-co.github.io/dataform) · [CLI Reference](../cli/README.md) · [Configs Reference](reference/configs.md#dataform-ActionConfig-LakehouseConfig)

Dataform supports defining and running actions targeting **4-part BigQuery Lakehouse tables** (`project.catalog.namespace.table`) registered in a [Lakehouse runtime catalog](https://docs.cloud.google.com/lakehouse/docs/about-lakehouse-runtime-catalog) ([Apache Iceberg REST catalog](https://docs.cloud.google.com/lakehouse/docs/set-up-lakehouse-iceberg-rest-catalog)). Configure a `lakehouse` block on supported actions (optionally inheriting defaults from `defaultLakehouseConfig` in `workflow_settings.yaml`) to compile and execute 4-part SQL identifiers such as `` `my-gcp-project.my_catalog.my_namespace.my_table` ``.

> **Note:** Creating and modifying tables in the Apache Iceberg REST catalog using BigQuery DDL/DML is in Preview. Tables created from BigQuery enable BigQuery DML by default; to write from BigQuery to an existing table created by an open-source engine (such as Spark), enable the `gcp.biglake.bigquery-dml.enabled` table property ([table options](https://docs.cloud.google.com/lakehouse/docs/table-options)).

---

## How 4-Part Lakehouse Targets Differ from Other BigQuery Tables

Dataform supports three ways to organize BigQuery tables:

| Aspect | Regular BigQuery Table (3-part) | Apache Iceberg Managed Table (`iceberg`, 3-part) | Lakehouse Catalog Table (`lakehouse`, 4-part) |
| :--- | :--- | :--- | :--- |
| **SQL identifier** | `` `project.dataset.table` `` | `` `project.dataset.table` `` | `` `project.catalog.namespace.table` `` |
| **Metadata catalog** | BigQuery dataset | BigQuery dataset | [Lakehouse runtime catalog](https://docs.cloud.google.com/lakehouse/docs/about-lakehouse-runtime-catalog) ([Iceberg REST catalog](https://docs.cloud.google.com/lakehouse/docs/set-up-lakehouse-iceberg-rest-catalog)) |
| **Dataform config** | `dataset` / `schema` (or `defaultDataset`) | `dataset` / `defaultDataset` + `iceberg: { ... }` (defaults via `defaultIcebergConfig`) | `lakehouse: { catalog, namespace }` (defaults via `defaultLakehouseConfig`) |
| **Storage location** | Managed BigQuery storage | Customer-owned Cloud Storage bucket (`gs://...`) configured per table/project ([Dataform docs](https://docs.cloud.google.com/dataform/docs/create-tables#create-iceberg-table)) | Managed by the Lakehouse catalog's Cloud Storage configuration |
| **Supported action types** | `table`, `incremental`, `view`, `operations`, `assertion`, `declaration` | `table`, `incremental` | `table`, `incremental`, `operations` (`hasOutput: true`), `declaration` |
| **Container creation in `dataform run`** | Auto-creates missing dataset via `CREATE SCHEMA` | Auto-creates missing dataset via `CREATE SCHEMA` | Catalog and namespace must already exist (never uses `CREATE SCHEMA`) |

Use `iceberg` for 3-part [Apache Iceberg managed tables](https://docs.cloud.google.com/bigquery/docs/biglake-iceberg-tables-in-bigquery) inside a standard BigQuery dataset. Use `lakehouse` for 4-part tables in a Lakehouse Apache Iceberg REST catalog (`project.catalog.namespace.table`). The two blocks cannot be combined on the same action.

---

## Defining Lakehouse Actions

Each supported action type accepts the [`lakehouse`](reference/configs.md#dataform-ActionConfig-LakehouseConfig) block in SQLX (`config { ... }`), JavaScript (`publish(...)`, `operate(...)`, `declare(...)`), and `actions.yaml`. The examples below assume `defaultProject: my-gcp-project`, `defaultDataset: dataform`, and `defaultLocation: US` in `workflow_settings.yaml`.

### 1. `declaration` ([`DeclarationConfig`](reference/configs.md#dataform-ActionConfig-DeclarationConfig))

Declare an externally managed Lakehouse table so downstream actions can reference it via `ref()`:

```sql
-- definitions/sources/raw_orders.sqlx
config {
  type: "declaration",
  project: "my-raw-project",
  lakehouse: {
    catalog: "raw_catalog",
    namespace: "landing"
  },
  name: "raw_orders",
  description: "Raw orders stored in an Apache Iceberg Lakehouse table"
}
```

### 2. `table` ([`TableConfig`](reference/configs.md#dataform-ActionConfig-TableConfig))

Create or replace a 4-part Lakehouse table (`CREATE OR REPLACE TABLE`). `partitionBy`, `additionalOptions` (except `require_partition_filter` and `partition_expiration_days`), `description`, top-level `columns` descriptions, `jobLabels`, `pre_operations`, and `post_operations` are supported:

```sql
-- definitions/orders_summary.sqlx
config {
  type: "table",
  lakehouse: {
    catalog: "analytics_catalog",
    namespace: "commerce"
  },
  description: "Daily order totals",
  columns: {
    order_date: "Order date (UTC)",
    total_orders: "Number of orders"
  },
  bigquery: {
    partitionBy: "order_date"
  }
}

SELECT
  DATE(order_timestamp) AS order_date,
  COUNT(*) AS total_orders
FROM ${ref("raw_orders")}
GROUP BY order_date
```

### 3. `incremental` ([`IncrementalTableConfig`](reference/configs.md#dataform-ActionConfig-IncrementalTableConfig))

Incrementally append, merge (`uniqueKey`), or overwrite partitions (`incrementalStrategy: "insert_overwrite"`) in a 4-part Lakehouse table. Incremental Lakehouse tables require `defaultDataset` in `workflow_settings.yaml` (see [Requirements](#requirements)); inside the query, `${self()}` resolves to `` `my-gcp-project.analytics_catalog.commerce.orders_incremental` ``:

```sql
-- definitions/orders_incremental.sqlx
config {
  type: "incremental",
  lakehouse: {
    catalog: "analytics_catalog",
    namespace: "commerce"
  },
  uniqueKey: ["order_id"],
  onSchemaChange: "EXTEND"
}

SELECT
  order_id,
  order_timestamp,
  amount
FROM ${ref("raw_orders")}
${when(incremental(), `WHERE order_timestamp > (SELECT MAX(order_timestamp) FROM ${self()})`)}
```

### 4. `operations` ([`OperationConfig`](reference/configs.md#dataform-ActionConfig-OperationConfig))

Operations with a `lakehouse` block **must** set `hasOutput: true` so the operation declares a referenceable 4-part target:

```sql
-- definitions/orders_snapshot.sqlx
config {
  type: "operations",
  hasOutput: true,
  lakehouse: {
    catalog: "analytics_catalog",
    namespace: "commerce"
  }
}

CREATE OR REPLACE TABLE ${self()} AS
SELECT
  order_date,
  total_orders,
  CURRENT_TIMESTAMP() AS snapshot_at
FROM ${ref("orders_summary")}
```

### Defining and Referencing in `actions.yaml`

In `definitions/**/actions.yaml`, specify `lakehouse` on the action and on entries in `dependencyTargets` ([`ActionConfig.Target`](reference/configs.md#dataform-ActionConfig-Target)):

```yaml
# definitions/actions.yaml
actions:
  - table:
      name: orders_from_yaml
      filename: sql/orders_yaml.sql
      lakehouse:
        catalog: analytics_catalog
        namespace: commerce
      dependencyTargets:
        - project: my-gcp-project
          lakehouse:
            catalog: analytics_catalog
            namespace: commerce
          name: orders_summary
```

```sql
-- definitions/sql/orders_yaml.sql
SELECT order_date, total_orders
FROM `my-gcp-project.analytics_catalog.commerce.orders_summary`
```

---

## Project Defaults (`defaultLakehouseConfig`)

Configure project-level Lakehouse defaults in `workflow_settings.yaml` using [`defaultLakehouseConfig`](reference/configs.md#dataform-WorkflowSettings-DefaultLakehouseConfig) (or configure them interactively with `dataform init my_project my-gcp-project US --lakehouse`):

```yaml
# workflow_settings.yaml
defaultProject: my-gcp-project
defaultDataset: dataform
defaultLocation: US
defaultLakehouseConfig:
  catalog: analytics_catalog
  namespace: commerce
```

### Field-by-Field Override Behavior

Setting `defaultLakehouseConfig` does **not** turn every action in the project into a Lakehouse target. An action targets Lakehouse **only** when it declares a `lakehouse` block; any action without one continues to compile as a standard 3-part target in its configured `dataset` (or `defaultDataset` / `defaultAssertionDataset`).

When `lakehouse` is declared, `catalog` and `namespace` override `defaultLakehouseConfig` independently:

| Action `lakehouse` block | Resolved `catalog` | Resolved `namespace` | Final target (`defaultProject: my-gcp-project`) |
| :--- | :--- | :--- | :--- |
| *(omitted)* | — | — | `` `my-gcp-project.dataform.<name>` `` *(standard 3-part target)* |
| `lakehouse: {}` | `analytics_catalog` | `commerce` | `` `my-gcp-project.analytics_catalog.commerce.<name>` `` |
| `lakehouse: { namespace: "finance" }` | `analytics_catalog` | `finance` | `` `my-gcp-project.analytics_catalog.finance.<name>` `` |
| `lakehouse: { catalog: "sandbox_catalog" }` | `sandbox_catalog` | `commerce` | `` `my-gcp-project.sandbox_catalog.commerce.<name>` `` |
| `lakehouse: { catalog: "sandbox_catalog", namespace: "staging" }` | `sandbox_catalog` | `staging` | `` `my-gcp-project.sandbox_catalog.staging.<name>` `` |

### Suffixes, Prefixes, and Context Helpers

- **`projectSuffix`** (`--database-suffix`) and **`namePrefix`** (`--table-prefix`): Applied to non-declaration Lakehouse targets (`<project>_<projectSuffix>.<catalog>.<namespace>.<namePrefix>_<table>`).
- **`datasetSuffix`** (`--schema-suffix`): **Not** applied to Lakehouse targets (`<catalog>.<namespace>` stays unchanged), while still applying to regular BigQuery datasets (including the `defaultDataset` scratch dataset used by `onSchemaChange`).
- **Context helpers:** Inside a Lakehouse action, `${self()}` returns `` `<project>.<catalog>.<namespace>.<name>` ``, `${database()}` returns `<project>`, `${schema()}` returns `<catalog>.<namespace>`, and `${name()}` returns `<name>` (with any `projectSuffix` and `namePrefix` applied).

---

## Referencing Lakehouse Tables with `ref()`

Any action — including standard 3-part views and standalone assertions — can reference a 4-part Lakehouse action or declaration with `ref()` (or `resolve()` without adding a dependency). All of the following forms (using `defaultLakehouseConfig` above for the partial examples) resolve to `` `my-gcp-project.analytics_catalog.commerce.orders_summary` ``:

| Form | Example | Notes |
| :--- | :--- | :--- |
| Bare action name | `${ref("orders_summary")}` | Matches any unique action name in the repository. |
| 4 positional arguments | `${ref("my-gcp-project", "analytics_catalog", "commerce", "orders_summary")}` | `(project, catalog, namespace, name)`. Also accepts a 4-element array `ref(["p", "c", "n", "t"])`. |
| 2 positional arguments (`"catalog.namespace"`, `name`) | `${ref("analytics_catalog.commerce", "orders_summary")}` | Matches across projects using the combined `"catalog.namespace"` schema string. |
| 3 positional arguments (`project`, `"catalog.namespace"`, `name`) | `${ref("my-gcp-project", "analytics_catalog.commerce", "orders_summary")}` | Matches exact project, `"catalog.namespace"`, and name. |
| Object with flat `catalog` / `namespace` | `${ref({ project: "my-gcp-project", catalog: "analytics_catalog", namespace: "commerce", name: "orders_summary" })}` | `project` (or `database`) is optional. |
| Object with nested `lakehouse` block | `${ref({ lakehouse: { catalog: "analytics_catalog", namespace: "commerce" }, name: "orders_summary" })}` | Matches the `ActionConfig.Target` shape. |
| Partial Lakehouse object using defaults | `${ref({ catalog: "analytics_catalog", name: "orders_summary" })}` or `${ref({ lakehouse: {}, name: "orders_summary" })}` | Missing fields fall back to `defaultLakehouseConfig`. |

Because views and assertions cannot have a `lakehouse` block themselves, define them as standard 3-part actions and query the Lakehouse table via `ref()`:

```sql
-- definitions/check_orders_summary.sqlx
config { type: "assertion" }
SELECT * FROM ${ref("my-gcp-project", "analytics_catalog", "commerce", "orders_summary")} WHERE total_orders < 0
```

### Caveats

- **3 positional arguments are always `(project, dataset, name)`:** Do not write `ref("analytics_catalog", "commerce", "orders_summary")`. Without a project, use an object reference or `ref("analytics_catalog.commerce", "orders_summary")`.
- **Single dotted strings are not split in `ref()`:** `ref("project.catalog.namespace.table")` treats the entire string as an action `name` and fails with `Could not resolve`.
- **Lakehouse entries in `dependencies`:** Pass a bare name or a target object (`{ catalog, namespace, name }` or `{ lakehouse: { ... }, name }`). A 4-part string fails with `Invalid dependency. Accepted inputs include: a string of the form 'name', 'dataset.name' or 'project.dataset.name', or a target object.`, and a 3-part string is parsed as `project.dataset.name`.
- **Partial Lakehouse references require `defaultLakehouseConfig`:** Both `catalog` and `namespace` must resolve after applying `defaultLakehouseConfig`; Dataform does not fall back to matching a 3-part table by `name`.
- **Unit tests (`type: "test"`):** Target a Lakehouse table with an object `dataset` (such as `{ catalog, namespace, name }` or `{ lakehouse: {}, name }` — bare strings fail when `defaultDataset` is set) and match each mocked `ref()` form in `input` (for example, `input "raw_orders"` for `ref("raw_orders")`, or 4-part `input` for 4-part `ref()`).

---

## Requirements

- **Project (`defaultProject` or action `project`):** Every Lakehouse target requires a project ID (`defaultProject`, `--default-database`, or `project` / `database` / `.database(...)` in JS on tables and operations). Incremental tables using `onSchemaChange` also require `defaultProject` (or `--default-database`) at runtime.
- **`defaultDataset` for incremental tables:** Required at compile time for every incremental Lakehouse table (`defaultDataset` in `workflow_settings.yaml` or `--default-schema`; see [`onSchemaChange`](#onschemachange-scratch-table-in-defaultdataset) for runtime use).
- **Valid dataset names in Lakehouse projects:** When a project configures a non-empty `defaultLakehouseConfig` or any Lakehouse action, `defaultDataset`, `defaultAssertionDataset`, and `datasetSuffix` may only contain letters, digits, and underscores (up to 1,024 characters including any `datasetSuffix`), and non-Lakehouse `declaration` actions cannot include `.` in `dataset` (except `<prefix>.INFORMATION_SCHEMA`).
- **Catalog, namespace, location, and IAM (for `dataform run`):** The target catalog and namespace must already exist, `defaultLocation` (when set; overrides `location` in `.df-credentials.json`) and any pre-existing `defaultDataset` must match the catalog location, and the execution identity needs BigLake/Cloud Storage permissions (such as `roles/biglake.admin` or `roles/biglake.editor`; see [Required roles](https://docs.cloud.google.com/lakehouse/docs/set-up-lakehouse-iceberg-rest-catalog#required_roles)) plus BigQuery job and `defaultDataset` permissions. When creating or writing tables from BigQuery, the catalog must also use [credential vending mode](https://docs.cloud.google.com/lakehouse/docs/table-options#credential_vending_requirement) (tables created from BigQuery enable table management by default, which requires credential vending).

---

## Unsupported Features and Compile Errors

Only `table`, `incremental`, `operations` (`hasOutput: true`), and `declaration` actions support a `lakehouse` block. Unsupported features and invalid Lakehouse configurations fail compilation with the exact messages below:

| Unsupported Feature / Invalid Config | Exact Compile Error |
| :--- | :--- |
| Views (`type: "view"`), materialized views (`materialized: true`), and standalone assertions (`type: "assertion"`) | `Lakehouse (4-part) targets are not supported for views and assertions` |
| Inline assertions (`assertions: { ... }`) on a Lakehouse table | `Inline assertions are not supported for Lakehouse (4-part) targets` |
| `operations` with `lakehouse` and without `hasOutput: true` | `Actions of type 'operations' may only specify 'lakehouse' if they specify 'hasOutput: true'.` |
| Combining `dataset` / `schema` (or `.schema()`) with `lakehouse` | `Cannot specify both 'lakehouse' and 'dataset'/'schema' on the same action.` |
| Combining `iceberg` with `lakehouse` | `Cannot specify both 'lakehouse' and 'iceberg' on the same action.` |
| Table `labels` (`bigquery.labels` or top-level `labels`) | `BigQuery labels are not supported for Lakehouse (4-part) targets` |
| `clusterBy` (`bigquery.clusterBy` or top-level `clusterBy`) | `clusterBy is not supported for Lakehouse (4-part) targets` |
| `requirePartitionFilter` (or `additionalOptions.require_partition_filter`) | `requirePartitionFilter is not supported for Lakehouse (4-part) targets` |
| `partitionExpirationDays` (or `additionalOptions.partition_expiration_days`) | `partitionExpirationDays is not supported for Lakehouse (4-part) targets` |
| Column policy tags (`bigqueryPolicyTags`) | `Column policy tags (bigqueryPolicyTags) are not supported for Lakehouse (4-part) targets` |
| Dot (`.`) in `catalog` | `Action target catalog cannot include '.'` |
| Dot (`.`) in `namespace` | `Action target namespace cannot include '.'` |
| Missing `catalog` (not in `lakehouse` or `defaultLakehouseConfig`) | `When defining a Lakehouse target, 'catalog' must be defined in workflow_settings.yaml or the lakehouse config block.` |
| Missing `namespace` (not in `lakehouse` or `defaultLakehouseConfig`) | `When defining a Lakehouse target, 'namespace' must be defined in workflow_settings.yaml or the lakehouse config block.` |
| Incremental Lakehouse table without `defaultDataset` | `When defining an incremental Lakehouse table, 'defaultDataset' must be defined in workflow_settings.yaml.` |
| Lakehouse target without `defaultProject` or action `project` | `When defining a Lakehouse target, 'defaultProject' must be defined in workflow_settings.yaml or 'project' in the action config.` |
| Incomplete Lakehouse reference in `ref()` / `resolve()` / `dependencyTargets` | `Lakehouse target reference must specify both 'catalog' and 'namespace' (or set defaultLakehouseConfig in workflow_settings.yaml).` |
| Combining `lakehouse` / `catalog` / `namespace` with `dataset` / `schema` in `ref()` / `resolve()` / `dependencies` / `dependencyTargets` | `Cannot specify both 'lakehouse'/'catalog'/'namespace' and 'dataset'/'schema' on the same target reference.` |
| Combining `lakehouse` with top-level `catalog` / `namespace` in `ref()` / `resolve()` / `dependencies` | `Cannot specify both 'lakehouse' and 'catalog'/'namespace' on the same target reference.` |
| Invalid `defaultDataset` or `defaultAssertionDataset` in a Lakehouse project | `defaultDataset ("<value>") is not a valid BigQuery dataset name in a project that uses Lakehouse. BigQuery dataset names may only contain letters, digits, and underscores, and must be 1 to 1,024 characters.` |
| Invalid `datasetSuffix` in a Lakehouse project | `datasetSuffix ("<value>") is not valid in a project that uses Lakehouse. BigQuery dataset suffixes may only contain letters, digits, and underscores, and must be at most 1,022 characters.` |
| Suffixed `defaultDataset` or `defaultAssertionDataset` exceeding 1,024 characters | `defaultDataset with datasetSuffix ("<dataset>_<suffix>") is not a valid BigQuery dataset name in a project that uses Lakehouse. BigQuery dataset names must be 1 to 1,024 characters.` |
| Non-Lakehouse `declaration` with `.` in `dataset` (other than `INFORMATION_SCHEMA`) | `Declaration dataset ("<dataset>") cannot include '.' in a project that uses Lakehouse. Use a 'lakehouse' block to declare a Lakehouse table, or set 'project' and 'dataset' separately to reference another project.` |

For `defaultAssertionDataset`, the invalid-dataset and suffixed-length messages above start with `defaultAssertionDataset` instead of `defaultDataset`.

> **Note:** BigQuery **job** labels (`jobLabels` / `defaultJobLabels`) are still supported on Lakehouse actions because they apply to the BigQuery query job rather than the table resource.

---

## `dataform run` Behavior

### Pre-Existing Catalog and Namespace

Manage the Lakehouse catalog and namespace beforehand via the [Apache Iceberg REST catalog](https://docs.cloud.google.com/lakehouse/docs/set-up-lakehouse-iceberg-rest-catalog) APIs or `gcloud biglake iceberg`. Unlike regular datasets, `dataform run` **never** emits `CREATE SCHEMA` for Lakehouse `catalog.namespace` targets; missing catalogs or namespaces fail with a BigQuery not-found error.

### Table Creation and Incremental Writes

- `table` actions execute ``CREATE OR REPLACE TABLE `project.catalog.namespace.table` ... AS ...``.
- `incremental` actions emit plain `CREATE TABLE` on initial creation and update existing tables via `INSERT INTO`, `MERGE` (`uniqueKey`), or `insert_overwrite`; running with `--full-refresh` on an unprotected table (or with `--override-protected`) runs `CREATE OR REPLACE TABLE`.

### `onSchemaChange` Scratch Table in `defaultDataset`

When an incremental Lakehouse table runs with `onSchemaChange` set to `FAIL`, `EXTEND`, or `SYNCHRONIZE`:

1. **Existing columns** come from BigQuery table metadata snapshotted before the run starts, so schema changes made by `pre_operations` or earlier actions in the same run are not visible to `onSchemaChange`.
2. **Incoming query columns** are inspected via a short-lived empty scratch table (1-day expiration) created in `defaultProject.defaultDataset` (with `projectSuffix`/`datasetSuffix` applied) and dropped immediately afterward, including on failure.
3. **Lazy creation of `defaultDataset`:** `dataform run` checks for `defaultDataset` — creating it with `CREATE SCHEMA IF NOT EXISTS` if missing — only when the run includes an incremental Lakehouse table with `onSchemaChange` set to `FAIL`, `EXTEND`, or `SYNCHRONIZE` (not when `onSchemaChange` is `IGNORE`).

### Descriptions and Metadata Limitations

Because BigQuery's REST `tables.patch` endpoint rejects 4-part Lakehouse tables, `dataform run` applies `description` and top-level `columns` descriptions via SQL DDL after the action succeeds:

- ``ALTER TABLE `project.catalog.namespace.table` SET OPTIONS(description = '...')``
- ``ALTER TABLE `project.catalog.namespace.table` ALTER COLUMN IF EXISTS `col` SET OPTIONS(description = '...')`` (setting `""` clears a column description with `NULL`).

Nested `STRUCT` field descriptions (BigQuery `ALTER COLUMN` only supports top-level columns) and Knowledge Catalog `metadata` aspects (`overview`, `extraProperties`) are skipped on Lakehouse tables.

### CLI Selection and Compiled Output

`dataform compile --output-actions` and `dataform run --actions` accept unambiguous bare names or full 4-part `project.catalog.namespace.table` patterns (including `*` wildcards):

```bash
dataform compile --output-actions=my-gcp-project.analytics_catalog.commerce.orders_snapshot --output-include-deps
dataform run --actions="my-gcp-project.analytics_catalog.commerce.*"
```

In `dataform compile --json`, Lakehouse targets appear with `"schema": "<catalog>.<namespace>"` and `"targetType": "TARGET_TYPE_LAKEHOUSE"`.

### Data Lineage (`--emit-lineage`)

When [Data Lineage emission](lineage.md) is enabled, `Process` and `Run` events are still emitted, but **Lakehouse targets are omitted from `inputs`, and both `inputs` and `outputs` are empty (`[]`) when the action's own target is a Lakehouse target** (because the Data Lineage `bigquery` namespace expects 3-part `<project>.<dataset>.<table>` identifiers; see [Data Lineage guide](lineage.md#supported-action-types-and-payload-semantics)).
