# Class: View

<!-- Generated from core/actions/view.ts by `bazel run //docs:update_reference`. Do not edit. -->

Views are virtualised tables. They are useful for creating a new structured table without having
to copy the original data to it, which can result in significant cost savings for avoiding data
processing and storage. When [lineage emission](../lineage.md) is enabled, executing a view action
emits OpenLineage `RunEvent`s (`actionType: "TABLE"`) to Knowledge Catalog Lineage with the view's
`dependencyTargets` as `inputs` and the view target as `outputs` on `COMPLETE`.

You can create views in the following ways. Available config options are defined in
[ViewConfig](configs.md#dataform-ActionConfig-ViewConfig), and are shared across all the
following ways of creating tables.

**Using a SQLX file:**

```sql
-- definitions/name.sqlx
config {
  type: "view"
}
SELECT column FROM someTable
```

**Using action configs files:**

```yaml
# definitions/actions.yaml
actions:
- view:
  filename: name.sql
```

```sql
-- definitions/name.sql
SELECT column FROM someTable
```

**Using the Javascript API:**

```js
// definitions/file.js
table("name", { type: "view" }).query("SELECT column FROM someTable")
```

Note: When using the Javascript API, methods in this class can be accessed by the returned value.
This is where `query` comes from.

## Index

### Methods

* [assertions](#assertions)
* [bigquery](#bigquery)
* [columns](#columns)
* [database](#database)
* [dependencies](#dependencies)
* [description](#description)
* [disabled](#disabled)
* [hermetic](#hermetic)
* [materialized](#materialized)
* [postOps](#postops)
* [preOps](#preops)
* [query](#query)
* [schema](#schema)
* [setDependOnDependencyAssertions](#setdependondependencyassertions)
* [tags](#tags)
* [type](#type)

## Methods

### assertions

▸ **assertions**(`tableAssertionsConfig`: `dataform.ActionConfig.TableAssertionsConfig`): [View](view.md)

**`deprecated`** Deprecated in favor of
[ViewConfig.assertions](configs.md#dataform-ActionConfig-ViewConfig).

Sets in-line assertions for this view.

<!-- Note: this both applies in-line assertions, and acts as a method available via the JS API.
Usage of it via the JS API is deprecated, but the way it applies in-line assertions is still
needed -->

**Parameters:**

| Name                    | Type                                          |
| ----------------------- | --------------------------------------------- |
| `tableAssertionsConfig` | `dataform.ActionConfig.TableAssertionsConfig` |

**Returns:** [View](view.md)

___

### bigquery

▸ **bigquery**(`bigquery`: `dataform.IBigQueryOptions`): `this`

**`deprecated`** Deprecated in favor of options available directly on
[ViewConfig](configs.md#dataform-ActionConfig-ViewConfig).

Sets bigquery options for the action.

**Parameters:**

| Name       | Type                        |
| ---------- | --------------------------- |
| `bigquery` | `dataform.IBigQueryOptions` |

**Returns:** `this`

___

### columns

▸ **columns**(`columns`: `dataform.ActionConfig.ColumnDescriptor[]`): `this`

**`deprecated`** Deprecated in favor of
[ViewConfig.columns](configs.md#dataform-ActionConfig-ViewConfig).

Sets the column descriptors of columns in this view.

**Parameters:**

| Name      | Type                                       |
| --------- | ------------------------------------------ |
| `columns` | `dataform.ActionConfig.ColumnDescriptor[]` |

**Returns:** `this`

___

### database

▸ **database**(`database`: `string`): `this`

**`deprecated`** Deprecated in favor of
[ViewConfig.project](configs.md#dataform-ActionConfig-ViewConfig).

Sets the
Sets the database (Google Cloud project ID) in which to create the output of this action.

**Parameters:**

| Name       | Type     |
| ---------- | -------- |
| `database` | `string` |

**Returns:** `this`

___

### dependencies

▸ **dependencies**(`value`: `Resolvable | Resolvable[]`): `this`

**`deprecated`** Deprecated in favor of
[ViewConfig.dependencies](configs.md#dataform-ActionConfig-ViewConfig).

Sets dependencies of the view.

**Parameters:**

| Name    | Type                                        |
| ------- | ------------------------------------------- |
| `value` | <code>Resolvable &#124; Resolvable[]</code> |

**Returns:** `this`

___

### description

▸ **description**(`description`: `string`): `this`

**`deprecated`** Deprecated in favor of
[ViewConfig.description](configs.md#dataform-ActionConfig-ViewConfig).

Sets the description of this view.

**Parameters:**

| Name          | Type     |
| ------------- | -------- |
| `description` | `string` |

**Returns:** `this`

___

### disabled

▸ **disabled**(`disabled?`: `boolean`): `this`

**`deprecated`** Deprecated in favor of
[ViewConfig.disabled](configs.md#dataform-ActionConfig-ViewConfig).

If called with `true`, this action is not executed. The action can still be depended upon.
Useful for temporarily turning off broken actions.

**Parameters:**

| Name        | Type      |
| ----------- | --------- |
| `disabled?` | `boolean` |

**Returns:** `this`

___

### hermetic

▸ **hermetic**(`hermetic`: `boolean`): `void`

**`deprecated`** Deprecated in favor of
[ViewConfig.hermetic](configs.md#dataform-ActionConfig-ViewConfig).

If true, this indicates that the action only depends on data from explicitly-declared
dependencies. Otherwise if false, it indicates that the  action depends on data from a source
which has not been declared as a dependency.

**Parameters:**

| Name       | Type      |
| ---------- | --------- |
| `hermetic` | `boolean` |

**Returns:** `void`

___

### materialized

▸ **materialized**(`materialized`: `boolean`): `void`

**`deprecated`** Deprecated in favor of
[ViewConfig.materialized](configs.md#dataform-ActionConfig-ViewConfig).

Applies the materialized view optimization, see
https://cloud.google.com/bigquery/docs/materialized-views-intro.

**Parameters:**

| Name           | Type      |
| -------------- | --------- |
| `materialized` | `boolean` |

**Returns:** `void`

___

### postOps

▸ **postOps**(`posts`: `Contextable<ITableContext, string | string[]>`): `this`

Sets a post-operation to run after the query is run. This is often used for revoking temporary
permissions granted to access source tables.

Example:

```js
// definitions/file.js
publish("example")
  .preOps(ctx => `GRANT \`roles/bigquery.dataViewer\` ON TABLE ${ctx.ref("other_table")} TO "group:automation@example.com"`)
  .query(ctx => `SELECT * FROM ${ctx.ref("other_table")}`)
  .postOps(ctx => `REVOKE \`roles/bigquery.dataViewer\` ON TABLE ${ctx.ref("other_table")} TO "group:automation@example.com"`)
```

**Parameters:**

| Name    | Type                                                                  |
| ------- | --------------------------------------------------------------------- |
| `posts` | <code>Contextable&lt;ITableContext, string &#124; string[]&gt;</code> |

**Returns:** `this`

___

### preOps

▸ **preOps**(`pres`: `Contextable<ITableContext, string | string[]>`): `this`

Sets a pre-operation to run before the query is run. This is often used for temporarily
granting permission to access source tables.

Example:

```js
// definitions/file.js
publish("example")
  .preOps(ctx => `GRANT \`roles/bigquery.dataViewer\` ON TABLE ${ctx.ref("other_table")} TO "group:automation@example.com"`)
  .query(ctx => `SELECT * FROM ${ctx.ref("other_table")}`)
  .postOps(ctx => `REVOKE \`roles/bigquery.dataViewer\` ON TABLE ${ctx.ref("other_table")} TO "group:automation@example.com"`)
```

**Parameters:**

| Name   | Type                                                                  |
| ------ | --------------------------------------------------------------------- |
| `pres` | <code>Contextable&lt;ITableContext, string &#124; string[]&gt;</code> |

**Returns:** `this`

___

### query

▸ **query**(`query`: `Contextable<ITableContext, string>`): `this`

Sets the query to generate the table from.

**Parameters:**

| Name    | Type                                 |
| ------- | ------------------------------------ |
| `query` | `Contextable<ITableContext, string>` |

**Returns:** `this`

___

### schema

▸ **schema**(`schema`: `string`): `this`

**`deprecated`** Deprecated in favor of
[ViewConfig.dataset](configs.md#dataform-ActionConfig-ViewConfig).

Sets the schema (BigQuery dataset) in which to create the output of this action.

If inline assertions are defined on this action, changing the schema also updates their
generated names (to include the new schema) and, unless an assertion dataset or
`defaultAssertionDataset` is configured, their target dataset. Any references to those inline
assertions by generated name (such as `dependencies` or `--actions`) must use the updated name.

**Parameters:**

| Name     | Type     |
| -------- | -------- |
| `schema` | `string` |

**Returns:** `this`

___

### setDependOnDependencyAssertions

▸ **setDependOnDependencyAssertions**(`dependOnDependencyAssertions`: `boolean`): `this`

**`deprecated`** Deprecated in favor of
[ViewConfig.dependOnDependencyAssertions](configs.md#dataform-ActionConfig-ViewConfig).

When called with `true`, assertions dependent upon any dependency will be add as dedpendency
to this action.

**Parameters:**

| Name                           | Type      |
| ------------------------------ | --------- |
| `dependOnDependencyAssertions` | `boolean` |

**Returns:** `this`

___

### tags

▸ **tags**(`value`: `string | string[]`): `this`

**`deprecated`** Deprecated in favor of
[ViewConfig.tags](configs.md#dataform-ActionConfig-ViewConfig).

Sets a list of user-defined tags applied to this action.

**Parameters:**

| Name    | Type                                |
| ------- | ----------------------------------- |
| `value` | <code>string &#124; string[]</code> |

**Returns:** `this`

___

### type

▸ **type**(`type`: `TableType`): `this | undefined`

**`deprecated`** Deprecated in favor of action type can being set in the configs passed to action constructor
functions, for example `publish("name", { type: "table" })`.

**Parameters:**

| Name   | Type        |
| ------ | ----------- |
| `type` | `TableType` |

**Returns:** `this | undefined`
