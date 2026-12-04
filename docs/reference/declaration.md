# Class: Declaration

<!-- Generated from core/actions/declaration.ts by `bazel run //docs:update_reference`. Do not edit. -->

You can declare any BigQuery table as a data source in Dataform. Declaring BigQuery data
sources that are external to Dataform lets you treat those data sources as Dataform objects.

Declaring data sources is optional, but can be useful when you want to do the following:
* Reference or resolve declared sources in the same way as any other table in Dataform.
* View declared sources in the visualized Dataform graph.
* Use Dataform to manage the table-level and column-level descriptions of externally created
  tables.
* Trigger workflow invocations that include all the dependents of an external data source.

You can create declarations in the following ways. Available config options are defined in
[DeclarationConfig](configs.md#dataform-ActionConfig-DeclarationConfig), and are shared across all
the following ways of creating declarations.

**Using a SQLX file:**

```sql
-- definitions/name.sqlx
config {
  type: "declaration"
}
-- Note: no SQL should be present.
```

**Using action configs files:**

```yaml
# definitions/actions.yaml
actions:
- declaration:
    name: name
```

**Using the Javascript API:**

```js
// definitions/file.js
declare({ name: "name" })
```

## Index

### Methods

* [columns](#columns)
* [description](#description)

## Methods

### columns

▸ **columns**(`columns`: `dataform.ActionConfig.ColumnDescriptor[]`): `this`

**`deprecated`** Deprecated in favor of
[DeclarationConfig.columns](configs.md#dataform-ActionConfig-DeclarationConfig).

Sets the column descriptors of columns in this table.

**Parameters:**

| Name      | Type                                       |
| --------- | ------------------------------------------ |
| `columns` | `dataform.ActionConfig.ColumnDescriptor[]` |

**Returns:** `this`

___

### description

▸ **description**(`description`: `string`): `this`

**`deprecated`** Deprecated in favor of
[DeclarationConfig.description](configs.md#dataform-ActionConfig-DeclarationConfig).

Sets the description of this assertion.

**Parameters:**

| Name          | Type     |
| ------------- | -------- |
| `description` | `string` |

**Returns:** `this`
