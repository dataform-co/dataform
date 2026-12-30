# Class: Operation

<!-- Generated from core/actions/operation.ts by `bazel run //docs:update_reference`. Do not edit. -->

Operations define custom SQL operations that don't fit into the Dataform model of publishing a
table or writing an assertion. When [lineage emission](../lineage.md) is enabled, executing an
operation action emits OpenLineage `RunEvent`s (`actionType: "OPERATIONS"`) to Knowledge Catalog
Lineage (`inputs` and `outputs` are populated on `COMPLETE` when `hasOutput` is `true`).

You can create operations in the following ways. Available config options are defined in
[OperationConfig](configs.md#dataform-ActionConfig-OperationConfig), and are shared across all the
following ways of creating operations.

**Using a SQLX file:**

```sql
-- definitions/name.sqlx
config {
  type: "operations"
}
DELETE FROM dataset.table WHERE country = 'GB'
```

**Using action configs files:**

```yaml
# definitions/actions.yaml
actions:
- operation:
    filename: name.sql
```

```sql
-- definitions/name.sql
DELETE FROM dataset.table WHERE country = 'GB'
```

**Using the Javascript API:**

```js
// definitions/file.js
operate("name", { tags: ["cleanup"] }).queries("DELETE FROM dataset.table WHERE country = 'GB'")
```

Note: When using the Javascript API, methods in this class can be accessed by the returned value.
This is where `queries` comes from. Config options are passed as the second argument to
`operate()`; the chained `.config()` method was removed in Dataform core 3.0.

## Index

### Methods

* [columns](#columns)
* [database](#database)
* [dependencies](#dependencies)
* [description](#description)
* [disabled](#disabled)
* [hasOutput](#hasoutput)
* [hermetic](#hermetic)
* [queries](#queries)
* [schema](#schema)
* [setDependOnDependencyAssertions](#setdependondependencyassertions)
* [tags](#tags)

## Methods

### columns

▸ **columns**(`columns`: `dataform.ActionConfig.ColumnDescriptor[]`): `this`

**`deprecated`** Deprecated in favor of
[OperationConfig.columns](configs.md#dataform-ActionConfig-OperationConfig).

Sets the column descriptors of columns in this table.

**Parameters:**

| Name      | Type                                       |
| --------- | ------------------------------------------ |
| `columns` | `dataform.ActionConfig.ColumnDescriptor[]` |

**Returns:** `this`

___

### database

▸ **database**(`database`: `string`): `this`

**`deprecated`** Deprecated in favor of
[OperationConfig.project](configs.md#dataform-ActionConfig-OperationConfig).

Sets the database (Google Cloud project ID) in which to create the corresponding view for this
operation.

**Parameters:**

| Name       | Type     |
| ---------- | -------- |
| `database` | `string` |

**Returns:** `this`

___

### dependencies

▸ **dependencies**(`value`: `Resolvable | Resolvable[]`): `this`

**`deprecated`** Deprecated in favor of
[OperationConfig.dependencies](configs.md#dataform-ActionConfig-OperationConfig).

Sets dependencies of the table.

**Parameters:**

| Name    | Type                                        |
| ------- | ------------------------------------------- |
| `value` | <code>Resolvable &#124; Resolvable[]</code> |

**Returns:** `this`

___

### description

▸ **description**(`description`: `string`): `this`

**`deprecated`** Deprecated in favor of
[OperationConfig.description](configs.md#dataform-ActionConfig-OperationConfig).

Sets the description of this assertion.

**Parameters:**

| Name          | Type     |
| ------------- | -------- |
| `description` | `string` |

**Returns:** `this`

___

### disabled

▸ **disabled**(`disabled?`: `boolean`): `this`

**`deprecated`** Deprecated in favor of
[OperationConfig.disabled](configs.md#dataform-ActionConfig-OperationConfig).

If called with `true`, this action is not executed. The action can still be depended upon.
Useful for temporarily turning off broken actions.

**Parameters:**

| Name        | Type      |
| ----------- | --------- |
| `disabled?` | `boolean` |

**Returns:** `this`

___

### hasOutput

▸ **hasOutput**(`hasOutput`: `boolean`): `this`

**`deprecated`** Deprecated in favor of
[OperationConfig.hasOutput](configs.md#dataform-ActionConfig-OperationConfig).

Declares that this action creates a table or other BigQuery output which should be
referenceable as a dependency target, for example by using the `ref` function.

**Parameters:**

| Name        | Type      |
| ----------- | --------- |
| `hasOutput` | `boolean` |

**Returns:** `this`

___

### hermetic

▸ **hermetic**(`hermetic`: `boolean`): `void`

**`deprecated`** Deprecated in favor of
[OperationConfig.hermetic](configs.md#dataform-ActionConfig-OperationConfig).

If true, this indicates that the action only depends on data from explicitly-declared
dependencies. Otherwise if false, it indicates that the  action depends on data from a source
which has not been declared as a dependency.

**Parameters:**

| Name       | Type      |
| ---------- | --------- |
| `hermetic` | `boolean` |

**Returns:** `void`

___

### queries

▸ **queries**(`queries`: `Contextable<IActionContext, string | string[]>`): `this`

Sets the query/queries to generate the operation from.

<!-- This is called queries for legacy reasons; now this could be better replaced as a single
`query(` method -->

**Parameters:**

| Name      | Type                                                                   |
| --------- | ---------------------------------------------------------------------- |
| `queries` | <code>Contextable&lt;IActionContext, string &#124; string[]&gt;</code> |

**Returns:** `this`

___

### schema

▸ **schema**(`schema`: `string`): `this`

**`deprecated`** Deprecated in favor of
[OperationConfig.dataset](configs.md#dataform-ActionConfig-OperationConfig).

Sets the schema (BigQuery dataset) in which to create the output of this action.

**Parameters:**

| Name     | Type     |
| -------- | -------- |
| `schema` | `string` |

**Returns:** `this`

___

### setDependOnDependencyAssertions

▸ **setDependOnDependencyAssertions**(`dependOnDependencyAssertions`: `boolean`): `this`

**`deprecated`** Deprecated in favor of
[OperationConfig.dependOnDependencyAssertions](configs.md#dataform-ActionConfig-OperationConfig).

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
[OperationConfig.tags](configs.md#dataform-ActionConfig-OperationConfig).

Sets a list of user-defined tags applied to this action.

**Parameters:**

| Name    | Type                                |
| ------- | ----------------------------------- |
| `value` | <code>string &#124; string[]</code> |

**Returns:** `this`
