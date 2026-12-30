# Class: Test

<!-- Generated from core/actions/test.ts by `bazel run //docs:update_reference`. Do not edit. -->

Dataform test actions can be used to write unit tests for your generated SQL

You can create unit tests in the following ways.

**Using a SQLX file:**

```sql
-- definitions/name.sqlx
config {
  type: "test",
  action: "my_table"
}

input "foo" {
  SELECT 1 AS bar
}

SELECT 1 AS bar
```

**Using the Javascript API:**

```js
// definitions/file.js
test("name")
  .action("sample_data")
  .input("foo", `SELECT 1 AS bar`)
  .expect(`SELECT 1 AS bar`);

publish("sample_data", { type: "table" }).query((ctx) => `SELECT bar FROM ${ctx.ref("foo")}`);
```

Tests can target `table`, `view` and `incremental` actions. For an `incremental` action, the
test runs its query with `incremental()` set to `false`, which is the full-refresh `SELECT`; the
incremental branch, the `incremental_where` predicate and the insert/merge aren't tested. Refs in
either argument of `when(incremental(), ...)` still need an `input`, because JavaScript evaluates
both arguments.

In any test, pre/post operations aren't run and `self()`, `name()`, `schema()` and `database()`
return empty strings. Actions that use JiT compilation, or that define no query, can't be
tested.

Note: When using the Javascript API, methods in this class can be accessed by the returned value.
This is where `action`, `input` and `expect` come from.

## Index

### Methods

* [action](#action)
* [dataset](#dataset)
* [expect](#expect)
* [ignoreRowOrder](#ignoreroworder)
* [input](#input)
* [jobLabels](#joblabels)

## Methods

### action

▸ **action**(`ref`: `Resolvable`): `this`

Sets the action (`table`, `view`, or `incremental`) that this unit test runs against.
Accepts a target reference or an unqualified action alias.

**Parameters:**

| Name  | Type         |
| ----- | ------------ |
| `ref` | `Resolvable` |

**Returns:** `this`

___

### dataset

▸ **dataset**(`ref`: `Resolvable`): `this`

**`deprecated`** Deprecated in favor of [action](#action).

Sets the action (`table`, `view`, or `incremental`) that this unit test runs against.
Accepts a target reference or an unqualified action alias.

**Parameters:**

| Name  | Type         |
| ----- | ------------ |
| `ref` | `Resolvable` |

**Returns:** `this`

___

### expect

▸ **expect**(`contextableQuery`: `Contextable<IActionContext, string>`): `this`

Sets the expected output of the query to being tested against.

**Parameters:**

| Name               | Type                                  |
| ------------------ | ------------------------------------- |
| `contextableQuery` | `Contextable<IActionContext, string>` |

**Returns:** `this`

___

### ignoreRowOrder

▸ **ignoreRowOrder**(`ignoreRowOrder?`: `boolean`): `this`

Compares rows regardless of their order, for a tested query without `ORDER BY`. Each distinct
row must still appear the same number of times in both results.

In a SQLX file, set `ignoreRowOrder: true` in the config block.

**Parameters:**

| Name              | Type      |
| ----------------- | --------- |
| `ignoreRowOrder?` | `boolean` |

**Returns:** `this`

___

### input

▸ **input**(`refName`: `string | string[]`, `contextableQuery`: `Contextable<IActionContext, string>`): `this`

Sets the input query to unit test against. Matches by exact target or, when uniquely resolved,
the same underlying action (including unqualified aliases).

**Parameters:**

| Name               | Type                                  |
| ------------------ | ------------------------------------- |
| `refName`          | <code>string &#124; string[]</code>   |
| `contextableQuery` | `Contextable<IActionContext, string>` |

**Returns:** `this`

___

### jobLabels

▸ **jobLabels**(`jobLabels`: `{ [key: string]: string; }`): `this`

Sets labels to be applied to BigQuery job(s) executed for this test action.

**Parameters:**

| Name        | Type                         |
| ----------- | ---------------------------- |
| `jobLabels` | `{ [key: string]: string; }` |

**Returns:** `this`
