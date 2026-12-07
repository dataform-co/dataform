# Class: Session

<!-- Generated from core/session.ts by `bazel run //docs:update_reference`. Do not edit. -->

Contains methods that are published globally, so can be invoked anywhere in the `/definitions`
folder of a Dataform project.

## Index

### Properties

* [projectConfig](#projectconfig)

### Methods

* [assert](#assert)
* [declare](#declare)
* [getContents](#getcontents)
* [jitData](#jitdata)
* [notebook](#notebook)
* [operate](#operate)
* [publish](#publish)
* [test](#test)

## Properties

### projectConfig

• **projectConfig**: `dataform.ProjectConfig`

Read-only access to the resolved project configuration, including custom variables (`dataform.projectConfig.vars`).

Example:

```js
dataform.projectConfig.vars.myVariableName === "myVariableValue"
```

## Methods

### assert

▸ **assert**(`name`: `string`, `queryOrConfig?`: `AContextable<string> | dataform.ActionConfig.AssertionConfig`): [Assertion](assertion.md)

Creates an `assertion` action. Returns an `Assertion` builder (`.query(ctx => ...)`).

Available only in the `/definitions` directory.

**`see`** [assertion](assertion.md) for examples on how to use.

**Parameters:**

| Name             | Type                                                                                 |
| ---------------- | ------------------------------------------------------------------------------------ |
| `name`           | `string`                                                                             |
| `queryOrConfig?` | <code>AContextable&lt;string&gt; &#124; dataform.ActionConfig.AssertionConfig</code> |

**Returns:** [Assertion](assertion.md)

___

### declare

▸ **declare**(`config`: `dataform.ActionConfig.DeclarationConfig | any`): [Declaration](declaration.md)

Declares an external data source (`{ database?, schema?, name, description?, columns?, tags? }`, or `project?` / `dataset?` aliases).

Available only in the `/definitions` directory.

**`see`** [Declaration](declaration.md) for examples on how to use.

**Parameters:**

| Name     | Type                                                            |
| -------- | --------------------------------------------------------------- |
| `config` | <code>dataform.ActionConfig.DeclarationConfig &#124; any</code> |

**Returns:** [Declaration](declaration.md)

___

### getContents

▸ **getContents**(`relativeMdPath`: `string`): `string`

Reads a `.md` file inside the project directory (resolved relative to the caller file) and returns its contents as a string for `description` fields.

**Parameters:**

| Name             | Type     |
| ---------------- | -------- |
| `relativeMdPath` | `string` |

**Returns:** `string`

___

### jitData

▸ **jitData**(`key`: `string`, `value`: `unknown`): `void`

Registers structured data in `CompiledGraph.jitData` for Just-in-Time (JiT) compilation workflows.

**Parameters:**

| Name    | Type      |
| ------- | --------- |
| `key`   | `string`  |
| `value` | `unknown` |

**Returns:** `void`

___

### notebook

▸ **notebook**(`config`: `dataform.ActionConfig.NotebookConfig`): [Notebook](notebook.md)

Creates a `Notebook` action (`{ name?, filename, location?, project?, dependencyTargets?, tags?, disabled?, description? }`).

Available only in the `/definitions` directory.

**`see`** [Notebook](notebook.md) for examples on how to use.

**Parameters:**

| Name     | Type                                   |
| -------- | -------------------------------------- |
| `config` | `dataform.ActionConfig.NotebookConfig` |

**Returns:** [Notebook](notebook.md)

___

### operate

▸ **operate**(`name`: `string`, `queriesOrConfig?`: `Contextable<IActionContext, string | string[]> | dataform.ActionConfig.OperationConfig`): [Operation](operation.md)

Creates an `operations` action. Returns an `Operation` builder (`.queries(ctx => ...)`).

Available only in the `/definitions` directory.

**`see`** [operation](operation.md) for examples on how to use.

**Parameters:**

| Name               | Type                                                                                                                |
| ------------------ | ------------------------------------------------------------------------------------------------------------------- |
| `name`             | `string`                                                                                                            |
| `queriesOrConfig?` | <code>Contextable&lt;IActionContext, string &#124; string[]&gt; &#124; dataform.ActionConfig.OperationConfig</code> |

**Returns:** [Operation](operation.md)

___

### publish

▸ **publish**(`name`: `string`, `queryOrConfig?`: `Contextable<ITableContext, string> | dataform.ActionConfig.TableConfig | dataform.ActionConfig.ViewConfig | dataform.ActionConfig.IncrementalTableConfig | ILegacyTableConfig | any`): [Table](table.md) | [IncrementalTable](incrementaltable.md) | [View](view.md)

Creates a `table`, `view` (default if `type` is omitted), or `incremental` action. Returns a `Table`, `View`, or `IncrementalTable` builder (`.query(ctx => ...)`).

Available only in the `/definitions` directory.

**`see`** [Table](table.md) for examples on how to make tables.

**`see`** [View](view.md) for examples on how to make views.

**`see`** [IncrementalTable](incrementaltable.md) for examples on how to make incremental tables.

**Parameters:**

| Name             | Type                                                                                                                                                                                                                            |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`           | `string`                                                                                                                                                                                                                        |
| `queryOrConfig?` | <code>Contextable&lt;ITableContext, string&gt; &#124; dataform.ActionConfig.TableConfig &#124; dataform.ActionConfig.ViewConfig &#124; dataform.ActionConfig.IncrementalTableConfig &#124; ILegacyTableConfig &#124; any</code> |

**Returns:** [Table](table.md) | [IncrementalTable](incrementaltable.md) | [View](view.md)

___

### test

▸ **test**(`name`: `string`): [Test](test.md)

Creates a unit test action (`.dataset(target).input(refName, sql).expect(sql)`).

Available only in the `/definitions` directory.

**`see`** [Test](test.md) for examples on how to use.

<!-- This doesn't currently support passing of config blocks as the second argument, but it
could in the future. -->
<!-- Note: this action type isn't very thoroughly tested, so careful with changes -->

**Parameters:**

| Name   | Type     |
| ------ | -------- |
| `name` | `string` |

**Returns:** [Test](test.md)
