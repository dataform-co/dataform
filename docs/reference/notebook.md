# Class: Notebook

<!-- Generated from core/actions/notebook.ts by `bazel run //docs:update_reference`. Do not edit. -->

Notebooks run Jupyter Notebook files, and can output content to the storage buckets defined in
`workflow_settings.yaml` files.

You can create notebooks in the following ways. Available config options are defined in
[NotebookConfig](configs.md#dataform-ActionConfig-NotebookConfig), and are shared across all the
following ways of creating notebooks.

**Using action configs files:**

```yaml
# definitions/actions.yaml
actions:
- notebook:
    filename: name.ipynb
```

```ipynb
# definitions/name.ipynb
{ "cells": [] }
```

**Using the Javascript API:**

```js
// definitions/file.js
notebook({ name: "name", filename: "name.ipynb" })
```

```ipynb
# definitions/name.ipynb
{ "cells": [] }
```

## Index

### Methods

* [ipynb](#ipynb)

## Methods

### ipynb

▸ **ipynb**(`contents`: `object`): [Notebook](notebook.md)

Sets or overrides the contents of the notebook to run. Not recommended in general; using
separate `.ipynb` files for notebooks is preferred.

**Parameters:**

| Name       | Type     |
| ---------- | -------- |
| `contents` | `object` |

**Returns:** [Notebook](notebook.md)
