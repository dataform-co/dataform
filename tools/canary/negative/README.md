# Negative canary test cases

Test cases for the negative canary test, described in [`contributing.md`](../../../contributing.md#negative-canary-test).

## `failed_import`

Compilation fails due to an invalid Node import in `core/main.ts`.

### Recipe

Add an invalid Node import to `core/main.ts`:

```ts
import * as x from "path";
```

In the `main(...)` function body, add a call to one of the imported module's functions to ensure the import is not pruned, for example:

```ts
x.parse(".");
```

## `clear_assertions`

Compilation passes, but the output differs from what is expected (assertions are missing).

### Recipe

In the `main(...)` function body in `core/main.ts`, add the following line after the `const coreExecutionResponse` definition, but before the `return`:

```ts
coreExecutionResponse.compile.compiledGraph.assertions = [];
```

# Building and repacking the bundle

To build the Core bundle, run:

```bash
bazel build //packages/@dataform/core:package_tar
```

When updating/adding the test case bundles, make sure not to include local usernames and UIDs in the tar header. Repack the bundle without the owner metadata by running the following:

```bash
tar -xvf bazel-bin/packages/@dataform/core/package.tar.gz
tar -czf package.tar.gz package --owner=0 --group=0 --numeric-owner
```

Then move the repacked file to the appropriate test case directory (tools/canary/negative/.../).