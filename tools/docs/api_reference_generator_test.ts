import { expect } from "chai";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";

import { suite, test } from "df/testing";
import { renderApiReference } from "df/tools/docs/api_reference_generator";
import { extractClassDoc } from "df/tools/docs/ts_extractor";

const SAMPLE_CLASS_TS = `
/**
 * Builds an example action.
 *
 * See [Configs](configs.md#dataform-ActionConfig-TableConfig).
 */
export class ExampleAction {
  private internalFlag: boolean;

  /**
   * Read-only project config.
   */
  public projectConfig: string;

  /** @hidden */
  public hiddenProp: string;

  constructor() {}

  /**
   * Adds pre-query operations.
   */
  public preOps(ops: Contextable<ITableContext, string | string[]>): this {
    return this;
  }

  /**
   * Sets the query to run.
   *
   * @see [Table](table.md)
   */
  public query(sql: string | (() => string), dryRun = false): this {
    return this;
  }

  /**
   * @deprecated
   * Deprecated in favor of config options.
   *
   * Enables disabled mode.
   */
  public disabled(disabled = true): this {
    return this;
  }

  /** @hidden */
  public compile(): void {}

  /** @internal */
  public internalHelper(): void {}

  public undocumented(): void {}
}
`;

const EXPECTED_API_PAGE = `# Class: ExampleAction

<!-- Generated from core/actions/example.ts by \`bazel run //docs:update_reference\`. Do not edit. -->

Builds an example action.

See [Configs](configs.md#dataform-ActionConfig-TableConfig).

## Index

### Properties

* [projectConfig](#projectconfig)

### Methods

* [disabled](#disabled)
* [preOps](#preops)
* [query](#query)

## Properties

### projectConfig

• **projectConfig**: \`string\`

Read-only project config.

## Methods

### disabled

▸ **disabled**(\`disabled?\`: \`boolean\`): \`this\`

**\`deprecated\`** Deprecated in favor of config options.

Enables disabled mode.

**Parameters:**

| Name        | Type      |
| ----------- | --------- |
| \`disabled?\` | \`boolean\` |

**Returns:** \`this\`

___

### preOps

▸ **preOps**(\`ops\`: \`Contextable<ITableContext, string | string[]>\`): \`this\`

Adds pre-query operations.

**Parameters:**

| Name  | Type                                                                  |
| ----- | --------------------------------------------------------------------- |
| \`ops\` | <code>Contextable&lt;ITableContext, string &#124; string[]&gt;</code> |

**Returns:** \`this\`

___

### query

▸ **query**(\`sql\`: \`string | (() => string)\`, \`dryRun?\`: \`boolean\`): \`this\`

Sets the query to run.

**\`see\`** [Table](table.md)

**Parameters:**

| Name      | Type                                         |
| --------- | -------------------------------------------- |
| \`sql\`     | <code>string &#124; (() =&gt; string)</code> |
| \`dryRun?\` | \`boolean\`                                    |

**Returns:** \`this\`
`;

function withTempTsFile<T>(source: string, fn: (filePath: string) => T): T {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "api-ref-test-"));
  try {
    const filePath = path.join(dir, "example.ts");
    fs.writeFileSync(filePath, source);
    return fn(filePath);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

suite("tools/docs api reference generator", () => {
  test("extracts and renders public documented members, skipping hidden and private ones", () => {
    const page = withTempTsFile(SAMPLE_CLASS_TS, (filePath) =>
      renderApiReference(extractClassDoc(filePath, "ExampleAction"), "core/actions/example.ts"),
    );

    expect(page).to.equal(EXPECTED_API_PAGE);
  });

  test("fails when the target class is missing", () => {
    expect(() =>
      withTempTsFile("export class Other {}", (filePath) => extractClassDoc(filePath, "Missing")),
    ).to.throw("expected class Missing.");
  });

  test("fails when a documented public method lacks an explicit return type", () => {
    const source = `
      export class Sample {
        /** Sets name. */
        public setName(name: string) {
          return this;
        }
      }
    `;
    expect(() =>
      withTempTsFile(source, (filePath) => extractClassDoc(filePath, "Sample")),
    ).to.throw("Sample.setName() is missing an explicit return type annotation.");
  });

  test("fails when a documented public property lacks an explicit type annotation", () => {
    const source = `
      export class Sample {
        /** Name. */
        public name = "default";
      }
    `;
    expect(() =>
      withTempTsFile(source, (filePath) => extractClassDoc(filePath, "Sample")),
    ).to.throw("Sample.name is missing an explicit type annotation.");
  });

  test("fails when a parameter lacks both a type annotation and a literal initializer", () => {
    const source = `
      export class Sample {
        /** Sets value. */
        public setValue(value): this {
          return this;
        }
      }
    `;
    expect(() =>
      withTempTsFile(source, (filePath) => extractClassDoc(filePath, "Sample")),
    ).to.throw('parameter "value" of Sample.setValue() is missing a type annotation.');
  });
});
