import { expect } from "chai";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";

import { suite, test } from "df/testing";
import { renderConfigsReference } from "df/tools/docs/configs_reference_generator";
import {
  extractProtoFileDescription,
  extractProtoFileDocs,
  IProtoFieldDoc,
  IProtoFileDoc,
  loadDataformProtos,
} from "df/tools/docs/proto_extractor";

const SETTINGS_PROTO = `// Settings of a sample project,
// read from \`settings.yaml\`.
//
// Keys are camelCase.
syntax = "proto3";

package dataform;

import "google/protobuf/struct.proto";
import "shared.proto";

// Settings message.
//
// More details.
message Settings {
  // Required. The name.
  string name = 1;

  repeated string tags = 2;

  // Labels to apply
  // to jobs.
  //
  // Keys are lowercase.
  map<string, string> job_labels = 3;

  optional bool keep_history = 4;

  Mode mode = 5;

  google.protobuf.Struct extra = 6;

  Nested nested = 7;

  Shared shared = 8;

  map<string, Nested> nested_by_name = 9;

  message Nested {
    int32 count = 1;
  }

  // How to run.
  enum Mode {
    // Not set.
    MODE_UNSPECIFIED = 0;
    FAST = 1;
  }
}
`;

const SHARED_PROTO = `// Copyright notice, which isn't a description.

syntax = "proto3";

package dataform;

message Shared {
  string id = 1;
}
`;

const EXPECTED_PAGE = `# Protocol Documentation

<!-- Generated from protos/*.proto by \`bazel run //docs:update_reference\`. Do not edit. -->

<a name="top"></a>

## Table of Contents

- [settings.proto](#settings-proto)

  - [Settings](#dataform-Settings)
  - [Settings.JobLabelsEntry](#dataform-Settings-JobLabelsEntry)
  - [Settings.Mode](#dataform-Settings-Mode)
  - [Settings.Nested](#dataform-Settings-Nested)
  - [Settings.NestedByNameEntry](#dataform-Settings-NestedByNameEntry)

- [shared.proto](#shared-proto)

  - [Shared](#dataform-Shared)

- [Scalar Value Types](#scalar-value-types)

<a name="settings-proto"></a>

<p align="right"><a href="#top">Top</a></p>

## settings.proto

Settings of a sample project, read from \`settings.yaml\`.

Keys are camelCase.

<a name="dataform-Settings"></a>

### Settings

Settings message.

More details.

| Field        | Type                                                                                      | Label    | Description                                  |
| ------------ | ----------------------------------------------------------------------------------------- | -------- | -------------------------------------------- |
| name         | [string](#string)                                                                         |          | Required. The name.                          |
| tags         | [string](#string)                                                                         | repeated |                                              |
| jobLabels    | [Settings.JobLabelsEntry](#dataform-Settings-JobLabelsEntry)                              | repeated | Labels to apply to jobs. Keys are lowercase. |
| keepHistory  | [bool](#bool)                                                                             | optional |                                              |
| mode         | [Settings.Mode](#dataform-Settings-Mode)                                                  |          |                                              |
| extra        | [google.protobuf.Struct](https://protobuf.dev/reference/protobuf/google.protobuf/#struct) |          |                                              |
| nested       | [Settings.Nested](#dataform-Settings-Nested)                                              |          |                                              |
| shared       | [Shared](#dataform-Shared)                                                                |          |                                              |
| nestedByName | [Settings.NestedByNameEntry](#dataform-Settings-NestedByNameEntry)                        | repeated |                                              |

<a name="dataform-Settings-JobLabelsEntry"></a>

### Settings.JobLabelsEntry

| Field | Type              | Label | Description |
| ----- | ----------------- | ----- | ----------- |
| key   | [string](#string) |       |             |
| value | [string](#string) |       |             |

<a name="dataform-Settings-Mode"></a>

### Settings.Mode

How to run.

| Value            | Description |
| ---------------- | ----------- |
| MODE_UNSPECIFIED | Not set.    |
| FAST             |             |

<a name="dataform-Settings-Nested"></a>

### Settings.Nested

| Field | Type            | Label | Description |
| ----- | --------------- | ----- | ----------- |
| count | [int32](#int32) |       |             |

<a name="dataform-Settings-NestedByNameEntry"></a>

### Settings.NestedByNameEntry

| Field | Type                                         | Label | Description |
| ----- | -------------------------------------------- | ----- | ----------- |
| key   | [string](#string)                            |       |             |
| value | [Settings.Nested](#dataform-Settings-Nested) |       |             |

<a name="shared-proto"></a>

<p align="right"><a href="#top">Top</a></p>

## shared.proto

<a name="dataform-Shared"></a>

### Shared

| Field | Type              | Label | Description |
| ----- | ----------------- | ----- | ----------- |
| id    | [string](#string) |       |             |

## Scalar Value Types
`;

function extractSampleDocs(fileNames: string[]): IProtoFileDoc[] {
  const protosDir = fs.mkdtempSync(path.join(os.tmpdir(), "configs-reference-test-"));
  try {
    fs.writeFileSync(path.join(protosDir, "settings.proto"), SETTINGS_PROTO);
    fs.writeFileSync(path.join(protosDir, "shared.proto"), SHARED_PROTO);
    const root = loadDataformProtos(protosDir, ["settings.proto"]);
    return extractProtoFileDocs(root, protosDir, fileNames);
  } finally {
    fs.rmSync(protosDir, { recursive: true, force: true });
  }
}

function fileWithField(field: Partial<IProtoFieldDoc>): IProtoFileDoc {
  return {
    name: "sample.proto",
    descriptionParagraphs: [],
    definitions: [
      {
        kind: "message",
        name: "Sample",
        descriptionParagraphs: [],
        fields: [
          {
            name: "value",
            type: { kind: "scalar", name: "string" },
            label: "",
            descriptionParagraphs: [],
            ...field,
          },
        ],
      },
    ],
  };
}

suite("tools/docs configs reference generator", () => {
  test("renders messages, enums, map entries and file descriptions of .proto files", () => {
    const page = renderConfigsReference(extractSampleDocs(["settings.proto", "shared.proto"]));

    const scalarTypesHeading = "## Scalar Value Types\n";
    expect(page.slice(0, page.indexOf(scalarTypesHeading) + scalarTypesHeading.length)).to.equal(
      EXPECTED_PAGE,
    );
  });

  test("ends with a padded table of the scalar value types that fields link to", () => {
    const lines = renderConfigsReference([fileWithField({})]).split("\n");
    const table = lines.slice(lines.indexOf("## Scalar Value Types") + 2);

    expect(table.pop()).to.equal("");
    expect(table.length).to.equal(17);
    expect(new Set(table.map((line) => line.length)).size).to.equal(1);
    expect(table[0]).to.match(
      /^\| \.proto Type +\| Notes +\| C\+\+ +\| Java +\| Python +\| Go +\| C# +\| PHP +\| Ruby +\|$/,
    );
    expect(table[15]).to.match(
      /^\| <a name="string" \/> string +\| A string must always contain UTF-8 encoded or 7-bit ASCII text\. +\| string +\| String +\|/,
    );
  });

  test("only treats a comment directly above the syntax statement as the file description", () => {
    expect(extractProtoFileDescription('// One\n// two.\n//\n// Three.\nsyntax = "proto3";')).eql([
      "One two.",
      "Three.",
    ]);
    expect(extractProtoFileDescription('// License.\n\nsyntax = "proto3";')).eql([]);
    expect(extractProtoFileDescription('syntax = "proto3";\n// Not at the top.')).eql([]);
  });

  test("fails if a field refers to a type of a .proto file that isn't documented", () => {
    expect(() => renderConfigsReference(extractSampleDocs(["settings.proto"]))).to.throw(
      "Settings.shared refers to Shared, which isn't documented in docs/reference/configs.md. " +
        "Add the .proto file that defines it to CONFIGS_REFERENCE_PROTO_FILES.",
    );
  });

  test("fails if a documented .proto file isn't loaded", () => {
    expect(() => extractSampleDocs(["settings.proto", "missing.proto"])).to.throw(
      "missing.proto isn't loaded",
    );
  });

  test("fails on descriptions that would break the page", () => {
    const render = (description: string) =>
      renderConfigsReference([fileWithField({ descriptionParagraphs: [description] })]);

    expect(() => render("Either a | b.")).to.throw(
      'docs/reference/configs.md: the description of Sample.value can\'t contain line breaks or unescaped "|"',
    );
    expect(() => render("Named <job-prefix>.")).to.throw(
      'the description of Sample.value contains "<job-prefix>", which markdown would treat as HTML',
    );
    expect(() => render("Set `name to a value.")).to.throw(
      "the description of Sample.value has an unpaired backtick",
    );
    expect(render("Either a \\| b, named `<job-prefix>` (see <https://example.com>).")).to.contain(
      "| Either a \\| b, named `<job-prefix>` (see <https://example.com>). |",
    );
  });

  test("fails on a field with an unknown scalar type", () => {
    expect(() =>
      renderConfigsReference([fileWithField({ type: { kind: "scalar", name: "int128" } })]),
    ).to.throw('Sample.value has an unknown scalar type "int128".');
  });

  test("fails on a field with a google.protobuf type whose anchor isn't known", () => {
    expect(() =>
      renderConfigsReference([
        fileWithField({ type: { kind: "wellKnown", name: "google.protobuf.ListValue" } }),
      ]),
    ).to.throw(
      "Sample.value has the type google.protobuf.ListValue, which has no known anchor on " +
        "https://protobuf.dev/reference/protobuf/google.protobuf/. Add it to WELL_KNOWN_TYPE_ANCHORS.",
    );
  });
});
