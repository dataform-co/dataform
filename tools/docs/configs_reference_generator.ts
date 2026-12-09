import { checkInlineMarkdown, markdownCell, paddedTable } from "df/common/markdown_docs";
import {
  extractProtoFileDocs,
  IProtoDefinitionDoc,
  IProtoEnumDoc,
  IProtoFileDoc,
  IProtoMessageDoc,
  IProtoTypeRef,
  loadDataformProtos,
} from "df/tools/docs/proto_extractor";

export const CONFIGS_REFERENCE_PATH = "docs/reference/configs.md";

// The `.proto` files documented on the page, in page order. Every `dataform` type that their
// fields refer to has to be defined in one of them.
export const CONFIGS_REFERENCE_PROTO_FILES = [
  "configs.proto",
  "extension.proto",
  "property_graph_config.proto",
] as const;

const GENERATED_NOTICE =
  "<!-- Generated from protos/*.proto by `bazel run //docs:update_reference`. Do not edit. -->";

const WELL_KNOWN_TYPES_URL = "https://protobuf.dev/reference/protobuf/google.protobuf/";

// Anchors of the `google.protobuf` types on the page above.
const WELL_KNOWN_TYPE_ANCHORS: Record<string, string> = {
  "google.protobuf.Struct": "struct",
};

// Protobuf scalar types and their equivalents in other languages, as in the protobuf language guide.
const SCALAR_VALUE_TYPES_HEADERS = [
  ".proto Type",
  "Notes",
  "C++",
  "Java",
  "Python",
  "Go",
  "C#",
  "PHP",
  "Ruby",
];
const SCALAR_VALUE_TYPES: string[][] = `
double   |  | double | double | float | float64 | double | float | Float
float    |  | float | float | float | float32 | float | float | Float
int32    | Uses variable-length encoding. Inefficient for encoding negative numbers – if your field is likely to have negative values, use sint32 instead. | int32 | int | int | int32 | int | integer | Bignum or Fixnum (as required)
int64    | Uses variable-length encoding. Inefficient for encoding negative numbers – if your field is likely to have negative values, use sint64 instead. | int64 | long | int/long | int64 | long | integer/string | Bignum
uint32   | Uses variable-length encoding. | uint32 | int | int/long | uint32 | uint | integer | Bignum or Fixnum (as required)
uint64   | Uses variable-length encoding. | uint64 | long | int/long | uint64 | ulong | integer/string | Bignum or Fixnum (as required)
sint32   | Uses variable-length encoding. Signed int value. These more efficiently encode negative numbers than regular int32s. | int32 | int | int | int32 | int | integer | Bignum or Fixnum (as required)
sint64   | Uses variable-length encoding. Signed int value. These more efficiently encode negative numbers than regular int64s. | int64 | long | int/long | int64 | long | integer/string | Bignum
fixed32  | Always four bytes. More efficient than uint32 if values are often greater than 2^28. | uint32 | int | int | uint32 | uint | integer | Bignum or Fixnum (as required)
fixed64  | Always eight bytes. More efficient than uint64 if values are often greater than 2^56. | uint64 | long | int/long | uint64 | ulong | integer/string | Bignum
sfixed32 | Always four bytes. | int32 | int | int | int32 | int | integer | Bignum or Fixnum (as required)
sfixed64 | Always eight bytes. | int64 | long | int/long | int64 | long | integer/string | Bignum
bool     |  | bool | boolean | boolean | bool | bool | boolean | TrueClass/FalseClass
string   | A string must always contain UTF-8 encoded or 7-bit ASCII text. | string | String | str/unicode | string | string | string | String (UTF-8)
bytes    | May contain any arbitrary sequence of bytes. | string | ByteString | str | []byte | ByteString | string | String (ASCII-8BIT)
`
  .trim()
  .split("\n")
  .map((row) => row.split("|").map((cell) => cell.trim()));

const SCALAR_TYPE_NAMES = new Set(SCALAR_VALUE_TYPES.map(([name]) => name));

// Generates docs/reference/configs.md from the comments and definitions in the `.proto` files.
export function generateConfigsReference(protosDir: string): string {
  const root = loadDataformProtos(protosDir, CONFIGS_REFERENCE_PROTO_FILES);
  return renderConfigsReference(
    extractProtoFileDocs(root, protosDir, CONFIGS_REFERENCE_PROTO_FILES),
  );
}

export function renderConfigsReference(files: IProtoFileDoc[]): string {
  const documentedTypeNames = new Set(
    files.flatMap((file) => file.definitions.map((definition) => definition.name)),
  );
  return [
    "# Protocol Documentation",
    "",
    GENERATED_NOTICE,
    "",
    '<a name="top"></a>',
    "",
    "## Table of Contents",
    "",
    ...files.flatMap(renderTableOfContentsEntry),
    "- [Scalar Value Types](#scalar-value-types)",
    "",
    ...files.flatMap((file) => renderFile(file, documentedTypeNames)),
    "## Scalar Value Types",
    "",
    ...paddedTable(
      SCALAR_VALUE_TYPES_HEADERS,
      SCALAR_VALUE_TYPES.map(([name, ...columns]) => [`<a name="${name}" /> ${name}`, ...columns]),
    ),
    "",
  ].join("\n");
}

function renderTableOfContentsEntry(file: IProtoFileDoc): string[] {
  return [
    `- [${file.name}](#${fileAnchor(file.name)})`,
    "",
    ...file.definitions.map(({ name }) => `  - [${name}](#${typeAnchor(name)})`),
    "",
  ];
}

function renderFile(file: IProtoFileDoc, documentedTypeNames: Set<string>): string[] {
  return [
    `<a name="${fileAnchor(file.name)}"></a>`,
    "",
    '<p align="right"><a href="#top">Top</a></p>',
    "",
    `## ${file.name}`,
    "",
    ...renderParagraphs(file.descriptionParagraphs, `the description of ${file.name}`),
    ...file.definitions.flatMap((definition) => renderDefinition(definition, documentedTypeNames)),
  ];
}

function renderDefinition(
  definition: IProtoDefinitionDoc,
  documentedTypeNames: Set<string>,
): string[] {
  const table =
    definition.kind === "message"
      ? renderFieldsTable(definition, documentedTypeNames)
      : renderValuesTable(definition);
  return [
    `<a name="${typeAnchor(definition.name)}"></a>`,
    "",
    `### ${definition.name}`,
    "",
    ...renderParagraphs(definition.descriptionParagraphs, `the description of ${definition.name}`),
    ...table,
  ];
}

function renderFieldsTable(message: IProtoMessageDoc, documentedTypeNames: Set<string>): string[] {
  if (message.fields.length === 0) {
    return [];
  }
  const rows = message.fields.map((field) => {
    const source = `${message.name}.${field.name}`;
    return [
      field.name,
      renderTypeLink(field.type, source, documentedTypeNames),
      field.label,
      descriptionCell(field.descriptionParagraphs, `the description of ${source}`),
    ];
  });
  return [...paddedTable(["Field", "Type", "Label", "Description"], rows), ""];
}

function renderValuesTable(protoEnum: IProtoEnumDoc): string[] {
  const rows = protoEnum.values.map((value) => [
    value.name,
    descriptionCell(
      value.descriptionParagraphs,
      `the description of ${protoEnum.name}.${value.name}`,
    ),
  ]);
  return [...paddedTable(["Value", "Description"], rows), ""];
}

function renderTypeLink(
  type: IProtoTypeRef,
  source: string,
  documentedTypeNames: Set<string>,
): string {
  switch (type.kind) {
    case "scalar":
      if (!SCALAR_TYPE_NAMES.has(type.name)) {
        throw new Error(`${source} has an unknown scalar type "${type.name}".`);
      }
      return `[${type.name}](#${type.name})`;
    case "wellKnown":
      if (!WELL_KNOWN_TYPE_ANCHORS[type.name]) {
        throw new Error(
          `${source} has the type ${type.name}, which has no known anchor on ` +
            `${WELL_KNOWN_TYPES_URL}. Add it to WELL_KNOWN_TYPE_ANCHORS.`,
        );
      }
      return `[${type.name}](${WELL_KNOWN_TYPES_URL}#${WELL_KNOWN_TYPE_ANCHORS[type.name]})`;
    case "local":
      if (!documentedTypeNames.has(type.name)) {
        throw new Error(
          `${source} refers to ${type.name}, which isn't documented in ${CONFIGS_REFERENCE_PATH}. ` +
            "Add the .proto file that defines it to CONFIGS_REFERENCE_PROTO_FILES.",
        );
      }
      return `[${type.name}](#${typeAnchor(type.name)})`;
    default:
      throw new Error(`${source} has an unsupported type: ${JSON.stringify(type)}`);
  }
}

function renderParagraphs(paragraphs: string[], source: string): string[] {
  return paragraphs.flatMap((paragraph) => [
    checkInlineMarkdown(paragraph, CONFIGS_REFERENCE_PATH, source),
    "",
  ]);
}

function descriptionCell(paragraphs: string[], source: string): string {
  return markdownCell(
    checkInlineMarkdown(paragraphs.join(" "), CONFIGS_REFERENCE_PATH, source),
    CONFIGS_REFERENCE_PATH,
    source,
  );
}

function fileAnchor(fileName: string): string {
  return fileName.replace(/\./g, "-");
}

// Config validation errors link to these anchors (see common/protos), so they must stay stable.
function typeAnchor(typeName: string): string {
  return `dataform-${typeName.replace(/\./g, "-")}`;
}
