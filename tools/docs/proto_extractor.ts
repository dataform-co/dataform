import * as fs from "fs";
import * as path from "path";
import * as protobuf from "protobufjs";

// Canonical `.proto` files shipped in the published `@dataform/core` npm package.
// Verified against the built package tarball in `core/readme_test.ts`.
export const BUNDLED_PROTO_FILES = [
  "core.proto",
  "configs.proto",
  "property_graph_config.proto",
  "db_adapter.proto",
  "jit.proto",
  "extension.proto",
] as const;

export interface IWorkflowSettingsFieldDoc {
  name: string;
  typeMarkdown: string;
  defaultMarkdown: string;
  descriptionMarkdown: string;
}

export interface IProtoTypeRef {
  // - "scalar": a protobuf scalar type, e.g. "string".
  // - "local": a message or enum of the `dataform` package, named relative to it, e.g.
  //   "ActionConfig.Target".
  // - "wellKnown": a `google.protobuf` type, by its full name, e.g. "google.protobuf.Struct".
  kind: "scalar" | "local" | "wellKnown";
  name: string;
}

export interface IProtoFieldDoc {
  name: string;
  type: IProtoTypeRef;
  label: "" | "repeated" | "optional";
  descriptionParagraphs: string[];
}

export interface IProtoMessageDoc {
  kind: "message";
  // Name relative to the `dataform` package, e.g. "ActionConfig.Target".
  name: string;
  descriptionParagraphs: string[];
  fields: IProtoFieldDoc[];
}

export interface IProtoEnumValueDoc {
  name: string;
  descriptionParagraphs: string[];
}

export interface IProtoEnumDoc {
  kind: "enum";
  // Name relative to the `dataform` package, e.g. "ActionConfig.OnSchemaChange".
  name: string;
  descriptionParagraphs: string[];
  values: IProtoEnumValueDoc[];
}

export type IProtoDefinitionDoc = IProtoMessageDoc | IProtoEnumDoc;

export interface IProtoFileDoc {
  // File name relative to the protos directory, e.g. "configs.proto".
  name: string;
  descriptionParagraphs: string[];
  // Messages (including an entry message for each map field) and enums, sorted by name.
  definitions: IProtoDefinitionDoc[];
}

const DATAFORM_PACKAGE_PREFIX = ".dataform.";
const WELL_KNOWN_PACKAGE_PREFIX = ".google.protobuf.";

const SCALAR_TYPE_LABELS: Record<string, string> = {
  bool: "boolean",
  int32: "number",
  int64: "number",
  uint32: "number",
  uint64: "number",
  sint32: "number",
  sint64: "number",
  fixed32: "number",
  fixed64: "number",
  sfixed32: "number",
  sfixed64: "number",
  float: "number",
  double: "number",
  string: "string",
  bytes: "Uint8Array",
};

export function loadDataformProtos(
  protosDir: string,
  entryFiles: readonly string[],
  options: { keepCase?: boolean } = {},
): protobuf.Root {
  const resolvedProtosDir = path.resolve(protosDir);
  const root = new protobuf.Root();
  const defaultResolvePath = root.resolvePath;

  root.resolvePath = (origin: string, target: string) => {
    if (target.startsWith("google/protobuf/")) {
      return defaultResolvePath.call(root, origin, target);
    }
    if (path.isAbsolute(target)) {
      return target;
    }
    return path.join(resolvedProtosDir, path.basename(target));
  };

  const protoPaths = entryFiles.map((file) => path.join(resolvedProtosDir, file));
  root.loadSync(protoPaths, {
    keepCase: options.keepCase ?? false,
    alternateCommentMode: true,
  });
  root.resolveAll();
  return root;
}

export function extractWorkflowSettingsFields(root: protobuf.Root): IWorkflowSettingsFieldDoc[] {
  const workflowSettings = root.lookupType("dataform.WorkflowSettings");
  const isObjectMessageField = (field: protobuf.Field): boolean =>
    !(field instanceof protobuf.MapField) &&
    field.resolvedType instanceof protobuf.Type &&
    !field.resolvedType.options?.map_entry;

  const scalarAndMapFields = workflowSettings.fieldsArray.filter(
    (field) => !isObjectMessageField(field),
  );
  const objectFields = workflowSettings.fieldsArray.filter((field) => isObjectMessageField(field));

  return [...scalarAndMapFields, ...objectFields].map((field) => ({
    name: field.name,
    typeMarkdown: formatProtoFieldType(field),
    defaultMarkdown: formatWorkflowSettingsDefault(field),
    descriptionMarkdown: formatWorkflowSettingsDescription(field),
  }));
}

function formatProtoFieldType(field: protobuf.Field): string {
  if (field instanceof protobuf.MapField) {
    const keyType = SCALAR_TYPE_LABELS[field.keyType] || field.keyType;
    const valueType = SCALAR_TYPE_LABELS[field.type] || field.type;
    return `\`map<${keyType}, ${valueType}>\``;
  }
  if (field.resolvedType instanceof protobuf.Type) {
    return field.repeated ? "`object[]`" : "`object`";
  }
  const baseType = field.resolvedType
    ? field.resolvedType.name
    : SCALAR_TYPE_LABELS[field.type] || field.type;
  return field.repeated ? `\`${baseType}[]\`` : `\`${baseType}\``;
}

function formatWorkflowSettingsDefault(field: protobuf.Field): string {
  if (field instanceof protobuf.MapField) {
    return "`{}`";
  }
  if (field.repeated) {
    return "`[]`";
  }
  if (field.type === "bool") {
    return "`false`";
  }
  return "—";
}

function formatWorkflowSettingsDescription(field: protobuf.Field): string {
  const paragraphs = splitProtoParagraphs(field.comment || "");
  if (paragraphs.length === 0) {
    return "";
  }
  let summary = stripLeadingOptionalPrefix(paragraphs[0]);
  if (
    field.resolvedType instanceof protobuf.Type &&
    !field.resolvedType.options?.map_entry &&
    !summary.includes("{")
  ) {
    const subfields = field.resolvedType.fieldsArray.map((sub) => `\`${sub.name}\``);
    if (subfields.length > 0 && summary.endsWith(".")) {
      summary = `${summary.slice(0, -1)} (${subfields.join(", ")}).`;
    }
  }
  // If a second paragraph starts with `See [...]`, append that cross-reference sentence after any
  // subfield list.
  const seeParagraph = paragraphs.slice(1).find((p) => p.startsWith("See ["));
  if (seeParagraph) {
    summary = `${summary} ${seeParagraph}`;
  }
  return summary;
}

export function extractFirstProtoParagraph(rawComment: string): string {
  const paragraphs = splitProtoParagraphs(rawComment);
  return paragraphs.length > 0 ? stripLeadingOptionalPrefix(paragraphs[0]) : "";
}

function splitProtoParagraphs(rawComment: string): string[] {
  return rawComment
    .trim()
    .split(/\r?\n\s*\r?\n/)
    .map((paragraph) => paragraph.replace(/\s+/g, " ").trim())
    .filter((paragraph) => paragraph.length > 0);
}

function stripLeadingOptionalPrefix(paragraph: string): string {
  return paragraph.replace(/^Optional\.\s+/i, "");
}

// Extracts the documentation of all messages and enums defined in the given `.proto` files, which
// must have been loaded into `root` from `protosDir`.
export function extractProtoFileDocs(
  root: protobuf.Root,
  protosDir: string,
  fileNames: readonly string[],
): IProtoFileDoc[] {
  const loadedFileNames = new Set(root.files.map((file) => path.basename(file)));
  const definitionsByFile = new Map<string, IProtoDefinitionDoc[]>();
  for (const fileName of fileNames) {
    if (!loadedFileNames.has(fileName)) {
      throw new Error(
        `${fileName} isn't loaded: add it to the entry files of loadDataformProtos().`,
      );
    }
    definitionsByFile.set(fileName, []);
  }

  const visit = (namespace: protobuf.NamespaceBase) => {
    for (const nested of namespace.nestedArray) {
      const definitions = definitionsByFile.get(path.basename(nested.filename || ""));
      if (nested instanceof protobuf.Type) {
        if (definitions) {
          definitions.push(...extractMessageDocs(nested));
        }
        visit(nested);
      } else if (nested instanceof protobuf.Enum) {
        if (definitions) {
          definitions.push(extractEnumDoc(nested));
        }
      } else if (nested instanceof protobuf.Namespace) {
        visit(nested);
      }
    }
  };
  visit(root);

  return fileNames.map((fileName) => ({
    name: fileName,
    descriptionParagraphs: extractProtoFileDescription(
      fs.readFileSync(path.join(protosDir, fileName), "utf8"),
    ),
    definitions: definitionsByFile
      .get(fileName)
      .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0)),
  }));
}

// Returns the paragraphs of the comment block at the top of a `.proto` file. Like protoc, only a
// block directly followed by the `syntax` statement counts (so a license header doesn't).
export function extractProtoFileDescription(protoSource: string): string[] {
  const lines = protoSource.split(/\r?\n/);
  const commentLines: string[] = [];
  for (const line of lines) {
    const comment = line.match(/^\/\/ ?(.*)$/);
    if (!comment) {
      break;
    }
    commentLines.push(comment[1]);
  }
  const nextLine = lines[commentLines.length] || "";
  return nextLine.startsWith("syntax") ? splitProtoParagraphs(commentLines.join("\n")) : [];
}

// Returns the message's documentation, followed by that of the entry message that protoc
// generates for each of its map fields.
function extractMessageDocs(type: protobuf.Type): IProtoMessageDoc[] {
  const name = localTypeName(type);
  const mapEntries: IProtoMessageDoc[] = [];
  const fields = type.fieldsArray.map((field): IProtoFieldDoc => {
    const descriptionParagraphs = splitProtoParagraphs(field.comment || "");
    if (field instanceof protobuf.MapField) {
      // protoc names the entry after the snake_case field name. Deriving it from the camelCase
      // name gives the same result, unless an underscore isn't followed by a lowercase letter
      // (e.g. `a_1b`).
      const entryName = `${name}.${field.name.charAt(0).toUpperCase()}${field.name.slice(1)}Entry`;
      mapEntries.push({
        kind: "message",
        name: entryName,
        descriptionParagraphs: [],
        fields: [
          {
            name: "key",
            type: { kind: "scalar", name: field.keyType },
            label: "",
            descriptionParagraphs: [],
          },
          { name: "value", type: fieldTypeRef(field), label: "", descriptionParagraphs: [] },
        ],
      });
      return {
        name: field.name,
        type: { kind: "local", name: entryName },
        label: "repeated",
        descriptionParagraphs,
      };
    }
    return {
      name: field.name,
      type: fieldTypeRef(field),
      label: field.repeated ? "repeated" : field.options?.proto3_optional ? "optional" : "",
      descriptionParagraphs,
    };
  });
  return [
    {
      kind: "message",
      name,
      descriptionParagraphs: splitProtoParagraphs(type.comment || ""),
      fields,
    },
    ...mapEntries,
  ];
}

function extractEnumDoc(protoEnum: protobuf.Enum): IProtoEnumDoc {
  return {
    kind: "enum",
    name: localTypeName(protoEnum),
    descriptionParagraphs: splitProtoParagraphs(protoEnum.comment || ""),
    values: Object.keys(protoEnum.values).map((valueName) => ({
      name: valueName,
      descriptionParagraphs: splitProtoParagraphs(protoEnum.comments[valueName] || ""),
    })),
  };
}

// The type of a field, or of the values of a map field.
function fieldTypeRef(field: protobuf.Field): IProtoTypeRef {
  if (!field.resolvedType) {
    return { kind: "scalar", name: field.type };
  }
  const fullName = field.resolvedType.fullName;
  return fullName.startsWith(WELL_KNOWN_PACKAGE_PREFIX)
    ? { kind: "wellKnown", name: fullName.slice(1) }
    : { kind: "local", name: localTypeName(field.resolvedType) };
}

function localTypeName(type: protobuf.ReflectionObject): string {
  if (!type.fullName.startsWith(DATAFORM_PACKAGE_PREFIX)) {
    throw new Error(`${type.fullName.slice(1)} isn't in the "dataform" package.`);
  }
  return type.fullName.slice(DATAFORM_PACKAGE_PREFIX.length);
}
