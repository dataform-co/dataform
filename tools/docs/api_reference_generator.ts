import * as path from "path";

import { markdownCell, paddedTable } from "df/common/markdown_docs";
import {
  extractClassDoc,
  IClassDoc,
  IClassMethodDoc,
  IClassPropertyDoc,
} from "df/tools/docs/ts_extractor";

export interface IApiReferenceSpec {
  pagePath: string;
  sourcePath: string;
  className: string;
}

export const API_REFERENCE_SPECS: readonly IApiReferenceSpec[] = [
  { pagePath: "docs/reference/session.md", sourcePath: "core/session.ts", className: "Session" },
  {
    pagePath: "docs/reference/assertion.md",
    sourcePath: "core/actions/assertion.ts",
    className: "Assertion",
  },
  {
    pagePath: "docs/reference/declaration.md",
    sourcePath: "core/actions/declaration.ts",
    className: "Declaration",
  },
  {
    pagePath: "docs/reference/incrementaltable.md",
    sourcePath: "core/actions/incremental_table.ts",
    className: "IncrementalTable",
  },
  {
    pagePath: "docs/reference/notebook.md",
    sourcePath: "core/actions/notebook.ts",
    className: "Notebook",
  },
  {
    pagePath: "docs/reference/operation.md",
    sourcePath: "core/actions/operation.ts",
    className: "Operation",
  },
  { pagePath: "docs/reference/table.md", sourcePath: "core/actions/table.ts", className: "Table" },
  { pagePath: "docs/reference/test.md", sourcePath: "core/actions/test.ts", className: "Test" },
  { pagePath: "docs/reference/view.md", sourcePath: "core/actions/view.ts", className: "View" },
];

const CLASS_PAGE_LINKS: Record<string, string> = Object.fromEntries(
  API_REFERENCE_SPECS.map((spec) => [spec.className, path.basename(spec.pagePath)]),
);

// Generates a docs/reference/*.md API page from its TypeScript class definition.
export function generateApiReference(spec: IApiReferenceSpec, workspaceRoot = "."): string {
  const doc = extractClassDoc(path.join(workspaceRoot, spec.sourcePath), spec.className);
  return renderApiReference(doc, spec.sourcePath);
}

export function renderApiReference(doc: IClassDoc, sourcePath: string): string {
  const lines: string[] = [
    `# Class: ${doc.name}`,
    "",
    `<!-- Generated from ${sourcePath} by \`bazel run //docs:update_reference\`. Do not edit. -->`,
    "",
  ];

  if (doc.descriptionMarkdown) {
    lines.push(doc.descriptionMarkdown, "");
  }

  lines.push(...renderIndex(doc));

  if (doc.properties.length > 0) {
    lines.push("## Properties", "");
    doc.properties.forEach((property, index) => {
      if (index > 0) {
        lines.push("___", "");
      }
      lines.push(...renderProperty(property));
    });
  }

  if (doc.methods.length > 0) {
    lines.push("## Methods", "");
    doc.methods.forEach((method, index) => {
      if (index > 0) {
        lines.push("___", "");
      }
      lines.push(...renderMethod(method, doc.name, sourcePath));
    });
  }

  return `${lines.join("\n").replace(/\n+$/, "")}\n`;
}

function renderIndex(doc: IClassDoc): string[] {
  if (doc.properties.length === 0 && doc.methods.length === 0) {
    return [];
  }
  const lines: string[] = ["## Index", ""];
  if (doc.properties.length > 0) {
    lines.push(
      "### Properties",
      "",
      ...doc.properties.map(({ name }) => `* [${name}](#${memberAnchor(name)})`),
      "",
    );
  }
  if (doc.methods.length > 0) {
    lines.push(
      "### Methods",
      "",
      ...doc.methods.map(({ name }) => `* [${name}](#${memberAnchor(name)})`),
      "",
    );
  }
  return lines;
}

function renderProperty(property: IClassPropertyDoc): string[] {
  const lines: string[] = [
    `### ${property.name}`,
    "",
    `• **${property.name}**: ${formatTypeMarkdown(property.type)}`,
    "",
  ];
  lines.push(...renderMemberBody(property));
  return lines;
}

function renderMethod(method: IClassMethodDoc, className: string, sourcePath: string): string[] {
  const paramsSignature = method.parameters
    .map((param) => `\`${param.name}${param.optional ? "?" : ""}\`: ${formatTypeText(param.type)}`)
    .join(", ");
  const lines: string[] = [
    `### ${method.name}`,
    "",
    `▸ **${method.name}**(${paramsSignature}): ${formatTypeMarkdown(method.returnType)}`,
    "",
  ];
  lines.push(...renderMemberBody(method));

  if (method.parameters.length > 0) {
    const rows = method.parameters.map((param) => [
      `\`${param.name}${param.optional ? "?" : ""}\``,
      markdownCell(
        formatTypeCell(param.type),
        sourcePath,
        `parameter "${param.name}" of ${className}.${method.name}()`,
      ),
    ]);
    lines.push("**Parameters:**", "", ...paddedTable(["Name", "Type"], rows), "");
  }

  lines.push(`**Returns:** ${formatTypeMarkdown(method.returnType)}`, "");
  return lines;
}

function renderMemberBody(member: {
  descriptionMarkdown: string;
  deprecatedMarkdown: string[];
  seeMarkdown: string[];
}): string[] {
  const lines: string[] = [];
  for (const text of member.deprecatedMarkdown) {
    lines.push(`**\`deprecated\`** ${text}`, "");
  }
  if (member.descriptionMarkdown) {
    lines.push(member.descriptionMarkdown, "");
  }
  for (const text of member.seeMarkdown) {
    lines.push(`**\`see\`** ${text}`, "");
  }
  return lines;
}

// Formats a type for inline prose (signature / Returns), linking known API class names.
function formatTypeMarkdown(type: string): string {
  const linked = linkKnownClasses(type);
  return linked !== type ? linked : `\`${type}\``;
}

// Formats a type inside a signature parameter list without breaking HTML or markdown.
function formatTypeText(type: string): string {
  return `\`${type}\``;
}

// Formats a type for a GFM table cell. Types containing `|` use `<code>...</code>` with HTML
// entities so nested generic unions stay in one unbroken code span without breaking table columns.
function formatTypeCell(type: string): string {
  if (!type.includes("|")) {
    return `\`${type}\``;
  }
  const escaped = type
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/\|/g, "&#124;");
  return `<code>${escaped}</code>`;
}

function linkKnownClasses(type: string): string {
  const parts = type.split(/(\s*\|\s*)/);
  let changed = false;
  const rendered = parts.map((part) => {
    if (/^\s*\|\s*$/.test(part)) {
      return " | ";
    }
    const target = CLASS_PAGE_LINKS[part.trim()];
    if (target) {
      changed = true;
      return `[${part.trim()}](${target})`;
    }
    return `\`${part.trim()}\``;
  });
  return changed ? rendered.join("") : type;
}

function memberAnchor(name: string): string {
  return name.toLowerCase();
}
