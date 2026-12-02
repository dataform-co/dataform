import * as path from "path";

import { formatStaleFile } from "df/common/markdown_docs";
import { API_REFERENCE_SPECS, generateApiReference } from "df/tools/docs/api_reference_generator";
import {
  CONFIGS_REFERENCE_PATH,
  generateConfigsReference,
} from "df/tools/docs/configs_reference_generator";

export const UPDATE_REFERENCE_COMMAND = "bazel run //docs:update_reference";

export interface IReferencePage {
  // Path of the page, relative to the workspace root.
  path: string;
  // What the page is generated from, for messages.
  sources: string;
  // Generates the content of the page from its sources in the given workspace.
  generate: (workspaceRoot?: string) => string;
}

// The pages of docs/reference that are fully generated.
export const REFERENCE_PAGES: IReferencePage[] = [
  {
    path: CONFIGS_REFERENCE_PATH,
    sources: "protos/*.proto",
    generate: (workspaceRoot = ".") => generateConfigsReference(path.join(workspaceRoot, "protos")),
  },
  ...API_REFERENCE_SPECS.map((spec) => ({
    path: spec.pagePath,
    sources: spec.sourcePath,
    generate: (workspaceRoot = ".") => generateApiReference(spec, workspaceRoot),
  })),
];

// Describes how the page on disk differs from the generated one, or returns undefined if it's up to
// date.
export function formatStaleReferencePage(
  page: IReferencePage,
  currentContent: string,
  generatedContent: string,
): string | undefined {
  return formatStaleFile(currentContent, generatedContent, {
    filePath: page.path,
    expectedLabel: `expected from ${page.sources}:`,
    summaryLine: `${page.path} is out of date with ${page.sources}.`,
    fixInstructions: [
      `- If you changed definitions or comments in ${page.sources}, run: ${UPDATE_REFERENCE_COMMAND}`,
      `- If you edited ${page.path} by hand, revert that edit and update the comment in`,
      `  ${page.sources} instead, then run: ${UPDATE_REFERENCE_COMMAND}`,
    ],
  });
}
