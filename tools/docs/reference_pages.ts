import * as path from "path";

import { formatStaleFile } from "df/common/markdown_docs";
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
  content: string;
}

// Generates all the pages of docs/reference that are fully generated.
export function generateReferencePages(workspaceRoot = "."): IReferencePage[] {
  return [
    {
      path: CONFIGS_REFERENCE_PATH,
      sources: "protos/*.proto",
      content: generateConfigsReference(path.join(workspaceRoot, "protos")),
    },
  ];
}

// Describes how the page on disk differs from the generated one, or returns undefined if it's up to
// date.
export function formatStaleReferencePage(
  page: IReferencePage,
  currentContent: string,
): string | undefined {
  return formatStaleFile(currentContent, page.content, {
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
