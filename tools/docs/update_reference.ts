import * as fs from "fs";
import * as path from "path";

import { generateReferencePages, UPDATE_REFERENCE_COMMAND } from "df/tools/docs/reference_pages";

// Regenerates the generated pages of docs/reference from the .proto definitions.
// Usage: bazel run //docs:update_reference
const workspaceDir = process.env.BUILD_WORKSPACE_DIRECTORY;
if (!workspaceDir) {
  process.stderr.write(`This script must be run with: ${UPDATE_REFERENCE_COMMAND}\n`);
  process.exit(1);
}

for (const page of generateReferencePages(workspaceDir)) {
  const pagePath = path.join(workspaceDir, page.path);
  const currentContent = fs.existsSync(pagePath) ? fs.readFileSync(pagePath, "utf8") : undefined;
  if (currentContent === page.content) {
    // Not written, to avoid touching the file's mtime (and triggering watchers or rebuilds).
    process.stdout.write(`${pagePath} is already up to date.\n`);
    continue;
  }
  // Replace via rename so any read-only Bazel hardlink is unlinked cleanly and mode stays 0644.
  const tmpPath = `${pagePath}.${process.pid}.tmp`;
  fs.writeFileSync(tmpPath, page.content, { mode: 0o644 });
  fs.renameSync(tmpPath, pagePath);
  process.stdout.write(`Updated ${pagePath}\n`);
}
