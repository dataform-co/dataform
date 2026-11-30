import { expect } from "chai";
import * as fs from "fs";

import { suite, test } from "df/testing";
import { CONFIGS_REFERENCE_PATH } from "df/tools/docs/configs_reference_generator";
import { formatStaleReferencePage, REFERENCE_PAGES } from "df/tools/docs/reference_pages";

suite("docs/reference generated pages", () => {
  // Pages are generated inside the tests, so that a generator error fails a named test.
  for (const page of REFERENCE_PAGES) {
    test(`${page.path} is up to date with ${page.sources}`, () => {
      const staleMessage = formatStaleReferencePage(
        page,
        fs.readFileSync(page.path, "utf8"),
        page.generate(),
      );
      if (staleMessage) {
        expect.fail(staleMessage);
      }
    });
  }

  test("a page edited by hand is reported with the command that regenerates it", () => {
    const page = REFERENCE_PAGES.find(({ path }) => path === CONFIGS_REFERENCE_PATH);
    const generatedContent = page.generate();
    const editedContent = generatedContent.replace("# Protocol Documentation", "# Configs");

    expect(formatStaleReferencePage(page, editedContent, generatedContent)).to.equal(
      [
        "docs/reference/configs.md is out of date with protos/*.proto.",
        "",
        "  docs/reference/configs.md (line 1): # Configs",
        "  expected from protos/*.proto:       # Protocol Documentation",
        "",
        "To fix it:",
        "- If you changed definitions or comments in protos/*.proto, run: bazel run //docs:update_reference",
        "- If you edited docs/reference/configs.md by hand, revert that edit and update the comment in",
        "  protos/*.proto instead, then run: bazel run //docs:update_reference",
      ].join("\n"),
    );
  });
});
