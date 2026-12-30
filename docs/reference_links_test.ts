import { expect } from "chai";
import * as fs from "fs";
import * as path from "path";

import { IProtoClass, verifyObjectMatchesProto, VerifyProtoErrorBehaviour } from "df/common/protos";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";
import { API_REFERENCE_SPECS } from "df/tools/docs/api_reference_generator";
import { CONFIGS_REFERENCE_PATH } from "df/tools/docs/configs_reference_generator";

const DOCS_DIR = "docs";

// Markdown files, other than the pages of docs/reference, that can link to anchors of the configs
// reference. Docs are listed at runtime, so that new ones are checked too.
function listLinkingDocs(): string[] {
  const docs = fs
    .readdirSync(DOCS_DIR)
    .filter((fileName) => fileName.endsWith(".md"))
    .map((fileName) => `${DOCS_DIR}/${fileName}`);
  return ["core/README.md", ...docs.sort()];
}

// Config types whose validation errors link to their section of the configs reference.
const CONFIG_TYPES_WITH_DOCS_LINK: Array<IProtoClass<any, any>> = [
  dataform.WorkflowSettings,
  dataform.ActionConfigs,
  dataform.ActionConfig.AssertionConfig,
  dataform.ActionConfig.DeclarationConfig,
  dataform.ActionConfig.IncrementalTableConfig,
  dataform.ActionConfig.NotebookConfig,
  dataform.ActionConfig.OperationConfig,
  dataform.ActionConfig.TableConfig,
  dataform.ActionConfig.ViewConfig,
  dataform.PropertyGraphConfig,
];

function readAnchors(markdown: string): Set<string> {
  const named = [...markdown.matchAll(/<a name="([^"]+)"/g)].map((match) => match[1]);
  // GitHub and Jekyll derive an anchor from each heading.
  const headings = [...markdown.matchAll(/^#+ (.+)$/gm)].map((match) =>
    match[1]
      .toLowerCase()
      .replace(/[^a-z0-9 _-]/g, "")
      .replace(/ /g, "-"),
  );
  return new Set([...named, ...headings]);
}

// Returns the anchor of the configs reference that the error for an unknown property links to.
function docsLinkAnchorOfValidationError(configType: IProtoClass<any, any>): string | undefined {
  try {
    verifyObjectMatchesProto(
      configType,
      { notAProperty: true },
      VerifyProtoErrorBehaviour.SHOW_DOCS_LINK,
    );
  } catch (error) {
    return error.message.match(
      / See https:\/\/dataform-co\.github\.io\/dataform\/docs\/reference\/configs#([\w-]+) /,
    )?.[1];
  }
  return undefined;
}

suite("docs/reference/configs.md links", () => {
  const page = fs.readFileSync(CONFIGS_REFERENCE_PATH, "utf8");
  const anchors = readAnchors(page);

  test("links within the page point to existing anchors", () => {
    const linkedAnchors = [...page.matchAll(/(?:\]\(|href=")#([^)"]+)[)"]/g)].map(
      (match) => match[1],
    );

    expect(linkedAnchors.length).to.be.greaterThan(100);
    expect(linkedAnchors.filter((anchor) => !anchors.has(anchor))).to.deep.equal([]);
  });

  test("links from core/README.md and docs/*.md point to existing anchors", () => {
    const links = listLinkingDocs().flatMap((docPath) =>
      [...fs.readFileSync(docPath, "utf8").matchAll(/reference\/configs(?:\.md)?#([\w-]+)/g)].map(
        (match) => ({ docPath, anchor: match[1] }),
      ),
    );

    const linkingDocs = new Set(links.map(({ docPath }) => docPath));
    expect([...linkingDocs]).to.include.members([
      "core/README.md",
      "docs/lakehouse.md",
      "docs/lineage.md",
      "docs/property_graphs.md",
    ]);
    expect(
      links
        .filter(({ anchor }) => !anchors.has(anchor))
        .map(({ docPath, anchor }) => `${docPath} -> #${anchor}`),
    ).to.deep.equal([]);
  });

  for (const configType of CONFIG_TYPES_WITH_DOCS_LINK) {
    const typeName = configType.getTypeUrl("").replace("/", "");

    test(`validation errors of ${typeName} link to an existing anchor`, () => {
      const linkedAnchor = docsLinkAnchorOfValidationError(configType);

      expect(linkedAnchor, "anchor of the docs link in the validation error").to.be.a("string");
      expect(anchors.has(linkedAnchor), `anchor "${linkedAnchor}" exists`).to.equal(true);
    });
  }
});

suite("docs/reference API pages links", () => {
  const apiPages = API_REFERENCE_SPECS.map((spec) => spec.pagePath);
  const anchorsByPath = new Map<string, Set<string>>();
  for (const pagePath of [CONFIGS_REFERENCE_PATH, ...apiPages]) {
    anchorsByPath.set(pagePath, readAnchors(fs.readFileSync(pagePath, "utf8")));
  }

  for (const pagePath of apiPages) {
    test(`links in ${pagePath} point to existing pages and anchors`, () => {
      const content = fs.readFileSync(pagePath, "utf8");
      const pageAnchors = anchorsByPath.get(pagePath);

      const brokenLocalAnchors = [...content.matchAll(/(?:\]\(|href=")#([^)"]+)[)"]/g)]
        .map((match) => match[1])
        .filter((anchor) => !pageAnchors.has(anchor));
      expect(brokenLocalAnchors, "broken local anchors").to.deep.equal([]);

      const brokenRelativeLinks: string[] = [];
      for (const match of content.matchAll(/\]\((?!#|https?:\/\/)([^)#]+)(?:#([^)]+))?\)/g)) {
        const [, targetRelPath, anchor] = match;
        const resolved = path.posix.normalize(
          path.posix.join(path.posix.dirname(pagePath), targetRelPath),
        );
        if (!fs.existsSync(resolved)) {
          brokenRelativeLinks.push(`${targetRelPath} (missing file ${resolved})`);
          continue;
        }
        if (anchor) {
          const targetAnchors =
            anchorsByPath.get(resolved) || readAnchors(fs.readFileSync(resolved, "utf8"));
          if (!targetAnchors.has(anchor)) {
            brokenRelativeLinks.push(`${targetRelPath}#${anchor} (missing anchor)`);
          }
        }
      }
      expect(brokenRelativeLinks, "broken relative links").to.deep.equal([]);
    });
  }
});
