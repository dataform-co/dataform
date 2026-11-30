import { expect } from "chai";
import * as fs from "fs";

import { IProtoClass, verifyObjectMatchesProto, VerifyProtoErrorBehaviour } from "df/common/protos";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";

const CONFIGS_REFERENCE_PATH = "docs/reference/configs.md";

// Markdown files, other than the page itself, that link to anchors of the configs reference.
const LINKING_DOCS = ["core/README.md", "docs/lineage.md", "docs/property_graphs.md"];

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

  for (const docPath of LINKING_DOCS) {
    test(`links from ${docPath} point to existing anchors`, () => {
      const linkedAnchors = [
        ...fs.readFileSync(docPath, "utf8").matchAll(/reference\/configs(?:\.md)?#([\w-]+)/g),
      ].map((match) => match[1]);

      expect(linkedAnchors.length).to.be.greaterThan(0);
      expect(linkedAnchors.filter((anchor) => !anchors.has(anchor))).to.deep.equal([]);
    });
  }

  for (const configType of CONFIG_TYPES_WITH_DOCS_LINK) {
    const typeName = configType.getTypeUrl("").replace("/", "");

    test(`validation errors of ${typeName} link to an existing anchor`, () => {
      const linkedAnchor = docsLinkAnchorOfValidationError(configType);

      expect(linkedAnchor, "anchor of the docs link in the validation error").to.be.a("string");
      expect(anchors.has(linkedAnchor), `anchor "${linkedAnchor}" exists`).to.equal(true);
    });
  }
});
