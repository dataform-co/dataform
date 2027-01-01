import { expect } from "chai";

import { actionsByCanonicalTarget, actionsByTarget } from "df/cli/api/utils/graphs";
import { targetStringifier } from "df/core/targets";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";

suite("graphs", () => {
  const tableTarget = { database: "proj", schema: "ds", name: "tbl" };
  const tableCanonical = { database: "canon_proj", schema: "canon_ds", name: "tbl" };
  const assertionTarget = { database: "proj", schema: "assertions", name: "assert_tbl" };

  const graph: dataform.ICompiledGraph = {
    tables: [
      { target: tableTarget, canonicalTarget: tableCanonical },
      // Missing target / canonicalTarget should be skipped cleanly.
      {},
    ],
    assertions: [{ target: assertionTarget }],
  };

  test("actionsByTarget returns a map keyed by stringified target", () => {
    const result = actionsByTarget(graph);
    expect(result).to.be.instanceOf(Map);
    expect(result.size).to.equal(2);
    expect(result.get(targetStringifier.stringify(tableTarget))).to.deep.equal(graph.tables[0]);
    expect(result.get(targetStringifier.stringify(assertionTarget))).to.deep.equal(
      graph.assertions[0],
    );
  });

  test("actionsByCanonicalTarget returns a map keyed by stringified canonicalTarget", () => {
    const result = actionsByCanonicalTarget(graph);
    expect(result).to.be.instanceOf(Map);
    expect(result.size).to.equal(1);
    expect(result.get(targetStringifier.stringify(tableCanonical))).to.deep.equal(
      graph.tables[0],
    );
  });
});
