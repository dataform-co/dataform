import { expect } from "chai";

import { resolvableAsActionConfigTarget } from "df/core/targets";
import { suite, test } from "df/testing";

suite("targets", () => {
  test("resolvableAsActionConfigTarget supports Lakehouse objects and rejects 4-part dotted strings", () => {
    expect(
      resolvableAsActionConfigTarget({
        project: "p",
        catalog: "c",
        namespace: "n",
        name: "t",
      }),
    ).to.deep.equal({
      name: "t",
      project: "p",
      lakehouse: {
        catalog: "c",
        namespace: "n",
      },
    });
    expect(
      resolvableAsActionConfigTarget({
        database: "p",
        catalog: "c",
        namespace: "n",
        name: "t",
        includeDependentAssertions: true,
      }),
    ).to.deep.equal({
      name: "t",
      project: "p",
      lakehouse: {
        catalog: "c",
        namespace: "n",
      },
      includeDependentAssertions: true,
    });
    expect(() => resolvableAsActionConfigTarget("p.c.n.t")).to.throw(
      "Invalid dependency. Accepted inputs include",
    );
    expect(() => resolvableAsActionConfigTarget("example.com:proj.d.t")).to.throw(
      "Invalid dependency. Accepted inputs include",
    );
  });

  test("resolvableAsActionConfigTarget normalizes legacy and mixed aliases while preserving unknown properties", () => {
    expect(
      resolvableAsActionConfigTarget({
        database: "p",
        schema: "d",
        name: "t",
      }),
    ).to.deep.equal({
      project: "p",
      dataset: "d",
      name: "t",
    });
    expect(
      resolvableAsActionConfigTarget({
        project: "p",
        schema: "d",
        name: "t",
      }),
    ).to.deep.equal({
      project: "p",
      dataset: "d",
      name: "t",
    });
    expect(
      resolvableAsActionConfigTarget({
        database: "p",
        dataset: "d",
        name: "t",
        unknownProp: 123,
      }),
    ).to.deep.equal({
      project: "p",
      dataset: "d",
      name: "t",
      unknownProp: 123,
    });
    expect(
      resolvableAsActionConfigTarget({
        project: "p",
        database: undefined,
        dataset: "d",
        schema: undefined,
        catalog: undefined,
        namespace: undefined,
        name: "t",
      }),
    ).to.deep.equal({
      project: "p",
      dataset: "d",
      name: "t",
    });
  });

  test("resolvableAsActionConfigTarget rejects conflicting alias and Lakehouse combinations", () => {
    expect(() =>
      resolvableAsActionConfigTarget({ project: "p1", database: "p2", name: "t" }),
    ).to.throw(
      "'database' is a legacy alias for 'project'; cannot specify both at the same time. " +
        "It's recommended to use 'project'.",
    );
    expect(() =>
      resolvableAsActionConfigTarget({ dataset: "d1", schema: "d2", name: "t" }),
    ).to.throw(
      "'schema' is a legacy alias for 'dataset'; cannot specify both at the same time. " +
        "It's recommended to use 'dataset'.",
    );
    expect(() =>
      resolvableAsActionConfigTarget({
        catalog: "c1",
        lakehouse: { catalog: "c2", namespace: "n" },
        name: "t",
      }),
    ).to.throw(
      "Cannot specify both 'lakehouse' and 'catalog'/'namespace' on the same target reference.",
    );
    expect(() =>
      resolvableAsActionConfigTarget({
        dataset: "d",
        lakehouse: { catalog: "c", namespace: "n" },
        name: "t",
      }),
    ).to.throw(
      "Cannot specify both 'lakehouse'/'catalog'/'namespace' and 'dataset'/'schema' on the same target reference.",
    );
    expect(() =>
      resolvableAsActionConfigTarget({
        schema: "s",
        catalog: "c",
        namespace: "n",
        name: "t",
      }),
    ).to.throw(
      "Cannot specify both 'lakehouse'/'catalog'/'namespace' and 'dataset'/'schema' on the same target reference.",
    );
  });
});
