import { expect } from "chai";

import { prune } from "df/cli/api/commands/prune";
import { dataform } from "df/protos/ts";
import { asPlainObject, suite, test } from "df/testing";

const TABLE_TARGET: dataform.ITarget = { database: "p", schema: "d", name: "books" };
const GRAPH_TARGET: dataform.ITarget = { database: "p", schema: "d", name: "LibraryGraph" };

const TABLE_ACTION: dataform.ITable = {
  type: "table",
  enumType: dataform.TableType.TABLE,
  target: TABLE_TARGET,
  canonicalTarget: TABLE_TARGET,
  query: "select 1 as id",
  tags: ["daily"],
  dependencyTargets: [],
};

const GRAPH_ACTION: dataform.IPropertyGraph = {
  target: GRAPH_TARGET,
  canonicalTarget: GRAPH_TARGET,
  nodes: [
    {
      name: "Book",
      dataSource: TABLE_TARGET,
      keys: ["id"],
    },
  ],
  edges: [],
  dependencyTargets: [TABLE_TARGET],
  graphBody: "NODE TABLES (`p.d.books` KEY (id))",
};

const TAGGED_GRAPH_TARGET: dataform.ITarget = { database: "p", schema: "d", name: "NightlyGraph" };

const TAGGED_GRAPH_ACTION: dataform.IPropertyGraph = {
  target: TAGGED_GRAPH_TARGET,
  canonicalTarget: TAGGED_GRAPH_TARGET,
  nodes: [
    {
      name: "Book",
      dataSource: TABLE_TARGET,
      keys: ["id"],
    },
  ],
  edges: [],
  dependencyTargets: [TABLE_TARGET],
  graphBody: "NODE TABLES (`p.d.books` KEY (id))",
  tags: ["nightly"],
};

function makeCompiledGraph(): dataform.ICompiledGraph {
  return {
    tables: [TABLE_ACTION],
    operations: [],
    assertions: [],
    propertyGraphs: [GRAPH_ACTION],
    targets: [TABLE_TARGET, GRAPH_TARGET],
  };
}

suite("prune", () => {
  test("no selectors returns all actions including property graphs", () => {
    expect(asPlainObject(prune(makeCompiledGraph(), {}))).deep.equals(
      asPlainObject({
        tables: [TABLE_ACTION],
        operations: [],
        assertions: [],
        propertyGraphs: [GRAPH_ACTION],
        targets: [TABLE_TARGET, GRAPH_TARGET],
      }),
    );
  });

  test("includeAssertions includes auto assertions for selected tables", () => {
    const assertionTarget: dataform.ITarget = {
      database: "p",
      schema: "d",
      name: "books_assertions_uniqueKey",
    };

    const assertion: dataform.IAssertion = {
      target: assertionTarget,
      canonicalTarget: assertionTarget,
      parentAction: TABLE_TARGET,
      dependencyTargets: [TABLE_TARGET],
      query: "SELECT 1 WHERE FALSE",
    };

    const graph = makeCompiledGraph();
    graph.assertions = [assertion];
    graph.targets = [...graph.targets, assertionTarget];

    const resultWithoutFlag = prune(graph, {
      actions: ["books"],
    });

    expect(resultWithoutFlag.tables).deep.equals([TABLE_ACTION]);
    expect(resultWithoutFlag.assertions).deep.equals([]);

    const result = prune(graph, {
      actions: ["books"],
      includeAssertions: true,
    });

    expect(result.tables).deep.equals([TABLE_ACTION]);
    expect(result.assertions).deep.equals([assertion]);
  });

  test("includeAssertions includes assertions of upstream dependencies", () => {
    const stagingTarget: dataform.ITarget = {
      database: "p",
      schema: "d",
      name: "stagingTable1",
    };

    const outputTarget: dataform.ITarget = {
      database: "p",
      schema: "d",
      name: "outputTable2",
    };

    const assertionTarget: dataform.ITarget = {
      database: "p",
      schema: "d",
      name: "stagingTable1_assertions_uniqueKey",
    };

    const stagingTable: dataform.ITable = {
      ...TABLE_ACTION,
      target: stagingTarget,
      canonicalTarget: stagingTarget,
      tags: [],
      dependencyTargets: [],
    };

    const outputTable: dataform.ITable = {
      ...TABLE_ACTION,
      target: outputTarget,
      canonicalTarget: outputTarget,
      tags: ["my_tag"],
      dependencyTargets: [stagingTarget],
    };

    const assertion: dataform.IAssertion = {
      target: assertionTarget,
      canonicalTarget: assertionTarget,
      parentAction: stagingTarget,
      dependencyTargets: [stagingTarget],
      query: "SELECT 1 WHERE FALSE",
    };

    const outputAssertionTarget: dataform.ITarget = {
      database: "p",
      schema: "d",
      name: "outputTable2_assertions_uniqueKey",
    };

    const outputAssertion: dataform.IAssertion = {
      target: outputAssertionTarget,
      canonicalTarget: outputAssertionTarget,
      parentAction: outputTarget,
      dependencyTargets: [outputTarget],
      query: "SELECT 1 WHERE FALSE",
    };

    const graph: dataform.ICompiledGraph = {
      tables: [stagingTable, outputTable],
      operations: [],
      assertions: [assertion, outputAssertion],
      propertyGraphs: [],
      targets: [stagingTarget, outputTarget, assertionTarget, outputAssertionTarget],
    };

    const result = prune(graph, {
      tags: ["my_tag"],
      includeDependencies: true,
      includeAssertions: true,
    });

    expect(result.tables).deep.equals([stagingTable, outputTable]);
    expect(result.assertions).deep.equals([assertion, outputAssertion]);
    expect(result.targets).deep.equals([
      stagingTarget,
      outputTarget,
      assertionTarget,
      outputAssertionTarget,
    ]);
  });

  test("--actions=<graph_name> selects only the graph", () => {
    expect(asPlainObject(prune(makeCompiledGraph(), { actions: ["LibraryGraph"] }))).deep.equals(
      asPlainObject({
        tables: [],
        operations: [],
        assertions: [],
        propertyGraphs: [GRAPH_ACTION],
        targets: [GRAPH_TARGET],
      }),
    );
  });

  test("includeAssertions excludes assertions whose parent is not selected", () => {
    const otherTarget: dataform.ITarget = {
      database: "p",
      schema: "d",
      name: "other_table",
    };

    const assertionTarget: dataform.ITarget = {
      database: "p",
      schema: "d",
      name: "other_assertion",
    };

    const assertion: dataform.IAssertion = {
      target: assertionTarget,
      canonicalTarget: assertionTarget,
      parentAction: otherTarget,
      dependencyTargets: [otherTarget],
      query: "SELECT 1",
    };

    const graph = makeCompiledGraph();
    graph.assertions = [assertion];
    graph.targets = [...graph.targets, assertionTarget];

    const result = prune(graph, {
      actions: ["books"],
      includeAssertions: true,
    });

    expect(result.tables).deep.equals([TABLE_ACTION]);
    expect(result.assertions).deep.equals([]);
    expect(result.targets).deep.equals([TABLE_TARGET]);
  });

  test("includeAssertions excludes standalone assertions without parentAction", () => {
    const assertionTarget: dataform.ITarget = {
      database: "p",
      schema: "d",
      name: "standalone_assertion",
    };

    const assertion: dataform.IAssertion = {
      target: assertionTarget,
      canonicalTarget: assertionTarget,
      dependencyTargets: [TABLE_TARGET],
      query: "SELECT 1",
    };

    const graph = makeCompiledGraph();
    graph.assertions = [assertion];
    graph.targets = [...graph.targets, assertionTarget];

    const result = prune(graph, {
      actions: ["books"],
      includeAssertions: true,
    });

    expect(result.tables).deep.equals([TABLE_ACTION]);
    expect(result.assertions).deep.equals([]);
    expect(result.targets).deep.equals([TABLE_TARGET]);
  });

  test("--actions=<graph_name> with includeDependencies pulls in the ref target", () => {
    expect(
      asPlainObject(
        prune(makeCompiledGraph(), {
          actions: ["LibraryGraph"],
          includeDependencies: true,
        }),
      ),
    ).deep.equals(
      asPlainObject({
        tables: [TABLE_ACTION],
        operations: [],
        assertions: [],
        propertyGraphs: [GRAPH_ACTION],
        targets: [TABLE_TARGET, GRAPH_TARGET],
      }),
    );
  });

  test("--actions=<table_name> with includeDependents pulls in the graph", () => {
    expect(
      asPlainObject(
        prune(makeCompiledGraph(), {
          actions: ["books"],
          includeDependents: true,
        }),
      ),
    ).deep.equals(
      asPlainObject({
        tables: [TABLE_ACTION],
        operations: [],
        assertions: [],
        propertyGraphs: [GRAPH_ACTION],
        targets: [TABLE_TARGET, GRAPH_TARGET],
      }),
    );
  });

  test("--tags matches tagged tables and skips untagged property graphs", () => {
    expect(asPlainObject(prune(makeCompiledGraph(), { tags: ["daily"] }))).deep.equals(
      asPlainObject({
        tables: [TABLE_ACTION],
        operations: [],
        assertions: [],
        propertyGraphs: [],
        targets: [TABLE_TARGET],
      }),
    );
  });

  test("--tags matches tagged property graphs", () => {
    const compiledGraph: dataform.ICompiledGraph = {
      tables: [TABLE_ACTION],
      operations: [],
      assertions: [],
      propertyGraphs: [GRAPH_ACTION, TAGGED_GRAPH_ACTION],
      targets: [TABLE_TARGET, GRAPH_TARGET, TAGGED_GRAPH_TARGET],
    };
    expect(asPlainObject(prune(compiledGraph, { tags: ["nightly"] }))).deep.equals(
      asPlainObject({
        tables: [],
        operations: [],
        assertions: [],
        propertyGraphs: [TAGGED_GRAPH_ACTION],
        targets: [TAGGED_GRAPH_TARGET],
      }),
    );
  });

  test("--actions=<pattern> matches graph by readable target string", () => {
    expect(
      asPlainObject(prune(makeCompiledGraph(), { actions: ["p.d.LibraryGraph"] })),
    ).deep.equals(
      asPlainObject({
        tables: [],
        operations: [],
        assertions: [],
        propertyGraphs: [GRAPH_ACTION],
        targets: [GRAPH_TARGET],
      }),
    );
  });

  test("--actions=<wildcard> matches property graphs and keeps targets in sync", () => {
    const compiledGraph: dataform.ICompiledGraph = {
      tables: [TABLE_ACTION],
      operations: [],
      assertions: [],
      propertyGraphs: [GRAPH_ACTION, TAGGED_GRAPH_ACTION],
      targets: [TABLE_TARGET, GRAPH_TARGET, TAGGED_GRAPH_TARGET],
    };
    expect(asPlainObject(prune(compiledGraph, { actions: ["*Graph"] }))).deep.equals(
      asPlainObject({
        tables: [],
        operations: [],
        assertions: [],
        propertyGraphs: [GRAPH_ACTION, TAGGED_GRAPH_ACTION],
        targets: [GRAPH_TARGET, TAGGED_GRAPH_TARGET],
      }),
    );
  });

  const LAKEHOUSE_TARGET: dataform.ITarget = {
    database: "p",
    schema: "cat.ns",
    name: "orders",
    targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
  };
  const LAKEHOUSE_ACTION: dataform.ITable = {
    type: "table",
    enumType: dataform.TableType.TABLE,
    target: LAKEHOUSE_TARGET,
    canonicalTarget: LAKEHOUSE_TARGET,
    query: "select 1 as order_id",
    dependencyTargets: [],
  };
  const DOWNSTREAM_OF_LAKEHOUSE_TARGET: dataform.ITarget = {
    database: "p",
    schema: "d",
    name: "order_summary",
  };
  const DOWNSTREAM_OF_LAKEHOUSE_ACTION: dataform.ITable = {
    type: "table",
    enumType: dataform.TableType.TABLE,
    target: DOWNSTREAM_OF_LAKEHOUSE_TARGET,
    canonicalTarget: DOWNSTREAM_OF_LAKEHOUSE_TARGET,
    query: "select * from `p.cat.ns.orders`",
    dependencyTargets: [LAKEHOUSE_TARGET],
  };

  test("--actions matches 4-part Lakehouse target by database.catalog.namespace.name", () => {
    const compiledGraph: dataform.ICompiledGraph = {
      tables: [LAKEHOUSE_ACTION, DOWNSTREAM_OF_LAKEHOUSE_ACTION],
      operations: [],
      assertions: [],
      propertyGraphs: [],
      targets: [LAKEHOUSE_TARGET, DOWNSTREAM_OF_LAKEHOUSE_TARGET],
    };
    expect(asPlainObject(prune(compiledGraph, { actions: ["p.cat.ns.orders"] }))).deep.equals(
      asPlainObject({
        tables: [LAKEHOUSE_ACTION],
        operations: [],
        assertions: [],
        propertyGraphs: [],
        targets: [LAKEHOUSE_TARGET],
      }),
    );
  });

  test("--actions matches 4-part Lakehouse target by bare name and resolves includeDependents", () => {
    const compiledGraph: dataform.ICompiledGraph = {
      tables: [LAKEHOUSE_ACTION, DOWNSTREAM_OF_LAKEHOUSE_ACTION],
      operations: [],
      assertions: [],
      propertyGraphs: [],
      targets: [LAKEHOUSE_TARGET, DOWNSTREAM_OF_LAKEHOUSE_TARGET],
    };
    expect(
      asPlainObject(prune(compiledGraph, { actions: ["orders"], includeDependents: true })),
    ).deep.equals(asPlainObject(compiledGraph));
  });

  test("--actions with includeDependencies pulls in upstream 4-part Lakehouse table", () => {
    const compiledGraph: dataform.ICompiledGraph = {
      tables: [LAKEHOUSE_ACTION, DOWNSTREAM_OF_LAKEHOUSE_ACTION],
      operations: [],
      assertions: [],
      propertyGraphs: [],
      targets: [LAKEHOUSE_TARGET, DOWNSTREAM_OF_LAKEHOUSE_TARGET],
    };
    expect(
      asPlainObject(
        prune(compiledGraph, { actions: ["p.d.order_summary"], includeDependencies: true }),
      ),
    ).deep.equals(asPlainObject(compiledGraph));
  });

  suite("targets colliding under targetAsReadableString", () => {
    const DEP_TABLE_TARGET: dataform.ITarget = { database: "proj", schema: "b", name: "dep_table" };
    const DEP_ASSERT_TARGET: dataform.ITarget = {
      database: "proj",
      schema: "b",
      name: "dep_assert",
    };
    const COLLIDING_TABLE_TARGET: dataform.ITarget = { database: "proj", schema: "b", name: "c" };
    const COLLIDING_ASSERT_TARGET: dataform.ITarget = { schema: "proj", name: "b.c" };
    const AFTER_TABLE_TARGET: dataform.ITarget = {
      database: "proj",
      schema: "b",
      name: "after_table",
    };
    const AFTER_ASSERT_TARGET: dataform.ITarget = {
      database: "proj",
      schema: "b",
      name: "after_assert",
    };

    const DEP_TABLE: dataform.ITable = {
      type: "view",
      enumType: dataform.TableType.VIEW,
      target: DEP_TABLE_TARGET,
      canonicalTarget: DEP_TABLE_TARGET,
      query: "select 1",
      dependencyTargets: [],
    };
    const DEP_ASSERT: dataform.ITable = {
      type: "view",
      enumType: dataform.TableType.VIEW,
      target: DEP_ASSERT_TARGET,
      canonicalTarget: DEP_ASSERT_TARGET,
      query: "select 2",
      dependencyTargets: [],
    };
    const COLLIDING_TABLE: dataform.ITable = {
      type: "view",
      enumType: dataform.TableType.VIEW,
      target: COLLIDING_TABLE_TARGET,
      canonicalTarget: COLLIDING_TABLE_TARGET,
      query: "select 3",
      tags: ["tag_tbl"],
      dependencyTargets: [DEP_TABLE_TARGET],
    };
    const COLLIDING_ASSERT: dataform.IAssertion = {
      target: COLLIDING_ASSERT_TARGET,
      canonicalTarget: COLLIDING_ASSERT_TARGET,
      query: "select 4",
      tags: ["tag_ass"],
      dependencyTargets: [DEP_ASSERT_TARGET],
    };
    const AFTER_TABLE: dataform.ITable = {
      type: "view",
      enumType: dataform.TableType.VIEW,
      target: AFTER_TABLE_TARGET,
      canonicalTarget: AFTER_TABLE_TARGET,
      query: "select 5",
      dependencyTargets: [COLLIDING_TABLE_TARGET],
    };
    const AFTER_ASSERT: dataform.ITable = {
      type: "view",
      enumType: dataform.TableType.VIEW,
      target: AFTER_ASSERT_TARGET,
      canonicalTarget: AFTER_ASSERT_TARGET,
      query: "select 6",
      dependencyTargets: [COLLIDING_ASSERT_TARGET],
    };

    function makeCollidingGraph(): dataform.ICompiledGraph {
      return {
        tables: [DEP_TABLE, DEP_ASSERT, COLLIDING_TABLE, AFTER_TABLE, AFTER_ASSERT],
        operations: [],
        assertions: [COLLIDING_ASSERT],
        propertyGraphs: [],
        targets: [
          DEP_TABLE_TARGET,
          DEP_ASSERT_TARGET,
          COLLIDING_TABLE_TARGET,
          COLLIDING_ASSERT_TARGET,
          AFTER_TABLE_TARGET,
          AFTER_ASSERT_TARGET,
        ],
      };
    }

    test("unqualified --actions throws ambiguous error when another action shares its short name", () => {
      const otherC: dataform.ITable = {
        type: "view",
        enumType: dataform.TableType.VIEW,
        target: { schema: "proj.b", name: "c" },
        canonicalTarget: { schema: "proj.b", name: "c" },
        query: "select 7",
        dependencyTargets: [],
      };
      const graph: dataform.ICompiledGraph = {
        tables: [COLLIDING_TABLE, otherC],
        operations: [],
        assertions: [],
        propertyGraphs: [],
        targets: [COLLIDING_TABLE_TARGET, otherC.target],
      };
      expect(() => prune(graph, { actions: ["c"] })).to.throw(
        'Ambiguous Action name: c. Did you mean one of: proj.b.c ({ database: "proj", schema: "b", name: "c" }), proj.b.c ({ schema: "proj.b", name: "c" }).',
      );
    });

    test("unqualified --actions keeps plain readable names when candidates do not collide", () => {
      const firstC: dataform.ITable = {
        type: "view",
        enumType: dataform.TableType.VIEW,
        target: { database: "proj", schema: "s1", name: "c" },
        canonicalTarget: { database: "proj", schema: "s1", name: "c" },
        query: "select 1",
        dependencyTargets: [],
      };
      const secondC: dataform.ITable = {
        type: "view",
        enumType: dataform.TableType.VIEW,
        target: { database: "proj", schema: "s2", name: "c" },
        canonicalTarget: { database: "proj", schema: "s2", name: "c" },
        query: "select 2",
        dependencyTargets: [],
      };
      const graph: dataform.ICompiledGraph = {
        tables: [firstC, secondC],
        operations: [],
        assertions: [],
        propertyGraphs: [],
        targets: [firstC.target, secondC.target],
      };
      expect(() => prune(graph, { actions: ["c"] })).to.throw(
        "Ambiguous Action name: c. Did you mean one of: proj.s1.c, proj.s2.c.",
      );
    });

    test("dotted --actions selects all matching actions and walks all of their dependencies", () => {
      expect(
        asPlainObject(
          prune(makeCollidingGraph(), {
            actions: ["proj.b.c"],
            includeDependencies: true,
          }),
        ),
      ).deep.equals(
        asPlainObject({
          tables: [DEP_TABLE, DEP_ASSERT, COLLIDING_TABLE],
          operations: [],
          assertions: [COLLIDING_ASSERT],
          propertyGraphs: [],
          targets: [
            DEP_TABLE_TARGET,
            DEP_ASSERT_TARGET,
            COLLIDING_TABLE_TARGET,
            COLLIDING_ASSERT_TARGET,
          ],
        }),
      );
    });

    test("dotted --actions with includeDependents walks dependents of all matching actions", () => {
      expect(
        asPlainObject(
          prune(makeCollidingGraph(), {
            actions: ["proj.b.c"],
            includeDependents: true,
          }),
        ),
      ).deep.equals(
        asPlainObject({
          tables: [COLLIDING_TABLE, AFTER_TABLE, AFTER_ASSERT],
          operations: [],
          assertions: [COLLIDING_ASSERT],
          propertyGraphs: [],
          targets: [
            COLLIDING_TABLE_TARGET,
            COLLIDING_ASSERT_TARGET,
            AFTER_TABLE_TARGET,
            AFTER_ASSERT_TARGET,
          ],
        }),
      );
    });

    test("--tags selects only the tagged colliding action and walks only its dependencies", () => {
      expect(
        asPlainObject(
          prune(makeCollidingGraph(), {
            tags: ["tag_tbl"],
            includeDependencies: true,
          }),
        ),
      ).deep.equals(
        asPlainObject({
          tables: [DEP_TABLE, COLLIDING_TABLE],
          operations: [],
          assertions: [],
          propertyGraphs: [],
          targets: [DEP_TABLE_TARGET, COLLIDING_TABLE_TARGET],
        }),
      );
    });

    test("--tags with includeDependents walks only dependents of the tagged colliding action", () => {
      expect(
        asPlainObject(
          prune(makeCollidingGraph(), {
            tags: ["tag_tbl"],
            includeDependents: true,
          }),
        ),
      ).deep.equals(
        asPlainObject({
          tables: [COLLIDING_TABLE, AFTER_TABLE],
          operations: [],
          assertions: [],
          propertyGraphs: [],
          targets: [COLLIDING_TABLE_TARGET, AFTER_TABLE_TARGET],
        }),
      );
    });

    test("unqualified wildcard matches actual target.name without ambiguity and skips dotted names", () => {
      const otherC: dataform.ITable = {
        type: "view",
        enumType: dataform.TableType.VIEW,
        target: { schema: "proj.b", name: "c" },
        canonicalTarget: { schema: "proj.b", name: "c" },
        query: "select 7",
        dependencyTargets: [],
      };
      const graph: dataform.ICompiledGraph = {
        tables: [COLLIDING_TABLE, otherC],
        operations: [],
        assertions: [COLLIDING_ASSERT],
        propertyGraphs: [],
        targets: [COLLIDING_TABLE_TARGET, otherC.target, COLLIDING_ASSERT_TARGET],
      };

      // "c*" matches target.name === "c" on both tables without throwing ambiguity, and does not
      // match COLLIDING_ASSERT whose target.name is "b.c" (even though its readable string ends in ".c").
      expect(asPlainObject(prune(graph, { actions: ["c*"] }))).deep.equals(
        asPlainObject({
          tables: [COLLIDING_TABLE, otherC],
          operations: [],
          assertions: [],
          propertyGraphs: [],
          targets: [COLLIDING_TABLE_TARGET, otherC.target],
        }),
      );

      // "*c" matches all three because "c" and "b.c" both end in "c".
      expect(asPlainObject(prune(graph, { actions: ["*c"] }))).deep.equals(
        asPlainObject({
          tables: [COLLIDING_TABLE, otherC],
          operations: [],
          assertions: [COLLIDING_ASSERT],
          propertyGraphs: [],
          targets: [COLLIDING_TABLE_TARGET, otherC.target, COLLIDING_ASSERT_TARGET],
        }),
      );
    });

    test("qualified wildcard selects all colliding targets and walks all of their dependencies and dependents", () => {
      expect(
        asPlainObject(
          prune(makeCollidingGraph(), {
            actions: ["*.b.c"],
            includeDependencies: true,
          }),
        ),
      ).deep.equals(
        asPlainObject({
          tables: [DEP_TABLE, DEP_ASSERT, COLLIDING_TABLE],
          operations: [],
          assertions: [COLLIDING_ASSERT],
          propertyGraphs: [],
          targets: [
            DEP_TABLE_TARGET,
            DEP_ASSERT_TARGET,
            COLLIDING_TABLE_TARGET,
            COLLIDING_ASSERT_TARGET,
          ],
        }),
      );

      expect(
        asPlainObject(
          prune(makeCollidingGraph(), {
            actions: ["proj.**c"],
            includeDependents: true,
          }),
        ),
      ).deep.equals(
        asPlainObject({
          tables: [COLLIDING_TABLE, AFTER_TABLE, AFTER_ASSERT],
          operations: [],
          assertions: [COLLIDING_ASSERT],
          propertyGraphs: [],
          targets: [
            COLLIDING_TABLE_TARGET,
            COLLIDING_ASSERT_TARGET,
            AFTER_TABLE_TARGET,
            AFTER_ASSERT_TARGET,
          ],
        }),
      );
    });

    test("overlapping wildcard, exact and tag selectors do not duplicate actions or targets", () => {
      expect(
        asPlainObject(
          prune(makeCollidingGraph(), {
            actions: ["*", "proj.b.c", "*table"],
            tags: ["tag_tbl", "tag_ass"],
          }),
        ),
      ).deep.equals(asPlainObject(makeCollidingGraph()));
    });

    test("literal '*' in a target name does not wildcard-expand during dependency or dependent walks", () => {
      const starTarget: dataform.ITarget = { schema: "s", name: "op*" };
      const unrelatedTarget: dataform.ITarget = { schema: "s", name: "op_unrelated" };
      const consumerTarget: dataform.ITarget = { schema: "s", name: "consumer" };
      const starOp: dataform.IOperation = {
        target: starTarget,
        canonicalTarget: starTarget,
        queries: ["select 1"],
        dependencyTargets: [],
      };
      const unrelatedOp: dataform.IOperation = {
        target: unrelatedTarget,
        canonicalTarget: unrelatedTarget,
        queries: ["select 2"],
        dependencyTargets: [],
      };
      const consumerOp: dataform.IOperation = {
        target: consumerTarget,
        canonicalTarget: consumerTarget,
        queries: ["select 3"],
        dependencyTargets: [starTarget],
      };
      const graph: dataform.ICompiledGraph = {
        tables: [],
        operations: [starOp, unrelatedOp, consumerOp],
        assertions: [],
        propertyGraphs: [],
        targets: [starTarget, unrelatedTarget, consumerTarget],
      };

      expect(
        asPlainObject(prune(graph, { actions: ["consumer"], includeDependencies: true })),
      ).deep.equals(
        asPlainObject({
          tables: [],
          operations: [starOp, consumerOp],
          assertions: [],
          propertyGraphs: [],
          targets: [starTarget, consumerTarget],
        }),
      );

      expect(
        asPlainObject(prune(graph, { actions: ["op_unrelated"], includeDependents: true })),
      ).deep.equals(
        asPlainObject({
          tables: [],
          operations: [unrelatedOp],
          assertions: [],
          propertyGraphs: [],
          targets: [unrelatedTarget],
        }),
      );
    });
  });

  suite("filter", () => {
    const table = (name: string, tags: string[], dependencies: string[] = []): dataform.ITable => ({
      type: "table",
      target: { database: "p", schema: "d", name },
      tags,
      dependencyTargets: dependencies.map((dependency) => ({
        database: "p",
        schema: "d",
        name: dependency,
      })),
    });
    // only_c <- ab_child; the others are independent.
    const graph = (): dataform.ICompiledGraph => ({
      tables: [
        table("only_a", ["A"]),
        table("a_and_b", ["A", "B"]),
        table("only_c", ["C"]),
        table("ab_child", ["A", "B"], ["only_c"]),
        table("untagged", []),
      ],
    });
    const names = (pruned: dataform.ICompiledGraph) =>
      pruned.tables.map((t) => t.target.name).sort();

    test("selects the actions matching the filter", () => {
      expect(names(prune(graph(), { filter: "tags:A AND tags:B" }))).deep.equals([
        "a_and_b",
        "ab_child",
      ]);
      expect(names(prune(graph(), { filter: "NOT tags:A" }))).deep.equals(["only_c", "untagged"]);
    });

    test("a filter that matches nothing selects nothing, not everything", () => {
      const pruned = prune(graph(), { filter: "tags:nope" });
      expect(pruned.tables).deep.equals([]);
      expect(pruned.operations).deep.equals([]);
      expect(pruned.assertions).deep.equals([]);
    });

    test("--include-deps expands after filtering, so it can re-add excluded actions", () => {
      expect(
        names(prune(graph(), { filter: "tags:A AND NOT tags:C", includeDependencies: true })),
      ).deep.equals(["a_and_b", "ab_child", "only_a", "only_c"]);
    });

    test("--include-dependents expands after filtering", () => {
      expect(names(prune(graph(), { filter: "tags:C", includeDependents: true }))).deep.equals([
        "ab_child",
        "only_c",
      ]);
    });

    test("can't be combined with actions or tags", () => {
      expect(() => prune(graph(), { filter: "tags:A", tags: ["B"] })).throws(
        "can't be combined with actions or tags",
      );
      expect(() => prune(graph(), { filter: "tags:A", actions: ["only_a"] })).throws(
        "can't be combined with actions or tags",
      );
    });

    test("matches tagged property graphs", () => {
      const compiledGraph: dataform.ICompiledGraph = {
        tables: [TABLE_ACTION],
        propertyGraphs: [GRAPH_ACTION, TAGGED_GRAPH_ACTION],
      };
      const pruned = prune(compiledGraph, { filter: "tags:nightly" });
      expect(pruned.tables).deep.equals([]);
      expect(pruned.propertyGraphs.map((g) => g.target.name)).deep.equals([
        TAGGED_GRAPH_TARGET.name,
      ]);
    });
  });

  suite("action aliases", () => {
    const ordersTarget: dataform.ITarget = {
      database: "p",
      schema: "d_sfx",
      name: "dev_very_long_orders",
    };
    const lakehouseTarget: dataform.ITarget = {
      database: "p",
      schema: "cat.ns",
      name: "lh_events",
      targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
    };
    const opTarget: dataform.ITarget = { database: "p", schema: "d_sfx", name: "dev_load_op" };
    const assertTarget: dataform.ITarget = {
      database: "p",
      schema: "d_sfx",
      name: "dev_orders_assert",
    };
    const declTarget: dataform.ITarget = { database: "p", schema: "ext", name: "raw_source" };

    const ordersTable: dataform.ITable = {
      type: "table",
      enumType: dataform.TableType.TABLE,
      target: ordersTarget,
      canonicalTarget: { database: "p", schema: "d", name: "very_long_orders" },
      alias: "ord",
      query: "select 1",
      dependencyTargets: [opTarget],
    };
    const lakehouseTable: dataform.ITable = {
      type: "table",
      enumType: dataform.TableType.TABLE,
      target: lakehouseTarget,
      canonicalTarget: lakehouseTarget,
      alias: "ev",
      query: "select 1",
      dependencyTargets: [],
    };
    const loadOp: dataform.IOperation = {
      target: opTarget,
      canonicalTarget: { database: "p", schema: "d", name: "load_op" },
      alias: "load",
      queries: ["select 1"],
      dependencyTargets: [],
    };
    const ordersAssert: dataform.IAssertion = {
      target: assertTarget,
      canonicalTarget: { database: "p", schema: "d", name: "orders_assert" },
      alias: "ord_check",
      query: "select 1",
      dependencyTargets: [ordersTarget],
    };
    const rawDecl: dataform.IDeclaration = {
      target: declTarget,
      canonicalTarget: declTarget,
      alias: "raw",
    };

    const makeAliasGraph = (): dataform.ICompiledGraph => ({
      tables: [ordersTable, lakehouseTable],
      operations: [loadOp],
      assertions: [ordersAssert],
      declarations: [rawDecl],
      propertyGraphs: [],
      targets: [ordersTarget, lakehouseTarget, opTarget, assertTarget],
    });

    test("selects tables, operations, and assertions by unqualified alias with deps/dependents", () => {
      expect(
        asPlainObject(
          prune(makeAliasGraph(), {
            actions: ["ord"],
            includeDependencies: true,
            includeDependents: true,
          }),
        ),
      ).deep.equals(
        asPlainObject({
          tables: [ordersTable],
          operations: [loadOp],
          assertions: [ordersAssert],
          declarations: [rawDecl],
          propertyGraphs: [],
          targets: [ordersTarget, opTarget, assertTarget],
        }),
      );

      expect(
        asPlainObject(prune(makeAliasGraph(), { actions: ["load", "ord_check"] })),
      ).deep.equals(
        asPlainObject({
          tables: [],
          operations: [loadOp],
          assertions: [ordersAssert],
          declarations: [rawDecl],
          propertyGraphs: [],
          targets: [opTarget, assertTarget],
        }),
      );
    });

    test("deduplicates when both alias and real name are passed and matches bare wildcards", () => {
      expect(
        prune(makeAliasGraph(), { actions: ["ord", "dev_very_long_orders"] }).tables.map(
          (t) => t.target.name,
        ),
      ).deep.equals(["dev_very_long_orders"]);

      const wildcardResult = prune(makeAliasGraph(), { actions: ["ord*"] });
      expect(wildcardResult.tables.map((t) => t.target.name)).deep.equals(["dev_very_long_orders"]);
      expect(wildcardResult.assertions.map((a) => a.target.name)).deep.equals([
        "dev_orders_assert",
      ]);
    });

    test("dotted wildcards match only real full targets, not aliases", () => {
      const noAliasMatch = prune(makeAliasGraph(), { actions: ["p.d_sfx.ord*"] });
      expect(noAliasMatch.tables).deep.equals([]);
      expect(noAliasMatch.assertions).deep.equals([]);

      const realTargetMatch = prune(makeAliasGraph(), { actions: ["p.d_sfx.*"] });
      expect(realTargetMatch.tables.map((t) => t.target.name)).deep.equals([
        "dev_very_long_orders",
      ]);
      expect(realTargetMatch.operations.map((o) => o.target.name)).deep.equals(["dev_load_op"]);
      expect(realTargetMatch.assertions.map((a) => a.target.name)).deep.equals([
        "dev_orders_assert",
      ]);
    });

    test("rejects qualified alias selectors for selectable actions and ignores non-pruned aliases", () => {
      const expectedOrdError =
        'Action alias "ord" cannot be qualified with a project, dataset, or catalog/namespace. Reference it using "ord" directly.';
      expect(() => prune(makeAliasGraph(), { actions: ["p.d_sfx.ord"] })).to.throw(
        expectedOrdError,
      );
      expect(() => prune(makeAliasGraph(), { actions: ["d_sfx.ord"] })).to.throw(expectedOrdError);
      expect(() => prune(makeAliasGraph(), { actions: ["p.cat.ns.ev"] })).to.throw(
        'Action alias "ev" cannot be qualified with a project, dataset, or catalog/namespace. Reference it using "ev" directly.',
      );

      // Aliases on non-pruned actions (e.g. declarations) are ignored, matching their real names.
      for (const selector of ["raw", "p.ext.raw"]) {
        const declSelected = prune(makeAliasGraph(), { actions: [selector] });
        expect(declSelected.tables).deep.equals([]);
        expect(declSelected.operations).deep.equals([]);
        expect(declSelected.assertions).deep.equals([]);
      }
    });

    test("reports ambiguity when an alias matches another action's finalized name", () => {
      const tableA: dataform.ITable = {
        type: "table",
        enumType: dataform.TableType.TABLE,
        target: { database: "p", schema: "d", name: "dev_a" },
        canonicalTarget: { database: "p", schema: "d", name: "a" },
        alias: "dev_b",
        query: "select 1",
        dependencyTargets: [],
      };
      const tableB: dataform.ITable = {
        type: "table",
        enumType: dataform.TableType.TABLE,
        target: { database: "p", schema: "d", name: "dev_b" },
        canonicalTarget: { database: "p", schema: "d", name: "b" },
        query: "select 2",
        dependencyTargets: [],
      };
      const graph: dataform.ICompiledGraph = {
        tables: [tableA, tableB],
        operations: [],
        assertions: [],
        propertyGraphs: [],
        targets: [tableA.target, tableB.target],
      };

      expect(() => prune(graph, { actions: ["dev_b"] })).to.throw(
        "Ambiguous Action name: dev_b. Did you mean one of: p.d.dev_a (alias: dev_b), p.d.dev_b.",
      );
      expect(prune(graph, { actions: ["p.d.dev_b"] }).tables.map((t) => t.target.name)).deep.equals(
        ["dev_b"],
      );
    });

    test("does not report self-ambiguity when an action's finalized name equals its own alias", () => {
      const tableA: dataform.ITable = {
        type: "table",
        enumType: dataform.TableType.TABLE,
        target: { database: "p", schema: "d", name: "dev_a" },
        canonicalTarget: { database: "p", schema: "d", name: "a" },
        alias: "dev_a",
        query: "select 1",
        dependencyTargets: [],
      };
      const graph: dataform.ICompiledGraph = {
        tables: [tableA],
        operations: [],
        assertions: [],
        propertyGraphs: [],
        targets: [tableA.target],
      };

      expect(prune(graph, { actions: ["dev_a"] }).tables.map((t) => t.target.name)).deep.equals([
        "dev_a",
      ]);
      expect(prune(graph, { actions: ["p.d.dev_a"] }).tables.map((t) => t.target.name)).deep.equals(
        ["dev_a"],
      );
    });
  });
});
