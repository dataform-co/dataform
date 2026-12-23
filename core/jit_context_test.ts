import { expect } from "chai";

import {
  IncrementalTableJitContext,
  SqlActionJitContext,
  TableJitContext,
} from "df/core/jit_context";
import { dataform, google } from "df/protos/ts";
import { suite, test } from "df/testing";

suite("jit_context", () => {
  suite("SqlActionJitContext", () => {
    const adapter = {} as dataform.DbAdapter;
    const jitData = google.protobuf.Struct.create({
      fields: {
        key: google.protobuf.Value.create({
          structValue: google.protobuf.Struct.create({
            fields: {
              number: google.protobuf.Value.create({ numberValue: 123 }),
              string: google.protobuf.Value.create({ stringValue: "value" }),
              boolean: google.protobuf.Value.create({ boolValue: true }),
              struct: google.protobuf.Value.create({
                structValue: google.protobuf.Struct.create({
                  fields: {
                    nestedKey: google.protobuf.Value.create({ stringValue: "nestedValue" }),
                  },
                }),
              }),
              list: google.protobuf.Value.create({
                listValue: google.protobuf.ListValue.create({
                  values: [
                    google.protobuf.Value.create({ stringValue: "a" }),
                    google.protobuf.Value.create({ stringValue: "b" }),
                    google.protobuf.Value.create({ stringValue: "c" }),
                  ],
                }),
              }),
              null: google.protobuf.Value.create({
                nullValue: google.protobuf.NullValue.NULL_VALUE,
              }),
              undef: google.protobuf.Value.create({
                nullValue: google.protobuf.NullValue.NULL_VALUE,
              }),
            },
          }),
        }),
      },
    });
    const request = dataform.JitCompilationRequest.create({
      target: dataform.Target.create({
        database: "db",
        schema: "schema",
        name: "name",
      }),
      dependencies: [
        dataform.Target.create({
          database: "db",
          schema: "schema",
          name: "dep",
        }),
      ],
      filePaths: [],
      jitData,
    });
    const withoutDependenciesRequest = dataform.JitCompilationRequest.create({
      target: dataform.Target.create({
        database: "db",
        schema: "schema",
        name: "name",
      }),
      dependencies: [],
      filePaths: [],
    });

    test("resolve by name only", () => {
      const context = new SqlActionJitContext(adapter, request);
      expect(context.resolve("dep")).to.equal("`db.schema.dep`");
    });

    test("resolve by schema and name", () => {
      const context = new SqlActionJitContext(adapter, request);
      expect(context.resolve(["schema", "dep"])).to.equal("`db.schema.dep`");
    });

    test("resolve by database, schema and name", () => {
      const context = new SqlActionJitContext(adapter, request);
      expect(context.resolve(["db", "schema", "dep"])).to.equal("`db.schema.dep`");
    });

    test("resolve throws for undeclared dependency", () => {
      const context = new SqlActionJitContext(adapter, withoutDependenciesRequest);
      expect(() => context.resolve("dep")).to.throw("Undeclared dependency referenced: dep");
    });

    test("ref", () => {
      const context = new SqlActionJitContext(adapter, request);
      expect(context.ref("dep")).to.equal("`db.schema.dep`");
    });

    test("ref escapes backticks and backslashes in the dependency target", () => {
      const context = new SqlActionJitContext(
        adapter,
        dataform.JitCompilationRequest.create({
          target: request.target,
          dependencies: [
            dataform.Target.create({ database: "db", schema: "schema", name: "de`p\\" }),
          ],
          filePaths: [],
        }),
      );
      expect(context.ref("de`p\\")).to.equal("`db.schema.de\\`p\\\\`");
    });

    test("self", () => {
      const context = new SqlActionJitContext(adapter, withoutDependenciesRequest);
      expect(context.self()).to.equal("`db.schema.name`");
    });

    test("name", () => {
      const context = new SqlActionJitContext(adapter, withoutDependenciesRequest);
      expect(context.name()).to.equal("name");
    });

    test("schema", () => {
      const context = new SqlActionJitContext(adapter, withoutDependenciesRequest);
      expect(context.schema()).to.equal("schema");
    });

    test("database", () => {
      const context = new SqlActionJitContext(adapter, withoutDependenciesRequest);
      expect(context.database()).to.equal("db");
    });

    test("ref and resolve support unqualified target aliases and reject qualified aliases", () => {
      const aliasedRequest = dataform.JitCompilationRequest.create({
        target: dataform.Target.create({
          database: "db",
          schema: "schema",
          name: "dev_self_tbl",
        }),
        dependencies: [
          dataform.Target.create({
            database: "ext_db",
            schema: "ext_schema",
            name: "very_long_dep",
          }),
          dataform.Target.create({
            database: "db",
            schema: "schema",
            name: "dev_other",
          }),
        ],
        targetAliases: [
          dataform.TargetAlias.create({
            target: { database: "db", schema: "schema", name: "dev_self_tbl" },
            alias: "self_alias",
          }),
          dataform.TargetAlias.create({
            target: { database: "ext_db", schema: "ext_schema", name: "very_long_dep" },
            alias: "dep_alias",
          }),
          dataform.TargetAlias.create({
            target: { database: "ext_db", schema: "ext_schema", name: "very_long_dep" },
            alias: "dev_other",
          }),
        ],
        filePaths: [],
      });
      const context = new SqlActionJitContext(adapter, aliasedRequest);
      expect(context.ref("dep_alias")).to.equal("`ext_db.ext_schema.very_long_dep`");
      expect(context.resolve("self_alias")).to.equal("`db.schema.dev_self_tbl`");
      expect(() => context.ref("ext_schema", "dep_alias")).to.throw(
        'Action alias "dep_alias" cannot be qualified with a project, dataset, or catalog/namespace. Reference it using "dep_alias" directly.',
      );
      expect(() => context.ref("unknown_alias")).to.throw(
        "Undeclared dependency referenced: unknown_alias",
      );
      expect(() => context.ref("dev_other")).to.throw("Ambiguous Action name: dev_other");
    });

    test("ignores targetAliases for undeclared targets even when caller passes unfiltered list", () => {
      const context = new SqlActionJitContext(
        adapter,
        dataform.JitCompilationRequest.create({
          target: { database: "db", schema: "schema", name: "self_tbl" },
          dependencies: [{ database: "db", schema: "schema", name: "declared_dep" }],
          targetAliases: [
            {
              target: { database: "db", schema: "schema", name: "undeclared_dep" },
              alias: "undeclared_alias",
            },
            {
              target: { database: "db", schema: "schema", name: "undeclared_dep" },
              alias: "declared_dep",
            },
          ],
          filePaths: [],
        }),
      );
      expect(() => context.ref("undeclared_alias")).to.throw(
        "Undeclared dependency referenced: undeclared_alias",
      );
      expect(() => context.ref("schema", "undeclared_alias")).to.throw(
        "Undeclared dependency referenced",
      );
      expect(context.ref("declared_dep")).to.equal("`db.schema.declared_dep`");
    });

    test("matches targetAliases when database differs only by undefined vs empty string", () => {
      const context = new SqlActionJitContext(adapter, {
        target: { schema: "schema", name: "self_tbl" },
        // Plain object leaves `database` as `undefined`.
        dependencies: [{ schema: "schema", name: "dep" }],
        targetAliases: [
          {
            // `Target.create()` populates unset proto3 string fields with `""` via its prototype.
            target: dataform.Target.create({ schema: "schema", name: "dep" }),
            alias: "dep_alias",
          },
        ],
      });
      expect(context.ref("dep_alias")).to.equal(context.ref("dep"));
    });

    test("self resolves via qualified target even when a dependency alias or other-schema name matches", () => {
      const context = new SqlActionJitContext(
        adapter,
        dataform.JitCompilationRequest.create({
          target: { database: "db", schema: "schema", name: "dev_self_tbl" },
          dependencies: [
            { database: "db", schema: "schema", name: "dep" },
            { database: "db", schema: "other_schema", name: "dev_self_tbl" },
          ],
          targetAliases: [
            {
              target: { database: "db", schema: "schema", name: "dep" },
              alias: "dev_self_tbl",
            },
          ],
          filePaths: [],
        }),
      );
      expect(context.self()).to.equal("`db.schema.dev_self_tbl`");

      const lakehouseContext = new SqlActionJitContext(
        adapter,
        dataform.JitCompilationRequest.create({
          target: {
            database: "db",
            schema: "cat.ns",
            name: "tbl",
            targetType: dataform.TargetType.TARGET_TYPE_LAKEHOUSE,
          },
          dependencies: [{ database: "db", schema: "schema", name: "dep" }],
          targetAliases: [
            {
              target: { database: "db", schema: "schema", name: "dep" },
              alias: "tbl",
            },
          ],
          filePaths: [],
        }),
      );
      expect(lakehouseContext.self()).to.equal("`db.cat.ns.tbl`");
    });

    test("ref and resolve support mixed project/schema and database/dataset keys and reject conflicts", () => {
      const context = new SqlActionJitContext(
        adapter,
        dataform.JitCompilationRequest.create({
          target: { database: "db", schema: "schema", name: "self_tbl" },
          dependencies: [
            { database: "proj_a", schema: "ds_1", name: "shared" },
            { database: "proj_a", schema: "ds_2", name: "shared" },
            { database: "proj_b", schema: "ds_1", name: "shared" },
          ],
          filePaths: [],
        }),
      );
      expect(context.ref({ project: "proj_a", schema: "ds_1", name: "shared" })).to.equal(
        "`proj_a.ds_1.shared`",
      );
      expect(context.resolve({ database: "proj_b", dataset: "ds_1", name: "shared" })).to.equal(
        "`proj_b.ds_1.shared`",
      );
      expect(() => context.ref({ project: "proj_a", database: "proj_b", name: "shared" })).to.throw(
        "'database' is a legacy alias for 'project'; cannot specify both at the same time. " +
          "It's recommended to use 'project'.",
      );
      expect(() => context.resolve({ dataset: "ds_1", schema: "ds_2", name: "shared" })).to.throw(
        "'schema' is a legacy alias for 'dataset'; cannot specify both at the same time. " +
          "It's recommended to use 'dataset'.",
      );
    });

    test("data", () => {
      const context = new SqlActionJitContext(adapter, request);
      expect(context.data).to.deep.equal({
        key: {
          number: 123,
          string: "value",
          boolean: true,
          struct: {
            nestedKey: "nestedValue",
          },
          list: ["a", "b", "c"],
          null: null,
          undef: null,
        },
      });
    });
  });

  suite("TableJitContext", () => {
    const adapter = {} as dataform.DbAdapter;
    const request = dataform.JitCompilationRequest.create({
      target: dataform.Target.create({
        database: "db",
        schema: "schema",
        name: "name",
      }),
    });

    test("when", () => {
      const context = new TableJitContext(adapter, request);
      expect(context.when(true, "true", "false")).to.equal("true");
      expect(context.when(false, "true", "false")).to.equal("false");
      expect(context.when(false, "true")).to.equal("");
    });

    test("incremental", () => {
      const context = new TableJitContext(adapter, request);
      expect(context.incremental()).to.equal(false);
    });
  });

  suite("IncrementalTableJitContext", () => {
    const adapter = {} as dataform.DbAdapter;
    const request = dataform.JitCompilationRequest.create({
      target: dataform.Target.create({
        database: "db",
        schema: "schema",
        name: "name",
      }),
    });

    test("incremental", () => {
      let context = new IncrementalTableJitContext(adapter, request, true);
      expect(context.incremental()).to.equal(true);

      context = new IncrementalTableJitContext(adapter, request, false);
      expect(context.incremental()).to.equal(false);
    });
  });
});
