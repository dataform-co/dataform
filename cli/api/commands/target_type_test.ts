import { expect } from "chai";

import { decideTargetCleanup, targetTypeOf, typeLabel } from "df/cli/api/commands/target_type";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";

const Type = dataform.TableMetadata.Type;

suite("target_type", () => {
  const target: dataform.ITarget = { database: "proj", schema: "ds", name: "model" };

  suite("targetTypeOf", () => {
    test("maps table, incremental, view, and materialized view actions", () => {
      expect(targetTypeOf({ type: "table", tableType: "table" })).to.equal(Type.TABLE);
      expect(targetTypeOf({ type: "table", tableType: "incremental" })).to.equal(Type.TABLE);
      expect(targetTypeOf({ type: "table", tableType: "view" })).to.equal(Type.VIEW);
      expect(targetTypeOf({ type: "table", tableType: "view", materialized: false })).to.equal(
        Type.VIEW,
      );
      expect(targetTypeOf({ type: "table", tableType: "view", materialized: true })).to.equal(
        Type.MATERIALIZED_VIEW,
      );
    });

    test("returns undefined for non-table actions and unrecognized tableType", () => {
      expect(targetTypeOf({ type: "operation" })).to.equal(undefined);
      expect(targetTypeOf({ type: "assertion" })).to.equal(undefined);
      expect(targetTypeOf({ type: "propertyGraph" })).to.equal(undefined);
      expect(targetTypeOf({ type: "table", tableType: "someTableType" })).to.equal(undefined);
      expect(targetTypeOf({ type: "table" })).to.equal(undefined);
    });
  });

  suite("typeLabel", () => {
    test("formats all known types and unrecognized rawType", () => {
      expect(typeLabel(Type.TABLE)).to.equal("table");
      expect(typeLabel(Type.VIEW)).to.equal("view");
      expect(typeLabel(Type.MATERIALIZED_VIEW)).to.equal("materialized view");
      expect(typeLabel(Type.EXTERNAL)).to.equal("external table");
      expect(typeLabel(Type.SNAPSHOT)).to.equal("table snapshot");
      expect(typeLabel(Type.UNKNOWN, "BIGLAKE_TABLE")).to.equal('object of type "BIGLAKE_TABLE"');
      expect(typeLabel(Type.UNKNOWN)).to.equal("unknown object type");
    });
  });

  suite("decideTargetCleanup", () => {
    const replaceableTypes = [Type.TABLE, Type.VIEW, Type.MATERIALIZED_VIEW];

    for (const wanted of replaceableTypes) {
      test(`proceeds when no object exists (wanted=${Type[wanted]})`, () => {
        expect(decideTargetCleanup({ target, wanted, existing: null })).to.deep.equal({
          kind: "proceed",
        });
        expect(decideTargetCleanup({ target, wanted, existing: undefined })).to.deep.equal({
          kind: "proceed",
        });
      });

      test(`proceeds when existing type matches wanted (${Type[wanted]})`, () => {
        expect(
          decideTargetCleanup({
            target,
            wanted,
            existing: { target, type: wanted },
          }),
        ).to.deep.equal({ kind: "proceed" });
      });
    }

    const conflictingPairs: Array<[dataform.TableMetadata.Type, dataform.TableMetadata.Type]> = [
      [Type.TABLE, Type.VIEW],
      [Type.TABLE, Type.MATERIALIZED_VIEW],
      [Type.VIEW, Type.TABLE],
      [Type.VIEW, Type.MATERIALIZED_VIEW],
      [Type.MATERIALIZED_VIEW, Type.TABLE],
      [Type.MATERIALIZED_VIEW, Type.VIEW],
    ];

    for (const [existingType, wanted] of conflictingPairs) {
      test(`deletes existing ${Type[existingType]} when creating ${Type[wanted]}`, () => {
        expect(
          decideTargetCleanup({
            target,
            wanted,
            existing: { target, type: existingType },
          }),
        ).to.deep.equal({ kind: "delete", existingType });
      });
    }

    const unsupportedCases: Array<{
      label: string;
      existing: dataform.ITableMetadata;
      expectedSubstring: string;
    }> = [
      {
        label: "EXTERNAL",
        existing: { target, type: Type.EXTERNAL, bigquery: { rawType: "EXTERNAL" } },
        expectedSubstring: "external table",
      },
      {
        label: "SNAPSHOT",
        existing: { target, type: Type.SNAPSHOT, bigquery: { rawType: "SNAPSHOT" } },
        expectedSubstring: "table snapshot",
      },
      {
        label: "UNKNOWN with rawType",
        existing: { target, type: Type.UNKNOWN, bigquery: { rawType: "NEW_BQ_TYPE" } },
        expectedSubstring: 'object of type "NEW_BQ_TYPE"',
      },
      {
        label: "UNKNOWN without rawType",
        existing: { target, type: Type.UNKNOWN },
        expectedSubstring: "unknown object type",
      },
    ];

    for (const { label, existing, expectedSubstring } of unsupportedCases) {
      for (const wanted of replaceableTypes) {
        test(`fails loudly when ${label} exists and creating ${Type[wanted]}`, () => {
          const decision = decideTargetCleanup({ target, wanted, existing });
          expect(decision.kind).to.equal("fail");
          if (decision.kind === "fail") {
            expect(decision.message).to.include("proj.ds.model");
            expect(decision.message).to.include(expectedSubstring);
            expect(decision.message).to.include("Nothing was deleted.");
          }
        });
      }
    }

    test("fails without deleting when plannedType matches wanted (stale incremental plan)", () => {
      const decision = decideTargetCleanup({
        target,
        wanted: Type.TABLE,
        existing: { target, type: Type.MATERIALIZED_VIEW },
        plannedType: Type.TABLE,
      });
      expect(decision.kind).to.equal("fail");
      if (decision.kind === "fail") {
        expect(decision.message).to.include("proj.ds.model");
        expect(decision.message).to.include("materialized view");
        expect(decision.message).to.include("out of date");
        expect(decision.message).to.include("Nothing was deleted.");
      }
    });

    test("allows delete when plannedType was a different type (e.g. VIEW -> incremental)", () => {
      expect(
        decideTargetCleanup({
          target,
          wanted: Type.TABLE,
          existing: { target, type: Type.MATERIALIZED_VIEW },
          plannedType: Type.VIEW,
        }),
      ).to.deep.equal({ kind: "delete", existingType: Type.MATERIALIZED_VIEW });
    });
  });
});
