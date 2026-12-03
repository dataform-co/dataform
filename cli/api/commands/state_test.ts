import { expect } from "chai";
import { anything, instance, mock, when } from "ts-mockito";

import { state } from "df/cli/api/commands/state";
import { IDbAdapter } from "df/cli/api/dbadapters";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";

suite("state", () => {
  test("preserves existing objects of all types including UNKNOWN and filters out null", async () => {
    const tTable = { database: "p", schema: "ds", name: "tbl" };
    const tMv = { database: "p", schema: "ds", name: "mv" };
    const tExternal = { database: "p", schema: "ds", name: "ext" };
    const tSnapshot = { database: "p", schema: "ds", name: "snap" };
    const tUnknown = { database: "p", schema: "ds", name: "unk" };
    const tMissing = { database: "p", schema: "ds", name: "missing" };

    const metadataByName = new Map<string, dataform.ITableMetadata | null>([
      [
        "tbl",
        dataform.TableMetadata.create({ target: tTable, type: dataform.TableMetadata.Type.TABLE }),
      ],
      [
        "mv",
        dataform.TableMetadata.create({
          target: tMv,
          type: dataform.TableMetadata.Type.MATERIALIZED_VIEW,
        }),
      ],
      [
        "ext",
        dataform.TableMetadata.create({
          target: tExternal,
          type: dataform.TableMetadata.Type.EXTERNAL,
        }),
      ],
      [
        "snap",
        dataform.TableMetadata.create({
          target: tSnapshot,
          type: dataform.TableMetadata.Type.SNAPSHOT,
        }),
      ],
      [
        "unk",
        dataform.TableMetadata.create({
          target: tUnknown,
          type: dataform.TableMetadata.Type.UNKNOWN,
          bigquery: { rawType: "FUTURE_TYPE" },
        }),
      ],
      ["missing", null],
    ]);

    const mockAdapter = mock<IDbAdapter>();
    when(mockAdapter.table(anything())).thenCall(async (target: dataform.ITarget) =>
      metadataByName.get(target.name),
    );

    const warehouseState = await state(instance(mockAdapter), [
      tTable,
      tMv,
      tExternal,
      tSnapshot,
      tUnknown,
      tMissing,
    ]);

    expect(warehouseState.tables.map((t) => [t.target.name, t.type])).to.deep.equal([
      ["tbl", dataform.TableMetadata.Type.TABLE],
      ["mv", dataform.TableMetadata.Type.MATERIALIZED_VIEW],
      ["ext", dataform.TableMetadata.Type.EXTERNAL],
      ["snap", dataform.TableMetadata.Type.SNAPSHOT],
      ["unk", dataform.TableMetadata.Type.UNKNOWN],
    ]);
  });
});
