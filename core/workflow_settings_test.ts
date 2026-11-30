import { expect } from "chai";
import * as protobuf from "protobufjs";

import { workflowSettingsAsProjectConfig } from "df/core/workflow_settings";
import { dataform } from "df/protos/ts";
import { suite, test } from "df/testing";
import { loadDataformProtos } from "df/tools/docs/proto_extractor";

suite("workflowSettingsAsProjectConfig", () => {
  test("sets lineageEnabled when workflow settings enable lineage", () => {
    const workflowSettings = dataform.WorkflowSettings.create({
      lineage: { enabled: true },
    });

    const projectConfig = workflowSettingsAsProjectConfig(workflowSettings);

    expect(projectConfig.lineageEnabled).to.equal(true);
  });

  test("leaves lineageEnabled unset when workflow settings omit lineage", () => {
    const workflowSettings = dataform.WorkflowSettings.create({});

    const projectConfig = workflowSettingsAsProjectConfig(workflowSettings);

    expect(projectConfig.lineageEnabled).to.equal(null);
  });

  test("sets lineageEnabled to false when lineage.enabled is explicitly false", () => {
    const workflowSettings = dataform.WorkflowSettings.create({
      lineage: { enabled: false },
    });

    const projectConfig = workflowSettingsAsProjectConfig(workflowSettings);

    expect(projectConfig.lineageEnabled).to.equal(false);
  });

  test("maps defaultJobLabels when provided in workflow settings", () => {
    const workflowSettings = dataform.WorkflowSettings.create({
      defaultJobLabels: { env: "prod", cost_center: "123" },
    });

    const projectConfig = workflowSettingsAsProjectConfig(workflowSettings);

    expect(projectConfig.defaultJobLabels).to.deep.equal({ env: "prod", cost_center: "123" });
  });

  test("maps defaultLakehouseConfig to projectConfig.defaultLakehouseConfig", () => {
    const workflowSettings = dataform.WorkflowSettings.create({
      defaultLakehouseConfig: {
        catalog: "my_catalog",
        namespace: "my_namespace",
      },
    });

    const projectConfig = workflowSettingsAsProjectConfig(workflowSettings);

    expect(projectConfig.defaultLakehouseConfig).to.deep.equal({
      catalog: "my_catalog",
      namespace: "my_namespace",
    });
  });

  // configs.proto and core.proto each define these messages, so both definitions must stay
  // identical and workflowSettingsAsProjectConfig must copy every field.
  test("keeps WorkflowSettings.Default*Config identical to core.proto and maps every field", () => {
    const configsRoot = loadDataformProtos("protos", ["configs.proto"], { keepCase: true });
    const coreRoot = loadDataformProtos("protos", ["core.proto"], { keepCase: true });

    for (const tc of [
      { typeName: "DefaultIcebergConfig", settingsField: "defaultIcebergConfig" },
      { typeName: "DefaultLakehouseConfig", settingsField: "defaultLakehouseConfig" },
    ] as const) {
      const configsType = configsRoot.lookupType(`dataform.WorkflowSettings.${tc.typeName}`);
      const coreType = coreRoot.lookupType(`dataform.${tc.typeName}`);
      expect(configsType.toJSON(), tc.typeName).to.deep.equal(coreType.toJSON());

      const sample = Object.fromEntries(
        configsType.fieldsArray.map((field) => [
          protobuf.util.camelCase(field.name),
          `${field.name}_value`,
        ]),
      );
      expect(Object.keys(sample).length, tc.typeName).to.be.greaterThan(0);
      const projectConfig = workflowSettingsAsProjectConfig(
        dataform.WorkflowSettings.create({ [tc.settingsField]: sample }),
      );
      expect(projectConfig[tc.settingsField], tc.typeName).to.deep.equal(sample);
    }
  });
});
