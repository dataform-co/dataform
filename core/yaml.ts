import { CORE_SCHEMA, loadAll, mergeTag, YAMLException } from "js-yaml";

export { YAMLException };

const YAML_LOAD_SCHEMA = CORE_SCHEMA.withTags(mergeTag);

/**
 * Parses a single YAML document using YAML 1.2 Core Schema with YAML merge keys (`<<`).
 *
 * Unlike `js-yaml` v5's `load()`, empty or comment-only input returns `undefined` instead of
 * throwing, preserving compatibility with empty Dataform YAML files (such as empty
 * `workflow_settings.yaml` or `.dp.yaml` files). Multi-document streams still throw
 * `YAMLException`.
 */
export function loadYaml(input: string): unknown {
  const documents = loadAll(input, { schema: YAML_LOAD_SCHEMA });
  if (documents.length === 0) {
    return undefined;
  }
  if (documents.length === 1) {
    return documents[0];
  }
  throw new YAMLException("expected a single document in the stream, but found more");
}
