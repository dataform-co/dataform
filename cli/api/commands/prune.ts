import { matchesFilter, parseFilter } from "df/cli/api/commands/filter";
import { targetIdentityKey } from "df/cli/api/utils/targets";
import { targetAsReadableString } from "df/core/targets";
import * as utils from "df/core/utils";
import { dataform } from "df/protos/ts";

type CompileAction =
  dataform.ITable | dataform.IOperation | dataform.IAssertion | dataform.IPropertyGraph;

function targetKey(target?: dataform.ITarget | null): string | undefined {
  return target ? targetIdentityKey(target) : undefined;
}

function formatTargetParts(target: dataform.ITarget): string {
  const parts = [
    target.database ? `database: "${target.database}"` : undefined,
    target.schema ? `schema: "${target.schema}"` : undefined,
    target.name ? `name: "${target.name}"` : undefined,
  ].filter(Boolean);
  return `{ ${parts.join(", ")} }`;
}

// The actions that selectors can select: all tables, operations, assertions and property graphs
// that have a target, each with its target key.
function keySelectableActions(
  compiledGraph: dataform.ICompiledGraph,
): Array<{ action: CompileAction; key: string }> {
  const allActions: CompileAction[] = [].concat(
    compiledGraph.tables || [],
    compiledGraph.operations || [],
    compiledGraph.assertions || [],
    compiledGraph.propertyGraphs || [],
  );
  const keyedActions: Array<{ action: CompileAction; key: string }> = [];
  allActions.forEach((action) => {
    const key = targetKey(action?.target);
    if (key !== undefined) {
      keyedActions.push({ action, key });
    }
  });
  return keyedActions;
}

function toMatchCandidate(action: CompileAction, key: string): utils.IMatchCandidate {
  const fullName = targetAsReadableString(action.target);
  return {
    fullName,
    shortName: action.target.name,
    key,
    disambiguatedName: `${fullName} (${formatTargetParts(action.target)})`,
  };
}

// Matches each --actions entry against every selectable action's target and alias. Returns the
// matched action keys for each entry, in order. Throws if an entry qualifies an alias.
function matchActionSelectors(
  keyedActions: Array<{ action: CompileAction; key: string }>,
  patterns: string[],
): string[][] {
  const fullNames = new Set<string>();
  const allAliases = new Set<string>();
  const candidates: utils.IMatchCandidate[] = [];
  keyedActions.forEach(({ action, key }) => {
    const candidate = toMatchCandidate(action, key);
    fullNames.add(candidate.fullName);
    candidates.push(candidate);
    const alias = "alias" in action ? action.alias : undefined;
    if (alias) {
      allAliases.add(alias);
      if (alias !== action.target.name) {
        candidates.push({
          shortName: alias,
          key,
          disambiguatedName: `${candidate.fullName} (alias: ${alias})`,
        });
      }
    }
  });
  return patterns.map((pattern) => {
    if (pattern.includes(".") && !pattern.includes("*") && !fullNames.has(pattern)) {
      const lastSegment = pattern.split(".").slice(-1)[0];
      if (allAliases.has(lastSegment)) {
        throw new Error(utils.qualifiedAliasErrorMsg(lastSegment));
      }
    }
    return utils.matchCandidatePatterns([pattern], candidates);
  });
}

export function prune(
  compiledGraph: dataform.ICompiledGraph,
  runConfig: dataform.IRunConfig,
): dataform.ICompiledGraph {
  (compiledGraph.tables || []).forEach(utils.setOrValidateTableEnumType);
  const { includedActionKeys, keyByAction } = computeIncludedActionKeys(compiledGraph, runConfig);
  const isActionIncluded = (action: CompileAction) => {
    const key = keyByAction.get(action);
    return key !== undefined && includedActionKeys.has(key);
  };
  const isTargetIncluded = (target?: dataform.ITarget | null) => {
    const key = targetKey(target);
    return key !== undefined && includedActionKeys.has(key);
  };
  return {
    ...compiledGraph,
    tables: (compiledGraph.tables || []).filter(isActionIncluded),
    assertions: (compiledGraph.assertions || []).filter(isActionIncluded),
    operations: (compiledGraph.operations || []).filter(isActionIncluded),
    propertyGraphs: compiledGraph.propertyGraphs?.filter(isActionIncluded),
    // `targets` is declarative output only (nothing downstream reads it), but
    // `compile` prints it, so it has to agree with the filtered action lists.
    targets: compiledGraph.targets?.filter(isTargetIncluded),
  };
}

function computeIncludedActionKeys(
  compiledGraph: dataform.ICompiledGraph,
  runConfig: dataform.IRunConfig,
): { includedActionKeys: Set<string>; keyByAction: Map<CompileAction, string> } {
  const keyedActions = keySelectableActions(compiledGraph);
  const allActionKeys = new Set<string>(keyedActions.map(({ key }) => key));
  const keyByAction = new Map<CompileAction, string>(
    keyedActions.map(({ action, key }) => [action, key]),
  );

  const hasActionSelector = runConfig.actions?.length > 0;
  const hasTagSelector = runConfig.tags?.length > 0;
  // A filter is a selector even when it matches nothing: it must never fall back to "all actions".
  const hasFilter = !!runConfig.filter;
  if (hasFilter && (hasActionSelector || hasTagSelector)) {
    // How a filter would combine with them (union or intersection) is left open for now.
    throw new Error("A filter can't be combined with actions or tags.");
  }

  // If no selectors, return all actions.
  if (!hasActionSelector && !hasTagSelector && !hasFilter) {
    return { includedActionKeys: allActionKeys, keyByAction };
  }

  const includedActionKeys = new Set<string>();

  // Add all actions included by action filters.
  if (hasActionSelector) {
    matchActionSelectors(keyedActions, runConfig.actions).forEach((matchedKeys) =>
      matchedKeys.forEach((actionKey) => includedActionKeys.add(actionKey)),
    );
  }

  if (hasFilter) {
    const filter = parseFilter(runConfig.filter);
    keyedActions.forEach(({ action, key }) => {
      if (matchesFilter(filter, action.tags || [])) {
        includedActionKeys.add(key);
      }
    });
  }

  // Determine actions selected with --tag option and update applicable actions
  if (hasTagSelector) {
    keyedActions.forEach(({ action, key }) => {
      if (action.tags?.some((tag) => runConfig.tags.includes(tag))) {
        includedActionKeys.add(key);
      }
    });
  }

  const dependencyKeysByActionKey = new Map<string, string[]>();
  const dependentKeysByActionKey = new Map<string, string[]>();
  if (runConfig.includeDependencies || runConfig.includeDependents) {
    keyedActions.forEach(({ action, key }) => {
      const dependencyKeys: string[] = [];
      (action.dependencyTargets || []).forEach((dependency) => {
        const dependencyKey = targetKey(dependency);
        if (dependencyKey !== undefined && allActionKeys.has(dependencyKey)) {
          dependencyKeys.push(dependencyKey);
          let dependents = dependentKeysByActionKey.get(dependencyKey);
          if (!dependents) {
            dependents = [];
            dependentKeysByActionKey.set(dependencyKey, dependents);
          }
          dependents.push(key);
        }
      });
      dependencyKeysByActionKey.set(key, dependencyKeys);
    });
  }

  // Compute all transitive dependencies.
  if (runConfig.includeDependencies) {
    const queue = [...includedActionKeys];
    while (queue.length > 0) {
      const actionKey = queue.pop();
      (dependencyKeysByActionKey.get(actionKey) || []).forEach((dependencyKey) => {
        if (!includedActionKeys.has(dependencyKey)) {
          queue.push(dependencyKey);
          includedActionKeys.add(dependencyKey);
        }
      });
    }
  }

  // Compute all transitive dependents.
  if (runConfig.includeDependents) {
    const queue = [...includedActionKeys];
    while (queue.length > 0) {
      const actionKey = queue.pop();
      (dependentKeysByActionKey.get(actionKey) || []).forEach((dependentKey) => {
        if (!includedActionKeys.has(dependentKey)) {
          queue.push(dependentKey);
          includedActionKeys.add(dependentKey);
        }
      });
    }
  }

  return { includedActionKeys, keyByAction };
}

/**
 * Returns the `actions` and `tags` entries of `runConfig` that select no action themselves, with
 * duplicates removed. `includeDependencies` and `includeDependents` are ignored: they only add
 * actions reached from entries that did match, so they can't change which entries matched none.
 */
export function findUnmatchedSelectors(
  compiledGraph: dataform.ICompiledGraph,
  runConfig: dataform.IRunConfig,
): { actions: string[]; tags: string[] } {
  const uniqueActions = [...new Set(runConfig.actions || [])];
  const uniqueTags = [...new Set(runConfig.tags || [])];
  if (uniqueActions.length === 0 && uniqueTags.length === 0) {
    return { actions: [], tags: [] };
  }
  const keyedActions = keySelectableActions(compiledGraph);
  let actions: string[] = [];
  if (uniqueActions.length > 0) {
    const matchedKeysByEntry = matchActionSelectors(keyedActions, uniqueActions);
    actions = uniqueActions.filter((_, i) => matchedKeysByEntry[i].length === 0);
  }
  let tags: string[] = [];
  if (uniqueTags.length > 0) {
    const allTags = new Set(keyedActions.flatMap(({ action }) => action.tags || []));
    tags = uniqueTags.filter((entry) => !allTags.has(entry));
  }
  return { actions, tags };
}
