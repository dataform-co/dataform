import { Structs } from "df/common/protos/structs";
import { quoteIdentifierPath } from "df/core/compilation_sql";
import { IActionContext, ITableContext, JitContext, Resolvable } from "df/core/contextables";
import { targetStringifier } from "df/core/targets";
import {
  ambiguousActionNameMsg,
  qualifiedAliasErrorMsg,
  resolvableAsTarget,
  ResolvableMap,
  stringifyResolvable,
  toResolvable,
} from "df/core/utils";
import { dataform, google } from "df/protos/ts";

function canonicalTargetValue(target: dataform.ITarget): string {
  return `${target.database}.${target.schema}.${target.name}`;
}

function targetIdentityKey(target: dataform.ITarget): string {
  return targetStringifier.stringify({
    database: target.database || "",
    schema: target.schema || "",
    name: target.name || "",
  });
}

/** Generate SQL action JiT context. */
export class SqlActionJitContext implements JitContext<IActionContext> {
  public readonly data: { [k: string]: any } | undefined;
  public readonly executionData: dataform.IRunningExecutionData;

  private readonly target: dataform.ITarget;
  private readonly resolvableMap: ResolvableMap<string>;
  private readonly aliasMap: Map<string, string>;

  constructor(
    public readonly adapter: dataform.DbAdapter,
    public readonly request: dataform.IJitCompilationRequest,
  ) {
    this.target = request.target;
    const dependencies = request.dependencies;
    const resolvables = [this.target, ...dependencies];
    this.resolvableMap = new ResolvableMap(
      resolvables.map((dep) => ({
        actionTarget: dep,
        value: canonicalTargetValue(dep),
      })),
    );
    const allowedTargets = new Map(
      resolvables.map((dep) => [targetIdentityKey(dep), canonicalTargetValue(dep)] as const),
    );
    this.aliasMap = new Map();
    for (const entry of request.targetAliases || []) {
      if (entry.alias && entry.target) {
        const targetValue = allowedTargets.get(targetIdentityKey(entry.target));
        if (targetValue !== undefined) {
          this.aliasMap.set(entry.alias, targetValue);
        }
      }
    }
    this.data = Structs.toObject(request.jitData);
    this.executionData = request.executionData;
  }

  public self(): string {
    return this.resolve(this.target);
  }

  public name(): string {
    return this.target.name;
  }

  public ref(ref: Resolvable | string[], ...rest: string[]): string {
    return this.resolve(ref, ...rest);
  }

  public resolve(ref: Resolvable | string[], ...rest: string[]): string {
    ref = toResolvable(ref, rest);
    const refTarget = resolvableAsTarget(ref);
    const isQualified = Boolean(refTarget.database || refTarget.schema);
    const nameCandidates = this.resolvableMap.find(refTarget);
    const aliasValue = refTarget.name ? this.aliasMap.get(refTarget.name) : undefined;

    if (isQualified) {
      if (nameCandidates.length === 0 && aliasValue !== undefined) {
        throw new Error(qualifiedAliasErrorMsg(refTarget.name));
      }
      if (nameCandidates.length > 1) {
        throw new Error(ambiguousActionNameMsg(refTarget, nameCandidates));
      }
      return this.resolveReference(
        stringifyResolvable(ref),
        nameCandidates.length > 0 ? nameCandidates[0] : undefined,
      );
    }

    const candidates =
      aliasValue !== undefined && !nameCandidates.includes(aliasValue)
        ? [...nameCandidates, aliasValue]
        : nameCandidates;

    if (candidates.length > 1) {
      throw new Error(ambiguousActionNameMsg(refTarget, candidates));
    }

    return this.resolveReference(
      stringifyResolvable(ref),
      candidates.length > 0 ? candidates[0] : undefined,
    );
  }

  public schema(): string {
    return this.target.schema;
  }

  public database(): string {
    return this.target.database;
  }

  public when(cond: boolean, trueCase: string, falseCase?: string) {
    return cond ? trueCase : falseCase || "";
  }

  private resolveReference(name: string, resolvedName?: string): string {
    if (!!resolvedName) {
      return quoteIdentifierPath(resolvedName);
    }
    throw new Error(
      `Undeclared dependency referenced: ${name}.\n` +
        "JiT action must have its dependencies declared explicitly.",
    );
  }
}

/** JiT context for table and view actions. */
export class TableJitContext extends SqlActionJitContext implements JitContext<ITableContext> {
  constructor(adapter: dataform.DbAdapter, request: dataform.IJitCompilationRequest) {
    super(adapter, request);
  }

  public incremental(): boolean {
    return false;
  }
}

/** JiT context for incremental table actions. */
export class IncrementalTableJitContext extends TableJitContext {
  constructor(
    adapter: dataform.DbAdapter,
    request: dataform.IJitCompilationRequest,
    private readonly isIncrementalContext: boolean,
  ) {
    super(adapter, request);
  }

  public incremental(): boolean {
    return this.isIncrementalContext;
  }
}
