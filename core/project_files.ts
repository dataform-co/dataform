import * as Path from "df/core/path";

declare const __webpack_require__: unknown;
declare const __non_webpack_require__: ModuleRequire;

export interface ModuleRequire {
  (id: string): any;
  resolve?: (id: string) => string;
}

// This side-steps webpack's require in favour of the real require.
export const nativeRequire: ModuleRequire =
  typeof __webpack_require__ === "function" ? __non_webpack_require__ : require;

export type ActionsConfigFileType = "sql" | "ipynb" | "yaml";

export interface ActionsConfigFileExports {
  sql: { query: string };
  ipynb: { asJson: Record<string, unknown> };
  yaml: { asJson: Record<string, unknown> };
}

function hasNodeModulesSegment(filePath: string): boolean {
  return Path.toPosixPath(filePath)
    .split("/")
    .some((segment) => segment.toLowerCase() === "node_modules");
}

export function resolveActionsConfigFilename(configFilename: string, configPath?: string): string {
  const normalized = Path.resolveProjectRelativePath(
    Path.dirName(configPath || ""),
    configFilename,
  );
  const locationSuffix = configPath ? ` in "${configPath}"` : "";
  if (!normalized) {
    throw new Error(
      `Action config filename "${configFilename}"${locationSuffix} resolves outside the project root.`,
    );
  }
  if (hasNodeModulesSegment(normalized)) {
    throw new Error(
      `Action config filename "${configFilename}"${locationSuffix} cannot reference files inside node_modules.`,
    );
  }
  return normalized;
}

export function requireActionsConfigFile<T extends ActionsConfigFileType>(
  resolvedFilename: string,
  session: { rootDir?: string } | undefined,
  fileType: T,
  requireFn: ModuleRequire = nativeRequire,
): ActionsConfigFileExports[T] {
  const normalizedFilename = resolveActionsConfigFilename(resolvedFilename);
  if (Path.fileExtension(normalizedFilename).toLowerCase() !== fileType) {
    throw new Error(
      `Action config filename "${normalizedFilename}" must use a .${fileType} extension.`,
    );
  }

  const rootDir = Path.toPosixPath(session?.rootDir || "");
  // When rootDir is non-empty, anchor to an absolute path so ModuleResolver resolves directly
  // against the project directory instead of checking node_modules first for root-level files.
  const requireTarget = rootDir
    ? Path.anchorToRoot(rootDir, normalizedFilename)
    : normalizedFilename;
  if (rootDir && !Path.startsWithPath(requireTarget, rootDir)) {
    throw new Error(
      `Action config filename "${normalizedFilename}" resolves outside the project root.`,
    );
  }

  try {
    let targetToRequire = requireTarget;
    if (typeof requireFn.resolve === "function") {
      const resolvedPath = requireFn.resolve(requireTarget);
      if (rootDir && !Path.startsWithPath(resolvedPath, rootDir)) {
        throw new Error(
          `Action config filename "${normalizedFilename}" resolves outside the project root.`,
        );
      }
      const relativeResolved = rootDir
        ? Path.relativePath(resolvedPath, rootDir)
        : Path.toPosixPath(resolvedPath);
      if (hasNodeModulesSegment(relativeResolved)) {
        throw new Error(
          `Action config filename "${normalizedFilename}" cannot reference files inside node_modules.`,
        );
      }
      if (Path.fileExtension(resolvedPath).toLowerCase() !== fileType) {
        throw new Error(
          `Action config filename "${normalizedFilename}" must use a .${fileType} extension.`,
        );
      }
      targetToRequire = resolvedPath;
    }
    return requireFn(targetToRequire);
  } catch (e) {
    // ModuleResolver errors originate from the host realm, so avoid cross-realm `instanceof Error`.
    const code = e && typeof e === "object" ? (e as NodeJS.ErrnoException).code : undefined;
    if (rootDir && code === "MODULE_NOT_FOUND") {
      throw Object.assign(new Error(`Cannot find module '${normalizedFilename}'`), {
        code: "MODULE_NOT_FOUND",
      });
    }
    throw e;
  }
}

export function requireProjectMarkdownFile(
  callerFile: string,
  relativeMdPath: string,
  rootDir: string,
  requireFn: ModuleRequire = nativeRequire,
): string {
  const callerDir = Path.dirName(callerFile);
  const projectRelativePath = Path.resolveProjectRelativePath(callerDir, relativeMdPath);
  if (!projectRelativePath) {
    throw new Error(
      `Cannot read "${relativeMdPath}": path resolves outside the project directory.`,
    );
  }

  const normalizedRootDir = Path.toPosixPath(rootDir || "");
  const requireTarget = normalizedRootDir
    ? Path.anchorToRoot(normalizedRootDir, projectRelativePath)
    : projectRelativePath;
  if (normalizedRootDir && !Path.startsWithPath(requireTarget, normalizedRootDir)) {
    throw new Error(
      `Cannot read "${relativeMdPath}": path resolves outside the project directory.`,
    );
  }

  if (Path.fileExtension(projectRelativePath).toLowerCase() !== "md") {
    throw new Error(`Cannot read "${relativeMdPath}": only .md files are supported.`);
  }

  let targetToRequire = requireTarget;
  if (typeof requireFn.resolve === "function") {
    let resolvedPath: string;
    try {
      resolvedPath = requireFn.resolve(requireTarget);
    } catch {
      throw new Error(`Cannot read "${relativeMdPath}": file not found.`);
    }
    if (normalizedRootDir && !Path.startsWithPath(resolvedPath, normalizedRootDir)) {
      throw new Error(
        `Cannot read "${relativeMdPath}": path resolves outside the project directory.`,
      );
    }
    if (Path.fileExtension(resolvedPath).toLowerCase() !== "md") {
      throw new Error(`Cannot read "${relativeMdPath}": only .md files are supported.`);
    }
    targetToRequire = resolvedPath;
  }

  let module: { contents?: unknown } | undefined;
  try {
    module = requireFn(targetToRequire);
  } catch {
    throw new Error(`Cannot read "${relativeMdPath}": file not found.`);
  }

  if (typeof module?.contents !== "string") {
    throw new Error(`Cannot read "${relativeMdPath}": only .md files are supported.`);
  }

  return module.contents;
}
