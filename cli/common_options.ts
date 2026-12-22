import * as fs from "fs";
import parseDuration from "parse-duration";
import * as path from "path";
import yargs from "yargs";

import { CREDENTIALS_FILENAME } from "df/cli/api/commands/credentials";
import { parseFilter } from "df/cli/api/commands/filter";
import { DEFAULT_COMPILATION_TIMEOUT_MILLIS } from "df/cli/api/utils/constants";
import { actuallyResolve, assertPathExists } from "df/cli/util";
import { INamedOption } from "df/cli/yargswrapper";

export interface IProjectDirArgs {
  projectDir: string;
}

export const projectDirOption: INamedOption<yargs.PositionalOptions, IProjectDirArgs> = {
  name: "project-dir",
  option: {
    describe: "The Dataform project directory.",
    default: ".",
    coerce: actuallyResolve,
  },
};

export const assertProjectDirExists = (argv: yargs.Arguments<IProjectDirArgs>) => {
  assertPathExists(argv.projectDir);
  const dataformJsonPath = path.resolve(argv.projectDir, "dataform.json");
  const workflowSettingsYamlPath = path.resolve(argv.projectDir, "workflow_settings.yaml");
  if (!fs.existsSync(dataformJsonPath) && !fs.existsSync(workflowSettingsYamlPath)) {
    throw new Error(
      `${argv.projectDir} does not appear to be a dataform directory (missing workflow_settings.yaml file).`,
    );
  }
};

// Splits repeated and comma-separated values into a flat list, e.g.
// `--actions a,b --actions c` -> ["a", "b", "c"].
export const splitCommas = (raw: string[] | null) =>
  raw ? raw.map((value) => value.split(",")).flat() : [];

// Rejects a selector flag that is given but whose entries are all empty, e.g. `--actions`,
// `--actions ""`, `--actions ,` or `--actions $UNSET`. With no entries, the flag would otherwise
// act as if it were absent and select every action; with only empty entries, it would select
// nothing, or for `--tags` only actions tagged "".
// A list with at least one non-empty entry, such as `--tags a,`, is left as it is.
export const nonEmptySelector =
  (name: string, noun: string, everyAction = "select every action") =>
  (argv: yargs.Arguments) => {
    const value = argv[name];
    if (Array.isArray(value) && value.every((entry) => entry === "")) {
      throw new Error(
        `--${name} needs at least one ${noun}. To ${everyAction}, leave out --${name}.`,
      );
    }
  };

export interface IActionsArgs {
  actions?: string[];
}

export const actionsOption: INamedOption<yargs.Options, IActionsArgs> = {
  name: "actions",
  option: {
    describe:
      "Actions to run (comma-separated or repeatable). Each entry is an action name, an " +
      "unqualified action alias, or a fully-qualified database.schema.name (or 4-part " +
      "database.catalog.namespace.name) target, and may include '*' wildcards.",
    type: "array",
    coerce: splitCommas,
  },
  check: nonEmptySelector("actions", "action"),
};

export interface ICredentialsArgs extends IProjectDirArgs {
  credentials: string;
}

export const credentialsOption: INamedOption<yargs.Options, ICredentialsArgs> = {
  name: "credentials",
  option: {
    describe: "Path to the credentials JSON file to use.",
    type: "string",
    default: CREDENTIALS_FILENAME,
  },
  check: (argv: yargs.Arguments<ICredentialsArgs>) =>
    actuallyResolve(argv.projectDir, argv.credentials),
};

export interface IJsonOutputArgs {
  json: boolean;
}

export const jsonOutputOption: INamedOption<yargs.Options, IJsonOutputArgs> = {
  name: "json",
  option: {
    describe: "Outputs the result as JSON instead of human-readable text.",
    type: "boolean",
    default: false,
  },
};

export const coerceTimeout = (rawTimeoutString: string | null) =>
  rawTimeoutString ? parseDuration(rawTimeoutString) : null;

export interface ITimeoutArgs {
  timeout: number | null;
}

export const timeoutOption: INamedOption<yargs.Options, ITimeoutArgs> = {
  name: "timeout",
  option: {
    describe: "Duration to allow project compilation to complete, e.g. '1s', '10m'.",
    type: "string",
    default: null,
    coerce: coerceTimeout,
  },
  docs: { default: `\`'${DEFAULT_COMPILATION_TIMEOUT_MILLIS / 1000}s'\`` },
};

// It would be nice to use yargs' "implies" to implement this, but it doesn't work for some reason.
export const requiresSelection =
  (name: string, ...selectors: Array<{ name: string }>) =>
  (argv: yargs.Arguments) => {
    if (argv[name] && !selectors.some((selector) => argv[selector.name])) {
      const names = selectors.map((selector) => `--${selector.name}`);
      throw new Error(
        `The --${name} flag should only be supplied along with ${names.slice(0, -1).join(", ")} ` +
          `or ${names[names.length - 1]}.`,
      );
    }
  };

// Validates a --filter style option: a single, non-empty, parseable expression that isn't combined
// with the list selectors.
export const validFilter =
  (name: string, ...exclusive: Array<{ name: string }>) =>
  (argv: yargs.Arguments) => {
    const value = argv[name];
    if (value === undefined) {
      return;
    }
    if (Array.isArray(value)) {
      throw new Error(`--${name} can only be given once; combine conditions with AND or OR.`);
    }
    if (typeof value !== "string" || value.trim() === "") {
      throw new Error(
        `--${name} needs a filter expression. A filter starting with "-" must be written ` +
          `--${name}=-tags:x.`,
      );
    }
    const conflicting = exclusive.filter((option) => argv[option.name] !== undefined);
    if (conflicting.length > 0) {
      throw new Error(
        `--${name} cannot be combined with ${conflicting.map((o) => `--${o.name}`).join(" or ")}.`,
      );
    }
    parseFilter(value);
  };
