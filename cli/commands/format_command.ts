import * as fs from "fs";
import * as glob from "glob";
import * as path from "path";
import yargs from "yargs";

import {
  actionsOption,
  assertProjectDirExists,
  IActionsArgs,
  IProjectDirArgs,
  nonEmptySelector,
  projectDirOption,
  splitCommas,
} from "df/cli/common_options";
import { printError, printFormatFilesResult, printSuccess } from "df/cli/console";
import { ICommand, INamedOption } from "df/cli/yargswrapper";
import { getRealPath, isRealPathContained } from "df/common/vm/path_utils";
import { formatFile } from "df/sqlx/format";

const normalizeLineEndings = (text: string) => text.replace(/\r\n/g, "\n");

export interface IFormatArgs extends IProjectDirArgs, IActionsArgs {
  ignoreJsFiles: boolean;
  check: boolean;
}

// Files formatted when --actions isn't set, with the extensions depending on --ignore-js-files.
const defaultFormatGlob = (extensions: string) => `{definitions,includes}/**/${extensions}`;

// Shares the --actions flag name with `run`, but here it takes file globs, not action names.
const formatFilesOption: INamedOption<yargs.Options, IFormatArgs> = {
  name: actionsOption.name,
  option: {
    describe:
      "Glob patterns of files to format, relative to the project directory (comma-separated or " +
      "repeatable).",
    type: "array",
    coerce: splitCommas,
  },
  docs: { default: `\`${defaultFormatGlob("*.{js,sqlx}")}\`` },
  check: nonEmptySelector(actionsOption.name, "file pattern", "format the default files"),
};

const fmtIgnoreJsOption: INamedOption<yargs.Options, IFormatArgs> = {
  name: "ignore-js-files",
  option: {
    describe: "If set, only formats .sqlx files (skips .js files).",
    type: "boolean",
    default: false,
  },
};

const checkOption: INamedOption<yargs.Options, IFormatArgs> = {
  name: "check",
  option: {
    describe: "Checks whether files are already formatted correctly, without modifying them.",
    type: "boolean",
    default: false,
  },
};

export const formatCommand: ICommand<IFormatArgs> = {
  format: `format [${projectDirOption.name}]`,
  description: "Format the dataform project's files.",
  positionalOptions: [projectDirOption],
  options: [formatFilesOption, fmtIgnoreJsOption, checkOption],
  check: [assertProjectDirExists],
  processFn: async (argv) => {
    const extensions = argv.ignoreJsFiles ? "*.sqlx" : "*.{js,sqlx}";
    let actions = [defaultFormatGlob(extensions)];
    if (argv.actions && argv.actions.length > 0) {
      actions = argv.actions;
    }
    const filenames = actions
      .map((action: string) =>
        glob.sync(action, {
          cwd: argv.projectDir,
          // Treat "\" as a path separator only on Windows; on POSIX it remains a glob escape.
          windowsPathsNoEscape: process.platform === "win32",
        }),
      )
      .flat();

    const isCheckMode = argv.check;
    const realProjectRoot = getRealPath(argv.projectDir);
    const results: Array<{
      filename: string;
      err?: Error;
      needsFormatting?: boolean;
    }> = await Promise.all(
      filenames.map(async (filename: string) => {
        try {
          const filePath = path.resolve(argv.projectDir, filename);
          // Symbolic links and ".." patterns must not reach files outside the project.
          if (!isRealPathContained(fs.realpathSync(filePath), realProjectRoot)) {
            throw new Error(`Refusing to format file outside project directory: "${filename}"`);
          }
          if (isCheckMode) {
            // In check mode, we don't modify files, just check if they need formatting
            const fileContent = fs.readFileSync(filePath).toString();
            const formattedContent = await formatFile(filePath, {
              overwriteFile: false,
            });
            return {
              filename,
              needsFormatting:
                normalizeLineEndings(fileContent) !== normalizeLineEndings(formattedContent),
            };
          } else {
            // Normal formatting mode
            await formatFile(filePath, {
              overwriteFile: true,
            });
            return {
              filename,
            };
          }
        } catch (e) {
          return {
            filename,
            err: e,
          };
        }
      }),
    );

    printFormatFilesResult(results);

    // Return error code if there are any formatting errors
    const failedFormatResults = results.filter((result) => !!result.err);
    if (failedFormatResults.length > 0) {
      printError(`${failedFormatResults.length} file(s) failed to format.`);
      return 1;
    }

    // In check mode, return an error code if any files need formatting
    if (isCheckMode) {
      const filesNeedingFormatting = results.filter((result) => result.needsFormatting);
      if (filesNeedingFormatting.length > 0) {
        printError(
          `${filesNeedingFormatting.length} file(s) would be reformatted. Run the format command without --check to update.`,
        );
        return 1;
      }
      printSuccess("All files are formatted correctly!");
    }

    return 0;
  },
};
