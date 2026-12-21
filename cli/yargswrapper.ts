import yargs from "yargs";

import { printError } from "df/cli/console";

export interface ICli {
  commands: ICommandBase[];
}

export interface ICommandBase {
  format: string;
  description: string;
  positionalOptions: Array<INamedOption<yargs.PositionalOptions, any>>;
  options: Array<INamedOption<yargs.Options, any>>;
  check?: Array<(argv: yargs.Arguments<any>) => void>;
  processFn: (argv: yargs.Arguments<any>) => Promise<number>;
}

export interface ICommand<TArgs> extends ICommandBase {
  positionalOptions: Array<INamedOption<yargs.PositionalOptions, TArgs>>;
  options: Array<INamedOption<yargs.Options, TArgs>>;
  check?: Array<(argv: yargs.Arguments<TArgs>) => void>;
  processFn: (argv: yargs.Arguments<TArgs>) => Promise<number>;
}

export interface INamedOption<TOption, TArgs> {
  name: string;
  option: TOption;
  check?: (args: yargs.Arguments<TArgs>) => void;
  // Documentation-only metadata used to generate cli/README.md. It is not passed to yargs.
  docs?: IOptionDocs;
}

export interface IOptionDocs {
  // The default shown in cli/README.md, as markdown, when the effective default is computed at
  // runtime rather than declared in `option.default`.
  default?: string;
  // Marks a positional argument as required in cli/README.md when it is validated at runtime
  // (e.g. in a `check`) rather than by yargs.
  required?: boolean;
}

export function createYargsCli(cli: ICli) {
  const yargsInstance = setupYargs(cli.commands, process.argv.slice(2))
    .strict()
    .recommendCommands()
    .fail(async (msg: string, err: any) => {
      if (!!err && err.name === "VMError" && err.message.includes("Cannot find module")) {
        printError("Could not find NPM dependencies. Have you run 'dataform install'?");
      } else {
        const message = err?.message ? err.message.split("\n")[0] : msg;
        printError(`Dataform encountered an error: ${message}`);
        if (err?.stack) {
          printError(err.stack);
        }
      }
      process.exit(1);
    });

  const parsed = yargsInstance.parse();
  if (parsed instanceof Promise) {
    // Running a command returns a promise (command handlers are async). Errors are reported by
    // .fail() above; don't leave the rejected promise unhandled.
    parsed.catch((): undefined => undefined);
  } else if (!parsed._[0]) {
    yargsInstance.showHelp();
  }
  return yargsInstance;
}

export function setupYargs(commands: ICommandBase[], args: string[]) {
  let yargsChain = yargs(args).scriptName("dataform").wrap(null);
  for (const command of commands) {
    yargsChain = yargsChain.command(
      command.format,
      command.description,
      (yargsChainer: yargs.Argv) => buildCommand(yargsChainer, command),
      async (argv: any) => {
        const exitCode = await command.processFn(argv);
        process.exit(exitCode);
      },
    );
  }
  return yargsChain;
}

function buildCommand(yargsChain: yargs.Argv, command: ICommandBase) {
  const checks: Array<(args: yargs.Arguments<any>) => void> = [];

  if (command.check) {
    checks.push(...command.check);
  }

  for (const positionalOption of command.positionalOptions) {
    yargsChain = yargsChain.positional(positionalOption.name, positionalOption.option);
    if (positionalOption.check) {
      checks.push(positionalOption.check);
    }
  }
  for (const option of command.options) {
    yargsChain = yargsChain.option(option.name, option.option);
    if (option.check) {
      checks.push(option.check);
    }
  }
  yargsChain = yargsChain.check((argv) => {
    checks.forEach((check) => check(argv));
    return true;
  });
  return yargsChain;
}
