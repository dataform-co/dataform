import { dataform } from "df/protos/ts";

/**
 * Returns `path` (for example `project.dataset.table`) as a GoogleSQL quoted identifier.
 *
 * Backslashes and backticks are escaped so that a name cannot end the identifier early, and line
 * breaks are escaped because a quoted identifier cannot span lines. Valid BigQuery names contain
 * none of these characters, so their identifiers are unchanged.
 *
 * @internal
 */
export function quoteIdentifierPath(path: string): string {
  const escapedPath = path
    .replace(/\\/g, "\\\\")
    .replace(/`/g, "\\`")
    .replace(/\n/g, "\\n")
    .replace(/\r/g, "\\r");
  return `\`${escapedPath}\``;
}

const IDENTIFIER = "(?:`[^`]+`|[A-Za-z_][A-Za-z0-9_]*)";
// A column, or a field of a struct column, such as `info.id` or `` `info`.`id` ``. Captures the
// last part.
const COLUMN_PATH_REGEX = new RegExp(`^(?:${IDENTIFIER}\\s*\\.\\s*)*(${IDENTIFIER})$`);

/** The name BigQuery gives a selected column path: its last part, without backticks. */
function columnPathName(key: string): string | undefined {
  const match = key.trim().match(COLUMN_PATH_REGEX);
  return match ? match[1].replace(/^`(.*)`$/, "$1") : undefined;
}

export class CompilationSql {
  constructor(
    private readonly project: dataform.IProjectConfig,
    private readonly dataformCoreVersion: string,
  ) {}

  public resolveTarget(target: dataform.ITarget) {
    const database = target.database || this.project.defaultDatabase;
    const schema = target.schema || this.project.defaultSchema;
    return quoteIdentifierPath(
      database ? `${database}.${schema}.${target.name}` : `${schema}.${target.name}`,
    );
  }

  public sqlString(stringContents: string) {
    // Escape backslashes first (so the escapes added below are not doubled), then single quotes,
    // then line breaks, and wrap the result in single quotes. BigQuery single-quoted literals
    // cannot span lines; "\n" / "\r" escapes parse back to the original characters.
    return `'${stringContents
      .replace(/\\/g, "\\\\")
      .replace(/'/g, "\\'")
      .replace(/\n/g, "\\n")
      .replace(/\r/g, "\\r")}'`;
  }

  public indexAssertion(dataset: string, indexCols: string[]) {
    let selectedColumns = indexCols.join(", ");
    let groupBy = selectedColumns;
    const names = indexCols.map(columnPathName);
    if (names.every((name) => name !== undefined)) {
      // Collect every name before choosing aliases, so an alias can't take a later key's name.
      // Column names are case-insensitive in BigQuery.
      const usedNames = new Set<string>(["index_row_count"]);
      const clashes: boolean[] = [];
      for (const name of names) {
        clashes.push(usedNames.has(name.toLowerCase()));
        usedNames.add(name.toLowerCase());
      }
      if (clashes.some(Boolean)) {
        // The view can't have two columns with the same name, so alias the later of each clashing
        // pair. Group by position, since `GROUP BY index_row_count` would refer to the count.
        selectedColumns = indexCols
          .map((key, i) => {
            if (!clashes[i]) {
              return key;
            }
            let n = i + 1;
            while (usedNames.has(`unique_key_${n}`)) {
              n++;
            }
            usedNames.add(`unique_key_${n}`);
            return `${key} AS unique_key_${n}`;
          })
          .join(", ");
        groupBy = indexCols.map((_, i) => i + 1).join(", ");
      }
    }
    return `
SELECT
  *
FROM (
  SELECT
    ${selectedColumns},
    COUNT(1) AS index_row_count
  FROM ${dataset}
  GROUP BY ${groupBy}
  ) AS data
WHERE index_row_count > 1
`;
  }

  public rowConditionsAssertion(dataset: string, rowConditions: string[]) {
    return rowConditions
      .map((rowCondition: string) => {
        // A condition ending in a "--" or "#" line comment would comment out a closing parenthesis
        // on the same line, so close on a new line when the condition has a comment or spans lines.
        const closingParenthesis = /\n|--|#/.test(rowCondition) ? "\n)" : ")";
        return `
SELECT
  ${this.sqlString(rowCondition)} AS failing_row_condition,
  *
FROM ${dataset}
WHERE NOT (${rowCondition}${closingParenthesis}
`;
      })
      .join(`UNION ALL`);
  }
}
