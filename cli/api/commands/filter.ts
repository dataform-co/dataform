// A minimal subset of AIP-160 (https://google.aip.dev/160) for selecting actions by tag.
//
//   expression  : factor { WS "AND" WS factor }
//   factor      : term { WS "OR" WS term }        (OR binds tighter than AND, as in AIP-160)
//   term        : [ "NOT" WS | "-" ] simple
//   simple      : restriction | "(" expression ")"
//   restriction : "tags" [WS] ":" [WS] value
//   value       : TEXT | STRING
//
// STRING is double-quoted; its only escapes are \" and \\, and it may not contain "*". TEXT is a
// letter or underscore followed by letters, digits and underscores, other than the keywords AND, OR
// and NOT. (A value starting with a digit must be quoted, since AIP-160 leaves the type of an unquoted
// value to the service and some parsers, such as einride's, read 2024 as a number.)
// Anything else is rejected, so that it can be added later without changing the meaning of a
// filter that is accepted today. Parentheses may be nested at most MAX_NESTING levels deep.

export class FilterParseError extends Error {
  constructor(
    message: string,
    public readonly position: number,
  ) {
    super(`Invalid filter at position ${position + 1}: ${message}`);
  }
}

export const MAX_NESTING = 64;

export type FilterNode =
  | { kind: "and" | "or"; operands: FilterNode[] }
  | { kind: "not"; operand: FilterNode }
  | { kind: "hasTag"; tag: string };

type TokenKind = "ws" | "(" | ")" | ":" | "-" | "text" | "string";

interface IToken {
  kind: TokenKind;
  value: string;
  position: number;
}

const TEXT_CHAR = /[A-Za-z0-9_]/;

function tokenize(filter: string): IToken[] {
  const tokens: IToken[] = [];
  let i = 0;
  while (i < filter.length) {
    const start = i;
    const c = filter[i];
    if (/\s/.test(c)) {
      while (i < filter.length && /\s/.test(filter[i])) {
        i++;
      }
      tokens.push({ kind: "ws", value: " ", position: start });
    } else if (c === "(" || c === ")" || c === ":" || c === "-") {
      tokens.push({ kind: c, value: c, position: start });
      i++;
    } else if (c === '"') {
      let value = "";
      i++;
      while (i < filter.length && filter[i] !== '"') {
        if (filter[i] === "\\") {
          const next = filter[i + 1];
          if (next !== '"' && next !== "\\") {
            throw new FilterParseError('only \\" and \\\\ escapes are supported', i);
          }
          value += next;
          i += 2;
        } else if (filter[i] === "*") {
          // AIP-160 reserves a leading/trailing "*" in strings for prefix/suffix matching.
          throw new FilterParseError("'*' is not supported in tag values", i);
        } else {
          value += filter[i++];
        }
      }
      if (i >= filter.length) {
        throw new FilterParseError("unterminated string", start);
      }
      i++;
      tokens.push({ kind: "string", value, position: start });
    } else if (TEXT_CHAR.test(c)) {
      while (i < filter.length && TEXT_CHAR.test(filter[i])) {
        i++;
      }
      tokens.push({ kind: "text", value: filter.slice(start, i), position: start });
    } else {
      throw new FilterParseError(unexpectedCharacterMessage(c), start);
    }
  }
  return tokens;
}

function unexpectedCharacterMessage(c: string): string {
  if (c === "*") {
    return "'*' is not supported in tag values";
  }
  if (c === "'") {
    return 'single quotes are not supported; use double quotes, e.g. tags:"daily-run"';
  }
  if ("=<>!".includes(c)) {
    return `unexpected '${c}'; comparison operators are not supported, only tags:<tag>`;
  }
  if (c === ".") {
    return (
      "unexpected '.'; only the top-level field 'tags' is supported, and tag values containing '.' " +
      "must be double-quoted"
    );
  }
  return `unexpected '${c}'; tag values containing it must be double-quoted`;
}

export function parseFilter(filter: string): FilterNode {
  const tokens = tokenize(filter);
  let p = 0;
  const peek = () => tokens[p];
  const skipWs = () => {
    while (peek()?.kind === "ws") {
      p++;
    }
  };
  const endPosition = filter.length;
  let nesting = 0;

  // Binary keywords must have whitespace on both sides, as in the AIP-160 EBNF.
  function binaryKeyword(keyword: "AND" | "OR"): boolean {
    if (peek()?.kind === "text" && peek().value === keyword) {
      throw new FilterParseError(`${keyword} must be preceded by whitespace`, peek().position);
    }
    if (peek()?.kind !== "ws") {
      return false;
    }
    const next = tokens[p + 1];
    if (next?.kind !== "text" || next.value !== keyword) {
      return false;
    }
    if (!tokens[p + 2] || tokens[p + 2].kind === ")") {
      throw new FilterParseError(
        `expected a condition after ${keyword}`,
        tokens[p + 2]?.position ?? endPosition,
      );
    }
    if (tokens[p + 2].kind !== "ws") {
      throw new FilterParseError(`${keyword} must be followed by whitespace`, next.position);
    }
    p += 3;
    return true;
  }

  // AND and OR chains are kept flat, so that evaluating a long chain doesn't recurse deeply.
  function expression(): FilterNode {
    const operands = [factor()];
    while (binaryKeyword("AND")) {
      operands.push(factor());
    }
    return operands.length === 1 ? operands[0] : { kind: "and", operands };
  }

  function factor(): FilterNode {
    const operands = [term()];
    while (binaryKeyword("OR")) {
      operands.push(term());
    }
    return operands.length === 1 ? operands[0] : { kind: "or", operands };
  }

  function term(): FilterNode {
    skipWs();
    const token = peek();
    if (token?.kind === "text" && token.value === "NOT") {
      p++;
      if (!peek() || peek().kind === ")") {
        throw new FilterParseError(
          "expected a condition after NOT",
          peek()?.position ?? endPosition,
        );
      }
      if (peek().kind !== "ws") {
        throw new FilterParseError("NOT must be followed by whitespace", token.position);
      }
      skipWs();
      return { kind: "not", operand: simple() };
    }
    if (token?.kind === "-") {
      p++;
      return { kind: "not", operand: simple() };
    }
    return simple();
  }

  function simple(): FilterNode {
    const token = peek();
    if (!token || token.kind === "ws") {
      throw new FilterParseError("expected tags:<tag> or '('", token?.position ?? endPosition);
    }
    if (token.kind === "(") {
      if (++nesting > MAX_NESTING) {
        throw new FilterParseError(
          `parentheses can be nested at most ${MAX_NESTING} levels deep`,
          token.position,
        );
      }
      p++;
      const node = expression();
      nesting--;
      skipWs();
      if (peek()?.kind !== ")") {
        throw peek()
          ? unexpectedAfterCondition(peek())
          : new FilterParseError("expected ')'", endPosition);
      }
      p++;
      return node;
    }
    if (token.kind === "-") {
      throw new FilterParseError(
        "'-' cannot directly follow NOT or '-'; use parentheses, e.g. NOT (-tags:x)",
        token.position,
      );
    }
    if (token.kind !== "text") {
      throw new FilterParseError(`unexpected '${token.value}'`, token.position);
    }
    if (token.value === "NOT") {
      throw new FilterParseError(
        "NOT cannot directly follow NOT or '-'; use parentheses, e.g. NOT (NOT tags:x)",
        token.position,
      );
    }
    if (token.value === "AND" || token.value === "OR") {
      throw new FilterParseError(`expected a condition before ${token.value}`, token.position);
    }
    if (isLowerCaseKeyword(token)) {
      throw lowerCaseKeywordError(token);
    }
    if (token.value !== "tags") {
      throw new FilterParseError(
        tokens.slice(p + 1).find((t) => t.kind !== "ws")?.kind === ":"
          ? `unsupported field '${token.value}'; only 'tags' is supported`
          : `expected tags:<tag>, got '${token.value}'`,
        token.position,
      );
    }
    p++;
    skipWs();
    if (peek()?.kind !== ":") {
      throw new FilterParseError("expected ':' after 'tags'", peek()?.position ?? endPosition);
    }
    p++;
    skipWs();
    const value = peek();
    if (!value || (value.kind !== "text" && value.kind !== "string")) {
      throw new FilterParseError("expected a tag after 'tags:'", value?.position ?? endPosition);
    }
    if (value.kind === "text" && /^[0-9]/.test(value.value)) {
      throw new FilterParseError(
        `tag values starting with a digit must be double-quoted, e.g. tags:"${value.value}"`,
        value.position,
      );
    }
    if (value.kind === "text" && ["AND", "OR", "NOT"].includes(value.value)) {
      throw new FilterParseError(
        `'${value.value}' is a keyword; quote it to match a tag with that name`,
        value.position,
      );
    }
    p++;
    const following = peek();
    if (following?.kind === "text" || following?.kind === "string") {
      throw new FilterParseError(
        `expected whitespace before '${following.value}'`,
        following.position,
      );
    }
    if (value.kind === "string" && following && following.kind !== "ws" && following.kind !== ")") {
      throw new FilterParseError(
        `expected whitespace or ')' after the quoted tag, got '${following.value}'`,
        following.position,
      );
    }
    if (following && following.kind !== "ws" && following.kind !== ")") {
      // e.g. tags:daily-run, where "-" would otherwise read as a negation.
      throw new FilterParseError(
        `tag values containing '${following.value}' must be double-quoted, e.g. tags:"a${following.value}b"`,
        following.position,
      );
    }
    return { kind: "hasTag", tag: value.value };
  }

  skipWs();
  if (p >= tokens.length) {
    throw new FilterParseError("filter is empty", 0);
  }
  const root = expression();
  skipWs();
  if (peek()) {
    throw unexpectedAfterCondition(peek());
  }
  return root;
}

function isLowerCaseKeyword(token: IToken): boolean {
  return (
    token.kind === "text" &&
    ["and", "or", "not"].includes(token.value.toLowerCase()) &&
    token.value !== token.value.toUpperCase()
  );
}

function lowerCaseKeywordError(token: IToken): FilterParseError {
  return new FilterParseError(
    `operators are upper case: write ${token.value.toUpperCase()} instead of '${token.value}'`,
    token.position,
  );
}

// A token where AND, OR or ')' was expected.
function unexpectedAfterCondition(token: IToken): FilterParseError {
  if (isLowerCaseKeyword(token)) {
    return lowerCaseKeywordError(token);
  }
  if (token.kind === ")") {
    return new FilterParseError("unmatched ')'", token.position);
  }
  return new FilterParseError(
    `unexpected '${token.value}'; join conditions with AND or OR`,
    token.position,
  );
}

export function matchesFilter(node: FilterNode, tags: readonly string[] = []): boolean {
  switch (node.kind) {
    case "and":
      return node.operands.every((operand) => matchesFilter(operand, tags));
    case "or":
      return node.operands.some((operand) => matchesFilter(operand, tags));
    case "not":
      return !matchesFilter(node.operand, tags);
    case "hasTag":
      return tags.includes(node.tag);
  }
}
