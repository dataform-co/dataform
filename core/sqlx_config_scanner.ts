export type SqlxConfigPropertyValue =
  { kind: "string"; value: string } | { kind: "expression"; raw: string };

export interface ISqlxTopLevelConfigProperties {
  compilationMode?: SqlxConfigPropertyValue;
  type?: SqlxConfigPropertyValue;
  hasTopLevelSpreadAfterType?: boolean;
}

type TokenKind =
  | "lbrace"
  | "rbrace"
  | "lbracket"
  | "rbracket"
  | "lparen"
  | "rparen"
  | "comma"
  | "colon"
  | "dot"
  | "spread"
  | "string"
  | "template_string"
  | "identifier"
  | "other";

type NonStringTokenKind = Exclude<TokenKind, "string" | "template_string">;

type ConfigToken =
  | { kind: "string" | "template_string"; start: number; end: number; decoded: string }
  | { kind: NonStringTokenKind; start: number; end: number };

interface IScannedToken {
  token: ConfigToken;
  nextIndex: number;
  regexAllowedAfter: boolean;
}

const SINGLE_CHAR_TOKENS: ReadonlyMap<
  string,
  { kind: NonStringTokenKind; regexAllowedAfter: boolean }
> = new Map([
  ["{", { kind: "lbrace", regexAllowedAfter: true }],
  ["}", { kind: "rbrace", regexAllowedAfter: false }],
  ["[", { kind: "lbracket", regexAllowedAfter: true }],
  ["]", { kind: "rbracket", regexAllowedAfter: false }],
  ["(", { kind: "lparen", regexAllowedAfter: true }],
  [")", { kind: "rparen", regexAllowedAfter: false }],
  [",", { kind: "comma", regexAllowedAfter: true }],
  [":", { kind: "colon", regexAllowedAfter: true }],
]);

const REGEX_PRECEDING_KEYWORDS = new Set([
  "await",
  "case",
  "delete",
  "do",
  "else",
  "in",
  "instanceof",
  "new",
  "return",
  "throw",
  "typeof",
  "void",
  "yield",
]);

const SINGLE_CHAR_ESCAPES: ReadonlyMap<string, string> = new Map([
  ["'", "'"],
  ['"', '"'],
  ["`", "`"],
  ["\\", "\\"],
  ["n", "\n"],
  ["r", "\r"],
  ["t", "\t"],
  ["b", "\b"],
  ["f", "\f"],
  ["v", "\v"],
  ["0", "\0"],
]);

/**
 * Extracts top-level `compilation_mode` and `type` properties from a SQLX `config { ... }` object
 * literal without executing JavaScript or stripping comment-like sequences inside strings/regexes.
 */
export function extractSqlxTopLevelConfigProperties(
  configSource: string,
): ISqlxTopLevelConfigProperties {
  const tokens = tokenizeConfig(configSource);
  if (tokens.length === 0 || tokens[0].kind !== "lbrace") {
    return {};
  }

  const properties: ISqlxTopLevelConfigProperties = {};
  let index = 1;
  while (index < tokens.length) {
    const token = tokens[index];
    if (token.kind === "rbrace") {
      break;
    }
    if (token.kind === "comma") {
      index++;
      continue;
    }

    if (token.kind === "spread") {
      properties.hasTopLevelSpreadAfterType = true;
      const memberEnd = findEndOfTopLevelMember(tokens, index);
      index =
        memberEnd < tokens.length && tokens[memberEnd].kind === "comma" ? memberEnd + 1 : memberEnd;
      continue;
    }

    const next = tokens[index + 1];
    if ((token.kind === "identifier" || token.kind === "string") && next?.kind === "colon") {
      const keyName =
        token.kind === "string" ? token.decoded : configSource.slice(token.start, token.end);
      const valueStart = index + 2;
      const valueEnd = findEndOfTopLevelMember(tokens, valueStart);
      if (keyName === "compilation_mode" || keyName === "type") {
        const propValue = extractPropertyValue(configSource, tokens.slice(valueStart, valueEnd));
        if (keyName === "compilation_mode") {
          properties.compilationMode = propValue;
        } else {
          properties.type = propValue;
          delete properties.hasTopLevelSpreadAfterType;
        }
      }
      index =
        valueEnd < tokens.length && tokens[valueEnd].kind === "comma" ? valueEnd + 1 : valueEnd;
      continue;
    }

    if (
      token.kind === "identifier" &&
      (next === undefined || next.kind === "comma" || next.kind === "rbrace")
    ) {
      const keyName = configSource.slice(token.start, token.end);
      if (keyName === "compilation_mode") {
        properties.compilationMode = { kind: "expression", raw: keyName };
      } else if (keyName === "type") {
        properties.type = { kind: "expression", raw: keyName };
        delete properties.hasTopLevelSpreadAfterType;
      }
      index = next?.kind === "comma" ? index + 2 : index + 1;
      continue;
    }

    const memberEnd = findEndOfTopLevelMember(tokens, index);
    index =
      memberEnd < tokens.length && tokens[memberEnd].kind === "comma" ? memberEnd + 1 : memberEnd;
  }

  return properties;
}

function extractPropertyValue(source: string, valueTokens: ConfigToken[]): SqlxConfigPropertyValue {
  if (valueTokens.length === 1) {
    const onlyToken = valueTokens[0];
    if (onlyToken.kind === "string" || onlyToken.kind === "template_string") {
      return { kind: "string", value: onlyToken.decoded };
    }
  }
  return { kind: "expression", raw: formatExpressionTokens(source, valueTokens) };
}

function formatExpressionTokens(source: string, valueTokens: ConfigToken[]): string {
  let result = "";
  for (let i = 0; i < valueTokens.length; i++) {
    const token = valueTokens[i];
    if (i > 0) {
      const gap = source.slice(valueTokens[i - 1].end, token.start);
      result += /^\s*$/.test(gap) ? gap : " ";
    }
    result += source.slice(token.start, token.end);
  }
  return result.trim();
}

function findEndOfTopLevelMember(tokens: ConfigToken[], startIndex: number): number {
  let braceDepth = 0;
  let bracketDepth = 0;
  let parenDepth = 0;
  let index = startIndex;
  while (index < tokens.length) {
    const kind = tokens[index].kind;
    if (braceDepth === 0 && bracketDepth === 0 && parenDepth === 0) {
      if (kind === "comma" || kind === "rbrace") {
        return index;
      }
    }
    if (kind === "lbrace") {
      braceDepth++;
    } else if (kind === "rbrace") {
      if (braceDepth === 0) {
        return index;
      }
      braceDepth--;
    } else if (kind === "lbracket") {
      bracketDepth++;
    } else if (kind === "rbracket") {
      if (bracketDepth > 0) {
        bracketDepth--;
      }
    } else if (kind === "lparen") {
      parenDepth++;
    } else if (kind === "rparen") {
      if (parenDepth > 0) {
        parenDepth--;
      }
    }
    index++;
  }
  return index;
}

function tokenizeConfig(source: string): ConfigToken[] {
  const tokens: ConfigToken[] = [];
  let index = 0;
  let regexAllowed = true;
  let prevWasDot = false;
  while (index < source.length) {
    index = skipWhitespaceAndComments(source, index);
    if (index >= source.length) {
      break;
    }
    const scanned = scanNextToken(source, index, regexAllowed, prevWasDot);
    tokens.push(scanned.token);
    index = scanned.nextIndex;
    regexAllowed = scanned.regexAllowedAfter;
    prevWasDot = scanned.token.kind === "dot";
  }
  return tokens;
}

function skipWhitespaceAndComments(source: string, startIndex: number): number {
  let index = startIndex;
  while (index < source.length) {
    const ch = source[index];
    if (/\s/.test(ch)) {
      index++;
      continue;
    }
    if (ch === "/" && source[index + 1] === "/") {
      index += 2;
      while (index < source.length && !isLineTerminator(source[index])) {
        index++;
      }
      continue;
    }
    if (ch === "/" && source[index + 1] === "*") {
      index += 2;
      const closeIndex = source.indexOf("*/", index);
      index = closeIndex === -1 ? source.length : closeIndex + 2;
      continue;
    }
    break;
  }
  return index;
}

function scanNextToken(
  source: string,
  index: number,
  regexAllowed: boolean,
  prevWasDot: boolean,
): IScannedToken {
  const ch = source[index];

  if (ch === "'" || ch === '"') {
    return scanQuotedString(source, index);
  }
  if (ch === "`") {
    return scanTemplateLiteral(source, index);
  }
  if (ch === "/" && regexAllowed) {
    return scanRegexLiteral(source, index);
  }

  const singleChar = SINGLE_CHAR_TOKENS.get(ch);
  if (singleChar) {
    return {
      token: { kind: singleChar.kind, start: index, end: index + 1 },
      nextIndex: index + 1,
      regexAllowedAfter: singleChar.regexAllowedAfter,
    };
  }
  if (ch === "." && source[index + 1] === "." && source[index + 2] === ".") {
    return {
      token: { kind: "spread", start: index, end: index + 3 },
      nextIndex: index + 3,
      regexAllowedAfter: true,
    };
  }
  if (
    ch === "?" &&
    source[index + 1] === "." &&
    !(index + 2 < source.length && isDigit(source[index + 2]))
  ) {
    return {
      token: { kind: "dot", start: index, end: index + 2 },
      nextIndex: index + 2,
      regexAllowedAfter: false,
    };
  }
  if (isDigit(ch) || (ch === "." && index + 1 < source.length && isDigit(source[index + 1]))) {
    return scanNumberLiteral(source, index);
  }
  if (ch === ".") {
    return {
      token: { kind: "dot", start: index, end: index + 1 },
      nextIndex: index + 1,
      regexAllowedAfter: false,
    };
  }
  if (isIdentifierStart(ch)) {
    let end = index + 1;
    while (end < source.length && isIdentifierPart(source[end])) {
      end++;
    }
    const word = source.slice(index, end);
    return {
      token: { kind: "identifier", start: index, end },
      nextIndex: end,
      regexAllowedAfter: !prevWasDot && REGEX_PRECEDING_KEYWORDS.has(word),
    };
  }
  if ((ch === "+" && source[index + 1] === "+") || (ch === "-" && source[index + 1] === "-")) {
    return {
      token: { kind: "other", start: index, end: index + 2 },
      nextIndex: index + 2,
      regexAllowedAfter: false,
    };
  }

  return {
    token: { kind: "other", start: index, end: index + 1 },
    nextIndex: index + 1,
    regexAllowedAfter: true,
  };
}

function scanQuotedString(source: string, startIndex: number): IScannedToken {
  const quote = source[startIndex];
  let index = startIndex + 1;
  let decoded = "";
  while (index < source.length) {
    const ch = source[index];
    if (ch === quote) {
      return {
        token: { kind: "string", decoded, start: startIndex, end: index + 1 },
        nextIndex: index + 1,
        regexAllowedAfter: false,
      };
    }
    // Since ES2019, U+2028 and U+2029 are valid unescaped characters inside quoted strings.
    if (ch === "\n" || ch === "\r") {
      return {
        token: { kind: "other", start: startIndex, end: index },
        nextIndex: index,
        regexAllowedAfter: false,
      };
    }
    if (ch === "\\") {
      const escaped = decodeEscapeSequence(source, index);
      decoded += escaped.decoded;
      index = escaped.nextIndex;
      continue;
    }
    decoded += ch;
    index++;
  }
  return {
    token: { kind: "other", start: startIndex, end: index },
    nextIndex: index,
    regexAllowedAfter: false,
  };
}

function scanTemplateLiteral(source: string, startIndex: number): IScannedToken {
  let index = startIndex + 1;
  let decoded = "";
  let hasInterpolation = false;
  while (index < source.length) {
    const ch = source[index];
    if (ch === "`") {
      return {
        token: hasInterpolation
          ? { kind: "other", start: startIndex, end: index + 1 }
          : { kind: "template_string", decoded, start: startIndex, end: index + 1 },
        nextIndex: index + 1,
        regexAllowedAfter: false,
      };
    }
    if (ch === "\\") {
      const escaped = decodeEscapeSequence(source, index);
      if (!hasInterpolation) {
        decoded += escaped.decoded;
      }
      index = escaped.nextIndex;
      continue;
    }
    if (ch === "$" && source[index + 1] === "{") {
      hasInterpolation = true;
      index = skipTemplateExpression(source, index + 2);
      continue;
    }
    if (ch === "\r") {
      if (!hasInterpolation) {
        decoded += "\n";
      }
      index += source[index + 1] === "\n" ? 2 : 1;
      continue;
    }
    if (!hasInterpolation) {
      decoded += ch;
    }
    index++;
  }
  return {
    token: { kind: "other", start: startIndex, end: index },
    nextIndex: index,
    regexAllowedAfter: false,
  };
}

function skipTemplateExpression(source: string, startIndex: number): number {
  let index = startIndex;
  let braceDepth = 1;
  let regexAllowed = true;
  let prevWasDot = false;
  while (index < source.length && braceDepth > 0) {
    index = skipWhitespaceAndComments(source, index);
    if (index >= source.length) {
      break;
    }
    const scanned = scanNextToken(source, index, regexAllowed, prevWasDot);
    index = scanned.nextIndex;
    regexAllowed = scanned.regexAllowedAfter;
    prevWasDot = scanned.token.kind === "dot";
    if (scanned.token.kind === "lbrace") {
      braceDepth++;
    } else if (scanned.token.kind === "rbrace") {
      braceDepth--;
    }
  }
  return index;
}

function scanRegexLiteral(source: string, startIndex: number): IScannedToken {
  let index = startIndex + 1;
  let inCharClass = false;
  while (index < source.length) {
    const ch = source[index];
    if (isLineTerminator(ch)) {
      return {
        token: { kind: "other", start: startIndex, end: index },
        nextIndex: index,
        regexAllowedAfter: false,
      };
    }
    if (ch === "\\") {
      if (index + 1 >= source.length || isLineTerminator(source[index + 1])) {
        return {
          token: { kind: "other", start: startIndex, end: index + 1 },
          nextIndex: index + 1,
          regexAllowedAfter: false,
        };
      }
      index += 2;
      continue;
    }
    if (inCharClass) {
      if (ch === "]") {
        inCharClass = false;
      }
      index++;
      continue;
    }
    if (ch === "[") {
      inCharClass = true;
      index++;
      continue;
    }
    if (ch === "/") {
      index++;
      while (index < source.length && /[A-Za-z]/.test(source[index])) {
        index++;
      }
      return {
        token: { kind: "other", start: startIndex, end: index },
        nextIndex: index,
        regexAllowedAfter: false,
      };
    }
    index++;
  }
  return {
    token: { kind: "other", start: startIndex, end: index },
    nextIndex: index,
    regexAllowedAfter: false,
  };
}

function scanNumberLiteral(source: string, startIndex: number): IScannedToken {
  const isNonDecimal =
    source[startIndex] === "0" &&
    startIndex + 1 < source.length &&
    /[xXbBoO]/.test(source[startIndex + 1]);
  let index = isNonDecimal ? startIndex + 2 : startIndex;
  while (index < source.length) {
    const ch = source[index];
    if (
      !isNonDecimal &&
      (ch === "e" || ch === "E") &&
      (source[index + 1] === "+" || source[index + 1] === "-")
    ) {
      index += 2;
      continue;
    }
    if (/[0-9A-Za-z_.]/.test(ch)) {
      index++;
      continue;
    }
    break;
  }
  return {
    token: { kind: "other", start: startIndex, end: index },
    nextIndex: index,
    regexAllowedAfter: false,
  };
}

function decodeEscapeSequence(
  source: string,
  backslashIndex: number,
): { decoded: string; nextIndex: number } {
  if (backslashIndex + 1 >= source.length) {
    return { decoded: "\\", nextIndex: source.length };
  }
  const next = source[backslashIndex + 1];
  if (next === "\r") {
    return {
      decoded: "",
      nextIndex: source[backslashIndex + 2] === "\n" ? backslashIndex + 3 : backslashIndex + 2,
    };
  }
  if (next === "\n" || next === "\u2028" || next === "\u2029") {
    return { decoded: "", nextIndex: backslashIndex + 2 };
  }
  const singleCharEscape = SINGLE_CHAR_ESCAPES.get(next);
  if (singleCharEscape !== undefined) {
    return { decoded: singleCharEscape, nextIndex: backslashIndex + 2 };
  }
  if (next === "x") {
    const hex = source.slice(backslashIndex + 2, backslashIndex + 4);
    if (/^[0-9a-fA-F]{2}$/.test(hex)) {
      return {
        decoded: String.fromCharCode(parseInt(hex, 16)),
        nextIndex: backslashIndex + 4,
      };
    }
  }
  if (next === "u") {
    if (source[backslashIndex + 2] === "{") {
      let end = backslashIndex + 3;
      while (end < source.length && isHexDigit(source[end])) {
        end++;
      }
      if (end > backslashIndex + 3 && source[end] === "}") {
        const codePoint = parseInt(source.slice(backslashIndex + 3, end), 16);
        if (codePoint <= 0x10ffff) {
          return {
            decoded: String.fromCodePoint(codePoint),
            nextIndex: end + 1,
          };
        }
      }
    } else {
      const hex = source.slice(backslashIndex + 2, backslashIndex + 6);
      if (/^[0-9a-fA-F]{4}$/.test(hex)) {
        return {
          decoded: String.fromCharCode(parseInt(hex, 16)),
          nextIndex: backslashIndex + 6,
        };
      }
    }
  }
  return { decoded: next, nextIndex: backslashIndex + 2 };
}

function isLineTerminator(ch: string): boolean {
  return ch === "\n" || ch === "\r" || ch === "\u2028" || ch === "\u2029";
}

function isDigit(ch: string): boolean {
  return ch >= "0" && ch <= "9";
}

function isHexDigit(ch: string): boolean {
  return (ch >= "0" && ch <= "9") || (ch >= "a" && ch <= "f") || (ch >= "A" && ch <= "F");
}

function isIdentifierStart(ch: string): boolean {
  return /[A-Za-z_$]/.test(ch) || (ch.charCodeAt(0) > 127 && !/\s/.test(ch));
}

function isIdentifierPart(ch: string): boolean {
  return /[A-Za-z0-9_$]/.test(ch) || (ch.charCodeAt(0) > 127 && !/\s/.test(ch));
}
