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

const CONTROL_PAREN_KEYWORDS = new Set(["if", "while", "for", "with"]);

const BLOCK_PRECEDING_KEYWORDS = new Set(["else", "do", "try", "finally", "catch", "static"]);

export interface IJsLexFrame {
  regexAllowed: boolean;
  prevWasPropertyPrefix: boolean;
  expectControlParen: boolean;
  canStartStatementBlock: boolean;
  parenIsControlStack: boolean[];
  returnedToJsBlock: boolean;
  regexAllowedAfterClose: boolean;
}

export interface IJsLexStateConfig {
  readonly jsBlockStartTokenTypes: ReadonlySet<string>;
  readonly nestedJsBlockStartTokenType: string;
  readonly sqlStartJsTokenType: string;
  readonly jsBlockCloseTokenType: string;
  readonly jsBlockState: string;
  readonly jsBlockDivisionState: string;
  readonly divisionFollowingTokenTypes: ReadonlySet<string>;
  readonly jsBlockTokens: {
    readonly singleLineComment: string;
    readonly multiLineComment: string;
    readonly whitespace: string;
    readonly startJsTemplateString: string;
    readonly startRegex: string;
    readonly singleQuoteString: string;
    readonly doubleQuoteString: string;
    readonly number: string;
    readonly incrementDecrement: string;
    readonly rbracket: string;
    readonly optionalChain: string;
    readonly propertyPrefix: string;
    readonly identifier: string;
    readonly lparen: string;
    readonly rparen: string;
    readonly arrow: string;
    readonly semicolon: string;
    readonly spread: string;
    readonly captureEverythingElse: string;
  };
}

/**
 * Updates the JS regex-vs-division frame stack for a token and returns the next lexer state name
 * when the lexer should switch between regex-allowed and division modes.
 */
export function updateJsLexState(
  tokenType: string,
  tokenValue: string,
  jsFrameStack: IJsLexFrame[],
  config: IJsLexStateConfig,
): string | undefined {
  if (config.jsBlockStartTokenTypes.has(tokenType)) {
    const isNestedJsBlock = tokenType === config.nestedJsBlockStartTokenType;
    const parentFrame = isNestedJsBlock ? jsFrameStack[jsFrameStack.length - 1] : undefined;
    const isStatementBlock =
      tokenType === config.sqlStartJsTokenType || Boolean(parentFrame?.canStartStatementBlock);
    jsFrameStack.push({
      regexAllowed: true,
      prevWasPropertyPrefix: false,
      expectControlParen: false,
      canStartStatementBlock: isStatementBlock,
      parenIsControlStack: [],
      returnedToJsBlock: isNestedJsBlock,
      regexAllowedAfterClose: Boolean(parentFrame?.canStartStatementBlock),
    });
    return undefined;
  }

  if (tokenType === config.jsBlockCloseTokenType) {
    const closedFrame = jsFrameStack.pop();
    if (closedFrame?.returnedToJsBlock && jsFrameStack.length > 0) {
      const parentFrame = jsFrameStack[jsFrameStack.length - 1];
      parentFrame.regexAllowed = closedFrame.regexAllowedAfterClose;
      parentFrame.prevWasPropertyPrefix = false;
      parentFrame.expectControlParen = false;
      parentFrame.canStartStatementBlock = closedFrame.regexAllowedAfterClose;
      return parentFrame.regexAllowed ? config.jsBlockState : config.jsBlockDivisionState;
    }
    return undefined;
  }

  if (jsFrameStack.length === 0) {
    return undefined;
  }

  const frame = jsFrameStack[jsFrameStack.length - 1];

  if (config.divisionFollowingTokenTypes.has(tokenType)) {
    frame.regexAllowed = false;
    frame.prevWasPropertyPrefix = false;
    frame.expectControlParen = false;
    frame.canStartStatementBlock = false;
    return config.jsBlockDivisionState;
  }

  const { jsBlockTokens } = config;
  switch (tokenType) {
    case jsBlockTokens.singleLineComment:
    case jsBlockTokens.multiLineComment:
    case jsBlockTokens.whitespace:
    case jsBlockTokens.startJsTemplateString:
    case jsBlockTokens.startRegex:
      return undefined;
    case jsBlockTokens.singleQuoteString:
    case jsBlockTokens.doubleQuoteString:
    case jsBlockTokens.number:
    case jsBlockTokens.incrementDecrement:
    case jsBlockTokens.rbracket:
      frame.regexAllowed = false;
      frame.prevWasPropertyPrefix = false;
      frame.expectControlParen = false;
      frame.canStartStatementBlock = false;
      break;
    case jsBlockTokens.optionalChain:
    case jsBlockTokens.propertyPrefix:
      frame.regexAllowed = false;
      frame.prevWasPropertyPrefix = true;
      frame.expectControlParen = false;
      frame.canStartStatementBlock = false;
      break;
    case jsBlockTokens.identifier: {
      const word = tokenValue;
      const isKeyword = !frame.prevWasPropertyPrefix;
      frame.regexAllowed = isKeyword && REGEX_PRECEDING_KEYWORDS.has(word);
      frame.prevWasPropertyPrefix = false;
      if (isKeyword && CONTROL_PAREN_KEYWORDS.has(word)) {
        frame.expectControlParen = true;
      } else if (!(isKeyword && word === "await" && frame.expectControlParen)) {
        frame.expectControlParen = false;
      }
      frame.canStartStatementBlock = isKeyword && BLOCK_PRECEDING_KEYWORDS.has(word);
      break;
    }
    case jsBlockTokens.lparen:
      frame.parenIsControlStack.push(frame.expectControlParen);
      frame.regexAllowed = true;
      frame.prevWasPropertyPrefix = false;
      frame.expectControlParen = false;
      frame.canStartStatementBlock = false;
      break;
    case jsBlockTokens.rparen: {
      const closedControlParen = frame.parenIsControlStack.pop() ?? false;
      frame.regexAllowed = closedControlParen;
      frame.prevWasPropertyPrefix = false;
      frame.expectControlParen = false;
      frame.canStartStatementBlock = true;
      break;
    }
    case jsBlockTokens.arrow:
    case jsBlockTokens.semicolon:
      frame.regexAllowed = true;
      frame.prevWasPropertyPrefix = false;
      frame.expectControlParen = false;
      frame.canStartStatementBlock = true;
      break;
    case jsBlockTokens.spread:
    case jsBlockTokens.captureEverythingElse:
      frame.regexAllowed = true;
      frame.prevWasPropertyPrefix = false;
      frame.expectControlParen = false;
      frame.canStartStatementBlock = false;
      break;
    default:
      return undefined;
  }

  return frame.regexAllowed ? config.jsBlockState : config.jsBlockDivisionState;
}
