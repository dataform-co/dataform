import * as moo from "moo";

const LEXER_STATE_NAMES = {
  SQL: "sql",
  JS_BLOCK: "jsBlock",
  JS_BLOCK_DIVISION: "jsBlockDivision",
  JS_REGEX: "jsRegex",
  JS_REGEX_CHAR_CLASS: "jsRegexCharClass",
  JS_TEMPLATE_STRING: "jsTemplateString",
  INNER_SQL_BLOCK: "innerSqlBlock",
  SQL_SINGLE_QUOTE_STRING: "innerSingleQuote",
  SQL_DOUBLE_QUOTE_STRING: "innerDoubleQuote",
  SQL_TRIPLE_SINGLE_QUOTE_STRING: "innerTripleSingleQuote",
  SQL_TRIPLE_DOUBLE_QUOTE_STRING: "innerTripleDoubleQuote",
  SQL_BACKTICK_IDENTIFIER: "innerBacktick",
};

const SQL_LEXER_TOKEN_NAMES = {
  START_CONFIG: LEXER_STATE_NAMES.SQL + "_startConfig",
  START_JS: LEXER_STATE_NAMES.SQL + "_startJs",
  START_INCREMENTAL: LEXER_STATE_NAMES.SQL + "_startIncremental",
  START_PRE_OPERATIONS: LEXER_STATE_NAMES.SQL + "_startPreOperations",
  START_POST_OPERATIONS: LEXER_STATE_NAMES.SQL + "_startPostOperations",
  START_INPUT: LEXER_STATE_NAMES.SQL + "_startInput",
  STATEMENT_SEPERATOR: LEXER_STATE_NAMES.SQL + "_statementSeparator",
  SINGLE_LINE_COMMENT: LEXER_STATE_NAMES.SQL + "_singleLineComment",
  MULTI_LINE_COMMENT: LEXER_STATE_NAMES.SQL + "_multiLineComment",
  START_JS_PLACEHOLDER: LEXER_STATE_NAMES.SQL + "_startJsPlaceholder",
  START_BACKTICK: LEXER_STATE_NAMES.SQL + "_startBacktick",
  START_QUOTE_SINGLE: LEXER_STATE_NAMES.SQL + "_startQuoteSingle",
  START_QUOTE_DOUBLE: LEXER_STATE_NAMES.SQL + "_startQuoteDouble",
  START_TRIPLE_QUOTE_SINGLE: LEXER_STATE_NAMES.SQL + "_startTripleQuoteSingle",
  START_TRIPLE_QUOTE_DOUBLE: LEXER_STATE_NAMES.SQL + "_startTripleQuoteDouble",
  CAPTURE_EVERYTHING_ELSE: LEXER_STATE_NAMES.SQL + "_captureEverythingElse",
};

const JS_BLOCK_LEXER_TOKEN_NAMES = {
  SINGLE_LINE_COMMENT: LEXER_STATE_NAMES.JS_BLOCK + "_singleLineComment",
  MULTI_LINE_COMMENT: LEXER_STATE_NAMES.JS_BLOCK + "_multiLineComment",
  WHITESPACE: LEXER_STATE_NAMES.JS_BLOCK + "_whitespace",
  SINGLE_QUOTE_STRING: LEXER_STATE_NAMES.JS_BLOCK + "_singleQuoteString",
  DOUBLE_QUOTE_STRING: LEXER_STATE_NAMES.JS_BLOCK + "_doubleQuoteString",
  START_JS_TEMPLATE_STRING: LEXER_STATE_NAMES.JS_BLOCK + "_startJsTemplateString",
  START_REGEX: LEXER_STATE_NAMES.JS_BLOCK + "_startRegex",
  START_JS_BLOCK: LEXER_STATE_NAMES.JS_BLOCK + "_startJsBlock",
  CLOSE_BLOCK: LEXER_STATE_NAMES.JS_BLOCK + "_closeBlock",
  SPREAD: LEXER_STATE_NAMES.JS_BLOCK + "_spread",
  OPTIONAL_CHAIN: LEXER_STATE_NAMES.JS_BLOCK + "_optionalChain",
  NUMBER: LEXER_STATE_NAMES.JS_BLOCK + "_number",
  PROPERTY_PREFIX: LEXER_STATE_NAMES.JS_BLOCK + "_propertyPrefix",
  IDENTIFIER: LEXER_STATE_NAMES.JS_BLOCK + "_identifier",
  INCREMENT_DECREMENT: LEXER_STATE_NAMES.JS_BLOCK + "_incrementDecrement",
  ARROW: LEXER_STATE_NAMES.JS_BLOCK + "_arrow",
  LPAREN: LEXER_STATE_NAMES.JS_BLOCK + "_lparen",
  RPAREN: LEXER_STATE_NAMES.JS_BLOCK + "_rparen",
  RBRACKET: LEXER_STATE_NAMES.JS_BLOCK + "_rbracket",
  SEMICOLON: LEXER_STATE_NAMES.JS_BLOCK + "_semicolon",
  CAPTURE_EVERYTHING_ELSE: LEXER_STATE_NAMES.JS_BLOCK + "_captureEverythingElse",
};

const JS_REGEX_LEXER_TOKEN_NAMES = {
  ESCAPED_CHAR: LEXER_STATE_NAMES.JS_REGEX + "_escapedChar",
  START_CHAR_CLASS: LEXER_STATE_NAMES.JS_REGEX + "_startCharClass",
  CLOSE_REGEX: LEXER_STATE_NAMES.JS_REGEX + "_closeRegex",
  LINE_TERMINATOR: LEXER_STATE_NAMES.JS_REGEX + "_lineTerminator",
  CAPTURE_EVERYTHING_ELSE: LEXER_STATE_NAMES.JS_REGEX + "_captureEverythingElse",
};

const JS_REGEX_CHAR_CLASS_LEXER_TOKEN_NAMES = {
  ESCAPED_CHAR: LEXER_STATE_NAMES.JS_REGEX_CHAR_CLASS + "_escapedChar",
  CLOSE_CHAR_CLASS: LEXER_STATE_NAMES.JS_REGEX_CHAR_CLASS + "_closeCharClass",
  LINE_TERMINATOR: LEXER_STATE_NAMES.JS_REGEX_CHAR_CLASS + "_lineTerminator",
  CAPTURE_EVERYTHING_ELSE: LEXER_STATE_NAMES.JS_REGEX_CHAR_CLASS + "_captureEverythingElse",
};

const JS_TEMPLATE_STRING_LEXER_TOKEN_NAMES = {
  ESCAPED_BACKSLASH: LEXER_STATE_NAMES.JS_TEMPLATE_STRING + "_escapedBackslash",
  ESCAPED_BACKTICK: LEXER_STATE_NAMES.JS_TEMPLATE_STRING + "_escapedBacktick",
  ESCAPED_DOLLAR_BRACE: LEXER_STATE_NAMES.JS_TEMPLATE_STRING + "_escapedDollarBrace",
  START_JS_BLOCK: LEXER_STATE_NAMES.JS_TEMPLATE_STRING + "_startJsBlock",
  CLOSE_STRING: LEXER_STATE_NAMES.JS_TEMPLATE_STRING + "_closeString",
  CAPTURE_EVERYTHING_ELSE: LEXER_STATE_NAMES.JS_TEMPLATE_STRING + "_captureEverythingElse",
};

const INNER_SQL_BLOCK_LEXER_TOKEN_NAMES = {
  STATEMENT_SEPERATOR: LEXER_STATE_NAMES.INNER_SQL_BLOCK + "_statementSeparator",
  SINGLE_LINE_COMMENT: LEXER_STATE_NAMES.INNER_SQL_BLOCK + "_singleLineComment",
  MULTI_LINE_COMMENT: LEXER_STATE_NAMES.INNER_SQL_BLOCK + "_multiLineComment",
  START_JS_PLACEHOLDER: LEXER_STATE_NAMES.INNER_SQL_BLOCK + "_startJsPlaceholder",
  CLOSE_BLOCK: LEXER_STATE_NAMES.INNER_SQL_BLOCK + "_closeBlock",
  START_BACKTICK: LEXER_STATE_NAMES.INNER_SQL_BLOCK + "_startBacktick",
  START_QUOTE_SINGLE: LEXER_STATE_NAMES.INNER_SQL_BLOCK + "_startQuoteSingle",
  START_QUOTE_DOUBLE: LEXER_STATE_NAMES.INNER_SQL_BLOCK + "_startQuoteDouble",
  START_TRIPLE_QUOTE_SINGLE: LEXER_STATE_NAMES.INNER_SQL_BLOCK + "_startTripleQuoteSingle",
  START_TRIPLE_QUOTE_DOUBLE: LEXER_STATE_NAMES.INNER_SQL_BLOCK + "_startTripleQuoteDouble",
  CAPTURE_EVERYTHING_ELSE: LEXER_STATE_NAMES.INNER_SQL_BLOCK + "_captureEverythingElse",
};

const SQL_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES = {
  ESCAPED_BACKSLASH: LEXER_STATE_NAMES.SQL_SINGLE_QUOTE_STRING + "_escapedBackslash",
  ESCAPED_QUOTE: LEXER_STATE_NAMES.SQL_SINGLE_QUOTE_STRING + "_escapedQuoteSingle",
  START_JS_PLACEHOLDER: LEXER_STATE_NAMES.SQL_SINGLE_QUOTE_STRING + "_startJsPlaceholder",
  CLOSE_QUOTE: LEXER_STATE_NAMES.SQL_SINGLE_QUOTE_STRING + "_closeQuoteSingle",
  CAPTURE_EVERYTHING_ELSE: LEXER_STATE_NAMES.SQL_SINGLE_QUOTE_STRING + "_captureEverythingElse",
};

const SQL_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES = {
  ESCAPED_BACKSLASH: LEXER_STATE_NAMES.SQL_DOUBLE_QUOTE_STRING + "_escapedBackslash",
  ESCAPED_QUOTE: LEXER_STATE_NAMES.SQL_DOUBLE_QUOTE_STRING + "_escapedQuoteDouble",
  START_JS_PLACEHOLDER: LEXER_STATE_NAMES.SQL_DOUBLE_QUOTE_STRING + "_startJsPlaceholder",
  CLOSE_QUOTE: LEXER_STATE_NAMES.SQL_DOUBLE_QUOTE_STRING + "_closeQuoteDouble",
  CAPTURE_EVERYTHING_ELSE: LEXER_STATE_NAMES.SQL_DOUBLE_QUOTE_STRING + "_captureEverythingElse",
};

const SQL_TRIPLE_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES = {
  ESCAPED_BACKSLASH: LEXER_STATE_NAMES.SQL_TRIPLE_SINGLE_QUOTE_STRING + "_escapedBackslash",
  ESCAPED_QUOTE: LEXER_STATE_NAMES.SQL_TRIPLE_SINGLE_QUOTE_STRING + "_escapedQuoteSingle",
  START_JS_PLACEHOLDER: LEXER_STATE_NAMES.SQL_TRIPLE_SINGLE_QUOTE_STRING + "_startJsPlaceholder",
  CLOSE_QUOTE: LEXER_STATE_NAMES.SQL_TRIPLE_SINGLE_QUOTE_STRING + "_closeTripleQuoteSingle",
  CAPTURE_EVERYTHING_ELSE:
    LEXER_STATE_NAMES.SQL_TRIPLE_SINGLE_QUOTE_STRING + "_captureEverythingElse",
};

const SQL_TRIPLE_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES = {
  ESCAPED_BACKSLASH: LEXER_STATE_NAMES.SQL_TRIPLE_DOUBLE_QUOTE_STRING + "_escapedBackslash",
  ESCAPED_QUOTE: LEXER_STATE_NAMES.SQL_TRIPLE_DOUBLE_QUOTE_STRING + "_escapedQuoteDouble",
  START_JS_PLACEHOLDER: LEXER_STATE_NAMES.SQL_TRIPLE_DOUBLE_QUOTE_STRING + "_startJsPlaceholder",
  CLOSE_QUOTE: LEXER_STATE_NAMES.SQL_TRIPLE_DOUBLE_QUOTE_STRING + "_closeTripleQuoteDouble",
  CAPTURE_EVERYTHING_ELSE:
    LEXER_STATE_NAMES.SQL_TRIPLE_DOUBLE_QUOTE_STRING + "_captureEverythingElse",
};

const SQL_BACKTICK_IDENTIFIER_LEXER_TOKEN_NAMES = {
  ESCAPED_BACKSLASH: LEXER_STATE_NAMES.SQL_BACKTICK_IDENTIFIER + "_escapedBackslash",
  ESCAPED_BACKTICK: LEXER_STATE_NAMES.SQL_BACKTICK_IDENTIFIER + "_escapedBacktick",
  START_JS_PLACEHOLDER: LEXER_STATE_NAMES.SQL_BACKTICK_IDENTIFIER + "_startJsPlaceholder",
  CLOSE_BACKTICK: LEXER_STATE_NAMES.SQL_BACKTICK_IDENTIFIER + "_closeBacktick",
  LINE_TERMINATOR: LEXER_STATE_NAMES.SQL_BACKTICK_IDENTIFIER + "_lineTerminator",
  CAPTURE_EVERYTHING_ELSE: LEXER_STATE_NAMES.SQL_BACKTICK_IDENTIFIER + "_captureEverythingElse",
};

const lexer = moo.states(buildSqlxLexer());

export enum SyntaxTreeNodeType {
  JAVASCRIPT,
  JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER,
  SQL,
  SQL_COMMENT,
  SQL_LITERAL_STRING,
  SQL_LITERAL_MULTILINE_STRING,
  SQL_QUOTED_IDENTIFIER,
  SQL_STATEMENT_SEPARATOR,
}

const START_TOKEN_NODE_MAPPINGS = new Map<string, SyntaxTreeNodeType>([
  [SQL_LEXER_TOKEN_NAMES.START_CONFIG, SyntaxTreeNodeType.JAVASCRIPT],
  [SQL_LEXER_TOKEN_NAMES.START_INCREMENTAL, SyntaxTreeNodeType.SQL],
  [SQL_LEXER_TOKEN_NAMES.START_INPUT, SyntaxTreeNodeType.SQL],
  [SQL_LEXER_TOKEN_NAMES.START_JS, SyntaxTreeNodeType.JAVASCRIPT],
  [
    SQL_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER,
    SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER,
  ],
  [SQL_LEXER_TOKEN_NAMES.START_POST_OPERATIONS, SyntaxTreeNodeType.SQL],
  [SQL_LEXER_TOKEN_NAMES.START_PRE_OPERATIONS, SyntaxTreeNodeType.SQL],
  [SQL_LEXER_TOKEN_NAMES.START_BACKTICK, SyntaxTreeNodeType.SQL_QUOTED_IDENTIFIER],
  [SQL_LEXER_TOKEN_NAMES.START_QUOTE_SINGLE, SyntaxTreeNodeType.SQL_LITERAL_STRING],
  [SQL_LEXER_TOKEN_NAMES.START_QUOTE_DOUBLE, SyntaxTreeNodeType.SQL_LITERAL_STRING],
  [
    SQL_LEXER_TOKEN_NAMES.START_TRIPLE_QUOTE_SINGLE,
    SyntaxTreeNodeType.SQL_LITERAL_MULTILINE_STRING,
  ],
  [
    SQL_LEXER_TOKEN_NAMES.START_TRIPLE_QUOTE_DOUBLE,
    SyntaxTreeNodeType.SQL_LITERAL_MULTILINE_STRING,
  ],

  [JS_BLOCK_LEXER_TOKEN_NAMES.START_JS_BLOCK, SyntaxTreeNodeType.JAVASCRIPT],

  [JS_TEMPLATE_STRING_LEXER_TOKEN_NAMES.START_JS_BLOCK, SyntaxTreeNodeType.JAVASCRIPT],

  [
    INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER,
    SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER,
  ],
  [INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.START_BACKTICK, SyntaxTreeNodeType.SQL_QUOTED_IDENTIFIER],
  [INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.START_QUOTE_SINGLE, SyntaxTreeNodeType.SQL_LITERAL_STRING],
  [INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.START_QUOTE_DOUBLE, SyntaxTreeNodeType.SQL_LITERAL_STRING],
  [
    INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.START_TRIPLE_QUOTE_SINGLE,
    SyntaxTreeNodeType.SQL_LITERAL_MULTILINE_STRING,
  ],
  [
    INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.START_TRIPLE_QUOTE_DOUBLE,
    SyntaxTreeNodeType.SQL_LITERAL_MULTILINE_STRING,
  ],

  [
    SQL_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER,
    SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER,
  ],

  [
    SQL_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER,
    SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER,
  ],

  [
    SQL_TRIPLE_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER,
    SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER,
  ],

  [
    SQL_TRIPLE_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER,
    SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER,
  ],

  [
    SQL_BACKTICK_IDENTIFIER_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER,
    SyntaxTreeNodeType.JAVASCRIPT_TEMPLATE_STRING_PLACEHOLDER,
  ],
]);

const CLOSE_TOKEN_TYPES = new Set<string>([
  JS_BLOCK_LEXER_TOKEN_NAMES.CLOSE_BLOCK,
  INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.CLOSE_BLOCK,
  SQL_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.CLOSE_QUOTE,
  SQL_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.CLOSE_QUOTE,
  SQL_TRIPLE_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.CLOSE_QUOTE,
  SQL_TRIPLE_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.CLOSE_QUOTE,
  SQL_BACKTICK_IDENTIFIER_LEXER_TOKEN_NAMES.CLOSE_BACKTICK,
]);

const WHOLE_TOKEN_NODE_MAPPINGS = new Map<string, SyntaxTreeNodeType>([
  [SQL_LEXER_TOKEN_NAMES.MULTI_LINE_COMMENT, SyntaxTreeNodeType.SQL_COMMENT],
  [SQL_LEXER_TOKEN_NAMES.SINGLE_LINE_COMMENT, SyntaxTreeNodeType.SQL_COMMENT],
  [SQL_LEXER_TOKEN_NAMES.STATEMENT_SEPERATOR, SyntaxTreeNodeType.SQL_STATEMENT_SEPARATOR],

  [INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.MULTI_LINE_COMMENT, SyntaxTreeNodeType.SQL_COMMENT],
  [INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.SINGLE_LINE_COMMENT, SyntaxTreeNodeType.SQL_COMMENT],
  [
    INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.STATEMENT_SEPERATOR,
    SyntaxTreeNodeType.SQL_STATEMENT_SEPARATOR,
  ],
]);

const JS_BLOCK_START_TOKEN_TYPES = new Set<string>([
  SQL_LEXER_TOKEN_NAMES.START_CONFIG,
  SQL_LEXER_TOKEN_NAMES.START_JS,
  SQL_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER,
  JS_BLOCK_LEXER_TOKEN_NAMES.START_JS_BLOCK,
  JS_TEMPLATE_STRING_LEXER_TOKEN_NAMES.START_JS_BLOCK,
  INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER,
  SQL_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER,
  SQL_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER,
  SQL_TRIPLE_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER,
  SQL_TRIPLE_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER,
  SQL_BACKTICK_IDENTIFIER_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER,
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

const CONTROL_PAREN_KEYWORDS = new Set(["if", "while", "for", "with"]);

const BLOCK_PRECEDING_KEYWORDS = new Set(["else", "do", "try", "finally", "catch", "static"]);

interface IJsLexFrame {
  regexAllowed: boolean;
  prevWasPropertyPrefix: boolean;
  expectControlParen: boolean;
  canStartStatementBlock: boolean;
  parenIsControlStack: boolean[];
  returnedToJsBlock: boolean;
  regexAllowedAfterClose: boolean;
}

function updateJsLexState(tokenType: string, tokenValue: string, jsFrameStack: IJsLexFrame[]) {
  if (JS_BLOCK_START_TOKEN_TYPES.has(tokenType)) {
    const isNestedJsBlock = tokenType === JS_BLOCK_LEXER_TOKEN_NAMES.START_JS_BLOCK;
    const parentFrame = isNestedJsBlock ? jsFrameStack[jsFrameStack.length - 1] : undefined;
    const isStatementBlock =
      tokenType === SQL_LEXER_TOKEN_NAMES.START_JS || Boolean(parentFrame?.canStartStatementBlock);
    jsFrameStack.push({
      regexAllowed: true,
      prevWasPropertyPrefix: false,
      expectControlParen: false,
      canStartStatementBlock: isStatementBlock,
      parenIsControlStack: [],
      returnedToJsBlock: isNestedJsBlock,
      regexAllowedAfterClose: Boolean(parentFrame?.canStartStatementBlock),
    });
    return;
  }

  if (tokenType === JS_BLOCK_LEXER_TOKEN_NAMES.CLOSE_BLOCK) {
    const closedFrame = jsFrameStack.pop();
    if (closedFrame?.returnedToJsBlock && jsFrameStack.length > 0) {
      const parentFrame = jsFrameStack[jsFrameStack.length - 1];
      parentFrame.regexAllowed = closedFrame.regexAllowedAfterClose;
      parentFrame.prevWasPropertyPrefix = false;
      parentFrame.expectControlParen = false;
      parentFrame.canStartStatementBlock = closedFrame.regexAllowedAfterClose;
      lexer.setState(
        parentFrame.regexAllowed ? LEXER_STATE_NAMES.JS_BLOCK : LEXER_STATE_NAMES.JS_BLOCK_DIVISION,
      );
    }
    return;
  }

  if (jsFrameStack.length === 0) {
    return;
  }

  const frame = jsFrameStack[jsFrameStack.length - 1];

  if (
    tokenType === JS_TEMPLATE_STRING_LEXER_TOKEN_NAMES.CLOSE_STRING ||
    tokenType === JS_REGEX_LEXER_TOKEN_NAMES.CLOSE_REGEX ||
    tokenType === JS_REGEX_LEXER_TOKEN_NAMES.LINE_TERMINATOR ||
    tokenType === JS_REGEX_CHAR_CLASS_LEXER_TOKEN_NAMES.LINE_TERMINATOR
  ) {
    frame.regexAllowed = false;
    frame.prevWasPropertyPrefix = false;
    frame.expectControlParen = false;
    frame.canStartStatementBlock = false;
    lexer.setState(LEXER_STATE_NAMES.JS_BLOCK_DIVISION);
    return;
  }

  switch (tokenType) {
    case JS_BLOCK_LEXER_TOKEN_NAMES.SINGLE_LINE_COMMENT:
    case JS_BLOCK_LEXER_TOKEN_NAMES.MULTI_LINE_COMMENT:
    case JS_BLOCK_LEXER_TOKEN_NAMES.WHITESPACE:
    case JS_BLOCK_LEXER_TOKEN_NAMES.START_JS_TEMPLATE_STRING:
    case JS_BLOCK_LEXER_TOKEN_NAMES.START_REGEX:
      return;
    case JS_BLOCK_LEXER_TOKEN_NAMES.SINGLE_QUOTE_STRING:
    case JS_BLOCK_LEXER_TOKEN_NAMES.DOUBLE_QUOTE_STRING:
    case JS_BLOCK_LEXER_TOKEN_NAMES.NUMBER:
    case JS_BLOCK_LEXER_TOKEN_NAMES.INCREMENT_DECREMENT:
    case JS_BLOCK_LEXER_TOKEN_NAMES.RBRACKET:
      frame.regexAllowed = false;
      frame.prevWasPropertyPrefix = false;
      frame.expectControlParen = false;
      frame.canStartStatementBlock = false;
      break;
    case JS_BLOCK_LEXER_TOKEN_NAMES.OPTIONAL_CHAIN:
    case JS_BLOCK_LEXER_TOKEN_NAMES.PROPERTY_PREFIX:
      frame.regexAllowed = false;
      frame.prevWasPropertyPrefix = true;
      frame.expectControlParen = false;
      frame.canStartStatementBlock = false;
      break;
    case JS_BLOCK_LEXER_TOKEN_NAMES.IDENTIFIER: {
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
    case JS_BLOCK_LEXER_TOKEN_NAMES.LPAREN:
      frame.parenIsControlStack.push(frame.expectControlParen);
      frame.regexAllowed = true;
      frame.prevWasPropertyPrefix = false;
      frame.expectControlParen = false;
      frame.canStartStatementBlock = false;
      break;
    case JS_BLOCK_LEXER_TOKEN_NAMES.RPAREN: {
      const closedControlParen = frame.parenIsControlStack.pop() ?? false;
      frame.regexAllowed = closedControlParen;
      frame.prevWasPropertyPrefix = false;
      frame.expectControlParen = false;
      frame.canStartStatementBlock = true;
      break;
    }
    case JS_BLOCK_LEXER_TOKEN_NAMES.ARROW:
    case JS_BLOCK_LEXER_TOKEN_NAMES.SEMICOLON:
      frame.regexAllowed = true;
      frame.prevWasPropertyPrefix = false;
      frame.expectControlParen = false;
      frame.canStartStatementBlock = true;
      break;
    case JS_BLOCK_LEXER_TOKEN_NAMES.SPREAD:
    case JS_BLOCK_LEXER_TOKEN_NAMES.CAPTURE_EVERYTHING_ELSE:
      frame.regexAllowed = true;
      frame.prevWasPropertyPrefix = false;
      frame.expectControlParen = false;
      frame.canStartStatementBlock = false;
      break;
    default:
      return;
  }

  lexer.setState(
    frame.regexAllowed ? LEXER_STATE_NAMES.JS_BLOCK : LEXER_STATE_NAMES.JS_BLOCK_DIVISION,
  );
}

export class SyntaxTreeNode {
  public static create(code: string) {
    const parentNode = new SyntaxTreeNode(SyntaxTreeNodeType.SQL);
    let currentNode = parentNode;
    const nodeStack = [currentNode];
    const jsFrameStack: IJsLexFrame[] = [];
    lexer.reset(code);
    for (const token of lexer) {
      if (!token.type) {
        throw new Error("Undefined token type encountered.");
      }
      if (START_TOKEN_NODE_MAPPINGS.has(token.type)) {
        const childType = START_TOKEN_NODE_MAPPINGS.get(token.type)!;
        if (childType === SyntaxTreeNodeType.SQL && currentNode.type !== SyntaxTreeNodeType.SQL) {
          throw new Error("SQL syntax tree nodes may only be children of other SQL nodes.");
        }
        const newCurrentNode = new SyntaxTreeNode(childType, [token.value]);
        nodeStack.push(newCurrentNode);
        currentNode.push(newCurrentNode);
        currentNode = newCurrentNode;
      } else if (CLOSE_TOKEN_TYPES.has(token.type)) {
        currentNode.push(token.value);
        currentNode.closed = true;
        nodeStack.pop();
        currentNode = nodeStack[nodeStack.length - 1];
      } else if (token.type === SQL_BACKTICK_IDENTIFIER_LEXER_TOKEN_NAMES.LINE_TERMINATOR) {
        // Quoted identifiers cannot span unescaped newlines in GoogleSQL; leave the node unclosed
        // and emit the newline into the enclosing SQL node so a stray backtick (e.g. in a `#`
        // comment) cannot consume the rest of the file.
        nodeStack.pop();
        currentNode = nodeStack[nodeStack.length - 1];
        currentNode.push(token.value);
      } else if (WHOLE_TOKEN_NODE_MAPPINGS.has(token.type)) {
        currentNode.push(
          new SyntaxTreeNode(WHOLE_TOKEN_NODE_MAPPINGS.get(token.type)!).push(token.value),
        );
      } else {
        currentNode.push(token.value);
      }
      updateJsLexState(token.type, token.value, jsFrameStack);
    }
    return parentNode;
  }

  public static isSyntaxTreeNode(node: string | SyntaxTreeNode): node is SyntaxTreeNode {
    return typeof node !== "string";
  }

  // Set when the lexer reaches the token that closes this node. A node that is opened but never
  // closed, such as a `${` without a matching `}`, stays unclosed.
  private closed = false;

  public constructor(
    public readonly type: SyntaxTreeNodeType,
    private allChildren: Array<string | SyntaxTreeNode> = [],
  ) {}

  public isClosed() {
    return this.closed;
  }

  public children() {
    return this.allChildren.slice();
  }

  public concatenate(mutators?: Map<SyntaxTreeNodeType, (str: string) => string>): string {
    const mutator = mutators?.has(this.type) ? mutators.get(this.type)! : (str: string) => str;
    return this.allChildren
      .map((child) => {
        if (typeof child === "string") {
          return mutator(child);
        }
        return child.concatenate();
      })
      .join("");
  }

  public push(child: string | SyntaxTreeNode): this {
    if (
      this.allChildren.length > 0 &&
      typeof child === "string" &&
      typeof this.allChildren[this.allChildren.length - 1] === "string"
    ) {
      this.allChildren[this.allChildren.length - 1] =
        this.allChildren[this.allChildren.length - 1] + child;
      return this;
    }
    this.allChildren.push(child);
    return this;
  }

  public equals(other: SyntaxTreeNode): boolean {
    if (this.type !== other.type) {
      return false;
    }
    if (this.allChildren.length !== other.children().length) {
      return false;
    }

    const areEqual = (first: string | SyntaxTreeNode, second: string | SyntaxTreeNode) => {
      if (typeof first !== typeof second) {
        return false;
      }
      if (typeof first === "string" || typeof second === "string") {
        return first === second;
      }
      return first.equals(second);
    };
    if (this.allChildren.some((child, index) => !areEqual(child, other.children()[index]))) {
      return false;
    }
    return true;
  }
}

function buildSqlxLexer(): { [x: string]: moo.Rules } {
  const sqlLexer: moo.Rules = {};
  sqlLexer[SQL_LEXER_TOKEN_NAMES.START_CONFIG] = {
    match: "config {",
    push: LEXER_STATE_NAMES.JS_BLOCK,
  };
  sqlLexer[SQL_LEXER_TOKEN_NAMES.START_JS] = {
    match: "js {",
    push: LEXER_STATE_NAMES.JS_BLOCK,
  };
  sqlLexer[SQL_LEXER_TOKEN_NAMES.START_INCREMENTAL] = {
    match: "incremental_where {",
    push: LEXER_STATE_NAMES.INNER_SQL_BLOCK,
  };
  sqlLexer[SQL_LEXER_TOKEN_NAMES.START_PRE_OPERATIONS] = {
    match: "pre_operations {",
    push: LEXER_STATE_NAMES.INNER_SQL_BLOCK,
  };
  sqlLexer[SQL_LEXER_TOKEN_NAMES.START_POST_OPERATIONS] = {
    match: "post_operations {",
    push: LEXER_STATE_NAMES.INNER_SQL_BLOCK,
  };
  sqlLexer[SQL_LEXER_TOKEN_NAMES.START_INPUT] = {
    match: /input "[a-zA-Z0-9_-]+"(?:,\s*"[a-zA-Z0-9_-]+")* {/,
    push: LEXER_STATE_NAMES.INNER_SQL_BLOCK,
  };
  sqlLexer[SQL_LEXER_TOKEN_NAMES.STATEMENT_SEPERATOR] = /[^\S\r\n]*---[^\S\r\n]*$/;
  sqlLexer[SQL_LEXER_TOKEN_NAMES.SINGLE_LINE_COMMENT] = /--.*?$/;
  sqlLexer[SQL_LEXER_TOKEN_NAMES.MULTI_LINE_COMMENT] = /\/\*[\s\S]*?\*\//;
  sqlLexer[SQL_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER] = {
    match: "${",
    push: LEXER_STATE_NAMES.JS_BLOCK,
  };
  sqlLexer[SQL_LEXER_TOKEN_NAMES.START_BACKTICK] = {
    match: "`",
    push: LEXER_STATE_NAMES.SQL_BACKTICK_IDENTIFIER,
  };

  // Since quotes(' & ") are substring of triple-quotes(''' & """), the declarations of
  // triple-quote tokens must be placed first. The parsing order by moo implicitly depends
  // on the order of property creation in rule object.
  sqlLexer[SQL_LEXER_TOKEN_NAMES.START_TRIPLE_QUOTE_SINGLE] = {
    match: "'''",
    push: LEXER_STATE_NAMES.SQL_TRIPLE_SINGLE_QUOTE_STRING,
  };
  sqlLexer[SQL_LEXER_TOKEN_NAMES.START_TRIPLE_QUOTE_DOUBLE] = {
    match: '"""',
    push: LEXER_STATE_NAMES.SQL_TRIPLE_DOUBLE_QUOTE_STRING,
  };

  sqlLexer[SQL_LEXER_TOKEN_NAMES.START_QUOTE_SINGLE] = {
    match: "'",
    push: LEXER_STATE_NAMES.SQL_SINGLE_QUOTE_STRING,
  };
  sqlLexer[SQL_LEXER_TOKEN_NAMES.START_QUOTE_DOUBLE] = {
    match: '"',
    push: LEXER_STATE_NAMES.SQL_DOUBLE_QUOTE_STRING,
  };
  sqlLexer[SQL_LEXER_TOKEN_NAMES.CAPTURE_EVERYTHING_ELSE] = {
    match: /[\s\S]+?/,
    lineBreaks: true,
  };

  const buildJsBlockLexer = (allowRegex: boolean): moo.Rules => {
    const rules: moo.Rules = {};
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.SINGLE_LINE_COMMENT] = /\/\/[^\r\n\u2028\u2029]*/;
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.MULTI_LINE_COMMENT] = {
      match: /\/\*[\s\S]*?\*\//,
      lineBreaks: true,
    };
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.WHITESPACE] = {
      match: /\s+/,
      lineBreaks: true,
    };
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.SINGLE_QUOTE_STRING] = {
      match: /'(?:\\(?:\r\n|[\s\S])|[^\r\n'\\])*'/,
      lineBreaks: true,
    };
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.DOUBLE_QUOTE_STRING] = {
      match: /"(?:\\(?:\r\n|[\s\S])|[^\r\n"\\])*"/,
      lineBreaks: true,
    };
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.START_JS_TEMPLATE_STRING] = {
      match: "`",
      push: LEXER_STATE_NAMES.JS_TEMPLATE_STRING,
    };
    if (allowRegex) {
      rules[JS_BLOCK_LEXER_TOKEN_NAMES.START_REGEX] = {
        match: /\/(?![/*])/,
        next: LEXER_STATE_NAMES.JS_REGEX,
      };
    }
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.START_JS_BLOCK] = {
      match: "{",
      push: LEXER_STATE_NAMES.JS_BLOCK,
    };
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.CLOSE_BLOCK] = { match: "}", pop: 1 };
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.SPREAD] = "...";
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.OPTIONAL_CHAIN] = /\?\.(?!\d)/;
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.NUMBER] =
      /0[xXbBoO][0-9A-Fa-f_]+n?|(?:\d[\d_]*(?:\.[\d_]*)?|\.\d[\d_]*)(?:[eE][+-]?\d[\d_]*)?n?/;
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.PROPERTY_PREFIX] = [".", "#"];
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.IDENTIFIER] =
      /(?:[A-Za-z_$]|[^\x00-\x7F\s])(?:[A-Za-z0-9_$]|[^\x00-\x7F\s])*/;
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.INCREMENT_DECREMENT] = /\+\+|--/;
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.ARROW] = "=>";
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.LPAREN] = "(";
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.RPAREN] = ")";
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.RBRACKET] = "]";
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.SEMICOLON] = ";";
    rules[JS_BLOCK_LEXER_TOKEN_NAMES.CAPTURE_EVERYTHING_ELSE] = {
      match: /[\s\S]+?/,
      lineBreaks: true,
    };
    return rules;
  };

  const jsBlockLexer = buildJsBlockLexer(true);
  const jsBlockDivisionLexer = buildJsBlockLexer(false);

  const jsRegexLexer: moo.Rules = {};
  jsRegexLexer[JS_REGEX_LEXER_TOKEN_NAMES.ESCAPED_CHAR] = /\\[^\r\n\u2028\u2029]?/;
  jsRegexLexer[JS_REGEX_LEXER_TOKEN_NAMES.START_CHAR_CLASS] = {
    match: "[",
    next: LEXER_STATE_NAMES.JS_REGEX_CHAR_CLASS,
  };
  jsRegexLexer[JS_REGEX_LEXER_TOKEN_NAMES.CLOSE_REGEX] = {
    match: /\/[A-Za-z]*/,
    next: LEXER_STATE_NAMES.JS_BLOCK_DIVISION,
  };
  jsRegexLexer[JS_REGEX_LEXER_TOKEN_NAMES.LINE_TERMINATOR] = {
    match: /[\r\n\u2028\u2029]/,
    lineBreaks: true,
    next: LEXER_STATE_NAMES.JS_BLOCK_DIVISION,
  };
  jsRegexLexer[JS_REGEX_LEXER_TOKEN_NAMES.CAPTURE_EVERYTHING_ELSE] = /[^\/\\\[\r\n\u2028\u2029]+/;

  const jsRegexCharClassLexer: moo.Rules = {};
  jsRegexCharClassLexer[JS_REGEX_CHAR_CLASS_LEXER_TOKEN_NAMES.ESCAPED_CHAR] =
    /\\[^\r\n\u2028\u2029]?/;
  jsRegexCharClassLexer[JS_REGEX_CHAR_CLASS_LEXER_TOKEN_NAMES.CLOSE_CHAR_CLASS] = {
    match: "]",
    next: LEXER_STATE_NAMES.JS_REGEX,
  };
  jsRegexCharClassLexer[JS_REGEX_CHAR_CLASS_LEXER_TOKEN_NAMES.LINE_TERMINATOR] = {
    match: /[\r\n\u2028\u2029]/,
    lineBreaks: true,
    next: LEXER_STATE_NAMES.JS_BLOCK_DIVISION,
  };
  jsRegexCharClassLexer[JS_REGEX_CHAR_CLASS_LEXER_TOKEN_NAMES.CAPTURE_EVERYTHING_ELSE] =
    /[^\]\\\r\n\u2028\u2029]+/;

  const jsTemplateStringLexer: moo.Rules = {};
  jsTemplateStringLexer[JS_TEMPLATE_STRING_LEXER_TOKEN_NAMES.ESCAPED_BACKSLASH] = /\\\\/;
  jsTemplateStringLexer[JS_TEMPLATE_STRING_LEXER_TOKEN_NAMES.ESCAPED_BACKTICK] = /\\`/;
  jsTemplateStringLexer[JS_TEMPLATE_STRING_LEXER_TOKEN_NAMES.ESCAPED_DOLLAR_BRACE] = /\\\$\{/;
  jsTemplateStringLexer[JS_TEMPLATE_STRING_LEXER_TOKEN_NAMES.START_JS_BLOCK] = {
    match: "${",
    push: LEXER_STATE_NAMES.JS_BLOCK,
  };
  jsTemplateStringLexer[JS_TEMPLATE_STRING_LEXER_TOKEN_NAMES.CLOSE_STRING] = { match: "`", pop: 1 };
  jsTemplateStringLexer[JS_TEMPLATE_STRING_LEXER_TOKEN_NAMES.CAPTURE_EVERYTHING_ELSE] = {
    match: /[\s\S]+?/,
    lineBreaks: true,
  };

  const innerSqlBlockLexer: moo.Rules = {};
  innerSqlBlockLexer[INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.STATEMENT_SEPERATOR] =
    /[^\S\r\n]*---[^\S\r\n]*$/;
  innerSqlBlockLexer[INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.SINGLE_LINE_COMMENT] = /--.*?$/;
  innerSqlBlockLexer[INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.MULTI_LINE_COMMENT] = /\/\*[\s\S]*?\*\//;
  innerSqlBlockLexer[INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER] = {
    match: "${",
    push: LEXER_STATE_NAMES.JS_BLOCK,
  };
  innerSqlBlockLexer[INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.CLOSE_BLOCK] = {
    match: "}",
    pop: 1,
  };
  innerSqlBlockLexer[INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.START_BACKTICK] = {
    match: "`",
    push: LEXER_STATE_NAMES.SQL_BACKTICK_IDENTIFIER,
  };
  innerSqlBlockLexer[INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.START_TRIPLE_QUOTE_SINGLE] = {
    match: "'''",
    push: LEXER_STATE_NAMES.SQL_TRIPLE_SINGLE_QUOTE_STRING,
  };
  innerSqlBlockLexer[INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.START_TRIPLE_QUOTE_DOUBLE] = {
    match: '"""',
    push: LEXER_STATE_NAMES.SQL_TRIPLE_DOUBLE_QUOTE_STRING,
  };
  innerSqlBlockLexer[INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.START_QUOTE_SINGLE] = {
    match: "'",
    push: LEXER_STATE_NAMES.SQL_SINGLE_QUOTE_STRING,
  };
  innerSqlBlockLexer[INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.START_QUOTE_DOUBLE] = {
    match: '"',
    push: LEXER_STATE_NAMES.SQL_DOUBLE_QUOTE_STRING,
  };
  innerSqlBlockLexer[INNER_SQL_BLOCK_LEXER_TOKEN_NAMES.CAPTURE_EVERYTHING_ELSE] = {
    match: /[\s\S]+?/,
    lineBreaks: true,
  };

  const innerSingleQuoteLexer: moo.Rules = {};
  innerSingleQuoteLexer[SQL_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.ESCAPED_BACKSLASH] = "\\\\";
  innerSingleQuoteLexer[SQL_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.ESCAPED_QUOTE] = "\\'";
  innerSingleQuoteLexer[SQL_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER] = {
    match: "${",
    push: LEXER_STATE_NAMES.JS_BLOCK,
  };
  innerSingleQuoteLexer[SQL_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.CLOSE_QUOTE] = {
    match: "'",
    pop: 1,
  };
  innerSingleQuoteLexer[SQL_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.CAPTURE_EVERYTHING_ELSE] = {
    match: /[\s\S]+?/,
    lineBreaks: true,
  };

  const innerDoubleQuoteLexer: moo.Rules = {};
  innerDoubleQuoteLexer[SQL_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.ESCAPED_BACKSLASH] = "\\\\";
  innerDoubleQuoteLexer[SQL_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.ESCAPED_QUOTE] = {
    match: '\\"',
  };
  innerDoubleQuoteLexer[SQL_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER] = {
    match: "${",
    push: LEXER_STATE_NAMES.JS_BLOCK,
  };
  innerDoubleQuoteLexer[SQL_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.CLOSE_QUOTE] = {
    match: '"',
    pop: 1,
  };
  innerDoubleQuoteLexer[SQL_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.CAPTURE_EVERYTHING_ELSE] = {
    match: /[\s\S]+?/,
    lineBreaks: true,
  };

  const innerTripleSingleQuoteLexer: moo.Rules = {};
  innerTripleSingleQuoteLexer[SQL_TRIPLE_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.ESCAPED_BACKSLASH] =
    "\\\\";
  innerTripleSingleQuoteLexer[SQL_TRIPLE_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.ESCAPED_QUOTE] =
    "\\'";
  innerTripleSingleQuoteLexer[
    SQL_TRIPLE_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER
  ] = {
    match: "${",
    push: LEXER_STATE_NAMES.JS_BLOCK,
  };
  innerTripleSingleQuoteLexer[SQL_TRIPLE_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.CLOSE_QUOTE] = {
    match: "'''",
    pop: 1,
  };
  innerTripleSingleQuoteLexer[
    SQL_TRIPLE_SINGLE_QUOTE_STRING_LEXER_TOKEN_NAMES.CAPTURE_EVERYTHING_ELSE
  ] = {
    match: /[\s\S]+?/,
    lineBreaks: true,
  };

  const innerTripleDoubleQuoteLexer: moo.Rules = {};
  innerTripleDoubleQuoteLexer[SQL_TRIPLE_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.ESCAPED_BACKSLASH] =
    "\\\\";
  innerTripleDoubleQuoteLexer[SQL_TRIPLE_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.ESCAPED_QUOTE] =
    '\\"';
  innerTripleDoubleQuoteLexer[
    SQL_TRIPLE_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER
  ] = {
    match: "${",
    push: LEXER_STATE_NAMES.JS_BLOCK,
  };
  innerTripleDoubleQuoteLexer[SQL_TRIPLE_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.CLOSE_QUOTE] = {
    match: '"""',
    pop: 1,
  };
  innerTripleDoubleQuoteLexer[
    SQL_TRIPLE_DOUBLE_QUOTE_STRING_LEXER_TOKEN_NAMES.CAPTURE_EVERYTHING_ELSE
  ] = {
    match: /[\s\S]+?/,
    lineBreaks: true,
  };

  const innerBacktickLexer: moo.Rules = {};
  innerBacktickLexer[SQL_BACKTICK_IDENTIFIER_LEXER_TOKEN_NAMES.ESCAPED_BACKSLASH] = "\\\\";
  innerBacktickLexer[SQL_BACKTICK_IDENTIFIER_LEXER_TOKEN_NAMES.ESCAPED_BACKTICK] = "\\`";
  innerBacktickLexer[SQL_BACKTICK_IDENTIFIER_LEXER_TOKEN_NAMES.START_JS_PLACEHOLDER] = {
    match: "${",
    push: LEXER_STATE_NAMES.JS_BLOCK,
  };
  innerBacktickLexer[SQL_BACKTICK_IDENTIFIER_LEXER_TOKEN_NAMES.CLOSE_BACKTICK] = {
    match: "`",
    pop: 1,
  };
  innerBacktickLexer[SQL_BACKTICK_IDENTIFIER_LEXER_TOKEN_NAMES.LINE_TERMINATOR] = {
    match: /(?:\r\n|[\r\n])/,
    lineBreaks: true,
    pop: 1,
  };
  innerBacktickLexer[SQL_BACKTICK_IDENTIFIER_LEXER_TOKEN_NAMES.CAPTURE_EVERYTHING_ELSE] = {
    match: /[\s\S]+?/,
    lineBreaks: true,
  };

  const lexerStates: { [x: string]: moo.Rules } = {};
  lexerStates[LEXER_STATE_NAMES.SQL] = sqlLexer;
  lexerStates[LEXER_STATE_NAMES.JS_BLOCK] = jsBlockLexer;
  lexerStates[LEXER_STATE_NAMES.JS_BLOCK_DIVISION] = jsBlockDivisionLexer;
  lexerStates[LEXER_STATE_NAMES.JS_REGEX] = jsRegexLexer;
  lexerStates[LEXER_STATE_NAMES.JS_REGEX_CHAR_CLASS] = jsRegexCharClassLexer;
  lexerStates[LEXER_STATE_NAMES.JS_TEMPLATE_STRING] = jsTemplateStringLexer;
  lexerStates[LEXER_STATE_NAMES.INNER_SQL_BLOCK] = innerSqlBlockLexer;
  lexerStates[LEXER_STATE_NAMES.SQL_SINGLE_QUOTE_STRING] = innerSingleQuoteLexer;
  lexerStates[LEXER_STATE_NAMES.SQL_DOUBLE_QUOTE_STRING] = innerDoubleQuoteLexer;
  lexerStates[LEXER_STATE_NAMES.SQL_TRIPLE_SINGLE_QUOTE_STRING] = innerTripleSingleQuoteLexer;
  lexerStates[LEXER_STATE_NAMES.SQL_TRIPLE_DOUBLE_QUOTE_STRING] = innerTripleDoubleQuoteLexer;
  lexerStates[LEXER_STATE_NAMES.SQL_BACKTICK_IDENTIFIER] = innerBacktickLexer;

  return lexerStates;
}
