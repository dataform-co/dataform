/**
 * Pure-JS UTF-8 TextDecoder fallback for embedded JS runtimes (such as bare V8
 * sandboxes) that do not expose the WHATWG `TextDecoder` global.
 *
 * When the host runtime already provides a native `TextDecoder`,
 * `TextDecoderFallback` delegates directly to it.
 */

export interface IUtf8TextDecoderOptions {
  fatal?: boolean;
  ignoreBOM?: boolean;
}

export interface IUtf8TextDecodeOptions {
  stream?: boolean;
}

const UTF8_LABELS = new Set([
  "unicode-1-1-utf-8",
  "unicode11utf8",
  "unicode20utf8",
  "utf-8",
  "utf8",
  "x-unicode20utf8",
]);

const CHUNK_FLUSH_SIZE = 4096;
const REPLACEMENT_CHAR = 0xfffd;

function toUint8Array(input: ArrayBuffer | ArrayBufferView): Uint8Array {
  if (input instanceof Uint8Array) {
    return input;
  }
  if (ArrayBuffer.isView(input)) {
    return new Uint8Array(input.buffer, input.byteOffset, input.byteLength);
  }
  if (
    input instanceof ArrayBuffer ||
    Object.prototype.toString.call(input) === "[object ArrayBuffer]"
  ) {
    return new Uint8Array(input);
  }
  throw new TypeError("The input argument must be an ArrayBuffer or ArrayBufferView.");
}

/**
 * Minimal WHATWG-compliant UTF-8 TextDecoder supporting `fatal` and `ignoreBOM`.
 */
export class Utf8TextDecoder {
  public readonly encoding = "utf-8";
  public readonly fatal: boolean;
  public readonly ignoreBOM: boolean;

  constructor(label: string = "utf-8", options?: IUtf8TextDecoderOptions) {
    const normalizedLabel = String(label).trim().toLowerCase();
    if (!UTF8_LABELS.has(normalizedLabel)) {
      throw new RangeError(`The encoding label provided ('${label}') is invalid.`);
    }
    this.fatal = Boolean(options?.fatal);
    this.ignoreBOM = Boolean(options?.ignoreBOM);
  }

  public decode(input?: ArrayBuffer | ArrayBufferView, options?: IUtf8TextDecodeOptions): string {
    if (options?.stream) {
      throw new Error("Streaming UTF-8 decoding is not supported.");
    }
    if (input === undefined) {
      return "";
    }

    const bytes = toUint8Array(input);
    const len = bytes.length;
    let i = 0;

    if (
      !this.ignoreBOM &&
      len >= 3 &&
      bytes[0] === 0xef &&
      bytes[1] === 0xbb &&
      bytes[2] === 0xbf
    ) {
      i = 3;
    }

    let out = "";
    const chunk: number[] = [];

    const flush = () => {
      if (chunk.length > 0) {
        out += String.fromCharCode.apply(null, chunk);
        chunk.length = 0;
      }
    };

    const handleError = () => {
      if (this.fatal) {
        throw new TypeError("The encoded data was not valid for encoding utf-8");
      }
      chunk.push(REPLACEMENT_CHAR);
    };

    // WHATWG Encoding Standard UTF-8 decoder state machine:
    // https://encoding.spec.whatwg.org/#utf-8-decoder
    let codePoint = 0;
    let bytesNeeded = 0;
    let bytesSeen = 0;
    let lowerBoundary = 0x80;
    let upperBoundary = 0xbf;

    for (; i < len; ++i) {
      const byte = bytes[i];
      if (bytesNeeded === 0) {
        if (byte <= 0x7f) {
          chunk.push(byte);
        } else if (byte >= 0xc2 && byte <= 0xdf) {
          bytesNeeded = 1;
          codePoint = byte & 0x1f;
        } else if (byte >= 0xe0 && byte <= 0xef) {
          if (byte === 0xe0) {
            lowerBoundary = 0xa0;
          } else if (byte === 0xed) {
            upperBoundary = 0x9f;
          }
          bytesNeeded = 2;
          codePoint = byte & 0x0f;
        } else if (byte >= 0xf0 && byte <= 0xf4) {
          if (byte === 0xf0) {
            lowerBoundary = 0x90;
          } else if (byte === 0xf4) {
            upperBoundary = 0x8f;
          }
          bytesNeeded = 3;
          codePoint = byte & 0x07;
        } else {
          handleError();
        }
      } else if (byte < lowerBoundary || byte > upperBoundary) {
        codePoint = 0;
        bytesNeeded = 0;
        bytesSeen = 0;
        lowerBoundary = 0x80;
        upperBoundary = 0xbf;
        --i;
        handleError();
      } else {
        lowerBoundary = 0x80;
        upperBoundary = 0xbf;
        codePoint = (codePoint << 6) | (byte & 0x3f);
        ++bytesSeen;
        if (bytesSeen === bytesNeeded) {
          if (codePoint <= 0xffff) {
            chunk.push(codePoint);
          } else {
            const offset = codePoint - 0x10000;
            chunk.push(0xd800 + (offset >> 10), 0xdc00 + (offset & 0x3ff));
          }
          codePoint = 0;
          bytesNeeded = 0;
          bytesSeen = 0;
        }
      }

      if (chunk.length >= CHUNK_FLUSH_SIZE) {
        flush();
      }
    }

    if (bytesNeeded !== 0) {
      handleError();
    }

    flush();
    return out;
  }
}

// Look up any host-provided TextDecoder dynamically on globalThis/global so
// webpack's ProvidePlugin does not rewrite this lookup into a self-reference.
const hostGlobal = (typeof globalThis !== "undefined" ? globalThis : global) as unknown as {
  [key: string]: unknown;
};
const nativeTextDecoder = hostGlobal["TextDecoder"];

export const TextDecoderFallback: new (
  label?: string,
  options?: IUtf8TextDecoderOptions,
) => Utf8TextDecoder =
  typeof nativeTextDecoder === "function"
    ? (nativeTextDecoder as typeof Utf8TextDecoder)
    : Utf8TextDecoder;
