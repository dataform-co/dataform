import { expect } from "chai";
import * as fs from "fs";
import * as vm from "vm";

import { TextDecoderFallback, Utf8TextDecoder } from "df/core/text_decoder_fallback";
import { suite, test } from "df/testing";

suite("text_decoder_fallback", () => {
  test("TextDecoderFallback delegates to host TextDecoder when available", () => {
    expect(TextDecoderFallback).to.equal(globalThis.TextDecoder);
  });

  test("TextDecoderFallback is Utf8TextDecoder when the host has no TextDecoder", () => {
    // Evaluate the compiled module in a bare V8 context, which has no TextDecoder global.
    const context = vm.createContext({});
    expect(vm.runInContext("typeof TextDecoder", context)).to.equal("undefined");
    const moduleExports: any = {};
    vm.compileFunction(
      fs.readFileSync(require.resolve("df/core/text_decoder_fallback"), "utf8"),
      ["exports"],
      { parsingContext: context },
    )(moduleExports);

    expect(moduleExports.TextDecoderFallback).to.equal(moduleExports.Utf8TextDecoder);
    expect(
      new moduleExports.TextDecoderFallback().decode(new TextEncoder().encode("zażółć 🚀")),
    ).to.equal("zażółć 🚀");
  });

  test("rejects streaming and inputs that are not buffers", () => {
    const decoder = new Utf8TextDecoder();

    expect(() => decoder.decode(new Uint8Array([0x61]), { stream: true })).to.throw(
      Error,
      "Streaming UTF-8 decoding is not supported.",
    );
    for (const input of [null, "text", 42, {}, [0x61]]) {
      expect(() => decoder.decode(input as any)).to.throw(
        TypeError,
        "The input argument must be an ArrayBuffer or ArrayBufferView.",
      );
    }
  });

  test("validates encoding labels and options", () => {
    for (const label of [
      undefined,
      "utf-8",
      "UTF-8",
      " utf8 ",
      "unicode-1-1-utf-8",
      "unicode11utf8",
      "unicode20utf8",
      "x-unicode20utf8",
    ]) {
      const decoder = new Utf8TextDecoder(label, { fatal: true, ignoreBOM: true });
      expect(decoder.encoding).to.equal("utf-8");
      expect(decoder.fatal).to.equal(true);
      expect(decoder.ignoreBOM).to.equal(true);
    }

    expect(() => new Utf8TextDecoder("latin1")).to.throw(RangeError);
    expect(() => new Utf8TextDecoder("utf-16le")).to.throw(RangeError);
  });

  test("decodes valid ASCII, multi-byte, astral, empty, and large UTF-8 strings", () => {
    const native = new TextDecoder("utf-8", { ignoreBOM: true });
    const fallback = new Utf8TextDecoder("utf-8", { ignoreBOM: true });
    const encoder = new TextEncoder();

    const samples = [
      "",
      "SELECT 1 AS a",
      "zażółć gęślą jaźń — 日本語 — Ελληνικά — العربية",
      "emoji: 🚀🎉👨‍👩‍👧‍👦𐍈 (astral U+10348, max U+10FFFF: \uDBFF\uDFFF)",
      "0123456789".repeat(2000) + "🚀日本語".repeat(1500),
    ];

    expect(fallback.decode()).to.equal("");
    for (const sample of samples) {
      const encoded = encoder.encode(sample);
      expect(fallback.decode(encoded)).to.equal(native.decode(encoded));
      expect(fallback.decode(encoded)).to.equal(sample);
    }
  });

  test("handles ArrayBuffer, DataView, and non-zero byteOffset subarrays", () => {
    const fallback = new Utf8TextDecoder("utf-8", { ignoreBOM: true });
    const raw = new TextEncoder().encode("prefix_zażółć🚀_suffix");
    const sub = raw.subarray(7, raw.length - 7);
    expect(sub.byteOffset).to.be.greaterThan(0);
    expect(fallback.decode(sub)).to.equal("zażółć🚀");

    const view = new DataView(sub.buffer, sub.byteOffset, sub.byteLength);
    expect(fallback.decode(view)).to.equal("zażółć🚀");

    const copied = sub.slice().buffer;
    expect(fallback.decode(copied)).to.equal("zażółć🚀");
  });

  test("matches native TextDecoder BOM handling for ignoreBOM true and false", () => {
    const bomWithText = new Uint8Array([0xef, 0xbb, 0xbf, 0x68, 0x69]);
    const onlyBom = new Uint8Array([0xef, 0xbb, 0xbf]);
    const doubleBom = new Uint8Array([0xef, 0xbb, 0xbf, 0xef, 0xbb, 0xbf, 0x61]);

    for (const ignoreBOM of [false, true]) {
      const native = new TextDecoder("utf-8", { ignoreBOM });
      const fallback = new Utf8TextDecoder("utf-8", { ignoreBOM });
      for (const input of [bomWithText, onlyBom, doubleBom]) {
        expect(fallback.decode(input)).to.equal(native.decode(input));
      }
    }
  });

  test("matches native TextDecoder on invalid UTF-8 sequences in loose and fatal modes", () => {
    const nativeLoose = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });
    const fallbackLoose = new Utf8TextDecoder("utf-8", { fatal: false, ignoreBOM: true });
    const nativeStrict = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
    const fallbackStrict = new Utf8TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

    const invalidCases: number[][] = [
      // Lone continuation bytes and invalid lead bytes.
      [0x80],
      [0xbf],
      [0xc0, 0x80], // overlong NUL
      [0xc1, 0xbf], // overlong U+007F
      [0xf5, 0x80, 0x80, 0x80], // > U+10FFFF
      [0xff, 0xfe],
      // Overlong 3-byte and 4-byte encodings.
      [0xe0, 0x9f, 0xbf],
      [0xf0, 0x8f, 0xbf, 0xbf],
      // UTF-16 surrogate halves (U+D800..U+DFFF).
      [0xed, 0xa0, 0x80],
      [0xed, 0xbf, 0xbf],
      // Out-of-range 4-byte lead 0xF4 (> U+10FFFF).
      [0xf4, 0x90, 0x80, 0x80],
      // Truncated sequences at EOF.
      [0xc2],
      [0xe2, 0x82],
      [0xf0, 0x9f, 0x98],
      // Truncated sequence followed by valid ASCII / multi-byte (maximal subpart).
      [0xe2, 0x82, 0x41],
      [0xf0, 0x9f, 0x98, 0x41],
      [0xc2, 0xc3, 0xa9],
      [0xe0, 0x80, 0x61],
      [0xf4, 0x90, 0x80, 0x61],
    ];

    for (const bytes of invalidCases) {
      const input = new Uint8Array(bytes);
      expect(fallbackLoose.decode(input)).to.equal(nativeLoose.decode(input));
      expect(() => nativeStrict.decode(input)).to.throw(TypeError);
      expect(() => fallbackStrict.decode(input)).to.throw(TypeError);
    }
  });

  test("matches native TextDecoder on pseudorandom byte streams", () => {
    const nativeLoose = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });
    const fallbackLoose = new Utf8TextDecoder("utf-8", { fatal: false, ignoreBOM: true });
    const nativeStrict = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
    const fallbackStrict = new Utf8TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

    let state = 0x12345678;
    const nextByte = () => {
      state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
      return (state >>> 24) & 0xff;
    };

    for (let trial = 0; trial < 200; ++trial) {
      const buf = new Uint8Array(1 + (trial % 32));
      for (let i = 0; i < buf.length; ++i) {
        buf[i] = nextByte();
      }
      expect(fallbackLoose.decode(buf)).to.equal(nativeLoose.decode(buf));

      let nativeThrew = false;
      let nativeStrictOut = "";
      try {
        nativeStrictOut = nativeStrict.decode(buf);
      } catch {
        nativeThrew = true;
      }
      if (nativeThrew) {
        expect(() => fallbackStrict.decode(buf)).to.throw(TypeError);
      } else {
        expect(fallbackStrict.decode(buf)).to.equal(nativeStrictOut);
      }
    }
  });
});
