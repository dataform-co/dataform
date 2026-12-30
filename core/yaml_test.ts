import { expect } from "chai";

import { loadYaml, YAMLException } from "df/core/yaml";
import { suite, test } from "df/testing";

suite("core/yaml", () => {
  suite("loadYaml", () => {
    for (const [label, input] of [
      ["empty string", ""],
      ["whitespace only", "   \n\t\n"],
      ["comments only", "# just a comment\n# another comment\n"],
      ["document end marker only", "...\n"],
    ]) {
      test(`returns undefined for ${label}`, () => {
        expect(loadYaml(input)).to.equal(undefined);
      });
    }

    for (const [label, input] of [
      ["document start marker with no content", "---\n"],
      ["explicit null", "null"],
      ["tilde null", "~"],
    ]) {
      test(`returns null for ${label}`, () => {
        expect(loadYaml(input)).to.equal(null);
      });
    }

    test("throws YAMLException for multi-document streams", () => {
      expect(() => loadYaml("a: 1\n---\nb: 2")).to.throw(
        YAMLException,
        "expected a single document in the stream, but found more",
      );
      expect(() => loadYaml("a: 1\n---\n")).to.throw(
        YAMLException,
        "expected a single document in the stream, but found more",
      );
    });

    test("throws YAMLException for invalid YAML syntax", () => {
      expect(() => loadYaml("foo: : bar")).to.throw(
        YAMLException,
        "bad indentation of a mapping entry",
      );
    });

    test("supports YAML merge keys (<<) with single and multiple anchors", () => {
      const yaml = `
base: &base
  env: prod
  team: analytics
extra: &extra
  team: data
  tier: gold
merged:
  <<: [*base, *extra]
  tier: platinum
single:
  <<: *base
  owner: platform
`;
      expect(loadYaml(yaml)).to.deep.equal({
        base: { env: "prod", team: "analytics" },
        extra: { team: "data", tier: "gold" },
        merged: { env: "prod", team: "analytics", tier: "platinum" },
        single: { env: "prod", team: "analytics", owner: "platform" },
      });
    });

    test("uses YAML 1.2 Core Schema scalar resolution", () => {
      const yaml = `
yesWord: yes
noWord: no
onWord: on
offWord: off
shortYes: y
shortNo: n
boolLower: true
boolTitle: True
boolUpper: TRUE
boolFalse: false
isoDate: 2024-01-15
isoTimestamp: 2024-01-15T10:30:00Z
leadingZeroDec: 0042
octalLikeDec: 0755
yaml12Octal: 0o755
yaml12Hex: 0x10
binaryStr: 0b101
signedHexStr: -0x10
negLeadingDot: -.5
`;
      expect(loadYaml(yaml)).to.deep.equal({
        yesWord: "yes",
        noWord: "no",
        onWord: "on",
        offWord: "off",
        shortYes: "y",
        shortNo: "n",
        boolLower: true,
        boolTitle: true,
        boolUpper: true,
        boolFalse: false,
        isoDate: "2024-01-15",
        isoTimestamp: "2024-01-15T10:30:00Z",
        leadingZeroDec: 42,
        octalLikeDec: 755,
        yaml12Octal: 493,
        yaml12Hex: 16,
        binaryStr: "0b101",
        signedHexStr: "-0x10",
        negLeadingDot: -0.5,
      });
    });

    test("rejects unsupported YAML 1.1 explicit tags and complex mapping keys", () => {
      expect(() => loadYaml("bin: !!binary SGVsbG8=")).to.throw(YAMLException);
      expect(() => loadYaml("ts: !!timestamp 2024-01-15")).to.throw(YAMLException);
      expect(() => loadYaml("? [a, b]\n: 1")).to.throw(YAMLException);
    });
  });
});
