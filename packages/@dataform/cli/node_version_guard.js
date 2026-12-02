'use strict';
(function enforceMinNodeVersion() {
  var REQUIRED_MAJOR = 22;
  var REQUIRED_MINOR = 12;
  var REQUIRED_PATCH = 0;
  var REQUIRED_VERSION = REQUIRED_MAJOR + "." + REQUIRED_MINOR + "." + REQUIRED_PATCH;
  var rawVersion =
    typeof process !== "undefined" &&
    process.versions &&
    typeof process.versions.node === "string"
      ? process.versions.node
      : "";
  var match = /^v?(\d+)\.(\d+)\.(\d+)/.exec(rawVersion);
  var isSupported = false;
  if (match !== null) {
    var major = Number(match[1]);
    var minor = Number(match[2]);
    var patch = Number(match[3]);
    isSupported =
      major > REQUIRED_MAJOR ||
      (major === REQUIRED_MAJOR &&
        (minor > REQUIRED_MINOR || (minor === REQUIRED_MINOR && patch >= REQUIRED_PATCH)));
  }
  if (!isSupported) {
    var detected = rawVersion ? "v" + rawVersion.replace(/^v/, "") : "unknown";
    process.stderr.write(
      "Error: @dataform/cli requires Node.js " +
        REQUIRED_VERSION +
        " or later (detected " +
        detected +
        ").\nPlease upgrade Node.js to " +
        REQUIRED_VERSION +
        " or later and try again.\n"
    );
    process.exit(1);
  }
})();
