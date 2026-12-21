const ANSI_ESCAPE_SEQUENCE = /\x1b\[[0-9;]*m/g;

/** Removes ANSI colour/style escape sequences from `text`. */
export function stripAnsi(text: string): string {
  return text.replace(ANSI_ESCAPE_SEQUENCE, "");
}

/**
 * Runs `fn` synchronously while capturing everything written to `process.stdout` and
 * `process.stderr`, and returns the captured output with ANSI escape sequences stripped.
 * The original streams are restored even if `fn` throws.
 */
export function captureStreams(fn: () => void): { stdout: string; stderr: string } {
  const stdoutChunks: string[] = [];
  const stderrChunks: string[] = [];
  const originalStdoutWrite = process.stdout.write;
  const originalStderrWrite = process.stderr.write;
  process.stdout.write = ((chunk: string | Uint8Array) => {
    stdoutChunks.push(String(chunk));
    return true;
  }) as typeof process.stdout.write;
  process.stderr.write = ((chunk: string | Uint8Array) => {
    stderrChunks.push(String(chunk));
    return true;
  }) as typeof process.stderr.write;
  try {
    fn();
  } finally {
    process.stdout.write = originalStdoutWrite;
    process.stderr.write = originalStderrWrite;
  }
  return {
    stdout: stripAnsi(stdoutChunks.join("")),
    stderr: stripAnsi(stderrChunks.join("")),
  };
}
