/**
 * ESLint flat config for the Dataform repository.
 */
// TypeScript 7.0 ships without the legacy JS Compiler API that typescript-eslint
// still requires until native TS 7.1+ support lands. Redirect `typescript`
// imports inside ESLint to Microsoft's `@typescript/typescript6` compatibility
// package (resolved relative to this config file, with Bazel runfiles fallback
// from testing/resolver-patch.js).
const Module = require('module');
const TS6_PATCH_KEY = Symbol.for('dataform.eslintTs6Patch');
if (!Module[TS6_PATCH_KEY]) {
  const originalResolveFilename = Module._resolveFilename;
  const patchedResolveFilename = function (request, parent, isMain, options) {
    if (request === 'typescript' || request.startsWith('typescript/')) {
      const rewritten =
        request === 'typescript'
          ? '@typescript/typescript6'
          : '@typescript/typescript6/' + request.slice('typescript/'.length);
      const nextOptions =
        options && 'paths' in options ? { ...options, paths: undefined } : options;
      return originalResolveFilename.call(this, rewritten, module, false, nextOptions);
    }
    return originalResolveFilename.call(this, request, parent, isMain, options);
  };
  Module[TS6_PATCH_KEY] = true;
  Module._resolveFilename = patchedResolveFilename;
}

const tseslint = require('typescript-eslint');
const noNodeBuiltins = require('./eslint-rules/no-node-builtins');
const orderedImports = require('./eslint-rules/ordered-imports');

module.exports = [
  {
    ignores: [
      'node_modules/**',
      'bazel-*/**',
      'dist/**',
      'tmp/**',
      'tests/api/projects/**',
      'tests/integration/*_project/**',
    ],
  },
  {
    files: ['**/*.ts'],
    languageOptions: {
      parser: tseslint.parser,
      ecmaVersion: 2020,
      sourceType: 'module',
      parserOptions: {
        projectService: true,
        tsconfigRootDir: __dirname,
      },
    },
    plugins: {
      '@typescript-eslint': tseslint.plugin,
      local: {
        rules: {
          'no-node-builtins': noNodeBuiltins,
          'ordered-imports': orderedImports,
        },
      },
    },
    rules: {
      'prefer-const': 'error',
      'no-var': 'error',
      'no-debugger': 'error',
      'no-duplicate-imports': 'error',
      'no-duplicate-case': 'error',
      'no-empty': ['error', { allowEmptyCatch: true }],
      'curly': 'error',
      'eqeqeq': ['error', 'smart'],
      'no-unused-expressions': 'error',
      'no-console': 'error',
      'no-eval': 'error',
      'no-throw-literal': 'error',
      'radix': 'error',
      'no-cond-assign': 'error',
      'no-unsafe-finally': 'error',
      'no-caller': 'error',
      'use-isnan': 'error',
      'no-self-assign': 'error',
      'no-shadow-restricted-names': 'error',
      'local/ordered-imports': 'error',
      'no-new-func': 'error',
      '@typescript-eslint/no-floating-promises': 'error',
      '@typescript-eslint/no-misused-promises': ['error', { checksVoidReturn: false }],
    },
  },
  {
    // JIT compiler dynamically creates executable functions in the V8 sandbox
    files: ['core/jit_compiler.ts'],
    rules: {
      'no-new-func': 'off',
    },
  },
  {
    // core/ runs inside the V8 compilation sandbox — no Node built-ins.
    files: ['core/**/*.ts'],
    rules: {
      'local/no-node-builtins': 'error',
    },
  },
  {
    // Ambient declarations for webpack internals
    files: ['core/utils.ts', 'core/workflow_settings.ts'],
    rules: {
      'no-var': 'off',
    },
  },
  {
    // Tests, testing helpers, examples, CLI console wrapper, and common promises logger may use console
    files: [
      '**/*_test.ts',
      '**/*.test.ts',
      'testing/**/*.ts',
      'examples/**/*.ts',
      'cli/console.ts',
      'common/promises/index.ts',
    ],
    rules: {
      'local/no-node-builtins': 'off',
      'no-console': 'off',
    },
  },
];
