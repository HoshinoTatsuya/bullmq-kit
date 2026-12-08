'use strict';
/**
 * Lets a child process of a spec (`fork(file, { execArgv: ['--require', this file] })`) run the package's
 * TypeScript sources the way jest does: `.ts` files are transpiled with the project's TypeScript (types
 * are not checked here; `pnpm run typecheck` does that), extensionless imports resolve to `.ts`, and
 * `BULLMQ_UNDER_TEST` / `IOREDIS_UNDER_TEST` substitute the package in the whole module graph, as
 * jest's `moduleNameMapper` does in the parent. Node's own type stripping is not enough: the sources use
 * constructor parameter properties, which it does not erase.
 */
const fs = require('node:fs');
const Module = require('node:module');
const ts = require('typescript');

const aliases = [
  ['bullmq', process.env.BULLMQ_UNDER_TEST],
  ['ioredis', process.env.IOREDIS_UNDER_TEST],
].filter(([, alias]) => alias);

const resolveFilename = Module._resolveFilename;
Module._resolveFilename = function resolveWithAliases(request, ...rest) {
  let target = request;
  for (const [name, alias] of aliases) {
    if (target === name || target.startsWith(`${name}/`)) {
      target = alias + target.slice(name.length);
    }
  }
  return resolveFilename.call(this, target, ...rest);
};

Module._extensions['.ts'] = (module, filename) => {
  const { outputText } = ts.transpileModule(fs.readFileSync(filename, 'utf8'), {
    fileName: filename,
    compilerOptions: {
      module: ts.ModuleKind.CommonJS,
      target: ts.ScriptTarget.ES2022,
      esModuleInterop: true,
      sourceMap: false,
    },
  });
  module._compile(outputText, filename);
};
