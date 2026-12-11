import { execFileSync } from 'node:child_process';
import { copyFileSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);
const workspace = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const relativeOutput = 'runtime/protocol/generated';
const framework = join(workspace, 'packages/framework');
const staging = join(framework, 'src', relativeOutput);
const validator = 'service_wire_validator.generated';
const outputs = [
  'service-wire-v1.js',
  'service-wire-v1.d.ts',
  validator + '.js',
  validator + '.d.ts'
];
const args = process.argv.slice(2);

function copyOutputs(source, destination) {
  mkdirSync(destination, { recursive: true });
  for (const name of outputs) {
    copyFileSync(join(source, name), join(destination, name));
  }
}

if (args.length === 0) {
  const { schemaPath, generatedPath } = require('./wire-paths');
  const directory = mkdtempSync(join(tmpdir(), 'zlink-service-wire-'));
  const run = (tool, ...options) =>
    execFileSync(process.execPath, [require.resolve(tool), ...options], {
      cwd: workspace,
      stdio: 'inherit'
    });

  try {
    const schema = schemaPath('service-wire-v1.proto');
    const flags = [
      '-t',
      'static-module',
      '-w',
      'commonjs',
      '--root',
      'zlink-service-wire',
      '--no-verify',
      '--no-delimited',
      '--no-create',
      '--no-typeurl'
    ];
    const documentedModule = join(directory, 'documented.js');
    run(
      'protobufjs-cli/bin/pbjs',
      ...flags,
      '--no-comments',
      '-o',
      join(directory, outputs[0]),
      schema
    );
    run('protobufjs-cli/bin/pbjs', ...flags, '-o', documentedModule, schema);
    run('protobufjs-cli/bin/pbts', '-o', join(directory, outputs[1]), documentedModule);
    run(
      'typescript/bin/tsc',
      generatedPath('validators/ts/' + validator + '.ts'),
      '--target',
      'ES2022',
      '--module',
      'commonjs',
      '--types',
      'node',
      '--declaration',
      '--noCheck',
      '--outDir',
      directory
    );
    copyOutputs(directory, staging);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
} else if (args.length === 1 && args[0] === '--dist') {
  copyOutputs(staging, join(framework, 'dist', relativeOutput));
} else if (args.length === 2 && args[0] === '--into') {
  copyOutputs(staging, resolve(workspace, args[1], relativeOutput));
} else {
  throw new Error(
    'Usage: node scripts/generate-service-wire.mjs [--dist | --into <framework-output>]'
  );
}
