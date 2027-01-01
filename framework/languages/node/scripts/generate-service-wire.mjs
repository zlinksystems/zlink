import { execFileSync } from 'node:child_process';
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);
const workspace = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const relativeOutput = 'runtime/protocol/generated';
const framework = join(workspace, 'packages/framework');
const staging = join(workspace, '.cache', 'service-wire');
const sourceTypes = join(framework, 'src', relativeOutput);
const validator = 'service_wire_validator.generated';
const protobufModule = 'service-wire-v1.js';
const protobufTypes = 'service-wire-v1.d.ts';
const zlauEnums = 'zlau-enums.generated';
const declarations = [protobufTypes, validator + '.d.ts', zlauEnums + '.d.ts'];
const outputs = [protobufModule, validator + '.js', zlauEnums + '.js', ...declarations];
const args = process.argv.slice(2);

function copyOutputs(source, destination, names = outputs) {
  mkdirSync(destination, { recursive: true });
  for (const name of names) {
    copyFileSync(join(source, name), join(destination, name));
  }
}

function generateZlauEnums(schemaPath, directory) {
  const { types } = JSON.parse(readFileSync(schemaPath, 'utf8'));
  // ZLAU retains its durable binary layout independently of the protobuf transport.
  const names = {
    objectKind: 'authority-object-kind',
    operationKind: 'authority-operation-kind',
    spotKind: 'spot-kind',
    actorSpotKind: 'actor-spot-kind',
    actorState: 'actor-authority-state',
    userSpotState: 'entry-user-spot-authority-state',
    instanceSpotState: 'instance-authority-state',
    relocationPhase: 'relocation-phase'
  };
  const enums = Object.fromEntries(Object.entries(names).map(([key, name]) => {
    const type = types.find((type) => type.name === name);
    if (type?.kind !== 'enum') throw new Error(`Missing durable ZLAU enum: ${name}`);
    return [key, Object.fromEntries(type.values.map(({ name, value }) => [name, value]))];
  }));
  const definition = JSON.stringify(enums, null, 2);
  const header = '// Generated durable ZLAU enum values.\n';
  writeFileSync(join(directory, zlauEnums + '.js'), header + `exports.Zlau = ${definition};\n`);
  writeFileSync(join(directory, zlauEnums + '.d.ts'), header + `export declare const Zlau: ${definition};\n`);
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
      '--dependency',
      '../../foundation/service-wire-runtime',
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
      join(directory, protobufModule),
      schema
    );
    // Independent builds can load this schema in the same process. Keep the
    // generated nested calls on the schema instance that owns their codecs.
    const modulePath = join(directory, protobufModule);
    const generatedModule = readFileSync(modulePath, 'utf8');
    const sharedRoot = 'var $root = $protobuf.roots["zlink-service-wire"] || ($protobuf.roots["zlink-service-wire"] = {});';
    if (!generatedModule.includes(sharedRoot)) {
      throw new Error('Unexpected protobufjs service wire root declaration.');
    }
    writeFileSync(modulePath, generatedModule.replace(sharedRoot, 'var $root = {};'));
    run('protobufjs-cli/bin/pbjs', ...flags, '-o', documentedModule, schema);
    run('protobufjs-cli/bin/pbts', '-o', join(directory, protobufTypes), documentedModule);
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
    generateZlauEnums(schemaPath('service-wire-v1.schema.json'), directory);
    copyOutputs(directory, staging);
    copyOutputs(staging, sourceTypes, declarations);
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
