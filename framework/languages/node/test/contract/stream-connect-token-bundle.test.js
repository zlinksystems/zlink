const assert = require('node:assert/strict');
const { execFileSync, spawnSync } = require('node:child_process');
const { copyFileSync, mkdirSync, mkdtempSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { dirname, join, resolve } = require('node:path');
const { test } = require('node:test');
const {
  applicationData,
  clientId,
  issue,
  nativeSkip,
  settings
} = require('./helpers/stream-connect-token-fixture.cjs');

// The opener resolves the bundled addon relative to its own file: <package>/dist/runtime/streams
// -> <package>/native/<platform>. Staging copies of the compiled opener and its one dependency
// next to a native folder exercises that path without touching the package.
const compiled = join(__dirname, '../../packages/framework/dist');
const files = [
  'runtime/streams/connect-token-opener.js',
  'contracts/Configuration/ConfigurationException.js'
];
const system = { win32: 'win', darwin: 'macos' }[process.platform] ?? process.platform;
const bundleFolder = `${system}-${process.arch}`;
// The release builds and packs the native files of exactly these platforms.
const releasedPlatforms = require('../../../../../scripts/ci/framework-node-native-platforms.json')
  .include.map(({ folder }) => folder)
  .join(', ');
const reportOpenError = `const { ConnectTokenOpener } = require(process.argv[1]);
  try { new ConnectTokenOpener(1n, Buffer.alloc(32), undefined); console.log("no error"); }
  catch (error) { console.log(JSON.stringify({ name: error.name, message: error.message })); }`;

function stage(t, nativeFiles) {
  const root = mkdtempSync(join(tmpdir(), 'zlink-bundle-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  for (const file of files) {
    mkdirSync(dirname(join(root, 'dist', file)), { recursive: true });
    copyFileSync(join(compiled, file), join(root, 'dist', file));
  }
  mkdirSync(join(root, 'native', bundleFolder), { recursive: true });
  for (const file of nativeFiles) {
    copyFileSync(
      join(process.env.ZLINK_UDP_NATIVE_DIR, file),
      join(root, 'native', bundleFolder, file)
    );
  }
  return root;
}

function run(root, source, args = []) {
  const environment = { ...process.env };
  delete environment.ZLINK_UDP_NATIVE_DIR;
  const opener = join(root, 'dist/runtime/streams/connect-token-opener.js');
  return execFileSync(process.execPath, ['-e', source, opener, ...args], {
    env: environment,
    encoding: 'utf8'
  });
}

test('a missing bundled addon fails with a configuration error that names the folder and the override', (t) => {
  const root = stage(t, []);
  const { name, message } = JSON.parse(run(root, reportOpenError));
  assert.equal(name, 'ZLinkConfigurationException');
  assert.ok(
    message.includes(join(root, 'native', bundleFolder, 'zlink_connect_token.node')),
    message
  );
  assert.ok(message.includes(`(bundled platforms: ${releasedPlatforms})`), message);
  assert.ok(message.includes('not found'), message);
  assert.ok(message.includes('ZLINK_UDP_NATIVE_DIR'), message);
});

test('a platform outside the bundle fails with a configuration error that lists the bundled platforms', (t) => {
  const { name, message } = JSON.parse(
    run(
      stage(t, []),
      `Object.defineProperty(process, 'arch', { value: 'riscv64' });\n${reportOpenError}`
    )
  );
  assert.equal(name, 'ZLinkConfigurationException');
  assert.ok(
    message.includes(
      `${process.platform}-riscv64 (bundled platforms: ${releasedPlatforms}), ` +
        'but they could not be loaded: this platform has no bundled copy.'
    ),
    message
  );
  assert.ok(message.includes('ZLINK_UDP_NATIVE_DIR'), message);
});

test(
  'the addon and Core UDP issuer in the bundled folder verify a token with no ZLINK_UDP_NATIVE_DIR',
  { skip: nativeSkip },
  (t) => {
    const issuer = process.platform === 'win32' ? 'zlink_udp_issuer.dll' : 'libzlink_udp_issuer.so';
    const root = stage(t, ['zlink_connect_token.node', issuer]);
    const output = run(
      root,
      `const { ConnectTokenOpener } = require(process.argv[1]);
     const opened = new ConnectTokenOpener(BigInt(process.argv[2]), Buffer.alloc(32, 11), undefined)
       .open(Buffer.from(process.argv[3], "hex"));
     console.log(JSON.stringify({ id: opened.clientId.toString(), data: Buffer.from(opened.applicationData).toString("hex") }));`,
      [settings.protocolId.toString(), issue().toString('hex')]
    );
    assert.deepEqual(JSON.parse(output), {
      id: clientId.toString(),
      data: applicationData.toString('hex')
    });
  }
);

test(
  'the process ends normally after the only Worker that opened a token has ended',
  { skip: nativeSkip },
  () => {
    // The main thread never loads the addon, so the Worker's end unloads it.
    const worker = `const { parentPort, workerData } = require('node:worker_threads');
      const { ConnectTokenOpener } = require(workerData.opener);
      const opened = new ConnectTokenOpener(BigInt(workerData.protocolId), Buffer.alloc(32, 11), undefined)
        .open(Buffer.from(workerData.token, 'hex'));
      parentPort.postMessage(opened.clientId.toString());`;
    const main = `const { Worker } = require('node:worker_threads');
      const [, opener, protocolId, token, source] = process.argv;
      new Worker(source, { eval: true, workerData: { opener, protocolId, token } })
        .on('message', (id) => console.log('opened', id))
        .on('exit', (code) => console.log('worker exit', code));`;
    const ended = spawnSync(
      process.execPath,
      [
        '-e',
        main,
        join(compiled, files[0]),
        settings.protocolId.toString(),
        issue().toString('hex'),
        worker
      ],
      {
        env: {
          ...process.env,
          ZLINK_UDP_NATIVE_DIR: resolve(process.env.ZLINK_UDP_NATIVE_DIR)
        },
        encoding: 'utf8',
        timeout: 60_000
      }
    );
    assert.deepEqual(
      { status: ended.status, signal: ended.signal, stdout: ended.stdout },
      { status: 0, signal: null, stdout: `opened ${clientId}\nworker exit 0\n` },
      ended.stderr
    );
  }
);
