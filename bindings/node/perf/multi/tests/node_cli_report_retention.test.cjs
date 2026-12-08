// SPDX-License-Identifier: MPL-2.0

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
const test = require('node:test');

const nodeRoot = path.resolve(__dirname, '../../..');

for (const suite of ['single', 'multi']) {
  test(`${suite} CLI report writing retains Node reports and preserves other files`, (t) => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), `node-${suite}-report-retention-`));
    t.after(() => fs.rmSync(root, { recursive: true, force: true }));

    const keepCount = suite === 'multi' ? 7 : 100;
    const reportDir = path.join(root, 'perf', 'results', suite, 'report');
    fs.mkdirSync(reportDir, { recursive: true });
    for (let index = 0; index < keepCount + 3; index += 1) {
      const stamp = String(index).padStart(6, '0');
      fs.writeFileSync(
        path.join(reportDir, `perf_node_${suite}_linux_20000101_${stamp}.txt`),
        'old report'
      );
    }
    for (let index = 0; index < 2; index += 1) {
      fs.writeFileSync(path.join(reportDir, `perf_c_${suite}_linux_20000101_${index}.txt`), 'foreign');
    }

    const cli = path.join(nodeRoot, 'dist-tools', 'perf', suite, 'run_benchmarks.js');
    const args = suite === 'single'
      ? ['--pattern', 'PAIR', '--transports', 'inproc', '--msg-sizes', '64',
          '--runs', '2', '--duration', '0.1', '--batch', '2', '--output', 'report-copy.txt']
      : ['--pattern', ' '];
    const result = spawnSync(process.execPath, [cli, ...args], {
      cwd: root,
      encoding: 'utf8',
      timeout: 35_000,
      env: {
        ...process.env,
        PERF_RESULTS_MAX_FILES: String(keepCount),
        PERF_PART_COUNT: '2',
        PERF_TASKSET: '0',
        PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES: '0',
        PERF_SINGLE_TIMEOUT_SECONDS: '15.9',
        PERF_SINGLE_SNDTIMEO_MS: '71',
        PERF_SINGLE_RCVTIMEO_MS: '73',
        PERF_SINGLE_PUBSUB_RCVTIMEO_MS: '79',
      },
    });
    assert.ifError(result.error);
    assert.equal(result.status, 0, `${result.stdout}\n${result.stderr}`);

    const nodeReports = fs.readdirSync(reportDir).filter((name) => name.startsWith('perf_node_'));
    const cReports = fs.readdirSync(reportDir).filter((name) => name.startsWith('perf_c_'));
    assert.equal(nodeReports.length, keepCount);
    assert.equal(cReports.length, 2);
    if (suite === 'single') {
      const report = fs.readFileSync(path.join(reportDir, nodeReports.sort().at(-1)), 'utf8');
      assert.equal(fs.readFileSync(path.join(root, 'report-copy.txt'), 'utf8'), report);
      assert.match(report, /^## Socket Options$/m);
      const socketRows = report.split(/\r?\n/).filter(line => line.startsWith('| PAIR |'));
      assert.deepEqual(socketRows.sort(), [
        '| PAIR | inproc | 64 | 1 | receiver | 0 | 0 | 2 |',
        '| PAIR | inproc | 64 | 1 | sender | 0 | 0 | 2 |',
        '| PAIR | inproc | 64 | 2 | receiver | 0 | 0 | 2 |',
        '| PAIR | inproc | 64 | 2 | sender | 0 | 0 | 2 |',
      ]);
      assert.match(report, /^- timeout_seconds: 15$/m);
      assert.match(report, /^- sndtimeo_ms: 71$/m);
      assert.match(report, /^- rcvtimeo_ms: 73$/m);
      assert.match(report, /^- pubsub_rcvtimeo_ms: 79$/m);
      assert.match(report, /^- warmup_ms: 1000$/m);
      assert.match(report, /^- status: complete$/m);
      assert.equal(report.match(/^RESULT,current,PAIR,inproc,64,/gm)?.length, 5);
    }
  });
}

test('single defaults omit IPC on Windows', () => {
  const argsModule = path.join(nodeRoot, 'dist-tools', 'perf', 'common', 'perf_args.js');
  const result = spawnSync(process.execPath, ['-p', `
    Object.defineProperty(process, 'platform', { value: 'win32' });
    delete process.env.PERF_TRANSPORTS;
    JSON.stringify(require(${JSON.stringify(argsModule)}).defaultSingleTransports());
  `], { encoding: 'utf8', timeout: 5_000 });
  assert.ifError(result.error);
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(JSON.parse(result.stdout), ['tcp', 'tls', 'ws', 'wss', 'inproc']);
});

test('single CLI returns the shared renderer failure for explicitly requested Windows IPC', (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'node-single-no-measurements-'));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));

  const preload = path.join(root, 'windows.cjs');
  fs.writeFileSync(preload, "Object.defineProperty(process, 'platform', { value: 'win32' });\n");
  const runtime = path.join(root, 'bin', 'zlink.dll');
  fs.mkdirSync(path.dirname(runtime));
  fs.writeFileSync(runtime, '');
  fs.mkdirSync(path.join(root, 'CMake'));
  fs.writeFileSync(path.join(root, 'CMake', 'zlinkTargets-relwithdebinfo.cmake'),
    'IMPORTED_LOCATION_RELWITHDEBINFO "${_IMPORT_PREFIX}/bin/zlink.dll"\n');
  const provenanceDir = path.join(root, 'share', 'zlink');
  fs.mkdirSync(provenanceDir, { recursive: true });
  fs.writeFileSync(path.join(provenanceDir, 'core-package-provenance.json'),
    JSON.stringify({ source: { revision: 'test-core-revision' } }));

  const cli = path.join(nodeRoot, 'dist-tools', 'perf', 'single', 'run_benchmarks.js');
  const result = spawnSync(process.execPath, [
    '--require', preload, cli, '--pattern', 'PAIR', '--transports', 'ipc', '--msg-sizes', '64',
  ], {
    cwd: root,
    encoding: 'utf8',
    timeout: 35_000,
    env: {
      ...process.env,
      TEMP: root,
      PERF_TASKSET: '0',
      ZLINK_LIBRARY_PATH: runtime,
      PERF_CORE_RUNTIME: 'stale-runtime',
    },
  });
  assert.ifError(result.error);
  assert.equal(result.status, 1, `${result.stdout}\n${result.stderr}`);
  assert.match(result.stdout, /^- status: partial$/m);
  assert.match(result.stdout, /^- reason: no measured case$/m);
  assert.ok(result.stdout.split(/\r?\n/).includes(`META,core_runtime,${fs.realpathSync(runtime)}`));
  assert.match(result.stdout, /^META,build,RelWithDebInfo$/m);
  assert.match(result.stdout, /^META,core_revision,test-core-revision$/m);
  assert.match(result.stdout, /\| 64B \| SKIP \|/);
  assert.doesNotMatch(result.stdout, /^RESULT,/m);
});

test('single CLI forwards raw RESULT metrics and returns the renderer status', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'node-single-renderer-metrics-'));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));

  const preload = path.join(root, 'benchmark.cjs');
  fs.writeFileSync(preload, `
    if (require('node:path').basename(process.argv[1] || '') === 'perf_pair.js') {
      console.error('SOCKET_OPTIONS,sender,0,0,2');
      console.error('SOCKET_OPTIONS,receiver,0,0,2');
      const rows = JSON.parse(process.env.TEST_SINGLE_METRIC_ROWS);
      for (const row of rows) console.log(row);
      process.exit(0);
    }
  `);
  const cli = path.join(nodeRoot, 'dist-tools', 'perf', 'single', 'run_benchmarks.js');
  const resultPrefix = 'RESULT,current,PAIR,inproc,64,';
  const validRows = ['throughput', 'bandwidth', 'latency', 'latency_p95', 'latency_p99']
    .map((metric) => `${resultPrefix}${metric},1`);

  const cases = [
    ['invalid value', [resultPrefix + 'throughput,abc', ...validRows.slice(1)], 1,
      /invalid throughput value 'abc'/],
    ['duplicate metric', [...validRows, validRows[0]], 2, /duplicate throughput for run 1/],
    ['unplanned case', [...validRows.slice(0, -1), 'RESULT,current,PAIR,tcp,64,latency_p99,1'],
      2, /PAIR,tcp,64 has no case row/],
  ];
  for (const [name, rows, status, diagnostic] of cases) {
    await t.test(name, () => {
      const output = path.join(root, `${name}.txt`);
      const result = spawnSync(process.execPath, [
        '--require', preload, cli, '--pattern', 'PAIR', '--transports', 'inproc',
        '--msg-sizes', '64', '--output', output,
      ], {
        cwd: root,
        encoding: 'utf8',
        timeout: 35_000,
        env: {
          ...process.env,
          NODE_OPTIONS: `--require=${JSON.stringify(preload)}`,
          PERF_TASKSET: '0',
          TEST_SINGLE_METRIC_ROWS: JSON.stringify(rows),
        },
      });
      assert.ifError(result.error);
      assert.equal(result.status, status, `${result.stdout}\n${result.stderr}`);
      if (status === 1) {
        const report = fs.readFileSync(output, 'utf8');
        assert.match(report, diagnostic);
        assert.match(report, /^- status: partial$/m);
      } else {
        assert.match(result.stderr, diagnostic);
        assert.equal(fs.existsSync(output), false);
      }
    });
  }
});
