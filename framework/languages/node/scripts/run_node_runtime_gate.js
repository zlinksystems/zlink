#!/usr/bin/env node
const childProcess = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { acquireNodeTestGateLock } = require('./node-test-gate-lock');
const { runTestFileWithDeadline } = require('./node-test-file-runner');

const nodeRoot = path.resolve(__dirname, '..');
const eslintEntry = path.resolve(nodeRoot, 'node_modules/eslint/bin/eslint.js');
const expectedMajor = Number(process.env.ZLINK_EXPECT_NODE_MAJOR ?? '0');
const actualMajor = Number(process.versions.node.split('.')[0]);
const testFileDeadlineMs = 600_000;
//  Every file has its own process, and most of the time is waiting. One processor
//  stays free for the processes that the tests start; three is the most CI has run.
const parallelFiles =
  process.env.ZLINK_SINGLE_WORKER === 'true' ? 1 : Math.min(3, Math.max(2, os.availableParallelism() - 1));
//  These run one at a time after the others. A test belongs here only when it
//  asserts an upper bound on real time, which a busy machine can miss, or when it
//  shares files of the checkout with another test.
const aloneTestFiles = new Map([
  [
    'test/contract/location-etcd-reconnect.test.js',
    'checks the reconnect interval after a 60 second outage'
  ],
  ['test/contract/location-runtime.test.js', 'start within 100 ms'],
  ['test/contract/placement-discovery-first-publication.test.js', 'fails before a 50 ms timer'],
  ['test/contract/stream-runtime.test.js', 'relays within 100 ms'],
  ['test/contract/send-admission-lifetime.test.js', 'rejects within 200 ms'],
  ['test/contract/topology-runtime-projection.test.js', 'relocates within a 200 ms deadline'],
  ['test/contract/mesh-dispatch-batch-lifetime.test.js', 'dispatches within 250 ms'],
  ['test/contract/shutdown-deadline-diagnostics.test.js', 'steps within a 250 ms deadline'],
  ['test/contract/relocation-deferred-join-source-shutdown.test.js', 'submits within a 400 ms deadline'],
  ['test/contract/actor-manager.test.js', 'retries within 500 ms'],
  ['test/contract/stream-session-shutdown.test.js', 'stops within 0.5 s of its deadline'],
  ['test/contract/actor-placement-coordinator.test.js', 'ends within 1 s of its deadline'],
  ['test/contract/canonical-actor-join-completion.test.js', 'settles within 1 s'],
  ['test/contract/connection-request-admission.test.js', 'rejects within 1 s'],
  ['test/contract/location-submit-spec-1302.test.js', 'ends within 1 s'],
  ['test/contract/store-failure-graceful-drain.test.js', 'stops within one 1 s polling interval'],
  ['test/contract/stream-connector.test.js', 'releases a wait within 1 s'],
  ['test/contract/http-client.test.js', '20 requests within 2 s'],
  ['test/contract/spot-shutdown-execution.test.js', 'child ends within 2 s'],
  ['test/contract/client-server-shutdown-reply-timeout.test.js', 'stops within 2.2 s'],
  ['test/contract/stream-connector-codecs.test.js', 'rewrites a sample source that samples-source-contract reads'],
  ['test/contract/backend-public-api-only.test.js', 'walks packages/, where location-etcd-admin makes a temporary folder'],
  ['test/contract/framework-json-schema-generator.test.js', 'makes a temporary folder under test/, which node-test-gate walks']
]);
const skippedTestFiles = new Set(
  (process.env.ZLINK_NODE_RUNTIME_GATE_SKIP_TESTS ?? '')
    .split(',')
    .map((value) => value.trim())
    .filter((value) => value.length > 0)
);
//  The seven framework samples (Bingo, DeliveryDispatch, GameQuest, ShoppingMall,
//  SupportChat, TicTacToe, ZoneWorld) are not part of the framework build or CI;
//  `npm run test:samples` / `verify:samples` cover them explicitly.
const includeSamples = process.env.ZLINK_NODE_RUNTIME_GATE_INCLUDE_SAMPLES === '1';
const sampleTestPattern = /^(sample-|tictactoe-|node-sample-client-bundle)/;
//  These files only read source, declaration and document text, so every platform gives the
//  same answer. Linux always runs them; the other platforms run them with ZLINK_TEST_FULL=1.
const sourceOnlyTestFiles = new Set([
  'packages/stream-connector/test/cocos-loose-transform.test.cjs',
  'test/contract/backend-public-api-only.test.js',
  'test/contract/cross-language-browser-cleanup.test.js',
  'test/contract/cross-language-smoke-wrapper.test.js',
  'test/contract/documentation-regression.test.js',
  'test/contract/e2e-config-file-only-gate.test.js',
  'test/contract/e2e-node-m6-followup-gate.test.js',
  'test/contract/private-member-access.test.js',
  'test/contract/release-gate.test.js',
  'test/contract/runtime-layering-conformance.test.js',
  'test/contract/send-public-surface.test.js',
  'test/contract/stream-test-helper-adoption.test.js',
  'test/contract/terminator-inventory.test.js'
]);
//  The release gates pass --full. The variable also reaches the test files, which inherit it.
if (process.argv.includes('--full')) process.env.ZLINK_TEST_FULL = '1';
const includeSourceOnly = process.platform === 'linux' || process.env.ZLINK_TEST_FULL === '1';
const skipped = [];
const failedTestFiles = [];
let expectedTestCount = 0;
let completedTestCount = 0;

if (expectedMajor !== 0 && actualMajor !== expectedMajor) {
  console.error(`Expected Node ${expectedMajor}, got ${process.version}.`);
  process.exit(1);
}

const releaseGateLock = acquireNodeTestGateLock(nodeRoot, 'runtime');

run('build', process.platform === 'win32' ? 'npm.cmd' : 'npm', ['run', 'build']);
run('typecheck', process.execPath, [
  path.resolve(nodeRoot, 'node_modules/typescript/bin/tsc'),
  '-p',
  'tsconfig.json',
  '--noEmit'
]);
run('lint', process.execPath, [
  eslintEntry,
  'packages/*/src/**/*.ts',
  ...(includeSamples ? ['samples/**/*.ts'] : [])
]);
runTestFiles().catch((error) => {
  console.error(error);
  process.exit(1);
});

async function runTestFiles() {
  const parallel = [];
  const alone = [];
  let samplesLeftOut = 0;
  let sourceOnlyLeftOut = 0;
  for (const testFile of listTestFiles(nodeRoot)) {
    const relative = relativePath(nodeRoot, testFile);
    // Actual browser E2E belongs to `test:browser`, whose CI jobs install Chromium.
    if (relative.startsWith('test/browser/')) continue;
    if (!includeSamples && sampleTestPattern.test(path.basename(testFile))) {
      samplesLeftOut += 1;
      continue;
    }
    if (!includeSourceOnly && sourceOnlyTestFiles.has(relative)) {
      sourceOnlyLeftOut += 1;
      continue;
    }
    if (skippedTestFiles.has(relative) || skippedTestFiles.has(path.basename(testFile))) {
      console.log(`-- ${relative} # SKIP explicitly requested; skipped tests are not a pass`);
      skipped.push(relative);
      continue;
    }
    (aloneTestFiles.has(relative) ? alone : parallel).push({ relative, testFile });
  }
  const fileCount = parallel.length + alone.length;
  await runQueue(parallel, parallelFiles);
  await runQueue(alone, 1);

  async function runQueue(queue, workers) {
    await Promise.all(
      Array.from({ length: workers }, async () => {
        while (queue.length > 0) {
          const { relative, testFile } = queue.shift();
          // The deadline runner isolates each file in its own process. Direct
          // execution avoids the node --test output frame parser (#5352, #4052).
          const result = await runTestFile(relative, [
            //  inspectTap() below parses TAP. TAP is Node 22's default reporter but not
            //  every Node's, so pin it explicitly instead of relying on the default.
            '--test-reporter=tap',
            '--test-reporter-destination=stdout',
            testFile
          ]);
          expectedTestCount += result.announced;
          completedTestCount += result.completed;
          if (!result.passed) failedTestFiles.push(relative);
        }
      })
    );
  }

  releaseGateLock();
  console.log(
    `-- left out: ${samplesLeftOut} sample file(s), ${sourceOnlyLeftOut} source-only file(s)`
  );
  if (skipped.length > 0) {
    console.error(`Framework CI skipped ${skipped.length} test file(s): ${skipped.join(', ')}`);
    process.exit(2);
  }
  if (completedTestCount !== expectedTestCount) {
    console.error(
      `Runtime test aggregate is incomplete: announced ${expectedTestCount}, completed ${completedTestCount}.`
    );
    process.exit(1);
  }
  console.log(
    `-- runtime test integrity: announced=${expectedTestCount} completed=${completedTestCount} files=${fileCount}`
  );
  if (failedTestFiles.length > 0) {
    console.error(
      `Framework runtime tests failed in ${failedTestFiles.length} file(s): ${failedTestFiles.join(', ')}`
    );
    //  Not process.exit(): it would cut off output that a pipe has not taken yet.
    process.exitCode = 1;
  }
}

function relativePath(base, file) {
  return path.relative(base, file).split(path.sep).join('/');
}

function run(label, command, args) {
  console.log(`-- ${label}`);
  const result = childProcess.spawnSync(command, args, {
    cwd: nodeRoot,
    stdio: 'inherit',
    env: process.env,
    //  Node 22 refuses to spawn .cmd shims without a shell (EINVAL).
    shell: process.platform === 'win32' && command.endsWith('.cmd')
  });
  if (result.error) {
    console.error(`Failed to run ${label}: ${result.error.message}`);
  }
  if (result.status !== 0) {
    console.error(`${label} failed with exit code ${result.status ?? 1}.`);
    process.exit(result.status ?? 1);
  }
}

async function runTestFile(label, args) {
  const startedAt = Date.now();
  const result = await runTestFileWithDeadline(args, {
    cwd: nodeRoot,
    env: process.env,
    //  타임아웃이 없으면 suite가 멈췄을 때 게이트가 실패가 아니라 "영원히 진행 중"이
    //  된다. 실제로 그 상태에서 부분 로그를 통과로 오인하기 쉬웠다.
    deadlineMs: testFileDeadlineMs,
    //  Files that run side by side would mix their lines, so print whole files.
    forward: false
  });
  console.log(`-- ${label}`);
  process.stdout.write(result.output ?? '');
  console.log(`-- took ${((Date.now() - startedAt) / 1000).toFixed(1)}s: ${label}`);

  const tap = inspectTap(result.stdout ?? '');
  const integrityErrors = [];
  if (tap.plan === undefined) integrityErrors.push('missing top-level TAP plan');
  if (tap.summary === undefined) integrityErrors.push('missing TAP test summary');
  if (tap.plan !== undefined && tap.plan !== tap.announced) {
    integrityErrors.push(`plan=${tap.plan}, announced=${tap.announced}`);
  }
  if (tap.plan !== undefined && tap.plan !== tap.completed) {
    integrityErrors.push(`plan=${tap.plan}, completed=${tap.completed}`);
  }
  if (tap.summary !== undefined && tap.summary !== tap.totalCompleted) {
    integrityErrors.push(`summary=${tap.summary}, completed=${tap.totalCompleted}`);
  }
  if (result.stalled) {
    integrityErrors.push(
      `STALLED after ${testFileDeadlineMs}ms; process tree killed; running: ${result.running || '(none)'}; last ok: ${result.lastOk ?? '(none)'}; processes: ${result.processes.join(' | ') || '(none listed)'}`
    );
  }
  if (result.error) integrityErrors.push(`runner error: ${result.error.message}`);
  if (integrityErrors.length > 0) {
    console.error(`${label} produced incomplete TAP: ${integrityErrors.join('; ')}.`);
  }
  if (result.status !== 0 && !result.error && !result.stalled) {
    console.error(`${label} failed with exit code ${result.status ?? 1}.`);
  }

  return {
    announced: tap.announced,
    completed: tap.completed,
    passed: result.status === 0 && integrityErrors.length === 0
  };
}

function inspectTap(output) {
  let announced = 0;
  let completed = 0;
  let totalCompleted = 0;
  let plan;
  let summary;
  for (const line of output.split(/\r?\n/)) {
    if (/^# Subtest: /.test(line)) announced += 1;
    if (/^(?:ok|not ok) \d+ - /.test(line)) completed += 1;
    if (/^\s*(?:ok|not ok) \d+ - /.test(line)) totalCompleted += 1;
    const planMatch = /^1\.\.(\d+)$/.exec(line);
    if (planMatch !== null) plan = Number(planMatch[1]);
    const summaryMatch = /^# tests (\d+)$/.exec(line);
    if (summaryMatch !== null) summary = Number(summaryMatch[1]);
  }
  return { announced, completed, totalCompleted, plan, summary };
}

function listTestFiles(root) {
  const files = [];
  visit(path.join(root, 'test'));
  const packagesRoot = path.join(root, 'packages');
  for (const entry of fs.readdirSync(packagesRoot, { withFileTypes: true })) {
    if (!entry.isDirectory()) continue;
    const testRoot = path.join(packagesRoot, entry.name, 'test');
    if (fs.existsSync(testRoot)) visit(testRoot);
  }
  return files.sort();

  function visit(current) {
    for (const entry of fs.readdirSync(current, { withFileTypes: true })) {
      const fullPath = path.join(current, entry.name);
      if (entry.isDirectory()) {
        visit(fullPath);
      } else if (entry.isFile() && /\.test\.[cm]?js$/.test(entry.name)) {
        files.push(fullPath);
      }
    }
  }
}
