const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

const source = fs.readFileSync(path.join(__dirname, '../../samples/run-sample.mjs'), 'utf8');
function lifecycleDeclarations(scope) {
  function declaration(start, end) {
    return source.slice(source.indexOf(start), source.indexOf(end, source.indexOf(start)));
  }
  const functions = [
    declaration('function createContext(', 'async function waitForExit('),
    declaration('async function waitForExit(', 'async function reserveBrowserSafePort('),
    declaration('function ensureChildrenRunning(', 'function run('),
    declaration('async function cleanup()', 'function printLogs()')
  ];
  const referenced = new Set();
  for (const fn of functions) {
    const parameters = [
      ...[...fn.matchAll(/\bfunction(?:\s+[A-Za-z_$][\w$]*)?\s*\(([^)]*)\)/g)].map(
        ([, names]) => names
      ),
      ...[...fn.matchAll(/\b(?:async\s+)?([A-Za-z_$][\w$]*)\s*\(([^)]*)\)\s*\{/g)]
        .filter(([, name]) => !['if', 'for', 'while', 'switch', 'catch', 'with'].includes(name))
        .map(([, , names]) => names),
      ...[...fn.matchAll(/\(([^()]*)\)\s*=>/g)].map(([, names]) => names),
      ...[...fn.matchAll(/\b([A-Za-z_$][\w$]*)\s*=>/g)].map(([, name]) => name)
    ];
    const localParameters = new Set(
      parameters.flatMap((names) =>
        [...names.matchAll(/\b[A-Za-z_$][\w$]*\b/g)].map(([name]) => name)
      )
    );
    for (const [name] of fn.matchAll(/\b[A-Za-z_$][\w$]*\b/g)) {
      if (!localParameters.has(name)) referenced.add(name);
    }
  }
  const provided = new Set(Object.keys(scope));
  const constants = [...source.matchAll(/^const\s+([A-Za-z_$][\w$]*)\s*=\s*[\s\S]*?;/gm)]
    .filter(([, name]) => referenced.has(name) && !provided.has(name))
    .map(([constant]) => constant);
  return [...constants, ...functions];
}
function runner(children) {
  // Run the runner's actual lifecycle functions without its build/Redis/browser entry point.
  const scope = vm.createContext({
    children,
    cleaning: false,
    locationContainer: undefined,
    redisContainer: undefined,
    portLeases: new Map(),
    process,
    fs,
    path,
    setTimeout,
    clearTimeout,
    sampleRoot: os.tmpdir(),
    runnerOptions: {},
    nodeRoot: os.tmpdir(),
    logDir: os.tmpdir(),
    runDir: os.tmpdir(),
    workDir: os.tmpdir(),
    sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
    reserveBrowserSafePort() {},
    waitTcp() {},
    waitHttp() {},
    waitLog() {},
    waitAnyLog() {},
    waitLogCount() {},
    assertLogCount() {}
  });
  vm.runInContext(lifecycleDeclarations(scope).join('\n'), scope);
  return {
    context: scope.createContext('unused'),
    cleanup: scope.cleanup,
    ensure: scope.ensureChildrenRunning
  };
}
async function role(t, behavior) {
  const child = spawn(
    process.execPath,
    [
      '-e',
      `
    const timer = setInterval(() => {}, 1000);
    for (const signal of ['SIGINT', 'SIGTERM']) process.on(signal, () => { ${behavior} });
    console.log('ready');
  `
    ],
    { stdio: ['pipe', 'pipe', 'pipe'] }
  );
  const state = { child, name: 'role', logPath: 'role.log', closed: false };
  state.exited = new Promise((resolve) =>
    child.once('close', () => {
      state.closed = true;
      resolve(state.status);
    })
  );
  child.once('exit', (code, signal) => {
    state.exitCode = code;
    state.signalCode = signal;
    state.status = code ?? (signal ? 1 : 0);
  });
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) {
      const exited = once(child, 'exit');
      child.kill('SIGKILL');
      await exited;
    }
  });
  await once(child.stdout, 'data');
  return state;
}

test('scenario reaps an intentional owner SIGKILL before clean teardown', async (t) => {
  const owner = await role(t, 'clearInterval(timer);');
  const survivor = await role(t, 'clearInterval(timer);');
  survivor.name = 'survivor';
  const runtime = runner([owner, survivor]);
  await runtime.context.stop('role', 'SIGKILL');
  assert.equal(owner.signalCode, 'SIGKILL');
  runtime.ensure();
  await runtime.cleanup();
  assert.equal(survivor.exitCode, 0);
});

test('cleanup waits for the role termination boundary', async (t) => {
  const state = await role(
    t,
    `
    console.log('stopping');
    process.stdin.once('data', () => { clearInterval(timer); process.stdin.destroy(); });
  `
  );
  const stopping = once(state.child.stdout, 'data');
  let completed = false;
  const cleanup = runner([state])
    .cleanup()
    .then(() => {
      completed = true;
    });
  await stopping;
  assert.equal(completed, false);
  state.child.stdin.end('finish');
  await cleanup;
  assert.equal(state.exitCode, 0);
});

test('cleanup reports an externally killed role that does not terminate', async (t) => {
  const state = await role(t, "console.log('stopping');");
  const stopping = once(state.child.stdout, 'data');
  const rejected = assert.rejects(runner([state]).cleanup(), /role.*cleanup.*SIGKILL/);
  await stopping;
  state.child.kill('SIGKILL');
  await rejected;
});

test('cleanup still reports a role killed after cleanup starts', async (t) => {
  const state = await role(t, "process.kill(process.pid, 'SIGKILL');");
  await assert.rejects(runner([state]).cleanup(), /role.*cleanup.*SIGKILL/);
});

test('unexpected early exit remains a scenario failure', async (t) => {
  const state = await role(t, 'clearInterval(timer);');
  const exited = once(state.child, 'exit');
  state.child.kill('SIGINT');
  await exited;
  assert.throws(runner([state]).ensure, /role exited before the sample client ran/);
});

const LOCATION_ID = '1111111111111111111111111111111111111111111111111111111111111111';
const LOCATION_ID_2 = '2222222222222222222222222222222222222222222222222222222222222222';
const REDIS_ID = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa';

function dockerDeclarations(scope) {
  function declaration(start, end) {
    const begin = source.indexOf(start);
    assert.ok(begin >= 0, `Missing declaration start: ${start}`);
    const finish = source.indexOf(end, begin);
    assert.ok(finish > begin, `Missing declaration end: ${end}`);
    return source.slice(begin, finish);
  }
  const functions = [
    declaration('async function main()', 'function createContext('),
    declaration('async function reserveLeasedPort(', 'function ensureLocationImage('),
    declaration('async function startLocation()', 'async function waitLocationReady('),
    declaration('async function startRedis()', 'async function waitRedisReady('),
    declaration('function isMissingContainerError(', 'function parseRunnerOptions('),
    declaration('function assertRunning()', 'function startCommand('),
    declaration('function command(', 'async function cleanup()'),
    declaration('async function cleanup()', 'function printLogs()')
  ];
  const provided = new Set(Object.keys(scope));
  const constants = [
    'const dockerCommandTimeoutMs = 10_000;',
    'const processExitPollIntervalMs = 50;',
    'const sampleProcessShutdownGracePeriodMs = 30_000;'
  ].filter((line) => !provided.has(line.split(/\s+/)[1]));
  return [...constants, ...functions];
}

function containerRunner(options = {}) {
  const calls = [];
  const stdout = [];
  const stderr = [];
  const releasedLeases = [];
  let nextPort = 28000;
  let exitCode;
  let interruptFn;
  const interrupted = new Promise((resolve) => {
    interruptFn = resolve;
  });
  const fakeConsole = {
    log: (...args) => stdout.push(args.join(' ')),
    error: (...args) => stderr.push(args.map((item) => (item instanceof Error ? item.stack ?? item.message : String(item))).join(' '))
  };
  const fakeProcess = {
    pid: 4242,
    platform: 'linux',
    env: {},
    stdout: { write: (value) => stdout.push(String(value)) },
    stderr: { write: (value) => stderr.push(String(value)) },
    exit: (code) => {
      exitCode = code;
    }
  };
  const mockSpawnSync = (executable, args, spawnOptions) => {
    calls.push({ executable, args: [...args], options: spawnOptions });
    return options.onSpawnSync(executable, args, spawnOptions, {
      calls,
      setStopSignal: (signal) => {
        vm.runInContext(`stopSignal = ${JSON.stringify(signal)};`, scope);
        interruptFn();
      }
    });
  };
  const baseDir = options.baseDir ?? os.tmpdir();
  const scope = vm.createContext({
    children: options.children ?? [],
    portLeases: new Map(),
    locationContainer: options.locationContainer,
    redisContainer: options.redisContainer,
    failed: false,
    cleaning: false,
    stopSignal: undefined,
    interrupt: interruptFn,
    interrupted,
    deferredOutput: [],
    runDir: options.runDir,
    logDir: options.logDir,
    workDir: options.workDir,
    sampleName: options.sampleName ?? 'SampleTest',
    sampleRoot: baseDir,
    usesRedis: options.usesRedis ?? false,
    runnerOptions: { keepRunDir: false, locationImage: 'loc:test', redisImage: 'redis:test' },
    locationImageFile: path.join(baseDir, 'location-server-image.txt'),
    locationPortRange: { min: 28000, max: 28099 },
    redisPortRange: { min: 28000, max: 28099 },
    spawnSync: mockSpawnSync,
    leaseLoopbackPort: async () => {
      const port = nextPort++;
      return { port, leasePath: `/tmp/lease-${port}` };
    },
    releaseLeaseFile: (leasePath) => releasedLeases.push(leasePath),
    ensureLocationImage: () => {},
    waitLocationReady: options.waitLocationReady ?? (async () => {}),
    waitRedisReady: options.waitRedisReady ?? (async () => {}),
    run: options.run ?? (async () => {}),
    runSample: options.runSample ?? (async () => {}),
    createContext: (location, redisEndpoint) => ({ location, redisEndpoint }),
    ensureChildrenRunning: () => {},
    printLogs: () => {},
    signalChild: () => {},
    sleep: () => Promise.resolve(),
    console: fakeConsole,
    process: fakeProcess,
    fs,
    os,
    path,
    Date,
    Math,
    JSON,
    Error,
    AggregateError,
    Map,
    Promise,
    Set,
    String
  });
  vm.runInContext(dockerDeclarations(scope).join('\n'), scope);
  return {
    calls,
    stdout,
    stderr,
    releasedLeases,
    get exitCode() {
      return exitCode;
    },
    state: () => vm.runInContext('({ locationContainer, redisContainer, failed, cleaning, stopSignal })', scope),
    startLocation: () => scope.startLocation(),
    startRedis: () => scope.startRedis(),
    cleanup: () => scope.cleanup(),
    main: () => scope.main()
  };
}

function makeTempDirs(t) {
  const runDir = fs.mkdtempSync(path.join(os.tmpdir(), 'zlink-runner-teardown-'));
  const logDir = path.join(runDir, 'logs');
  const workDir = path.join(runDir, 'work');
  fs.mkdirSync(logDir, { recursive: true });
  fs.mkdirSync(workDir, { recursive: true });
  t.after(() => fs.rmSync(runDir, { recursive: true, force: true }));
  return { runDir, logDir, workDir };
}

test('(a) lost docker create output resolves container by name and removes it', async (t) => {
  const dirs = makeTempDirs(t);
  let createdName;
  const runtime = containerRunner({
    ...dirs,
    onSpawnSync: (_cmd, args) => {
      if (args[0] === 'create') {
        createdName = args[args.indexOf('--name') + 1];
        return { status: 0, stdout: '\n', stderr: '' };
      }
      if (args[0] === 'inspect' && args[1] === '--type') {
        assert.equal(args.at(-1), createdName);
        return { status: 0, stdout: `${LOCATION_ID}\n`, stderr: '' };
      }
      if (args[0] === 'rm') {
        return { status: 0, stdout: `${LOCATION_ID}\n`, stderr: '' };
      }
      throw new Error(`Unexpected docker call: ${args.join(' ')}`);
    }
  });
  await assert.rejects(runtime.startLocation(), /invalid Location server container id/);
  assert.deepEqual(
    runtime.calls.map((c) => c.args[0]),
    ['create', 'inspect', 'rm']
  );
  assert.deepEqual(runtime.calls[2].args, ['rm', '-fv', LOCATION_ID]);
  assert.equal(runtime.state().locationContainer, undefined);
});

test('(a) lost docker create on port conflict with absent container retries cleanly', async (t) => {
  const dirs = makeTempDirs(t);
  let attempt = 0;
  const runtime = containerRunner({
    ...dirs,
    onSpawnSync: (_cmd, args) => {
      if (args[0] === 'create') {
        attempt += 1;
        if (attempt === 1) {
          return { status: 1, stdout: '', stderr: 'port is already allocated' };
        }
        return { status: 0, stdout: `${LOCATION_ID_2}\n`, stderr: '' };
      }
      if (args[0] === 'inspect' && args[1] === '--type') {
        return { status: 1, stdout: '', stderr: 'Error: No such object: missing' };
      }
      if (args[0] === 'cp' || args[0] === 'start') {
        return { status: 0, stdout: '', stderr: '' };
      }
      if (args[0] === 'inspect' && args.includes('{{.State.Running}}')) {
        return { status: 0, stdout: 'true\n', stderr: '' };
      }
      if (args[0] === 'inspect' && args.some((a) => a.includes('NetworkSettings.Ports'))) {
        return { status: 0, stdout: '28001\n', stderr: '' };
      }
      throw new Error(`Unexpected docker call: ${args.join(' ')}`);
    }
  });
  const started = await runtime.startLocation();
  assert.equal(started.endpoint, 'http://127.0.0.1:28001');
  assert.equal(runtime.state().locationContainer, LOCATION_ID_2);
  assert.equal(runtime.calls.filter((c) => c.args[0] === 'rm').length, 0);
});

test('(a) lost docker create with timed out rm keeps resolved id for final cleanup', async (t) => {
  const dirs = makeTempDirs(t);
  let rmCount = 0;
  const runtime = containerRunner({
    ...dirs,
    onSpawnSync: (_cmd, args) => {
      if (args[0] === 'create') {
        return { error: Object.assign(new Error('ETIMEDOUT'), { code: 'ETIMEDOUT' }), status: null, stdout: '', stderr: '' };
      }
      if (args[0] === 'inspect' && args[1] === '--type') {
        return { status: 0, stdout: `${LOCATION_ID}\n`, stderr: '' };
      }
      if (args[0] === 'rm') {
        rmCount += 1;
        if (rmCount === 1) {
          return { status: 1, stdout: '', stderr: 'permission denied' };
        }
        return { status: 0, stdout: `${LOCATION_ID}\n`, stderr: '' };
      }
      throw new Error(`Unexpected docker call: ${args.join(' ')}`);
    }
  });
  await assert.rejects(runtime.startLocation(), /ETIMEDOUT/);
  assert.equal(runtime.state().locationContainer, LOCATION_ID);
  assert.ok(runtime.stderr.some((line) => line.includes('permission denied')));
  await runtime.cleanup();
  assert.equal(rmCount, 2);
  assert.equal(runtime.state().locationContainer, undefined);
});

test('(a) lost Redis docker create resolves container by name and removes it', async (t) => {
  const dirs = makeTempDirs(t);
  let createdName;
  const runtime = containerRunner({
    ...dirs,
    onSpawnSync: (_cmd, args) => {
      if (args[0] === 'create') {
        createdName = args[args.indexOf('--name') + 1];
        return { status: 0, stdout: '', stderr: '' };
      }
      if (args[0] === 'inspect' && args[1] === '--type') {
        assert.equal(args.at(-1), createdName);
        return { status: 0, stdout: `${REDIS_ID}\n`, stderr: '' };
      }
      if (args[0] === 'rm') {
        return { status: 0, stdout: `${REDIS_ID}\n`, stderr: '' };
      }
      throw new Error(`Unexpected docker call: ${args.join(' ')}`);
    }
  });
  await assert.rejects(runtime.startRedis(), /invalid Redis container id/);
  assert.deepEqual(runtime.calls.map((c) => c.args[0]), ['create', 'inspect', 'rm']);
  assert.deepEqual(runtime.calls[2].args, ['rm', '-fv', REDIS_ID]);
  assert.equal(runtime.state().redisContainer, undefined);
});

test('(b) cp failure removes created location container immediately', async (t) => {
  const dirs = makeTempDirs(t);
  const runtime = containerRunner({
    ...dirs,
    onSpawnSync: (_cmd, args) => {
      if (args[0] === 'create') return { status: 0, stdout: `${LOCATION_ID}\n`, stderr: '' };
      if (args[0] === 'cp') return { status: 1, stdout: '', stderr: 'copy failed' };
      if (args[0] === 'rm') return { status: 0, stdout: `${LOCATION_ID}\n`, stderr: '' };
      throw new Error(`Unexpected docker call: ${args.join(' ')}`);
    }
  });
  await assert.rejects(runtime.startLocation(), /copy failed/);
  assert.deepEqual(runtime.calls.map((c) => c.args[0]), ['create', 'cp', 'rm']);
  assert.deepEqual(runtime.calls[2].args, ['rm', '-fv', LOCATION_ID]);
  assert.equal(runtime.state().locationContainer, undefined);
});

test('(b) start failure removes created location container immediately', async (t) => {
  const dirs = makeTempDirs(t);
  const runtime = containerRunner({
    ...dirs,
    onSpawnSync: (_cmd, args) => {
      if (args[0] === 'create') return { status: 0, stdout: `${LOCATION_ID}\n`, stderr: '' };
      if (args[0] === 'cp') return { status: 0, stdout: '', stderr: '' };
      if (args[0] === 'start') return { status: 1, stdout: '', stderr: 'start failed' };
      if (args[0] === 'rm') return { status: 0, stdout: `${LOCATION_ID}\n`, stderr: '' };
      throw new Error(`Unexpected docker call: ${args.join(' ')}`);
    }
  });
  await assert.rejects(runtime.startLocation(), /start failed/);
  assert.deepEqual(runtime.calls.map((c) => c.args[0]), ['create', 'cp', 'start', 'rm']);
  assert.deepEqual(runtime.calls[3].args, ['rm', '-fv', LOCATION_ID]);
  assert.equal(runtime.state().locationContainer, undefined);
});

test('(b) interruption after create skips cp/start and removes location container', async (t) => {
  const dirs = makeTempDirs(t);
  const runtime = containerRunner({
    ...dirs,
    onSpawnSync: (_cmd, args, _options, ctl) => {
      if (args[0] === 'create') {
        ctl.setStopSignal('SIGTERM');
        return { status: 0, stdout: `${LOCATION_ID}\n`, stderr: '' };
      }
      if (args[0] === 'rm') return { status: 0, stdout: `${LOCATION_ID}\n`, stderr: '' };
      throw new Error(`Unexpected docker call after SIGTERM: ${args.join(' ')}`);
    }
  });
  await assert.rejects(runtime.startLocation(), /is stopping/);
  assert.deepEqual(runtime.calls.map((c) => c.args[0]), ['create', 'rm']);
  assert.deepEqual(runtime.calls[1].args, ['rm', '-fv', LOCATION_ID]);
  assert.equal(runtime.state().locationContainer, undefined);
});

test('(b) cp failure with timed out rm retains id for retry in final cleanup', async (t) => {
  const dirs = makeTempDirs(t);
  let rmCount = 0;
  const runtime = containerRunner({
    ...dirs,
    onSpawnSync: (_cmd, args) => {
      if (args[0] === 'create') return { status: 0, stdout: `${LOCATION_ID}\n`, stderr: '' };
      if (args[0] === 'cp') return { status: 1, stdout: '', stderr: 'cp failed' };
      if (args[0] === 'rm') {
        rmCount += 1;
        if (rmCount === 1) {
          return { error: Object.assign(new Error('ETIMEDOUT'), { code: 'ETIMEDOUT' }), status: null, stdout: '', stderr: '' };
        }
        return { status: 0, stdout: `${LOCATION_ID}\n`, stderr: '' };
      }
      throw new Error(`Unexpected docker call: ${args.join(' ')}`);
    }
  });
  await assert.rejects(runtime.startLocation(), /cp failed/);
  assert.equal(runtime.state().locationContainer, LOCATION_ID);
  await runtime.cleanup();
  assert.equal(rmCount, 2);
  assert.equal(runtime.state().locationContainer, undefined);
});

test('(b) port mismatch with failed rm keeps id without double removal and retries on cleanup', async (t) => {
  for (const kind of ['location', 'redis']) {
    const dirs = makeTempDirs(t);
    const expectedId = kind === 'location' ? LOCATION_ID : REDIS_ID;
    let rmCount = 0;
    const runtime = containerRunner({
      ...dirs,
      onSpawnSync: (_cmd, args) => {
        if (args[0] === 'create') return { status: 0, stdout: `${expectedId}\n`, stderr: '' };
        if (args[0] === 'cp' || args[0] === 'start') return { status: 0, stdout: '', stderr: '' };
        if (args[0] === 'inspect' && args.includes('{{.State.Running}}')) {
          return { status: 0, stdout: 'false\n', stderr: '' };
        }
        if (args[0] === 'inspect' && args.some((a) => a.includes('NetworkSettings.Ports'))) {
          return { status: 0, stdout: '28000\n', stderr: '' };
        }
        if (args[0] === 'rm') {
          rmCount += 1;
          if (rmCount === 1) return { status: 1, stdout: '', stderr: 'daemon busy' };
          return { status: 0, stdout: `${expectedId}\n`, stderr: '' };
        }
        throw new Error(`Unexpected docker call: ${args.join(' ')}`);
      }
    });
    const starter = kind === 'location' ? runtime.startLocation : runtime.startRedis;
    await assert.rejects(starter(), /docker rm -fv failed.*daemon busy/);
    assert.equal(rmCount, 1);
    const field = kind === 'location' ? 'locationContainer' : 'redisContainer';
    assert.equal(runtime.state()[field], expectedId);
    await runtime.cleanup();
    assert.equal(rmCount, 2);
    assert.equal(runtime.state()[field], undefined);
  }
});

test('(c) docker rm -fv failure on normal exit keeps id and fails main without PASS', async () => {
  const runtime = containerRunner({
    onSpawnSync: (_cmd, args) => {
      if (args[0] === 'create') return { status: 0, stdout: `${LOCATION_ID}\n`, stderr: '' };
      if (args[0] === 'cp' || args[0] === 'start') return { status: 0, stdout: '', stderr: '' };
      if (args[0] === 'inspect' && args.includes('{{.State.Running}}')) {
        return { status: 0, stdout: 'true\n', stderr: '' };
      }
      if (args[0] === 'inspect' && args.some((a) => a.includes('NetworkSettings.Ports'))) {
        return { status: 0, stdout: '28000\n', stderr: '' };
      }
      if (args[0] === 'rm') return { status: 1, stdout: '', stderr: 'daemon busy' };
      throw new Error(`Unexpected docker call: ${args.join(' ')}`);
    }
  });
  await assert.rejects(runtime.main(), new RegExp(`docker rm -fv failed for ${LOCATION_ID}: daemon busy`));
  assert.equal(runtime.state().locationContainer, LOCATION_ID);
  assert.equal(runtime.stdout.some((line) => line.includes('PASS')), false);
});

test('(c) docker rm -fv reporting No such container clears id and succeeds', async () => {
  const runtime = containerRunner({
    locationContainer: LOCATION_ID,
    onSpawnSync: (_cmd, args) => {
      assert.deepEqual([...args], ['rm', '-fv', LOCATION_ID]);
      return { status: 1, stdout: '', stderr: `Error response from daemon: No such container: ${LOCATION_ID}` };
    }
  });
  await runtime.cleanup();
  assert.equal(runtime.state().locationContainer, undefined);
});

test('(c) docker rm -fv error object is never treated as missing container', async () => {
  const runtime = containerRunner({
    locationContainer: LOCATION_ID,
    onSpawnSync: () => ({
      error: Object.assign(new Error('ETIMEDOUT'), { code: 'ETIMEDOUT' }),
      status: null,
      stdout: '',
      stderr: 'No such container'
    })
  });
  await assert.rejects(runtime.cleanup(), /ETIMEDOUT/);
  assert.equal(runtime.state().locationContainer, LOCATION_ID);
});

test('(c) cleanup failure after execution failure logs to stderr without masking original error', async () => {
  const runtime = containerRunner({
    runSample: async () => {
      throw new Error('scenario boom');
    },
    onSpawnSync: (_cmd, args) => {
      if (args[0] === 'create') return { status: 0, stdout: `${LOCATION_ID}\n`, stderr: '' };
      if (args[0] === 'cp' || args[0] === 'start') return { status: 0, stdout: '', stderr: '' };
      if (args[0] === 'inspect' && args.includes('{{.State.Running}}')) {
        return { status: 0, stdout: 'true\n', stderr: '' };
      }
      if (args[0] === 'inspect' && args.some((a) => a.includes('NetworkSettings.Ports'))) {
        return { status: 0, stdout: '28000\n', stderr: '' };
      }
      if (args[0] === 'rm') return { status: 1, stdout: '', stderr: 'cleanup exploded' };
      throw new Error(`Unexpected docker call: ${args.join(' ')}`);
    }
  });
  await assert.rejects(runtime.main(), /scenario boom/);
  assert.equal(runtime.state().locationContainer, LOCATION_ID);
  assert.ok(runtime.stderr.some((line) => line.includes('cleanup exploded')));
  assert.equal(runtime.stdout.some((line) => line.includes('PASS')), false);
});

test('(d) usesRedis=true attempts both Location and Redis cleanup when either rm fails', async () => {
  const cases = [
    { failId: REDIS_ID, expectRedisKept: true, expectLocationKept: false, detail: 'redis busy' },
    { failId: LOCATION_ID, expectRedisKept: false, expectLocationKept: true, detail: 'location busy' },
    { failId: 'both', expectRedisKept: true, expectLocationKept: true, detail: 'both busy' }
  ];
  for (const item of cases) {
    let createCount = 0;
    const runtime = containerRunner({
      usesRedis: true,
      onSpawnSync: (_cmd, args) => {
        if (args[0] === 'create') {
          createCount += 1;
          return { status: 0, stdout: `${createCount === 1 ? LOCATION_ID : REDIS_ID}\n`, stderr: '' };
        }
        if (args[0] === 'cp' || args[0] === 'start') return { status: 0, stdout: '', stderr: '' };
        if (args[0] === 'inspect' && args.includes('{{.State.Running}}')) {
          return { status: 0, stdout: 'true\n', stderr: '' };
        }
        if (args[0] === 'inspect' && args.some((a) => a.includes('NetworkSettings.Ports'))) {
          const port = args.some((a) => a.includes('2379/tcp')) ? '28000' : '28001';
          return { status: 0, stdout: `${port}\n`, stderr: '' };
        }
        if (args[0] === 'rm') {
          const id = args[2];
          if (item.failId === 'both' || id === item.failId) {
            return { status: 1, stdout: '', stderr: item.detail };
          }
          return { status: 0, stdout: `${id}\n`, stderr: '' };
        }
        throw new Error(`Unexpected docker call: ${args.join(' ')}`);
      }
    });
    let caught;
    try {
      await runtime.main();
    } catch (error) {
      caught = error;
    }
    assert.ok(caught instanceof Error, `Expected cleanup failure for ${item.failId}`);
    const rmCalls = runtime.calls.filter((c) => c.args[0] === 'rm').map((c) => c.args[2]);
    assert.deepEqual(rmCalls, [REDIS_ID, LOCATION_ID]);
    assert.equal(runtime.state().redisContainer, item.expectRedisKept ? REDIS_ID : undefined);
    assert.equal(runtime.state().locationContainer, item.expectLocationKept ? LOCATION_ID : undefined);
    if (item.failId === 'both') {
      assert.match(caught.message, new RegExp(REDIS_ID));
      assert.match(caught.message, new RegExp(LOCATION_ID));
    } else {
      assert.match(caught.message, new RegExp(item.failId));
      assert.match(caught.message, new RegExp(item.detail));
    }
    assert.equal(runtime.stdout.some((line) => line.includes('PASS')), false);
  }
});
