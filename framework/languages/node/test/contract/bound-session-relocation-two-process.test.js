const assert = require('node:assert/strict');
const path = require('node:path');
const test = require('node:test');

const fixture = path.join(__dirname, 'fixtures', 'bound-session-relocation-process.js');

const { forkFixture, stopChildren } = require('./helpers/native-process-harness')(fixture);

test(
  'two processes deliver the post-Join push before exact command 44 route publication',
  { timeout: 30_000 },
  async (t) => {
    const children = [];
    t.after(async () => await stopChildren(children));
    const session = startChild(children, 'session');
    const sessionReady = await session.ready;
    const target = startChild(children, 'target', sessionReady.port);
    const targetReady = await target.ready;
    assert.notEqual(sessionReady.pid, targetReady.pid);

    const sealed = await target.command('relocate');
    assert.equal(sealed.phase, 'sealed');
    assert.deepEqual(await session.command('status'), {
      writes: 0,
      command42: 1,
      command44: 0
    });
    const completion = await target.command('sendCompletion');
    assert.equal(
      completion.status,
      'submitted',
      'completion push has an immediate success terminal'
    );
    assert.deepEqual(
      await session.command('status'),
      { writes: 1, command42: 1, command44: 0 },
      'completion reaches the Session while its relocation seal is active'
    );

    assert.deepEqual(await target.command('commit'), {
      phase: 'committed',
      actorNodeRid: 'target'
    });
    assert.deepEqual(await session.command('status'), {
      writes: 1,
      command42: 1,
      command44: 1
    });
  }
);

function startChild(children, role, port) {
  const child = forkFixture(children, {
    ZLINK_TEST_ROLE: role,
    ...(port === undefined ? {} : { ZLINK_TEST_PORT: String(port) })
  });
  const pending = new Map();
  let nextId = 1;
  // Readiness ends with the child's ready, fatal or exit event; node:test bounds the whole wait.
  const ready = new Promise((resolve, reject) => {
    child.on('message', message => {
      if (message?.type === 'ready') resolve(message);
      else if (message?.type === 'fatal') reject(new Error(message.message));
    });
    child.once('exit', (code, signal) =>
      reject(new Error(`${role} exited before readiness: code=${code} signal=${signal}\n${child.logTail()}`)));
  });
  child.on('message', message => {
    if ((message?.type !== 'result' && message?.type !== 'error') || !pending.has(message.id)) return;
    const operation = pending.get(message.id);
    pending.delete(message.id);
    clearTimeout(operation.timer);
    if (message.type === 'error') operation.reject(new Error(message.message));
    else operation.resolve(message.value);
  });
  child.once('exit', (code, signal) => {
    const error = new Error(`${role} exited: code=${code} signal=${signal}\n${child.logTail()}`);
    for (const operation of pending.values()) {
      clearTimeout(operation.timer);
      operation.reject(error);
    }
    pending.clear();
  });
  return {
    child,
    ready,
    command(action) {
      const id = nextId++;
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          pending.delete(id);
          reject(new Error(`${role} command '${action}' timed out.\n${child.logTail()}`));
        }, 10_000);
        pending.set(id, { resolve, reject, timer });
        child.send({ id, action });
      });
    }
  };
}
