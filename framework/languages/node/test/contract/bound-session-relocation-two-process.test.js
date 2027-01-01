const assert = require('node:assert/strict');
const path = require('node:path');
const test = require('node:test');

const fixture = path.join(__dirname, 'fixtures', 'bound-session-relocation-process.js');

const { startChild, stopChildren } = require('./helpers/native-process-harness')(fixture);

test(
  'two processes deliver the post-Join push before exact command 44 route publication',
  { timeout: 30_000 },
  async (t) => {
    const children = [];
    t.after(async () => await stopChildren(children));
    const session = startChild(children, { role: 'session', signal: t.signal });
    const sessionReady = await session.ready;
    const target = startChild(children, { role: 'target', port: sessionReady.port, signal: t.signal });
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
