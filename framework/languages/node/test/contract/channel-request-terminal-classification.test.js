const { ServiceWireFrameworkErrorCode: code } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const { createPublisherRuntime } = require('./fixtures/publisher-runtime');
const assert = require('node:assert/strict');
const test = require('node:test');

test('ClientServer request checks flow creation once when disabled', async () => {
  const {
    ZLinkChannelOutboundOperations
  } = require('../../packages/framework/dist/runtime/channels/channel-outbound-operations');
  let checks = 0;
  const outbound = new ZLinkChannelOutboundOperations(
    {
      clientDealerForOutbound() {
        throw new Error('test failure');
      }
    },
    undefined,
    {
      flowCreationEnabled() {
        checks += 1;
        return false;
      },
      beginOutbound() {
        return undefined;
      }
    }
  );
  await assert.rejects(outbound.requestResult('orders', 'Get', {}, 100).pending);
  assert.equal(checks, 1);
});

const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkBackendResultError,
  RequestResult
} = require('../../packages/framework/dist/runtime/backend/runtime-values');

test('ClientServer request terminals map to the spec public kind (not collapsed to Unavailable)', async () => {
  const cases = [
    [RequestResult.TimedOut, framework.ZLinkFrameworkErrorKind.DeadlineExceeded],
    [RequestResult.NotFound, framework.ZLinkFrameworkErrorKind.Unavailable],
    [RequestResult.Terminated, framework.ZLinkFrameworkErrorKind.ShuttingDown],
    [RequestResult.ProtocolError, framework.ZLinkFrameworkErrorKind.ProtocolError],
    [RequestResult.InternalError, framework.ZLinkFrameworkErrorKind.InternalFailure],
    [RequestResult.Rejected, framework.ZLinkFrameworkErrorKind.Rejected],
    [RequestResult.Conflict, framework.ZLinkFrameworkErrorKind.Unavailable],
    [RequestResult.Busy, framework.ZLinkFrameworkErrorKind.Unavailable],
    [RequestResult.Backpressured, framework.ZLinkFrameworkErrorKind.DeadlineExceeded],
    [RequestResult.NotConnected, framework.ZLinkFrameworkErrorKind.Unavailable],
    [RequestResult.InvalidArgument, framework.ZLinkFrameworkErrorKind.InvalidOperation],
    [RequestResult.InvalidState, framework.ZLinkFrameworkErrorKind.InvalidOperation],
    [RequestResult.NotSupported, framework.ZLinkFrameworkErrorKind.InternalFailure]
  ];
  const {
    ZLinkChannelOutboundOperations
  } = require('../../packages/framework/dist/runtime/channels/channel-outbound-operations');
  for (const [result, expectedKind] of cases) {
    const outbound = new ZLinkChannelOutboundOperations(
      {
        clientDealerForOutbound: () => ({
          submitRequest: () => ({
            result: 0,
            admitted: Promise.resolve(),
            reply: Promise.reject(new ZLinkBackendResultError('request', result))
          })
        })
      },
      undefined,
      { flowCreationEnabled: () => false, beginOutbound: () => undefined }
    );
    await assert.rejects(
      () => outbound.requestResult('orders', 'Get', {}, 1000).pending,
      (error) => {
        assert.equal(
          error instanceof framework.ZLinkFrameworkException,
          true,
          `result ${result} should raise a framework exception`
        );
        assert.equal(error.kind, expectedKind, `result ${result} -> ${expectedKind}`);
        return true;
      }
    );
  }
});

test('request failures retain the Core terminal and classify submit results by meaning', () => {
  //  Core REQUEST result and errno classification belong to Core and the
  //  binding (core 03-errors §Result와 errno 대응). One Framework function
  //  classifies node/channel/stateful request failures: a binding REQUEST
  //  result is kept as is, while submit failures retain their Core meaning.
  const {
    requestFailureResult
  } = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
  const {
    ServiceWireProtocolError
  } = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
  const {
    OperationCancelledError,
    OperationTimeoutError
  } = require('../../packages/framework/dist/runtime/foundation/operation-registry');
  const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');

  for (const result of [
    RequestResult.TimedOut,
    RequestResult.NotFound,
    RequestResult.Terminated,
    RequestResult.Rejected,
    RequestResult.Busy,
    RequestResult.NotConnected,
    RequestResult.Backpressured,
    RequestResult.InternalError
  ]) {
    const cause = new ZLinkBackendResultError('request', result, 113);
    assert.deepEqual(
      requestFailureResult(cause),
      { terminalResult: result, failureCode: 0, cause },
      `Core request result ${result} is kept`
    );
  }
  for (const [result, terminalResult] of [
    [SubmitResult.Backpressured, RequestResult.NotConnected],
    [SubmitResult.NotConnected, RequestResult.NotConnected],
    [SubmitResult.NotFound, RequestResult.NotConnected],
    [SubmitResult.Terminated, RequestResult.Terminated],
    [SubmitResult.NotAdmitted, RequestResult.Rejected],
    [SubmitResult.InvalidArgument, RequestResult.InvalidArgument],
    [SubmitResult.InvalidState, RequestResult.InvalidState],
    [SubmitResult.NotSupported, RequestResult.NotSupported],
    [SubmitResult.InternalError, RequestResult.InternalError]
  ]) {
    const cause = new ZLinkBackendResultError('submit', result, 2);
    assert.deepEqual(requestFailureResult(cause), { terminalResult, failureCode: 0, cause });
  }

  //  Framework-owned failures. A reply that could not be decoded is a
  //  protocol failure (spec 32-framework-error-model:58-60, 91-92); the
  //  schema terminal-failure-integrity rule makes that pair 104+16.
  assert.deepEqual(requestFailureResult(new ServiceWireProtocolError('Invalid reply parts.')), {
    terminalResult: RequestResult.ProtocolError,
    failureCode: code.requestProtocolError
  });
  assert.deepEqual(requestFailureResult(new OperationTimeoutError(1n)), {
    terminalResult: RequestResult.TimedOut,
    failureCode: 0
  });
  assert.deepEqual(requestFailureResult(new OperationCancelledError(1n, 'closed')), {
    terminalResult: RequestResult.NotConnected,
    failureCode: 0
  });
  //  An unclassified exception is a Framework execution failure, not a
  //  transport disconnect.
  const cause = new Error('socket closed');
  assert.deepEqual(requestFailureResult(cause), {
    terminalResult: RequestResult.InternalError,
    failureCode: code.requestFailed,
    cause
  });
});

test('tokenless submit capacity refusal is Unavailable at either boundary', () => {
  const zlink = require('@zlink-systems/zlink');
  const {
    constants: {
      errno: { EAGAIN }
    }
  } = require('node:os');
  const {
    translateBindingResultError
  } = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-support');
  const {
    requestFailureResult
  } = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
  const {
    requestResultToPublicErrorKind
  } = require('../../packages/framework/dist/runtime/framework-errors-internal');
  const failure = new zlink.SubmitError(zlink.SubmitResult.Backpressured, EAGAIN);
  const immediate = requestFailureResult(translateBindingResultError(failure, 'submit'));
  const completionRefusal = requestFailureResult(translateBindingResultError(failure, 'completion'));

  assert.equal(
    requestResultToPublicErrorKind(immediate.terminalResult),
    framework.ZLinkFrameworkErrorKind.Unavailable
  );
  assert.notEqual(immediate.terminalResult, RequestResult.Backpressured);
  assert.equal(completionRefusal.terminalResult, immediate.terminalResult);
  assert.equal(
    requestResultToPublicErrorKind(completionRefusal.terminalResult),
    framework.ZLinkFrameworkErrorKind.Unavailable
  );
  const expired = requestFailureResult(new zlink.RequestError(zlink.RequestResult.TimedOut));
  assert.equal(expired.terminalResult, RequestResult.TimedOut);
  assert.equal(
    requestResultToPublicErrorKind(expired.terminalResult),
    framework.ZLinkFrameworkErrorKind.DeadlineExceeded
  );
});

test('one-way typed rejection and caller faults match request classification', async () => {
  const zlink = require('@zlink-systems/zlink');
  const { SubmitResult } = zlink;
  for (const [result, kind] of [
    [SubmitResult.NotAdmitted, framework.ZLinkFrameworkErrorKind.Rejected],
    [SubmitResult.InvalidState, framework.ZLinkFrameworkErrorKind.InvalidOperation],
    [SubmitResult.InvalidArgument, framework.ZLinkFrameworkErrorKind.InvalidOperation],
    [SubmitResult.InvalidHandle, framework.ZLinkFrameworkErrorKind.InvalidOperation],
    [SubmitResult.ThreadViolation, framework.ZLinkFrameworkErrorKind.InvalidOperation]
  ]) {
    const socket = {
      sendTimeoutMs: 10,
      sendHighWaterMark: 16,
      onSendReady() {},
      send() {
        return true;
      },
      async submit() {
        throw new ZLinkBackendResultError('submit', result);
      },
      disconnectPeer() {},
      recv() {
        return undefined;
      }
    };
    const stream = new framework.ZLinkManagedStream(socket, 'typed-submit-session');
    const message = zlink.Message.from('payload');
    try {
      await assert.rejects(
        () => stream.submitRaw(message),
        (error) => error.kind === kind
      );
    } finally {
      message.close();
    }
  }
});

test('raw router and dealer requests preserve the binding failure phase', async (t) => {
  const zlink = require('@zlink-systems/zlink');
  const {
    constants: {
      errno: { EAGAIN }
    }
  } = require('node:os');
  const {
    ZLinkNodeRawBindingPort
  } = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
  const {
    requestFailureResult
  } = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
  const originalCreateRouter = zlink.createRouterSocket;
  const originalCreateDealer = zlink.createDealerSocket;
  let phase = 'submit';
  const withControlledRequest = (socket) => {
    t.mock.method(socket, 'request', () => ({
      message() {
        return this;
      },
      timeout() {
        return this;
      },
      submit() {
        const failure = new zlink.SubmitError(zlink.SubmitResult.Backpressured, EAGAIN);
        if (phase === 'submit') throw failure;
        return { reply: Promise.reject(failure) };
      }
    }));
    return socket;
  };
  t.mock.method(zlink, 'createRouterSocket', (context) =>
    withControlledRequest(originalCreateRouter(context))
  );
  t.mock.method(zlink, 'createDealerSocket', (context) =>
    withControlledRequest(originalCreateDealer(context))
  );

  const context = zlink.createContext();
  const host = new ZLinkNodeRawBindingPort(context).createHost();
  const router = host.createRouter();
  const dealer = host.createDealer();
  t.after(() => {
    host.close();
    context.close();
  });
  for (const callRequest of [
    (onReply, onFailed) =>
      router.request('target', [Buffer.from('request')], 1000, onReply, onFailed),
    (onReply, onFailed) => {
      dealer.request([Buffer.from('request')], 1000).then(onReply, onFailed);
    }
  ]) {
    for (const [nextPhase, expected] of [
      ['submit', RequestResult.NotConnected],
      ['completion', RequestResult.NotConnected]
    ]) {
      phase = nextPhase;
      let error = null;
      if (nextPhase === 'submit') {
        let notified = false;
        try {
          callRequest(
            () => {
              notified = true;
            },
            () => {
              notified = true;
            }
          );
        } catch (failure) {
          error = failure;
        }
        assert.ok(error !== null, 'pre-submit failure must throw synchronously');
        assert.equal(notified, false, 'callbacks must not be notified on pre-submit failure');
      } else {
        error = await new Promise((resolve) => {
          callRequest(() => resolve(null), resolve);
        });
      }
      assert.equal(requestFailureResult(error).terminalResult, expected);
    }
  }
});

test('raw router and dealer requests consume the binding admission stage once', async (t) => {
  const zlink = require('@zlink-systems/zlink');
  const { constants: { errno: { EAGAIN } } } = require('node:os');
  const { ZLinkNodeRawBindingPort } = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
  const originalCreateRouter = zlink.createRouterSocket;
  const originalCreateDealer = zlink.createDealerSocket;
  let admitted;
  let submissions = 0;
  let admissionReads = 0;
  let replyReads = 0;
  const withControlledRequest = (socket) => {
    t.mock.method(socket, 'request', () => ({
      message() { return this; },
      timeout() { return this; },
      submit() {
        submissions += 1;
        return {
          result: zlink.SubmitResult.Backpressured,
          get admitted() {
            admissionReads += 1;
            return admitted.promise;
          },
          get reply() {
            replyReads += 1;
            return admitted.reply;
          }
        };
      }
    }));
    return socket;
  };
  t.mock.method(zlink, 'createRouterSocket', context => withControlledRequest(originalCreateRouter(context)));
  t.mock.method(zlink, 'createDealerSocket', context => withControlledRequest(originalCreateDealer(context)));
  const context = zlink.createContext();
  const host = new ZLinkNodeRawBindingPort(context).createHost();
  const ports = [
    () => new Promise((resolve, reject) => host.createRouter().request('target', [Buffer.from('request')], 1000, resolve, reject)),
    () => host.createDealer().request([Buffer.from('request')], 1000)
  ];
  t.after(() => { host.close(); context.close(); });

  for (const request of ports) {
    for (const failure of [false, true]) {
      let accept;
      admitted = {
        promise: new Promise((resolve, reject) => { accept = { resolve, reject }; }),
        reply: failure
          ? Promise.reject(new zlink.SubmitError(zlink.SubmitResult.Backpressured, EAGAIN))
          : Promise.resolve([])
      };
      let settled = false;
      const call = request().finally(() => { settled = true; });
      await Promise.resolve();
      assert.equal(settled, false, 'reply cannot finish before admission');
      if (failure) {
        accept.reject(new zlink.SubmitError(zlink.SubmitResult.Backpressured, EAGAIN));
        await assert.rejects(call);
      } else {
        accept.resolve();
        assert.deepEqual(await call, []);
      }
    }
  }
  assert.equal(submissions, 4);
  assert.equal(admissionReads, 4);
  assert.equal(replyReads, 4);
});

test('Logical Multicast preserves source refusal and zero-recipient statuses', async () => {
  const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
  const {
    ZLinkSubmitStatus
  } = require('../../packages/framework/dist/runtime/messaging/submission-result');
  const {
    ZLinkSpotNodeRuntimeManager
  } = require('../../packages/framework/dist/runtime/spots/spot-node-runtime-manager');
  const managerOptions = {
    detachedTaskRunner: {},
    errorSink: { reportRuntimeTaskException() { assert.fail('unexpected runtime task error'); } }
  };
  for (const [result, expected] of [
    [SubmitResult.NotAdmitted, ZLinkSubmitStatus.Backpressured],
    [SubmitResult.Backpressured, ZLinkSubmitStatus.Backpressured],
    [SubmitResult.NotFound, ZLinkSubmitStatus.Submitted]
  ]) {
    const manager = await createPublisherRuntime('test.mesh', {
      publish() {
        throw new ZLinkBackendResultError('submit', result);
      }
    }, managerOptions);
    assert.equal(
      manager.tryPublish('test.mesh', 'events', 'topic', 'PublicationEvent', { value: 1 }).status,
      expected
    );
  }
});

for (const [phase, expectedStatus, expectedKind] of [
  ['submit', 'routeNotConnected', framework.ZLinkFrameworkErrorKind.Unavailable],
  ['completion', 'routeNotConnected', framework.ZLinkFrameworkErrorKind.Unavailable]
]) {
  test(`STREAM capacity ${phase} preserves its public status and error kind`, async () => {
    const zlink = require('@zlink-systems/zlink');
    const {
      DefaultZLinkSessionSendCall
    } = require('../../packages/framework/dist/runtime/streams/session-calls');
    const socket = {
      onSendReady() {},
      async submit() {
        throw new ZLinkBackendResultError('submit', zlink.SubmitResult.Backpressured, undefined, {
          phase
        });
      }
    };
    const stream = new framework.ZLinkManagedStream(socket, 'capacity-phase-session');
    const message = zlink.Message.from('payload');
    try {
      assert.equal((await stream.submitRaw(message)).status, expectedStatus);
    } finally {
      message.close();
    }
    const call = new DefaultZLinkSessionSendCall(
      {
        stream,
        createJsonFrameMessage() {
          return zlink.Message.from('payload');
        }
      },
      { value: 'payload' }
    ).packetName('CapacityPhaseEvent');
    await assert.rejects(
      () => call.submit(),
      (error) => error.kind === expectedKind
    );
  });
}

test('EMSGSIZE detection is scoped to ClientServer while generic submit classification keeps InvalidOperation', async () => {
  const {
    constants: {
      errno: { EMSGSIZE, EINVAL }
    }
  } = require('node:os');
  const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
  const {
    classifySubmitResult,
    isMessageSizeExceededSubmitFailure,
    submitToRequestResult
  } = require('../../packages/framework/dist/runtime/messaging/submission-result');
  const {
    requestFailureResult
  } = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
  const {
    submitStreamRaw
  } = require('../../packages/framework/dist/runtime/streams/managed-stream');

  assert.equal(isMessageSizeExceededSubmitFailure(SubmitResult.InvalidArgument, EMSGSIZE), true);
  assert.equal(isMessageSizeExceededSubmitFailure(SubmitResult.InvalidArgument, EINVAL), false);
  assert.equal(
    submitToRequestResult(SubmitResult.InvalidArgument, 'submit'),
    RequestResult.InvalidArgument
  );

  const oversizedCause = new ZLinkBackendResultError(
    'submit',
    SubmitResult.InvalidArgument,
    EMSGSIZE,
    { phase: 'submit' }
  );
  assert.equal(requestFailureResult(oversizedCause).terminalResult, RequestResult.InvalidArgument);
  assert.throws(
    () => classifySubmitResult(SubmitResult.InvalidArgument, 'STREAM submit', 'submit', oversizedCause),
    (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
  );

  await assert.rejects(
    () =>
      submitStreamRaw(
        {
          async submit() {
            throw oversizedCause;
          }
        },
        'session-1',
        {}
      ),
    (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
  );

  const invalidCause = new ZLinkBackendResultError(
    'submit',
    SubmitResult.InvalidArgument,
    EINVAL,
    { phase: 'submit' }
  );
  assert.throws(
    () => classifySubmitResult(SubmitResult.InvalidArgument, 'One-way send', 'submit', invalidCause),
    (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.InvalidOperation
  );
});

test('ClientServer send and request map EMSGSIZE submit failure to Rejected', async () => {
  const zlink = require('@zlink-systems/zlink');
  const {
    constants: {
      errno: { EMSGSIZE }
    }
  } = require('node:os');
  const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
  const {
    ZLinkChannelOutboundOperations
  } = require('../../packages/framework/dist/runtime/channels/channel-outbound-operations');

  const oversizedError = () =>
    new ZLinkBackendResultError('submit', SubmitResult.InvalidArgument, EMSGSIZE, {
      phase: 'submit'
    });
  const dealer = {
    submitSend() {
      throw oversizedError();
    },
    submitRequest() {
      throw oversizedError();
    }
  };
  const sockets = {
    clientDealerForOutbound() {
      return dealer;
    }
  };
  const outbound = new ZLinkChannelOutboundOperations(
    sockets,
    undefined,
    {
      flowCreationEnabled() {
        return false;
      },
      beginOutbound() {
        return undefined;
      }
    }
  );

  await assert.rejects(
    () => outbound.send('orders', 'OversizedCommand', { text: 'too-big' }),
    (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.Rejected
  );
  await assert.rejects(
    () => outbound.requestResult('orders', 'OversizedRequest', { text: 'too-big' }, 1000).pending,
    (error) =>
      error instanceof framework.ZLinkFrameworkException &&
      error.kind === framework.ZLinkFrameworkErrorKind.Rejected
  );
});

test('Server reply exceeding client maxMsgSize (EMSGSIZE) sends a Rejected error reply', async () => {
  const zlink = require('@zlink-systems/zlink');
  const {
    constants: {
      errno: { EMSGSIZE }
    }
  } = require('node:os');
  const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
  const {
    ZLinkChannelRequestDispatcher
  } = require('../../packages/framework/dist/runtime/channels/channel-dispatchers');
  const {
    decodeChannelReply,
    encodeChannelEnvelopeParts,
    closeMessages
  } = require('../../packages/framework/dist/runtime/channels/channel-envelope');
  const {
    ZLinkDispatchErrorReporter
  } = require('../../packages/framework/dist/runtime/channels/dispatch-error-reporter');

  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors: new ZLinkDispatchErrorReporter(),
    handlers: new Map([
      [
        'LargeReplyRequest',
        {
          handler: {
            handle: () => ({ data: 'x'.repeat(256) })
          }
        }
      ]
    ])
  });

  const requestParts = encodeChannelEnvelopeParts(
    1, // ZLinkChannelMessageKind.Request
    'orders',
    'LargeReplyRequest',
    { ok: true },
    undefined,
    undefined,
    undefined,
    'corr-emsgsize-1',
    false,
    undefined,
    'record'
  );

  const submittedReplies = [];
  let replyAttempts = 0;
  const router = {
    reply() {
      const buffered = [];
      return {
        message(part) {
          buffered.push(part);
          return this;
        },
        submit() {
          replyAttempts += 1;
          if (replyAttempts === 1) {
            throw new ZLinkBackendResultError('submit', SubmitResult.InvalidArgument, EMSGSIZE, {
              phase: 'submit'
            });
          }
          submittedReplies.push(buffered);
          return true;
        }
      };
    }
  };

  try {
    await dispatcher.dispatch(
      {
        parts: requestParts,
        routingId: 'client-1',
        replyToken: 'token-1'
      },
      router
    );
  } finally {
    closeMessages(requestParts);
  }

  assert.equal(replyAttempts, 2, 'server must follow an EMSGSIZE reply rejection with an Error reply');
  assert.equal(submittedReplies.length, 1);
  try {
    assert.throws(
      () => decodeChannelReply(submittedReplies[0], undefined, undefined, undefined, true),
      (error) =>
        error instanceof framework.ZLinkFrameworkException &&
        error.kind === framework.ZLinkFrameworkErrorKind.Rejected &&
        error.origin === 'framework'
    );
  } finally {
    closeMessages(submittedReplies[0]);
  }
});
