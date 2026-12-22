const assert = require('node:assert/strict');
const test = require('node:test');

const { logs, SeverityNumber } = require('@opentelemetry/api-logs');
const { LoggerProvider } = require('@opentelemetry/sdk-logs');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkChannelRequestDispatcher
} = require('../../packages/framework/dist/runtime/channels/channel-dispatchers');
const {
  decodeChannelReply,
  encodeChannelEnvelopeParts,
  closeMessages
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  ZLinkNodeBackendAdapterFactory
} = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-factory');
const {
  ZLinkDispatchErrorReporter
} = require('../../packages/framework/dist/runtime/channels/dispatch-error-reporter');

const capturedLogs = [];
const provider = new LoggerProvider({
  processors: [
    {
      onEmit(record) {
        capturedLogs.push({
          eventName: record.eventName,
          severityNumber: record.severityNumber,
          severityText: record.severityText,
          body: record.body,
          attributes: { ...record.attributes }
        });
      },
      forceFlush: async () => {},
      shutdown: async () => {}
    }
  ]
});
logs.setGlobalLoggerProvider(provider);

test('Wrong-channel request and send skip handlers, log every message with 4 fields at ERROR, and reply ProtocolError only to requests', async () => {
  capturedLogs.length = 0;
  let requestCalls = 0;
  let sendCalls = 0;
  const reported = [];
  const dispatchErrors = new ZLinkDispatchErrorReporter();
  const origReport = dispatchErrors.report.bind(dispatchErrors);
  dispatchErrors.report = (event) => {
    reported.push(event);
    return origReport(event);
  };

  let knownAddress = 'tcp://127.0.0.1:54321';
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors,
    peerAddress: (rid) => (String(rid) === 'client-9' ? knownAddress : undefined),
    handlers: new Map([
      ['Charge', { handler: { handle: () => { requestCalls += 1; return { ok: true }; } } }]
    ]),
    sendHandlers: new Map([
      ['Notify', { handler: { handle: () => { sendCalls += 1; } } }]
    ])
  });

  const submittedReplies = [];
  const router = {
    reply() {
      const buffered = [];
      return {
        message(part) {
          buffered.push(part);
          return this;
        },
        submit() {
          submittedReplies.push(buffered);
          return true;
        }
      };
    }
  };

  const wrongReq = encodeChannelEnvelopeParts(
    1, // Request
    'billing',
    'Charge',
    { amount: 10 },
    undefined,
    undefined,
    undefined,
    'corr-wrong-1',
    false,
    undefined,
    'record'
  );
  const wrongSend = encodeChannelEnvelopeParts(
    3, // Command
    'billing',
    'Notify',
    { amount: 10 },
    undefined,
    undefined,
    undefined,
    undefined,
    false,
    undefined,
    'record'
  );
  const wrongUnknownAddr = encodeChannelEnvelopeParts(
    3, // Command
    'billing',
    'Notify',
    { amount: 20 },
    undefined,
    undefined,
    undefined,
    undefined,
    false,
    undefined,
    'record'
  );

  try {
    await dispatcher.dispatch(
      { parts: wrongReq, routingId: 'client-9', replyToken: 'tok-wrong-1' },
      router
    );
    await dispatcher.dispatch(
      { parts: wrongSend, routingId: 'client-9', replyToken: null },
      router
    );
    knownAddress = undefined;
    await dispatcher.dispatch(
      { parts: wrongUnknownAddr, routingId: 'client-9', replyToken: null },
      router
    );
  } finally {
    closeMessages(wrongReq);
    closeMessages(wrongSend);
    closeMessages(wrongUnknownAddr);
  }

  assert.equal(requestCalls, 0);
  assert.equal(sendCalls, 0);
  assert.equal(submittedReplies.length, 1, 'only request receives ProtocolError reply');
  try {
    assert.throws(
      () => decodeChannelReply(submittedReplies[0], undefined, undefined, undefined, true),
      (error) =>
        error instanceof framework.ZLinkFrameworkException &&
        error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError &&
        error.origin === 'framework'
    );
  } finally {
    closeMessages(submittedReplies[0]);
  }

  const wrongChannelLogs = capturedLogs.filter(
    (entry) => entry.eventName === 'zlink.runtime.client_server.wrong_channel'
  );
  assert.equal(wrongChannelLogs.length, 3, 'every wrong-channel message must be logged without dedup');
  assert.equal(reported.length, 0, 'wrong-channel must not double-log via dispatchErrors.report');
  for (const entry of wrongChannelLogs) {
    assert.equal(entry.severityNumber, SeverityNumber.ERROR);
    assert.equal(entry.severityText, 'ERROR');
  }
  assert.deepEqual(wrongChannelLogs[0].attributes, {
    server_channel: 'orders',
    message_channel: 'billing',
    sender_rid: 'client-9',
    sender_address: 'tcp://127.0.0.1:54321'
  });
  assert.deepEqual(wrongChannelLogs[1].attributes, {
    server_channel: 'orders',
    message_channel: 'billing',
    sender_rid: 'client-9',
    sender_address: 'tcp://127.0.0.1:54321'
  });
  assert.deepEqual(wrongChannelLogs[2].attributes, {
    server_channel: 'orders',
    message_channel: 'billing',
    sender_rid: 'client-9',
    sender_address: 'unknown'
  });
});

test('Unexpected envelope kind follows unified reply-route-remains rule (ProtocolError reply or 1x drop)', async () => {
  const reported = [];
  const dispatchErrors = new ZLinkDispatchErrorReporter();
  const origReport = dispatchErrors.report.bind(dispatchErrors);
  dispatchErrors.report = (event) => {
    reported.push(event);
    return origReport(event);
  };
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors,
    handlers: new Map(),
    sendHandlers: new Map()
  });

  const submittedReplies = [];
  const router = {
    reply() {
      const buffered = [];
      return {
        message(part) {
          buffered.push(part);
          return this;
        },
        submit() {
          submittedReplies.push(buffered);
          return true;
        }
      };
    }
  };

  // Response (kind=2) arriving with replyToken + correlationId -> ProtocolError reply + 1x report
  const unexpectedWithRoute = encodeChannelEnvelopeParts(
    2, // Response
    'orders',
    'Echo',
    { v: 1 },
    undefined,
    undefined,
    undefined,
    'corr-unexp-1',
    false,
    undefined,
    'record'
  );
  // Publish (kind=4) arriving without replyToken -> drop + 1x report (no silent return)
  const unexpectedOneWay = encodeChannelEnvelopeParts(
    4, // Publish
    'orders',
    'Event',
    { v: 2 },
    undefined,
    'topic.a',
    undefined,
    undefined,
    false,
    undefined,
    'record'
  );

  try {
    await dispatcher.dispatch(
      { parts: unexpectedWithRoute, routingId: 'client-1', replyToken: 'tok-unexp' },
      router
    );
    await dispatcher.dispatch(
      { parts: unexpectedOneWay, routingId: 'client-1', replyToken: null },
      router
    );
  } finally {
    closeMessages(unexpectedWithRoute);
    closeMessages(unexpectedOneWay);
  }

  assert.equal(submittedReplies.length, 1);
  try {
    assert.throws(
      () => decodeChannelReply(submittedReplies[0], undefined, undefined, undefined, true),
      (error) =>
        error instanceof framework.ZLinkFrameworkException &&
        error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError &&
        error.origin === 'framework'
    );
  } finally {
    closeMessages(submittedReplies[0]);
  }
  assert.equal(reported.length, 2);
  assert.equal(reported[0].action, 'reply_error');
  assert.equal(reported[1].action, 'drop');
});

test('Live wrong-channel request keeps connection open and logs actual sender_rid and sender_address', async () => {
  const monitors = [];
  const backendAdapterFactory = new ZLinkNodeBackendAdapterFactory();
  const monitoring = backendAdapterFactory.createMonitoringAdapter();
  backendAdapterFactory.createMonitoringAdapter = () => ({
    openSocketMonitor(socket) {
      const monitor = monitoring.openSocketMonitor(socket);
      monitors.push(monitor);
      return monitor;
    }
  });
  capturedLogs.length = 0;
  const registration = framework.createFrameworkRegistration({
    channels: {
      orders: {
        server: { bind: 'tcp://127.0.0.1:0', routingId: 'srv-orders-live', weight: 100 },
        requestHandlers: [
          {
            packetName: 'Ping',
            handler: {
              handle(payload) {
                return { pong: payload.n };
              }
            }
          }
        ]
      }
    }
  });
  const host = new framework.ZLinkFrameworkRuntimeHost({ registration }, { backendAdapterFactory });
  await host.start();
  // The Server logs 'unknown' until Core reports the peer. This handler runs after the Server's own.
  const peerKnown = new Promise((resolve) => {
    for (const monitor of monitors)
      monitor.onEvent((event) => {
        if (event.readyEdge && String(event.routingId) === 'live-client-rid') resolve();
      });
  });
  const ctx = zlink.createContext();
  const dealer = zlink.createDealerSocket(ctx);
  dealer.options.linger = 0;
  dealer.setRoutingId(zlink.RoutingId.from('live-client-rid'));
  const poller = zlink.createPoller();
  const events = zlink.createPollEvents(4);
  poller.add(dealer, [zlink.PollEventFlag.PollIn, zlink.PollEventFlag.PollCompletion], 0);
  try {
    const endpoint = host.channelRuntime.clientServerServerSocket('orders').lastEndpoint;
    dealer.connect(endpoint);
    await peerKnown;

    const requestOnce = async (channelName, correlationId, n) => {
      const parts = encodeChannelEnvelopeParts(
        1,
        channelName,
        'Ping',
        { n },
        undefined,
        undefined,
        undefined,
        correlationId,
        false,
        undefined,
        'record'
      );
      const sub = dealer.request().message(parts[0]).timeout(3_000).submit();
      sub.admitted.catch(() => undefined);
      let settled = false;
      let result;
      let failure;
      const done = sub.reply.then(
        (replies) => { settled = true; result = replies; },
        (err) => { settled = true; failure = err; }
      );
      const deadline = Date.now() + 4_000;
      while (!settled && Date.now() < deadline) {
        poller.wait(events, 10);
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      await done;
      if (failure !== undefined) throw failure;
      try {
        return decodeChannelReply(result, undefined, undefined, undefined, true);
      } finally {
        closeMessages(result);
      }
    };

    // Wrong channel fails with ProtocolError...
    await assert.rejects(
      () => requestOnce('wrong-channel', 'corr-live-1', 1),
      (error) =>
        error instanceof framework.ZLinkFrameworkException &&
        error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError
    );
    // ...and the SAME connection stays open for a valid channel request.
    const okReply = await requestOnce('orders', 'corr-live-2', 2);
    assert.deepEqual(okReply, { pong: 2 });

    const wrongLogs = capturedLogs.filter(
      (entry) => entry.eventName === 'zlink.runtime.client_server.wrong_channel'
    );
    assert.equal(wrongLogs.length, 1);
    assert.equal(wrongLogs[0].attributes.server_channel, 'orders');
    assert.equal(wrongLogs[0].attributes.message_channel, 'wrong-channel');
    assert.equal(wrongLogs[0].attributes.sender_rid, 'live-client-rid');
    assert.match(wrongLogs[0].attributes.sender_address, /^tcp:\/\/127\.0\.0\.1:\d+$/);
  } finally {
    events.close();
    poller.close();
    dealer.close();
    ctx.close();
    await host.stop();
  }
});
