const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');

const framework = require('../../packages/framework/dist');
const nestjs = require('../../packages/nestjs/dist');
const { waitForClientServerStatus } = require('./helpers/client-server-readiness');

const CHANNEL_NAME = 'large-payload';
const PAYLOAD_BYTES = 17 * 1024 * 1024;
const PATTERN_ALPHABET = Buffer.from(
  '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_'
);
const REQUEST_TIMEOUT_MS = 30_000;

function createPatternPayload(byteLength, seed) {
  const bytes = Buffer.allocUnsafe(byteLength);
  for (let i = 0; i < byteLength; i += 1) {
    bytes[i] = PATTERN_ALPHABET[(seed * 19 + i * 31 + (i >>> 8) * 17 + (i >>> 16) * 13) & 63];
  }
  return bytes.toString('ascii');
}

function sha256(value) {
  return createHash('sha256').update(value, 'utf8').digest('hex');
}

function assertExactPayload(actual, expected, expectedDigest, label) {
  assert.equal(typeof actual, 'string', `${label} payload must be a string`);
  assert.equal(actual.length, PAYLOAD_BYTES, `${label} string length mismatch`);
  assert.equal(Buffer.byteLength(actual, 'utf8'), PAYLOAD_BYTES, `${label} byte length mismatch`);
  assert.equal(sha256(actual), expectedDigest, `${label} SHA-256 digest mismatch`);
  assert.ok(actual === expected, `${label} content mismatch`);
}

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

class LargeSend {
  constructor(data) {
    this.data = data;
  }
}

class LargeRequest {
  constructor(data) {
    this.data = data;
  }
}

class LargeReply {
  constructor(data) {
    this.data = data;
  }
}

function createApp(configure, providers = []) {
  const builder = nestjs.zlinkFramework();
  builder.configureDispatch().messageFlow('normal');
  configure(builder.addClientServerChannel(CHANNEL_NAME));
  class AppModule {}
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers
  })(AppModule);
  return NestFactory.createApplicationContext(AppModule, { logger: false, abortOnError: false });
}

test('ClientServer with unset maxMessageSize delivers 17 MiB send, request, and reply intact', async () => {
  const sendPayload = createPatternPayload(PAYLOAD_BYTES, 1);
  const requestPayload = createPatternPayload(PAYLOAD_BYTES, 2);
  const replyPayload = createPatternPayload(PAYLOAD_BYTES, 3);
  const sendDigest = sha256(sendPayload);
  const requestDigest = sha256(requestPayload);
  const replyDigest = sha256(replyPayload);

  const sendReceived = deferred();
  const requestReceived = deferred();

  class LargeSendHandler {
    handle(message) {
      try {
        assertExactPayload(message.data, sendPayload, sendDigest, 'server send');
        sendReceived.resolve();
      } catch (error) {
        sendReceived.reject(error);
      }
    }
  }

  class LargeRequestHandler {
    handle(request) {
      try {
        assertExactPayload(request.data, requestPayload, requestDigest, 'server request');
        requestReceived.resolve();
      } catch (error) {
        requestReceived.reject(error);
        throw error;
      }
      return new LargeReply(replyPayload);
    }
  }

  const server = await createApp(
    (channel) => {
      channel
        .server()
        .listen(0)
        .addSendHandler('LargeSend', LargeSendHandler)
        .addRequestHandler('LargeRequest', LargeRequestHandler);
    },
    [LargeSendHandler, LargeRequestHandler]
  );

  let clientApp;
  try {
    const endpoint = server
      .get(nestjs.ZLINK_FRAMEWORK_RUNTIME)
      .getListenerStatus('clientServer', CHANNEL_NAME).endpoint;
    assert.ok(endpoint, 'server listener endpoint must be defined');

    clientApp = await createApp((channel) => {
      channel.client().connect(endpoint);
    });

    const csRuntime = clientApp.get(nestjs.ZLINK_CLIENT_SERVER_RUNTIME);
    await waitForClientServerStatus(
      csRuntime,
      CHANNEL_NAME,
      (status) => status.readyTargetCount === 1,
      10_000
    );

    const client = clientApp.get(nestjs.ZLINK_CHANNEL_CLIENT);

    const sendDone = Promise.all([
      client.sendToChannel(CHANNEL_NAME, new LargeSend(sendPayload)).submit(),
      sendReceived.promise
    ]);
    sendDone.catch(() => {});
    let timer;
    try {
      await Promise.race([
        sendDone,
        new Promise((_, reject) => {
          timer = setTimeout(
            () => reject(new Error('Timed out waiting for 17 MiB send delivery.')),
            REQUEST_TIMEOUT_MS
          );
        })
      ]);
    } finally {
      clearTimeout(timer);
    }

    requestReceived.promise.catch(() => {});
    const [reply] = await Promise.all([
      client
        .requestToChannel(CHANNEL_NAME, new LargeRequest(requestPayload))
        .timeout(REQUEST_TIMEOUT_MS)
        .submit(),
      requestReceived.promise
    ]);
    assertExactPayload(reply.data, replyPayload, replyDigest, 'client reply');

    assert.equal(
      clientApp.get(nestjs.ZLINK_FRAMEWORK_RUNTIME).status.state,
      framework.ZLinkFrameworkRuntimeState.Serving
    );
  } finally {
    try {
      if (clientApp !== undefined) {
        await clientApp.close();
      }
    } finally {
      await server.close();
    }
  }
});
