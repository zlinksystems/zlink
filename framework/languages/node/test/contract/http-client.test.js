/* SPDX-License-Identifier: Apache-2.0 */
'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const https = require('node:https');
const net = require('node:net');
const tls = require('node:tls');
const zlib = require('node:zlib');
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const protobuf = require('protobufjs');

const { ZLinkHttpClient } = require('../../packages/http-client/dist');
const { ZLinkFrameworkException, ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
const frameworkInternal = require('../../packages/framework/dist/internal');
const frameworkIntegration = require('../../packages/framework/dist/nest-integration');
const { createPbjsFixture } = require('./helpers/pbjs-fixture');

const TLS_DIR = path.join(__dirname, '..', 'fixtures', 'tls');
const tlsPath = (name) => path.join(TLS_DIR, name);

test('standalone HTTP request exposes typed response terminators but no server-only yield', async () => {
  const server = await startServer((_req, res) => {
    res.setHeader('content-type', 'application/json');
    res.end(JSON.stringify({ ok: true }));
  });
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  try {
    const call = client.get('/terminators');
    assert.equal(typeof call.submit, 'function');
    assert.equal(typeof call.fetch, 'function');
    assert.equal(typeof call.submitRaw, 'function');
    assert.equal(typeof call.yield, 'undefined');
  } finally {
    await client.close();
    await server.close();
  }
});

test('HTTP submit retains a Spot turn while yield releases and resumes it', async () => {
  const releases = [];
  const server = await startServer(async (_req, res) => {
    await new Promise((resolve) => releases.push(resolve));
    res.setHeader('content-type', 'application/json');
    res.end(JSON.stringify({ ok: true }));
  });
  const runtimeErrors = [];
  const scheduler = frameworkIntegration.createIntegrationHttpExecutionScheduler({
    errorSink: { reportRuntimeTaskException: (_task, error) => runtimeErrors.push(error) }
  });
  const client = ZLinkHttpClient.create(server.baseUrl).executionScheduler(scheduler).build();
  const serial = new frameworkInternal.ZLinkSpotSerialTurnExecutor();
  try {
    const retainedEvents = [];
    const retained = serial.execute(async () => {
      retainedEvents.push('handler:start');
      await client.get('/retained').submit();
      retainedEvents.push('handler:reply');
    });
    const retainedNext = serial.execute(() => retainedEvents.push('next'));
    await waitFor(() => releases.length === 1);
    assert.deepEqual(retainedEvents, ['handler:start']);
    releases.shift()();
    await Promise.all([retained, retainedNext]);
    assert.deepEqual(retainedEvents, ['handler:start', 'handler:reply', 'next']);

    const yieldedEvents = [];
    const yielded = serial.execute(async () => {
      yieldedEvents.push('handler:start');
      await client.get('/yielded').yield();
      yieldedEvents.push('handler:reply');
    });
    const yieldedNext = serial.execute(() => yieldedEvents.push('next'));
    await waitFor(() => releases.length === 1);
    assert.deepEqual(yieldedEvents, ['handler:start', 'next']);
    releases.shift()();
    await Promise.all([yielded, yieldedNext]);
    assert.deepEqual(yieldedEvents, ['handler:start', 'next', 'handler:reply']);
    assert.deepEqual(runtimeErrors, []);
  } finally {
    await client.close();
    await server.close();
  }
});

test('HTTP callback completion is posted as a new Spot turn', async () => {
  const server = await startServer((_req, res) => {
    res.setHeader('content-type', 'application/json');
    res.end(JSON.stringify({ ok: true }));
  });
  const scheduler = frameworkIntegration.createIntegrationHttpExecutionScheduler({});
  const client = ZLinkHttpClient.create(server.baseUrl).executionScheduler(scheduler).build();
  const serial = new frameworkInternal.ZLinkSpotSerialTurnExecutor();
  const events = [];
  let releaseTurn;
  const turnGate = new Promise((resolve) => { releaseTurn = resolve; });
  let callbackDone;
  const callback = new Promise((resolve) => { callbackDone = resolve; });
  try {
    const busy = serial.execute(async () => {
      events.push('handler:start');
      client.get('/callback').submit((error, response) => {
        assert.equal(error, undefined);
        assert.equal(response.body.ok, true);
        events.push('callback');
        callbackDone();
      });
      await turnGate;
      events.push('handler:end');
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.deepEqual(events, ['handler:start']);
    releaseTurn();
    await Promise.all([busy, callback]);
    assert.deepEqual(events, ['handler:start', 'handler:end', 'callback']);
  } finally {
    await client.close();
    await server.close();
  }
});

async function waitFor(predicate) {
  const deadline = Date.now() + 1000;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error('condition timed out');
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
}

function startServer(handler) {
  const server = http.createServer((req, res) => {
    Promise.resolve(handler(req, res)).catch(() => {
      try {
        res.statusCode = 500;
        res.end();
      } catch {
        /* ignore */
      }
    });
  });
  return listen(server).then((result) => ({
    ...result,
    onConnection(handler) { server.on('connection', handler); }
  }));
}

function startTlsServer(handler, { requireClientCert = false } = {}) {
  const server = https.createServer(
    {
      cert: fs.readFileSync(tlsPath('server-cert.pem')),
      key: fs.readFileSync(tlsPath('server-key.pem')),
      requestCert: requireClientCert,
      rejectUnauthorized: false,
    },
    (req, res) => {
      handler(req, res);
    },
  );
  return listen(server, true);
}

function startDelayedTlsServer(delayMs) {
  const certificate = fs.readFileSync(tlsPath('server-cert.pem'));
  const key = fs.readFileSync(tlsPath('server-key.pem'));
  const context = tls.createSecureContext({ cert: certificate, key });
  const server = https.createServer(
    {
      cert: certificate,
      key,
      SNICallback: (_serverName, callback) => {
        setTimeout(() => callback(null, context), delayMs);
      },
    },
    (_req, res) => res.end('ok'),
  );
  return listen(server, true);
}

function listen(server, isHttps = false) {
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      resolve({
        baseUrl: `${isHttps ? 'https' : 'http'}://127.0.0.1:${port}`,
        close: () => new Promise((done) => server.close(() => done())),
      });
    });
  });
}

function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
  });
}

test('dispatches each HTTP method', async () => {
  const seen = [];
  const server = await startServer((req, res) => {
    seen.push(req.method);
    res.end('{}');
  });
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  try {
    for (const verb of ['get', 'post', 'put', 'delete', 'patch', 'options']) {
      const r = await client[verb]('/r').submitRaw();
      assert.equal(r.status, 200);
    }
    assert.deepEqual(seen, ['GET', 'POST', 'PUT', 'DELETE', 'PATCH', 'OPTIONS']);
  } finally {
    await client.close();
    await server.close();
  }
});

test('HEAD returns status with empty body', async () => {
  const server = await startServer((req, res) => {
    res.setHeader('x-marker', 'present');
    res.end();
  });
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  try {
    const r = await client.head('/r').submitRaw();
    assert.equal(r.status, 200);
    assert.equal(r.body, '');
    assert.equal(r.headers['x-marker'], 'present');
  } finally {
    await client.close();
    await server.close();
  }
});

test('typed submit returns null for successful empty body responses', async () => {
  const server = await startServer((req, res) => {
    res.statusCode = 204;
    res.end();
  });
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  try {
    const r = await client.get('/empty').submit();
    assert.equal(r.status, 204);
    assert.equal(r.body, null);
    assert.equal(r.rawBody, '');
  } finally {
    await client.close();
    await server.close();
  }
});

test('percent-encodes query parameters', async () => {
  let rawUrl;
  const server = await startServer((req, res) => {
    rawUrl = req.url;
    res.end('{}');
  });
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  try {
    await client.get('/search').query('q', 'a b&c').query('k', 'v/w').submitRaw();
    assert.equal(rawUrl, '/search?q=a%20b%26c&k=v%2Fw');
  } finally {
    await client.close();
    await server.close();
  }
});

test('sends default and request headers', async () => {
  let auth;
  let trace;
  const server = await startServer((req, res) => {
    auth = req.headers['authorization'];
    trace = req.headers['x-trace'];
    res.end('{}');
  });
  const client = ZLinkHttpClient.create(server.baseUrl).defaultHeader('authorization', 'Bearer token-123').build();
  try {
    await client.get('/r').header('x-trace', 'abc').submitRaw();
    assert.equal(auth, 'Bearer token-123');
    assert.equal(trace, 'abc');
  } finally {
    await client.close();
    await server.close();
  }
});

test('typed JSON round trip', async () => {
  let received;
  const server = await startServer(async (req, res) => {
    received = JSON.parse(await readBody(req));
    res.setHeader('content-type', 'application/json');
    res.end(JSON.stringify({ id: 'game-7', ranked: true }));
  });
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  try {
    const body = await client.post('/games').body({ name: 'ranked-0611' }).fetch();
    assert.equal(received.name, 'ranked-0611');
    assert.equal(body.id, 'game-7');
    assert.equal(body.ranked, true);
  } finally {
    await client.close();
    await server.close();
  }
});

test('raw body sets content type', async () => {
  let contentType;
  let body;
  const server = await startServer(async (req, res) => {
    contentType = req.headers['content-type'];
    body = await readBody(req);
    res.end('{}');
  });
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  try {
    await client.post('/raw').body('plain text', 'text/plain').submitRaw();
    assert.equal(body, 'plain text');
    assert.equal(contentType, 'text/plain');
  } finally {
    await client.close();
    await server.close();
  }
});

test('form-urlencoded body', async () => {
  let contentType;
  let body;
  const server = await startServer(async (req, res) => {
    contentType = req.headers['content-type'];
    body = await readBody(req);
    res.end('{}');
  });
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  try {
    await client.post('/form').form('name', 'a b').form('city', 'x/y').submitRaw();
    assert.equal(contentType, 'application/x-www-form-urlencoded');
    assert.equal(body, 'name=a%20b&city=x%2Fy');
  } finally {
    await client.close();
    await server.close();
  }
});

test('multipart body', async () => {
  let contentType;
  let body;
  const server = await startServer(async (req, res) => {
    contentType = req.headers['content-type'];
    body = await readBody(req);
    res.end('{}');
  });
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  try {
    await client
      .post('/upload')
      .multipart('field', 'value')
      .multipartFile('file', 'a.txt', 'file-content', 'text/plain')
      .submitRaw();
    assert.ok(contentType.startsWith('multipart/form-data; boundary='));
    assert.ok(body.includes('name="field"'));
    assert.ok(body.includes('filename="a.txt"'));
    assert.ok(body.includes('file-content'));
  } finally {
    await client.close();
    await server.close();
  }
});

test('streaming upload sends all chunks', async () => {
  const captured = await new Promise((resolve) => {
    const server = net.createServer((socket) => {
      let buf = '';
      socket.on('data', (d) => {
        buf += d.toString('latin1');
        if (buf.includes('0\r\n\r\n')) {
          socket.write('HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}');
          socket.end();
          const bodyStart = buf.indexOf('\r\n\r\n') + 4;
          resolve({ raw: buf.slice(bodyStart), server });
        }
      });
    });
    server.listen(0, '127.0.0.1', async () => {
      const { port } = server.address();
      const client = ZLinkHttpClient.create(`http://127.0.0.1:${port}`).build();
      const chunks = ['part-1;', 'part-2;', 'part-3'].map((s) => Buffer.from(s));
      let i = 0;
      await client.post('/s').bodyStream(() => (i < chunks.length ? new Uint8Array(chunks[i++]) : null), 'application/octet-stream').submitRaw();
      await client.close();
    });
  });
  // de-chunk the captured body
  let body = '';
  let rest = captured.raw;
  for (;;) {
    const nl = rest.indexOf('\r\n');
    const size = parseInt(rest.slice(0, nl), 16);
    if (size === 0) break;
    body += rest.slice(nl + 2, nl + 2 + size);
    rest = rest.slice(nl + 2 + size + 2);
  }
  await new Promise((done) => captured.server.close(() => done()));
  assert.equal(body, 'part-1;part-2;part-3');
});

test('streaming download delivers chunks to sink', async () => {
  const server = await startServer((req, res) => {
    res.setHeader('content-type', 'text/plain');
    res.end('streamed-response-payload');
  });
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  try {
    let sink = '';
    const r = await client.get('/download').download((chunk) => {
      sink += Buffer.from(chunk).toString('utf8');
    });
    assert.equal(r.status, 200);
    assert.equal(r.body, '');
    assert.equal(sink, 'streamed-response-payload');
  } finally {
    await client.close();
    await server.close();
  }
});

test('typed HTTP status >= 400 is InternalFailure and raw status is preserved', async () => {
  let requests = 0;
  const server = await startServer((req, res) => {
    requests += 1;
    res.statusCode = Number(req.url.slice(1));
    res.end(JSON.stringify({ error: 'status failure' }));
  });
  const client = ZLinkHttpClient.create(server.baseUrl).retry(3).build();
  try {
    for (const status of [400, 404, 500, 599]) {
      await assert.rejects(
        () => client.get(`/${status}`).submit(),
        (e) => e instanceof ZLinkFrameworkException
          && e.kind === ZLinkFrameworkErrorKind.InternalFailure
          && e.message.includes(String(status)),
      );
      const raw = await client.get(`/${status}`).submitRaw();
      assert.equal(raw.status, status);
      assert.deepEqual(JSON.parse(raw.body), { error: 'status failure' });
    }
    assert.equal(requests, 8);
    const belowBoundary = await client.get('/399').submit();
    assert.equal(belowBoundary.status, 399);
    assert.deepEqual(belowBoundary.body, { error: 'status failure' });
    assert.equal(requests, 9);
  } finally {
    await client.close();
    await server.close();
  }
});

test('typed HTTP transport connection failure stays Unavailable', async () => {
  let connections = 0;
  const listener = net.createServer((socket) => {
    connections += 1;
    socket.destroy();
  });
  const server = await listen(listener);
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  try {
    await assert.rejects(
      () => client.get('/connection-failure').submit(),
      (e) => e instanceof ZLinkFrameworkException && e.kind === ZLinkFrameworkErrorKind.Unavailable,
    );
    assert.equal(connections, 1);
  } finally {
    await client.close();
    await server.close();
  }
});

test('malformed JSON throws payloadDecodeFailed', async () => {
  const server = await startServer((req, res) => {
    res.end('not-json');
  });
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  try {
    await assert.rejects(
      () => client.get('/x').submit(),
      (e) => e instanceof ZLinkFrameworkException && e.kind === ZLinkFrameworkErrorKind.ProtocolError,
    );
  } finally {
    await client.close();
    await server.close();
  }
});

test('follows redirect and rewrites POST to GET on 303', async () => {
  let finalMethod;
  const server = await startServer(async (req, res) => {
    if (req.url === '/start') {
      res.statusCode = 303;
      res.setHeader('location', '/result');
      res.end();
      return;
    }
    finalMethod = req.method;
    res.end(JSON.stringify({ id: 'game-1', ranked: false }));
  });
  const client = ZLinkHttpClient.create(server.baseUrl).followRedirects(3).build();
  try {
    const r = await client.post('/start').body({ name: 'x' }).submit();
    assert.equal(finalMethod, 'GET');
    assert.equal(r.body.id, 'game-1');
  } finally {
    await client.close();
    await server.close();
  }
});

test('preserves authorization on same-origin redirect', async () => {
  let authAtResult;
  const server = await startServer((req, res) => {
    if (req.url === '/start') {
      res.statusCode = 307;
      res.setHeader('location', '/result');
      res.end();
      return;
    }
    authAtResult = req.headers['authorization'];
    res.end('{}');
  });
  const client = ZLinkHttpClient.create(server.baseUrl).bearerToken('secret').followRedirects(3).build();
  try {
    await client.get('/start').submitRaw();
    assert.equal(authAtResult, 'Bearer secret');
  } finally {
    await client.close();
    await server.close();
  }
});

test('strips authorization on cross-origin redirect', async () => {
  let authAtOther;
  const other = await startServer((req, res) => {
    authAtOther = req.headers['authorization'] ?? null;
    res.end('{}');
  });
  const origin = await startServer((req, res) => {
    res.statusCode = 307;
    res.setHeader('location', `${other.baseUrl}/result`);
    res.end();
  });
  const client = ZLinkHttpClient.create(origin.baseUrl).bearerToken('secret').followRedirects(3).build();
  try {
    await client.get('/start').submitRaw();
    assert.equal(authAtOther, null);
  } finally {
    await client.close();
    await origin.close();
    await other.close();
  }
});

test('redirect limit exceeded throws', async () => {
  const server = await startServer((req, res) => {
    res.statusCode = 302;
    res.setHeader('location', '/loop');
    res.end();
  });
  const client = ZLinkHttpClient.create(server.baseUrl).followRedirects(2).build();
  try {
    await assert.rejects(
      () => client.get('/loop').submitRaw(),
      (e) => e instanceof ZLinkFrameworkException && e.kind === ZLinkFrameworkErrorKind.ProtocolError,
    );
  } finally {
    await client.close();
    await server.close();
  }
});

test('redirect location format errors are ProtocolError and are not retried', async () => {
  let requests = 0;
  const server = await startServer((req, res) => {
    requests += 1;
    res.statusCode = 302;
    res.setHeader('location', req.url === '/malformed' ? 'http://[' : 'relative-target');
    res.end();
  });
  const client = ZLinkHttpClient.create(server.baseUrl).followRedirects(2).retry(3).build();
  try {
    for (const target of ['/malformed', '/unsupported']) {
      await assert.rejects(
        () => client.get(target).submitRaw(),
        (e) => e instanceof ZLinkFrameworkException && e.kind === ZLinkFrameworkErrorKind.ProtocolError,
      );
    }
    assert.equal(requests, 2);
  } finally {
    await client.close();
    await server.close();
  }
});

test('retries retriable transport failure', async () => {
  let connections = 0;
  const server = net.createServer((socket) => {
    connections++;
    if (connections <= 1) {
      socket.destroy(); // drop -> retriable transport error
      return;
    }
    socket.on('data', () => {
      socket.write('HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}');
      socket.end();
    });
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const { port } = server.address();
  const client = ZLinkHttpClient.create(`http://127.0.0.1:${port}`).retry(3).build();
  try {
    const r = await client.get('/r').submitRaw();
    assert.equal(r.status, 200);
    assert.ok(connections >= 2);
  } finally {
    await client.close();
    await new Promise((done) => server.close(() => done()));
  }
});

test('cookie jar round trip with path scope', async () => {
  let cookieAtScoped;
  let cookieAtRoot;
  const server = await startServer((req, res) => {
    if (req.url === '/login') {
      res.setHeader('set-cookie', 'session=abc; Path=/secure');
      res.end('{}');
    } else if (req.url === '/secure/data') {
      cookieAtScoped = req.headers['cookie'] ?? null;
      res.end('{}');
    } else {
      cookieAtRoot = req.headers['cookie'] ?? null;
      res.end('{}');
    }
  });
  const client = ZLinkHttpClient.create(server.baseUrl).cookies().build();
  try {
    await client.get('/login').submitRaw();
    await client.get('/secure/data').submitRaw();
    await client.get('/open').submitRaw();
    assert.equal(cookieAtScoped, 'session=abc');
    assert.equal(cookieAtRoot, null);
  } finally {
    await client.close();
    await server.close();
  }
});

for (const encoding of ['gzip', 'deflate']) {
  test(`transparently decodes ${encoding} response`, async () => {
    const payload = JSON.stringify({ id: 42, name: 'Compressed' });
    const server = await startServer((req, res) => {
      const compressed = encoding === 'gzip' ? zlib.gzipSync(payload) : zlib.deflateSync(payload);
      res.setHeader('content-type', 'application/json');
      res.setHeader('content-encoding', encoding);
      res.end(compressed);
    });
    const client = ZLinkHttpClient.create(server.baseUrl).compression().build();
    try {
      const r = await client.get('/data').submit();
      assert.equal(r.body.id, 42);
      assert.equal(r.headers['content-encoding'], undefined);
    } finally {
      await client.close();
      await server.close();
    }
  });
}

test('basic and bearer auth set authorization header', async () => {
  const seen = [];
  const server = await startServer((req, res) => {
    seen.push(req.headers['authorization']);
    res.end('{}');
  });
  try {
    const basic = ZLinkHttpClient.create(server.baseUrl).basicAuth('aria', 'secret').build();
    await basic.get('/a').submitRaw();
    await basic.close();
    const bearer = ZLinkHttpClient.create(server.baseUrl).bearerToken('tok-9').build();
    await bearer.get('/b').submitRaw();
    await bearer.close();
    assert.equal(seen[0], 'Basic ' + Buffer.from('aria:secret').toString('base64'));
    assert.equal(seen[1], 'Bearer tok-9');
  } finally {
    await server.close();
  }
});

test('secure cookie not sent over http and Max-Age=0 deletes', async () => {
  let cookieAfterSecure;
  let cookieAfterDelete;
  const server = await startServer((req, res) => {
    if (req.url === '/set') {
      res.setHeader('set-cookie', ['sid=abc; Secure', 'keep=1']);
      res.end('{}');
    } else if (req.url === '/c1') {
      cookieAfterSecure = req.headers['cookie'] ?? null;
      res.setHeader('set-cookie', 'keep=; Max-Age=0');
      res.end('{}');
    } else {
      cookieAfterDelete = req.headers['cookie'] ?? null;
      res.end('{}');
    }
  });
  const client = ZLinkHttpClient.create(server.baseUrl).cookies().build();
  try {
    await client.get('/set').submitRaw();
    await client.get('/c1').submitRaw();
    await client.get('/c2').submitRaw();
    assert.equal(cookieAfterSecure, 'keep=1');
    assert.equal(cookieAfterDelete, null);
  } finally {
    await client.close();
    await server.close();
  }
});

test('compressed malformed body throws payloadDecodeFailed', async () => {
  const server = await startServer((req, res) => {
    res.setHeader('content-encoding', 'gzip');
    res.end(Buffer.from([1, 2, 3, 4, 5, 6, 7, 8]));
  });
  const client = ZLinkHttpClient.create(server.baseUrl).compression().build();
  try {
    await assert.rejects(
      () => client.get('/bad').submitRaw(),
      (e) => e instanceof ZLinkFrameworkException && e.kind === ZLinkFrameworkErrorKind.ProtocolError,
    );
  } finally {
    await client.close();
    await server.close();
  }
});

test('timeout throws a retriable failure', async () => {
  const server = await startServer(async (req, res) => {
    await new Promise((r) => setTimeout(r, 500));
    res.end('{}');
  });
  const client = ZLinkHttpClient.create(server.baseUrl).timeout(80).build();
  try {
    await assert.rejects(
      () => client.get('/slow').submitRaw(),
      (e) => e instanceof ZLinkFrameworkException
        && e.kind === ZLinkFrameworkErrorKind.DeadlineExceeded
        && !('isRetriable' in e),
    );
  } finally {
    await client.close();
    await server.close();
  }
});

// One attempt must end by its own timeout in every stage, and the elapsed
// time must show the deadline was the attempt budget rather than a hang.
async function expectAttemptDeadlineExceeded(run, timeoutMs) {
  const startedAt = Date.now();
  let hardTimer;
  const hardLimit = new Promise((_resolve, reject) => {
    hardTimer = setTimeout(
      () => reject(new Error(`request did not finish within ${timeoutMs + 2000}ms`)),
      timeoutMs + 2000,
    );
  });
  try {
    await assert.rejects(
      () => Promise.race([run(), hardLimit]),
      (e) =>
        e instanceof ZLinkFrameworkException &&
        e.kind === ZLinkFrameworkErrorKind.DeadlineExceeded &&
        e.cause &&
        e.cause.name === 'TimeoutError',
    );
  } finally {
    clearTimeout(hardTimer);
  }
  const elapsedMs = Date.now() - startedAt;
  assert.ok(elapsedMs >= timeoutMs - 25, `elapsed=${elapsedMs}ms is below timeout ${timeoutMs}ms`);
  assert.ok(elapsedMs < timeoutMs + 2000, `elapsed=${elapsedMs}ms exceeds timeout ${timeoutMs}ms`);
}

function startRawStalledServer(onRequest) {
  const sockets = new Set();
  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
    socket.on('error', () => {});
    let received = Buffer.alloc(0);
    socket.on('data', (chunk) => {
      received = Buffer.concat([received, chunk]);
      onRequest(socket, received);
    });
  });
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      resolve({
        port: server.address().port,
        close: () =>
          new Promise((done) => {
            for (const socket of sockets) socket.destroy();
            server.close(() => done());
          }),
      });
    });
  });
}

test('request timeout covers a stalled response body', { timeout: 15000 }, async () => {
  const server = await startRawStalledServer((socket, received) => {
    if (received.includes('\r\n\r\n') && !socket.writableEnded) {
      socket.write(
        'HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 1024\r\nConnection: keep-alive\r\n\r\nx',
      );
    }
  });
  const client = ZLinkHttpClient.create(`http://127.0.0.1:${server.port}`).timeout(150).build();
  try {
    await expectAttemptDeadlineExceeded(() => client.get('/stalled').submitRaw(), 150);
  } finally {
    await client.close();
    await server.close();
  }
});

test('request timeout covers redirect hops within one attempt', { timeout: 15000 }, async () => {
  let hops = 0;
  const server = await startServer(async (_req, res) => {
    await new Promise((resolve) => setTimeout(resolve, 120));
    hops += 1;
    if (hops === 1) {
      res.setHeader('location', '/second');
      res.statusCode = 302;
      res.end('');
    } else {
      res.end('{}');
    }
  });
  const client = ZLinkHttpClient.create(server.baseUrl)
    .timeout(200)
    .followRedirects(2)
    .build();
  try {
    await expectAttemptDeadlineExceeded(() => client.get('/first').submitRaw(), 200);
  } finally {
    await client.close();
    await server.close();
  }
});

test('request timeout budget covers connection setup', { timeout: 15000 }, async () => {
  const server = await startRawStalledServer(() => {});
  const client = ZLinkHttpClient.create(`https://127.0.0.1:${server.port}`)
    .timeout(150)
    .trustCertificateFile(tlsPath('server-cert.pem'))
    .build();
  try {
    await expectAttemptDeadlineExceeded(() => client.get('/secure').submitRaw(), 150);
  } finally {
    await client.close();
    await server.close();
  }
});

test('request timeout budget covers proxied connection setup', { timeout: 15000 }, async () => {
  const target = await startTlsServer((_req, res) => {
    res.end('{}');
  });
  const proxy = await startRawStalledServer(() => {});
  const client = ZLinkHttpClient.create(target.baseUrl)
    .timeout(150)
    .trustCertificateFile(tlsPath('server-cert.pem'))
    .proxy(`http://127.0.0.1:${proxy.port}`)
    .build();
  try {
    await expectAttemptDeadlineExceeded(() => client.get('/secure').submitRaw(), 150);
  } finally {
    await client.close();
    await proxy.close();
    await target.close();
  }
});

test('HTTPS proxy tunnel preserves proxy authorization and keeps it away from the target', async () => {
  let proxyAuthorization;
  let targetProxyAuthorization;
  const target = await startTlsServer((req, res) => {
    targetProxyAuthorization = req.headers['proxy-authorization'];
    res.end('{}');
  });
  const proxy = await startConnectProxy((request) => {
    proxyAuthorization = request.headers['proxy-authorization'];
    return 200;
  });
  const token = `Basic ${Buffer.from('proxy-user:proxy-password').toString('base64')}`;
  const client = ZLinkHttpClient.create(target.baseUrl)
    .trustCertificateFile(tlsPath('server-cert.pem'))
    .proxy(`http://127.0.0.1:${proxy.port}`)
    .proxyBasicAuth('proxy-user', 'proxy-password')
    .build();
  try {
    const response = await client.get('/through-proxy').submitRaw();
    assert.equal(response.status, 200);
    assert.equal(proxyAuthorization, token);
    assert.equal(targetProxyAuthorization, undefined);
  } finally {
    await client.close();
    await proxy.close();
    await target.close();
  }
});

test('HTTP target traffic traverses the configured proxy with proxy authentication', async () => {
  let targetProxyAuthorization;
  const target = await startServer((req, res) => {
    targetProxyAuthorization = req.headers['proxy-authorization'];
    res.end('{}');
  });
  const proxy = await startConnectProxy(() => 200);
  const client = ZLinkHttpClient.create(target.baseUrl)
    .proxy(`http://127.0.0.1:${proxy.port}`)
    .proxyBasicAuth('proxy-user', 'proxy-password')
    .build();
  try {
    const response = await client.get('/through-proxy').submitRaw();
    assert.equal(response.status, 200);
    assert.equal(targetProxyAuthorization, undefined);
  } finally {
    await client.close();
    await proxy.close();
    await target.close();
  }
});

test('HTTPS proxy CONNECT rejection remains Unavailable with the undici cause', async () => {
  const target = await startTlsServer((_req, res) => res.end('{}'));
  const proxy = await startConnectProxy(() => 407);
  const client = ZLinkHttpClient.create(target.baseUrl)
    .trustCertificateFile(tlsPath('server-cert.pem'))
    .proxy(`http://127.0.0.1:${proxy.port}`)
    .build();
  try {
    await assert.rejects(client.get('/rejected').submitRaw(), (error) => {
      assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
      assert.match(error.cause?.message ?? '', /Proxy response \(407\) !== 200 when HTTP Tunneling/);
      return true;
    });
  } finally {
    await client.close();
    await proxy.close();
    await target.close();
  }
});

test('each retry receives its own timeout budget', { timeout: 60000 }, async () => {
  const target = await startRawStalledServer(() => {});
  const proxy = await startConnectProxy(() => 200);
  const directClient = ZLinkHttpClient.create(`https://127.0.0.1:${target.port}`)
    .timeout(900)
    .retry(2)
    .trustCertificateFile(tlsPath('server-cert.pem'))
    .build();
  const proxiedClient = ZLinkHttpClient.create(`https://127.0.0.1:${target.port}`)
    .timeout(900)
    .retry(2)
    .trustCertificateFile(tlsPath('server-cert.pem'))
    .proxy(`http://127.0.0.1:${proxy.port}`)
    .build();
  try {
    for (const [name, client] of [['direct', directClient], ['proxy', proxiedClient]]) {
      for (let repetition = 0; repetition < 3; repetition++) {
        const startedAt = Date.now();
        await assert.rejects(client.get('/stalled-tls').submitRaw(), (error) => {
          assert.equal(error.kind, ZLinkFrameworkErrorKind.DeadlineExceeded);
          return true;
        }, `${name} repetition ${repetition + 1}`);
        assert.ok(Date.now() - startedAt >= 2700, `${name} ended before all three attempt budgets`);
      }
    }
  } finally {
    await directClient.close();
    await proxiedClient.close();
    await proxy.close();
    await target.close();
  }
});

test('request timeout overrides preserve connection reuse', async () => {
  let connections = 0;
  const server = await startServer((_req, res) => res.end('{}'));
  server.onConnection(() => { connections++; });
  const client = ZLinkHttpClient.create(server.baseUrl).timeout(1000).build();
  try {
    for (let i = 0; i < 10; i++) {
      await client.get(`/reuse-${i}`).timeout(1200 + i).submitRaw();
      await new Promise(setImmediate);
    }
    assert.equal(connections, 1);
  } finally {
    await client.close();
    await server.close();
  }
});

test('an expired attempt leaves a reused connection available to its next request', async () => {
  const { ConnectionTracker } = require('../../packages/http-client/dist/runtime/connection-tracker');
  const { buildConnector } = require('undici');
  const tracker = new ConnectionTracker();
  const first = new AbortController();
  let original;
  const server = await startServer((req, res) => {
    if (req.url === '/first') {
      original = req.socket;
      res.end('first');
      return;
    }
    first.abort();
    setTimeout(() => res.end(req.socket === original ? 'reused' : 'new'), 50);
  });
  const dispatcher = tracker.client(server.baseUrl, { connect: buildConnector({}) });
  try {
    const response = await dispatcher.request({
      origin: server.baseUrl, path: '/first', method: 'GET', signal: first.signal
    });
    await response.body.text();
    const next = await dispatcher.request({
      origin: server.baseUrl, path: '/next', method: 'GET', signal: new AbortController().signal
    });
    assert.equal(await next.body.text(), 'reused');
  } finally {
    await dispatcher.destroy();
    await server.close();
  }
});

test('close releases pending connections', { timeout: 10000 }, () => {
  const clientPath = path.resolve(__dirname, '../../packages/http-client/dist');
  const certificatePath = tlsPath('server-cert.pem');
  const child = `
    const net = require('node:net');
    const { ZLinkHttpClient } = require(${JSON.stringify(clientPath)});
    (async () => {
      const server = net.createServer();
      await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
      const client = ZLinkHttpClient.create('https://127.0.0.1:' + server.address().port)
        .timeout(5000).trustCertificateFile(${JSON.stringify(certificatePath)}).build();
      const request = client.get('/stalled').submitRaw().catch(() => {});
      await new Promise((resolve) => server.once('connection', resolve));
      await client.close();
      await request;
      await new Promise((resolve) => server.close(resolve));
    })().catch((error) => { console.error(error); process.exitCode = 1; });
  `;
  execFileSync(process.execPath, ['-e', child], { timeout: 5000, stdio: 'pipe' });
});

test('close makes default and per-request timeout submissions Unavailable', async () => {
  const server = await startServer((_req, res) => res.end('{}'));
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  await client.close();
  try {
    for (const request of [client.get('/default'), client.get('/override').timeout(2000)]) {
      await assert.rejects(request.submitRaw(), (error) => {
        assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
        return true;
      });
    }
  } finally {
    await server.close();
  }
});

function startConnectProxy(onConnect) {
  const sockets = new Set();
  const server = net.createServer((clientSocket) => {
    sockets.add(clientSocket);
    clientSocket.on('close', () => sockets.delete(clientSocket));
    clientSocket.on('error', () => {});
    let buffered = Buffer.alloc(0);
    const onData = (chunk) => {
      buffered = Buffer.concat([buffered, chunk]);
      const end = buffered.indexOf('\r\n\r\n');
      if (end < 0) return;
      clientSocket.off('data', onData);
      const [requestLine, ...headerLines] = buffered.subarray(0, end).toString('latin1').split('\r\n');
      const headers = Object.fromEntries(headerLines.map((line) => {
        const separator = line.indexOf(':');
        return [line.slice(0, separator).toLowerCase(), line.slice(separator + 1).trim()];
      }));
      const statusCode = onConnect({ requestLine, headers });
      if (statusCode !== 200) {
        clientSocket.end(`HTTP/1.1 ${statusCode} Proxy Rejected\r\nContent-Length: 0\r\n\r\n`);
        return;
      }
      const targetProtocol = requestLine.startsWith('CONNECT ') ? 'https' : 'http';
      const target = new URL(`${targetProtocol}://${requestLine.split(' ')[1]}`);
      const upstream = net.connect(Number(target.port || 443), target.hostname, () => {
        clientSocket.write('HTTP/1.1 200 Connection Established\r\n\r\n');
        const remaining = buffered.subarray(end + 4);
        if (remaining.length > 0) upstream.write(remaining);
        clientSocket.pipe(upstream).pipe(clientSocket);
      });
      sockets.add(upstream);
      upstream.on('close', () => sockets.delete(upstream));
      upstream.on('error', () => {});
    };
    clientSocket.on('data', onData);
  });
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => resolve({
      port: server.address().port,
      close: () => new Promise((done) => {
        for (const socket of sockets) socket.destroy();
        server.close(done);
      })
    }));
  });
}

test('request timeout overrides a shorter client default during TLS setup', { timeout: 15000 }, async () => {
  const server = await startDelayedTlsServer(1200);
  const client = ZLinkHttpClient.create(server.baseUrl.replace('127.0.0.1', 'localhost'))
    .timeout(120)
    .trustCertificateFile(tlsPath('server-cert.pem'))
    .build();
  try {
    const response = await client.get('/delayed-tls').timeout(1500).submitRaw();
    assert.equal(response.status, 200);
  } finally {
    await client.close();
    await server.close();
  }
});

test('request timeout overrides a longer client default during TLS setup', { timeout: 15000 }, async () => {
  const server = await startDelayedTlsServer(300);
  const client = ZLinkHttpClient.create(server.baseUrl.replace('127.0.0.1', 'localhost'))
    .timeout(5000)
    .trustCertificateFile(tlsPath('server-cert.pem'))
    .build();
  try {
    await expectAttemptDeadlineExceeded(
      () => client.get('/delayed-tls').timeout(120).submitRaw(),
      120,
    );
  } finally {
    await client.close();
    await server.close();
  }
});

test('max response body size is enforced', async () => {
  const server = await startServer((req, res) => {
    res.setHeader('content-type', 'text/plain');
    res.end('x'.repeat(4096));
  });
  const client = ZLinkHttpClient.create(server.baseUrl).maxResponseBodySize(1024).build();
  try {
    await assert.rejects(
      () => client.get('/big').submitRaw(),
      (e) => e instanceof ZLinkFrameworkException && e.kind === ZLinkFrameworkErrorKind.Rejected,
    );
  } finally {
    await client.close();
    await server.close();
  }
});

test('streaming download max response body size is rejected', async () => {
  const server = await startServer((req, res) => {
    res.setHeader('content-type', 'text/plain');
    res.end('x'.repeat(4096));
  });
  const client = ZLinkHttpClient.create(server.baseUrl).maxResponseBodySize(1024).build();
  try {
    await assert.rejects(
      () => client.get('/big').download(() => {}),
      (e) => e instanceof ZLinkFrameworkException && e.kind === ZLinkFrameworkErrorKind.Rejected,
    );
  } finally {
    await client.close();
    await server.close();
  }
});

test('compressed decoded response body size is rejected', async () => {
  const server = await startServer((req, res) => {
    res.setHeader('content-encoding', 'gzip');
    res.end(zlib.gzipSync('x'.repeat(4096)));
  });
  const client = ZLinkHttpClient.create(server.baseUrl).maxResponseBodySize(1024).compression().build();
  try {
    await assert.rejects(
      () => client.get('/big').submitRaw(),
      (e) => e instanceof ZLinkFrameworkException && e.kind === ZLinkFrameworkErrorKind.Rejected,
    );
  } finally {
    await client.close();
    await server.close();
  }
});

test('non-blocking concurrency does not serialize requests', async () => {
  const server = await startServer(async (req, res) => {
    await new Promise((r) => setTimeout(r, 200));
    res.end('{}');
  });
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  try {
    const start = Date.now();
    const results = await Promise.all(Array.from({ length: 20 }, () => client.get('/r').submitRaw()));
    const elapsed = Date.now() - start;
    for (const r of results) {
      assert.equal(r.status, 200);
    }
    assert.ok(elapsed < 2000, `elapsed=${elapsed}`);
  } finally {
    await client.close();
    await server.close();
  }
});

test('validation rejects invalid configuration', () => {
  const isProtocolError = (e) =>
    e instanceof ZLinkFrameworkException && e.kind === ZLinkFrameworkErrorKind.ProtocolError;
  assert.throws(() => ZLinkHttpClient.create().build(), isProtocolError);
  assert.throws(() => ZLinkHttpClient.create('ftp://x').build(), isProtocolError);
  assert.throws(() => ZLinkHttpClient.create('http://h').timeout(0), isProtocolError);
  assert.throws(() => ZLinkHttpClient.create('http://h').proxy('https://p').build(), isProtocolError);
  assert.throws(() => ZLinkHttpClient.create('http://h').followRedirects(0), isProtocolError);
  assert.throws(() => ZLinkHttpClient.create('http://h').retry(0), isProtocolError);
});

test('validation rejects bad request configuration', async () => {
  const client = ZLinkHttpClient.create('http://127.0.0.1:1').build();
  assert.throws(() => client.get('no-slash'));
  assert.throws(
    () => client.post('/r').bodyStream(undefined, 'application/octet-stream'),
      (e) => e instanceof ZLinkFrameworkException && e.kind === ZLinkFrameworkErrorKind.ProtocolError,
  );
  await assert.rejects(
    () => client.get('/r').download(undefined),
    (e) => e instanceof ZLinkFrameworkException && e.kind === ZLinkFrameworkErrorKind.ProtocolError,
  );
  await assert.rejects(
    () => client.post('/r').body('a', 'text/plain').form('b', 'c').submitRaw(),
    (e) => e instanceof ZLinkFrameworkException && e.kind === ZLinkFrameworkErrorKind.ProtocolError,
  );
  await client.close();
});

test('trusts test certificate over https', async () => {
  const server = await startTlsServer((req, res) => {
    res.end('{}');
  });
  const client = ZLinkHttpClient.create(server.baseUrl).trustCertificateFile(tlsPath('server-cert.pem')).build();
  try {
    const r = await client.get('/secure').submitRaw();
    assert.equal(r.status, 200);
  } finally {
    await client.close();
    await server.close();
  }
});

test('untrusted https certificate is rejected', async () => {
  const server = await startTlsServer((req, res) => {
    res.end('{}');
  });
  const client = ZLinkHttpClient.create(server.baseUrl).trustCertificateFile(tlsPath('other-cert.pem')).build();
  try {
    await assert.rejects(() => client.get('/secure').submitRaw());
  } finally {
    await client.close();
    await server.close();
  }
});

test('presents client certificate for mTLS', async () => {
  let presentedCN;
  const server = await startTlsServer(
    (req, res) => {
      const cert = req.socket.getPeerCertificate();
      presentedCN = cert && cert.subject ? cert.subject.CN : undefined;
      res.end('{}');
    },
    { requireClientCert: true },
  );
  const client = ZLinkHttpClient.create(server.baseUrl)
    .trustCertificateFile(tlsPath('server-cert.pem'))
    .clientCertificateFile(tlsPath('client-cert.pem'), tlsPath('client-key.pem'))
    .build();
  try {
    const r = await client.get('/mtls').submitRaw();
    assert.equal(r.status, 200);
    assert.equal(presentedCN, 'zlink-test-client');
  } finally {
    await client.close();
    await server.close();
  }
});

test('typed HTTP body keeps the JSON.stringify result of an ordinary DTO', { timeout: 15000 }, async () => {
  const received = [];
  const server = await startServer(async (req, res) => {
    received.push(await readBody(req));
    res.end();
  });
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  class Ordinary {
    constructor() {
      this.text = 'ordinary';
    }
  }
  const values = [
    {
      date: new Date(0),
      missing: undefined,
      items: [undefined, () => 1, NaN, { toJSON: (key) => ({ key }) }],
      nested: { instance: new Ordinary(), bytes: new Uint8Array([1, 2]) }
    },
    { toJSON: () => 'root' },
    'text',
    null
  ];
  try {
    for (const value of values) await client.post('/json').body(value).submitRaw();
    assert.deepEqual(received, values.map((value) => JSON.stringify(value)));

    await client.post('/json').body(undefined).submitRaw();
    assert.equal(received.at(-1), '');

    const cycle = {};
    cycle.self = cycle;
    for (const value of [cycle, 1n, { id: 1n }]) {
      let expected;
      try {
        JSON.stringify(value);
      } catch (error) {
        expected = error;
      }
      assert.throws(() => client.post('/json').body(value), {
        name: 'TypeError',
        message: expected.message
      });
    }
  } finally {
    await client.close();
    await server.close();
  }
});

test('typed HTTP body refuses every generated Protobuf class before sending', { timeout: 60000 }, async (t) => {
  const generate = createPbjsFixture(t);
  const staticProbe = (name, options) => require(generate(name, options)).zlink.codec.generated.Probe;
  const classes = {
    reflection: protobuf
      .parse('syntax = "proto3"; package zlink.codec.generated; message Probe { string text = 1; }')
      .root.lookupType('zlink.codec.generated.Probe').ctor,
    'static with toJSON': staticProbe('http-probe.js', []),
    'static without toJSON': staticProbe('http-probe-no-convert.js', ['--no-convert'])
  };
  const shapes = {
    'value itself': (message) => message,
    field: (message) => ({ body: message }),
    'list value': (message) => [message],
    map: (message) => ({ items: { key: message } }),
    'two levels deep': (message) => ({ outer: { items: [null, { body: message }] } }),
    'result of toJSON': (message) => ({ body: { toJSON: () => message } })
  };
  let requests = 0;
  const server = await startServer((_req, res) => {
    requests += 1;
    res.end();
  });
  const client = ZLinkHttpClient.create(server.baseUrl).build();
  t.after(async () => {
    await client.close();
    await server.close();
  });
  for (const [className, Probe] of Object.entries(classes)) {
    for (const [shape, wrap] of Object.entries(shapes)) {
      await t.test(`${className} / ${shape}`, async () => {
        requests = 0;
        await assert.rejects(
          async () => client.post('/json').body(wrap(new Probe({ text: 'example' }))).submitRaw(),
          (error) => {
            assert.ok(error instanceof ZLinkFrameworkException, String(error));
            assert.equal(error.kind, ZLinkFrameworkErrorKind.ProtocolError);
            assert.match(error.message, /Protobuf message '(?:zlink\.codec\.generated\.)?Probe'/);
            return true;
          }
        );
        assert.equal(requests, 0);
      });
    }
  }
});
