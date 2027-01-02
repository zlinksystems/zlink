const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const net = require('node:net');
const path = require('node:path');
const test = require('node:test');
const { createRouteChangeProxy } = require('./helpers/route-change-peer');

function waitClose(socket) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('Timed out waiting for socket close')), 5_000);
    socket.on('error', (error) => {
      if (error.code !== 'ECONNRESET' && error.code !== 'EPIPE') {
        clearTimeout(timer);
        reject(error);
      }
    });
    socket.once('close', () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

test('closes connections arriving before destination is set and forwards later connections', async () => {
  const proxy = await createRouteChangeProxy();
  const proxyAddress = new URL(proxy.endpoint);
  let echoServer;
  try {
    const earlyClient = net.connect(Number(proxyAddress.port), proxyAddress.hostname);
    await waitClose(earlyClient);

    echoServer = net.createServer((socket) => {
      socket.once('data', (chunk) => socket.end(chunk));
    });
    await new Promise((resolve) => echoServer.listen(0, '127.0.0.1', resolve));
    proxy.forwardTo(`tcp://127.0.0.1:${echoServer.address().port}`);

    const client = net.connect(Number(proxyAddress.port), proxyAddress.hostname);
    const reply = await new Promise((resolve, reject) => {
      const chunks = [];
      const timer = setTimeout(() => reject(new Error('Timed out waiting for echo reply')), 5_000);
      client.on('error', (error) => {
        clearTimeout(timer);
        reject(error);
      });
      client.on('data', (chunk) => chunks.push(chunk));
      client.once('end', () => {
        clearTimeout(timer);
        resolve(Buffer.concat(chunks).toString('utf8'));
      });
      client.write('ping');
    });
    client.destroy();
    assert.equal(reply, 'ping');
  } finally {
    if (echoServer) await new Promise((resolve) => echoServer.close(resolve));
    await proxy.close();
  }
});

test('surfaces upstream connection failures after destination is set', () => {
  const helperPath = path.resolve(__dirname, 'helpers/route-change-peer.js');
  const script = `
    const net = require('node:net');
    const { createRouteChangeProxy } = require(${JSON.stringify(helperPath)});
    (async () => {
      const probe = net.createServer();
      await new Promise((resolve) => probe.listen(0, '127.0.0.1', resolve));
      const closedPort = probe.address().port;
      await new Promise((resolve) => probe.close(resolve));
      const proxy = await createRouteChangeProxy();
      proxy.forwardTo('tcp://127.0.0.1:' + closedPort);
      const address = new URL(proxy.endpoint);
      const client = net.connect(Number(address.port), address.hostname);
      client.on('error', () => {});
    })();
  `;
  const result = spawnSync(process.execPath, ['-e', script], {
    encoding: 'utf8',
    timeout: 5_000
  });
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /ECONNREFUSED/);
});
