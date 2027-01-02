'use strict';

const assert = require('node:assert/strict');
const { setTimeout: delay } = require('node:timers/promises');
const test = require('node:test');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkNodeRawBindingPort
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
const { toBackendRoutingId } = require('../../packages/framework/dist/runtime/routing-id');

class EchoRequest {
  constructor(value) {
    this.value = value;
  }
}

class EchoNotice {
  constructor(value) {
    this.value = value;
  }
}

async function waitFor(predicate, message, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() >= deadline) assert.fail(typeof message === 'function' ? message() : message);
    await delay(10);
  }
}

async function verifyFixedRidPeerRoundTrip({ meshName, serverRid, clientRid, targetRid }) {
  const receivedNotices = [];
  const EchoRequestHandler = class EchoRequest {
    handle(payload) {
      return { value: `${payload.value}|echo` };
    }
  };
  const EchoNoticeHandler = class EchoNotice {
    handle(payload) {
      receivedNotices.push(payload.value);
    }
  };

  const serverReg = framework.createFrameworkRegistrationWithBuilder((builder) => {
    const mesh = builder.addRouteMesh(meshName).listen('tcp://127.0.0.1:0').routingId(serverRid);
    mesh.channel(meshName).server();
    mesh.addRouteRequestHandler(EchoRequestHandler);
    mesh.addRouteSendHandler(EchoNoticeHandler);
  });
  const serverHost = new framework.ZLinkFrameworkRuntimeHost({
    registration: serverReg,
    providerResolver: { resolve: (type) => new type() }
  });

  let clientHost;
  try {
    await serverHost.start();
    const serverEndpoint = serverHost.requireMeshNode(meshName).status().localEndpoint;

    const clientReg = framework.createFrameworkRegistrationWithBuilder((builder) => {
      const mesh = builder.addRouteMesh(meshName).listen('tcp://127.0.0.1:0').routingId(clientRid);
      mesh.channel(meshName).server();
      mesh.peerConnections().connect(targetRid, serverEndpoint);
    });
    clientHost = new framework.ZLinkFrameworkRuntimeHost({
      registration: clientReg,
      providerResolver: { resolve: (type) => new type() }
    });

    await clientHost.start();
    const routeMeshRuntime = clientHost.routeMeshRuntime;
    await waitFor(
      () => routeMeshRuntime.snapshot(meshName).readyPeerCount > 0,
      () =>
        `peer did not become ready for ${meshName}: ${JSON.stringify(routeMeshRuntime.snapshot(meshName))}`
    );

    const routeClient = new framework.DefaultZLinkRouteClient(
      clientReg,
      clientHost.routeTransport,
      clientHost.spotRouterChannelIdForMesh
    );
    const reply = await routeClient
      .requestToNode(meshName, targetRid, new EchoRequest('hello'))
      .timeout(5000)
      .submit();
    assert.deepEqual(reply, { value: 'hello|echo' });

    await routeClient.sendToNode(meshName, targetRid, new EchoNotice('ping')).submit();
    await waitFor(
      () => receivedNotices.includes('ping'),
      () => `notice not delivered: ${JSON.stringify(receivedNotices)}`
    );
  } finally {
    await clientHost?.stop();
    await serverHost.stop();
  }
}

test('RouteMesh manual peer connect and messaging with printable RoutingId object', async () => {
  const serverRid = zlink.RoutingId.from('fixed-printable-server');
  const clientRid = zlink.RoutingId.from('fixed-printable-client');
  await verifyFixedRidPeerRoundTrip({
    meshName: 'fixed.rid.printable',
    serverRid,
    clientRid,
    targetRid: zlink.RoutingId.from('fixed-printable-server')
  });
});

test('RouteMesh manual peer connect and messaging with non-printable binary RoutingId object', async () => {
  const serverRid = zlink.RoutingId.from(Buffer.from([0x00, 0x01, 0xfe, 0xff]));
  const clientRid = zlink.RoutingId.from(Buffer.from([0x00, 0x02, 0xfd]));
  await verifyFixedRidPeerRoundTrip({
    meshName: 'fixed.rid.binary',
    serverRid,
    clientRid,
    targetRid: zlink.RoutingId.from(Buffer.from([0x00, 0x01, 0xfe, 0xff]))
  });
});

test('NodeRawBindingPort supports opaque RoutingId for setRoutingId, connect, send, routesSnapshot, receive, and disconnectRid', async () => {
  const port = new ZLinkNodeRawBindingPort();
  const host = port.createHost();
  const server = host.createRouter();
  const client = host.createRouter();
  const dealer = host.createDealer();
  try {
    const serverRid = toBackendRoutingId(zlink.RoutingId.from(Buffer.from([0x00, 0x10, 0xfe])));
    const clientRid = toBackendRoutingId(zlink.RoutingId.from(Buffer.from([0x00, 0x20, 0xfd])));
    const dealerRid = toBackendRoutingId(zlink.RoutingId.from(Buffer.from([0x00, 0x30, 0xfc])));
    server.setRoutingId(serverRid);
    server.bind('tcp://127.0.0.1:0');
    const endpoint = server.localEndpoint();

    client.setRoutingId(clientRid);
    client.connectToRoutingId(serverRid, endpoint);
    dealer.setRoutingId(dealerRid);

    await waitFor(
      () => client.routesSnapshot().some((route) => route.routingId.toHex?.() === '0010fe'),
      'client did not observe binary server route in routesSnapshot'
    );

    await client.send(serverRid, [Buffer.from('opaque-hello')]);
    let received;
    await waitFor(() => {
      const next = server.receive(true);
      if (next !== undefined && next.parts.length > 0 && next.parts[0].length > 0) {
        received = next;
        return true;
      }
      return false;
    }, 'server did not receive message from binary client');
    assert.equal(received.sourceRid.toHex?.(), '0020fd');
    assert.equal(Buffer.from(received.parts[0]).toString('utf8'), 'opaque-hello');

    client.disconnectRid(serverRid);
  } finally {
    dealer.close();
    client.close();
    server.close();
    host.close();
  }
});
