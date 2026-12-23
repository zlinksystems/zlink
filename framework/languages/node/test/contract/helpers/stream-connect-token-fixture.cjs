const assert = require('node:assert/strict');
const { resolve } = require('node:path');
const { Message } = require('@zlink-systems/zlink');
const deferred = require('./deferred.cjs');
const framework = require('../../../packages/framework/dist/internal');
const {
  ZLinkAuthenticationAdmission
} = require('../../../packages/framework/dist/runtime/streams/authentication-admission');
const {
  normalizeStreamAuthenticationAdmission
} = require('../../../packages/framework/dist/contracts/Configuration/RegistrationNormalizers');
const {
  ZLinkActorPacketRelay
} = require('../../../packages/framework/dist/runtime/host/actor-packet-relay');
const {
  ConnectTokenRecord,
  ConnectTokenVerification
} = require('../../../packages/framework/dist/runtime/streams/connect-token-verification');

const nativeDirectory = process.env.ZLINK_UDP_NATIVE_DIR;
const nativeSkip = nativeDirectory
  ? false
  : 'ZLINK_UDP_NATIVE_DIR must contain the issuer and verifier addon';
const clientId = 0xffff_ffff_ffff_fffen;
const settings = {
  enabled: true,
  key: Buffer.alloc(32, 11),
  previousKey: Buffer.alloc(32, 19),
  protocolId: 0xffff_ffff_ffff_ffffn,
  spotAddress: '127.0.0.1:34600'
};
const applicationData = Buffer.from([1, 0, 2]);

function issue({
  id = clientId,
  protocol = settings.protocolId,
  address = settings.spotAddress,
  key = settings.key,
  lifetime = 30,
  issuedAt = BigInt(Math.floor(Date.now() / 1000)),
  application = applicationData
} = {}) {
  assert.ok(nativeDirectory, nativeSkip);
  const issuer = require(resolve(nativeDirectory, 'zlink_connect_token_test_issuer.node'));
  const userData = Buffer.alloc(10 + application.length);
  userData.writeBigUInt64LE(issuedAt);
  userData.writeUInt16LE(application.length, 8);
  application.copy(userData, 10);
  return issuer.issue(protocol, id, address, userData, lifetime, key);
}

// `actorRequest` answers the requests that a session handler relays to its bound Actor;
// `relayedReplies` settle once those answers are sent. `onBindingPublished` runs while the bind of a
// published binding has not finished.
function fixture(
  t,
  { enabled = true, startedAt = Date.now(), actorRequest, onBindingPublished } = {}
) {
  const results = [];
  const drops = [];
  const metrics = {
    count(name, value, attributes) {
      if (name === 'zlink.stream.connect_token.validations') {
        assert.equal(value, 1);
        assert.deepEqual(Object.keys(attributes), ['result']);
        results.push(attributes.result);
      }
      if (name === 'zlink.stream.unreliable.dropped') {
        assert.equal(value, 1);
        drops.push(attributes.reason);
      }
    },
    change() {}
  };
  const tokenVerification = enabled
    ? new ConnectTokenVerification(settings, new ConnectTokenRecord(startedAt), 'spot', metrics)
    : undefined;
  const authenticationAdmission = new ZLinkAuthenticationAdmission(
    normalizeStreamAuthenticationAdmission({ authenticationPacketName: 'Join' })
  );
  const relayedReplies = [];
  const actorPackets = new ZLinkActorPacketRelay({
    streamBindingRuntime: () => bindingRuntime,
    actorManager: () => ({ getState: () => ({}) }),
    spotNodeRuntime: () => ({
      meshNode() {},
      async dispatchEntryActorPacket(_origin, _actorId, _parts, _reply, _target, _ref, terminal) {
        terminal(await actorRequest());
      }
    }),
    detachedTaskRunner: { runDetached: (_name, task) => void relayedReplies.push(task()) }
  });
  const bindingRuntime = new framework.ZLinkStreamBindingRuntime({
    relay: actorRequest && ((...args) => actorPackets.relayActorPacket(...args)),
    confirmRemoteActorSessionBinding: onBindingPublished
  });

  function connect(handler, { bindActor = async () => {}, localAddr = 'tcp://local' } = {}) {
    const errors = [];
    const replies = [];
    const pushedChannels = [];
    const actorPushes = [];
    const runtime = new framework.ZLinkStreamSessionRuntime(
      {
        socket: {
          bindActor,
          async unbindActor() {},
          disconnectPeer() {},
          sendUnreliable(_routingId, channel, _generation, headerLength, body) {
            const header = framework.decodeStreamHeader(body.subarray(0, headerLength));
            if (header.name === 'ActorPush') actorPushes.push('unreliable');
            else pushedChannels.push(channel);
            return true;
          },
          async submit(_routingId, payload) {
            const frame = framework.decodeStreamFrame(payload.toBytes());
            const header = framework.decodeStreamHeader(frame.header);
            if (header.name === 'ActorPush') actorPushes.push('reliable');
            if (header.requestSeq !== undefined)
              replies.push({ header, payload: Buffer.from(frame.payload) });
          }
        },
        bindingRuntime,
        metrics,
        tokenVerification,
        authenticationAdmission,
        sessionFactory: (context) => ({
          context,
          onDispatch: (dispatch, payload) => handler(context, dispatch, payload)
        }),
        onError: (error) => errors.push(error)
      },
      `token-session-${nextSessionId++}`
    );
    runtime.enqueueConnected(localAddr, 'peer');
    t.after(() => runtime.dispose());
    return {
      runtime,
      context: runtime.context,
      replies,
      pushedChannels,
      actorPushes,
      errors,
      dispatch({ name = 'Join', request = true, release, unreliable } = {}) {
        const done = deferred();
        runtime.enqueuePacket(
          Message.from(Buffer.from('{}')),
          {
            kind: request
              ? framework.ZLinkStreamMessageKind.Request
              : framework.ZLinkStreamMessageKind.Send,
            codec: framework.ZLinkStreamCodec.Json,
            flags: request ? framework.ZLinkStreamHeaderFlags.HasRequestSeq : 0,
            requestSeq: request ? 1n : undefined,
            name,
            metadata: new Map()
          },
          { close: done.resolve },
          undefined,
          release,
          undefined,
          unreliable
        );
        return done.promise;
      }
    };
  }
  return { bindingRuntime, connect, results, drops, relayedReplies };
}
let nextSessionId = 0;

function actor(actorId) {
  return { actorId, nodeRid: 'node-a', meshName: 'session-test', objectGeneration: 1n };
}

module.exports = { actor, applicationData, clientId, fixture, issue, nativeSkip, settings };
