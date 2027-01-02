const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkHostSpotAddressTransport
} = require('../../packages/framework/dist/runtime/host/spot-address-transport');
const {
  ZLinkAuthoritySpotRouteResolver
} = require('../../packages/framework/dist/runtime/locations/resolvers');
const {
  ZLinkLocationStoreRepository
} = require('../../packages/framework/dist/runtime/locations/location-store-repository');
const {
  ZLinkFrameworkException,
  ZLinkFrameworkErrorKind
} = require('../../packages/framework/dist/contracts/Errors');
const {
  DefaultZLinkSpotOutbound
} = require('../../packages/framework/dist/runtime/spots/spot-outbound');
const {
  ZLinkSpotSerialTurnExecutor
} = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');

for (const operation of ['send', 'request']) {
  test(`cache miss Spot ${operation} classifies provider read timeout as Unavailable`, async () => {
    const providerFailure = new Error('private Redis command/key details');
    providerFailure.name = 'TimeoutError';
    let reads = 0;
    const store = new ZLinkLocationStoreRepository({
      async read() {
        reads++;
        throw providerFailure;
      }
    });
    const resolver = new ZLinkAuthoritySpotRouteResolver(store, () => 'mesh');
    const transport = new ZLinkHostSpotAddressTransport({
      resolver: () => resolver,
      routed: {},
      meshNames: () => ['mesh'],
      meshNode: () => undefined,
      completions: () => undefined,
      defaultRequestTimeoutMs: 60_000
    });
    const outbound = new DefaultZLinkSpotOutbound({
      serial: new ZLinkSpotSerialTurnExecutor(),
      addressTransport: transport
    });
    class Packet {}
    const pending =
      operation === 'send'
        ? outbound.sendToSpot('uncached-spot', new Packet()).submit()
        : outbound.requestToSpot('uncached-spot', new Packet()).timeout(60_000).submit();
    await assert.rejects(pending, (error) => {
      assert.ok(error instanceof ZLinkFrameworkException);
      assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
      assert.equal(error.cause, providerFailure);
      assert.ok(!error.message.includes('Redis'));
      return true;
    });
    assert.equal(reads, 1);
  });
}

const {
  createEmptyInMemoryLocationStoreForTesting
} = require('../../packages/framework/dist/runtime/locations/provider-store-helpers');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');

for (const operation of ['read', 'write', 'scan']) {
  test(`repository classifies ${operation} provider failure and retains its cause`, async () => {
    const inner = createEmptyInMemoryLocationStoreForTesting();
    const cause = new Error('private provider details');
    const provider = Object.fromEntries(
      ['read', 'write', 'scan'].map((name) => [
        name,
        (...args) => {
          if (name === operation) throw cause;
          return inner[name](...args);
        }
      ])
    );
    const repository = new ZLinkLocationStoreRepository(provider);
    const pending =
      operation === 'read'
        ? repository.readAuthority(encodeAuthorityKey('user_spot', 'spot'))
        : operation === 'write'
          ? repository.claimOwnerLease('owner', 30_000)
          : repository.listMeshNodes('mesh');
    await assert.rejects(pending, (error) => {
      assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
      assert.equal(error.cause, cause);
      assert.ok(!error.message.includes('private'));
      return true;
    });
  });
}

for (const cause of [
  new TypeError('validation'),
  new RangeError('bounds'),
  new ZLinkFrameworkException(ZLinkFrameworkErrorKind.ProtocolError, 'typed')
]) {
  test(`repository preserves ${cause.name} from the provider`, async () => {
    const repository = new ZLinkLocationStoreRepository({
      read() {
        throw cause;
      }
    });
    await assert.rejects(
      repository.readAuthority(encodeAuthorityKey('user_spot', 'spot')),
      (error) => error === cause
    );
  });
}

test('repository preserves caller cancellation', async () => {
  const controller = new AbortController();
  const cause = new Error('caller cancellation');
  const repository = new ZLinkLocationStoreRepository({
    read() {
      controller.abort(cause);
      return Promise.reject(cause);
    }
  });
  await assert.rejects(
    repository.readAuthority(encodeAuthorityKey('user_spot', 'spot'), controller.signal),
    (error) => error === cause
  );
});

test('repository surfaces unreadable authority as DataLost with its decode cause', async () => {
  const provider = createEmptyInMemoryLocationStoreForTesting();
  const key = { value: 'authority\0spot\0spot' };
  const inserted = await provider.write({
    conditions: [],
    mutations: [{ kind: 'put', key, bytes: Buffer.from('invalid record') }]
  });
  assert.equal(inserted.kind, 'applied');
  const repository = new ZLinkLocationStoreRepository(provider);
  await assert.rejects(
    repository.readAuthority(encodeAuthorityKey('user_spot', 'spot')),
    (error) => {
      assert.ok(error instanceof ZLinkFrameworkException);
      assert.equal(error.kind, ZLinkFrameworkErrorKind.DataLost);
      assert.ok(error.cause instanceof SyntaxError);
      return true;
    }
  );
  assert.deepEqual((await provider.read(key)).value.version, inserted.putVersions[0].version);
});

test('first request skips each refusing run until placement is exhausted', async () => {
  await checkPlacementAfterRefusal(false);
});

test('the authority read failure after a refusal reaches the caller', async () => {
  await checkPlacementAfterRefusal(true);
});

async function checkPlacementAfterRefusal(failRead) {
  const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
  const {
    ServiceWireFrameworkErrorCode
  } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
  const runs = [
    ['a', 1n],
    ['b', 1n],
    ['a', 2n]
  ];
  const {
    decodeChannelHeader
  } = require('../../packages/framework/dist/runtime/channels/channel-envelope');
  const readFailure = new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'authority refresh failed');
  const attempts = [];
  const correlations = [];
  const node = {
    selectObjectPlacement(type, excluded) {
      assert.equal(type, 'room');
      const candidate = runs.find(([rid, generation]) => !excluded?.(rid, generation));
      if (!candidate) return { kind: 'unavailable' };
      const [targetNodeRid, targetNodeGeneration] = candidate;
      return { kind: 'selected', target: { targetNodeRid, targetNodeGeneration } };
    },
    requestToMissingInstanceSpot(target, parts) {
      const header = Buffer.isBuffer(parts[0]) ? { data: () => parts[0] } : parts[0];
      correlations.push(decodeChannelHeader([header]).correlationId);
      attempts.push([target.targetNodeRid, target.targetNodeGeneration]);
      return {
        parts: [],
        terminalResult: RequestResult.InternalError,
        failureCode: ServiceWireFrameworkErrorCode.routeNotConnected
      };
    }
  };
  const transport = new ZLinkHostSpotAddressTransport({
    resolver: () => ({
      resolve: async () => {
        if (failRead && attempts.length > 0) throw readFailure;
        return undefined;
      }
    }),
    routed: {},
    meshNames: () => ['mesh'],
    meshNode: () => node,
    completions: () => ({ submit: async (send) => send() }),
    defaultRequestTimeoutMs: 5000
  });
  const outbound = new DefaultZLinkSpotOutbound({
    serial: new ZLinkSpotSerialTurnExecutor(),
    addressTransport: transport
  });
  class Packet {}
  await assert.rejects(
    outbound.requestToSpot('new-room', new Packet()).instanceSpot('room').inMesh('mesh').submit(),
    failRead ? (error) => error === readFailure : { kind: ZLinkFrameworkErrorKind.Unavailable }
  );
  assert.deepEqual(attempts, failRead ? runs.slice(0, 1) : runs);
  assert.ok(correlations[0]);
  assert.equal(new Set(correlations).size, 1);
}
