const assert = require('node:assert/strict');
const test = require('node:test');
const grpc = require('@grpc/grpc-js');
const { ZLinkEtcdLocationStore } = require('../../packages/framework-locations-etcd/dist');
const {
  CHANNEL_OPTIONS,
  protoDefinition
} = require('../../packages/framework-locations-etcd/dist/internal/client');
const { encodeClock } = require('../../packages/framework-locations-etcd/dist/internal/encoding');

const header = { cluster_id: '18446744073709551615', revision: '7' };
const kv = (value) => ({ value, mod_revision: '7', create_revision: '1' });
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

test(
  'etcd reconnect backoff stays capped through a 60 second outage',
  { timeout: 70000 },
  async () => {
    assert.equal(CHANNEL_OPTIONS['grpc.enable_retries'], 0);
    assert.equal(CHANNEL_OPTIONS['grpc.initial_reconnect_backoff_ms'], 1000);
    assert.equal(CHANNEL_OPTIONS['grpc.max_reconnect_backoff_ms'], 1000);
    const definitions = grpc.loadPackageDefinition(protoDefinition()).etcdserverpb;
    const start = async (port) => {
      const server = new grpc.Server();
      server.addService(definitions.KV.service, {
        txn(call, callback) {
          callback(null, {
            succeeded: true,
            header,
            responses: call.request.success.map((request, index) => {
              if (request.request_range !== undefined)
                return {
                  response_range: { kvs: index === 0 ? [kv(encodeClock(1n))] : [] }
                };
              if (request.request_put !== undefined) return { response_put: {} };
              return {};
            })
          });
        }
      });
      const boundPort = await new Promise((resolve, reject) =>
        server.bindAsync(
          `127.0.0.1:${port ?? 0}`,
          grpc.ServerCredentials.createInsecure(),
          (error, boundPort) => (error ? reject(error) : resolve(boundPort))
        )
      );
      return { server, port: boundPort };
    };
    let running;
    let store;
    try {
      running = await start();
      store = new ZLinkEtcdLocationStore({
        endpoints: [`http://127.0.0.1:${running.port}`],
        namespace: 'reconnect',
        operationTimeoutMs: 500
      });
      const write = {
        conditions: [],
        mutations: [
          {
            kind: 'put',
            key: { value: 'outage' },
            bytes: Buffer.from('value'),
            retentionMs: 10000
          }
        ]
      };
      assert.equal((await store.read({ value: 'outage' })).kind, 'missing');
      assert.equal((await store.write(write)).kind, 'applied');
      running.server.forceShutdown();
      const outageEnds = Date.now() + 60000;
      const isStoreFailure = (error) =>
        error instanceof Error &&
        !(error instanceof TypeError) &&
        !(error instanceof RangeError) &&
        error.message === 'Location Store operation failed';
      while (Date.now() < outageEnds) {
        await assert.rejects(store.read({ value: 'outage' }), isStoreFailure);
        await assert.rejects(store.write(write), isStoreFailure);
        await pause(100);
      }
      const recovered = await start(running.port);
      try {
        const deadline = Date.now() + 2000;
        let result;
        while (Date.now() < deadline) {
          try {
            result = await store.read({ value: 'outage' });
            break;
          } catch {
            await pause(25);
          }
        }
        assert.ok(Date.now() <= deadline, 'the first successful read completes within 2 seconds');
        assert.equal(
          result?.kind,
          'missing',
          'the same Store instance reconnects within 2 seconds'
        );
      } finally {
        recovered.server.forceShutdown();
      }
    } finally {
      try {
        await store?.dispose();
      } finally {
        running?.server.forceShutdown();
      }
    }
  }
);
