'use strict';

const { createEmptyInMemoryLocationStoreForTesting } = require('../fixtures/in-memory-location-store');
const { ZLinkFrameworkRuntimeHost, createFrameworkRegistration } = require('../../../packages/framework/dist/internal');

function createFakeConnectableSocket(kind) {
  const socket = {
    nativeInstance: {},
    channelName: '',
    peerWeight: 100,
    sendHighWaterMark: 0,
    receiveHighWaterMark: 0,
    sendTimeoutMs: 0,
    setReceiveFlowState() {},
    setChannelName(channelName) {
      this.channelName = channelName;
    },
    setRoutingId() {},
    bind() {},
    connect() {},
    disconnect() {},
    attachDiscovery() {},
    send() {
      return true;
    },
    request() {
      return true;
    },
    recv() {
      return null;
    },
    async dispose() {}
  };
  if (kind === 'router') {
    socket.options = {
      set probe(_value) {},
      setConnectRoutingId() {}
    };
  }
  return socket;
}

function createFakeBackendAdapterFactory(nodeRid, peersForMesh) {
  return {
    createChannelAdapter() {
      return {
        createContext() {
          return {
            nativeInstance: {},
            getCoreHwmBudgetSnapshot() {
              return { resolvedMemoryLimitBytes: 0n };
            },
            resetCoreHwmBudgetMetrics() {},
            shutdown() {},
            async dispose() {}
          };
        },
        createDealerSocket() {
          return createFakeConnectableSocket('dealer');
        },
        createRouterSocket() {
          return Object.assign(createFakeConnectableSocket('router'), {
            reply() {
              return {
                message() {
                  return this;
                },
                submit() {}
              };
            }
          });
        },
        createPublisherSocket() {
          return {
            nativeInstance: {},
            setChannelName() {},
            bind() {},
            publish() {
              return true;
            },
            async dispose() {}
          };
        },
        createSubscriberSocket() {
          return Object.assign(createFakeConnectableSocket('subscriber'), {
            setSubscription() {},
            subscribe() {
              return false;
            }
          });
        },
        createReadablePoller() {
          return {
            wait() {
              return false;
            },
            waitForReadable(signal) {
              return new Promise((resolve) => {
                if (signal?.aborted === true) resolve(false);
                else signal?.addEventListener('abort', () => resolve(false), { once: true });
              });
            },
            markDrained() {},
            dispose() {}
          };
        },
        createTopicMessage() {
          return { parts: [] };
        }
      };
    },
    createMeshAdapter() {
      return {
        createMeshNode(_context, options) {
          let routingId =
            options.routingId === undefined ? String(nodeRid) : String(options.routingId);
          const meshName = options.meshName;
          return {
            nativeInstance: {},
            setRoutingId(value) {
              routingId = String(value);
            },
            setBind() {},
            addChannelName() {},
            setChannelWeight() {},
            setPlacementWeight() {},
            configureObjectPlacement() {},
            createPublisher() {
              return { close() {} };
            },
            start() {},
            setReadyHandler() {},
            setCompletionHandler() {},
            createReadyBatch() {
              return {
                reset() {},
                takeClaim() {
                  throw new Error('no ready records');
                },
                close() {}
              };
            },
            createReceiveBatch() {
              return { reset() {}, close() {} };
            },
            drainReady() {
              return { ok: false, hasResidue: false, records: [] };
            },
            connectPeer() {
              return 1n;
            },
            removePeerConnection() {},
            disconnectPeer() {},
            status() {
              return {
                routingId,
                lifecycleGeneration: 1n,
                descriptorRevision: 1n,
                localEndpoint: 'tcp://127.0.0.1:0',
                state: 3,
                lastChangedMs: 1n,
                pendingApplicationMessages: 0n,
                pendingInfrastructureMessages: 0n
              };
            },
            peers() {
              return peersForMesh?.(meshName) ?? [];
            },
            routeMeshState() {
              return 3;
            },
            visitRouteMeshPeers: () => 0,
            async shutdown() {},
            async close() {}
          };
        }
      };
    },
    createStreamAdapter() {
      return {
        createStreamSocket() {
          throw new Error('not used');
        }
      };
    },
    createMonitoringAdapter() {
      return {
        openSocketMonitor() {
          return {
            nativeInstance: {},
            onEvent() {},
            recv() {
              return null;
            },
            drain() {
              return 0;
            },
            status() {
              return {};
            },
            async dispose() {}
          };
        }
      };
    }
  };
}

/** Starts a real ZLinkFrameworkRuntimeHost backed by an in-memory Location Store and fake transport. */
async function createFakeRelocationHost({
  spotNodes,
  nodeRid = 'source',
  pollingIntervalMs = 5,
  provider = createEmptyInMemoryLocationStoreForTesting(),
  peersForMesh,
  start = true
}) {
  const host = new ZLinkFrameworkRuntimeHost(
    {
      registration: createFrameworkRegistration({
        applicationVersion: 1n,
        locations: {
          storeInstance: provider,
          options: {
            pollingIntervalMs,
            ownerLeaseRenewIntervalMs: 5_000,
            ownerLeaseRenewTimeoutMs: 3_000,
            ownerLeaseTtlMs: 30_000,
            ownerLeaseFencingMarginMs: 5_000
          }
        },
        spotNodes
      })
    },
    {
      backendAdapterFactory: createFakeBackendAdapterFactory(nodeRid, peersForMesh)
    }
  );
  if (start) await host.start();
  return { host, provider };
}

module.exports = { createFakeRelocationHost };
