const {
  ZLinkRouteMeshRuntimeCoordinator
} = require('../../../packages/framework/dist/runtime/host/route-mesh-runtime');
const { ZLinkRuntimeAdmissionGate } = require('../../../packages/framework/dist/runtime/admission');
const { ZLinkFrameworkRuntimeHost } = require('../../../packages/framework/dist/internal');
const {
  ZLinkBoundSessionRelay
} = require('../../../packages/framework/dist/runtime/host/bound-session-relay');

function createRelayHost(options, internalOptions) {
  /** @type {import('../../../packages/framework/dist/runtime/host/bound-session-relay').ZLinkBoundSessionRelay} */
  let relay;
  /** @type {import('../../../packages/framework/dist/runtime/host/route-mesh-runtime').ZLinkRouteMeshRuntimeCoordinator} */
  let coordinator;
  /** @type {import('../../../packages/framework/dist/runtime/admission').ZLinkRuntimeAdmissionGate} */
  let admission;
  const host = new ZLinkFrameworkRuntimeHost(options, {
    ...internalOptions,
    createAdmissionGate(ownerOpen) {
      admission = new ZLinkRuntimeAdmissionGate(ownerOpen);
      return admission;
    },
    createRouteMeshCoordinator(meshOptions) {
      coordinator =
        internalOptions?.createRouteMeshCoordinator?.(meshOptions) ??
        new ZLinkRouteMeshRuntimeCoordinator(meshOptions);
      return coordinator;
    },
    createBoundSessionRelay(relayOptions) {
      relay = new ZLinkBoundSessionRelay(relayOptions);
      return relay;
    }
  });
  return { host, relay, coordinator, admission };
}

module.exports = { createRelayHost };

function createRelayMeshHost(options, internalOptions) {
  const meshRuntime = {
    resolveMeshNode(meshName) {
      return typeof this.meshNode === 'function' ? this.meshNode(meshName) : this.primaryMeshNode;
    },
    requireMeshNode(meshName) {
      return this.resolveMeshNode(meshName);
    },
    resolveMeshCompletionTable(meshName) {
      return typeof this.meshCompletionTable === 'function'
        ? this.meshCompletionTable(meshName)
        : this.primaryMeshCompletions;
    }
  };
  return { ...createRelayHost(options, { ...internalOptions, spotNodeRuntime: meshRuntime }), meshRuntime };
}

module.exports.createRelayMeshHost = createRelayMeshHost;
