const { ZLinkFrameworkRuntimeHost } = require('../../../packages/framework/dist/internal');
const { ZLinkRuntimeAdmissionGate } = require('../../../packages/framework/dist/runtime/admission');
const {
  ZLinkFrameworkInternalErrorKind
} = require('../../../packages/framework/dist/runtime/framework-errors-internal');

// The test owns its injected MeshNode collaborator. Host fields remain private.
function createMeshHost(options, internalOptions) {
  const meshRuntime = {
    meshNode: () => undefined,
    resolveMeshNode(meshName) {
      return this.meshNode?.(meshName) ?? this.primaryMeshNode;
    },
    requireMeshNode(meshName) {
      return this.resolveMeshNode(meshName);
    },
    resolveMeshCompletionTable(meshName) {
      return this.meshCompletionTable?.(meshName) ?? this.primaryMeshCompletions;
    }
  };
  const host = new ZLinkFrameworkRuntimeHost(options, {
    ...internalOptions,
    spotNodeRuntime: meshRuntime
  });
  return { host, meshRuntime };
}

// For placement tests that call public Spot/Actor APIs on an injected MeshNode without host.start().
// Those tests never start a location runtime (so ownerAdmissionOpen() stays false) and only need
// the unstarted InvalidOperation refusal suppressed while keeping shutdown refusals intact.
function createStartedMeshHost(options, internalOptions) {
  return createMeshHost(options, {
    ...internalOptions,
    createAdmissionGate() {
      const gate = new ZLinkRuntimeAdmissionGate(() => true);
      const setRuntimeRefusal = gate.setRuntimeRefusal.bind(gate);
      gate.setRuntimeRefusal = (provider) => {
        setRuntimeRefusal(() => {
          const refusal = provider();
          return refusal === ZLinkFrameworkInternalErrorKind.InvalidOperation ? undefined : refusal;
        });
      };
      return gate;
    }
  });
}

module.exports = { createMeshHost, createStartedMeshHost };
