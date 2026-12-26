const { ZLinkFrameworkRuntimeHost } = require('../../../packages/framework/dist/internal');
const { ZLinkRuntimeAdmissionGate } = require('../../../packages/framework/dist/runtime/admission');

// The test owns its injected MeshNode collaborator. Host fields remain private.
function createMeshHost(options, internalOptions) {
  const meshRuntime = { meshNode: () => undefined };
  const host = new ZLinkFrameworkRuntimeHost(options, {
    ...internalOptions,
    spotNodeRuntime: meshRuntime
  });
  return { host, meshRuntime };
}

// For placement tests that call public Spot APIs on an injected MeshNode without host.start().
function createStartedMeshHost(options, internalOptions) {
  return createMeshHost(options, {
    ...internalOptions,
    createAdmissionGate() {
      const gate = new ZLinkRuntimeAdmissionGate(() => true);
      gate.setRuntimeRefusal = () => {};
      return gate;
    }
  });
}

module.exports = { createMeshHost, createStartedMeshHost };
