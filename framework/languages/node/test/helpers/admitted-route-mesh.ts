import assert from 'node:assert/strict';
import { ApplicationIngressRecordOwner } from '../../packages/framework/src/runtime/application-jobs/application-ingress-record-owner';
import type { ZLinkRawReceivedRecord } from '../../packages/framework/src/runtime/backend/raw-binding-port';
import {
  RawServiceMeshRuntime,
  type RawServiceMeshRuntimeOptions
} from '../../packages/framework/src/runtime/foundation/raw-service-mesh-runtime';
import {
  SERVICE_WIRE_REQUIRED_CAPABILITY,
  ServiceWireCommand
} from '../../packages/framework/src/runtime/foundation/service-wire-constants';
import { encodeServiceWireFields } from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';
import {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} from '../../packages/framework/src/runtime/host/application-job-queue';

export function admittedRouteMesh(
  sourceRid: string,
  sourceGeneration: bigint,
  onProtocolError?: RawServiceMeshRuntimeOptions['onProtocolError']
) {
  const descriptor = {
    meshName: 'mesh',
    nodeRoutingId: 'receive-fixture',
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    advertisedEndpoint: 'inproc://receive-fixture',
    channels: [],
    state: 'serving' as const,
    securityIdentity: 'test',
    applicationVersion: 0n,
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
    objectRole: 'server' as const,
    placementWeight: 1,
    activeCapacityLimit: 10,
    pendingCapacityLimit: 10,
    activeCapacityUsed: 0,
    pendingCapacityUsed: 0
  };
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration());
  const runtime = new RawServiceMeshRuntime({
    descriptor,
    bindingPort: { createHost: () => assert.fail('The receive test supplies the selected route.') },
    applicationJobQueue: queue,
    onProtocolError
  });
  const routeGeneration = 1n;
  const now = performance.now();
  assert.equal(
    runtime.topology.admit(
      {
        ...descriptor,
        nodeRoutingId: sourceRid,
        lifecycleGeneration: sourceGeneration,
        advertisedEndpoint: `inproc://${sourceRid}`
      },
      routeGeneration,
      undefined,
      () => runtime.liveness.admit(sourceRid, routeGeneration, now),
      ServiceWireCommand.admit
    ),
    'admitted'
  );
  return {
    runtime,
    async receive(
      parts: readonly Buffer[],
      requestSeq?: bigint,
      reply?: ZLinkRawReceivedRecord['reply']
    ) {
      const record = {
        sourceRid,
        sourceRoute: Buffer.from(sourceRid),
        routeGeneration,
        requestSeq,
        parts: encodeServiceWireFields(parts),
        reply,
        close() {}
      };
      const owner = ApplicationIngressRecordOwner.create(
        queue,
        await queue.acquire(undefined, 'remote'),
        record,
        0
      );
      try {
        return await runtime.processReceived(record, performance.now(), owner);
      } finally {
        owner.close();
      }
    }
  };
}
