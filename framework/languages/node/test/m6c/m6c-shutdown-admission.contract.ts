import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ZLinkFrameworkRuntimeHost } from '../../packages/framework/src/runtime/host';
import { DefaultZLinkSpotManager } from '../../packages/framework/src/runtime/spots';
import { decodeActorCompletion } from '../../packages/framework/src/runtime/actors/actor-client';
import {
  ZLinkRuntimeTaskRunner,
  ZLinkRuntimeTaskErrorSink
} from '../../packages/framework/src/runtime/execution';
import {
  ZLinkRuntimeAdmissionGate,
  type ZLinkMeshDispatchAdmission
} from '../../packages/framework/src/runtime/admission';
import { ZLinkBufferMessage } from '../../packages/framework/src/runtime/backend/runtime-message';
import {
  RequestResult,
  SubmitResult
} from '../../packages/framework/src/runtime/backend/runtime-values';
import {
  OperationKind,
  ReadyDomain,
  ReceiveKind,
  type ReadyRecord,
  type ReceiveRecord
} from '../../packages/framework/src/runtime/foundation/service-runtime-contracts';
import { ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET } from '../../packages/framework/src/runtime/actors/actor-packet-relay-wire';
import {
  encodeStreamHeader,
  ZLinkStreamCodec,
  ZLinkStreamHeaderFlags,
  ZLinkStreamMessageKind
} from '../../packages/framework/src/runtime/streams/protocol';
import { ZLinkFrameworkErrorKind } from '../../packages/framework/src/contracts';

function actorRecord(name: string, kind: number = ReceiveKind.ActorSend): ReceiveRecord {
  const request = kind === ReceiveKind.ActorRequest;
  const parts = [
    encodeStreamHeader({
      kind: request ? ZLinkStreamMessageKind.Request : ZLinkStreamMessageKind.Send,
      codec: ZLinkStreamCodec.Raw,
      flags: ZLinkStreamHeaderFlags.None,
      requestSeq: request ? 1n : undefined,
      name,
      metadata: new Map()
    }),
    Buffer.alloc(0)
  ].map((part) => ZLinkBufferMessage.from(part));
  return {
    kind,
    domain: ReadyDomain.Application,
    sourceNodeRid: null,
    sourceSpotId: null,
    sourceBindingGeneration: 0n,
    sourceActor: null,
    operationId: { high: 1n, low: 1n },
    operationKind: request ? OperationKind.ActorRequest : OperationKind.NodeRequest,
    channelName: null,
    topic: null,
    applicationMetadata: null,
    kindData: null,
    terminalResult: 0,
    failureCode: 0,
    parts,
    reply: () => SubmitResult.Ok,
    replyActorJoin: () => SubmitResult.Ok
  };
}

function hostFixture() {
  const admission = new ZLinkRuntimeAdmissionGate();
  admission.register('mesh');
  let delivered = 0;
  const deliver = async () => {
    delivered += 1;
    return { delivered: true };
  };
  const spotManager = new DefaultZLinkSpotManager({
    spotFactories: [],
    detachedTaskRunner: new ZLinkRuntimeTaskRunner(
      new ZLinkRuntimeTaskErrorSink(),
      new AbortController().signal
    ),
    dispatchEntryActorDelivery: deliver
  });
  Object.assign(spotManager, { dispatchMeshActorPacket: deliver });
  const fixture = Object.assign(Object.create(ZLinkFrameworkRuntimeHost.prototype), {
    admission,
    options: { registration: { messageSerializers: new Map() } },
    flowCreationEnabled: () => false,
    serviceRelocation: { tryHandleControl: () => false },
    channelRuntime: {
      dispatchMeshRoute: (
        _mesh: string,
        _record: ReceiveRecord,
        _signal: AbortSignal | undefined,
        admit: ZLinkMeshDispatchAdmission
      ) =>
        admit(() => {
          delivered += 1;
        })
    },
    spotManager
  }) as {
    dispatchMeshRecord(
      origin: () => 'remote',
      mesh: string,
      owner: ReadyRecord,
      record: ReceiveRecord
    ): void | Promise<void>;
  };
  return {
    admission,
    delivered: () => delivered,
    dispatch: async (record: ReceiveRecord, spotId: ReadyRecord['spotId'] = null) => {
      let reply: ZLinkBufferMessage[] | undefined;
      await fixture.dispatchMeshRecord(
        () => 'remote',
        'mesh',
        {
          ownerKind: 1,
          domain: record.domain,
          spotId,
          actor: {
            actorId: 'actor-1',
            nodeRid: 'target' as NonNullable<ReadyRecord['actor']>['nodeRid'],
            generation: 1n
          }
        },
        {
          ...record,
          reply: (parts) => {
            const values = Array.isArray(parts) ? parts : [parts];
            reply = values.map((part) => ZLinkBufferMessage.from(part));
            return SubmitResult.Ok;
          }
        }
      );
      if (reply === undefined) return undefined;
      return decodeActorCompletion({
        terminalResult: RequestResult.Ok,
        failureCode: 0,
        operationKind: OperationKind.ActorRequest,
        kindData: null,
        parts: reply
      });
    }
  };
}

for (const spot of ['Entry Spot', 'User Spot']) {
  const spotId = (spot === 'Entry Spot' ? null : 'room') as ReadyRecord['spotId'];
  test(`shutdown keeps ActorSend disconnect progressing at the ${spot}`, async () => {
    const host = hostFixture();
    host.admission.close();
    const record = actorRecord(ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET);
    try {
      await host.dispatch(record, spotId);
      assert.equal(host.delivered(), 1);
      assert.equal(host.admission.pending('mesh'), 0);
    } finally {
      for (const part of record.parts) part.close();
    }
  });
}

for (const kind of [ReceiveKind.ActorSend, ReceiveKind.ActorRequest]) {
  test(`shutdown still refuses ordinary Actor messages for receive kind ${kind}`, async () => {
    const host = hostFixture();
    const record = actorRecord('application-message', kind);
    try {
      const response = await host.dispatch(record);
      assert.deepEqual(
        response,
        kind === ReceiveKind.ActorRequest ? { delivered: true } : undefined
      );
      assert.equal(host.delivered(), 1);
      host.admission.close();
      await assert.rejects(async () => host.dispatch(record), {
        kind: ZLinkFrameworkErrorKind.ShuttingDown
      });
      assert.equal(host.delivered(), 1);
      assert.equal(host.admission.pending('mesh'), 0);
    } finally {
      for (const part of record.parts) part.close();
    }
  });
}

test('shutdown keeps an infrastructure Node record progressing', async () => {
  const host = hostFixture();
  host.admission.close();
  const record = {
    ...actorRecord('unused', ReceiveKind.NodeRequest),
    domain: ReadyDomain.Infrastructure
  };
  try {
    await host.dispatch(record);
    assert.equal(host.delivered(), 1);
    assert.equal(host.admission.pending('mesh'), 0);
  } finally {
    for (const part of record.parts) part.close();
  }
});
