import type { ServiceApplicationPayload } from './service-wire-m6a-codec';
import {
  encodeServiceWireMessage,
  parseServiceWireMessage,
  validateServiceWireMessage
} from './service-wire-protobuf';

type TerminalActor = { readonly actorId: string; readonly objectGeneration: bigint };

interface CreationOperationTerminal {
  readonly terminalResult: number;
  readonly failureCode: number;
  readonly creation?:
    | { readonly createResult: 'existing' | 'created'; readonly actor: TerminalActor }
    | { readonly createResult: 'rejected' };
  readonly applicationPayload?: ServiceApplicationPayload;
}

const message = 'CreationOperationTerminalV2';

export function encodeCreationOperationTerminal(value: CreationOperationTerminal): Buffer {
  const { creation, applicationPayload } = value;
  let wireCreation;
  if (creation !== undefined) {
    if (creation.createResult === 'rejected') {
      wireCreation = { case_3: {} };
    } else {
      const actor = {
        actorId: creation.actor.actorId,
        actorObjectGeneration: creation.actor.objectGeneration
      };
      wireCreation = creation.createResult === 'existing' ? { case_1: actor } : { case_2: actor };
    }
  }
  const wireValue = {
    terminalResult: value.terminalResult + 1,
    failureCode: value.failureCode === 0 ? undefined : value.failureCode + 1,
    creation: wireCreation,
    payloadDescriptor:
      applicationPayload === undefined
        ? undefined
        : {
            packetName: applicationPayload.packetName,
            contentType: applicationPayload.contentType
          },
    payload: applicationPayload?.payload
  };
  validateServiceWireMessage(message, wireValue, {});
  const bytes = encodeServiceWireMessage(message, wireValue);
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

export function decodeCreationOperationTerminal(bytes: Uint8Array): CreationOperationTerminal {
  const value = parseServiceWireMessage(message, bytes);
  validateServiceWireMessage(message, value, {});
  type WireActor = { actorId: string; actorObjectGeneration: bigint };
  const wireCreation = value.creation as { case_1?: WireActor; case_2?: WireActor } | undefined;
  const actor = wireCreation?.case_1 ?? wireCreation?.case_2;
  const descriptor = value.payloadDescriptor as
    Omit<ServiceApplicationPayload, 'payload'> | undefined;
  return {
    terminalResult: (value.terminalResult as number) - 1,
    failureCode: value.failureCode === undefined ? 0 : (value.failureCode as number) - 1,
    ...(wireCreation === undefined
      ? {}
      : {
          creation:
            actor === undefined
              ? { createResult: 'rejected' }
              : {
                  createResult: wireCreation.case_1 === undefined ? 'created' : 'existing',
                  actor: { actorId: actor.actorId, objectGeneration: actor.actorObjectGeneration }
                }
        }),
    ...(descriptor === undefined
      ? {}
      : {
          applicationPayload: { ...descriptor, payload: Buffer.from(value.payload as Uint8Array) }
        })
  };
}
