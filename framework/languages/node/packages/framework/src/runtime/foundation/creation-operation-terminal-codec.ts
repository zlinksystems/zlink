import {
  fromWireFailureCode,
  fromWireTerminalResult,
  toWireFailureCode,
  toWireTerminalResult
} from './service-wire-constants';
import type { ServiceApplicationPayload } from './service-wire-m6a-codec';
import {
  encodeValidatedServiceWireMessage,
  parseServiceWireMessage,
  validateServiceWireMessage
} from './service-wire-protobuf';

type TerminalActor = { readonly actorId: string; readonly objectGeneration: bigint };

interface CreationOperationTerminal {
  readonly terminalResult: number;
  readonly failureCode: number;
  readonly creation?: {
    readonly createResult: 'existing' | 'created' | 'rejected';
    readonly actor: TerminalActor;
  };
  readonly applicationPayload?: ServiceApplicationPayload;
}

const message = 'CreationOperationTerminalV2';

export function encodeCreationOperationTerminal(value: CreationOperationTerminal): Buffer {
  const { creation, applicationPayload } = value;
  let wireCreation;
  if (creation !== undefined) {
    const actor = {
      actorId: creation.actor.actorId,
      actorObjectGeneration: creation.actor.objectGeneration
    };
    wireCreation =
      creation.createResult === 'existing'
        ? { case_1: actor }
        : creation.createResult === 'created'
          ? { case_2: actor }
          : { case_3: actor };
  }
  const wireValue = {
    terminalResult: toWireTerminalResult(value.terminalResult),
    failureCode: toWireFailureCode(value.failureCode),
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
  return encodeValidatedServiceWireMessage(message, wireValue);
}

export function decodeCreationOperationTerminal(bytes: Uint8Array): CreationOperationTerminal {
  const value = parseServiceWireMessage(message, bytes);
  validateServiceWireMessage(message, value, {});
  type WireActor = { actorId: string; actorObjectGeneration: bigint };
  const wireCreation = value.creation as
    { case_1?: WireActor; case_2?: WireActor; case_3?: WireActor } | undefined;
  const actor = wireCreation?.case_1 ?? wireCreation?.case_2 ?? wireCreation?.case_3;
  const descriptor = value.payloadDescriptor as
    Omit<ServiceApplicationPayload, 'payload'> | undefined;
  return {
    terminalResult: fromWireTerminalResult(value.terminalResult as number),
    failureCode: fromWireFailureCode(value.failureCode as number | undefined),
    ...(wireCreation === undefined || actor === undefined
      ? {}
      : {
          creation: {
            createResult:
              wireCreation.case_1 !== undefined
                ? 'existing'
                : wireCreation.case_2 !== undefined
                  ? 'created'
                  : 'rejected',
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
