import { AUTHORITY_ENVELOPE_MAX_BYTES } from '../../contracts/Configuration/InternalDefaults';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkTimerOverrunPolicy
} from '../../contracts';
import { decodeAuthorityKey } from '../locations/authority-key-codec';
import type {
  ZLinkAuthorityKey,
  ZLinkPlacementObjectKind
} from '../locations/internal-location-contracts';
import { zlink } from '../protocol/generated/service-wire-v1';
import { Zlau } from '../protocol/generated/zlau-enums.generated';
import {
  projectRelocationSavedWork,
  relocationObjectFromWire,
  relocationObjectToWire,
  type ServiceWireFrozenRecord,
  type ServiceWireRelocationObject,
  type ServiceWireSavedWorkAttachment
} from './service-stateful-wire-codec';
import {
  BOUNDS,
  createRelocationStreamValidator,
  validateRelocationRecordPayload
} from '../protocol/generated/service_wire_validator.generated';
import {
  encodeDelimitedServiceWireMessage,
  parseServiceWireMessage,
  receivedServiceWireBytes,
  ServiceWireValidationError,
  type RequiredServiceWireFields,
  type ServiceWireValue
} from './service-wire-protobuf';
const MAX_RELOCATION_GENERATION = BOUNDS.signed64Max;

const { RelocationPhase, TimerOverrunPolicyKind } = zlink.framework.service.v1;
export const zlauPhaseByWire = {
  [RelocationPhase.RELOCATION_PHASE_PREPARING]: Zlau.relocationPhase.preparing,
  [RelocationPhase.RELOCATION_PHASE_CAPTURED]: Zlau.relocationPhase.captured,
  [RelocationPhase.RELOCATION_PHASE_PREPARED]: Zlau.relocationPhase.prepared,
  [RelocationPhase.RELOCATION_PHASE_COMMITTED]: Zlau.relocationPhase.committed,
  [RelocationPhase.RELOCATION_PHASE_ACTIVATING]: Zlau.relocationPhase.activating,
  [RelocationPhase.RELOCATION_PHASE_ACTIVATED]: Zlau.relocationPhase.activated,
  [RelocationPhase.RELOCATION_PHASE_CLEANING]: Zlau.relocationPhase.cleaning,
  [RelocationPhase.RELOCATION_PHASE_COMPLETED]: Zlau.relocationPhase.completed,
  [RelocationPhase.RELOCATION_PHASE_ABORTED]: Zlau.relocationPhase.aborted
} as const;
const zlauPhases: readonly number[] = Object.values(zlauPhaseByWire);
export const RELOCATION_CAPTURED_PHASE = zlauPhaseByWire[RelocationPhase.RELOCATION_PHASE_CAPTURED];

type RelocationTimerRegistration =
  RequiredServiceWireFields<zlink.framework.service.v1.RelocationTimerRegistration.$Properties>;
type RelocationPendingTimerTick =
  RequiredServiceWireFields<zlink.framework.service.v1.RelocationPendingTimerTick.$Properties>;
type RelocationSessionBinding =
  RequiredServiceWireFields<zlink.framework.service.v1.RelocationSessionBinding.$Properties>;

export interface ServiceRelocationParticipant {
  /** Wire-local participant ordinal; identity is projected from Location Store. */
  readonly participantId?: bigint;
  /** Root projection carried by relocation-envelope-v2, never a participant identity vector. */
  readonly rootSpotId?: string;
  readonly rootSpotGeneration?: bigint;
  readonly rootOwnerGeneration?: bigint;
  readonly rootObjectKind?: ZLinkPlacementObjectKind;
  readonly rootStableType?: string;
  readonly key: string;
  readonly objectKind: ZLinkPlacementObjectKind;
  readonly stableType: string;
  readonly objectGeneration: bigint;
  readonly authorityOwnerGeneration: bigint;
  /** Preserves relocation-envelope-v2's absent-state projection on decode. */
  readonly applicationStatePresent?: boolean;
  readonly applicationState: Uint8Array;
  readonly boundSessionState: Uint8Array;
  readonly sessionBinding?: RelocationStreamRecords['sessionBindings'][number];
  readonly queuedMessages: readonly ServiceRelocationQueuedMessage[];
  readonly timers: readonly ServiceRelocationTimer[];
}

export interface ServiceRelocationQueuedMessage {
  readonly sequence: bigint;
  /** Raw local Actor capture, or a typed saved-work record at the wire boundary. */
  readonly payload: Uint8Array | ServiceWireFrozenRecord;
}

export interface ServiceRelocationTimer {
  readonly timerId: string;
  readonly handlerType: string;
  readonly startedAtUnixMs: number;
  readonly dueAtUnixMs: number;
  readonly intervalMs: number;
  readonly deliveryIndex: bigint;
  readonly lastScheduledIndex: bigint;
  readonly overrunPolicy: string;
  readonly maxCatchUpTicks: number;
  readonly stopOnUnhandledException: boolean;
  readonly pendingTicks: readonly ServiceRelocationPendingTimerTick[];
}

export interface ServiceRelocationPendingTimerTick {
  /** Wire order retained on decode; local capture assigns it when omitted. */
  readonly order?: bigint;
  readonly deliveryIndex: bigint;
  readonly scheduledIndex: bigint;
  readonly scheduledAtUnixMs: number;
  readonly skippedTicks: bigint;
}

export interface ServiceRelocationMembership {
  readonly actorKey: string;
  readonly spotKey: string;
  readonly spotObjectGeneration: bigint;
  readonly membershipEpoch: bigint;
}

export interface ServiceRelocationEnvelope {
  readonly aggregateId: string;
  readonly aggregateGeneration: bigint;
  /** Deployment ordinal carried by relocation-envelope-v2, distinct from staging identity. */
  readonly applicationVersion?: bigint;
  readonly participants: readonly ServiceRelocationParticipant[];
  readonly memberships: readonly ServiceRelocationMembership[];
}

interface CanonicalAuthorityLayout {
  readonly flags: number;
  readonly body: Buffer;
  readonly slotStart: number;
  readonly slotEnd: number;
  readonly slot: Buffer;
}

export interface CanonicalRelocationSlot {
  readonly aggregateId: string;
  readonly aggregateGeneration: bigint;
  readonly targetAttemptGeneration: bigint;
  readonly reference: string;
  readonly checksumCrc32c: number;
  readonly sourceNodeRid: string;
  readonly sourceNodeGeneration: bigint;
  readonly sourceOwnerId: string;
  readonly sourceOwnerLeaseGeneration: bigint;
  readonly targetNodeRid: string;
  readonly targetNodeGeneration: bigint;
  readonly applicationVersion: bigint;
  readonly targetOwnerId: string;
  readonly targetOwnerLeaseGeneration: bigint;
  readonly coordinatorOwnerId: string;
  readonly coordinatorLeaseGeneration: bigint;
  readonly coordinatorNodeRid: string;
  readonly coordinatorNodeGeneration: bigint;
  readonly coordinatorExpectedStoreVersion: string;
  readonly phase: number;
  readonly sourceCleanupState: number;
}

const AUTHORITY_MAGIC = Buffer.from('ZLAU');

/** Deterministic Location authority wrapper for one immutable relocation root. */
export class ServiceRelocationAuthorityPayloadCodec {
  read(payload: Uint8Array): CanonicalRelocationSlot | undefined {
    const layout = readCanonicalAuthorityLayout(payload);
    return layout === undefined || layout.slot.byteLength === 0
      ? undefined
      : readCanonicalRelocationSlot(layout.slot);
  }

  clear(currentPayload: Uint8Array, expectedReference: string): Uint8Array {
    const canonical = readCanonicalAuthorityLayout(currentPayload);
    const publication =
      canonical === undefined || canonical.slot.byteLength === 0
        ? undefined
        : readCanonicalRelocationSlot(canonical.slot);
    if (
      canonical === undefined ||
      publication === undefined ||
      publication.reference !== requireText(expectedReference, 'relocation reference')
    ) {
      throw new TypeError('Location authority relocation reference changed.');
    }
    return clearCanonicalRelocationSlot(canonical);
  }
}

/** Returns the application authority payload hidden by relocation metadata. */
export function serviceRelocationAuthorityApplicationPayload(payload: Uint8Array): Buffer {
  const canonical = readCanonicalAuthorityLayout(payload);
  if (canonical === undefined || canonical.slot.byteLength === 0) {
    return Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength);
  }
  readCanonicalRelocationSlot(canonical.slot);
  return clearCanonicalRelocationSlot(canonical);
}

function readCanonicalAuthorityLayout(payload: Uint8Array): CanonicalAuthorityLayout | undefined {
  const bytes = Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength);
  if (!bytes.subarray(0, AUTHORITY_MAGIC.length).equals(AUTHORITY_MAGIC)) return undefined;
  const layout = decodeCanonicalAuthorityLayout(bytes);
  if (layout === undefined) {
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.DataLost,
      'Stored ZLAU authority envelope is invalid.'
    );
  }
  return layout;
}

function readCanonicalRelocationSlot(bytes: Buffer): CanonicalRelocationSlot {
  const slot = decodeCanonicalRelocationSlot(bytes);
  if (slot === undefined) {
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.DataLost,
      'Stored ZLAU authority relocation slot is invalid.'
    );
  }
  return slot;
}

function decodeCanonicalAuthorityLayout(bytes: Buffer): CanonicalAuthorityLayout | undefined {
  try {
    if (bytes.byteLength < 20 || bytes.byteLength > AUTHORITY_ENVELOPE_MAX_BYTES) return undefined;
    const reader = new CanonicalReader(bytes);
    reader.take(AUTHORITY_MAGIC.length);
    if (reader.u8() !== 1) return undefined;
    const flags = reader.u16();
    if (flags !== 0) return undefined;
    const body = reader.take(reader.u32());
    const checksumOffset = reader.offset;
    if (reader.u32() !== crc32c(bytes.subarray(0, checksumOffset)) || !reader.done) {
      return undefined;
    }
    const bodyReader = new CanonicalReader(body);
    bodyReader.u8();
    bodyReader.u8();
    bodyReader.take(bodyReader.u16());
    bodyReader.text8(false);
    bodyReader.u64();
    bodyReader.text8(false);
    bodyReader.text8(false);
    bodyReader.u64();
    const slotStart = bodyReader.offset;
    const presence = bodyReader.u8();
    if (presence > 1) return undefined;
    const slot = bodyReader.take(bodyReader.u32());
    const slotEnd = bodyReader.offset;
    if ((presence === 0) !== (slot.byteLength === 0)) return undefined;
    return {
      flags,
      body,
      slotStart,
      slotEnd,
      slot
    };
  } catch {
    return undefined;
  }
}

function decodeCanonicalRelocationSlot(payload: Uint8Array): CanonicalRelocationSlot | undefined {
  try {
    const reader = new CanonicalReader(payload);
    const aggregateId = serviceRelocationIdFromWire({ high: reader.u64(), low: reader.u64() });
    if (aggregateId === undefined) return undefined;
    const aggregateGeneration = reader.u64();
    const targetAttemptGeneration = reader.u64();
    const reference = reader.text16();
    const checksumCrc32c = reader.u32();
    const sourceNodeRid = reader.text8(false);
    const sourceNodeGeneration = reader.u64();
    const sourceOwnerId = reader.text8(false);
    const sourceOwnerLeaseGeneration = reader.u64();
    const targetNodeRid = reader.text8(true);
    const targetNodeGeneration = reader.u64();
    const targetOwnerId = reader.text8(true);
    const targetOwnerLeaseGeneration = reader.u64();
    const coordinatorOwnerId = reader.text8(false);
    const coordinatorLeaseGeneration = reader.u64();
    const coordinatorNodeRid = reader.text8(false);
    const coordinatorNodeGeneration = reader.u64();
    const coordinatorExpectedStoreVersion = reader.text8(true);
    const phase = reader.u8();
    const applicationVersion = reader.i64();
    const sourceCleanupState = reader.u8();
    if (
      !reader.done ||
      aggregateGeneration > 0x7fff_ffff_ffff_fffen ||
      (aggregateGeneration === 0n &&
        phase !== zlauPhaseByWire[RelocationPhase.RELOCATION_PHASE_PREPARING]) ||
      targetAttemptGeneration > MAX_RELOCATION_GENERATION ||
      sourceNodeGeneration === 0n ||
      sourceNodeGeneration > MAX_RELOCATION_GENERATION ||
      sourceOwnerLeaseGeneration === 0n ||
      sourceOwnerLeaseGeneration > MAX_RELOCATION_GENERATION ||
      targetNodeGeneration > MAX_RELOCATION_GENERATION ||
      targetOwnerLeaseGeneration > MAX_RELOCATION_GENERATION ||
      coordinatorLeaseGeneration === 0n ||
      coordinatorLeaseGeneration > MAX_RELOCATION_GENERATION ||
      coordinatorNodeGeneration === 0n ||
      coordinatorNodeGeneration > MAX_RELOCATION_GENERATION ||
      !zlauPhases.includes(phase) ||
      applicationVersion < 0n ||
      sourceCleanupState > 2
    )
      return undefined;
    return {
      aggregateId,
      aggregateGeneration,
      targetAttemptGeneration,
      reference,
      checksumCrc32c,
      sourceNodeRid,
      sourceNodeGeneration,
      sourceOwnerId,
      sourceOwnerLeaseGeneration,
      targetNodeRid,
      targetNodeGeneration,
      applicationVersion,
      targetOwnerId,
      targetOwnerLeaseGeneration,
      coordinatorOwnerId,
      coordinatorLeaseGeneration,
      coordinatorNodeRid,
      coordinatorNodeGeneration,
      coordinatorExpectedStoreVersion,
      phase,
      sourceCleanupState
    };
  } catch {
    return undefined;
  }
}

function clearCanonicalRelocationSlot(layout: CanonicalAuthorityLayout): Buffer {
  const body = Buffer.concat([
    layout.body.subarray(0, layout.slotStart),
    Buffer.alloc(5),
    layout.body.subarray(layout.slotEnd)
  ]);
  const envelope = Buffer.concat([
    AUTHORITY_MAGIC,
    Buffer.of(1),
    canonicalU16(layout.flags),
    canonicalU32(body.byteLength),
    body
  ]);
  return Buffer.concat([envelope, canonicalU32(crc32c(envelope))]);
}

export function encodeServiceRelocationEnvelope(
  envelope: ServiceRelocationEnvelope,
  applicationVersion: bigint
): Buffer {
  const aggregate = relocationId(canonicalUuid(envelope.aggregateId, 'aggregate id'));
  const encodedApplicationVersion = nonNegativeBigInt(applicationVersion, 'application version');
  const participants = canonicalParticipants(envelope.participants);
  const root =
    participants.find((value) => value.rootSpotId !== undefined) ??
    participants.find((value) => value.objectKind !== 'actor') ??
    participants[0]!;
  const rootObjectKind = root.rootObjectKind ?? root.objectKind;
  if (rootObjectKind === 'actor' && participants.length !== 1) {
    throw new TypeError('Standalone Actor relocation requires one participant.');
  }
  const applicationStates = participants.map((participant, index) => {
    const hasState = participant.applicationStatePresent !== false;
    if (!hasState && participant.applicationState.byteLength !== 0) {
      throw new TypeError('Absent relocation application state must have an empty payload.');
    }
    return {
      participantId: BigInt(index + 1),
      hasState,
      payload: participant.applicationState
    };
  });
  const saved = participants
    .flatMap((participant, index) =>
      participant.queuedMessages.map((message) => {
        if (message.payload instanceof Uint8Array) {
          throw new TypeError('Relocation stream requires frozen saved work.');
        }
        return {
          participantId: BigInt(index + 1),
          order: positiveBigInt(message.sequence, 'queue sequence'),
          frozenRecord: message.payload
        };
      })
    )
    .sort(compareParticipantOrder);
  if (
    saved.some(
      (value, index) => index > 0 && compareParticipantOrder(saved[index - 1]!, value) === 0
    )
  ) {
    throw new TypeError('Relocation queue sequences must be unique per participant.');
  }
  const timers = participants
    .flatMap((participant, index) =>
      participant.timers.map((timer) => ({
        participantId: BigInt(index + 1),
        timer
      }))
    )
    .sort((a, b) =>
      a.participantId === b.participantId
        ? Buffer.compare(Buffer.from(a.timer.timerId), Buffer.from(b.timer.timerId))
        : a.participantId < b.participantId
          ? -1
          : 1
    );
  if (
    timers.some(
      (value, index) =>
        index > 0 &&
        timers[index - 1]!.participantId === value.participantId &&
        timers[index - 1]!.timer.timerId === value.timer.timerId
    )
  ) {
    throw new TypeError('Relocation timer ids must be unique per participant.');
  }
  const nextOrder = new Map<bigint, bigint>();
  for (const value of saved) {
    const current = nextOrder.get(value.participantId) ?? 0n;
    if (value.order > current) nextOrder.set(value.participantId, value.order);
  }
  const pending = timers
    .flatMap(({ participantId, timer }) =>
      timer.pendingTicks.map((tick) => {
        const current = nextOrder.get(participantId) ?? 0n;
        const order =
          tick.order === undefined
            ? current + 1n
            : positiveBigInt(tick.order, 'pending timer order');
        if (order > current) nextOrder.set(participantId, order);
        return { participantId, order, timerName: timer.timerId, tick };
      })
    )
    .sort(compareParticipantOrder);
  const wire: RelocationStreamRecords = {
    relocationHigh: aggregate.high,
    relocationLow: aggregate.low,
    object: toGeneratedRelocationObject(root, rootObjectKind),
    applicationVersion: encodedApplicationVersion,
    applicationStates,
    savedWork: saved,
    timerRegistrations: timers.map(({ participantId, timer }) => ({
      participantId,
      name: timer.timerId,
      handlerType: timer.handlerType,
      periodMilliseconds: BigInt(positiveInteger(timer.intervalMs, 'timer interval')),
      overrunPolicy: timerPolicy(timer.overrunPolicy),
      maxCatchUpTicks: BigInt(positiveInteger(timer.maxCatchUpTicks, 'timer catch-up limit')),
      stopOnUnhandledException: requireBoolean(
        timer.stopOnUnhandledException,
        'timer stop-on-error flag'
      ),
      lastCompletedDeliveryIndex: nonNegativeBigInt(timer.deliveryIndex, 'timer delivery index'),
      lastCompletedScheduledIndex: nonNegativeBigInt(
        timer.lastScheduledIndex,
        'timer scheduled index'
      ),
      nextScheduledAtUnixMilliseconds: nonNegativeUnixMilliseconds(
        timer.dueAtUnixMs,
        'timer due time'
      )
    })),
    sessionBindings: participants.flatMap((participant, index) =>
      participant.sessionBinding === undefined
        ? []
        : [{ ...participant.sessionBinding, participantId: BigInt(index + 1) }]
    ),
    pendingTimerTicks: pending.map((value) => ({
      participantId: value.participantId,
      order: value.order,
      timerName: value.timerName,
      deliveryIndex: nonNegativeBigInt(value.tick.deliveryIndex, 'pending timer delivery index'),
      scheduledIndex: nonNegativeBigInt(value.tick.scheduledIndex, 'pending timer scheduled index'),
      scheduledAtUnixMilliseconds: nonNegativeUnixMilliseconds(
        value.tick.scheduledAtUnixMs,
        'pending timer scheduled time'
      ),
      skippedTicks: nonNegativeBigInt(value.tick.skippedTicks, 'pending timer skipped ticks')
    }))
  };
  return encodeRelocationStream(wire);
}

function projectServiceRelocationEnvelope(
  generated: RelocationStreamRecords,
  aggregateGeneration: bigint
): ServiceRelocationEnvelope {
  const aggregateId = serviceRelocationIdFromWire({
    high: generated.relocationHigh,
    low: generated.relocationLow
  });
  if (aggregateId === undefined) throw new TypeError('Invalid relocation identity.');
  positiveBigInt(aggregateGeneration, 'aggregate generation');
  // #66 PM wire 후속: 이 불변식은 스펙·생성 validator로 옮긴다.
  if (
    generated.applicationStates.length === 0 ||
    (generated.object.kind !== 'userSpot' && generated.applicationStates.length !== 1)
  ) {
    throw new TypeError('Relocation application-state inventory does not match its root.');
  }
  const bindings = new Map(
    generated.sessionBindings.map((binding) => [binding.participantId, binding])
  );
  for (const id of bindings.keys()) {
    if (id > BigInt(generated.applicationStates.length))
      throw new TypeError('Session binding participant is outside its inventory.');
  }
  const participants = generated.applicationStates.map((state, index) => {
    if (state.participantId !== BigInt(index + 1)) {
      throw new TypeError('Application state participant order is invalid.');
    }
    const binding = bindings.get(state.participantId);
    return {
      ...wireParticipant(state.participantId, state.hasState, state.payload),
      ...(binding === undefined ? {} : { sessionBinding: binding })
    };
  });
  const byId = new Map(participants.map((value) => [value.participantId!, value]));
  const participant = (id: bigint) => {
    const value = byId.get(id);
    if (value === undefined) {
      throw new TypeError('Relocation record names an unknown participant.');
    }
    return value;
  };
  for (const work of generated.savedWork) {
    participant(work.participantId).queuedMessages.push({
      sequence: work.order,
      payload: work.frozenRecord
    });
  }
  for (const timer of generated.timerRegistrations) {
    const dueAtUnixMs = unixMilliseconds(timer.nextScheduledAtUnixMilliseconds);
    const intervalMs = unixMilliseconds(timer.periodMilliseconds);
    participant(timer.participantId).timers.push({
      timerId: timer.name,
      handlerType: timer.handlerType,
      // The wire anchors the nominal schedule by its next due time: the next
      // nominal tick after the completed ScheduledIndex (Spot timer §1).
      startedAtUnixMs: dueAtUnixMs - Number(timer.lastCompletedScheduledIndex + 1n) * intervalMs,
      dueAtUnixMs,
      intervalMs,
      overrunPolicy: timerPolicies.get(timer.overrunPolicy)!,
      maxCatchUpTicks: unixMilliseconds(timer.maxCatchUpTicks),
      stopOnUnhandledException: timer.stopOnUnhandledException,
      deliveryIndex: timer.lastCompletedDeliveryIndex,
      lastScheduledIndex: timer.lastCompletedScheduledIndex,
      pendingTicks: []
    });
  }
  for (const tick of generated.pendingTimerTicks) {
    const timer = participant(tick.participantId).timers.find(
      (value) => value.timerId === tick.timerName
    );
    if (timer === undefined) {
      throw new TypeError('Relocation pending tick names an unknown timer.');
    }
    (timer.pendingTicks as ServiceRelocationPendingTimerTick[]).push({
      order: tick.order,
      deliveryIndex: tick.deliveryIndex,
      scheduledIndex: tick.scheduledIndex,
      scheduledAtUnixMs: unixMilliseconds(tick.scheduledAtUnixMilliseconds),
      skippedTicks: tick.skippedTicks
    });
  }
  const rootParticipant = participants[0]!;
  const rootProjection = fromGeneratedRelocationObject(generated.object);
  return {
    aggregateId,
    aggregateGeneration,
    applicationVersion: generated.applicationVersion,
    participants: participants.map((value) =>
      value === rootParticipant ? { ...value, ...rootProjection } : value
    ),
    memberships: []
  };
}

function joinRelocationAttachment(message: ServiceWireValue) {
  return {
    message,
    metadataEncodedBytes:
      message.metadata === undefined
        ? 0
        : receivedServiceWireBytes(message.metadata as object)!.byteLength
  };
}

const attachmentParsers = {
  JoinRelocationSavedWorkPayload(bytes: Uint8Array) {
    return joinRelocationAttachment(
      parseServiceWireMessage('JoinRelocationSavedWorkPayload', bytes)
    );
  }
};

interface RelocationStreamRecords {
  readonly relocationHigh: bigint;
  readonly relocationLow: bigint;
  readonly object: ServiceWireRelocationObject;
  readonly applicationVersion: bigint;
  readonly applicationStates: readonly {
    readonly participantId: bigint;
    readonly hasState: boolean;
    readonly payload: Uint8Array;
  }[];
  readonly savedWork: readonly {
    readonly participantId: bigint;
    readonly order: bigint;
    readonly frozenRecord: ServiceWireFrozenRecord;
  }[];
  readonly timerRegistrations: readonly RelocationTimerRegistration[];
  readonly pendingTimerTicks: readonly RelocationPendingTimerTick[];
  readonly sessionBindings: readonly RelocationSessionBinding[];
}

function encodeRelocationStream(wire: RelocationStreamRecords): Buffer {
  const records: Uint8Array[] = [];
  let byteLength = 0;
  const append = (
    header: ServiceWireValue,
    payload: Uint8Array = Buffer.alloc(0),
    attachment?: ServiceWireSavedWorkAttachment
  ) => {
    const value = {
      ...header,
      payloadLength: payload.byteLength === 0 ? undefined : BigInt(payload.byteLength)
    };
    const error = validateRelocationRecordPayload(
      value,
      payload,
      attachment === undefined
        ? attachmentParsers
        : {
            JoinRelocationSavedWorkPayload: () => attachment
          }
    );
    if ('rule' in error) throw new ServiceWireValidationError(error);
    if (byteLength + payload.byteLength > BOUNDS.relocationEnvelopeBytes) {
      throw new RangeError('Relocation stream exceeds its encoded size bound.');
    }
    const bytes = encodeDelimitedServiceWireMessage('RelocationRecordHeader', value);
    byteLength += bytes.byteLength + payload.byteLength;
    records.push(bytes, payload);
  };
  append({
    root: {
      relocation: { high: wire.relocationHigh, low: wire.relocationLow },
      object: relocationObjectToWire(wire.object),
      applicationVersion: wire.applicationVersion
    }
  });
  for (const state of wire.applicationStates) {
    append(
      {
        applicationState: {
          participantId: state.participantId,
          applicationState: state.hasState ? {} : undefined
        }
      },
      state.payload
    );
  }
  for (const work of wire.savedWork) {
    const { wire: record, rawPayload, attachment } = work.frozenRecord;
    append(
      { savedWork: { participantId: work.participantId, order: work.order, record } },
      rawPayload,
      attachment
    );
  }
  for (const timer of wire.timerRegistrations) {
    append({ timerRegistration: timer });
  }
  for (const tick of wire.pendingTimerTicks) append({ pendingTimerTick: tick });
  for (const binding of wire.sessionBindings) append({ sessionBinding: binding });
  if (byteLength > BOUNDS.relocationEnvelopeBytes) {
    throw new RangeError('Relocation stream exceeds its encoded size bound.');
  }
  return Buffer.concat(records, byteLength);
}

export function createServiceRelocationStreamDecoder(
  declaredBytes: number,
  expectedCrc32c: number,
  aggregateGeneration: bigint,
  objectKind?: ServiceWireRelocationObject['kind']
): { push(chunk: Uint8Array): void; finish(): ServiceRelocationEnvelope } {
  type Root = {
    relocation: { high: bigint; low: bigint };
    object: ServiceWireValue;
    applicationVersion: bigint;
  };
  let root: Root | undefined;
  const applicationStates: Array<RelocationStreamRecords['applicationStates'][number]> = [];
  const savedWork: Array<RelocationStreamRecords['savedWork'][number]> = [];
  const timerRegistrations: Array<RelocationStreamRecords['timerRegistrations'][number]> = [];
  const pendingTimerTicks: Array<RelocationStreamRecords['pendingTimerTicks'][number]> = [];
  const sessionBindings: Array<RelocationStreamRecords['sessionBindings'][number]> = [];
  const validator = createRelocationStreamValidator({
    declaredBytes,
    expectedCrc32c,
    parseHeader(header) {
      return parseServiceWireMessage(
        'RelocationRecordHeader',
        Buffer.from(header.buffer, header.byteOffset, header.byteLength)
      );
    },
    attachmentParsers,
    onRecord(header: ServiceWireValue, payload, attachment) {
      if (header.root !== undefined) root = header.root as Root;
      if (header.applicationState !== undefined) {
        const state = header.applicationState as {
          participantId: bigint;
          applicationState?: object;
        };
        applicationStates.push({
          participantId: state.participantId,
          hasState: state.applicationState !== undefined,
          payload
        });
      }
      if (header.savedWork !== undefined) {
        const work = header.savedWork as {
          participantId: bigint;
          order: bigint;
          record: ServiceWireValue;
        };
        const frozenBytes = receivedServiceWireBytes(work.record)!;
        savedWork.push({
          participantId: work.participantId,
          order: work.order,
          frozenRecord: projectRelocationSavedWork(
            work.record,
            payload,
            frozenBytes,
            attachment === undefined ? undefined : joinRelocationAttachment(attachment)
          )
        });
      }
      if (header.timerRegistration !== undefined) {
        timerRegistrations.push(header.timerRegistration as RelocationTimerRegistration);
      }
      if (header.pendingTimerTick !== undefined) {
        pendingTimerTicks.push(
          header.pendingTimerTick as RelocationStreamRecords['pendingTimerTicks'][number]
        );
      }
      if (header.sessionBinding !== undefined) {
        sessionBindings.push(
          header.sessionBinding as RelocationStreamRecords['sessionBindings'][number]
        );
      }
    }
  });
  return {
    push(chunk) {
      const error = validator.push(chunk);
      if (error !== null) throw new ServiceWireValidationError(error);
    },
    finish() {
      const error = validator.finish();
      if (error !== null) throw new ServiceWireValidationError(error);
      const object = relocationObjectFromWire(root!.object);
      if (objectKind !== undefined && object.kind !== objectKind) {
        throw new TypeError('Relocation stream root object kind is invalid.');
      }
      return projectServiceRelocationEnvelope(
        {
          relocationHigh: root!.relocation.high,
          relocationLow: root!.relocation.low,
          object,
          applicationVersion: root!.applicationVersion,
          applicationStates,
          savedWork,
          timerRegistrations,
          pendingTimerTicks,
          sessionBindings
        },
        aggregateGeneration
      );
    }
  };
}

function toGeneratedRelocationObject(
  root: ServiceRelocationParticipant,
  objectKind: ZLinkPlacementObjectKind
): ServiceWireRelocationObject {
  const objectId = root.rootSpotId ?? authorityGlobalId(root.key);
  const objectGeneration = root.rootSpotGeneration ?? root.objectGeneration;
  if (objectKind === 'actor') {
    return {
      kind: 'actor',
      actorId: objectId,
      objectGeneration,
      expectedAuthorityOwnerGeneration: root.rootOwnerGeneration ?? root.authorityOwnerGeneration
    };
  }
  if (objectKind === 'user_spot') {
    return {
      kind: 'userSpot',
      spotId: objectId,
      objectGeneration,
      expectedAuthorityOwnerGeneration: root.rootOwnerGeneration ?? root.authorityOwnerGeneration
    };
  }
  return {
    kind: 'instanceSpot',
    stableType: root.rootStableType ?? root.stableType,
    spotId: objectId,
    objectGeneration
  };
}

function fromGeneratedRelocationObject(
  object: ServiceWireRelocationObject
): Pick<
  ServiceRelocationParticipant,
  'rootSpotId' | 'rootSpotGeneration' | 'rootOwnerGeneration' | 'rootObjectKind' | 'rootStableType'
> {
  if (object.kind === 'actor') {
    return {
      rootSpotId: object.actorId,
      rootSpotGeneration: object.objectGeneration,
      rootOwnerGeneration: object.expectedAuthorityOwnerGeneration,
      rootObjectKind: 'actor'
    };
  }
  if (object.kind === 'userSpot') {
    return {
      rootSpotId: object.spotId,
      rootSpotGeneration: object.objectGeneration,
      rootOwnerGeneration: object.expectedAuthorityOwnerGeneration,
      rootObjectKind: 'user_spot'
    };
  }
  return {
    rootSpotId: object.spotId,
    rootSpotGeneration: object.objectGeneration,
    rootObjectKind: 'instance_spot',
    rootStableType: object.stableType
  };
}

function canonicalParticipants(
  values: readonly ServiceRelocationParticipant[]
): readonly ServiceRelocationParticipant[] {
  if (values.length === 0)
    throw new TypeError('Relocation participant count is outside its bound.');
  const participants = [...values].sort((a, b) =>
    Buffer.compare(Buffer.from(a.key), Buffer.from(b.key))
  );
  if (new Set(participants.map((value) => value.key)).size !== participants.length) {
    throw new TypeError('Relocation participants must have unique keys.');
  }
  return participants;
}

function authorityGlobalId(key: string): string {
  try {
    return decodeAuthorityKey({ value: key } as ZLinkAuthorityKey).globalId;
  } catch {
    const marker = key.indexOf(':');
    return marker < 0
      ? requireText(key, 'participant key')
      : requireText(key.slice(marker + 1), 'participant key');
  }
}

function relocationId(value: string): { readonly high: bigint; readonly low: bigint } {
  const hex = value.replaceAll('-', '');
  return { high: BigInt(`0x${hex.slice(0, 16)}`), low: BigInt(`0x${hex.slice(16)}`) };
}

export function serviceRelocationIdFromWire(value: {
  readonly high: bigint;
  readonly low: bigint;
}): string | undefined {
  if (value.high === 0n && value.low === 0n) return undefined;
  const hex = value.high.toString(16).padStart(16, '0') + value.low.toString(16).padStart(16, '0');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function compareParticipantOrder<
  T extends { readonly participantId: bigint; readonly order: bigint }
>(a: T, b: T): number {
  return a.participantId === b.participantId
    ? a.order < b.order
      ? -1
      : a.order > b.order
        ? 1
        : 0
    : a.participantId < b.participantId
      ? -1
      : 1;
}

function timerPolicy(value: string): zlink.framework.service.v1.TimerOverrunPolicyKind {
  for (const [wire, policy] of timerPolicies) {
    if (value === policy) return wire;
  }
  throw new TypeError('Timer overrun policy is invalid.');
}

const timerPolicies = new Map([
  [
    TimerOverrunPolicyKind.TIMER_OVERRUN_POLICY_KIND_SKIP_LATE_TICKS,
    ZLinkTimerOverrunPolicy.SkipLateTicks
  ],
  [
    TimerOverrunPolicyKind.TIMER_OVERRUN_POLICY_KIND_CATCH_UP_BOUNDED,
    ZLinkTimerOverrunPolicy.CatchUpBounded
  ],
  [
    TimerOverrunPolicyKind.TIMER_OVERRUN_POLICY_KIND_DELAY_NEXT_TICK,
    ZLinkTimerOverrunPolicy.DelayNextTick
  ]
]);

function nonNegativeUnixMilliseconds(value: number, label: string): bigint {
  const parsed = safeInteger(value, label);
  if (parsed < 0) throw new TypeError(`${label} must not be negative.`);
  return BigInt(parsed);
}

function unixMilliseconds(value: bigint): number {
  if (value > BigInt(Number.MAX_SAFE_INTEGER))
    throw new TypeError('Unix milliseconds exceed Node safe integer range.');
  return Number(value);
}

function wireParticipant(
  participantId: bigint,
  applicationStatePresent: boolean,
  applicationState: Uint8Array
): ServiceRelocationParticipant & {
  queuedMessages: ServiceRelocationQueuedMessage[];
  timers: ServiceRelocationTimer[];
} {
  return {
    participantId,
    key: `wire:${participantId}`,
    objectKind: 'actor',
    stableType: 'wire',
    objectGeneration: 1n,
    authorityOwnerGeneration: 1n,
    applicationStatePresent,
    applicationState,
    boundSessionState: Buffer.alloc(0),
    queuedMessages: [],
    timers: []
  };
}

const CRC32C_TABLE = Uint32Array.from({ length: 256 }, (_, value) => {
  let crc = value;
  for (let bit = 0; bit < 8; bit++) {
    crc = (crc >>> 1) ^ ((crc & 1) === 0 ? 0 : 0x82f6_3b78);
  }
  return crc >>> 0;
});

export function crc32c(payload: Uint8Array): number {
  return (updateCrc32c(0xffff_ffff, payload) ^ 0xffff_ffff) >>> 0;
}

export function computeBoundaryChecksum(records: Iterable<Uint8Array>): number {
  let state = 0xffff_ffff;
  for (const record of records) state = updateCrc32c(state, record);
  return (state ^ 0xffff_ffff) >>> 0;
}

function updateCrc32c(state: number, bytes: Uint8Array): number {
  for (const byte of bytes) {
    state = CRC32C_TABLE[(state ^ byte) & 0xff]! ^ (state >>> 8);
  }
  return state;
}

function requireText(value: unknown, label: string): string {
  if (typeof value !== 'string' || value.length === 0 || value.includes('\0')) {
    throw new TypeError(`${label} must be non-empty text without NUL.`);
  }
  return value;
}

function canonicalUuid(value: unknown, label: string): string {
  const text = requireText(value, label);
  if (
    !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u.test(text) ||
    /^0{8}-0{4}-0{4}-0{4}-0{12}$/u.test(text)
  ) {
    throw new TypeError(`${label} must be a lowercase non-zero 128-bit identity.`);
  }
  return text;
}

class CanonicalReader {
  readonly bytes: Buffer;
  offset = 0;

  constructor(payload: Uint8Array) {
    this.bytes = Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength);
  }

  get done(): boolean {
    return this.offset === this.bytes.byteLength;
  }

  u8(): number {
    return this.take(1)[0]!;
  }

  u16(): number {
    return this.take(2).readUInt16BE(0);
  }

  u32(): number {
    return this.take(4).readUInt32BE(0);
  }

  u64(): bigint {
    return this.take(8).readBigUInt64BE(0);
  }

  i64(): bigint {
    return this.take(8).readBigInt64BE(0);
  }

  text8(optional: boolean): string {
    const length = this.u8();
    if (length === 0) {
      if (optional) return '';
      throw new TypeError('Canonical authority text is empty.');
    }
    return canonicalText(this.take(length));
  }

  text16(): string {
    const length = this.u16();
    if (length === 0) throw new TypeError('Canonical authority text is empty.');
    return canonicalText(this.take(length));
  }

  take(length: number): Buffer {
    if (length < 0 || this.offset + length > this.bytes.byteLength) {
      throw new TypeError('Canonical authority payload is truncated.');
    }
    const result = this.bytes.subarray(this.offset, this.offset + length);
    this.offset += length;
    return result;
  }
}

function canonicalText(value: Uint8Array): string {
  const bytes = Buffer.from(value);
  if (bytes.includes(0)) throw new TypeError('Canonical authority text contains NUL.');
  return new TextDecoder('utf-8', { fatal: true }).decode(bytes);
}

function canonicalU16(value: number): Buffer {
  const result = Buffer.alloc(2);
  result.writeUInt16BE(value);
  return result;
}

function canonicalU32(value: number): Buffer {
  if (!Number.isInteger(value) || value < 0 || value > 0xffff_ffff) {
    throw new TypeError('Canonical authority u32 is invalid.');
  }
  const result = Buffer.alloc(4);
  result.writeUInt32BE(value);
  return result;
}

function positiveBigInt(value: unknown, label: string): bigint {
  let parsed: bigint;
  try {
    parsed = typeof value === 'bigint' ? value : BigInt(requireText(value, label));
  } catch {
    throw new TypeError(`${label} must be a positive integer.`);
  }
  if (parsed <= 0n) throw new TypeError(`${label} must be a positive integer.`);
  return parsed;
}

function nonNegativeBigInt(value: unknown, label: string): bigint {
  let parsed: bigint;
  try {
    parsed = typeof value === 'bigint' ? value : BigInt(requireText(value, label));
  } catch {
    throw new TypeError(`${label} must be a non-negative integer.`);
  }
  if (parsed < 0n) throw new TypeError(`${label} must be a non-negative integer.`);
  return parsed;
}

function safeInteger(value: unknown, label: string): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value)) {
    throw new TypeError(`${label} must be a safe integer.`);
  }
  return value;
}

function positiveInteger(value: unknown, label: string): number {
  const parsed = safeInteger(value, label);
  if (parsed <= 0) throw new TypeError(`${label} must be positive.`);
  return parsed;
}

function requireBoolean(value: unknown, label: string): boolean {
  if (typeof value !== 'boolean') throw new TypeError(`${label} must be boolean.`);
  return value;
}
