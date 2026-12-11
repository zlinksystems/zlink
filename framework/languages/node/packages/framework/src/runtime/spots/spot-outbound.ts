import type { ZLinkReplyDecodeContext } from '../channels/channel-envelope';
import { isRequestReplyType } from '../messaging/request-call-arguments';
import type { Type } from '../../contracts/Common/CoreTypes';
import type { ZLinkRuntimeAdmissionGate } from '../admission';
import type { PendingOperation, OperationObserver } from '../foundation/operation-registry';
import {
  createZLinkRequest,
  mapZLinkRequestReply,
  prepareZLinkRequestReply,
  identityRequestReply,
  type ZLinkRequestResult
} from '../messaging/request-result';
import {
  type RoutingId,
  type ZLinkChannelClient,
  type ZLinkChannelRequestCall,
  type ZLinkMessageMetadata,
  type ZLinkPublishCall,
  type ZLinkRequestCall,
  type ZLinkSendCall,
  type ZLinkSpotOutbound,
  type ZLinkSpotPublisherClient,
  type ZLinkSpotRequestCall,
  type ZLinkSpotSendCall,
  ZLinkSpotKind
} from '../../contracts';

import {
  ZLINK_MAX_MESH_NAME_BYTES,
  ZLINK_MAX_STABLE_TYPE_BYTES
} from '../../contracts/Common/CoreTypes';
import type { ZLinkBackendSpot } from '../backend/contracts';
import { ZLinkConfigurationException } from '../configuration';
import { requireZLinkYieldTurn } from '../execution';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import { resolveFrameworkPacketName } from '../messaging/packet-name';
import {
  requireOneWayCompletion,
  throwAlreadySubmitted,
  type ZLinkSubmitResult
} from '../messaging/submission-result';
import { normalizeOpaqueRoutingId } from '../routing-id';
import { deliverOnSerial } from '../workers';
import { resolveSpotHandle, type ResolvedSpotHandle, type SpotHandle } from './spot-handle';
import type { ZLinkSpotRouteTarget } from './spot-routing-internal';
import { ZLinkSpotSerialTurnExecutor } from './spot-serial-turn-executor';

export interface DefaultZLinkSpotOutboundOptions {
  readonly admission?: ZLinkRuntimeAdmissionGate;
  readonly serial: ZLinkSpotSerialTurnExecutor;
  readonly channelClient?: ZLinkChannelClient;
  readonly spotPublisherClient?: ZLinkSpotPublisherClient;
  readonly routedTransport?: ZLinkSpotRoutedTransport;
  readonly spotRouterChannelIdForMesh?: (meshName: string) => string;
  readonly sourceSpotProvider?: () => ZLinkBackendSpot | undefined;
  readonly meshName?: string;
  readonly addressTransport?: ZLinkSpotAddressTransport;
}

export class DefaultZLinkSpotOutbound implements ZLinkSpotOutbound {
  private readonly serial: ZLinkSpotSerialTurnExecutor;
  private readonly channelClient: ZLinkChannelClient | undefined;
  private readonly spotPublisherClient: ZLinkSpotPublisherClient | undefined;
  private readonly routedTransport: ZLinkSpotRoutedTransport | undefined;
  private readonly spotRouterChannelIdForMesh: (meshName: string) => string;
  private readonly sourceSpotProvider: (() => ZLinkBackendSpot | undefined) | undefined;
  private readonly meshName: string | undefined;
  private readonly addressTransport: ZLinkSpotAddressTransport | undefined;

  constructor(private readonly options: DefaultZLinkSpotOutboundOptions) {
    this.serial = options.serial;
    this.channelClient = options.channelClient;
    this.spotPublisherClient = options.spotPublisherClient;
    this.routedTransport = options.routedTransport;
    this.spotRouterChannelIdForMesh =
      options.spotRouterChannelIdForMesh ?? ((meshName) => meshName);
    this.sourceSpotProvider = options.sourceSpotProvider;
    this.meshName = options.meshName;
    this.addressTransport = options.addressTransport;
  }

  sendToSpot(spotId: RoutingId, message: unknown): ZLinkSpotSendCall;
  /** @internal Compatibility path for an already resolved handle. */
  sendToSpot(spot: SpotHandle, message: unknown): ZLinkSendCall;
  sendToSpot(spot: RoutingId | SpotHandle, message: unknown): ZLinkSpotSendCall | ZLinkSendCall {
    if (typeof spot !== 'object') {
      return createAddressedSpotSendCall(
        this.serial,
        this.requireAddressTransport(),
        spot,
        message,
        this.sourceSpotProvider,
        this.options.admission
      );
    }
    return wrapRoutedSpotSendCall(
      this.serial,
      this.requireRoutedTransport(),
      spot,
      message,
      this.spotRouterChannelIdForMesh,
      this.sourceSpotProvider
    );
  }

  requestToSpot(spotId: RoutingId, request: unknown): ZLinkSpotRequestCall;
  /** @internal Compatibility path for an already resolved handle. */
  requestToSpot(spot: SpotHandle, request: unknown): ZLinkRequestCall;
  requestToSpot(
    spot: RoutingId | SpotHandle,
    request: unknown
  ): ZLinkSpotRequestCall | ZLinkRequestCall {
    if (typeof spot !== 'object') {
      return createAddressedSpotRequestCall(
        this.serial,
        this.requireAddressTransport(),
        spot,
        request,
        this.sourceSpotProvider,
        this.options.admission
      );
    }
    return wrapRoutedSpotRequestCall(
      this.serial,
      this.requireRoutedTransport(),
      spot,
      request,
      this.spotRouterChannelIdForMesh,
      this.sourceSpotProvider
    );
  }

  publish(channelName: string, topic: string, event: unknown): ZLinkPublishCall {
    if (this.spotPublisherClient !== undefined) {
      return wrapPublishCall(
        this.serial,
        this.spotPublisherClient.publish(this.requireMeshName(), channelName, topic, event)
      );
    }
    throw new ZLinkConfigurationException(
      'Spot outbound publish requires a configured Spot publisher client.'
    );
  }

  sendToChannel(channelName: string, message: unknown): ZLinkSendCall {
    return wrapSendCall(
      this.serial,
      this.requireChannelClient().sendToChannel(channelName, message)
    );
  }

  requestToChannel(channelName: string, request: unknown): ZLinkChannelRequestCall {
    return wrapRequestCall(
      this.serial,
      this.requireChannelClient().requestToChannel(channelName, request)
    );
  }

  private requireChannelClient(): ZLinkChannelClient {
    if (this.channelClient === undefined) {
      throw new ZLinkConfigurationException('Spot channel outbound runtime is not started.');
    }
    return this.channelClient;
  }

  private requireMeshName(): string {
    if (this.meshName === undefined || this.meshName.length === 0) {
      throw new ZLinkConfigurationException('Spot channel outbound requires a MeshName context.');
    }
    return this.meshName;
  }

  private requireRoutedTransport(): ZLinkSpotRoutedTransport {
    if (this.routedTransport === undefined) {
      throw new ZLinkConfigurationException('Spot routed outbound runtime is not started.');
    }
    return this.routedTransport;
  }

  private requireAddressTransport(): ZLinkSpotAddressTransport {
    if (this.addressTransport === undefined) {
      throw new ZLinkConfigurationException('Spot address outbound runtime is not started.');
    }
    return this.addressTransport;
  }
}

export interface ZLinkSpotAddressCallOptions {
  readonly onAdmitted?: () => void;
  readonly metadata?: ReadonlyMap<string, string>;
  readonly instanceSpot: boolean;
  readonly instanceSpotType?: string;
  readonly initialMeshName?: string;
  readonly timeoutMs?: number;
  readonly requestOperation?: PendingOperation<unknown>;
  readonly signal?: AbortSignal;
  readonly sourceSpot?: ZLinkBackendSpot;
}

/**
 * Resolves current authority and owns Missing Instance placement and
 * activation. Public callers never handle an owner or generation fence.
 */
export interface ZLinkSpotAddressTransport {
  sendToSpotAddress(
    spotId: RoutingId,
    message: unknown,
    options: Omit<ZLinkSpotAddressCallOptions, 'timeoutMs' | 'signal'>
  ): Promise<ZLinkSubmitResult>;
  requestToSpotAddress<TReply = unknown>(
    spotId: RoutingId,
    request: unknown,
    options: ZLinkSpotAddressCallOptions,
    replyType?: Type<TReply>
  ): Promise<TReply>;
}

export interface ZLinkSpotRoutedTransport {
  sendToSpot(
    spotRouteTarget: ZLinkSpotRouteTarget,
    message: unknown,
    options: ZLinkSpotRoutedSendOptions
  ): Promise<ZLinkSubmitResult>;
  sendFromSpotToSpot?(
    sourceSpot: ZLinkBackendSpot,
    spotRouteTarget: ZLinkSpotRouteTarget,
    message: unknown,
    options: ZLinkSpotRoutedSendOptions
  ): Promise<ZLinkSubmitResult>;
  requestToSpot<TReply = unknown>(
    spotRouteTarget: ZLinkSpotRouteTarget,
    request: unknown,
    options: ZLinkSpotRoutedRequestOptions<TReply>,
    destination?: OperationObserver<unknown, unknown>
  ): ZLinkRequestResult<TReply>;
  requestFromSpotToSpot?<TReply = unknown>(
    sourceSpot: ZLinkBackendSpot,
    spotRouteTarget: ZLinkSpotRouteTarget,
    request: unknown,
    options: ZLinkSpotRoutedRequestOptions<TReply>,
    destination?: OperationObserver<unknown, unknown>
  ): ZLinkRequestResult<TReply>;
}

export interface ZLinkSpotRoutedSendOptions {
  readonly instanceSpot?: boolean;
  readonly packetName?: string;
  readonly metadata?: ReadonlyMap<string, string>;
}

export interface ZLinkSpotRoutedRequestOptions<
  TReply = unknown
> extends ZLinkSpotRoutedSendOptions, ZLinkReplyDecodeContext<TReply> {
  readonly deadlineMs?: number;
  readonly onAdmitted?: () => void;
  readonly timeoutMs?: number;
  readonly requestOperation?: PendingOperation<unknown>;
  readonly signal?: AbortSignal;
}

interface MutableAddressCallOptions {
  readonly metadata: Map<string, string>;
  metadataPresent: boolean;
  instanceSpot: boolean;
  instanceSpotType?: string;
  initialMeshName?: string;
  timeoutMs?: number;
  submitted: boolean;
  readonly selected: Set<string>;
}

function createAddressedSpotSendCall(
  serial: ZLinkSpotSerialTurnExecutor,
  transport: ZLinkSpotAddressTransport,
  spotId: RoutingId,
  message: unknown,
  sourceSpotProvider?: () => ZLinkBackendSpot | undefined,
  admission?: ZLinkRuntimeAdmissionGate
): ZLinkSpotSendCall {
  const options = newAddressCallOptions();
  return {
    metadata(key: string | ZLinkMessageMetadata, value?: string) {
      addMetadata(options, key, value);
      return this;
    },
    instanceSpot(instanceSpotType?: string) {
      selectOnce(options, 'instanceSpot');
      options.instanceSpot = true;
      if (instanceSpotType !== undefined) {
        options.instanceSpotType = requireAddressValue(
          instanceSpotType,
          'Instance Spot type',
          ZLINK_MAX_STABLE_TYPE_BYTES
        );
      }
      return this;
    },
    inMesh(meshName: string) {
      selectOnce(options, 'inMesh');
      options.initialMeshName = requireAddressValue(
        meshName,
        'Mesh name',
        ZLINK_MAX_MESH_NAME_BYTES
      );
      return this;
    },
    async submit(): Promise<void> {
      markSubmitted(options, admission);
      const pending = startRequestOnSerial(serial, () => ({
        pending: transport.sendToSpotAddress(
          spotId,
          message,
          freezeAddressCallOptions(options, sourceSpotProvider?.())
        )
      }));
      const result = await (serial.isCurrentTurn ? pending : deliverOnSerial(serial, pending));
      requireOneWayCompletion(
        result,
        'Spot send',
        ZLinkFrameworkInternalErrorKind.SpotRouteNotFound
      );
    }
  };
}

function createAddressedSpotRequestCall(
  serial: ZLinkSpotSerialTurnExecutor,
  transport: ZLinkSpotAddressTransport,
  spotId: RoutingId,
  request: unknown,
  sourceSpotProvider?: () => ZLinkBackendSpot | undefined,
  admission?: ZLinkRuntimeAdmissionGate
): ZLinkSpotRequestCall {
  const options = newAddressCallOptions();
  const begin = <TReply>(
    replyType: Type<TReply> | undefined,
    signal?: AbortSignal,
    onAdmitted?: () => void
  ) => {
    return startRequestOnSerial<TReply>(serial, () => ({
      pending: transport.requestToSpotAddress(
        spotId,
        request,
        {
          ...freezeAddressCallOptions(options, sourceSpotProvider?.()),
          timeoutMs: options.timeoutMs,
          signal,
          onAdmitted
        },
        replyType
      )
    }));
  };
  return {
    metadata(key: string | ZLinkMessageMetadata, value?: string) {
      addMetadata(options, key, value);
      return this;
    },
    instanceSpot(instanceSpotType?: string) {
      selectOnce(options, 'instanceSpot');
      options.instanceSpot = true;
      if (instanceSpotType !== undefined) {
        options.instanceSpotType = requireAddressValue(
          instanceSpotType,
          'Instance Spot type',
          ZLINK_MAX_STABLE_TYPE_BYTES
        );
      }
      return this;
    },
    inMesh(meshName: string) {
      selectOnce(options, 'inMesh');
      options.initialMeshName = requireAddressValue(
        meshName,
        'Mesh name',
        ZLINK_MAX_MESH_NAME_BYTES
      );
      return this;
    },
    timeout(timeoutMs: number) {
      selectOnce(options, 'timeout');
      if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0) {
        throw new ZLinkConfigurationException(
          'Spot request timeout must be a positive safe integer.'
        );
      }
      options.timeoutMs = timeoutMs;
      return this;
    },
    submit<TReply>(replyTypeOrSignal?: Type<TReply> | AbortSignal, abortSignal?: AbortSignal) {
      const hasReplyType = isRequestReplyType(replyTypeOrSignal);
      const replyType = hasReplyType ? replyTypeOrSignal : undefined;
      const signal = hasReplyType ? abortSignal : replyTypeOrSignal;
      rejectSameSpotAsyncRequest(serial, spotId, 'async');
      return createZLinkRequest(
        (onAdmitted) => {
          markSubmitted(options, admission);
          return prepareZLinkRequestReply(
            begin(replyType, signal, onAdmitted),
            identityRequestReply
          );
        },
        (pending) => (serial.isCurrentTurn ? pending : deliverOnSerial(serial, pending))
      );
    },
    yield<TReply>(replyTypeOrSignal?: Type<TReply> | AbortSignal, abortSignal?: AbortSignal) {
      const hasReplyType = isRequestReplyType(replyTypeOrSignal);
      const replyType = hasReplyType ? replyTypeOrSignal : undefined;
      const signal = hasReplyType ? abortSignal : replyTypeOrSignal;
      const turn = requireZLinkYieldTurn();
      markSubmitted(options, admission);
      rejectSameSpotAsyncRequest(serial, spotId, 'yield');
      const pending = begin(replyType, signal);
      return turn.yieldFrameworkPromise(pending);
    }
  };
}

function newAddressCallOptions(): MutableAddressCallOptions {
  return {
    metadata: new Map(),
    metadataPresent: false,
    instanceSpot: false,
    submitted: false,
    selected: new Set()
  };
}

function selectOnce(options: MutableAddressCallOptions, name: string): void {
  if (options.submitted) {
    throwAlreadySubmitted('Spot call');
  }
  if (options.selected.has(name)) {
    throw new ZLinkConfigurationException(`Spot call option '${name}' was already selected.`);
  }
  options.selected.add(name);
}

function addMetadata(
  options: MutableAddressCallOptions,
  key: string | ZLinkMessageMetadata,
  value?: string
): void {
  if (options.submitted) {
    throwAlreadySubmitted('Spot call');
  }
  options.metadataPresent = true;
  if (typeof key === 'string') {
    options.metadata.set(key, value!);
    return;
  }
  for (const [metadataKey, metadataValue] of key.values) {
    options.metadata.set(metadataKey, metadataValue);
  }
}

/**
 * Same terminal order as the channel calls: a submitted call is refused first, then the host
 * lifecycle, then the call configuration. A refused call is not consumed.
 */
function markSubmitted(
  options: MutableAddressCallOptions,
  admission: ZLinkRuntimeAdmissionGate | undefined
): void {
  if (options.submitted) {
    throwAlreadySubmitted('Spot call');
  }
  admission?.requireCall();
  if (
    !options.instanceSpot &&
    (options.instanceSpotType !== undefined || options.initialMeshName !== undefined)
  ) {
    throw new ZLinkConfigurationException('Mesh selection requires an Instance Spot intent.');
  }
  options.submitted = true;
}

function freezeAddressCallOptions(
  options: MutableAddressCallOptions,
  sourceSpot: ZLinkBackendSpot | undefined
): ZLinkSpotAddressCallOptions {
  return {
    ...(options.metadataPresent ? { metadata: new Map(options.metadata) } : {}),
    instanceSpot: options.instanceSpot,
    instanceSpotType: options.instanceSpotType,
    initialMeshName: options.initialMeshName,
    sourceSpot
  };
}

function requireAddressValue(value: string, label: string, maxBytes: number): string {
  const byteLength = Buffer.byteLength(value, 'utf8');
  if (byteLength < 1 || byteLength > maxBytes || value.includes('\0')) {
    throw new ZLinkConfigurationException(
      `${label} must contain 1..${maxBytes} UTF-8 bytes and no NUL.`
    );
  }
  return value;
}

function wrapSendCall(serial: ZLinkSpotSerialTurnExecutor, inner: ZLinkSendCall): ZLinkSendCall {
  return {
    metadata(key: string | ZLinkMessageMetadata, value?: string) {
      if (typeof key === 'string') inner.metadata(key, value!);
      else inner.metadata(key);
      return this;
    },
    async submit() {
      const result = await runInternalTransportStart(serial, () => inner.submit());
      return result;
    }
  };
}

function wrapPublishCall(
  serial: ZLinkSpotSerialTurnExecutor,
  inner: ZLinkPublishCall
): ZLinkPublishCall {
  return {
    metadata(key: string | ZLinkMessageMetadata, value?: string) {
      if (typeof key === 'string') inner.metadata(key, value!);
      else inner.metadata(key);
      return this;
    },
    submit(signal?: AbortSignal) {
      return runInternalTransportStart(serial, () => inner.submit(signal));
    }
  };
}

function wrapRequestCall(
  serial: ZLinkSpotSerialTurnExecutor,
  inner: ZLinkChannelRequestCall
): ZLinkChannelRequestCall {
  const begin = <TReply>(
    replyType: Type<TReply> | undefined,
    signal?: AbortSignal,
    onAdmitted?: () => void
  ) =>
    startRequestOnSerial(serial, () => {
      const pending =
        replyType === undefined ? inner.submit<TReply>(signal) : inner.submit(replyType, signal);
      if (onAdmitted !== undefined) void pending.admitted.then(onAdmitted, () => undefined);
      return { pending };
    });
  return {
    metadata(key: string | ZLinkMessageMetadata, value?: string) {
      if (typeof key === 'string') inner.metadata(key, value!);
      else inner.metadata(key);
      return this;
    },
    timeout(timeoutMs: number) {
      inner.timeout(timeoutMs);
      return this;
    },
    submit<TReply>(replyTypeOrSignal?: Type<TReply> | AbortSignal, abortSignal?: AbortSignal) {
      const hasReplyType = isRequestReplyType(replyTypeOrSignal);
      const replyType = hasReplyType ? replyTypeOrSignal : undefined;
      const signal = hasReplyType ? abortSignal : replyTypeOrSignal;
      return createZLinkRequest(
        (onAdmitted) =>
          prepareZLinkRequestReply(begin(replyType, signal, onAdmitted), identityRequestReply),
        (pending) => (serial.isCurrentTurn ? pending : deliverOnSerial(serial, pending))
      );
    },
    yield<TReply>(replyTypeOrSignal?: Type<TReply> | AbortSignal, abortSignal?: AbortSignal) {
      const hasReplyType = isRequestReplyType(replyTypeOrSignal);
      const replyType = hasReplyType ? replyTypeOrSignal : undefined;
      const signal = hasReplyType ? abortSignal : replyTypeOrSignal;
      const turn = requireZLinkYieldTurn();
      const pending = begin(replyType, signal);
      return turn.yieldFrameworkPromise(pending);
    }
  };
}

/**
 * Starts an outbound request in Spot serial order without gating the serial
 * line on the request round trip. When already running inside the Spot line
 * (a handler turn), the request starts immediately as part of that turn;
 * otherwise the start is enqueued as its own serial turn.
 */
function startRequestOnSerial<TReply>(
  serial: ZLinkSpotSerialTurnExecutor,
  begin: () => Promise<{ pending: Promise<TReply> }> | { pending: Promise<TReply> }
): Promise<TReply> {
  return runInternalTransportStart(serial, begin).then((startedRequest) => startedRequest.pending);
}

/**
 * Synthesizes only the transport start in the current turn. This is not a
 * nested public operation: public same-owner waits are rejected or use Yield.
 */
function runInternalTransportStart<T>(
  serial: ZLinkSpotSerialTurnExecutor,
  begin: () => Promise<T> | T
): Promise<T> {
  return serial.isCurrentTurn ? Promise.resolve().then(begin) : serial.post(begin);
}

function wrapRoutedSpotSendCall(
  serial: ZLinkSpotSerialTurnExecutor,
  transport: ZLinkSpotRoutedTransport,
  spot: SpotHandle,
  message: unknown,
  spotRouterChannelIdForMesh: (meshName: string) => string,
  sourceSpotProvider?: () => ZLinkBackendSpot | undefined
): ZLinkSendCall {
  const metadata = new Map<string, string>();
  return {
    metadata(key: string | ZLinkMessageMetadata, value?: string) {
      if (typeof key === 'string') {
        metadata.set(key, value!);
      } else {
        for (const [selectedKey, selectedValue] of key.values) {
          metadata.set(selectedKey, selectedValue);
        }
      }
      return this;
    },
    async submit(): Promise<void> {
      const pending = startRequestOnSerial(serial, () => ({
        pending: sendToSpotHandle(transport, spot, message, {
          metadata,
          spotRouterChannelIdForMesh,
          sourceSpot: sourceSpotProvider?.()
        })
      }));
      const result = await (serial.isCurrentTurn ? pending : deliverOnSerial(serial, pending));
      requireOneWayCompletion(
        result,
        'Spot send',
        ZLinkFrameworkInternalErrorKind.SpotRouteNotFound
      );
    }
  };
}

function wrapRoutedSpotRequestCall(
  serial: ZLinkSpotSerialTurnExecutor,
  transport: ZLinkSpotRoutedTransport,
  spot: SpotHandle,
  request: unknown,
  spotRouterChannelIdForMesh: (meshName: string) => string,
  sourceSpotProvider?: () => ZLinkBackendSpot | undefined
): ZLinkRequestCall & Pick<ZLinkChannelRequestCall, 'yield'> {
  let selectedTimeoutMs: number | undefined;
  const metadata = new Map<string, string>();
  const begin = <TReply>(
    replyType: Type<TReply> | undefined,
    signal?: AbortSignal,
    onAdmitted?: () => void
  ) => {
    // A request to the current Spot would wait behind the handler that owns
    // the same Spot claim. Reject it before resolving a route or submitting
    // transport work; one-way self-send remains a valid FIFO admission.
    return startRequestOnSerial<TReply>(serial, () => ({
      pending: requestToSpotHandle(
        transport,
        spot,
        request,
        {
          replyType,
          timeoutMs: selectedTimeoutMs,
          signal,
          onAdmitted,
          metadata,
          spotRouterChannelIdForMesh,
          sourceSpot: sourceSpotProvider?.()
        }
      )
    }));
  };
  return {
    metadata(key: string | ZLinkMessageMetadata, value?: string) {
      if (typeof key === 'string') {
        metadata.set(key, value!);
      } else {
        for (const [metadataKey, metadataValue] of key.values) {
          metadata.set(metadataKey, metadataValue);
        }
      }
      return this;
    },
    timeout(timeoutMs: number) {
      selectedTimeoutMs = timeoutMs;
      return this;
    },
    submit<TReply>(replyTypeOrSignal?: Type<TReply> | AbortSignal, abortSignal?: AbortSignal) {
      const hasReplyType = isRequestReplyType(replyTypeOrSignal);
      const replyType = hasReplyType ? replyTypeOrSignal : undefined;
      const signal = hasReplyType ? abortSignal : replyTypeOrSignal;
      rejectSameSpotAsyncRequest(serial, spot.spotId, 'async');
      return createZLinkRequest(
        (onAdmitted) =>
          prepareZLinkRequestReply(begin(replyType, signal, onAdmitted), identityRequestReply),
        (pending) => (serial.isCurrentTurn ? pending : deliverOnSerial(serial, pending))
      );
    },
    yield<TReply>(replyTypeOrSignal?: Type<TReply> | AbortSignal, abortSignal?: AbortSignal) {
      const hasReplyType = isRequestReplyType(replyTypeOrSignal);
      const replyType = hasReplyType ? replyTypeOrSignal : undefined;
      const signal = hasReplyType ? abortSignal : replyTypeOrSignal;
      const turn = requireZLinkYieldTurn();
      rejectSameSpotAsyncRequest(serial, spot.spotId, 'yield');
      const pending = begin(replyType, signal);
      return turn.yieldFrameworkPromise(pending);
    }
  };
}

function rejectSameSpotAsyncRequest(
  serial: ZLinkSpotSerialTurnExecutor,
  targetSpotId: RoutingId,
  waitPolicy: 'async' | 'yield'
): void {
  if (waitPolicy === 'yield' || !serial.isCurrentTurn) return;
  const sourceSpotId = serial.sourceSpotId;
  if (sourceSpotId === undefined || String(sourceSpotId) !== String(targetSpotId)) return;
  throw createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.InvalidOperation,
    `A Spot request cannot await the current Spot '${String(sourceSpotId)}' while holding its execution claim.`
  );
}

export interface ZLinkSpotHandleCallOptions<TReply = unknown> extends ZLinkReplyDecodeContext<TReply> {
  readonly onAdmitted?: () => void;
  readonly metadata?: ReadonlyMap<string, string>;
  readonly timeoutMs?: number;
  readonly requestOperation?: PendingOperation<unknown>;
  readonly signal?: AbortSignal;
  readonly spotRouterChannelIdForMesh?: (meshName: string) => string;
  readonly sourceSpot?: ZLinkBackendSpot;
}

export async function sendToSpotHandle(
  transport: ZLinkSpotRoutedTransport,
  spot: SpotHandle,
  message: unknown,
  options: Omit<ZLinkSpotHandleCallOptions, 'timeoutMs' | 'signal'> = {}
): Promise<ZLinkSubmitResult> {
  const packetName = resolveFrameworkPacketName(message, undefined, 'SPOT');
  const sendResolved = async (resolved: ResolvedSpotHandle): Promise<ZLinkSubmitResult> => {
    const target = spotRefToSpotRouteTarget(resolved, options.spotRouterChannelIdForMesh);
    if (options.sourceSpot !== undefined && transport.sendFromSpotToSpot !== undefined) {
      return transport.sendFromSpotToSpot(options.sourceSpot, target, message, {
        packetName,
        metadata: options.metadata
      });
    }
    return transport.sendToSpot(target, message, {
      packetName,
      metadata: options.metadata
    });
  };

  return sendResolved(await requireSpotRef(spot));
}

export async function requestToSpotHandle<TReply = unknown>(
  transport: ZLinkSpotRoutedTransport,
  spot: SpotHandle,
  request: unknown,
  options: ZLinkSpotHandleCallOptions<TReply> = {}
): Promise<TReply> {
  const packetName = resolveFrameworkPacketName(request, undefined, 'SPOT');
  const requestResolved = (resolved: ResolvedSpotHandle): ZLinkRequestResult<TReply> => {
    const target = spotRefToSpotRouteTarget(resolved, options.spotRouterChannelIdForMesh);
    const transportOptions = {
      packetName,
      replyType: options.replyType,
      timeoutMs: options.timeoutMs,
      signal: options.signal,
      onAdmitted: options.onAdmitted,
      metadata: options.metadata
    };
    if (options.sourceSpot !== undefined && transport.requestFromSpotToSpot !== undefined) {
      return transport.requestFromSpotToSpot<TReply>(
        options.sourceSpot,
        target,
        request,
        transportOptions
      );
    }
    return transport.requestToSpot<TReply>(target, request, transportOptions);
  };

  return mapZLinkRequestReply(requestResolved(await requireSpotRef(spot, options.signal)));
}

async function requireSpotRef(
  handle: SpotHandle,
  signal?: AbortSignal
): Promise<ResolvedSpotHandle> {
  const resolved = await resolveSpotHandle(handle, signal);
  if (resolved === undefined) {
    throw new ZLinkConfigurationException(`Spot '${handle.spotId}' has no live location.`);
  }
  return resolved;
}

function spotRefToSpotRouteTarget(
  spot: ResolvedSpotHandle,
  spotRouterChannelIdForMesh: (meshName: string) => string = (meshName) => meshName
): ZLinkSpotRouteTarget {
  return {
    routerChannelId: spotRouterChannelIdForMesh(spot.meshName),
    targetNodeRid: normalizeSpotRefRoutingId(spot.nodeRid),
    spotId: normalizeSpotRefRoutingId(spot.spotId),
    spotKind: spot.spotKind ?? ZLinkSpotKind.User,
    targetSpotGeneration: spot.spotGeneration,
    targetNodeState: spot.targetNodeState
  };
}

function normalizeSpotRefRoutingId(routingId: RoutingId): RoutingId {
  return normalizeOpaqueRoutingId(routingId);
}
