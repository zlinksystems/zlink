import { routingIdsEqual } from '../routing-id';
import type { ZLinkTelemetryLease } from '../diagnostics/message-flow-delivery';
import { isRelocationDebugEnabled, relocationDebug, relocationDebugTerminal } from '../diagnostics';
import type {
  ActorRef,
  RoutingId,
  Type,
  ZLinkActor,
  ZLinkBoundSession,
  ZLinkConnectTokens,
  ZLinkMessage,
  ZLinkSessionActor,
  ZLinkSessionActors,
  ZLinkSessionClient,
  ZLinkSessionContext,
  ZLinkSessionDispatchContext,
  ZLinkSessionHandlerRegistry,
  ZLinkSessionPacketHandler,
  ZLinkSessionReplyCall,
  ZLinkSessionSendCall,
  ZLinkStream
} from '../../contracts';
import type { Message } from '../../contracts/Common/Message';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import { readZLinkDecoratorMetadata } from '../../contracts/Handlers/Attributes';
import { throwIfAborted } from '../abort';
import { releaseApplicationJobPermitBeforeHandler } from '../application-jobs/application-job-queue-scope';
import { ZLinkConfigurationException } from '../configuration';
import {
  guardStateLaneCompletion,
  isStructuralGuardEnabled,
  trackDiagnosticCompletion
} from '../execution/state-lane';
import type { ServiceActorRef } from '../foundation/service-stateful-registry';
import type { ServiceRetiredBoundSessionRouteFence } from '../foundation/service-stateful-wire-codec';
import { ZLinkFrameworkInternalErrorKind } from '../framework-errors-internal';
import {
  ZLinkSubmitStatus,
  type ZLinkSubmitResult,
  requireOneWayCompletion
} from '../messaging/submission-result';

import {
  ZLinkStreamHeaderFlags,
  ZLinkStreamMessageKind,
  type ZLinkStreamFrameHeader,
  type ZLinkStreamReplyMessageKind
} from './protocol';
import {
  DefaultZLinkBoundSessionSendCall,
  DefaultZLinkSessionReplyCall,
  DefaultZLinkSessionSendCall
} from './session-calls';
import { ZLinkSessionLocalActorBindings } from './session-local-actors';
import { SessionConnectTokens, type ConnectTokenVerification } from './connect-token-verification';
import type { ZLinkManagedStream } from './managed-stream';
import type { ZLinkStreamFrameMessageFactory } from './stream-frame-factory';

export interface ZLinkSessionContextStream extends ZLinkStream {
  readonly shutdownTransportClosed?: boolean;
  isShutdownForced?(): boolean;
  captureBoundSessionSubmission?: ZLinkManagedStream['captureBoundSessionSubmission'];
  captureBoundActorSubmission?: ZLinkManagedStream['captureBoundActorSubmission'];
  writeRaw(payload: Message, flags?: number): boolean;
  submitRaw(payload: Message): Promise<ZLinkSubmitResult>;
  submitUnreliableFrame: ZLinkManagedStream['submitUnreliableFrame'];
  enqueueActorBound?(actorSlot: number, actorId: string, generation: number): Promise<void>;
  enqueueActorUnbound?(actorSlot: number): Promise<void>;
}

interface ZLinkSessionContextRuntime {
  cleanup(context: DefaultZLinkSessionContext): Promise<void>;
  createTextMessage(payload: string): Message;
  createBinaryMessage(payload: Uint8Array): Message;
  createJsonSendFrame: ZLinkStreamFrameMessageFactory['createJsonSendFrame'];
  createJsonFrameMessage: ZLinkStreamFrameMessageFactory['createJsonFrameMessage'];
  submitReply(
    context: DefaultZLinkSessionContext,
    requestHeader: ZLinkStreamFrameHeader,
    kind: ZLinkStreamReplyMessageKind,
    metadata: ReadonlyMap<string, string>,
    compressed: boolean,
    payload: unknown,
    onEncoded?: () => void
  ): Promise<ZLinkSubmitResult>;
  decompressPayload(payload: Message, maxMessageSize: number): Message;
  bind(
    context: DefaultZLinkSessionContext,
    actor: ZLinkActor | ActorRef,
    signal?: AbortSignal
  ): Promise<DefaultZLinkSessionActor>;
  bindOrGet(
    context: DefaultZLinkSessionContext,
    actorRef: ActorRef,
    signal?: AbortSignal
  ): Promise<DefaultZLinkSessionActor>;
  relay(
    actor: DefaultZLinkSessionActor,
    payload: ZLinkMessage,
    dispatchHeader?: ZLinkStreamFrameHeader
  ): Promise<ZLinkSubmitResult>;
  notifyDisconnected(actor: DefaultZLinkSessionActor, signal?: AbortSignal): Promise<void>;
}

export type ZLinkActorBindingReplacementHandler = (
  actor: ServiceActorRef,
  retiredSession: ServiceRetiredBoundSessionRouteFence
) => void;

interface ZLinkBoundSessionRuntime {
  sendBoundSession(
    actorId: string,
    message: unknown,
    packetName: string | undefined,
    metadata: ReadonlyMap<string, string>,
    signal?: AbortSignal,
    unreliableChannel?: number
  ): Promise<ZLinkSubmitResult>;
  disconnectBoundSession(actorId: string, signal?: AbortSignal): Promise<void>;
}

export interface ZLinkBoundSessionFactory {
  create(actorId: string): ZLinkBoundSession;
}

export class DefaultZLinkSessionContext implements ZLinkSessionContext {
  readonly client: ZLinkSessionClient;
  readonly actors: ZLinkSessionActors;
  readonly connectTokens: ZLinkConnectTokens;
  readonly tokenLifecycle: SessionConnectTokens;
  private readonly handlerRegistry: DefaultZLinkSessionHandlerRegistry;
  readonly handlers: ZLinkSessionHandlerRegistry;
  private readonly localActors = new ZLinkSessionLocalActorBindings<DefaultZLinkSessionActor>();
  private currentDispatchHeader: ZLinkStreamFrameHeader | undefined;
  private completeDispatchAdmission: (() => void) | undefined;
  private currentReplyClaimed = false;
  private actorBindingReplacementHandler?: ZLinkActorBindingReplacementHandler;
  private frameWrittenObserver?: (
    kind: ZLinkStreamMessageKind,
    packetName: string,
    correlationId: string | undefined
  ) => void;
  private closingForActorReplacement = false;
  private readonly retiredActorBindings = new Map<
    string,
    {
      readonly actorGeneration: bigint;
      readonly retiredSession: ServiceRetiredBoundSessionRouteFence;
    }
  >();

  constructor(
    private readonly runtime: ZLinkSessionContextRuntime,
    readonly stream: ZLinkSessionContextStream,
    private readonly closeSession: ((signal?: AbortSignal) => Promise<void>) | undefined,
    providerResolver?: ZLinkProviderResolver,
    private readonly diagnosticLease?: ZLinkTelemetryLease,
    connectTokenVerification?: ConnectTokenVerification
  ) {
    this.tokenLifecycle = new SessionConnectTokens(
      connectTokenVerification,
      () => stream.shutdownTransportClosed === true || stream.isShutdownForced?.() === true
    );
    this.connectTokens = {
      tryVerify: (token, clientId) => this.tokenLifecycle.tryVerify(token, clientId)
    };
    this.client = new DefaultZLinkSessionClient(this);
    this.actors = new DefaultZLinkSessionActors(this, runtime);
    this.handlerRegistry = new DefaultZLinkSessionHandlerRegistry(this, providerResolver);
    this.handlers = this.handlerRegistry;
  }

  get sessionId(): string {
    return this.stream.sessionId;
  }

  get routingId(): RoutingId | undefined {
    return this.stream.routingId;
  }

  get transportClosed(): boolean {
    return this.stream.shutdownTransportClosed === true;
  }

  get localAddr(): string | undefined {
    return this.stream.localAddr;
  }

  get remoteAddr(): string | undefined {
    return this.stream.remoteAddr;
  }

  // A handler can close its own transport. The final turn owns physical cleanup
  // in that case, so the handler can return without waiting for itself.
  acceptedPackets?: Promise<boolean>;

  async close(signal?: AbortSignal): Promise<void> {
    if (this.closeSession !== undefined) return this.closeSession(signal);
    try {
      await this.stream.close(signal);
    } finally {
      await this.runtime.cleanup(this);
    }
  }

  async cleanupBindings(): Promise<void> {
    relocationDebug(
      'cleanupBindings.enter',
      { sessionId: this.stream.sessionId },
      this.diagnosticLease
    );
    let failure: { error: unknown } | undefined;
    try {
      await this.runtime.cleanup(this);
    } catch (error) {
      failure = { error };
      throw error;
    } finally {
      if (isRelocationDebugEnabled())
        relocationDebugTerminal(
          'cleanupBindings.exit',
          { sessionId: this.stream.sessionId },
          failure,
          this.diagnosticLease
        );
    }
  }

  setActorBindingReplacementHandler(handler: ZLinkActorBindingReplacementHandler): void {
    this.actorBindingReplacementHandler = handler;
  }

  /** Wired by the owning session runtime; see ZLinkSessionCallContext.traceFrameWritten. */
  setFrameWrittenObserver(
    observer: (
      kind: ZLinkStreamMessageKind,
      packetName: string,
      correlationId: string | undefined
    ) => void
  ): void {
    this.frameWrittenObserver = observer;
  }

  traceFrameWritten(
    kind: ZLinkStreamMessageKind,
    packetName: string,
    correlationId: string | undefined
  ): void {
    this.frameWrittenObserver?.(kind, packetName, correlationId);
  }

  get actorBindingReplacedHandler(): ZLinkActorBindingReplacementHandler | undefined {
    return this.actorBindingReplacementHandler;
  }

  beginActorBindingReplacement(
    actor: ServiceActorRef,
    retiredSession: ServiceRetiredBoundSessionRouteFence
  ): boolean {
    const previous = this.retiredActorBindings.get(actor.actorId);
    if (
      previous !== undefined &&
      previous.actorGeneration === actor.generation &&
      sameRetiredSession(previous.retiredSession, retiredSession)
    ) {
      return false;
    }
    this.closingForActorReplacement = true;
    this.retiredActorBindings.set(actor.actorId, {
      actorGeneration: actor.generation,
      retiredSession
    });
    return true;
  }

  isExactRetiredActorBinding(
    actor: ServiceActorRef,
    retiredSession: ServiceRetiredBoundSessionRouteFence
  ): boolean {
    const expected = this.retiredActorBindings.get(actor.actorId);
    if (
      expected === undefined ||
      expected.actorGeneration !== actor.generation ||
      !sameRetiredSession(expected.retiredSession, retiredSession)
    ) {
      return false;
    }
    const current = this.findBoundActor(actor.actorId);
    if (current === undefined) return true;
    const currentRef = current.ref as ActorRef & { readonly bindingGeneration?: bigint };
    return (
      BigInt(currentRef.objectGeneration) === actor.generation &&
      currentRef.bindingGeneration === retiredSession.retiredBindingGeneration
    );
  }

  createTextMessage(payload: string): Message {
    return this.runtime.createTextMessage(payload);
  }

  createBinaryMessage(payload: Uint8Array): Message {
    return this.runtime.createBinaryMessage(payload);
  }

  createJsonSendFrame(packetName: string, metadata: ReadonlyMap<string, string>, payload: unknown) {
    return this.runtime.createJsonSendFrame(packetName, metadata, payload, this.sessionId);
  }

  createJsonFrameMessage(
    kind: ZLinkStreamMessageKind,
    packetName: string,
    metadata: ReadonlyMap<string, string>,
    compressed: boolean,
    requestSeq: bigint | undefined,
    payload: unknown,
    correlationId?: string
  ): Message {
    return this.runtime.createJsonFrameMessage(
      kind,
      packetName,
      metadata,
      compressed,
      requestSeq,
      payload,
      correlationId,
      undefined,
      this.sessionId
    );
  }

  submitReply(
    requestHeader: ZLinkStreamFrameHeader,
    kind: ZLinkStreamReplyMessageKind,
    metadata: ReadonlyMap<string, string>,
    compressed: boolean,
    payload: unknown,
    onEncoded?: () => void
  ): Promise<ZLinkSubmitResult> {
    const reply = this.runtime.submitReply(
      this,
      requestHeader,
      kind,
      metadata,
      compressed,
      payload,
      onEncoded
    );
    const complete =
      this.currentDispatchHeader === requestHeader ? this.completeDispatchAdmission : undefined;
    if (complete === undefined) return reply;
    return reply.then((result) => {
      if (result.status === ZLinkSubmitStatus.Submitted) complete();
      return result;
    });
  }

  enterDispatch(header: ZLinkStreamFrameHeader, completeAdmission?: () => void): void {
    if (this.closingForActorReplacement) {
      throw new Error('Session is closing after its Actor binding was replaced.');
    }
    this.currentDispatchHeader = header;
    this.completeDispatchAdmission = completeAdmission;
    this.currentReplyClaimed = false;
  }

  exitDispatch(): void {
    this.currentDispatchHeader = undefined;
    this.completeDispatchAdmission = undefined;
    this.currentReplyClaimed = false;
  }

  get dispatchHeader(): ZLinkStreamFrameHeader | undefined {
    return this.currentDispatchHeader;
  }

  /** True while the current request dispatch has already submitted its reply. */
  get replyClaimed(): boolean {
    return this.currentReplyClaimed;
  }

  claimReply(requestHeader: ZLinkStreamFrameHeader): void {
    if (this.currentDispatchHeader !== requestHeader || requestHeader.requestSeq === undefined) {
      throw new Error('Reply is only available while handling its request packet.');
    }
    if (this.currentReplyClaimed) {
      throw new Error('The current stream request already has a reply submission.');
    }
    this.currentReplyClaimed = true;
  }

  /**
   * `maxMessageSize` is the STREAM node's MaxMessageSize (0 or below: unlimited). It is the only
   * bound on a decompressed payload.
   */
  payloadForHeader(header: ZLinkStreamFrameHeader, payload: Message, maxMessageSize = 0): Message {
    if ((header.flags & ZLinkStreamHeaderFlags.PayloadCompressed) === 0) {
      return payload;
    }
    return this.runtime.decompressPayload(payload, maxMessageSize);
  }

  get boundActors(): readonly DefaultZLinkSessionActor[] {
    return this.localActors.snapshot();
  }

  findBoundActor(actorId: string): DefaultZLinkSessionActor | undefined {
    return this.localActors.find(actorId);
  }

  actorForSlot(actorSlot: number | undefined): DefaultZLinkSessionActor | undefined {
    if (actorSlot === undefined) return undefined;
    return this.localActors.findBySlot(actorSlot);
  }

  get actorSlotControls():
    | {
        enqueueBound(actorSlot: number, actorId: string, generation: number): Promise<void>;
        enqueueUnbound(actorSlot: number): Promise<void>;
      }
    | undefined {
    if (
      this.stream.enqueueActorBound === undefined ||
      this.stream.enqueueActorUnbound === undefined
    ) {
      return undefined;
    }
    return {
      enqueueBound: (actorSlot, actorId, generation) =>
        this.stream.enqueueActorBound!(actorSlot, actorId, generation),
      enqueueUnbound: (actorSlot) => this.stream.enqueueActorUnbound!(actorSlot)
    };
  }

  udpBindingGenerationForSlot(actorSlot: number | undefined): number | undefined {
    return actorSlot === undefined ? 0 : this.localActors.udpBindingGenerationForSlot(actorSlot);
  }

  bindLocal(
    actor: DefaultZLinkSessionActor,
    token: string,
    actorSlot?: number,
    generation?: number
  ): void {
    this.localActors.bind(actor, token, actorSlot, generation);
  }

  unbindLocal(actorId: string, token: string): void {
    this.localActors.unbind(actorId, token);
  }

  completeConfiguration(): void {
    this.handlerRegistry.closeRegistration();
  }
}

class DefaultZLinkSessionHandlerRegistry implements ZLinkSessionHandlerRegistry {
  private readonly handlersByPacket = new Map<string, SessionHandlerRegistration>();
  private registrationOpen = true;

  constructor(
    private readonly context: ZLinkSessionContext,
    private readonly providerResolver?: ZLinkProviderResolver
  ) {}

  addHandler<THandler>(handlerType: new (...args: never[]) => THandler): this {
    if (!this.registrationOpen) {
      throw new ZLinkConfigurationException('Session handler registration is closed.');
    }
    const packetName = sessionHandlerPacketName(handlerType);
    if (this.handlersByPacket.has(packetName)) {
      throw new ZLinkConfigurationException(
        `Session packet '${packetName}' is already registered.`
      );
    }
    if (
      typeof (handlerType as { prototype?: { handle?: unknown } }).prototype?.handle !== 'function'
    ) {
      throw new TypeError(`Session handler '${handlerType.name}' must implement handle(...).`);
    }
    this.handlersByPacket.set(packetName, {
      handlerType: handlerType as Type<ZLinkSessionPacketHandler<ZLinkSessionContext>>
    });
    return this;
  }

  closeRegistration(): void {
    this.registrationOpen = false;
  }

  async tryHandle(
    dispatch: import('../../contracts').ZLinkSessionDispatchContext,
    payload: ZLinkMessage
  ): Promise<boolean> {
    const registration = this.handlersByPacket.get(dispatch.packetName);
    if (registration === undefined) {
      return false;
    }
    const handler = await this.resolveHandler(registration);
    releaseApplicationJobPermitBeforeHandler();
    await handler.handle(this.context, dispatch, payload);
    return true;
  }

  private async resolveHandler(
    registration: SessionHandlerRegistration
  ): Promise<ZLinkSessionPacketHandler<ZLinkSessionContext>> {
    registration.instance ??= this.createHandler(registration.handlerType);
    return await registration.instance;
  }

  private async createHandler(
    handlerType: Type<ZLinkSessionPacketHandler<ZLinkSessionContext>>
  ): Promise<ZLinkSessionPacketHandler<ZLinkSessionContext>> {
    return (
      this.providerResolver?.get?.(handlerType) ??
      (await this.providerResolver?.create?.(handlerType)) ??
      new handlerType()
    );
  }
}

interface SessionHandlerRegistration {
  readonly handlerType: Type<ZLinkSessionPacketHandler<ZLinkSessionContext>>;
  instance?: Promise<ZLinkSessionPacketHandler<ZLinkSessionContext>>;
}

function sessionHandlerPacketName(handlerType: new (...args: never[]) => unknown): string {
  const declared = readZLinkDecoratorMetadata(handlerType)
    .find((metadata) => metadata.kind === 'packet')
    ?.packetName?.trim();
  if (declared === undefined || declared.length === 0) {
    throw new ZLinkConfigurationException(
      `Session handler '${handlerType.name}' must declare a packet name with @ZLinkPacket(...).`
    );
  }
  return declared;
}

class DefaultZLinkSessionClient implements ZLinkSessionClient {
  constructor(private readonly context: DefaultZLinkSessionContext) {}

  send(message: unknown): ZLinkSessionSendCall {
    return new DefaultZLinkSessionSendCall(this.context, message);
  }

  reply(message: unknown): ZLinkSessionReplyCall {
    return new DefaultZLinkSessionReplyCall(this.context, message);
  }
}

class DefaultZLinkSessionActors implements ZLinkSessionActors {
  constructor(
    private readonly context: DefaultZLinkSessionContext,
    private readonly runtime: ZLinkSessionContextRuntime
  ) {}

  get bound(): readonly ZLinkSessionActor[] {
    return this.context.boundActors;
  }

  async bind(actor: ZLinkActor | ActorRef, signal?: AbortSignal): Promise<ZLinkSessionActor> {
    return await this.context.tokenLifecycle.bind(() => {
      throwIfAborted(signal);
      return this.runtime.bind(this.context, actor, signal);
    }, signal);
  }

  async bindOrGet(actor: ActorRef, signal?: AbortSignal): Promise<ZLinkSessionActor> {
    return await this.context.tokenLifecycle.bind(() => {
      throwIfAborted(signal);
      return this.runtime.bindOrGet(this.context, actor, signal);
    }, signal);
  }

  find(actorId: string): ZLinkSessionActor | undefined {
    return this.context.findBoundActor(actorId);
  }
}

export class DefaultZLinkSessionActor implements ZLinkSessionActor {
  readonly actorId: string;
  private currentRef: ActorRef;

  constructor(
    private readonly runtime: ZLinkSessionContextRuntime,
    ref: ActorRef,
    readonly bindingToken: string
  ) {
    this.actorId = ref.actorId;
    this.currentRef = ref;
  }

  get ref(): ActorRef {
    return this.currentRef;
  }

  updateRef(ref: ActorRef): void {
    if (ref.actorId !== this.actorId) {
      throw new Error(`Cannot change session actor id from '${this.actorId}' to '${ref.actorId}'.`);
    }
    if (BigInt(ref.objectGeneration) !== BigInt(this.currentRef.objectGeneration)) {
      throw new Error(
        `Cannot change session actor '${this.actorId}' object generation ` +
          `from ${String(this.currentRef.objectGeneration)} ` +
          `to ${String(ref.objectGeneration)}.`
      );
    }
    this.currentRef = ref;
  }

  async relay(payload: ZLinkMessage): Promise<void>;
  async relay(dispatch: ZLinkSessionDispatchContext, payload: ZLinkMessage): Promise<void>;
  async relay(
    dispatchOrPayload: ZLinkSessionDispatchContext | ZLinkMessage,
    selectedPayload?: ZLinkMessage
  ): Promise<void> {
    const dispatch = isSessionDispatchContext(dispatchOrPayload) ? dispatchOrPayload : undefined;
    let payload: ZLinkMessage;
    let header: ZLinkStreamFrameHeader | undefined;
    if (dispatch === undefined) {
      payload = dispatchOrPayload as ZLinkMessage;
    } else {
      payload = selectedPayload as ZLinkMessage;
      header = sessionDispatchHeader(dispatch);
    }
    const result = await this.runtime.relay(this, payload, header);
    requireOneWayCompletion(
      result,
      'Session Actor relay',
      ZLinkFrameworkInternalErrorKind.ActorSessionNotBound
    );
  }

  notifyDisconnected(signal?: AbortSignal): Promise<void> {
    return this.runtime.notifyDisconnected(this, signal);
  }
}

const SESSION_DISPATCH_HEADERS = new WeakMap<ZLinkSessionDispatchContext, ZLinkStreamFrameHeader>();

export function createSessionDispatchContext(
  header: ZLinkStreamFrameHeader,
  actor?: DefaultZLinkSessionActor
): ZLinkSessionDispatchContext {
  const dispatch: ZLinkSessionDispatchContext = {
    packetName: header.name,
    metadata: header.metadata,
    canReply: header.requestSeq !== undefined,
    ...(actor === undefined ? {} : { actor })
  };
  SESSION_DISPATCH_HEADERS.set(dispatch, header);
  return dispatch;
}

function isSessionDispatchContext(value: unknown): value is ZLinkSessionDispatchContext {
  return (
    value !== null &&
    typeof value === 'object' &&
    typeof (value as ZLinkSessionDispatchContext).packetName === 'string' &&
    'canReply' in value
  );
}

function sessionDispatchHeader(dispatch: ZLinkSessionDispatchContext): ZLinkStreamFrameHeader {
  const header = SESSION_DISPATCH_HEADERS.get(dispatch);
  if (header === undefined) {
    throw new Error(
      'Session actor relay dispatch must be the context supplied to the active session handler.'
    );
  }
  return header;
}

export class DefaultZLinkBoundSession implements ZLinkBoundSession {
  constructor(
    private readonly runtime: ZLinkBoundSessionRuntime,
    private readonly actorId: string
  ) {}

  send(message: unknown): DefaultZLinkBoundSessionSendCall {
    return new DefaultZLinkBoundSessionSendCall(this.runtime, this.actorId, message);
  }

  disconnect(signal?: AbortSignal): Promise<void> {
    return this.runtime.disconnectBoundSession(this.actorId, signal);
  }
}

export class DefaultZLinkBoundSessionFactory implements ZLinkBoundSessionFactory {
  constructor(private readonly runtime: ZLinkBoundSessionRuntime) {}

  create(actorId: string): DefaultZLinkBoundSession {
    return new DefaultZLinkBoundSession(this.runtime, actorId);
  }
}

function sameRetiredSession(
  left: ServiceRetiredBoundSessionRouteFence,
  right: ServiceRetiredBoundSessionRouteFence
): boolean {
  return (
    routingIdsEqual(left.sessionOwnerNodeRid, right.sessionOwnerNodeRid) &&
    left.sessionOwnerNodeGeneration === right.sessionOwnerNodeGeneration &&
    left.sessionOwnerId === right.sessionOwnerId &&
    left.sessionOwnerLeaseGeneration === right.sessionOwnerLeaseGeneration &&
    routingIdsEqual(left.sessionRid, right.sessionRid) &&
    left.retiredBindingGeneration === right.retiredBindingGeneration
  );
}

if (isStructuralGuardEnabled()) {
  const controlsGetter = Object.getOwnPropertyDescriptor(
    DefaultZLinkSessionContext.prototype,
    'actorSlotControls'
  )?.get;
  if (controlsGetter !== undefined) {
    Object.defineProperty(DefaultZLinkSessionContext.prototype, 'actorSlotControls', {
      configurable: true,
      get(this: DefaultZLinkSessionContext) {
        const controls = controlsGetter.call(this) as
          | {
              enqueueBound(actorSlot: number, actorId: string, generation: number): Promise<void>;
              enqueueUnbound(actorSlot: number): Promise<void>;
            }
          | undefined;
        if (controls === undefined) return undefined;
        return {
          enqueueBound: (actorSlot: number, actorId: string, generation: number) =>
            guardStateLaneCompletion(
              trackDiagnosticCompletion(
                controls.enqueueBound(actorSlot, actorId, generation),
                `binding transport bound ${actorId}`
              ),
              'binding transport completion'
            ),
          enqueueUnbound: (actorSlot: number) =>
            guardStateLaneCompletion(
              trackDiagnosticCompletion(
                controls.enqueueUnbound(actorSlot),
                `binding transport unbound ${actorSlot}`
              ),
              'binding transport completion'
            )
        };
      }
    });
  }
}
