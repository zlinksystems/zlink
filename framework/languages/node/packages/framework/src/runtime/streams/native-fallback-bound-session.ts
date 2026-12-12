import { requireUnreliableChannel } from './session-calls';
import { DEFAULT_REQUEST_TIMEOUT_MS } from '../../contracts/Configuration/Registration';
import {
  createInternalFrameworkException,
  noUnreliableBoundSessionRoute,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import type { ActorRef, ZLinkBoundSession, ZLinkBoundSessionSendCall } from '../../contracts';
import {
  requireOneWayCompletion,
  throwAlreadySubmitted,
  ZLinkSubmitStatus,
  type ZLinkSubmitResult
} from '../messaging/submission-result';
import type { ZLinkRemoteBoundSessionTarget } from '../actors';
import type { ZLinkNativeFallbackBoundSessionPort } from './stream-binding-runtime-ports';
import type { ZLinkBackendActorSessionNode } from '../backend';
import { resolveFrameworkPacketName } from '../messaging/packet-name';
import { routingIdsEqual } from '../routing-id';
import { runWithOutboundFlow } from '../diagnostics/flow-context';

export interface ZLinkNativeFallbackBoundSessionOptions {
  readonly runtime: ZLinkNativeFallbackBoundSessionPort;
  readonly targetProvider: () => {
    readonly actorRef: ActorRef | undefined;
    readonly remoteTarget: ZLinkRemoteBoundSessionTarget | undefined;
  };
  readonly nativeActorNodeProvider: () => ZLinkBackendActorSessionNode | undefined;
  readonly localActorProvider?: () => boolean;
  readonly requestTimeoutMs?: number;
  readonly actorId: string;
  readonly onSend?: (actorId: string, packetName: string) => void;
  readonly reportError: (error: unknown) => void;
  readonly flowCreationEnabled?: () => boolean;
}

export class ZLinkNativeFallbackBoundSession implements ZLinkBoundSession {
  constructor(private readonly options: ZLinkNativeFallbackBoundSessionOptions) {}

  send(message: unknown): ZLinkBoundSessionSendCall {
    return new ZLinkNativeFallbackBoundSessionSendCall(this.options, message);
  }

  async disconnect(signal?: AbortSignal): Promise<void> {
    const { actorRef } = this.options.targetProvider();
    const node = this.options.nativeActorNodeProvider();
    if (
      actorRef !== undefined &&
      node !== undefined &&
      currentBindingGeneration(actorRef) !== undefined
    ) {
      await this.options.runtime.disconnectNativeBoundSession(
        node,
        actorRef,
        this.options.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS,
        signal
      );
      return;
    }
    await this.options.runtime.disconnectBoundSession(this.options.actorId, signal);
  }
}

class ZLinkNativeFallbackBoundSessionSendCall implements ZLinkBoundSessionSendCall {
  private selectedPacketName: string | undefined;
  private unreliableChannel?: number;
  private readonly selectedMetadata = new Map<string, string>();
  private executed = false;

  constructor(
    private readonly options: ZLinkNativeFallbackBoundSessionOptions,
    private readonly message: unknown
  ) {}

  metadata(key: string, value: string): this {
    this.selectedMetadata.set(key, value);
    return this;
  }

  unreliable(channel: number): this {
    this.unreliableChannel = requireUnreliableChannel(channel);
    return this;
  }

  packetName(packetName: string): this {
    this.selectedPacketName = packetName;
    return this;
  }

  async submit(): Promise<void> {
    if (this.executed) {
      throwAlreadySubmitted('Bound session send call');
    }
    const packetName = resolveFrameworkPacketName(
      this.message,
      this.selectedPacketName,
      'Bound session'
    );
    this.executed = true;
    const result = await this.execute(packetName);
    requireOneWayCompletion(
      result,
      'Bound session send',
      ZLinkFrameworkInternalErrorKind.ActorSessionNotBound
    );
  }

  private execute(packetName: string): Promise<ZLinkSubmitResult> {
    return runWithOutboundFlow(this.options.flowCreationEnabled?.() ?? true, () =>
      this.executeScoped(packetName).then((result) => {
        this.traceSubmitted(result, packetName);
        return result;
      })
    );
  }

  private executeScoped(packetName: string): Promise<ZLinkSubmitResult> {
    const localActor = this.options.localActorProvider?.() === true;
    const { actorRef, remoteTarget } = this.options.targetProvider();
    const ownerNodeRid = remoteTarget?.sessionNodeRid;
    const bindingGeneration = currentBindingGeneration(actorRef);
    const sameNodeBinding =
      localActor &&
      bindingGeneration !== undefined &&
      (ownerNodeRid === undefined
        ? remoteTarget === undefined
        : actorRef?.nodeRid !== undefined && routingIdsEqual(ownerNodeRid, actorRef.nodeRid));
    const remoteSession = ownerNodeRid !== undefined && !sameNodeBinding;
    const channel = this.unreliableChannel;
    const shouldSubmitLocally = sameNodeBinding
      ? channel !== undefined
      : ownerNodeRid === undefined && (localActor || remoteTarget === undefined);
    if (
      !shouldSubmitLocally &&
      channel !== undefined &&
      bindingGeneration !== undefined &&
      ownerNodeRid === undefined
    ) {
      return Promise.resolve({ status: ZLinkSubmitStatus.RouteNotConnected });
    }
    const fallback = () => {
      const node =
        channel === undefined || remoteSession ? this.options.nativeActorNodeProvider() : undefined;
      if (actorRef !== undefined && node !== undefined && bindingGeneration !== undefined) {
        return this.options.runtime.sendNativeBoundSession(
          node,
          actorRef,
          this.message,
          packetName,
          this.selectedMetadata,
          undefined,
          channel
        );
      }
      if (channel !== undefined) {
        throw noUnreliableBoundSessionRoute(this.options.actorId);
      }
      if (localActor || remoteTarget !== undefined) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.ActorSessionNotBound,
          `No current session binding exists for actor '${this.options.actorId}'.`,
          true
        );
      }
      return this.options.runtime.sendBoundSession(
        this.options.actorId,
        this.message,
        packetName,
        this.selectedMetadata
      );
    };
    if (!shouldSubmitLocally) return fallback();
    const local = this.options.runtime.submitLocalBoundSession(
      this.options.actorId,
      this.message,
      packetName,
      this.selectedMetadata,
      undefined,
      channel,
      bindingGeneration !== undefined
    );
    return channel === undefined
      ? local.then((result) =>
          result.status === ZLinkSubmitStatus.TargetNotFound ? fallback() : result
        )
      : local;
  }

  private traceSubmitted(result: ZLinkSubmitResult, packetName: string): void {
    if (result.status === ZLinkSubmitStatus.Submitted) {
      this.options.onSend?.(this.options.actorId, packetName);
    }
  }
}

function currentBindingGeneration(actorRef: ActorRef | undefined): bigint | undefined {
  const generation = (actorRef as (ActorRef & { readonly bindingGeneration?: bigint }) | undefined)
    ?.bindingGeneration;
  return positiveBindingGeneration(generation);
}

function positiveBindingGeneration(generation: bigint | undefined): bigint | undefined {
  return generation !== undefined && generation > 0n ? generation : undefined;
}
