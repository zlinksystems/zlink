import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} from '../framework-errors-internal';
import { RELOCATED_REQUEST_OWNED_BY_REQUESTER } from '../actors/actor-handoff';
import { readActorCompletion } from '../actors/actor-client';
import { RequestResult } from '../backend/runtime-values';
import {
  closeMeshCompletion,
  type ZLinkBackendMeshNode,
  type ZLinkMeshCompletion
} from '../backend';
import type { PendingOperation } from '../foundation/operation-registry';
import type { ServiceActorRouteFence } from '../foundation/service-stateful-wire-codec';
import type { ZLinkEncodedActorReply } from '../messaging/encoded-actor-reply';
import type { ZLinkRuntimeAdmissionGate } from '../admission';
import type { ZLinkActorSessionAuthorityFence } from '../streams/actor-session-binding-registry';
import { ZLinkBufferMessage as RuntimeMessage } from '../backend/runtime-message';
import type { ActorRef, RoutingId, ZLinkSessionActor } from '../../contracts';
import { ZLinkConfigurationException } from '../../contracts/Configuration/ConfigurationException';
import { awaitAcceptedOrReply, throwIfAborted } from '../abort';
import type { Message } from '../../contracts/Common/Message';
import {
  ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET,
  type DefaultZLinkActorManager,
  type ZLinkRemoteActorPacketTarget,
  type ZLinkRemoteBoundSessionTarget
} from '../actors';
import {
  attachActorMessageFollowContext,
  createInitialActorMessageFollowContext
} from '../actors/actor-message-follow-context';
import { streamMetadataMap } from '../actors/bound-session-wire';
import { routingIdsEqual } from '../routing-id';
import { encodeSessionDisconnected } from '../actors/session-disconnected-wire';
import { classifySubmitResult, requireOneWayCompletion } from '../messaging/submission-result';
import type { ZLinkSpotNodeRuntimeManager } from '../spots';
import type { ZLinkDetachedTaskRunner } from '../spots/spot-actor-join-dispatch';
import type {
  ZLinkBoundSessionResponseTarget,
  ZLinkBoundSessionSubmission,
  ZLinkBoundSessionSubmissionTurn
} from '../streams';
import { createBoundSessionSubmission } from '../streams/bound-session-response-target';
import type {
  ZLinkBoundSessionResponsePort,
  ZLinkSessionBindingConfirmationOptions,
  ZLinkStreamActorLookupPort
} from '../streams/stream-binding-runtime-ports';
import { ReceiveKind } from '../foundation/service-runtime-contracts';
import type { ServiceStreamSessionBinding } from '../foundation/service-runtime-contracts';
import { actorSessionBindingRuntimeOwnerIfRegistered } from '../streams/actor-session-binding-runtime-owner';
import {
  encodeStreamHeader,
  messageToBytes,
  type ZLinkStreamFrameHeader,
  ZLinkStreamCodec,
  ZLinkStreamHeaderFlags,
  ZLinkStreamMessageKind
} from '../streams/protocol';
import { runWithApplicationJobPermit } from '../application-jobs/application-job-queue-scope';
import type { ApplicationJobQueuePort } from '../application-jobs/contracts';
import type { MeshRouterResolver } from './mesh-router-resolver';
import { ZLinkRemoteActorPacketTargetStore } from './remote-actor-packet-target-store';

export interface ZLinkActorPacketRelayOptions {
  readonly applicationJobQueue: ApplicationJobQueuePort;
  readonly admission?: ZLinkRuntimeAdmissionGate;
  readonly requestTimeoutMs: number;
  readonly streamBindingRuntime: () => ZLinkBoundSessionResponsePort & ZLinkStreamActorLookupPort;
  readonly meshRouters: MeshRouterResolver;
  readonly actorManager: () => DefaultZLinkActorManager | undefined;
  readonly spotNodeRuntime: () => ZLinkSpotNodeRuntimeManager | undefined;
  readonly detachedTaskRunner: ZLinkDetachedTaskRunner;
}

export class ZLinkActorPacketRelay {
  private readonly targets: ZLinkRemoteActorPacketTargetStore;

  constructor(private readonly options: ZLinkActorPacketRelayOptions) {
    const spotRouterChannelIdByMesh = (
      options.meshRouters as unknown as {
        spotRouterChannelIdByMesh?: () => (meshName: string) => string;
      }
    ).spotRouterChannelIdByMesh;
    this.targets = new ZLinkRemoteActorPacketTargetStore({
      actorManager: options.actorManager,
      meshRouters: options.meshRouters,
      nodeRidForMesh: (meshName) => {
        const node = options.spotNodeRuntime()?.resolveMeshNode(meshName);
        return node === undefined ? undefined : String(node.status().routingId);
      },
      spotRouterChannelIdForMesh:
        spotRouterChannelIdByMesh?.call(options.meshRouters) ?? ((meshName) => meshName)
    });
  }

  async notifyBoundActorDisconnected(
    actor: ZLinkSessionActor,
    signal?: AbortSignal,
    binding?: ServiceStreamSessionBinding,
    authorityFence?: ZLinkActorSessionAuthorityFence,
    shutdownSignal?: AbortSignal
  ): Promise<void> {
    // The Session binding owns this route, including after relocation and detach (§5, §7).
    const actorRefTarget = this.targets.targetForActorRef(actor.ref);
    if (actorRefTarget !== undefined) {
      await this.notifyRemoteActorDisconnected(
        actor.actorId,
        actorRefTarget,
        signal,
        actor.ref,
        binding,
        authorityFence,
        shutdownSignal
      );
      return;
    }
    await this.notifyLocalActorDisconnectedById(
      actor.actorId,
      signal,
      binding,
      actor.ref,
      authorityFence
    );
  }

  clearRemoteActorPacketTarget(actorId: string): void {
    this.targets.clear(actorId);
  }

  async updateRemoteActorPacketTarget(actorId: string, value: unknown): Promise<void> {
    this.targets.updateFromWire(actorId, value);
  }

  actorPacketTargetForState(actorId: string): ZLinkRemoteActorPacketTarget | undefined {
    return this.targets.targetForState(actorId);
  }

  async notifyLocalActorDisconnectedById(
    actorId: string,
    signal?: AbortSignal,
    binding?: ServiceStreamSessionBinding,
    bindingActorRef?: ActorRef,
    authorityFence?: ZLinkActorSessionAuthorityFence
  ): Promise<void> {
    throwIfAborted(signal);
    const frame = this.disconnectedFrame(actorId, binding);
    const header = RuntimeMessage.fromOwned(Buffer.from(frame.header));
    const body = RuntimeMessage.fromOwned(frame.payload);
    try {
      const context = sessionActorFollowContext(
        bindingActorRef,
        authorityFence,
        [header, body],
        false
      );
      const ref =
        context === undefined || bindingActorRef === undefined
          ? bindingActorRef
          : attachActorMessageFollowContext(bindingActorRef, context);
      await this.requireSpotNodeRuntime().dispatchEntryActorPacket(
        'local',
        actorId,
        [header, body],
        false,
        undefined,
        ref
      );
    } finally {
      header.close();
      body.close();
    }
  }

  async relayActorPacket(
    actor: ZLinkSessionActor,
    frameHeader: ZLinkStreamFrameHeader,
    payload: Message,
    binding?: ServiceStreamSessionBinding
  ): Promise<boolean> {
    if (await this.relayRemoteActorPacket(actor, frameHeader, payload, binding)) {
      return true;
    }
    return this.relayLocalActorPacket(actor, frameHeader, payload);
  }

  async confirmRemoteSessionBinding(
    actor: ActorRef,
    signal?: AbortSignal,
    options?: ZLinkSessionBindingConfirmationOptions
  ): Promise<void> {
    throwIfAborted(signal);
    if (this.targets.targetForActorRef(actor) === undefined) {
      this.installSameNodeSessionBinding(actor.actorId, options?.binding);
    }
  }

  private installSameNodeSessionBinding(
    actorId: string,
    binding: ServiceStreamSessionBinding | undefined
  ): void {
    // The Actor is gone (destroyed or relocated away): nothing to record.
    const state = this.options.actorManager()?.getState(actorId);
    // No registry binding exists only for a native-fallback bind, which has no
    // Session owner registry (managed-stream.ts `bindActor` fallback).
    if (state === undefined || binding === undefined) return;
    const route = this.options.meshRouters.remoteBoundSessionTargetForSource(
      binding.sessionOwnerNodeRid
    );
    if (route === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ActorLocationStale,
        `Actor '${actorId}' Session route is unavailable.`
      );
    }
    state.installBoundSessionBinding({
      ...route,
      sessionNodeRid: binding.sessionOwnerNodeRid,
      sessionRid: binding.sessionRid,
      sessionOwnerNodeGeneration: binding.sessionOwnerNodeGeneration,
      sessionOwnerId: binding.sessionOwnerId,
      sessionOwnerLeaseGeneration: binding.sessionOwnerLeaseGeneration,
      bindingGeneration: binding.bindingGeneration
    });
  }

  async relayRemoteActorPacket(
    actor: ZLinkSessionActor,
    frameHeader: ZLinkStreamFrameHeader,
    payload: Message,
    binding?: ServiceStreamSessionBinding
  ): Promise<boolean> {
    if (binding === undefined) return false;
    const streamRuntime = this.options.streamBindingRuntime();
    const route = await actorSessionBindingRuntimeOwnerIfRegistered(streamRuntime)?.committedRoute(
      actor.actorId
    );
    const ref =
      route?.actor ?? (await streamRuntime.sessionRouteFence(actor.actorId))?.actor ?? actor.ref;
    const node = this.options.spotNodeRuntime()?.meshNode(ref.meshName);
    if (node === undefined || routingIdsEqual(ref.nodeRid, node.status().routingId)) return false;
    const authority = route?.authorityFence;
    const target = { actorId: ref.actorId, generation: ref.objectGeneration, nodeRid: ref.nodeRid };
    const routeFence =
      authority?.ownerNodeGeneration === undefined
        ? undefined
        : {
            actor: target,
            targetNodeGeneration: authority.ownerNodeGeneration,
            authorityOwnerGeneration: authority.authorityOwnerGeneration,
            ownerLeaseGeneration: authority.ownerLeaseGeneration
          };
    const boundSession: {
      sessionRid: RoutingId;
      bindingGeneration: bigint;
    } = {
      sessionRid: binding.sessionRid,
      bindingGeneration: binding.bindingGeneration
    };
    const parts = [encodeStreamHeader(frameHeader), messageToBytes(payload)];
    if (
      frameHeader.kind !== ZLinkStreamMessageKind.Request ||
      frameHeader.requestSeq === undefined
    ) {
      await this.submitActorSend(node, target, parts, { routeFence, boundSession });
      return true;
    }
    const responseTarget = await streamRuntime.captureBoundSessionResponseTarget(actor);
    let onAdmitted!: () => void;
    const admission = new Promise<void>((resolve) => {
      onAdmitted = resolve;
    });
    let submission: ZLinkBoundSessionSubmission | undefined;
    if (!routingIdsEqual(binding.sessionOwnerNodeRid, target.nodeRid)) {
      submission = createBoundSessionSubmission();
    }
    const terminal = this.submitActorRequest(ref.meshName, node, target, parts, {
      routeFence,
      boundSession,
      onAdmitted,
      ...(submission === undefined ? {} : { submitted: submission })
    });
    try {
      await Promise.race([admission, terminal]);
    } catch (error) {
      submission?.settle();
      throw error;
    }
    const { name, requestSeq, metadata } = frameHeader;
    const responseMetadata = streamMetadataMap(metadata);
    this.options.detachedTaskRunner.runDetached('remote bound Session Actor request', async () => {
      try {
        const sent = await terminal.then(
          (response) => {
            const send = (turn?: ZLinkBoundSessionSubmissionTurn) =>
              this.sendCapturedOrCurrentBoundSessionResponse(
                responseTarget,
                actor.actorId,
                name,
                requestSeq,
                response,
                responseMetadata,
                turn
              );
            return submission === undefined ? send() : submission.run(send);
          },
          (error) => {
            const send = (turn?: ZLinkBoundSessionSubmissionTurn) =>
              this.sendCapturedOrCurrentBoundSessionError(
                responseTarget,
                actor.actorId,
                name,
                requestSeq,
                error,
                responseMetadata,
                turn
              );
            return submission === undefined ? send() : submission.run(send);
          }
        );
        if (!sent) throw new Error('Bound Session Actor request response route is unavailable.');
      } finally {
        submission?.settle();
      }
    });
    return true;
  }

  async relayMessageFollow(
    ...[actor, routeFence, parts, wire, request]: Parameters<
      import('../actors/actor-handoff').ZLinkActorHandoffCoordinatorOptions['relayMessageFollow']
    >
  ): Promise<unknown> {
    const node = this.requireSpotNodeRuntime().meshNode(actor.meshName);
    if (node === undefined) {
      throw new ZLinkConfigurationException('Message Follow requires a running MeshNode.');
    }
    const options = { routeFence, relay: wire, boundSession: wire.boundSession };
    if (wire.kind === 'actorSend') {
      return this.submitActorSend(node, routeFence.actor, parts, options);
    }
    return this.submitActorRequest(actor.meshName, node, routeFence.actor, parts, options, request);
  }

  private async submitActorSend(
    node: ZLinkBackendMeshNode,
    target: ServiceActorRouteFence['actor'],
    parts: readonly Uint8Array[],
    options: Parameters<ZLinkBackendMeshNode['sendToActor']>[2]
  ): Promise<void> {
    const result = await node.sendToActor(target, parts, options);
    requireOneWayCompletion(classifySubmitResult(result, 'Actor relay'), 'Actor relay');
  }

  private submitActorRequest(
    meshName: string,
    node: ZLinkBackendMeshNode,
    target: ServiceActorRouteFence['actor'],
    parts: readonly Uint8Array[],
    options: NonNullable<Parameters<ZLinkBackendMeshNode['requestToActor']>[2]> & {
      readonly relay?: undefined;
    },
    requestOperation?: PendingOperation<unknown>,
    signal?: AbortSignal
  ): Promise<ZLinkEncodedActorReply>;
  private submitActorRequest(
    meshName: string,
    node: ZLinkBackendMeshNode,
    target: ServiceActorRouteFence['actor'],
    parts: readonly Uint8Array[],
    options: NonNullable<Parameters<ZLinkBackendMeshNode['requestToActor']>[2]>,
    requestOperation?: PendingOperation<unknown>,
    signal?: AbortSignal
  ): Promise<unknown>;
  private async submitActorRequest(
    meshName: string,
    node: ZLinkBackendMeshNode,
    target: ServiceActorRouteFence['actor'],
    parts: readonly Uint8Array[],
    options: NonNullable<Parameters<ZLinkBackendMeshNode['requestToActor']>[2]>,
    requestOperation?: PendingOperation<unknown>,
    signal?: AbortSignal
  ): Promise<unknown> {
    const completions = this.requireSpotNodeRuntime().meshCompletionTable(meshName);
    if (completions === undefined) {
      throw new ZLinkConfigurationException('Actor relay requires a MeshNode completion table.');
    }
    const submit = (completion?: Parameters<ZLinkBackendMeshNode['requestToActor']>[3]) =>
      node.requestToActor(
        target,
        parts,
        {
          timeoutMs: this.options.requestTimeoutMs,
          ...options,
          requestOperation
        },
        completion
      );
    const terminal =
      requestOperation === undefined
        ? await completions.submit(submit, signal)
        : await new Promise<ZLinkMeshCompletion>((resolve, reject) => {
            requestOperation.deferCompletion();
            completions.submit(submit, requestOperation.signal, requestOperation, {
              operationCompleted: (_id, value) => resolve(value as ZLinkMeshCompletion),
              operationFailed: (_id, error) => reject(error)
            });
          });
    if (
      options.relay !== undefined &&
      options.boundSession !== undefined &&
      terminal.terminalResult === RequestResult.Ok &&
      terminal.parts.length === 0
    ) {
      closeMeshCompletion(terminal);
      return RELOCATED_REQUEST_OWNED_BY_REQUESTER;
    }
    return readActorCompletion(terminal, options.relay !== undefined);
  }

  async notifyRemoteActorDisconnected(
    actorId: string,
    remoteTarget: ZLinkRemoteBoundSessionTarget | ZLinkRemoteActorPacketTarget,
    signal?: AbortSignal,
    bindingActorRef?: ActorRef,
    binding?: ServiceStreamSessionBinding,
    authorityFence?: ZLinkActorSessionAuthorityFence,
    shutdownSignal?: AbortSignal
  ): Promise<void> {
    throwIfAborted(signal);
    if (bindingActorRef === undefined) return;
    const node = this.requireSpotNodeRuntime().meshNode(bindingActorRef.meshName);
    if (node === undefined) {
      throw new ZLinkConfigurationException('Actor disconnect requires a running MeshNode.');
    }
    const target = {
      actorId,
      generation: bindingActorRef.objectGeneration,
      nodeRid: bindingActorRef.nodeRid
    };
    const peer = node.observePeerRoute?.(target.nodeRid);
    if (peer !== undefined && peer.endpoint === undefined) {
      // Disconnect addresses the binding's registered owner. Its lifecycle can
      // already have ended when the Session cleanup reaches this notification (§7).
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RouteNotConnected,
        `Actor '${actorId}' disconnect target is no longer in the RouteMesh.`
      );
    }
    const routeFence =
      authorityFence?.ownerNodeGeneration === undefined
        ? undefined
        : {
            actor: target,
            targetNodeGeneration: authorityFence.ownerNodeGeneration,
            authorityOwnerGeneration: authorityFence.authorityOwnerGeneration,
            ownerLeaseGeneration: authorityFence.ownerLeaseGeneration
          };
    const frame = this.disconnectedFrame(
      actorId,
      binding,
      'sessionNodeRid' in remoteTarget ? remoteTarget : undefined,
      binding?.bindingGeneration ?? 1n
    );
    let onAdmitted!: () => void;
    const admitted = new Promise<void>((resolve) => {
      onAdmitted = resolve;
    });
    const terminal = this.submitActorRequest(
      bindingActorRef.meshName,
      node,
      target,
      [frame.header, frame.payload],
      { routeFence, onAdmitted, preSubmitAbortSignal: shutdownSignal },
      undefined,
      signal
    );
    await awaitAcceptedOrReply(admitted, terminal, shutdownSignal);
  }

  private disconnectedFrame(
    actorId: string,
    binding?: ServiceStreamSessionBinding,
    target?: ZLinkRemoteBoundSessionTarget,
    requestSeq?: bigint
  ) {
    const current =
      binding === undefined
        ? (this.options.actorManager()?.getState(actorId)?.boundSession ?? target)
        : undefined;
    const header: ZLinkStreamFrameHeader = {
      kind: requestSeq === undefined ? ZLinkStreamMessageKind.Send : ZLinkStreamMessageKind.Request,
      requestSeq,
      codec: ZLinkStreamCodec.Raw,
      flags: ZLinkStreamHeaderFlags.None,
      name: ZLINK_REMOTE_ACTOR_SESSION_DISCONNECTED_PACKET,
      metadata: new Map()
    };
    return {
      header: encodeStreamHeader(header),
      payload: encodeSessionDisconnected(
        binding?.sessionOwnerNodeRid ?? current?.sessionNodeRid,
        binding?.sessionOwnerNodeGeneration ?? current?.sessionOwnerNodeGeneration,
        binding?.bindingGeneration ?? current?.bindingGeneration
      )
    };
  }

  private async relayLocalActorPacket(
    actor: ZLinkSessionActor,
    frameHeader: ZLinkStreamFrameHeader,
    payload: Message
  ): Promise<boolean> {
    const state = this.options.actorManager()?.getState(actor.actorId);
    if (state === undefined) {
      return false;
    }
    const actorRef = state.nativeActorRef as ActorRef | undefined;
    const spotRuntime = this.options.spotNodeRuntime();
    const localNode = spotRuntime?.resolveMeshNode(actor.ref.meshName);
    const localNodeRid = localNode === undefined ? undefined : String(localNode.status().routingId);
    if (
      actorRef?.nodeRid !== undefined &&
      localNodeRid !== undefined &&
      !routingIdsEqual(actorRef.nodeRid as RoutingId, localNodeRid)
    ) {
      return false;
    }
    const responseTarget =
      frameHeader.kind === ZLinkStreamMessageKind.Send
        ? undefined
        : await this.options.streamBindingRuntime().captureBoundSessionResponseTarget(actor);
    const encodedHeader = encodeStreamHeader(frameHeader);
    //  encodeStreamHeader returns a fresh, unaliased array; view it without re-copying.
    const header = RuntimeMessage.fromOwned(
      Buffer.from(encodedHeader.buffer, encodedHeader.byteOffset, encodedHeader.byteLength)
    );
    const body = RuntimeMessage.fromOwned(Buffer.from(messageToBytes(payload)));
    const returnResponse =
      frameHeader.kind === ZLinkStreamMessageKind.Request && frameHeader.requestSeq !== undefined;
    try {
      const runtime = this.requireSpotNodeRuntime();
      if (frameHeader.kind === ZLinkStreamMessageKind.Send) {
        this.options.admission
          ?.claim(actor.ref.meshName, 'Local session Actor SEND', ReceiveKind.ActorSend)
          .close();
        // Returned without await: submitLocalActorSend owns header/body from here and
        // closes them once in its own finally, so the catch below must not see its errors.
        return this.submitLocalActorSend(runtime, actor, header, body);
      }
      let responseSubmission: Promise<boolean> | undefined;
      const dispatch = this.dispatchRelayedPacket(
        runtime,
        actor,
        header,
        body,
        returnResponse,
        returnResponse
          ? (response) => {
              // Register egress before dispatch exposes its terminal. Observe transport outside the turn.
              responseSubmission = this.sendCapturedOrCurrentBoundSessionResponse(
                responseTarget,
                actor.actorId,
                frameHeader.name,
                frameHeader.requestSeq!,
                response,
                streamMetadataMap(frameHeader.metadata)
              );
              void responseSubmission.catch(() => undefined);
            }
          : undefined
      );

      this.options.detachedTaskRunner.runDetached('local actor packet relay', async () => {
        try {
          await dispatch;
          if (responseSubmission !== undefined && !(await responseSubmission)) {
            throw new Error(
              `Actor '${actor.actorId}' local bound session response route is not ready.`
            );
          }
        } catch (error) {
          if (!returnResponse) {
            throw error;
          }
          const sent = await this.sendCapturedOrCurrentBoundSessionError(
            responseTarget,
            actor.actorId,
            frameHeader.name,
            frameHeader.requestSeq,
            error,
            streamMetadataMap(frameHeader.metadata)
          );
          if (!sent) {
            throw error;
          }
        } finally {
          header.close();
          body.close();
        }
      });
      return true;
    } catch (error) {
      header.close();
      body.close();
      throw error;
    }
  }

  private async submitLocalActorSend(
    runtime: ZLinkSpotNodeRuntimeManager,
    actor: ZLinkSessionActor,
    header: Message,
    body: Message
  ): Promise<boolean> {
    let onAdmitted!: () => void;
    let rejectAdmission!: (error: unknown) => void;
    const admission = new Promise<void>((resolve, reject) => {
      onAdmitted = resolve;
      rejectAdmission = reject;
    });
    const dispatch = (async () => {
      try {
        await this.dispatchRelayedPacket(
          runtime,
          actor,
          header,
          body,
          false,
          undefined,
          onAdmitted
        );
      } finally {
        header.close();
        body.close();
      }
    })();
    // Entry preparation and enqueue rejection settle the same submission.
    // Once admitted, only the detached terminal observes execution failures.
    // A dispatch that ends without passing a FIFO admission point also settles it,
    // so the caller never waits on a signal that will not come.
    void dispatch.then(() => onAdmitted(), rejectAdmission);
    await admission;
    this.options.detachedTaskRunner.runDetached('local actor packet relay', () => dispatch);
    return true;
  }

  /**
   * The Actor job keeps counting as STREAM work until its handler starts, so a
   * slow Actor stops the STREAM reader. The packet is already in memory.
   */
  private dispatchRelayedPacket(
    runtime: ZLinkSpotNodeRuntimeManager,
    actor: ZLinkSessionActor,
    header: Message,
    body: Message,
    returnResponse: boolean,
    requestTerminal?: (response: unknown) => Promise<void> | void,
    onAdmitted?: () => void
  ): Promise<unknown> {
    const permit = this.options.applicationJobQueue.takeResident('unpausable');
    permit.markApplicationQueued(header.data().byteLength + body.data().byteLength);
    return runWithApplicationJobPermit(permit, () =>
      runtime.dispatchEntryActorPacket(
        'unpausable',
        actor.actorId,
        [header, body],
        returnResponse,
        undefined,
        actor.ref,
        requestTerminal,
        undefined,
        undefined,
        onAdmitted
      )
    );
  }

  private async sendCapturedOrCurrentBoundSessionResponse(
    target: ZLinkBoundSessionResponseTarget | undefined,
    actorId: string,
    packetName: string,
    requestSeq: bigint,
    response: unknown,
    metadata: ReadonlyMap<string, string>,
    turn?: ZLinkBoundSessionSubmissionTurn
  ): Promise<boolean> {
    return target === undefined
      ? await this.options
          .streamBindingRuntime()
          .sendLocalBoundSessionResponse(actorId, packetName, requestSeq, response, metadata, false)
      : await target.sendResponse(packetName, requestSeq, response, metadata, turn);
  }

  private async sendCapturedOrCurrentBoundSessionError(
    target: ZLinkBoundSessionResponseTarget | undefined,
    actorId: string,
    packetName: string,
    requestSeq: bigint,
    error: unknown,
    metadata: ReadonlyMap<string, string>,
    turn?: ZLinkBoundSessionSubmissionTurn
  ): Promise<boolean> {
    return target === undefined
      ? await this.options
          .streamBindingRuntime()
          .sendLocalBoundSessionError(actorId, packetName, requestSeq, error, metadata)
      : await target.sendError(packetName, requestSeq, error, metadata, turn);
  }

  private requireSpotNodeRuntime(): ZLinkSpotNodeRuntimeManager {
    const runtime = this.options.spotNodeRuntime();
    if (runtime === undefined) {
      throw new Error('SPOT node runtime is not started.');
    }
    return runtime;
  }
}

function sessionActorFollowContext(
  actorRef: ActorRef | undefined,
  authority: ZLinkActorSessionAuthorityFence | undefined,
  parts: readonly Message[],
  request: boolean,
  operationId?: string
) {
  if (
    actorRef === undefined ||
    authority?.ownerId === undefined ||
    authority.ownerNodeGeneration === undefined
  )
    return undefined;
  return createInitialActorMessageFollowContext(
    {
      meshName: actorRef.meshName,
      actorRef,
      actorType: authority.actorType ?? '',
      ownerNodeGeneration: authority.ownerNodeGeneration,
      ownerId: authority.ownerId,
      ownerLeaseGeneration: authority.ownerLeaseGeneration,
      authorityOwnerGeneration: authority.authorityOwnerGeneration,
      authorityStoreVersion: authority.authorityStoreVersion ?? ''
    },
    parts,
    request,
    undefined,
    operationId
  );
}
