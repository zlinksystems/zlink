import { DEFAULT_REQUEST_TIMEOUT_MS } from '../../contracts/Configuration/Registration';
import { awaitWithAbort } from '../abort';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} from '../../contracts/Errors/ZLinkFrameworkException';
import { scheduleDeadline } from '../execution/deadline-timer';
import type { ZLinkDiagnosticLease } from '../diagnostics/diagnostic-log';
import type { ZLinkMessage, ZLinkMessageSerializer, ZLinkSessionActor } from '../../contracts';
import type { Message } from '../../contracts/Common/Message';
import {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind,
  ZLinkRuntimeMessageFlowOutcome
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import type { ZLinkDispatchErrorReporter } from '../channels';
import {
  flowIfEnabled,
  isRelocationDebugEnabled,
  relocationDebug,
  relocationDebugTerminal
} from '../diagnostics';
import { encodeFrameworkPayloadMessage } from '../messaging/payload-codec';
import { ZLinkSubmitStatus, type ZLinkSubmitResult } from '../messaging/submission-result';
import {
  type ZLinkActorSessionAuthorityFence,
  ZLinkActorSessionBindingRegistry,
  ZLinkActorSessionBindingTermination
} from './actor-session-binding-registry';
import { ZLinkActorSessionLifecycleCoordinator } from './actor-session-lifecycle-coordinator';
import { ZLinkManagedStream } from './managed-stream';
import {
  encodeStreamHeader,
  messageToBytes,
  ZLinkStreamHeaderFlags,
  ZLinkStreamMessageKind,
  type ZLinkStreamFrameHeader
} from './protocol';
import { DefaultZLinkSessionActor, DefaultZLinkSessionContext } from './session-context';
import { ZLinkStreamFrameMessageFactory } from './stream-frame-factory';
import type { ServiceStreamSessionBinding } from '../foundation/service-runtime-contracts';
export const DEFAULT_RELAY_ACTOR_BIND_TIMEOUT_MS = 2000;

export interface ZLinkBoundActorRelaySenderOptions {
  readonly diagnosticLease?: ZLinkDiagnosticLease;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
  readonly disconnectTimeoutMs?: number;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly relay?: (
    actor: ZLinkSessionActor,
    header: ZLinkStreamFrameHeader,
    payload: Message,
    binding?: ServiceStreamSessionBinding
  ) => Promise<boolean>;
  readonly shutdownSignal?: () => AbortSignal | undefined;
  readonly notifyDisconnected?: (
    actor: ZLinkSessionActor,
    signal?: AbortSignal,
    binding?: ServiceStreamSessionBinding,
    authorityFence?: ZLinkActorSessionAuthorityFence,
    shutdownSignal?: AbortSignal
  ) => Promise<void>;
}

export class ZLinkBoundActorRelaySender {
  constructor(
    private readonly routes: ZLinkActorSessionBindingRegistry<
      DefaultZLinkSessionContext,
      DefaultZLinkSessionActor
    >,
    private readonly frameMessages: ZLinkStreamFrameMessageFactory,
    private readonly options: ZLinkBoundActorRelaySenderOptions = {},
    private readonly lifecycle = new ZLinkActorSessionLifecycleCoordinator()
  ) {}

  async relay(
    actor: DefaultZLinkSessionActor,
    payload: ZLinkMessage,
    dispatchHeader?: ZLinkStreamFrameHeader
  ): Promise<ZLinkSubmitResult> {
    if (this.expiredRelays.has(actor)) {
      this.traceHeldDrop(dispatchHeader ?? this.expiredRelays.get(actor), 'stale_target');
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        'The session relay deadline elapsed.'
      );
    }
    const header =
      dispatchHeader === undefined
        ? await this.currentHeader(actor)
        : await this.requireDispatchHeader(actor, dispatchHeader);
    if (header.kind === ZLinkStreamMessageKind.Request && header.requestSeq !== undefined) {
      const operation = async (): Promise<ZLinkSubmitResult> => {
        const admission = await this.routes.beginAcceptedRequestFrameWhenReady(
          actor.actorId,
          actor.bindingToken
        );
        try {
          return await this.relayAcceptedFrame(actor, payload, header, admission);
        } finally {
          await admission.complete();
        }
      };
      return await operation();
    }
    const held = await this.routes.acceptOneWay(actor.actorId, actor.bindingToken, () => {
      let heldMessage: Message | undefined = this.encodePayload(actor, header, payload);
      return {
        deliver: async () => {
          try {
            const result = await this.routes.runAcceptedFrameWhenReady(
              actor.actorId,
              actor.bindingToken,
              () => this.relayAcceptedFrame(actor, payload, header, undefined, heldMessage)
            );
            if (result.status !== ZLinkSubmitStatus.Submitted) {
              this.traceHeldDrop(
                header,
                result.status === ZLinkSubmitStatus.Backpressured ||
                  result.status === ZLinkSubmitStatus.TimedOut
                  ? 'backpressure'
                  : result.status === ZLinkSubmitStatus.Shutdown
                    ? 'shutdown'
                    : 'stale_target'
              );
            }
          } finally {
            heldMessage?.close();
            heldMessage = undefined;
          }
        },
        drop: (reason, error) => {
          heldMessage?.close();
          heldMessage = undefined;
          this.traceHeldDrop(header, reason, error);
        }
      };
    });
    if (held) {
      return { status: ZLinkSubmitStatus.Submitted };
    }
    return this.routes.runAcceptedFrameWhenReady(actor.actorId, actor.bindingToken, () =>
      this.relayAcceptedFrame(actor, payload)
    );
  }

  private traceHeldDrop(
    header: ZLinkStreamFrameHeader | undefined,
    reason: 'backpressure' | 'target_closed' | 'stale_target' | 'shutdown',
    error?: unknown
  ): void {
    flowIfEnabled(
      this.options.dispatchErrors?.flow,
      ZLinkRuntimeMessageFlowOutcome.Dropped,
      undefined,
      header?.flowId
    )?.trace({
      outcome: ZLinkRuntimeMessageFlowOutcome.Dropped,
      surface: ZLinkDispatchErrorSurface.StreamSession,
      messageKind:
        header?.kind === ZLinkStreamMessageKind.Request
          ? ZLinkDispatchMessageKind.Request
          : ZLinkDispatchMessageKind.Send,
      packetName: header?.name ?? '',
      flowId: header?.flowId,
      flowOrigin: header?.flowOrigin,
      correlationId: header?.correlationId,
      errorReason: reason,
      ...(error instanceof Error ? { errorType: error.name, errorMessage: error.message } : {})
    });
  }

  private async relayAcceptedFrame(
    actor: DefaultZLinkSessionActor,
    payload: ZLinkMessage,
    header?: ZLinkStreamFrameHeader,
    requestAdmission?: { beginSubmission(signal?: AbortSignal): Promise<void> | undefined },
    acceptedPayload?: Message
  ): Promise<ZLinkSubmitResult> {
    const activeHeader = header ?? (await this.currentHeader(actor));
    const started = await this.lifecycle.run(actor.actorId, async () => {
      const completion = this.relayInsideLifecycle(
        actor,
        payload,
        activeHeader,
        requestAdmission,
        acceptedPayload
      );
      if (
        activeHeader.kind === ZLinkStreamMessageKind.Request &&
        activeHeader.requestSeq !== undefined
      ) {
        // A routed REQUEST only needs this lane while its ordered submission
        // is started. Its admission acknowledgement can depend on relocation
        // route publication, and command 44 uses the same lane. Keeping the
        // lane until that acknowledgement arrives creates:
        // REQUEST -> lane -> command 44 -> seal -> active REQUEST.
        // The request admission remains observable outside the lane, so
        // command 42 can capture its Session frame while the one original
        // submission continues to its detached terminal.
        return { kind: 'completion' as const, completion };
      }
      return { kind: 'result' as const, result: await completion };
    });
    return started.kind === 'result' ? started.result : await started.completion;
  }

  private async currentHeader(actor: DefaultZLinkSessionActor): Promise<ZLinkStreamFrameHeader> {
    await this.routes.requireCurrentToken(actor.actorId, actor.bindingToken);
    const header = (await this.routes.requireRoute(actor.actorId)).context.dispatchHeader;
    if (header === undefined) {
      throw new Error('Session actor relay requires an active stream dispatch.');
    }
    return header;
  }

  private async requireDispatchHeader(
    actor: DefaultZLinkSessionActor,
    header: ZLinkStreamFrameHeader
  ): Promise<ZLinkStreamFrameHeader> {
    await this.routes.requireCurrentToken(actor.actorId, actor.bindingToken);
    if ((await this.routes.requireRoute(actor.actorId)).context.dispatchHeader !== header) {
      throw new Error('Session actor relay dispatch is not active for this bound actor.');
    }
    return header;
  }

  private async relayInsideLifecycle(
    actor: DefaultZLinkSessionActor,
    payload: ZLinkMessage,
    currentHeader?: ZLinkStreamFrameHeader,
    requestAdmission?: { beginSubmission(signal?: AbortSignal): Promise<void> | undefined },
    acceptedPayload?: Message
  ): Promise<ZLinkSubmitResult> {
    const dispatchHeader = currentHeader ?? (await this.currentHeader(actor));
    // The Session already decompressed the payload that its handler relays.
    const header =
      (dispatchHeader.flags & ZLinkStreamHeaderFlags.PayloadCompressed) === 0
        ? dispatchHeader
        : {
            ...dispatchHeader,
            flags: dispatchHeader.flags & ~ZLinkStreamHeaderFlags.PayloadCompressed
          };
    const held = requestAdmission?.beginSubmission();
    if (held !== undefined) await held;
    const payloadMessage = acceptedPayload ?? this.encodePayload(actor, header, payload);
    try {
      const { stream } = (await this.routes.requireRoute(actor.actorId)).context;
      if (this.options.relay !== undefined) {
        const binding =
          stream instanceof ZLinkManagedStream ? stream.actorBinding(actor.actorId) : undefined;
        const handled = await this.options.relay(actor, header, payloadMessage, binding);
        if (handled) {
          return { status: ZLinkSubmitStatus.Submitted };
        }
      }
      if (!(stream instanceof ZLinkManagedStream)) {
        return { status: ZLinkSubmitStatus.TargetNotFound };
      }
      const headerMessage = this.frameMessages.createBinaryMessage(encodeStreamHeader(header));
      const framePayloadMessage = this.frameMessages.createBinaryMessage(
        messageToBytes(payloadMessage)
      );
      try {
        return await stream.submitBoundActor(actor.actorId, [headerMessage, framePayloadMessage]);
      } finally {
        headerMessage.close();
        framePayloadMessage.close();
      }
    } finally {
      if (acceptedPayload === undefined) payloadMessage.close();
    }
  }

  private encodePayload(
    actor: DefaultZLinkSessionActor,
    header: ZLinkStreamFrameHeader,
    payload: ZLinkMessage
  ): Message {
    try {
      return encodeFrameworkPayloadMessage(payload, this.options.messageSerializers);
    } catch (error) {
      this.options.dispatchErrors?.reportEncodeFailure(error, payload, header.name, {
        surface: ZLinkDispatchErrorSurface.StreamSession,
        messageKind:
          header.kind === ZLinkStreamMessageKind.Request
            ? ZLinkDispatchMessageKind.Request
            : ZLinkDispatchMessageKind.Send,
        meshName: actor.ref.meshName,
        targetRid: String(actor.ref.nodeRid),
        actorId: actor.actorId,
        flowId: header.flowId,
        flowOrigin: header.flowOrigin,
        correlationId: header.correlationId
      });
      throw error;
    }
  }

  private readonly expiredRelays = new WeakMap<
    DefaultZLinkSessionActor,
    ZLinkStreamFrameHeader | undefined
  >();
  private readonly disconnects = new WeakMap<DefaultZLinkSessionActor, Promise<void>>();

  notifyDisconnected(actor: DefaultZLinkSessionActor, signal?: AbortSignal): Promise<void> {
    return this.disconnectOnce(actor, undefined, signal);
  }

  private disconnectOnce(
    actor: DefaultZLinkSessionActor,
    physical?: DefaultZLinkSessionContext,
    signal?: AbortSignal
  ): Promise<void> {
    const pending = this.disconnects.get(actor);
    if (pending !== undefined) return pending;
    const terminal = this.disconnect(actor, physical, signal);
    this.disconnects.set(actor, terminal);
    return terminal;
  }

  private async disconnect(
    actor: DefaultZLinkSessionActor,
    physical?: DefaultZLinkSessionContext,
    signal?: AbortSignal
  ): Promise<void> {
    const { actorId, bindingToken } = actor;
    const timeoutMs = this.options.disconnectTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
    const deadline = new AbortController();
    const timer = scheduleDeadline(() => deadline.abort(), timeoutMs);
    const stop =
      signal === undefined ? deadline.signal : AbortSignal.any([deadline.signal, signal]);
    const trace = isRelocationDebugEnabled() && physical !== undefined;
    const detail = { sessionId: physical?.stream.sessionId, actorId, timeoutMs };
    const capture = async () => {
      if (physical === undefined) await this.routes.requireCurrentToken(actorId, bindingToken);
      const route =
        physical !== undefined
          ? await this.routes.currentRoute(actorId)
          : await this.routes.route(actorId);
      if (
        route === undefined ||
        (physical !== undefined && route.context !== physical) ||
        route.actor !== actor ||
        route.bindingToken !== bindingToken
      )
        return undefined;
      const { stream } = route.context;
      const binding =
        stream instanceof ZLinkManagedStream ? stream.actorBinding(actorId) : undefined;
      return { route, binding };
    };
    let failure: { error: unknown } | undefined;
    try {
      // Wait outside the Actor lifecycle lane: the accepted callback may still enter it.
      if (physical?.acceptedPackets !== undefined) {
        try {
          if (!(await awaitWithAbort(physical.acceptedPackets, stop))) deadline.abort();
        } catch (error) {
          if (!stop.aborted) throw error;
        }
        if (stop.aborted) this.expiredRelays.set(actor, physical.dispatchHeader);
      }
      // Wait for preceding submissions within the same deadline as the callback.
      // Only the winner of this wait can submit the notification.
      if (trace)
        relocationDebug('relay.lifecycle.submit', detail, this.options.diagnosticLease?.());
      let snapshot;
      try {
        snapshot = await awaitWithAbort(
          this.lifecycle.run(actorId, async () => {
            if (stop.aborted) return undefined;
            if (trace)
              relocationDebug('relay.lifecycle.enter', detail, this.options.diagnosticLease?.());
            try {
              return await capture();
            } finally {
              if (trace)
                relocationDebugTerminal(
                  'relay.lifecycle.exit',
                  detail,
                  failure,
                  this.options.diagnosticLease?.()
                );
            }
          }),
          stop
        );
      } catch (error) {
        if (!stop.aborted) {
          failure = { error };
          throw error;
        }
        snapshot = await capture();
      } finally {
        if (trace)
          relocationDebugTerminal(
            'relay.lifecycle.terminal',
            detail,
            failure,
            this.options.diagnosticLease?.()
          );
      }
      if (snapshot === undefined) return;
      const { route, binding } = snapshot;
      const { stream } = route.context;
      try {
        if (trace)
          relocationDebug('relay.remoteDisconnect.start', detail, this.options.diagnosticLease?.());
        const notification =
          this.options.notifyDisconnected?.(
            actor,
            signal,
            binding,
            route.authorityFence,
            this.options.shutdownSignal?.()
          ) ?? Promise.resolve();
        // The clock bounds our wait, not the submitted request. Observe a late
        // rejection even after the physical binding has been retired.
        void notification.catch((error) => {
          if (!stop.aborted) return;
          this.options.dispatchErrors?.report({
            surface: ZLinkDispatchErrorSurface.StreamSession,
            messageKind: ZLinkDispatchMessageKind.Send,
            actorId,
            reason: 'handler_exception',
            action: 'drop',
            error
          });
        });
        await awaitWithAbort(notification, stop);
      } catch (error) {
        failure = { error };
        throw error;
      } finally {
        if (trace)
          relocationDebugTerminal(
            'relay.remoteDisconnect.terminal',
            detail,
            failure,
            this.options.diagnosticLease?.()
          );
        if (binding !== undefined && stream instanceof ZLinkManagedStream)
          stream.releaseDisconnectedActor(actorId, binding);
        await this.routes.unbind(
          actorId,
          route.context,
          bindingToken,
          physical === undefined
            ? ZLinkActorSessionBindingTermination.BindingEnd
            : ZLinkActorSessionBindingTermination.PhysicalDisconnect,
          stop
        );
      }
    } finally {
      timer.cancel();
    }
  }

  async notifyPhysicalDisconnect(context: DefaultZLinkSessionContext): Promise<void> {
    if (isRelocationDebugEnabled())
      relocationDebug(
        'relay.notifyPhysicalDisconnect.enter',
        {
          sessionId: context.stream.sessionId,
          actors: [...context.boundActors].map((actor) => actor.actorId)
        },
        this.options.diagnosticLease?.()
      );
    let failure: { error: unknown } | undefined;
    try {
      const snapshot = [...context.boundActors];
      await Promise.allSettled(snapshot.map((actor) => this.disconnectOnce(actor, context)));
    } catch (error) {
      failure = { error };
      throw error;
    } finally {
      if (isRelocationDebugEnabled())
        relocationDebugTerminal(
          'relay.notifyPhysicalDisconnect.exit',
          {
            sessionId: context.stream.sessionId,
            actors: [...context.boundActors].map((actor) => actor.actorId)
          },
          failure,
          this.options.diagnosticLease?.()
        );
    }
  }
}
