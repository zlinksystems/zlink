import { awaitWithAbort } from '../abort';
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
  readonly actorBindTimeoutMs?: number;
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
    header: ZLinkStreamFrameHeader,
    reason: 'backpressure' | 'target_closed' | 'stale_target' | 'shutdown',
    error?: unknown
  ): void {
    flowIfEnabled(
      this.options.dispatchErrors?.flow,
      ZLinkRuntimeMessageFlowOutcome.Dropped,
      undefined,
      header.flowId
    )?.trace({
      outcome: ZLinkRuntimeMessageFlowOutcome.Dropped,
      surface: ZLinkDispatchErrorSurface.StreamSession,
      messageKind: ZLinkDispatchMessageKind.Send,
      packetName: header.name,
      flowId: header.flowId,
      flowOrigin: header.flowOrigin,
      correlationId: header.correlationId,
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

  private readonly logicalDisconnects = new WeakMap<DefaultZLinkSessionActor, Promise<void>>();

  notifyDisconnected(actor: DefaultZLinkSessionActor, signal?: AbortSignal): Promise<void> {
    const pending = this.logicalDisconnects.get(actor);
    if (pending !== undefined) return pending;
    const terminal = this.notifyLogicalDisconnect(actor, signal);
    this.logicalDisconnects.set(actor, terminal);
    return terminal;
  }

  private async notifyLogicalDisconnect(
    actor: DefaultZLinkSessionActor,
    signal?: AbortSignal
  ): Promise<void> {
    const { route, binding } = await this.lifecycle.run(actor.actorId, async () => {
      await this.routes.requireCurrentToken(actor.actorId, actor.bindingToken);
      const route = await this.routes.requireRoute(actor.actorId);
      const binding =
        route.context.stream instanceof ZLinkManagedStream
          ? route.context.stream.actorBinding(actor.actorId)
          : undefined;
      return { route, binding };
    });
    const timeoutMs = this.options.actorBindTimeoutMs ?? DEFAULT_RELAY_ACTOR_BIND_TIMEOUT_MS;
    const deadline = new AbortController();
    const timer = scheduleDeadline(() => deadline.abort(), timeoutMs);
    try {
      const stop =
        signal === undefined ? deadline.signal : AbortSignal.any([deadline.signal, signal]);
      await awaitWithAbort(
        this.options.notifyDisconnected?.(
          actor,
          stop,
          binding,
          route.authorityFence,
          this.options.shutdownSignal?.()
        ) ?? Promise.resolve(),
        stop
      );
    } finally {
      timer.cancel();
      const { stream } = route.context;
      if (binding !== undefined && stream instanceof ZLinkManagedStream) {
        stream.releaseDisconnectedActor(actor.actorId, binding);
      }
      await this.routes.unbind(actor.actorId, route.context, actor.bindingToken);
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
      const timeoutMs = this.options.actorBindTimeoutMs ?? DEFAULT_RELAY_ACTOR_BIND_TIMEOUT_MS;
      await Promise.allSettled(
        snapshot.map(async (actor) => {
          const logical = this.logicalDisconnects.get(actor);
          if (logical !== undefined) return logical;
          relocationDebug(
            'relay.lifecycle.submit',
            {
              sessionId: context.stream.sessionId,
              actorId: actor.actorId
            },
            this.options.diagnosticLease?.()
          );
          let detached;
          let failure: { error: unknown } | undefined;
          try {
            detached = await this.lifecycle.run(actor.actorId, async () => {
              relocationDebug(
                'relay.lifecycle.enter',
                {
                  sessionId: context.stream.sessionId,
                  actorId: actor.actorId
                },
                this.options.diagnosticLease?.()
              );
              let failure: { error: unknown } | undefined;
              try {
                const route = await this.routes.route(actor.actorId);
                if (
                  route === undefined ||
                  route.context !== context ||
                  route.actor !== actor ||
                  route.bindingToken !== actor.bindingToken
                ) {
                  return false as const;
                }
                // The transport is already closed, so remove its exact route before
                // invoking application lifecycle code. A reconnect can then install
                // a successor while this best-effort notification is in flight.
                const binding =
                  context.stream instanceof ZLinkManagedStream
                    ? context.stream.actorBinding(actor.actorId)
                    : undefined;
                await this.routes.unbind(
                  actor.actorId,
                  context,
                  actor.bindingToken,
                  ZLinkActorSessionBindingTermination.PhysicalDisconnect
                );
                if (binding !== undefined && context.stream instanceof ZLinkManagedStream) {
                  context.stream.releaseDisconnectedActor(actor.actorId, binding);
                }
                return { binding, authorityFence: route.authorityFence };
              } catch (error) {
                failure = { error };
                throw error;
              } finally {
                if (isRelocationDebugEnabled())
                  relocationDebugTerminal(
                    'relay.lifecycle.exit',
                    { sessionId: context.stream.sessionId, actorId: actor.actorId },
                    failure,
                    this.options.diagnosticLease?.()
                  );
              }
            });
          } catch (error) {
            failure = { error };
            throw error;
          } finally {
            if (isRelocationDebugEnabled())
              relocationDebugTerminal(
                'relay.lifecycle.terminal',
                { sessionId: context.stream.sessionId, actorId: actor.actorId },
                failure,
                this.options.diagnosticLease?.()
              );
          }
          if (detached === false) return;
          const controller = new AbortController();
          const timer = scheduleDeadline(() => controller.abort(), timeoutMs);
          try {
            relocationDebug(
              'relay.remoteDisconnect.start',
              {
                sessionId: context.stream.sessionId,
                actorId: actor.actorId,
                timeoutMs
              },
              this.options.diagnosticLease?.()
            );
            let failure: { error: unknown } | undefined;
            try {
              await Promise.race([
                this.options.notifyDisconnected?.(
                  actor,
                  controller.signal,
                  detached.binding,
                  detached.authorityFence,
                  this.options.shutdownSignal?.()
                ) ?? Promise.resolve(),
                new Promise<never>((_, reject) => {
                  controller.signal.addEventListener(
                    'abort',
                    () =>
                      reject(
                        new Error(
                          `Actor '${actor.actorId}' disconnect notification exceeded ${timeoutMs} ms.`
                        )
                      ),
                    { once: true }
                  );
                })
              ]);
            } catch (error) {
              failure = { error };
              throw error;
            } finally {
              if (isRelocationDebugEnabled())
                relocationDebugTerminal(
                  'relay.remoteDisconnect.terminal',
                  { sessionId: context.stream.sessionId, actorId: actor.actorId, timeoutMs },
                  failure,
                  this.options.diagnosticLease?.()
                );
            }
          } finally {
            timer.cancel();
          }
        })
      );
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
