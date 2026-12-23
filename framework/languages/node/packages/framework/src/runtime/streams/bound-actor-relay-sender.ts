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
  readonly notifyDisconnected?: (
    actor: ZLinkSessionActor,
    signal?: AbortSignal,
    binding?: ServiceStreamSessionBinding,
    authorityFence?: ZLinkActorSessionAuthorityFence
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
      let heldMessage: Message | undefined = encodeFrameworkPayloadMessage(
        payload,
        this.options.messageSerializers
      );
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
    const header = currentHeader ?? (await this.currentHeader(actor));
    const held = requestAdmission?.beginSubmission();
    if (held !== undefined) await held;
    const payloadMessage =
      acceptedPayload ?? encodeFrameworkPayloadMessage(payload, this.options.messageSerializers);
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

  async notifyDisconnected(actor: DefaultZLinkSessionActor, signal?: AbortSignal): Promise<void> {
    const detached = await this.lifecycle.run(actor.actorId, () => this.detach(actor));
    await this.finishDisconnect(actor, detached, signal);
  }

  /** Same as notifyDisconnected, for a caller that already runs in the Actor's lifecycle turn. */
  async notifyDisconnectedInTurn(actor: DefaultZLinkSessionActor): Promise<void> {
    await this.finishDisconnect(actor, await this.detach(actor));
  }

  /** Undoes every bind of a session that stays connected. Resolves when each one has settled. */
  async unbindSession(context: DefaultZLinkSessionContext): Promise<void> {
    await Promise.allSettled(
      [...context.boundActors].map((actor) =>
        this.withDisconnectDeadline(actor, (signal) => this.notifyDisconnected(actor, signal))
      )
    );
  }

  private async detach(actor: DefaultZLinkSessionActor) {
    await this.routes.requireCurrentToken(actor.actorId, actor.bindingToken);
    const route = await this.routes.requireRoute(actor.actorId);
    const binding =
      route.context.stream instanceof ZLinkManagedStream
        ? route.context.stream.actorBinding(actor.actorId)
        : undefined;
    await this.routes.unbind(actor.actorId, route.context, actor.bindingToken);
    return { route, binding };
  }

  private async withDisconnectDeadline(
    actor: DefaultZLinkSessionActor,
    operation: (signal: AbortSignal) => Promise<void>
  ): Promise<void> {
    const timeoutMs = this.options.actorBindTimeoutMs ?? DEFAULT_RELAY_ACTOR_BIND_TIMEOUT_MS;
    const controller = new AbortController();
    const timer = scheduleDeadline(() => controller.abort(), timeoutMs);
    try {
      await Promise.race([
        operation(controller.signal),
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
    } finally {
      timer.cancel();
    }
  }

  private async finishDisconnect(
    actor: DefaultZLinkSessionActor,
    detached: Awaited<ReturnType<ZLinkBoundActorRelaySender['detach']>>,
    signal?: AbortSignal
  ): Promise<void> {
    if (
      detached.route.bindingToken === actor.bindingToken &&
      detached.route.context.stream instanceof ZLinkManagedStream
    ) {
      await detached.route.context.stream.unbindActor(
        actor.actorId,
        this.options.actorBindTimeoutMs ?? DEFAULT_RELAY_ACTOR_BIND_TIMEOUT_MS,
        signal
      );
    }
    await this.options.notifyDisconnected?.(
      actor,
      signal,
      detached.binding,
      detached.route.authorityFence
    );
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
          relocationDebug(
            'relay.remoteDisconnect.start',
            {
              sessionId: context.stream.sessionId,
              actorId: actor.actorId,
              timeoutMs
            },
            this.options.diagnosticLease?.()
          );
          const { binding, authorityFence } = detached;
          failure = undefined;
          try {
            await this.withDisconnectDeadline(
              actor,
              (signal) =>
                this.options.notifyDisconnected?.(actor, signal, binding, authorityFence) ??
                Promise.resolve()
            );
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
