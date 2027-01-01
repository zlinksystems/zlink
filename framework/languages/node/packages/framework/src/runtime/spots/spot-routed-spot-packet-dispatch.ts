import { runSpotHandlerWithDeferredJoins } from '../actors/actor-join-deferred-scope';
import { runOutsideZLinkActorExecution } from '../actors/actor-execution-context';
import type {
  RoutingId,
  Type,
  ZLinkSpot,
  ZLinkSpotPacketHandler,
  ZLinkSpotRequestHandler
} from '../../contracts';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import type { ZLinkApplicationWorkClaim } from '../admission';
import { ZLinkMessageMetadataEmpty, zlinkMessageMetadata } from '../../contracts';
import { resolveMessageTypeForDecode } from '../../contracts/Common/HandlerMessageType';
import {
  ZLinkRuntimeDispatchErrorAction as ZLinkDispatchErrorAction,
  ZLinkRuntimeDispatchErrorReason as ZLinkDispatchErrorReason,
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import type { ZLinkDispatchErrorReporter } from '../channels';
import { ZLinkConfigurationException } from '../configuration';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import { resolveLifecycleHandler } from '../handlers/handler-instance-scope';
import type { ZLinkFlowContextValue } from '../diagnostics/flow-context';
import { expiredWhileHeld } from './held-request-deadline';
import { reportSpotPacketFailure } from './spot-packet-terminal';
import type { ZLinkSpotHandlerRegistration } from './spot-handler-registry';
import type { ZLinkSpotSerialTurnExecutor } from './spot-serial-turn-executor';
import type { ZLinkSerialWorkOptions } from '../execution/serial-execution-queue';
import {
  detachApplicationJobPermit,
  releaseApplicationJobPermitBeforeHandler
} from '../application-jobs/application-job-queue-scope';

interface ZLinkRoutedSpotPacketActivation {
  readonly objectGeneration?: bigint;
  readonly meshName?: string;
  readonly spotId: RoutingId;
  readonly spot: ZLinkSpot;
  readonly serial: ZLinkSpotSerialTurnExecutor;
  readonly handlers: {
    snapshot(): readonly ZLinkSpotHandlerRegistration[];
  };
}

interface ZLinkRoutedSpotPacketDispatchOptions {
  readonly admission?: import('../admission').ZLinkRuntimeAdmissionGate;
  readonly resolveActivation: (spotId: RoutingId) => ZLinkRoutedSpotPacketActivation | undefined;
  readonly claimApplicationWork?: (meshName: string, queued: boolean) => ZLinkApplicationWorkClaim;
  readonly providerResolver?: ZLinkProviderResolver;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
}

interface ZLinkRoutedSpotPacketContext {
  readonly queued?: boolean;
  readonly channelName: string;
  readonly onAdmitted?: () => void;
  readonly contentType?: string;
  readonly correlationId?: string;
  readonly inboundFlow?: ZLinkFlowContextValue;
  readonly sourceRid?: string;
  readonly metadata?: ReadonlyMap<string, string> | Readonly<Record<string, string>>;
  readonly workOptions?: ZLinkSerialWorkOptions;
  readonly admissionTimeoutMs?: number;
  readonly signal?: AbortSignal;
  readonly relocationAdmission?: import('../foundation/service-stateful-runtime').ServiceSpotTargetAdmission;
  readonly requestDeadline?: number;
  /** Wait until a recovered activation has actually entered its first handler. */
  readonly awaitFirstHandlerTurn?: boolean;
  readonly onOneWayError?: (error: unknown) => void;
  /** Retains the caller's Instance address intent through an incarnation boundary. */
  readonly activationRecord?: import('../foundation/service-runtime-contracts').ReceiveRecord;
}

export class ZLinkRoutedSpotPacketDispatch {
  constructor(private readonly options: ZLinkRoutedSpotPacketDispatchOptions) {}

  async send(
    spotId: RoutingId,
    packetName: string | undefined,
    message: unknown,
    context: ZLinkRoutedSpotPacketContext
  ): Promise<void> {
    await this.dispatch(spotId, packetName, () => message, context);
  }

  async sendEncoded(
    spotId: RoutingId,
    packetName: string | undefined,
    decodePayload: (messageType?: Type) => unknown,
    context: ZLinkRoutedSpotPacketContext
  ): Promise<void> {
    await this.dispatch(spotId, packetName, decodePayload, context);
  }

  request<TReply>(
    spotId: RoutingId,
    packetName: string | undefined,
    request: unknown,
    context: ZLinkRoutedSpotPacketContext
  ): Promise<TReply> {
    return this.requestEncoded<TReply>(spotId, packetName, () => request, context);
  }

  requestEncoded<TReply, TPrepared = TReply>(
    spotId: RoutingId,
    packetName: string | undefined,
    decodePayload: (messageType?: Type) => unknown,
    context: ZLinkRoutedSpotPacketContext,
    prepareReply?: (response: TReply) => TPrepared,
    sendReply?: (reply: TPrepared) => void
  ): Promise<TPrepared> {
    // The serial turn retains the application claim through any shared-gate
    // completion. The caller only waits for submission of the encoded reply.
    return new Promise<TPrepared>((resolve, reject) => {
      void this.dispatch(
        spotId,
        packetName,
        decodePayload,
        context,
        (reply) => {
          sendReply?.(reply as TPrepared);
          resolve(reply as TPrepared);
        },
        prepareReply as ((response: unknown) => unknown) | undefined
      ).catch(reject);
    });
  }

  private async dispatch(
    spotId: RoutingId,
    packetName: string | undefined,
    decodePayload: (messageType?: Type) => unknown,
    context: ZLinkRoutedSpotPacketContext,
    sendReply?: (reply: unknown) => void,
    prepareReply?: (response: unknown) => unknown
  ): Promise<void> {
    const returnResponse = sendReply !== undefined;
    const receivedAt = new Date();
    const activation =
      context.relocationAdmission?.activation ?? this.options.resolveActivation(spotId);
    if (activation === undefined) {
      this.reportMissing(spotId, packetName, context, returnResponse);
      if (!returnResponse) {
        return undefined;
      }
      throw new ZLinkConfigurationException(`Spot '${spotId}' is not active.`);
    }

    const registrations = activation.handlers
      .snapshot()
      .filter(
        (registration) =>
          registration.kind === 'packet' &&
          (registration.packetName ?? registration.handlerType.name) === (packetName ?? '')
      );
    if (registrations.length === 0) {
      this.reportMissing(spotId, packetName, context, returnResponse);
      if (!returnResponse) {
        return undefined;
      }
      throw new ZLinkConfigurationException(`SPOT route handler not found: ${packetName}`);
    }

    let detached = false;
    let resolveFirstHandlerTurn: (() => void) | undefined;
    let rejectFirstHandlerTurn: ((error: unknown) => void) | undefined;
    const firstHandlerTurn =
      context.awaitFirstHandlerTurn === true
        ? new Promise<void>((resolve, reject) => {
            resolveFirstHandlerTurn = resolve;
            rejectFirstHandlerTurn = reject;
          })
        : undefined;
    void firstHandlerTurn?.catch(() => undefined);
    const applicationClaim =
      activation.meshName === undefined
        ? undefined
        : this.options.claimApplicationWork?.(activation.meshName, context.queued === true);
    const originalRecord = context.activationRecord?.activationRecord;
    const instanceIntent =
      context.relocationAdmission === undefined &&
      (originalRecord?.activation === 'missing' ||
        (originalRecord?.activation === 'ready' && originalRecord.instanceIntent));
    const runHandler = (failure?: unknown) =>
      runOutsideZLinkActorExecution(async () => {
        try {
          if (failure !== undefined) throw failure;
          const current = this.options.resolveActivation(spotId);
          if (
            current === undefined ||
            (!instanceIntent &&
              (current !== activation ||
                (originalRecord?.activation === 'ready' &&
                  originalRecord.route.objectGeneration !== current.objectGeneration)))
          ) {
            throw createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.RequestTargetNotFound,
              `Spot '${String(spotId)}' is not active.`
            );
          }
          if (
            (context.activationRecord?.activationRecord !== undefined &&
              context.activationRecord.deadlineUnixMs !== undefined &&
              context.activationRecord.deadlineUnixMs < BigInt(Date.now())) ||
            (returnResponse && expiredWhileHeld(context.requestDeadline, this.options.admission))
          ) {
            throw createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
              `Spot '${String(spotId)}' request deadline has expired.`
            );
          }
          const currentRegistrations =
            current === activation
              ? registrations
              : current.handlers
                  .snapshot()
                  .filter(
                    (registration) =>
                      registration.kind === 'packet' &&
                      (registration.packetName ?? registration.handlerType.name) ===
                        (packetName ?? '')
                  );
          if (returnResponse && currentRegistrations.length === 0) {
            throw new ZLinkConfigurationException(`SPOT route handler not found: ${packetName}`);
          }
          // Decode only after the Spot has acquired both application admission
          // and its execution authority.
          const payload = decodePayload(
            resolveMessageTypeForDecode(currentRegistrations[0]?.messageType)
          );
          const handlerContext = {
            channelName: context.channelName,
            contentType: context.contentType,
            packetName: packetName!,
            correlationId: context.correlationId,
            metadata:
              context.metadata === undefined
                ? ZLinkMessageMetadataEmpty
                : zlinkMessageMetadata(context.metadata),
            receivedAt
          };
          for (const [index, registration] of currentRegistrations.entries()) {
            const handler = await resolveLifecycleHandler(
              current.spot,
              registration.handlerType as Type<
                | ZLinkSpotPacketHandler<ZLinkSpot, unknown>
                | ZLinkSpotRequestHandler<ZLinkSpot, unknown, unknown>
              >,
              this.options.providerResolver
            );
            current.serial.currentTurn?.ensureExecutionAllowed();
            resolveFirstHandlerTurn?.();
            resolveFirstHandlerTurn = undefined;
            releaseApplicationJobPermitBeforeHandler();
            const reply = index === currentRegistrations.length - 1 ? sendReply : undefined;
            let prepared: unknown;
            await runSpotHandlerWithDeferredJoins(
              current.spot,
              () => handler.handle(current.spot, payload, handlerContext),
              (result) => {
                if (reply !== undefined) {
                  prepared = prepareReply === undefined ? result : prepareReply(result);
                }
              },
              () => reply?.(prepared)
            );
          }
        } catch (error) {
          rejectFirstHandlerTurn?.(error);
          throw error;
        }
      });
    try {
      if (!returnResponse && context.relocationAdmission === undefined) {
        detached = true;
        const detachedApplicationPermit = detachApplicationJobPermit();
        // A discarded turn ends before its handler owns the work (Location runtime §5).
        let started = false;
        const execute = async (failure?: unknown) => {
          started = true;
          try {
            await runHandler(failure);
          } finally {
            detachedApplicationPermit?.releaseAfterInternalProcessing();
            applicationClaim?.close();
          }
        };
        try {
          await runOutsideZLinkActorExecution(() =>
            activation.serial.postOneWay(
              execute,
              (error) => {
                if (!started) {
                  detachedApplicationPermit?.releaseAfterInternalProcessing();
                  applicationClaim?.close();
                  rejectFirstHandlerTurn?.(error);
                }
                if (context.onOneWayError === undefined) {
                  this.reportFailure(spotId, packetName, context, false, error);
                } else if (resolveFirstHandlerTurn === undefined) {
                  context.onOneWayError(error);
                }
              },
              context.workOptions,
              { signal: context.signal },
              instanceIntent ? execute : undefined
            )
          );
        } catch (error) {
          detached = false;
          detachedApplicationPermit?.releaseAfterInternalProcessing();
          rejectFirstHandlerTurn?.(error);
          throw error;
        }
        await firstHandlerTurn;
      } else {
        if (activation.serial.isCurrentTurn) {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.InvalidOperation,
            `Spot '${spotId}' cannot await a request to its current serial turn.`
          );
        }
        const workOptions = { ...context.workOptions, onAdmitted: context.onAdmitted };
        await runOutsideZLinkActorExecution(() =>
          context.relocationAdmission === undefined
            ? activation.serial.execute(
                runHandler,
                workOptions,
                instanceIntent ? runHandler : undefined
              )
            : activation.serial.executeRelocationRequest(
                runHandler,
                workOptions,
                context.relocationAdmission
              )
        );
      }
    } catch (error) {
      if (
        context.activationRecord?.activationRecord === undefined &&
        (context.relocationAdmission === undefined || (await context.relocationAdmission.confirmed))
      )
        this.reportFailure(spotId, packetName, context, returnResponse, error);
      throw error;
    } finally {
      if (!detached) applicationClaim?.close();
    }
  }

  private reportFailure(
    spotId: RoutingId,
    packetName: string | undefined,
    context: ZLinkRoutedSpotPacketContext,
    returnResponse: boolean,
    error: unknown
  ): void {
    reportSpotPacketFailure(
      this.options.dispatchErrors,
      {
        surface:
          context.activationRecord?.activationRecord?.kind === 'instanceSpot'
            ? ZLinkDispatchErrorSurface.InstanceSpot
            : ZLinkDispatchErrorSurface.SpotRoute,
        messageKind: returnResponse
          ? ZLinkDispatchMessageKind.Request
          : ZLinkDispatchMessageKind.Send,
        action: returnResponse
          ? ZLinkDispatchErrorAction.FailCaller
          : ZLinkDispatchErrorAction.Drop,
        packetName,
        channelName: context.channelName,
        spotId: String(spotId),
        sourceRid: context.sourceRid,
        correlationId: context.correlationId,
        flowId: context.inboundFlow?.flowId,
        flowOrigin: context.inboundFlow?.flowOrigin
      },
      error
    );
  }

  private reportMissing(
    spotId: RoutingId,
    packetName: string | undefined,
    context: ZLinkRoutedSpotPacketContext,
    returnResponse: boolean
  ): void {
    if (context.activationRecord?.activationRecord !== undefined) {
      if (!returnResponse && context.onOneWayError !== undefined)
        context.onOneWayError(
          createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.HandlerNotFound,
            `SPOT route handler not found: ${packetName}`
          )
        );
      return;
    }
    this.options.dispatchErrors?.report({
      surface: ZLinkDispatchErrorSurface.SpotRoute,
      messageKind: returnResponse
        ? ZLinkDispatchMessageKind.Request
        : ZLinkDispatchMessageKind.Send,
      reason: ZLinkDispatchErrorReason.HandlerMissing,
      action: returnResponse ? ZLinkDispatchErrorAction.FailCaller : ZLinkDispatchErrorAction.Drop,
      packetName,
      channelName: context.channelName,
      spotId: String(spotId)
    });
  }
}
