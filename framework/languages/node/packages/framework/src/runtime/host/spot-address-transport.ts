import { requireCallerAssignableSpotId } from '../spots/caller-spot-id';
import { waitForAuthorityChange } from '../locations/authority-observation';
import { RequestRuntime } from '../foundation/request-runtime';
import type { PendingOperation } from '../foundation/operation-registry';
import { waitRequestReply } from '../messaging/request-deadline';
import { mapZLinkRequestReply } from '../messaging/request-result';
import type { ServiceInstanceColdActivationTarget } from '../foundation/service-stateful-wire-codec';
import { ZLinkFrameworkException, ZLinkSpotKind, type RoutingId } from '../../contracts';
import {
  ZLinkRuntimeDispatchErrorAction as ZLinkDispatchErrorAction,
  ZLinkRuntimeDispatchErrorReason as ZLinkDispatchErrorReason,
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind,
  ZLinkRuntimeMessageFlowOutcome as ZLinkMessageFlowOutcome
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import { awaitWithAbort, isAbortError, NORMAL_COMPLETION } from '../abort';
import type { ZLinkRequestSourceResolver } from '../locations/request-source-resolver';
import type { ZLinkBackendMeshNode } from '../backend/contracts';
import {
  closeMeshCompletion,
  type ZLinkMeshCompletionTable
} from '../backend/mesh-completion-table';
import {
  RequestResult,
  isZLinkBackendResultError,
  type ZLinkBackendMessageLike as MessageLike
} from '../backend/runtime-values';
import type { ZLinkDispatchErrorReporter } from '../channels';
import {
  ZLinkChannelMessageKind,
  decodeChannelReply,
  encodeChannelEnvelopePartsAtDeadline,
  newChannelCorrelationId,
  type ZLinkChannelEnvelopeCodecRegistry
} from '../channels/channel-envelope';
import { flowIfEnabled } from '../diagnostics';
import { dispatchErrorDetails } from '../diagnostics/dispatch-error-details';
import { runWithOutboundFlow } from '../diagnostics/flow-context';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException,
  internalFrameworkErrorKind,
  internalFrameworkErrorKindFromWireReply,
  isCanonicalWireReplyTerminal
} from '../framework-errors-internal';
import { resolveFrameworkPacketName } from '../messaging/packet-name';
import {
  ZLinkSubmitStatus,
  classifySubmitResult,
  type ZLinkSubmitResult
} from '../messaging/submission-result';
import type {
  ZLinkSpotAddressCallOptions,
  ZLinkSpotAddressTransport,
  ZLinkSpotRoutedSendOptions,
  ZLinkSpotRoutedTransport
} from '../spots/spot-outbound';
import type {
  ZLinkSpotRouteResolver,
  ZLinkSpotRouteTarget,
  ZLinkInstanceReactivationRoute
} from '../spots/spot-routing-internal';

export interface ZLinkHostSpotAddressTransportOptions {
  readonly requests?: RequestRuntime;
  readonly resolver: () => ZLinkSpotRouteResolver | undefined;
  readonly requestSources?: () => ZLinkRequestSourceResolver | undefined;
  readonly shutdownSignal?: () => AbortSignal | undefined;
  readonly routed: ZLinkSpotRoutedTransport;
  readonly meshNames: () => readonly string[];
  readonly meshNode: (meshName: string) => ZLinkBackendMeshNode | undefined;
  readonly completions: (meshName: string) => ZLinkMeshCompletionTable | undefined;
  readonly codecs?: ZLinkChannelEnvelopeCodecRegistry;
  readonly defaultRequestTimeoutMs: number;
  readonly dispatchErrors?: ZLinkDispatchErrorReporter;
}

import { placementRefusal, ZLinkPlacementExclusions } from '../locations/placement-exclusions';
import { hasObjectClientCapability, selectObjectMesh } from './object-mesh-selection';

export { hasObjectClientCapability };

type MissingTarget = {
  readonly meshName: string;
  readonly node: ZLinkBackendMeshNode;
  readonly target: ServiceInstanceColdActivationTarget;
};

/** A confirmed placement refusal carries the run chosen by this request. */
class PlacementRefused {
  constructor(
    readonly target: ServiceInstanceColdActivationTarget,
    readonly failure: ZLinkFrameworkException
  ) {}
}

type MissingTargetSelection =
  | ({ readonly kind: 'selected' } & MissingTarget)
  | { readonly kind: 'unsupported' }
  | { readonly kind: 'capacity' }
  | { readonly kind: 'unavailable' };

/** Owns global Spot authority lookup and Missing Instance placement. */
export class ZLinkHostSpotAddressTransport implements ZLinkSpotAddressTransport {
  private readonly requests: RequestRuntime;
  constructor(private readonly options: ZLinkHostSpotAddressTransportOptions) {
    this.requests = options.requests ?? new RequestRuntime();
  }

  sendToSpotAddress(
    spotId: RoutingId,
    message: unknown,
    call: Omit<ZLinkSpotAddressCallOptions, 'timeoutMs' | 'signal'>
  ): Promise<ZLinkSubmitResult> {
    // Call-scoped flow (spec 27 §4): the envelope encoders and the
    // traceInstanceAddress points share one ambient flow that does not
    // outlive this call.
    return runWithOutboundFlow(
      this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true,
      () => this.sendToSpotAddressScoped(spotId, message, call)
    );
  }

  private async sendToSpotAddressScoped(
    spotId: RoutingId,
    message: unknown,
    call: Omit<ZLinkSpotAddressCallOptions, 'timeoutMs' | 'signal'>
  ): Promise<ZLinkSubmitResult> {
    const activationDeadlineUnixMs = BigInt(
      Math.round(Date.now() + this.options.defaultRequestTimeoutMs)
    );
    const routeShutdown = this.options.shutdownSignal?.();
    let resolution: ZLinkSpotRouteTarget | ZLinkInstanceReactivationRoute | undefined;
    try {
      resolution = await this.resolveExisting(spotId, routeShutdown, call);
    } catch (error) {
      if (routeShutdown?.aborted === true && isAbortError(error)) {
        return { status: ZLinkSubmitStatus.Shutdown };
      }
      throw error;
    }
    const existing = resolution !== undefined && !('kind' in resolution) ? resolution : undefined;
    if (resolution !== undefined && 'kind' in resolution)
      call = this.reactivationCall(resolution, call);
    if (existing !== undefined) {
      this.validateExisting(existing, call);
      const routedCall: ZLinkSpotRoutedSendOptions = {
        instanceSpot: call.instanceSpot,
        metadata: call.metadata
      };
      try {
        const result = await this.options.routed.sendToSpot(existing, message, routedCall);
        if (result.status === ZLinkSubmitStatus.Submitted) {
          this.traceInstanceAddress(
            ZLinkMessageFlowOutcome.Sent,
            ZLinkDispatchMessageKind.Send,
            spotId,
            message,
            existing.routerChannelId,
            existing.stableType,
            existing.targetNodeRid
          );
        } else {
          this.traceInstanceAddress(
            submitResultFlowOutcome(result.status),
            ZLinkDispatchMessageKind.Send,
            spotId,
            message,
            existing.routerChannelId,
            existing.stableType,
            existing.targetNodeRid,
            submitResultReason(result.status)
          );
        }
        if (
          result.status === ZLinkSubmitStatus.TargetNotFound ||
          result.status === ZLinkSubmitStatus.RouteNotConnected
        ) {
          this.options.resolver()?.invalidate?.(spotId);
        }
        return result;
      } catch (error) {
        if (routedCall.payloadEncodeFailed === true) throw error;
        if (isSpotRouteRefreshError(error)) {
          this.options.resolver()?.invalidate?.(spotId);
        }
        const reason = addressedInstanceErrorReason(error);
        this.traceInstanceAddress(
          reason === ZLinkDispatchErrorReason.Backpressure
            ? ZLinkMessageFlowOutcome.Backpressured
            : ZLinkMessageFlowOutcome.Dropped,
          ZLinkDispatchMessageKind.Send,
          spotId,
          message,
          existing.routerChannelId,
          existing.stableType,
          existing.targetNodeRid,
          reason,
          error
        );
        throw error;
      }
    }
    if (!call.instanceSpot) {
      return { status: ZLinkSubmitStatus.TargetNotFound };
    }
    const shutdown = this.options.shutdownSignal?.();
    let selected: MissingTargetSelection;
    try {
      selected = await this.selectMissingTarget(spotId, call, resolution, shutdown);
    } catch (error) {
      if (shutdown?.aborted === true && isAbortError(error)) {
        return { status: ZLinkSubmitStatus.Shutdown };
      }
      throw error;
    }
    if (selected.kind === 'unsupported') {
      this.traceInstanceAddress(
        ZLinkMessageFlowOutcome.Dropped,
        ZLinkDispatchMessageKind.Send,
        spotId,
        message,
        call.initialMeshName,
        call.instanceSpotType,
        undefined,
        ZLinkDispatchErrorReason.StaleTarget
      );
      return { status: ZLinkSubmitStatus.TargetNotFound };
    }
    if (selected.kind === 'capacity') {
      const error = missingInstancePlacementCapacity(spotId, call.instanceSpotType);
      this.traceInstanceAddress(
        ZLinkMessageFlowOutcome.Backpressured,
        ZLinkDispatchMessageKind.Send,
        spotId,
        message,
        call.initialMeshName,
        call.instanceSpotType,
        undefined,
        ZLinkDispatchErrorReason.Backpressure
      );
      throw error;
    }
    if (selected.kind === 'unavailable') {
      this.traceInstanceAddress(
        ZLinkMessageFlowOutcome.Dropped,
        ZLinkDispatchMessageKind.Send,
        spotId,
        message,
        call.initialMeshName,
        call.instanceSpotType,
        undefined,
        ZLinkDispatchErrorReason.StaleTarget
      );
      return { status: ZLinkSubmitStatus.RouteNotConnected };
    }
    const encoded = this.encode(ZLinkChannelMessageKind.Command, selected.target, message);
    const sourceSpotId =
      call.sourceSpot === undefined ? undefined : String(call.sourceSpot.routingId);
    try {
      const mapped = classifySubmitResult(
        await selected.node.sendToMissingInstanceSpot(
          selected.target,
          encoded,
          activationDeadlineUnixMs,
          sourceSpotId,
          call.metadata
        ),
        'Instance Spot submission'
      );
      this.traceInstanceAddress(
        submitResultFlowOutcome(mapped.status),
        ZLinkDispatchMessageKind.Send,
        spotId,
        message,
        selected.meshName,
        selected.target.stableType,
        selected.target.targetNodeRid,
        mapped.status === ZLinkSubmitStatus.Submitted
          ? undefined
          : submitResultReason(mapped.status)
      );
      return mapped;
    } catch (error) {
      this.traceInstanceAddress(
        ZLinkMessageFlowOutcome.Dropped,
        ZLinkDispatchMessageKind.Send,
        spotId,
        message,
        selected.meshName,
        selected.target.stableType,
        selected.target.targetNodeRid,
        addressedInstanceErrorReason(error),
        error
      );
      throw error;
    }
  }

  requestToSpotAddress<TReply = unknown>(
    spotId: RoutingId,
    request: unknown,
    call: ZLinkSpotAddressCallOptions<TReply>
  ): Promise<TReply> {
    return runWithOutboundFlow(
      this.options.dispatchErrors?.flow.flowCreationEnabled() ?? true,
      () => this.requestToSpotAddressScoped(spotId, request, call)
    );
  }

  private async requestToSpotAddressScoped<TReply = unknown>(
    spotId: RoutingId,
    request: unknown,
    call: ZLinkSpotAddressCallOptions<TReply>
  ): Promise<TReply> {
    const timeoutMs = call.timeoutMs ?? this.options.defaultRequestTimeoutMs;
    return this.requests.request(timeoutMs, call.signal, async (requestOperation) => {
      const deadline = createSpotAddressDeadline(requestOperation, call.signal);
      let refused: ZLinkPlacementExclusions | undefined;
      let lastRefusal: ZLinkFrameworkException | undefined;
      try {
        for (;;) {
          deadline.requireRemaining();
          const resolution = await waitRequestReply(
            this.resolveExisting(spotId, deadline.signal, call),
            'Spot address resolve',
            requestOperation,
            () => deadline.close()
          );
          const existing =
            resolution !== undefined && !('kind' in resolution) ? resolution : undefined;
          if (resolution !== undefined && 'kind' in resolution)
            call = this.reactivationCall(resolution, call);
          deadline.requireRemaining();
          if (existing === undefined && !call.instanceSpot) {
            throw createInternalFrameworkException(
              ZLinkFrameworkInternalErrorKind.RequestTargetNotFound,
              `Spot '${String(spotId)}' has no Ready authority.`
            );
          }
          try {
            if (existing === undefined) {
              return await this.requestToMissingInstance(
                spotId,
                request,
                call,
                deadline,
                resolution,
                refused,
                lastRefusal
              );
            }
            this.validateExisting(existing, call);
            return await this.requestToExistingSpot(spotId, request, call, existing, deadline);
          } catch (error) {
            if (error instanceof PlacementRefused) {
              refused ??= new ZLinkPlacementExclusions();
              refused.excludeNode({
                nodeRid: error.target.targetNodeRid as RoutingId,
                nodeGeneration: error.target.targetNodeGeneration
              });
              lastRefusal = error.failure;
              this.options.resolver()?.invalidate?.(spotId);
              continue;
            }
            if (
              (existing !== undefined || isPreAdmissionStaleRoute(error)) &&
              isSpotRouteRefreshError(error)
            ) {
              this.options.resolver()?.invalidate?.(spotId);
            }
            // §9 keeps admission-before-stale-route handling in this logical request.
            if (call.instanceSpot && isPreAdmissionStaleRoute(error)) {
              await waitRequestReply(
                waitForAuthorityChange(deadline.signal),
                'Instance Spot authority observation',
                deadline.operation,
                () => deadline.close()
              );
              continue;
            }
            if (existing !== undefined && requestOperation.payloadEncodeFailed !== true) {
              this.reportInstanceRequestError(
                spotId,
                request,
                error,
                existing.routerChannelId,
                existing.targetNodeRid,
                existing.stableType,
                addressedInstanceErrorReason(error)
              );
            }
            throw error;
          }
        }
      } catch (error) {
        if (
          error instanceof ZLinkFrameworkException &&
          internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.DeadlineExceeded
        ) {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
            `Spot request for '${String(spotId)}' exceeded its end-to-end deadline.`,
            true,
            error
          );
        }
        throw error;
      } finally {
        deadline.close();
      }
    });
  }

  private async requestToExistingSpot<TReply>(
    spotId: RoutingId,
    request: unknown,
    call: ZLinkSpotAddressCallOptions<TReply>,
    existing: ZLinkSpotRouteTarget,
    deadline: ZLinkSpotAddressDeadline
  ): Promise<TReply> {
    // The address request owns the terminal entry. Observe the wire stage so
    // a pre-admission refusal can reach the authority decision in §9.
    const stage = new Promise<TReply>((resolve, reject) => {
      const result = this.options.routed.requestToSpot<TReply>(
        existing,
        request,
        {
          instanceSpot: call.instanceSpot,
          replyType: call.replyType,
          timeoutMs: deadline.requireRemaining(),
          deadlineMs: deadline.deadlineMs,
          signal: deadline.signal,
          metadata: call.metadata,
          onAdmitted: call.onAdmitted,
          correlationId: deadline.correlationId,
          requestOperation: deadline.operation
        },
        {
          operationCompleted: (_id, value) => resolve(value as TReply),
          operationFailed: (_id, error) => reject(error)
        }
      );
      if (result.operation === undefined) void mapZLinkRequestReply(result).then(resolve, reject);
    });
    // The payload is encoded before requestToSpot returns. One that could not
    // be encoded never reached the `sent` boundary.
    if (deadline.operation.payloadEncodeFailed !== true) {
      this.traceInstanceAddress(
        ZLinkMessageFlowOutcome.Sent,
        ZLinkDispatchMessageKind.Request,
        spotId,
        request,
        existing.routerChannelId,
        existing.stableType,
        existing.targetNodeRid
      );
    }
    const reply = await waitRequestReply(stage, 'Spot request', deadline.operation);
    this.traceInstanceAddress(
      ZLinkMessageFlowOutcome.ReplyReceived,
      ZLinkDispatchMessageKind.Request,
      spotId,
      request,
      existing.routerChannelId,
      existing.stableType,
      existing.targetNodeRid
    );
    return reply;
  }

  private async requestToMissingInstance<TReply>(
    spotId: RoutingId,
    request: unknown,
    call: ZLinkSpotAddressCallOptions<TReply>,
    deadline: ZLinkSpotAddressDeadline,
    current: ZLinkSpotRouteTarget | ZLinkInstanceReactivationRoute | undefined,
    refused: ZLinkPlacementExclusions | undefined,
    lastRefusal: ZLinkFrameworkException | undefined
  ): Promise<TReply> {
    const selected = await waitRequestReply(
      this.selectMissingTarget(spotId, call, current, deadline.signal, refused),
      'Instance Spot placement',
      deadline.operation,
      () => deadline.close()
    );
    if (selected.kind !== 'selected' && lastRefusal !== undefined) throw lastRefusal;
    if (selected.kind === 'capacity') {
      const error = missingInstancePlacementCapacity(spotId, call.instanceSpotType);
      this.reportInstanceRequestError(
        spotId,
        request,
        error,
        call.initialMeshName,
        undefined,
        call.instanceSpotType,
        ZLinkDispatchErrorReason.Backpressure
      );
      throw error;
    }
    if (selected.kind === 'unsupported') {
      const error = createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.RequestTargetNotFound,
        `No eligible Instance Spot target serves '${String(spotId)}'.`
      );
      this.reportInstanceRequestError(
        spotId,
        request,
        error,
        call.initialMeshName,
        undefined,
        call.instanceSpotType,
        ZLinkDispatchErrorReason.StaleTarget
      );
      throw error;
    }
    if (selected.kind === 'unavailable') {
      const error = missingInstancePlacementUnavailable(spotId, call.instanceSpotType);
      this.reportInstanceRequestError(
        spotId,
        request,
        error,
        call.initialMeshName,
        undefined,
        call.instanceSpotType,
        ZLinkDispatchErrorReason.StaleTarget
      );
      throw error;
    }
    const deadlineUnixMs = BigInt(deadline.deadlineUnixMs);
    const packetName = resolveFrameworkPacketName(request, undefined, 'Channel');
    const encoded = this.encode(
      ZLinkChannelMessageKind.Request,
      selected.target,
      request,
      deadline.deadlineUnixMs,
      deadline.correlationId
    );
    deadline.requireRemaining();
    const table = this.options.completions(selected.meshName);
    if (table === undefined)
      throw new Error(`MeshNode '${selected.meshName}' completion table is not started.`);
    try {
      const completionPromise = table.submit(
        () =>
          selected.node.requestToMissingInstanceSpot(
            selected.target,
            encoded,
            deadlineUnixMs,
            call.sourceSpot === undefined ? undefined : String(call.sourceSpot.routingId),
            call.metadata,
            call.onAdmitted,
            deadline.operation
          ),
        deadline.signal,
        deadline.operation
      );
      this.traceInstanceAddress(
        ZLinkMessageFlowOutcome.Sent,
        ZLinkDispatchMessageKind.Request,
        spotId,
        request,
        selected.meshName,
        selected.target.stableType,
        selected.target.targetNodeRid
      );
      const completion = await completionPromise;
      try {
        if (completion.terminalResult !== 0 || completion.failureCode !== 0) {
          const error = missingInstanceRequestFailure(
            completion.terminalResult,
            completion.failureCode,
            completion.cause
          );
          if (
            completion.cause === undefined &&
            placementRefusal(
              internalFrameworkErrorKindFromWireReply(
                completion.terminalResult,
                completion.failureCode
              )
            ) === 'exclude'
          ) {
            throw new PlacementRefused(selected.target, error);
          }
          throw error;
        }
        const reply = decodeChannelReply<TReply>(
          completion.parts,
          this.options.codecs,
          call.replyType,
          packetName
        );
        this.traceInstanceAddress(
          ZLinkMessageFlowOutcome.ReplyReceived,
          ZLinkDispatchMessageKind.Request,
          spotId,
          request,
          selected.meshName,
          selected.target.stableType,
          selected.target.targetNodeRid
        );
        return reply;
      } finally {
        closeMeshCompletion(completion);
      }
    } catch (error) {
      if (!(error instanceof PlacementRefused) && !isPreAdmissionStaleRoute(error)) {
        this.reportInstanceRequestError(
          spotId,
          request,
          error,
          selected.meshName,
          selected.target.targetNodeRid,
          selected.target.stableType,
          addressedInstanceErrorReason(error)
        );
      }
      throw error;
    }
  }

  private reportInstanceRequestError(
    spotId: RoutingId,
    request: unknown,
    error: unknown,
    meshName: string | undefined,
    targetRid: string | undefined,
    instanceSpotType: string | undefined,
    reason: ZLinkDispatchErrorReason
  ): void {
    if (this.options.dispatchErrors?.captureEnabled() !== true) return;
    this.options.dispatchErrors.report({
      surface: ZLinkDispatchErrorSurface.InstanceSpot,
      messageKind: ZLinkDispatchMessageKind.Request,
      packetName: resolveFrameworkPacketName(request, undefined, 'Channel'),
      meshName,
      targetRid,
      spotId: String(spotId),
      instanceSpotType,
      reason,
      action: ZLinkDispatchErrorAction.FailCaller,
      error
    });
  }

  private traceInstanceAddress(
    outcome: ZLinkMessageFlowOutcome,
    messageKind: ZLinkDispatchMessageKind,
    spotId: RoutingId,
    message: unknown,
    meshName: string | undefined,
    instanceSpotType: string | undefined,
    targetRid: string | undefined,
    errorReason?: ZLinkDispatchErrorReason,
    error?: unknown
  ): void {
    const flow = flowIfEnabled(this.options.dispatchErrors?.flow, outcome);
    if (flow === undefined) return;
    flow.trace({
      outcome,
      surface: ZLinkDispatchErrorSurface.InstanceSpot,
      messageKind,
      packetName: resolveFrameworkPacketName(message, undefined, 'Channel'),
      meshName,
      targetRid,
      spotId: String(spotId),
      instanceSpotType,
      errorReason,
      ...dispatchErrorDetails(error)
    });
  }

  private async resolveExisting(
    spotId: RoutingId,
    signal?: AbortSignal,
    call?: ZLinkSpotAddressCallOptions
  ): Promise<ZLinkSpotRouteTarget | ZLinkInstanceReactivationRoute | undefined> {
    if (call?.instanceSpot === true) requireCallerAssignableSpotId(String(spotId));
    const resolver = this.options.resolver();
    if (resolver === undefined) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.ObjectClientNotConfigured,
        'Global Spot address resolution requires a Location Store.'
      );
    }
    try {
      return await awaitWithAbort(
        call?.instanceSpot === true
          ? resolver.resolve(spotId, signal, true)
          : resolver.resolve(spotId, signal),
        signal
      );
    } catch (error) {
      if (
        error instanceof ZLinkFrameworkException &&
        internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.SpotRouteNotFound
      ) {
        return undefined;
      }
      throw error;
    }
  }

  private reactivationCall<TCall extends ZLinkSpotAddressCallOptions>(
    route: ZLinkInstanceReactivationRoute,
    call: TCall
  ): TCall {
    this.validateExisting(route, call);
    return { ...call, initialMeshName: route.meshName, instanceSpotType: route.stableType };
  }

  private async selectMissingTarget(
    spotId: RoutingId,
    call: ZLinkSpotAddressCallOptions,
    current: ZLinkSpotRouteTarget | ZLinkInstanceReactivationRoute | undefined,
    signal?: AbortSignal,
    refused?: ZLinkPlacementExclusions
  ): Promise<MissingTargetSelection> {
    const meshNames = [selectObjectMesh(call.initialMeshName, this.options.meshNames())];
    const requestSources = this.options.requestSources?.();
    if (requestSources !== undefined) {
      const meshName = meshNames[0]!;
      const node = this.options.meshNode(meshName);
      if (node === undefined) return { kind: 'unavailable' };
      const placement = await requestSources.selectInstancePlacement(
        meshName,
        call.instanceSpotType,
        node,
        signal,
        current !== undefined && 'kind' in current ? current.allocation : undefined,
        refused
      );
      if (placement.kind !== 'selected') {
        return placement.kind === 'unsupported' && current !== undefined
          ? { kind: 'unavailable' }
          : placement;
      }
      return {
        kind: 'selected',
        meshName,
        node,
        target: {
          targetNodeRid: String(placement.descriptor.rid),
          targetNodeGeneration: placement.descriptor.lifecycleGeneration,
          descriptorVersion: placement.descriptor.descriptorRevision.toString(),
          targetMeshName: meshName,
          targetSpotId: String(spotId),
          stableType: placement.stableType
        }
      };
    }
    const distinctTypes = [
      ...new Set(
        meshNames.flatMap(
          (meshName) => this.options.meshNode(meshName)?.instanceSpotPlacementTypes?.() ?? []
        )
      )
    ];
    const canInspectPlacementTypes = meshNames.some(
      (meshName) =>
        typeof this.options.meshNode(meshName)?.instanceSpotPlacementTypes === 'function'
    );
    const stableType =
      call.instanceSpotType ?? (distinctTypes.length === 1 ? distinctTypes[0] : undefined);
    if (stableType === undefined) {
      if (distinctTypes.length === 0)
        return { kind: current === undefined ? 'unsupported' : 'unavailable' };
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.InvalidOperation,
        'Instance Spot type is required when multiple types are registered.'
      );
    }
    if (canInspectPlacementTypes && !distinctTypes.includes(stableType)) {
      return { kind: current === undefined ? 'unsupported' : 'unavailable' };
    }
    let unavailable = false;
    let capacity = false;
    let unsupported = false;
    for (const meshName of meshNames) {
      const node = this.options.meshNode(meshName);
      const placement = node?.selectObjectPlacement(
        stableType,
        refused === undefined
          ? undefined
          : (rid, generation) => refused.excludesRun(rid as RoutingId, generation)
      );
      if (node === undefined || placement === undefined) {
        unavailable = true;
        continue;
      }
      if (placement.kind === 'selected') {
        return {
          kind: 'selected',
          meshName,
          node,
          target: {
            ...placement.target,
            targetMeshName: meshName,
            targetSpotId: String(spotId),
            stableType
          }
        };
      }
      if (placement.kind === 'unavailable') unavailable = true;
      if (placement.kind === 'capacity') capacity = true;
      if (placement.kind === 'unsupported') unsupported = true;
    }
    if (unavailable) return { kind: 'unavailable' };
    if (capacity) return { kind: 'capacity' };
    if (unsupported) return { kind: current === undefined ? 'unsupported' : 'unavailable' };
    return { kind: 'unavailable' };
  }

  private validateExisting(
    target: Pick<ZLinkSpotRouteTarget, 'spotId' | 'spotKind' | 'stableType'>,
    call: ZLinkSpotAddressCallOptions
  ): void {
    if (!call.instanceSpot) return;
    if (
      target.spotKind !== ZLinkSpotKind.Instance ||
      (call.instanceSpotType !== undefined && target.stableType !== call.instanceSpotType)
    ) {
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotTypeMismatch,
        `Spot '${String(target.spotId)}' is not the requested Instance Spot type.`
      );
    }
  }

  /** Encodes the message that creates an Instance Spot. */
  private encode(
    kind: ZLinkChannelMessageKind,
    target: ServiceInstanceColdActivationTarget,
    payload: unknown,
    deadlineUnixMs?: number,
    correlationId?: string
  ): readonly MessageLike[] {
    try {
      return encodeChannelEnvelopePartsAtDeadline(
        kind,
        target.targetMeshName,
        undefined,
        payload,
        deadlineUnixMs,
        undefined,
        this.options.codecs,
        correlationId,
        true,
        new Map()
      );
    } catch (error) {
      this.options.dispatchErrors?.reportEncodeFailure(error, payload, undefined, {
        surface: ZLinkDispatchErrorSurface.InstanceSpot,
        messageKind:
          kind === ZLinkChannelMessageKind.Request
            ? ZLinkDispatchMessageKind.Request
            : ZLinkDispatchMessageKind.Send,
        meshName: target.targetMeshName,
        targetRid: target.targetNodeRid,
        spotId: target.targetSpotId,
        instanceSpotType: target.stableType
      });
      throw error;
    }
  }
}

function missingInstanceRequestFailure(
  result: number,
  failureCode: number,
  cause?: unknown
): ZLinkFrameworkException {
  //  A native binding terminal is not a wire reply, so the wire integrity rule does not apply;
  //  both sources share the one classification below.
  const canonical =
    isZLinkBackendResultError(cause) || isCanonicalWireReplyTerminal(result, failureCode);
  const wireKind = canonical
    ? internalFrameworkErrorKindFromWireReply(result, failureCode)
    : undefined;
  const kind = !canonical
    ? ZLinkFrameworkInternalErrorKind.RequestProtocolError
    : result === RequestResult.NotFound
      ? ZLinkFrameworkInternalErrorKind.RequestTargetNotFound
      : result === RequestResult.TimedOut
        ? ZLinkFrameworkInternalErrorKind.DeadlineExceeded
        : result === RequestResult.Terminated
          ? ZLinkFrameworkInternalErrorKind.RuntimeShutdown
          : result === RequestResult.Backpressured
            ? //  Spec 32-framework-error-model:104-108 — the bounded admission
              //  terminal is target placement capacity: Unavailable.
              ZLinkFrameworkInternalErrorKind.PlacementCapacityExhausted
            : result === RequestResult.NotConnected
              ? ZLinkFrameworkInternalErrorKind.RouteNotConnected
              : (wireKind ?? ZLinkFrameworkInternalErrorKind.RequestFailed);
  return createInternalFrameworkException(
    kind,
    `Instance Spot request failed with result ${result} and service-wire failure code ${failureCode}.`,
    cause
  );
}

function missingInstancePlacementCapacity(
  spotId: RoutingId,
  stableType: string | undefined
): ZLinkFrameworkException {
  const type = stableType === undefined ? '' : ` of type '${stableType}'`;
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.PlacementCapacityExhausted,
    `No eligible Instance Spot placement target${type} is available for '${String(spotId)}'.`,
    true
  );
}

function missingInstancePlacementUnavailable(
  spotId: RoutingId,
  stableType: string | undefined
): ZLinkFrameworkException {
  const type = stableType === undefined ? '' : ` of type '${stableType}'`;
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.RouteNotConnected,
    `No connected Instance Spot placement target${type} is available for '${String(spotId)}'.`,
    true
  );
}

function isSpotRouteRefreshError(error: unknown): error is ZLinkFrameworkException {
  if (!(error instanceof ZLinkFrameworkException)) return false;
  const kind = internalFrameworkErrorKind(error);
  return (
    isPreAdmissionStaleRoute(error) ||
    kind === ZLinkFrameworkInternalErrorKind.SpotRouteNotFound ||
    kind === ZLinkFrameworkInternalErrorKind.RequestTargetNotFound ||
    kind === ZLinkFrameworkInternalErrorKind.RouteNotConnected
  );
}

function isPreAdmissionStaleRoute(error: unknown): boolean {
  return (
    error instanceof ZLinkFrameworkException &&
    placementRefusal(internalFrameworkErrorKind(error)) === 'refresh'
  );
}

function submitResultReason(status: ZLinkSubmitStatus): ZLinkDispatchErrorReason {
  switch (status) {
    case ZLinkSubmitStatus.Backpressured:
    case ZLinkSubmitStatus.TimedOut:
      return ZLinkDispatchErrorReason.Backpressure;
    case ZLinkSubmitStatus.Shutdown:
      return ZLinkDispatchErrorReason.Shutdown;
    case ZLinkSubmitStatus.TargetNotFound:
    case ZLinkSubmitStatus.RouteNotConnected:
      return ZLinkDispatchErrorReason.StaleTarget;
    case ZLinkSubmitStatus.Submitted:
      return ZLinkDispatchErrorReason.HandlerException;
  }
}

function submitResultFlowOutcome(status: ZLinkSubmitStatus): ZLinkMessageFlowOutcome {
  switch (status) {
    case ZLinkSubmitStatus.Submitted:
      return ZLinkMessageFlowOutcome.Sent;
    case ZLinkSubmitStatus.Backpressured:
    case ZLinkSubmitStatus.TimedOut:
      return ZLinkMessageFlowOutcome.Backpressured;
    case ZLinkSubmitStatus.Shutdown:
    case ZLinkSubmitStatus.TargetNotFound:
    case ZLinkSubmitStatus.RouteNotConnected:
      return ZLinkMessageFlowOutcome.Dropped;
  }
}

function addressedInstanceErrorReason(error: unknown): ZLinkDispatchErrorReason {
  if (error instanceof ZLinkFrameworkException) {
    const kind = internalFrameworkErrorKind(error);
    if (
      kind === ZLinkFrameworkInternalErrorKind.SpotRouteNotFound ||
      kind === ZLinkFrameworkInternalErrorKind.SpotGenerationStale ||
      kind === ZLinkFrameworkInternalErrorKind.SpotMoving ||
      kind === ZLinkFrameworkInternalErrorKind.RequestTargetNotFound ||
      kind === ZLinkFrameworkInternalErrorKind.ActorLocationStale ||
      kind === ZLinkFrameworkInternalErrorKind.RouteNotConnected
    ) {
      return ZLinkDispatchErrorReason.StaleTarget;
    }
    if (kind === ZLinkFrameworkInternalErrorKind.RuntimeShutdown) {
      return ZLinkDispatchErrorReason.Shutdown;
    }
    if (
      kind === ZLinkFrameworkInternalErrorKind.PlacementCapacityExhausted ||
      kind === ZLinkFrameworkInternalErrorKind.WorkerQueueFull ||
      kind === ZLinkFrameworkInternalErrorKind.WorkerTimedOut ||
      kind === ZLinkFrameworkInternalErrorKind.DeadlineExceeded
    ) {
      return ZLinkDispatchErrorReason.Backpressure;
    }
  }
  return ZLinkDispatchErrorReason.HandlerException;
}

interface ZLinkSpotAddressDeadline {
  readonly operation: PendingOperation<unknown>;
  readonly deadlineUnixMs: number;
  readonly correlationId: string;
  readonly deadlineMs: number;
  readonly signal: AbortSignal;
  requireRemaining(): number;
  close(): void;
}

function createSpotAddressDeadline(
  operation: PendingOperation<unknown>,
  parent?: AbortSignal
): ZLinkSpotAddressDeadline {
  const startedAtMs = performance.now();
  const startedAtUnixMs = Date.now();
  const deadlineMs = operation.deadlineMs ?? Number.POSITIVE_INFINITY;
  const controller = new AbortController();
  const abort = () => controller.abort(parent?.reason);
  if (parent?.aborted === true) abort();
  else parent?.addEventListener('abort', abort, { once: true });
  return {
    operation,
    deadlineMs,
    correlationId: newChannelCorrelationId(),
    get deadlineUnixMs() {
      return Math.round(startedAtUnixMs + (deadlineMs - startedAtMs));
    },
    signal: controller.signal,
    requireRemaining() {
      const remainingMs = deadlineMs - performance.now();
      if (remainingMs <= 0) {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.DeadlineExceeded,
          'Spot address operation exceeded its end-to-end deadline.',
          true
        );
      }
      return Math.max(1, Math.ceil(remainingMs));
    },
    close() {
      controller.abort(NORMAL_COMPLETION);
      parent?.removeEventListener('abort', abort);
    }
  };
}
