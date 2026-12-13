import {
  ZLINK_REMOTE_ACTOR_JOIN_PACKET,
  ZLINK_REMOTE_ACTOR_PACKET_RELAY_PACKET,
  ZLINK_REMOTE_BOUND_SESSION_ERROR_PACKET,
  ZLINK_REMOTE_BOUND_SESSION_RESPONSE_PACKET,
  ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET
} from '../actors';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import type { ZLinkChannelRuntimeManagerOptions } from '../channels';
import type { ZLinkMonitoringBackendAdapter } from '../backend';
import type { DefaultZLinkSpotManager } from '../spots';
import type { ZLinkMessageFlowModeCell } from '../diagnostics';
import type { ZLinkTelemetryLease } from '../diagnostics/message-flow-delivery';
import type { ZLinkBoundSessionRelay } from './bound-session-relay';
import type { ApplicationJobQueue } from './application-job-queue';

export interface ZLinkChannelRuntimeOptionsFactoryOptions {
  readonly monitoringAdapter: ZLinkMonitoringBackendAdapter;
  readonly messageFlowModeCell: ZLinkMessageFlowModeCell;
  readonly telemetryLease?: ZLinkTelemetryLease;
  readonly boundSessionRelay: ZLinkBoundSessionRelay;
  readonly spotManager: () => DefaultZLinkSpotManager | undefined;
  readonly oneWayFailureSink: (error: unknown) => void;
  readonly applicationJobQueue: ApplicationJobQueue;
}

export class ZLinkChannelRuntimeOptionsFactory {
  constructor(private readonly options: ZLinkChannelRuntimeOptionsFactoryOptions) {}

  create(): ZLinkChannelRuntimeManagerOptions {
    return {
      monitoringAdapter: this.options.monitoringAdapter,
      messageFlowModeCell: this.options.messageFlowModeCell,
      telemetryLease: this.options.telemetryLease,
      applicationJobQueue: this.options.applicationJobQueue,
      oneWayFailureSink: this.options.oneWayFailureSink,
      internalRouteSendHandlers: this.internalRouteSendHandlers(),
      internalRouteRequestHandlers: this.internalRouteRequestHandlers(),
      localSpotRouteDispatcher: {
        send: async (spotId, packetName, message, routeContext) => {
          await this.requireSpotManager().dispatchRoutedSpotSend(
            spotId,
            packetName,
            message,
            routeContext
          );
        },
        request: async (spotId, packetName, request, routeContext) =>
          await this.requireSpotManager().dispatchRoutedSpotRequest(
            spotId,
            packetName,
            request,
            routeContext
          )
      }
    };
  }

  private internalRouteSendHandlers(): ZLinkChannelRuntimeManagerOptions['internalRouteSendHandlers'] {
    return new Map([
      [
        ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET,
        {
          handle: async (payload, context) => {
            const { ok } =
              await this.options.boundSessionRelay.boundSessions.receiveRemoteBoundSessionSend(
                payload,
                context.sourceNodeRid
              );
            if (!ok) {
              // A rejected relocation-fenced outbound must not read as a
              // completed flow: surface it so the dispatch pipeline records
              // an error terminal instead of silently dropping the notify.
              throw createInternalFrameworkException(
                ZLinkFrameworkInternalErrorKind.RelocationFailed,
                `Bound-session send for '${ZLINK_REMOTE_BOUND_SESSION_SEND_PACKET}' was rejected by the Session binding registry.`
              );
            }
          }
        }
      ],
      [
        ZLINK_REMOTE_BOUND_SESSION_RESPONSE_PACKET,
        {
          handle: async (payload) => {
            await this.options.boundSessionRelay.boundSessions.receiveRemoteBoundSessionResponse(
              payload
            );
          }
        }
      ],
      [
        ZLINK_REMOTE_BOUND_SESSION_ERROR_PACKET,
        {
          handle: async (payload) => {
            await this.options.boundSessionRelay.boundSessions.receiveRemoteBoundSessionError(
              payload
            );
          }
        }
      ],
      [
        ZLINK_REMOTE_ACTOR_PACKET_RELAY_PACKET,
        {
          handle: async (payload, routeContext) => {
            await this.options.boundSessionRelay.actorPackets.receiveRemoteActorPacketRelay(
              payload,
              routeContext
            );
          }
        }
      ]
    ]);
  }

  private internalRouteRequestHandlers(): ZLinkChannelRuntimeManagerOptions['internalRouteRequestHandlers'] {
    return new Map([
      [
        ZLINK_REMOTE_ACTOR_JOIN_PACKET,
        {
          handle: (payload) => this.options.boundSessionRelay.actorJoins.receive(payload)
        }
      ],
      [
        ZLINK_REMOTE_ACTOR_PACKET_RELAY_PACKET,
        {
          handle: (payload, routeContext) =>
            this.options.boundSessionRelay.actorPackets.receiveRemoteActorPacketRelay(
              payload,
              routeContext
            )
        }
      ]
    ]);
  }

  private requireSpotManager(): DefaultZLinkSpotManager {
    const manager = this.options.spotManager();
    if (manager === undefined) {
      throw new Error('Local SPOT route dispatch requires ZLINK_SPOT_MANAGER.');
    }
    return manager;
  }
}
