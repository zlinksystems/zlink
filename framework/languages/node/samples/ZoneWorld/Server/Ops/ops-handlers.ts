import { Inject, Injectable } from '@nestjs/common';
import { ZLINK_FANOUT_CLIENT, ZLINK_ROUTE_CLIENT } from '@zlink-systems/nestjs';
import { zlinkSendHandler } from '@zlink-systems/nestjs';
import { ZLinkPacket } from '@zlink-systems/framework';
import {
  AnnounceWorldReq,
  AnnounceWorldRes,
  ApplyNodeMaintenanceReq,
  GetNodeDiagnosticsReq,
  NodeDiagnosticsRes,
  NodeDiagnosticsReq,
  NodeAlertNotify,
  NodeMaintenanceChangedEvent,
  RelocationPairRes,
  SetMaintenanceRes,
  SetMaintenanceReq,
  WatchNodesRes,
  WorldAnnounceEvent
} from '../../Shared/contracts';
import { PacketNames } from '../../Shared/contracts';
import { ZoneWorldErrors, ZoneWorldNames } from '../../Shared/spec';
import { NodeRegistry } from './node-registry';
import { OpsConsoleRegistry } from './ops-console-registry';
import { MaintenanceStore } from '../Configuration/maintenance-store';
import type {
  ApplyNodeMaintenanceRes,
  GetNodeDiagnosticsRes,
  ReportNodeStatusMsg,
  ReportSpotEventMsg
} from '../../Shared/contracts';
import type {
  ZLinkFanoutClient,
  ZLinkMessage,
  ZLinkMessageContext,
  ZLinkRouteMessageContext,
  ZLinkRouteClient,
  ZLinkRouteSendHandler,
  ZLinkSendHandler,
  ZLinkSessionContext,
  ZLinkSessionDispatchContext
} from '@zlink-systems/framework';

@Injectable()
@zlinkSendHandler('ops', PacketNames.reportNodeStatusMsg)
class ReportNodeStatusHandler implements ZLinkRouteSendHandler<ReportNodeStatusMsg> {
  constructor(
    private readonly nodes: NodeRegistry,
    private readonly consoles: OpsConsoleRegistry
  ) {}

  async handle(message: ReportNodeStatusMsg, context: ZLinkRouteMessageContext): Promise<void> {
    console.log(`node status received node=${message.nodeId} rid=${context.sourceNodeRid}`);
    this.consoles.publish(this.nodes.report(message, context.sourceNodeRid));
  }
}

@Injectable()
@zlinkSendHandler('ops', PacketNames.reportSpotEventMsg)
class ReportSpotEventHandler implements ZLinkSendHandler<ReportSpotEventMsg> {
  constructor(private readonly consoles: OpsConsoleRegistry) {}

  async handle(message: ReportSpotEventMsg, _context: ZLinkMessageContext): Promise<void> {
    this.consoles.publishAlert(
      new NodeAlertNotify(message.nodeId, message.kind as never, message.detail, message.occurredAt)
    );
  }
}

@Injectable()
@ZLinkPacket(PacketNames.watchNodesReq)
class WatchNodesHandler {
  constructor(
    private readonly nodes: NodeRegistry,
    private readonly consoles: OpsConsoleRegistry
  ) {}

  async handle(context: ZLinkSessionContext): Promise<void> {
    await context.client.reply(new WatchNodesRes(this.nodes.snapshot())).submit();
    this.consoles.replayAlerts(context);
  }
}

@ZLinkPacket(PacketNames.relocationPairReq)
class RelocationPairHandler {
  constructor(private readonly nodes: NodeRegistry) {}

  async handle(context: ZLinkSessionContext): Promise<void> {
    const pair = this.nodes.relocationPair();
    await context.client
      .reply(
        pair === undefined
          ? new RelocationPairRes('', '', '', '', ZoneWorldErrors.nodeUnavailable)
          : new RelocationPairRes(
              pair.sourceZoneId,
              pair.targetZoneId,
              pair.sourceOwnerNodeRid,
              pair.targetOwnerNodeRid
            )
      )
      .submit();
  }
}

@Injectable()
@ZLinkPacket(PacketNames.announceWorldReq)
class AnnounceWorldHandler {
  constructor(@Inject(ZLINK_FANOUT_CLIENT) private readonly fanout: ZLinkFanoutClient) {}

  async handle(
    context: ZLinkSessionContext,
    _dispatch: ZLinkSessionDispatchContext,
    payload: ZLinkMessage
  ): Promise<void> {
    const request = payload.decode(AnnounceWorldReq);
    const id = `announce-${Date.now()}-${Math.random().toString(16).slice(2)}`;
    await this.fanout
      .publish(ZoneWorldNames.broadcastChannel, new WorldAnnounceEvent(id, request.text))
      .submit();
    await context.client.reply(new AnnounceWorldRes(id)).submit();
  }
}

@Injectable()
@ZLinkPacket(PacketNames.setMaintenanceReq)
class SetMaintenanceHandler {
  constructor(
    @Inject(ZLINK_ROUTE_CLIENT) private readonly channels: ZLinkRouteClient,
    @Inject(ZLINK_FANOUT_CLIENT) private readonly fanout: ZLinkFanoutClient,
    private readonly maintenance: MaintenanceStore
  ) {}

  async handle(
    context: ZLinkSessionContext,
    _dispatch: ZLinkSessionDispatchContext,
    payload: ZLinkMessage
  ): Promise<void> {
    const request = payload.decode(SetMaintenanceReq);
    await this.maintenance.write(request.nodeId, request.enabled);
    try {
      const applied = await this.channels
        .requestToChannel(
          ZoneWorldNames.opsChannel(request.nodeId),
          new ApplyNodeMaintenanceReq(request.nodeId, request.enabled)
        )
        .timeout(10_000)
        .submit<ApplyNodeMaintenanceRes>();
      // --8<-- [start:doc-zw-ops-publish]
      await this.fanout
        .publish(
          ZoneWorldNames.broadcastChannel,
          new NodeMaintenanceChangedEvent(request.nodeId, request.enabled)
        )
        .submit();
      // --8<-- [end:doc-zw-ops-publish]
      await context.client
        .reply(new SetMaintenanceRes(applied.nodeId, applied.enabled, applied.zones))
        .submit();
    } catch (error) {
      console.error(
        `maintenance apply failed node=${request.nodeId} enabled=${request.enabled}`,
        error instanceof Error ? error.message : String(error)
      );
      await context.client
        .reply(
          new SetMaintenanceRes(
            request.nodeId,
            request.enabled,
            [],
            ZoneWorldErrors.nodeUnavailable
          )
        )
        .submit();
    }
  }
}

@Injectable()
@ZLinkPacket(PacketNames.nodeDiagnosticsReq)
class NodeDiagnosticsHandler {
  constructor(@Inject(ZLINK_ROUTE_CLIENT) private readonly channels: ZLinkRouteClient) {}

  async handle(
    context: ZLinkSessionContext,
    _dispatch: ZLinkSessionDispatchContext,
    payload: ZLinkMessage
  ): Promise<void> {
    const request = payload.decode(NodeDiagnosticsReq);
    try {
      const result = await this.channels
        .requestToChannel(
          ZoneWorldNames.opsChannel(request.nodeId),
          new GetNodeDiagnosticsReq(request.nodeId)
        )
        .timeout(10_000)
        .submit<GetNodeDiagnosticsRes>();
      await context.client
        .reply(
          new NodeDiagnosticsRes(
            result.nodeId,
            result.zones,
            result.playerCount,
            result.maintenance
          )
        )
        .submit();
    } catch {
      await context.client
        .reply(
          new NodeDiagnosticsRes(request.nodeId, [], 0, false, ZoneWorldErrors.nodeUnavailable)
        )
        .submit();
    }
  }
}

export {
  AnnounceWorldHandler,
  NodeDiagnosticsHandler,
  RelocationPairHandler,
  ReportNodeStatusHandler,
  ReportSpotEventHandler,
  SetMaintenanceHandler,
  WatchNodesHandler
};
