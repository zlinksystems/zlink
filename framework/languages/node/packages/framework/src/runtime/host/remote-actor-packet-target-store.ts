import { type ActorRef, type RoutingId, ZLinkSpotKind } from '../../contracts';

import type { DefaultZLinkActorManager, ZLinkRemoteActorPacketTarget } from '../actors';
import { decodeRemoteActorPacketTarget } from '../actors/actor-packet-relay-wire';
import { routingIdsEqual } from '../routing-id';
import type { MeshRouterResolver } from './mesh-router-resolver';

export interface ZLinkRemoteActorPacketTargetStoreOptions {
  readonly actorManager: () => DefaultZLinkActorManager | undefined;
  readonly meshRouters: MeshRouterResolver;
  readonly primaryNodeRid: () => RoutingId | undefined;
  readonly nodeRidForMesh?: (meshName: string) => RoutingId | undefined;
  readonly spotRouterChannelIdForMesh: (meshName: string) => string;
}

export class ZLinkRemoteActorPacketTargetStore {
  constructor(private readonly options: ZLinkRemoteActorPacketTargetStoreOptions) {}

  updateFromWire(actorId: string, value: unknown): void {
    const state = this.options.actorManager()?.getState(actorId);
    if (typeof state?.setRemoteActorPacketTarget === 'function') {
      state.setRemoteActorPacketTarget(decodeRemoteActorPacketTarget(value));
    }
  }

  clear(actorId: string): void {
    this.updateFromWire(actorId, undefined);
  }

  targetForState(actorId: string): ZLinkRemoteActorPacketTarget | undefined {
    const state = this.options.actorManager()?.getState(actorId);
    if (
      state?.remoteActorPacketTarget !== undefined &&
      (state.spotId === undefined ||
        routingIdsEqual(state.remoteActorPacketTarget.spotId, state.spotId))
    ) {
      return state.remoteActorPacketTarget;
    }
    return undefined;
  }

  targetForActorRef(actorRef: ActorRef): ZLinkRemoteActorPacketTarget | undefined {
    const targetNodeRid = actorRef.nodeRid as RoutingId;
    if (this.isLocalActorRef(actorRef)) {
      return undefined;
    }
    const meshName = actorRef.meshName;
    const routerChannelId =
      meshName.trim().length === 0
        ? (this.options.meshRouters.defaultSpotRouterChannelId() ??
          this.options.meshRouters.defaultRouterChannelId())
        : this.options.spotRouterChannelIdForMesh(meshName);
    if (routerChannelId === undefined) {
      return undefined;
    }
    return {
      routerChannelId,
      targetNodeRid,
      spotId: targetNodeRid,
      spotKind: ZLinkSpotKind.Entry
    };
  }

  isLocalActorRef(actorRef: ActorRef): boolean {
    const meshName = actorRef.meshName.trim();
    const localNodeRid =
      meshName.length > 0 && this.options.nodeRidForMesh !== undefined
        ? this.options.nodeRidForMesh(meshName)
        : this.options.primaryNodeRid();
    return localNodeRid !== undefined && routingIdsEqual(localNodeRid, actorRef.nodeRid);
  }
}
