import type { ZLinkRuntimeAdmissionGate } from '../admission';
import type { ActorRef, ZLinkMessageSerializer } from '../../contracts';
import type { ZLinkBackendActorSessionNode } from '../backend';
import { type ZLinkActorRoutedJoinTransport } from '../actors';
import type { DefaultZLinkActorManager } from '../actors';
import type { DefaultZLinkSpotManager, ZLinkSpotNodeRuntimeManager } from '../spots';
import type { ZLinkDetachedTaskRunner } from '../spots/spot-actor-join-dispatch';
import type {
  ZLinkBoundSessionResponsePort,
  ZLinkRemoteBoundSessionPort,
  ZLinkStreamActorLookupPort
} from '../streams/stream-binding-runtime-ports';
import type { DefaultZLinkBoundSession } from '../streams/session-context';
import type { MeshRouterResolver } from './mesh-router-resolver';
import type { ZLinkAuthorityStore } from '../locations/internal-store-contracts';
import {
  ZLinkRemoteBoundSessionRelay,
  type ZLinkRemoteBoundSessionRelayOptions
} from './remote-bound-session-relay';
import { ZLinkActorPacketRelay } from './actor-packet-relay';
import { ZLinkRemoteActorJoinReceiver } from './remote-actor-join-receiver';

export interface ZLinkBoundSessionRelayOptions {
  readonly currentOwner: ZLinkRemoteBoundSessionRelayOptions['currentOwner'];
  readonly diagnosticLease?: ZLinkRemoteBoundSessionRelayOptions['diagnosticLease'];
  readonly admission?: ZLinkRuntimeAdmissionGate;
  readonly messageSerializers?: ReadonlyMap<string, ZLinkMessageSerializer>;
  readonly requestTimeoutMs?: number;
  readonly sessionRelocationSealTimeoutMs: number;
  readonly routeTransport: ZLinkActorRoutedJoinTransport;
  readonly streamBindingRuntime: () => ZLinkBoundSessionResponsePort &
    ZLinkRemoteBoundSessionPort &
    ZLinkStreamActorLookupPort;
  readonly meshRouters: MeshRouterResolver;
  readonly actorManager: () => DefaultZLinkActorManager | undefined;
  readonly spotManager: () => DefaultZLinkSpotManager | undefined;
  readonly spotNodeRuntime: () => ZLinkSpotNodeRuntimeManager | undefined;
  readonly detachedTaskRunner: ZLinkDetachedTaskRunner;
  readonly actorSessionNode: (actorId: string) => ZLinkBackendActorSessionNode | undefined;
  readonly authorityStore: () => ZLinkAuthorityStore | undefined;
  readonly destroyedActorRefs: ReadonlyMap<string, ActorRef>;
  readonly errorSink: () => { reportRuntimeTaskException(taskName: string, error: unknown): void };
  readonly boundSessionFactory: (actorId: string) => DefaultZLinkBoundSession;
}

export class ZLinkBoundSessionRelay {
  readonly actorPackets: ZLinkActorPacketRelay;
  readonly boundSessions: ZLinkRemoteBoundSessionRelay;
  readonly actorJoins: ZLinkRemoteActorJoinReceiver;

  constructor(options: ZLinkBoundSessionRelayOptions) {
    this.actorPackets = new ZLinkActorPacketRelay({
      admission: options.admission,
      messageSerializers: options.messageSerializers,
      requestTimeoutMs: options.requestTimeoutMs,
      actorManager: options.actorManager,
      streamBindingRuntime: options.streamBindingRuntime,
      meshRouters: options.meshRouters,
      spotNodeRuntime: options.spotNodeRuntime,
      detachedTaskRunner: options.detachedTaskRunner,

    });
    this.boundSessions = new ZLinkRemoteBoundSessionRelay({
      diagnosticLease: options.diagnosticLease,
      currentOwner: options.currentOwner,
      requestTimeoutMs: options.requestTimeoutMs,
      sessionRelocationSealTimeoutMs: options.sessionRelocationSealTimeoutMs,
      routeTransport: options.routeTransport,
      streamBindingRuntime: options.streamBindingRuntime,
      actorManager: options.actorManager,
      meshRouters: options.meshRouters,
      actorSessionNode: options.actorSessionNode,
      destroyedActorRefs: options.destroyedActorRefs,
      boundSessionFactory: options.boundSessionFactory,
      updateRemoteActorPacketTarget: (actorId, value) =>
        this.actorPackets.updateRemoteActorPacketTarget(actorId, value),
      actorPacketTargetForState: (actorId) => this.actorPackets.actorPacketTargetForState(actorId),
      reportOwnershipRefreshError: (actorId, error) =>
        options
          .errorSink()
          .reportRuntimeTaskException(`bound session ownership refresh for '${actorId}'`, error)
    });
    this.actorJoins = new ZLinkRemoteActorJoinReceiver({
      actorManager: options.actorManager,
      spotManager: options.spotManager,
      authorityStore: options.authorityStore
    });
  }

  clearRemoteActorPacketTarget(actorId: string): void {
    this.actorPackets.clearRemoteActorPacketTarget(actorId);
  }
}
