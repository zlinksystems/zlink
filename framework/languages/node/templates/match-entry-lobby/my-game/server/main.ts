import 'reflect-metadata';
import '../.zlink-framework-json-schemas.cjs';
import {
  ZLinkInMemoryLocationStore,
  ZLinkSpotCreateState,
  ZLinkUserSpotExecutionMode,
  type ZLinkSpotManager
} from '@zlink-systems/framework';
import { ZLINK_SPOT_MANAGER } from '@zlink-systems/nestjs';
import { runHost, failHost } from './shared/hosting';
import { Names } from './shared/constants';
import { Entry, Matchmaking, MatchmakingRelocation, Room, RoomRelocation } from './match/spots';
import { PlayerFactory, PlayerRelocation } from './match/player';
import {
  EnterQueue,
  QueueAgain,
  Assignment,
  Reconnect,
  View,
  Move,
  Shoot,
  Delivery
} from './match/handlers';
import { SessionFactory } from './session/session';
import { ZLinkEtcdLocationStore } from '@zlink-systems/framework-locations-etcd';

const layout = process.argv[2] ?? 'single';
if (process.argv.length > 3 || (layout !== 'single' && layout !== 'session' && layout !== 'match'))
  throw new Error('Usage: node dist/server/main.js [single|session|match]');

const location =
  layout === 'single'
    ? new ZLinkInMemoryLocationStore()
    : new ZLinkEtcdLocationStore({
        endpoints: [process.env.ETCD_ENDPOINT || 'http://127.0.0.1:2379'],
        namespace: 'zlink'
      });

runHost(layout, location, (builder, config, mesh) => {
  if (config.streamEndpoint !== null) {
    builder
      .addStreamNode(Names.stream)
      .enableActorDispatch()
      .bind(config.streamEndpoint)
      .registerSession(SessionFactory);
  }
  if (layout === 'session') {
    mesh.objects().client();
    return {
      providers: [SessionFactory],
      listener: { kind: 'stream', name: Names.stream },
      ready: (status) => status.readyPeerCount > 0
    };
  }

  const objects = mesh.objects().server();
  objects.addEntrySpot(Entry, Names.actor);
  objects.addActorFactory(Names.actor, PlayerFactory, (f) => f.preserveStateWith(PlayerRelocation));
  objects.addSpotFactory(Names.matchmaking, Matchmaking, (f) => {
    f.executionMode(ZLinkUserSpotExecutionMode.SpotWide);
    f.preserveStateWith(MatchmakingRelocation);
  });
  objects.addSpotFactory(Names.room, Room, (f) => {
    f.stableTypeLimit(config.roomCapacity);
    f.executionMode(ZLinkUserSpotExecutionMode.SpotWide);
    f.preserveStateWith(RoomRelocation);
  });
  return {
    providers: [
      ...(layout === 'single' ? [SessionFactory] : []),
      Entry,
      Matchmaking,
      MatchmakingRelocation,
      Room,
      RoomRelocation,
      PlayerFactory,
      PlayerRelocation,
      EnterQueue,
      QueueAgain,
      Assignment,
      Reconnect,
      View,
      Move,
      Shoot,
      Delivery
    ],
    listener:
      layout === 'single'
        ? { kind: 'stream', name: Names.stream }
        : { kind: 'routeMesh', name: Names.mesh },
    ready: (status) => status.placement.isAvailable,
    async initialize(app) {
      if (!config.bootstrapMatchmaking) return;
      const result = await app
        .get<ZLinkSpotManager>(ZLINK_SPOT_MANAGER)
        .getOrCreate(Names.matchmakingId, Names.matchmaking)
        .inMesh(Names.mesh)
        .submit();
      if (result.state === ZLinkSpotCreateState.Rejected)
        throw new Error('Matchmaking bootstrap rejected');
    }
  };
}).catch(failHost);
