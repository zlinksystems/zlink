import 'reflect-metadata';
import '../.zlink-framework-json-schemas.cjs';
import { ZLinkInMemoryLocationStore } from '@zlink-systems/framework';
import { ZLinkEtcdLocationStore } from '@zlink-systems/framework-locations-etcd';
import { failHost, runHost } from './shared/hosting';
import { GameParts } from './parts';

// Run with no arguments for one server, or select a layout on each host.
const layout = process.argv[2] ?? 'single';
if (process.argv.length > 3)
  throw new Error('Usage: node dist/server/main.js [single|session|room|api]');

function sharedStore() {
  return new ZLinkEtcdLocationStore({
    endpoints: [process.env.ETCD_ENDPOINT || 'http://127.0.0.1:2379'],
    namespace: 'zlink'
  });
}

function hostIp(): string {
  const ip = process.env.HOST_IP;
  if (!ip) throw new Error('HOST_IP is required.');
  return ip;
}

const bind = process.env.STREAM_BIND || 'ws://0.0.0.0:7000';
const game = new GameParts(layout);
switch (layout) {
  case 'single':
    game.useStore(new ZLinkInMemoryLocationStore());
    game.rooms('127.0.0.1', 0);
    game.api('127.0.0.1', 0);
    game.apiCalls();
    game.players(bind);
    break;
  case 'session':
    game.useStore(sharedStore());
    game.roomCalls(hostIp(), 7102);
    game.apiCalls();
    game.players(bind);
    break;
  case 'room':
    game.useStore(sharedStore());
    game.rooms(hostIp(), 7101);
    game.apiCalls();
    break;
  case 'api':
    game.useStore(sharedStore());
    game.api(hostIp(), 7201);
    break;
  default:
    throw new Error(`Unknown layout: ${layout}. Expected: single, session, room, api.`);
}
runHost(game).catch(failHost);
