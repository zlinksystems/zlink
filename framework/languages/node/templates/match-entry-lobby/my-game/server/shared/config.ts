export const NODE_CONFIG = Symbol('MyGame.NodeConfig');
export interface NodeConfig {
  id: string;
  meshEndpoint: string;
  streamEndpoint: string | null;
  bootstrapMatchmaking: boolean;
  roomCapacity: number;
}

export type Layout = 'single' | 'session' | 'match';

function integer(key: string, fallback: number, min: number, max: number): number {
  const raw = process.env[key] || String(fallback);
  const value = Number(raw);
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value) || value < min || value > max)
    throw new Error('Invalid ' + key);
  return value;
}

export function readConfig(layout: Layout): NodeConfig {
  const host = layout === 'single' ? '127.0.0.1' : process.env.HOST_IP;
  if (!host) throw new Error('HOST_IP is required.');
  const port =
    layout === 'single' ? 0 : integer('MESH_PORT', layout === 'match' ? 7101 : 7102, 0, 65535);
  const bootstrap = (process.env.BOOTSTRAP_MATCHMAKING || 'true').toLowerCase();
  if (!['true', 'false'].includes(bootstrap)) throw new Error('Invalid BOOTSTRAP_MATCHMAKING');
  return {
    id: process.env.NODE_ID || layout,
    meshEndpoint: 'tcp://' + host + ':' + port,
    streamEndpoint: layout === 'match' ? null : process.env.STREAM_BIND || 'ws://0.0.0.0:7000',
    bootstrapMatchmaking: layout === 'single' || (layout === 'match' && bootstrap === 'true'),
    roomCapacity: integer('ROOM_CAPACITY', 2147483647, 1, 2147483647)
  };
}
