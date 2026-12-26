import { readFileSync } from 'node:fs';
export const NODE_CONFIG = Symbol('MyGame.NodeConfig');
export interface NodeConfig {
  id: string;
  locationEndpoint: string;
  locationNamespace: string;
  meshEndpoint: string;
  streamEndpoint: string | null;
  dungeonCapacity: number;
}
export function readConfig(path: string): NodeConfig {
  const value = JSON.parse(readFileSync(path, 'utf8')) as NodeConfig;
  for (const key of ['id', 'locationEndpoint', 'locationNamespace', 'meshEndpoint'] as const)
    if (typeof value[key] !== 'string' || !value[key]) throw new Error(`Invalid config ${key}`);
  if (
    value.streamEndpoint !== null &&
    (typeof value.streamEndpoint !== 'string' || !value.streamEndpoint)
  )
    throw new Error('Invalid streamEndpoint');
  if (!Number.isSafeInteger(value.dungeonCapacity) || value.dungeonCapacity < 1)
    throw new Error('Invalid dungeonCapacity');
  return value;
}
