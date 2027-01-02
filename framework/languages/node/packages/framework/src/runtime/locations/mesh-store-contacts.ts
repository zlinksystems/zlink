import { routingIdKey, routingIdFromKey } from '../routing-id';
import type { RoutingId } from '../../contracts/Common';
import type { ZLinkStallConfirmation, ZLinkStoreNews } from './execution-right';

/**
 * Connects one MeshNode's liveness probes to the host's execution right (Location runtime §5.1).
 * It reports Ready peers, ACK Store news, and Rule 4 probe renewals; it decides nothing.
 */
export interface ZLinkMeshStoreContacts {
  directNews(): ZLinkStoreNews | undefined;
  confirmation(): ZLinkStallConfirmation | undefined;
  peerReady(connection: string): void;
  peerClosed(connection: string): void;
  probeAcknowledged(
    connection: string,
    confirmation: number,
    news: ZLinkStoreNews | undefined
  ): void;
  /** Starts non-blocking peer owner verification after admission completes (§4.1). */
  peerAdmitted?(nodeRid: RoutingId, nodeGeneration: bigint): void;
}

const STORE_ID_BYTES = 16;

export function formatMeshStoreConnection(
  meshName: string,
  nodeRoutingId: string,
  connectionId: string | bigint
): string {
  return `${meshName}/${routingIdKey(nodeRoutingId)}/${String(connectionId)}`;
}

export function parseMeshStoreConnection(
  meshName: string,
  connection: string
): { readonly nodeRoutingId: string; readonly connectionId: string } | undefined {
  const prefix = `${meshName}/`;
  if (!connection.startsWith(prefix)) return undefined;
  const rest = connection.slice(prefix.length);
  const sep = rest.lastIndexOf('/');
  if (sep <= 0 || sep === rest.length - 1) return undefined;
  return {
    nodeRoutingId: routingIdFromKey(rest.slice(0, sep)),
    connectionId: rest.slice(sep + 1)
  };
}

export function encodeAckStoreTime(
  news: ZLinkStoreNews | undefined
): { readonly storeId: Uint8Array; readonly storeTimeMs: bigint } | undefined {
  if (news === undefined) return undefined;
  const storeId = Buffer.from(news.storeId, 'hex');
  const storeTimeMs = news.storeNow.getTime();
  if (storeId.byteLength !== STORE_ID_BYTES || !Number.isFinite(storeTimeMs) || storeTimeMs <= 0) {
    return undefined;
  }
  return { storeId, storeTimeMs: BigInt(Math.trunc(storeTimeMs)) };
}

export function decodeAckStoreTime(
  storeTime:
    | {
        readonly storeId?: Uint8Array | null;
        readonly storeTimeMs?: bigint | number | null;
      }
    | null
    | undefined
): ZLinkStoreNews | undefined {
  if (storeTime == null || storeTime.storeId == null || storeTime.storeTimeMs == null) {
    return undefined;
  }
  if (storeTime.storeId.byteLength !== STORE_ID_BYTES) return undefined;
  const ms = Number(storeTime.storeTimeMs);
  if (!Number.isSafeInteger(ms) || ms <= 0) return undefined;
  return {
    storeId: Buffer.from(storeTime.storeId).toString('hex'),
    storeNow: new Date(ms)
  };
}
