import type { ConnectionAttempt } from '@zlink-systems/zlink';
import type { Message } from '../../contracts/Common/Message';
import type { NodeRequestProgress, OperationHandle } from '../foundation/operation-registry';
import type { SubmitResult } from './runtime-values';

export type ZLinkRawRecordPart = Uint8Array | Message;

export interface ZLinkRawSendSubmission {
  readonly result: typeof SubmitResult.Ok | typeof SubmitResult.Backpressured;
  readonly admitted: Promise<void>;
  /** Withdraws a still-backpressured submission before binding retry. */
  readonly withdraw?: () => boolean;
}

export interface ZLinkRawReceivedRecord {
  readonly sourceRid: string;
  readonly sourceRoute: Uint8Array;
  readonly requestSeq?: bigint;
  /**
   * Core selected-route generation of the ROUTER route that delivered this
   * record (Core ROUTER §10.1); 0n for a non-ROUTER receive. Equality only.
   */
  readonly routeGeneration: bigint;
  readonly reply?: (parts: readonly (Uint8Array | string | Message)[]) => void;
  readonly parts: readonly Buffer[];
  /** Releases the ordinary Framework-owned receive record exactly once. */
  close(): void;
}

export interface ZLinkRawMonitorRecord {
  readonly event: number;
  /** Lossless native monitor value (Core exposes the full unsigned 64-bit field). */
  readonly value: bigint;
  readonly routingId?: string;
  readonly localAddress: string;
  readonly remoteAddress: string;
  readonly connectionId?: bigint;
  readonly transportLane?: number;
  readonly flags?: number;
}

export interface ZLinkRawSocketPort {
  setReadableHandler(
    handler: (receiveReady: boolean, routeReady: boolean, connectReady: boolean) => void
  ): void;
  bind(endpoint: string): void;
  unbind(endpoint: string): void;
  connect(endpoint: string): void;
  disconnect(endpoint: string): void;
  monitor(): ZLinkRawMonitorPort;
  setLingerMs?(lingerMs: number): void;
  close(): void;
}

export interface ZLinkRawMonitorPort {
  drain(handler: (event: ZLinkRawMonitorRecord) => void): number;
  statusReady(): boolean;
  close(): void;
}

/** One row of the ROUTER selected-route snapshot (Core ROUTER §10.1). */
export interface ZLinkRawRouterRoute {
  readonly routingId: string;
  readonly routeGeneration: bigint;
}

export type ZLinkRawRequestOperation = Pick<
  OperationHandle<unknown>,
  'id' | 'deadlineMs' | 'withdraw'
> &
  NodeRequestProgress;

export interface ZLinkRawRouterPort extends ZLinkRawSocketPort {
  setReceiveFlowState(state: 'running' | 'paused'): void;
  /** Reports Core submit synchronously; admitted observes only pending admission. */
  submitSend(targetRid: string, parts: readonly ZLinkRawRecordPart[]): ZLinkRawSendSubmission;
  disconnectRid?(routingId: string): void;
  localEndpoint(): string;
  setRoutingId(routingId: string): void;
  connectToRoutingId(routingId: string, endpoint: string): void;
  send(targetRid: string, parts: readonly ZLinkRawRecordPart[]): Promise<void>;
  request<T>(
    targetRid: string,
    parts: readonly ZLinkRawRecordPart[],
    timeoutMs: number,
    onReply: (parts: readonly Buffer[]) => T,
    onFailed: (error: unknown) => T,
    recordReceived?: () => void,
    onAdmitted?: () => void,
    existing?: ZLinkRawRequestOperation
  ): Promise<T>;
  receive(dontWait?: boolean): ZLinkRawReceivedRecord | undefined;
  /** The selected route of every RID. The socket's one route observer calls it. */
  routesSnapshot(): readonly ZLinkRawRouterRoute[];
  connectionAttemptsSnapshot(): readonly ConnectionAttempt[];
}

export interface ZLinkRawDealerPort extends ZLinkRawSocketPort {
  setRoutingId(routingId: string): void;
  send(parts: readonly ZLinkRawRecordPart[]): Promise<void>;
  request(
    parts: readonly ZLinkRawRecordPart[],
    timeoutMs: number,
    onAdmitted?: () => void
  ): Promise<readonly Buffer[]>;
  receive(dontWait?: boolean): ZLinkRawReceivedRecord | undefined;
}

export interface ZLinkRawHostPort {
  createRouter(): ZLinkRawRouterPort;
  createDealer(): ZLinkRawDealerPort;
  shutdown(): void;
  close(): void;
}

export interface ZLinkRawBindingPort {
  createHost(): ZLinkRawHostPort;
}
