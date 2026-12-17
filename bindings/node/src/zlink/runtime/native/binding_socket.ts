// SPDX-License-Identifier: MPL-2.0

import type { allocateReceiveBuffers } from '../buffers/message_conversion';

import type { StreamUnreliableInfo } from '../../contracts/messaging/stream_packet';
import type { ConnectionAttempt } from '../../contracts/sockets/connection_attempt';

import type {
  NativeHandle,
  NativeReceivedRaw,
  NativeTopicMessageRaw,
  SubscriptionEntry
} from './binding_types';
import type {
  NativeSubmitResult,
  NativeSyncRequestResult,
} from '../messaging/completion_owner';
import type { createNativeCompletion, NativeCompletion } from '../messaging/native_completion';

export interface SocketNativeBinding {
  socketSubmitSend: (
    socket: NativeHandle,
    parts: unknown,
    routingId: Buffer | null,
    flags: number,
    token: bigint
  ) => NativeSubmitResult;
  socketSubmitRequest: (
    socket: NativeHandle,
    target: Buffer | null,
    parts: unknown,
    timeoutMs: number,
    flags: number,
    token: bigint
  ) => NativeSubmitResult;
  socketRequestSync: (
    socket: NativeHandle,
    target: Buffer | null,
    parts: unknown,
    timeoutMs: number,
    allocator: typeof Buffer.allocUnsafe,
    createCompletion: typeof createNativeCompletion
  ) => NativeSyncRequestResult;
  socketCompletionRecv: (
    socket: NativeHandle,
    flags: number,
    allocator: typeof Buffer.allocUnsafe,
    createCompletion: typeof createNativeCompletion
  ) => NativeCompletion | null;
  socketCompletionDrain: (
    socket: NativeHandle,
    allocator: typeof Buffer.allocUnsafe,
    capture: (...args: Parameters<typeof createNativeCompletion>) => unknown
  ) => number;
  socketReadableWatchStart: (
    socket: NativeHandle,
    callback: (status: number, nativeErrno?: number) => void
  ) => NativeHandle;
  socketReadableWatchStop: (watch: NativeHandle) => void;
  socketReply: (socket: NativeHandle, sourceRid: Buffer, replyToken: bigint, parts: unknown) => void;
  socketStreamConfigureUdp: (
    socket: NativeHandle, key: Buffer, previousKey: Buffer | undefined,
    protocolId: bigint, publicAddress?: string
  ) => void;
  socketStreamSendUnreliable: (
    socket: NativeHandle, routingId: Buffer, channel: number,
    bindingGeneration: number, headerLength: number, body: Buffer
  ) => boolean;
  socketStreamRecvPacket: (
    socket: NativeHandle,
    flags: number,
    allocator: typeof Buffer.allocUnsafe
  ) => { routingId: Buffer; header: Buffer; body: Buffer; unreliable?: StreamUnreliableInfo } | null;
  handleGetRoutingId: (handle: NativeHandle) => Buffer;
  handleSetRoutingId: (handle: NativeHandle, routingId: Buffer) => void;
  monitorOpen: (
    socket: NativeHandle,
    eventMask: number,
    monitorHwmBytes: bigint
  ) => NativeHandle;
  routerRecvMessage: (
    socket: NativeHandle,
    flags: number,
    managedPartLimit: number,
    routingIdStorage: Buffer | null,
    allocator: typeof allocateReceiveBuffers
  ) => NativeReceivedRaw | null;
  routerRoutesSnapshot: (
    socket: NativeHandle
  ) => Array<{ routingId: Buffer | null; routeGeneration: bigint }>;
  routerRecvMessageNoWait: (
    socket: NativeHandle,
    managedPartLimit: number,
    routingIdStorage: Buffer | null,
    allocator: typeof allocateReceiveBuffers
  ) => NativeReceivedRaw | null;
  socketBind: (socket: NativeHandle, endpoint: string) => void;
  socketClose: (socket: NativeHandle) => void;
  socketConnect: (socket: NativeHandle, endpoint: string) => void;
  socketConnectionAttemptsSnapshot: (socket: NativeHandle) => ConnectionAttempt[];
  socketDisconnect: (socket: NativeHandle, endpoint: string) => void;
  socketDisconnectRid: (socket: NativeHandle, routingId: Buffer) => void;
  socketGetOpt: (socket: NativeHandle, option: number) => Buffer;
  socketNew: (ctx: NativeHandle, type: number) => NativeHandle;
  socketPublish: (
    socket: NativeHandle,
    topic: string,
    payload: unknown,
    flags: number
  ) => number;
  socketRecvMessage: (
    socket: NativeHandle,
    flags: number,
    allocator: typeof allocateReceiveBuffers
  ) => NativeReceivedRaw | null;
  socketRecvMessageNoWait: (socket: NativeHandle, allocator: typeof allocateReceiveBuffers) => NativeReceivedRaw | null;
  socketSetOpt: (socket: NativeHandle, option: number, value: Buffer) => void;
  socketSetReceiveFlowState: (socket: NativeHandle, state: number) => void;
  socketSetSubscription: (socket: NativeHandle, topic: string) => void;
  socketSetTlsClient: (
    socket: NativeHandle,
    ca: string,
    hostname: string,
    trustSystem: number
  ) => void;
  socketSetTlsServer: (
    socket: NativeHandle,
    cert: string,
    key: string,
    requireClientCert: number
  ) => void;
  socketSubscribeMessage: (
    socket: NativeHandle,
    flags: number,
    allocator: typeof allocateReceiveBuffers
  ) => NativeTopicMessageRaw | null;
  socketSubscriptionEvent: (
    socket: NativeHandle,
    flags: number
  ) => { routingId?: Buffer | null; topic: string; subscribed: boolean } | null;
  socketTryPublish: (
    socket: NativeHandle,
    topic: string,
    payload: unknown
  ) => number;
  socketTrySubscribeMessage: (socket: NativeHandle, allocator: typeof allocateReceiveBuffers) => NativeTopicMessageRaw | null;
  socketTrySubscriptionEvent: (
    socket: NativeHandle
  ) => { routingId?: Buffer | null; topic: string; subscribed: boolean } | null;
  socketUnbind: (socket: NativeHandle, endpoint: string) => void;
  socketUnsetSubscription: (socket: NativeHandle, topic: string) => void;
  subscriptionAt: (socket: NativeHandle, index: number) => SubscriptionEntry | null;
}
