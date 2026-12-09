// SPDX-License-Identifier: MPL-2.0

import {
  Received,
  RoutingId,
  StreamPacket,
  type SendOperation,
} from '../../contracts';
import { ownMessageWrapper } from '../../contracts/messaging/message';
import { streamPacketState } from '../../contracts/messaging/stream_packet';
import { RecvFlags, SocketType as NativeSocketType } from '../../contracts/sockets/socket_constants';
import { allocateReceiveBuffers, messageFromNativeBuffer } from '../buffers/message_conversion';
import type { RuntimeContext as Context } from '../core/context';
import { normalizeRoutingId } from '../core/routing_id';
import { configCall, recvNativeError, submitNativeError } from '../errors/native_errors';
import { getNativeHandle } from '../handles/native_handle';
import { completionOwnerOf } from '../messaging/completion_owner';
import { materializeReceivedInto } from '../messaging/message_materializer';
import type { ReceivedSendOperations } from '../messaging/received_operations';
import { requireNative } from '../native/native';
import { SocketBase } from './socket_base';
import { RuntimeSendOperation } from './socket_operations';
import { StreamSocketOptions } from './socket_options';

const native = requireNative();

export class StreamSocket extends SocketBase {
  readonly options: StreamSocketOptions;

  private readonly receivedSendOperations: ReceivedSendOperations<Buffer | null> = {
    send: (routingId, parts) => {
      if (!routingId) throw new Error('missing routed send target');
      completionOwnerOf(this).sendSync(parts, routingId);
    },
    sendManaged: (routingId, parts) => {
      if (!routingId) throw new Error('missing routed send target');
      return completionOwnerOf(this).submitSend(parts, routingId);
    },
  };

  constructor(ctx: Context) {
    super(ctx, NativeSocketType.STREAM);
    this.options = StreamSocketOptions.create(this);
  }

  send(routingId: RoutingId): SendOperation {
    const target = Buffer.from(normalizeRoutingId(routingId));
    return new RuntimeSendOperation(
      (parts) => completionOwnerOf(this).submitSend(parts, target),
      (parts) => completionOwnerOf(this).sendSync(parts, target)
    );
  }

  recv(result: Received, flags: RecvFlags = RecvFlags.None): boolean {
    let raw;
    try {
      raw = ((flags | 0) & (RecvFlags.DontWait | 0))
        ? native.socketRecvMessageNoWait(this.receiveHandle(), allocateReceiveBuffers)
        : native.socketRecvMessage(this.receiveHandle(), flags | 0, allocateReceiveBuffers);
    } catch (error) {
      throw recvNativeError(error, 'recv failed');
    }
    if (raw == null) return false;
    materializeReceivedInto(result, raw, this.receivedSendOperations);
    return true;
  }

  recvPacket(result: StreamPacket, flags: RecvFlags = RecvFlags.None): boolean {
    if (!(result instanceof StreamPacket)) {
      throw new TypeError('result must be a StreamPacket');
    }
    const state = streamPacketState(result);
    if (state._receiving) throw new Error('StreamPacket is already in use by recvPacket');
    result.close();
    state._receiving = true;
    try {
      const raw = native.socketStreamRecvPacket(this.receiveHandle(), flags | 0, Buffer.allocUnsafe);
      if (raw == null) return false;
      state._routingId = RoutingId.from(raw.routingId);
      state._header = ownMessageWrapper(messageFromNativeBuffer(raw.header), result);
      state._body = ownMessageWrapper(messageFromNativeBuffer(raw.body), result);
      state._unreliable = raw.unreliable;
      return true;
    } catch (error) {
      result.close();
      throw recvNativeError(error, 'stream packet recv failed');
    } finally {
      state._receiving = false;
    }
  }

  configureUdp(
    key: Uint8Array, previousKey: Uint8Array | undefined, protocolId: bigint, publicAddress?: string
  ): void {
    const view = (bytes: Uint8Array) => Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    configCall('STREAM UDP configuration failed', () =>
      native.socketStreamConfigureUdp(getNativeHandle(this), view(key),
        previousKey === undefined ? undefined : view(previousKey), protocolId, publicAddress));
  }

  /** Returns false when Core reports that the connection does not support UDP. */
  sendUnreliable(
    routingId: RoutingId, channel: number, bindingGeneration: number,
    headerLength: number, body: Uint8Array
  ): boolean {
    try {
      return native.socketStreamSendUnreliable(
        getNativeHandle(this), Buffer.from(normalizeRoutingId(routingId)), channel,
        bindingGeneration, headerLength, Buffer.from(body.buffer, body.byteOffset, body.byteLength));
    } catch (error) {
      throw submitNativeError(error, 'STREAM unreliable send failed');
    }
  }

  setRoutingId(routingId: RoutingId): void {
    const normalized = normalizeRoutingId(routingId);
    configCall('routing id set failed', () =>
      native.handleSetRoutingId(getNativeHandle(this), normalized));
  }

  getRoutingId(): RoutingId {
    return RoutingId.from(configCall('routing id get failed', () =>
      native.handleGetRoutingId(getNativeHandle(this)) as Buffer));
  }
}
