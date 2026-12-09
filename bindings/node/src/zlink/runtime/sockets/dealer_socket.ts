// SPDX-License-Identifier: MPL-2.0

import { RoutingId } from '../../contracts';
import type { RequestOperation, SendOperation } from '../../contracts/messaging';
import { SocketType as NativeSocketType } from '../../contracts/sockets/socket_constants';
import { normalizeRoutingId } from '../core/routing_id';
import type { RuntimeContext as Context } from '../core/context';
import { configCall } from '../errors/native_errors';
import { getNativeHandle } from '../handles/native_handle';
import { completionOwnerOf } from '../messaging/completion_owner';
import { requireNative } from '../native/native';
import { ReceiveSocket, RuntimeRequestOperation, RuntimeSendOperation } from './socket_operations';
import { DealerSocketOptions } from './socket_options';

const native = requireNative();

export class DealerSocket extends ReceiveSocket {
  readonly options: DealerSocketOptions;

  constructor(ctx: Context) {
    super(ctx, NativeSocketType.DEALER);
    this.options = DealerSocketOptions.create(this);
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

  send(): SendOperation {
    return new RuntimeSendOperation(this, null);
  }

  request(): RequestOperation {
    return new RuntimeRequestOperation(
      (parts, timeoutMs) => completionOwnerOf(this).submitRequest(
        parts, null, timeoutMs),
      (parts, timeoutMs) => completionOwnerOf(this).requestSync(
        parts, null, timeoutMs)
    );
  }
}
