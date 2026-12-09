// SPDX-License-Identifier: MPL-2.0

import type { RoutingId } from '../core';
import { closeMessageWrapper, type Message } from './message';

export interface StreamUnreliableInfo {
  readonly channel: number;
  readonly sequence: number;
  readonly bindingGeneration: number;
}

/** Reusable output storage for one STREAM packet. */
export class StreamPacket {
  private _receiving = false;
  private _routingId: RoutingId | null = null;
  private _header: Message | null = null;
  private _unreliable: StreamUnreliableInfo | undefined;
  private _body: Message | null = null;

  get isEmpty(): boolean {
    return !this._receiving
      && this._routingId === null
      && this._header === null
      && this._body === null;
  }

  get routingId(): RoutingId | null { return this._routingId; }
  get header(): Message | null { return this._header; }
  get unreliable(): StreamUnreliableInfo | undefined { return this._unreliable; }
  get body(): Message | null { return this._body; }

  close(): void {
    const header = this._header;
    const body = this._body;
    this._unreliable = undefined;
    this._routingId = null;
    this._header = null;
    this._body = null;
    if (header !== null) {
      closeMessageWrapper(header, this);
    }
    if (body !== null) {
      closeMessageWrapper(body, this);
    }
  }
}

interface StreamPacketState {
  _receiving: boolean;
  _unreliable: StreamUnreliableInfo | undefined;
  _routingId: RoutingId | null;
  _header: Message | null;
  _body: Message | null;
}

/** @internal */
export function streamPacketState(packet: StreamPacket): StreamPacketState {
  return packet as unknown as StreamPacketState;
}
