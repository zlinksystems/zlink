import {
  decodeStreamWireFrame,
  decodeStreamWireHeader,
  encodeStreamWireFrame,
  encodeStreamWireHeader
} from '@zlink-systems/stream-wire';
import type { RoutingId } from '../../contracts';

export interface ServiceSessionBindingIngressPort {
  actorSlot(actorId: string, sessionRid: RoutingId): Promise<number | undefined>;
  submitUnreliableInTurn?(
    actorId: string, sessionRid: RoutingId, frame: Uint8Array, channel: number
  ): Promise<boolean>;
}

export function streamFrameWithActorSlot(frame: Uint8Array, actorSlot: number): Buffer {
  const decodedFrame = decodeStreamWireFrame(frame);
  const decodedHeader = decodeStreamWireHeader(decodedFrame.header);
  const encoded = encodeStreamWireFrame(
    encodeStreamWireHeader({ ...decodedHeader, actorSlot }),
    decodedFrame.payload
  );
  return Buffer.from(encoded.buffer, encoded.byteOffset, encoded.byteLength);
}

const ports = new WeakMap<object, ServiceSessionBindingIngressPort>();

export function registerServiceSessionBindingIngressPort(
  service: object,
  port: ServiceSessionBindingIngressPort
): void {
  ports.set(service, port);
}

export function serviceSessionBindingIngressPortIfRegistered(
  service: object
): ServiceSessionBindingIngressPort | undefined {
  return ports.get(service);
}
