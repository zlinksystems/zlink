import {
  decodeStreamWireFrame,
  decodeStreamWireHeader,
  encodeStreamWireFrame,
  encodeStreamWireHeader
} from '@zlink-systems/stream-wire';
import type { RoutingId } from '../../contracts';
import { ServiceWireProtocolError } from './service-wire-m6a-codec';

export interface ServiceSessionBindingIngressPort {
  actorSlot(actorId: string, sessionRid: RoutingId): Promise<number | undefined>;
  submitUnreliableInTurn?(
    actorId: string, sessionRid: RoutingId, frame: Uint8Array, channel: number
  ): Promise<boolean>;
}

export function streamFrameWithActorSlot(frame: Uint8Array, actorSlot: number): Buffer {
  let decodedFrame: ReturnType<typeof decodeStreamWireFrame>;
  let decodedHeader: ReturnType<typeof decodeStreamWireHeader>;
  try {
    decodedFrame = decodeStreamWireFrame(frame);
    decodedHeader = decodeStreamWireHeader(decodedFrame.header);
  } catch (error) {
    if (!(error instanceof Error)) throw error;
    throw new ServiceWireProtocolError(error.message);
  }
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
