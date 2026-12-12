import {
  decodeStreamWireFrame,
  decodeStreamWireHeader,
  encodeStreamWireFrame,
  encodeStreamWireHeader
} from '@zlink-systems/stream-wire';
import type { RoutingId } from '../../contracts';
import type { ZLinkSubmitStatus } from '../messaging/submission-result';
import { ServiceWireProtocolError } from './service-wire-m6a-codec';

export type ZLinkStreamEgressStatus =
  | ZLinkSubmitStatus.Submitted
  | ZLinkSubmitStatus.RouteNotConnected
  | ZLinkSubmitStatus.Shutdown;

export interface ServiceSessionBindingIngressPort {
  actorSlot(actorId: string, sessionRid: RoutingId): Promise<number | undefined>;
  submitUnreliableInTurn?(
    actorId: string,
    sessionRid: RoutingId,
    frame: Uint8Array,
    channel: number
  ): Promise<ZLinkStreamEgressStatus>;
}

export function decodeBoundSessionFrame(frame: Uint8Array) {
  try {
    const { header, payload } = decodeStreamWireFrame(frame);
    return { header: decodeStreamWireHeader(header), payload };
  } catch (error) {
    if (!(error instanceof Error)) throw error;
    throw new ServiceWireProtocolError(error.message);
  }
}

export function streamFrameWithActorSlot(frame: Uint8Array, actorSlot: number): Buffer {
  const { header, payload } = decodeBoundSessionFrame(frame);
  const encoded = encodeStreamWireFrame(encodeStreamWireHeader({ ...header, actorSlot }), payload);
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
