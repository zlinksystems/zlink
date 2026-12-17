import type { RoutingId } from '../../contracts';
import type { ZLinkUnencodedStreamFrame } from '../streams/protocol';
export interface ServiceSessionBindingIngressPort {
  actorSlot(actorId: string, sessionRid: RoutingId): Promise<number | undefined>;
  submitUnreliable?(
    actorId: string,
    sessionRid: RoutingId,
    frame: ZLinkUnencodedStreamFrame,
    channel: number
  ): Promise<boolean>;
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
