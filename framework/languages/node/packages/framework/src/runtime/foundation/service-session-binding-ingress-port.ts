import type { RoutingId } from '../../contracts';
import type { Message } from '../../contracts/Common/Message';
import type { ZLinkSubmitResult } from '../messaging/submission-result';

export interface ServiceSessionBindingIngressPort {
  actorSlot(actorId: string, sessionRid: RoutingId): Promise<number | undefined>;
  unreliableTarget?(actorId: string, sessionRid: RoutingId): Promise<{
    readonly actorSlot?: number;
    readonly context: {
      readonly stream: {
        submitRaw(payload: Message, channel: number): Promise<ZLinkSubmitResult>;
      };
    };
  } | undefined>;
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
