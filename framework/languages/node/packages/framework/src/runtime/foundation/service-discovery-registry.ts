import { routingIdKey } from '../routing-id';
import { inspectRuntime } from '../internal-observation';

export interface FanoutPublisherDescriptor {
  readonly channelName: string;
  readonly publisherRoutingId: string;
  readonly lifecycleGeneration: bigint;
  readonly descriptorRevision: bigint;
  readonly advertisedEndpoint: string;
  readonly state: 'preparing' | 'serving' | 'retiring' | 'stopped' | 'error';
}

interface Current<T> {
  readonly descriptor: T;
  readonly connectionId: string;
}

/** Dedicated fanout discovery state; fanout publishers never reuse RouteMesh peer rows. */
export class ServiceDiscoveryRegistry {
  [inspectRuntime]() {
    return Object.freeze({
      fanoutPublishers: this.fanoutPublishers.size
    });
  }

  private readonly fanoutPublishers = new Map<string, Current<FanoutPublisherDescriptor>>();

  admitFanoutPublisher(descriptor: FanoutPublisherDescriptor, connectionId: string): boolean {
    validateFanout(descriptor);
    return this.admit(
      this.fanoutPublishers,
      `${descriptor.channelName}\0${routingIdKey(descriptor.publisherRoutingId)}`,
      descriptor,
      connectionId
    );
  }

  removeFanoutPublisher(
    channelName: string,
    publisherRoutingId: string,
    connectionId: string
  ): boolean {
    return removeCurrent(
      this.fanoutPublishers,
      `${channelName}\0${routingIdKey(publisherRoutingId)}`,
      connectionId
    );
  }

  fanoutEndpoints(channelName: string): readonly FanoutPublisherDescriptor[] {
    return [...this.fanoutPublishers.values()]
      .map((value) => value.descriptor)
      .filter((value) => value.channelName === channelName && value.state === 'serving')
      .sort((left, right) =>
        routingIdKey(left.publisherRoutingId).localeCompare(routingIdKey(right.publisherRoutingId))
      )
      .map((value) => ({ ...value }));
  }

  private admit<T extends FanoutPublisherDescriptor>(
    rows: Map<string, Current<T>>,
    key: string,
    descriptor: T,
    connectionId: string
  ): boolean {
    requireText(connectionId, 'connectionId');
    const current = rows.get(key);
    if (
      current !== undefined &&
      current.descriptor.lifecycleGeneration === descriptor.lifecycleGeneration &&
      (current.descriptor.descriptorRevision > descriptor.descriptorRevision ||
        (current.descriptor.descriptorRevision === descriptor.descriptorRevision &&
          !sameDescriptor(current.descriptor, descriptor)))
    ) {
      return false;
    }
    rows.set(key, { descriptor: { ...descriptor }, connectionId });
    return true;
  }
}

function sameDescriptor<T extends FanoutPublisherDescriptor>(left: T, right: T): boolean {
  return (
    JSON.stringify({
      ...left,
      publisherRoutingId: routingIdKey(left.publisherRoutingId),
      lifecycleGeneration: left.lifecycleGeneration.toString(),
      descriptorRevision: left.descriptorRevision.toString()
    }) ===
    JSON.stringify({
      ...right,
      publisherRoutingId: routingIdKey(right.publisherRoutingId),
      lifecycleGeneration: right.lifecycleGeneration.toString(),
      descriptorRevision: right.descriptorRevision.toString()
    })
  );
}

function removeCurrent<T>(
  rows: Map<string, Current<T>>,
  key: string,
  connectionId: string
): boolean {
  const current = rows.get(key);
  if (current === undefined || current.connectionId !== connectionId) return false;
  rows.delete(key);
  return true;
}

function validateFanout(descriptor: FanoutPublisherDescriptor): void {
  requireText(descriptor.channelName, 'channelName');
  if (typeof descriptor.publisherRoutingId === 'string')
    requireText(descriptor.publisherRoutingId, 'publisherRoutingId');
  requireText(descriptor.advertisedEndpoint, 'advertisedEndpoint');
  validateRevision(descriptor.lifecycleGeneration, descriptor.descriptorRevision);
}

function validateRevision(lifecycle: bigint, revision: bigint): void {
  if (lifecycle <= 0n || revision <= 0n) {
    throw new RangeError('Lifecycle generation and descriptor revision must be non-zero.');
  }
}

function requireText(value: string, field: string): void {
  if (value.length === 0 || value.includes('\0')) {
    throw new TypeError(`${field} must be non-empty text without NUL.`);
  }
}
