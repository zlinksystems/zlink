import { isIP } from 'node:net';
import { ZLINK_MAX_SPOT_ID_BYTES } from '../Common/CoreTypes';
import type {
  Type,
  ZLinkSpot,
  ZLinkStreamCompressionOptions,
  ZLinkStreamCompressionCodec
} from '../../contracts';
import { ZLinkConfigurationException } from './ConfigurationException';
import { decodeAdmissionQueueKey } from './AdmissionQueueKey';
import { copyRouteInternalState, markRouteTransportDeclared } from './RouteChannelInternalState';
import type {
  ZLinkChannelOptions,
  ZLinkConnectTokenVerificationOptions,
  ZLinkFrameworkRegistration,
  ZLinkFrameworkRegistrationOptions,
  ZLinkLocationRegistration,
  ZLinkRouteChannelOptions,
  ZLinkSpotNodeOptions,
  ZLinkStreamNodeOptions,
  ZLinkWorkerOptions
} from './RegistrationTypes';
import type { ZLinkNetworkOptions } from './Builders';
import { normalizeEndpoint, parseEndpointHostPort } from './EndpointNotation';
import { isValidListenerPort } from './RegistrationBuilderPolicy';
import {
  defaultWorkerMaxThreads,
  nodeEffectiveProcessorCount,
  DEFAULT_STREAM_NODE_MAX_MESSAGE_SIZE,
  DEFAULT_STREAM_HEARTBEAT_INTERVAL_MS,
  DEFAULT_STREAM_HEARTBEAT_TIMEOUT_MS,
  DEFAULT_STREAM_IDLE_TIMEOUT_MS,
  DEFAULT_WORKER_IDLE_TIMEOUT_MS,
  DEFAULT_WORKER_MIN_THREADS
} from './InternalDefaults';

export function normalizeWorkerOptions(
  value: ZLinkFrameworkRegistrationOptions['worker']
): ZLinkWorkerOptions | undefined {
  if (value === undefined) return undefined;
  const partial = value as Partial<ZLinkWorkerOptions>;
  return {
    minThreads: partial.minThreads ?? DEFAULT_WORKER_MIN_THREADS,
    maxThreads: partial.maxThreads ?? defaultWorkerMaxThreads(),
    idleTimeoutMs: partial.idleTimeoutMs ?? DEFAULT_WORKER_IDLE_TIMEOUT_MS
  };
}

export function normalizeNetworkOptions(
  value: ZLinkFrameworkRegistrationOptions['network']
): ZLinkNetworkOptions {
  return {
    bindHost: value?.bindHost ?? '127.0.0.1',
    ...(value?.advertiseHost === undefined ? {} : { advertiseHost: value.advertiseHost })
  };
}

export function toChannelMap(
  channels: ZLinkFrameworkRegistrationOptions['channels'],
  network: ZLinkNetworkOptions
): Map<string, ZLinkChannelOptions> {
  return new Map(
    Object.entries(channels ?? {}).map(([name, channel]) => {
      const server =
        channel.server === undefined ? undefined : normalizeListener(channel.server, network);
      const publisher =
        channel.publisher === undefined ? undefined : normalizeListener(channel.publisher, network);
      // In-place: channel.client/subscriber.manualConnections can be the same
      // array a live RuntimeEndpointConnections handle mutates, so this must
      // not replace the array or the containing client/subscriber object.
      normalizeEndpointList(channel.client?.manualConnections);
      normalizeEndpointList(channel.subscriber?.manualConnections);
      return [
        name,
        {
          ...channel,
          ...(server === undefined ? {} : { server }),
          ...(publisher === undefined ? {} : { publisher }),
          requestTimeoutMs: normalizeOptionalPositiveInteger(
            channel.requestTimeoutMs,
            `${name}.requestTimeoutMs`
          )
        }
      ];
    })
  );
}

export function normalizeStreamLiveness(
  options: ZLinkStreamNodeOptions
): Required<
  Pick<ZLinkStreamNodeOptions, 'heartbeatIntervalMs' | 'heartbeatTimeoutMs' | 'idleTimeoutMs'>
> {
  const heartbeatIntervalMs = options.heartbeatIntervalMs ?? DEFAULT_STREAM_HEARTBEAT_INTERVAL_MS;
  const heartbeatTimeoutMs = options.heartbeatTimeoutMs ?? DEFAULT_STREAM_HEARTBEAT_TIMEOUT_MS;
  const idleTimeoutMs = options.idleTimeoutMs ?? DEFAULT_STREAM_IDLE_TIMEOUT_MS;
  if (!Number.isFinite(heartbeatIntervalMs) || heartbeatIntervalMs <= 0)
    throw new ZLinkConfigurationException('STREAM heartbeat interval must be positive.');
  if (!Number.isFinite(heartbeatTimeoutMs) || heartbeatTimeoutMs <= 0)
    throw new ZLinkConfigurationException('STREAM heartbeat timeout must be positive.');
  if (heartbeatTimeoutMs <= heartbeatIntervalMs)
    throw new ZLinkConfigurationException(
      'STREAM heartbeat timeout must be greater than interval.'
    );
  if (!Number.isFinite(idleTimeoutMs) || idleTimeoutMs < 0)
    throw new ZLinkConfigurationException('STREAM idle timeout must not be negative.');
  return { heartbeatIntervalMs, heartbeatTimeoutMs, idleTimeoutMs };
}

export function normalizeStreamAuthenticationAdmission(options: ZLinkStreamNodeOptions): {
  readonly authenticationPacketName?: string;
  readonly maxConcurrentAuthentications: number;
  readonly authenticationRetryDelayMs: number;
  readonly admissionQueueEnabled: boolean;
  readonly admissionQueueKey?: string;
  readonly admissionQueuePreviousKey?: string;
  readonly admissionQueueMeshName?: string;
  readonly admissionGlobalLimit?: number;
} {
  const authenticationPacketName = options.authenticationPacketName;
  if (
    authenticationPacketName !== undefined &&
    (typeof authenticationPacketName !== 'string' || authenticationPacketName.trim().length === 0)
  ) {
    throw new ZLinkConfigurationException('STREAM authentication packet name is empty.');
  }
  const admissionQueueEnabled = options.admissionQueueEnabled;
  if (admissionQueueEnabled !== undefined && typeof admissionQueueEnabled !== 'boolean') {
    throw new ZLinkConfigurationException('STREAM admissionQueueEnabled must be a boolean.');
  }
  const enabled = admissionQueueEnabled === true;
  const admissionQueueKey = enabled ? options.admissionQueueKey : undefined;
  const admissionQueuePreviousKey = enabled ? options.admissionQueuePreviousKey : undefined;
  const admissionQueueMeshName = enabled ? options.admissionQueueMeshName : undefined;
  const admissionGlobalLimit = enabled ? options.admissionGlobalLimit : undefined;
  if (enabled) {
    if (authenticationPacketName === undefined) {
      throw new ZLinkConfigurationException(
        'STREAM authenticationPacketName is required when the admission queue is enabled.'
      );
    }
    decodeAdmissionQueueKey(admissionQueueKey, 'admissionQueueKey');
    if (admissionQueuePreviousKey !== undefined) {
      decodeAdmissionQueueKey(admissionQueuePreviousKey, 'admissionQueuePreviousKey');
    }
  }
  const upperBound = 2_147_483_647;
  for (const [key, value] of [
    ['maxConcurrentAuthentications', options.maxConcurrentAuthentications],
    ['authenticationRetryDelayMs', options.authenticationRetryDelayMs],
    ['admissionGlobalLimit', admissionGlobalLimit]
  ] as const) {
    if (value !== undefined && (!Number.isInteger(value) || value < 1 || value > upperBound)) {
      throw new ZLinkConfigurationException(`STREAM ${key} must be an integer in 1..2147483647.`);
    }
  }
  return {
    authenticationPacketName,
    maxConcurrentAuthentications:
      options.maxConcurrentAuthentications ??
      Math.min(Number(nodeEffectiveProcessorCount()) * 8, upperBound),
    authenticationRetryDelayMs: options.authenticationRetryDelayMs ?? 500,
    admissionQueueEnabled: enabled,
    admissionQueueKey,
    admissionQueuePreviousKey,
    admissionQueueMeshName,
    admissionGlobalLimit
  };
}

function normalizeConnectTokenVerification(
  stream: ZLinkStreamNodeOptions
): ZLinkConnectTokenVerificationOptions | undefined {
  const options = stream.connectTokenVerification;
  if (options?.enabled !== true) return undefined;

  const { key, previousKey, protocolId, spotAddress } = options;
  if (
    !(key instanceof Uint8Array) ||
    key.length !== 32 ||
    (previousKey !== undefined &&
      (!(previousKey instanceof Uint8Array) || previousKey.length !== 32)) ||
    typeof protocolId !== 'bigint' ||
    BigInt.asUintN(64, protocolId) !== protocolId ||
    typeof spotAddress !== 'string' ||
    !isCanonicalSpotAddress(spotAddress)
  ) {
    throw new ZLinkConfigurationException('Invalid STREAM connect token verification settings.');
  }
  if (stream.authenticationPacketName === undefined) {
    throw new ZLinkConfigurationException(
      'STREAM authenticationPacketName is required for connect token verification.'
    );
  }
  return {
    enabled: true,
    key: Uint8Array.from(key),
    previousKey: previousKey === undefined ? undefined : Uint8Array.from(previousKey),
    protocolId,
    spotAddress
  };
}

function isCanonicalSpotAddress(address: string): boolean {
  const parts = /^(\[[^\]]+\]|[^:]+):([1-9][0-9]{0,4})$/.exec(address);
  if (parts === null || parts[0] !== address || !isValidListenerPort(Number(parts[2])))
    return false;
  const host = parts[1]!;
  if (!host.startsWith('[')) return isIP(host) === 4;
  const ip = host.slice(1, -1);
  if (isIP(ip) !== 6 || ip.includes('%')) return false;
  if (ip.startsWith('::ffff:') && isIP(ip.slice(7)) === 4) return true;
  const canonical = new URL(`http://${host}`).hostname;
  return !canonical.startsWith('[::ffff:') && canonical === host;
}

export function toStreamNodeMap(
  streamNodes: ZLinkFrameworkRegistrationOptions['streamNodes'],
  network: ZLinkNetworkOptions
): Map<string, ZLinkStreamNodeOptions> {
  let hostAdmission: ReturnType<typeof normalizeStreamAuthenticationAdmission> | undefined;
  return new Map(
    Object.entries(streamNodes ?? {}).map(([name, streamNode]) => {
      const normalized = normalizeListener(streamNode, network);
      const admission = normalizeStreamAuthenticationAdmission(streamNode);
      const connectTokenVerification = normalizeConnectTokenVerification(streamNode);
      const fallbackEndpoint =
        streamNode.fallbackEndpoint === undefined
          ? undefined
          : normalizeEndpoint(streamNode.fallbackEndpoint);
      const udp = normalized.bind.startsWith('udp://');
      const udpBind = udp ? parseEndpointHostPort(normalized.bind, 'udp', 'none') : undefined;
      if (udp) {
        if (udpBind === undefined || !isValidListenerPort(udpBind.port)) {
          throw new ZLinkConfigurationException('STREAM UDP bind requires a host and port.');
        }
        const fallback =
          fallbackEndpoint === undefined
            ? undefined
            : (parseEndpointHostPort(fallbackEndpoint, 'tls', 'path') ??
              parseEndpointHostPort(fallbackEndpoint, 'wss', 'path'));
        if (fallback === undefined || fallback.port === 0 || !isValidListenerPort(fallback.port)) {
          throw new ZLinkConfigurationException(
            'STREAM UDP bind requires a TLS or WSS fallback endpoint.'
          );
        }
        if (connectTokenVerification === undefined) {
          throw new ZLinkConfigurationException(
            'STREAM UDP bind requires connect token verification.'
          );
        }
      } else if (fallbackEndpoint !== undefined) {
        throw new ZLinkConfigurationException('STREAM fallback endpoint requires a UDP bind.');
      }
      if (admission.admissionQueueEnabled && (name.length === 0 || Buffer.byteLength(name) > 255)) {
        throw new ZLinkConfigurationException(
          'STREAM registration name must be 1 to 255 UTF-8 bytes when admission queue is enabled.'
        );
      }
      hostAdmission ??= admission;
      if (
        hostAdmission.authenticationPacketName !== admission.authenticationPacketName ||
        hostAdmission.maxConcurrentAuthentications !== admission.maxConcurrentAuthentications ||
        hostAdmission.authenticationRetryDelayMs !== admission.authenticationRetryDelayMs ||
        hostAdmission.admissionQueueEnabled !== admission.admissionQueueEnabled ||
        hostAdmission.admissionQueueKey !== admission.admissionQueueKey ||
        hostAdmission.admissionQueuePreviousKey !== admission.admissionQueuePreviousKey ||
        hostAdmission.admissionQueueMeshName !== admission.admissionQueueMeshName ||
        hostAdmission.admissionGlobalLimit !== admission.admissionGlobalLimit
      ) {
        throw new ZLinkConfigurationException(
          'STREAM authentication admission settings must match across the host.'
        );
      }
      return [
        name,
        {
          ...normalized,
          ...(udpBind === undefined ? {} : { bindHost: udpBind.host, port: udpBind.port }),
          ...normalizeStreamLiveness(streamNode),
          ...admission,
          fallbackEndpoint,
          ...(connectTokenVerification === undefined ? {} : { connectTokenVerification }),
          maxMessageSize: streamNode.maxMessageSize ?? DEFAULT_STREAM_NODE_MAX_MESSAGE_SIZE
        }
      ];
    })
  );
}

export function toRouteChannelOptions(
  options: ZLinkFrameworkRegistrationOptions
): Map<string, ZLinkRouteChannelOptions> {
  const routeOptions = new Map<string, ZLinkRouteChannelOptions>();
  for (const routeChannel of options.routeChannels ?? []) {
    if (typeof routeChannel === 'string') {
      routeOptions.set(routeChannel, { routerChannelId: routeChannel });
      continue;
    }
    const normalized = {
      ...routeChannel,
      manualConnections: normalizeEndpointList(routeChannel.manualConnections),
      requestTimeoutMs: normalizeOptionalPositiveInteger(
        routeChannel.requestTimeoutMs,
        `${routeChannel.routerChannelId}.requestTimeoutMs`
      )
    } as ZLinkRouteChannelOptions;
    copyRouteInternalState(routeChannel, normalized);
    routeOptions.set(routeChannel.routerChannelId, normalized);
  }
  for (const [channelName, channel] of Object.entries(options.channels ?? {})) {
    if (channel.routeMesh === undefined) {
      continue;
    }
    if (routeOptions.has(channelName)) {
      throw new ZLinkConfigurationException(
        `Route mesh channel '${channelName}' is already registered.`
      );
    }
    const routeChannel = {
      routerChannelId: channelName,
      ...channel.routeMesh,
      manualConnections: normalizeEndpointList(channel.routeMesh.manualConnections),
      requestTimeoutMs: normalizeOptionalPositiveInteger(
        channel.routeMesh.requestTimeoutMs,
        `${channelName}.routeMesh.requestTimeoutMs`
      )
    } as ZLinkRouteChannelOptions;
    markRouteTransportDeclared(routeChannel);
    copyRouteInternalState(channel.routeMesh, routeChannel);
    routeOptions.set(channelName, routeChannel);
  }
  return routeOptions;
}

export function requirePositiveInteger(label: string, value: number | undefined): void {
  if (value === undefined) {
    return;
  }
  if (!Number.isInteger(value) || value <= 0) {
    throw new ZLinkConfigurationException(`${label} must be a positive integer.`);
  }
}

export function normalizeOptionalPositiveInteger(
  value: number | undefined,
  label: string
): number | undefined {
  requirePositiveInteger(label, value);
  return value;
}

export function hasSpotNode(registration: ZLinkFrameworkRegistration): boolean {
  return registration.spotNodes.size > 0;
}

export function hasActorManager(registration: ZLinkFrameworkRegistration): boolean {
  const hasObjectCapability = [...registration.spotNodes.values()].some(
    (node) =>
      node.objectRole === 'client' ||
      node.objectRole === 'server' ||
      (node.actorFactories instanceof Map
        ? node.actorFactories.size > 0
        : Object.keys(node.actorFactories ?? {}).length > 0) ||
      Object.keys(node.actorFactoryRegistrations ?? {}).length > 0
  );
  return (
    hasObjectCapability &&
    (registration.locations.useInMemoryStores || registration.locations.storeInstance !== undefined)
  );
}

export function hasSpotPublisherClient(registration: ZLinkFrameworkRegistration): boolean {
  return registration.spotPublisherClients.size > 0;
}

export function toTypeMap(value: ZLinkSpotNodeOptions['actorFactories']): Map<string, Type> {
  if (value === undefined) {
    return new Map();
  }
  if (value instanceof Map) {
    return new Map(value);
  }
  return new Map(Object.entries(value));
}

export function typeMapToRecord(
  value: ZLinkSpotNodeOptions['actorFactories']
): Record<string, Type> {
  if (value === undefined) {
    return {};
  }
  if (isTypeMap(value)) {
    return Object.fromEntries(value) as Record<string, Type>;
  }
  return { ...(value as Readonly<Record<string, Type>>) };
}

function isTypeMap(value: ZLinkSpotNodeOptions['actorFactories']): value is Map<string, Type> {
  return value instanceof Map;
}

export function actorFactoriesFromSpotNodes(
  spotNodes: ReadonlyMap<string, ZLinkSpotNodeOptions>
): Map<string, Type> {
  const actorCapableNodes = [...spotNodes.values()].filter(
    (spotNode) => toTypeMap(spotNode.actorFactories).size > 0
  );
  if (actorCapableNodes.length === 0) {
    return new Map();
  }
  return toTypeMap(actorCapableNodes[0].actorFactories);
}

export function toSpotNodeMap(
  value: ZLinkFrameworkRegistrationOptions['spotNodes'],
  network: ZLinkNetworkOptions
): Map<string, ZLinkSpotNodeOptions> {
  if (value === undefined) {
    return new Map();
  }
  if (!Array.isArray(value)) {
    return new Map(
      Object.entries(value).map(([name, spotNode]) => [
        name,
        normalizeSpotNodeOptions(spotNode, network)
      ])
    );
  }
  return new Map(
    value.map((spotNode) => {
      if (typeof spotNode === 'string') {
        return [spotNode, normalizeSpotNodeOptions({}, network)];
      }
      const { name, ...options } = spotNode;
      return [name, normalizeSpotNodeOptions(options, network)];
    })
  );
}

function normalizeSpotNodeOptions(
  spotNode: ZLinkSpotNodeOptions,
  network: ZLinkNetworkOptions
): ZLinkSpotNodeOptions {
  const router =
    spotNode.router === undefined ? undefined : normalizeListener(spotNode.router, network);
  return {
    ...spotNode,
    router:
      router === undefined
        ? undefined
        : {
            ...router,
            routingId: router.routingId ?? spotNode.routingId,
            manualConnections: normalizeEndpointList(router.manualConnections),
            manualPeerConnections: normalizeManualPeerConnections(router.manualPeerConnections)
          },
    pubSub:
      spotNode.pubSub === undefined
        ? undefined
        : {
            ...spotNode.pubSub,
            routingId: spotNode.pubSub.routingId ?? spotNode.routingId,
            manualConnections: normalizeEndpointList(spotNode.pubSub.manualConnections)
          }
  };
}

function normalizeListener<
  T extends {
    readonly bind?: string;
    readonly bindHost?: string;
    readonly advertiseHost?: string;
    readonly port?: number;
  }
>(
  listener: T,
  network: ZLinkNetworkOptions
): T & {
  readonly bind: string;
  readonly bindHost?: string;
  readonly port: number;
} {
  const usesConfiguredEndpoint = listener.bind !== undefined && listener.port === undefined;
  const port = listener.port ?? (usesConfiguredEndpoint ? endpointPort(listener.bind!) : 0);
  const bindHost =
    listener.bindHost ?? (usesConfiguredEndpoint ? endpointHost(listener.bind!) : network.bindHost);
  const bind = usesConfiguredEndpoint
    ? normalizeEndpoint(listener.bind!)
    : tcpEndpoint(bindHost ?? network.bindHost, port);
  return {
    ...listener,
    bind,
    bindHost,
    port,
    ...(listener.advertiseHost !== undefined
      ? { advertiseHost: listener.advertiseHost }
      : network.advertiseHost === undefined
        ? {}
        : { advertiseHost: network.advertiseHost })
  };
}

/**
 * Normalizes a declaratively-configured list of manual-connection endpoints
 * (e.g. `channel.client.manualConnections`, `routeChannel.manualConnections`,
 * `spotNode.router.manualConnections`) at the point the application hands
 * them to the framework, so every later comparison/dedup can use plain
 * string equality.
 *
 * Normalizes in place and preserves array identity when possible: this
 * array can be the very array `RuntimeEndpointConnections`/builder handles
 * mutate at runtime (see its constructor comment), so returning a copy
 * would silently detach live `connect()`/`disconnect()` calls from the
 * registered configuration. Only builds a new array when the input isn't a
 * plain extensible array (frozen/sealed/external readonly).
 */
function normalizeEndpointList<T extends readonly string[] | undefined>(endpoints: T): T {
  if (endpoints === undefined) return endpoints;
  if (Array.isArray(endpoints) && Object.isExtensible(endpoints)) {
    const mutable = endpoints as string[];
    for (let index = 0; index < mutable.length; index += 1) {
      mutable[index] = normalizeEndpoint(mutable[index]);
    }
    return endpoints;
  }
  return endpoints.map(normalizeEndpoint) as unknown as T;
}

function normalizeManualPeerConnections<T extends { readonly endpoint: string }>(
  peers: readonly T[] | undefined
): readonly T[] | undefined {
  if (peers === undefined) return undefined;
  return peers.map((peer) => ({ ...peer, endpoint: normalizeEndpoint(peer.endpoint) }));
}

function tcpEndpoint(host: string, port: number): string {
  const endpointHost = host.includes(':') && !host.startsWith('[') ? `[${host}]` : host;
  return normalizeEndpoint(`tcp://${endpointHost}:${port}`);
}

function endpointHost(endpoint: string): string | undefined {
  return parseEndpointHostPort(endpoint, 'tcp')?.host;
}

function endpointPort(endpoint: string): number {
  return parseEndpointHostPort(endpoint, 'tcp')?.port ?? 0;
}

export function toSpotFactorySet(
  rootFactories: readonly Type<ZLinkSpot>[] | undefined,
  spotNodes: ReadonlyMap<string, ZLinkSpotNodeOptions>
): Set<Type<ZLinkSpot>> {
  const factories = new Set(rootFactories ?? []);
  for (const spotNode of spotNodes.values()) {
    for (const spotFactory of spotNode.spotFactories ?? []) {
      factories.add(spotFactory);
    }
  }
  return factories;
}

export function toSpotPublisherClientSet(
  explicitClients: readonly string[] | undefined,
  spotNodes: ReadonlyMap<string, ZLinkSpotNodeOptions>
): Set<string> {
  const clients = new Set(explicitClients ?? []);
  for (const spotNodeName of spotNodes.keys()) {
    clients.add(spotNodeName);
  }
  return clients;
}

export function channelNamesWith(
  channels: ZLinkFrameworkRegistrationOptions['channels'],
  predicate: (channel: ZLinkChannelOptions) => boolean
): Set<string> {
  const names = new Set<string>();
  for (const [name, channel] of Object.entries(channels ?? {})) {
    if (predicate(channel)) {
      names.add(name);
    }
  }
  return names;
}

export function normalizeStreamCompression(
  value: ZLinkFrameworkRegistrationOptions['streamCompression']
): ZLinkStreamCompressionOptions | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (value.disabled === true && value.codec !== undefined) {
    throw new ZLinkConfigurationException(
      'STREAM compression codec cannot be set when compression is disabled.'
    );
  }
  if (value.codec !== undefined && !isStreamCompressionCodec(value.codec)) {
    throw new ZLinkConfigurationException(
      'STREAM compression codec must provide compress and decompress functions.'
    );
  }
  return {
    disabled: value.disabled,
    codec: value.codec
  };
}

export function isStreamCompressionCodec(value: unknown): value is ZLinkStreamCompressionCodec {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as { compress?: unknown }).compress === 'function' &&
    typeof (value as { decompress?: unknown }).decompress === 'function'
  );
}

export function normalizeLocationRegistration(
  value: ZLinkFrameworkRegistrationOptions['locations']
): ZLinkLocationRegistration {
  return {
    useInMemoryStores: value?.useInMemoryStores === true,
    storeInstance: value?.storeInstance,
    relocationStoreInstance: value?.relocationStoreInstance,
    options: value?.options === undefined ? {} : { ...value.options }
  };
}

export function resolveSpotNodeObjectRole(
  spotNode: ZLinkSpotNodeOptions
): 'none' | 'client' | 'server' {
  if (spotNode.objectRole !== undefined) return spotNode.objectRole;
  const hasLegacyObjectFactories =
    (spotNode.spotFactories?.length ?? 0) > 0 ||
    Object.keys(spotNode.instanceSpotFactories ?? {}).length > 0 ||
    (spotNode.actorFactories instanceof Map
      ? spotNode.actorFactories.size
      : Object.keys(spotNode.actorFactories ?? {}).length) > 0;
  return hasLegacyObjectFactories ? 'server' : 'none';
}

export const admissionQueueSpotType = '$zlink.AdmissionQueue';

export function selectAdmissionQueueMesh(
  stream: ZLinkStreamNodeOptions | undefined,
  meshes: ReadonlyMap<string, ZLinkSpotNodeOptions>
): { readonly meshName: string; readonly spotId: string } | undefined {
  if (stream?.admissionQueueEnabled !== true) return undefined;
  if (meshes.size === 0) {
    throw new ZLinkConfigurationException('STREAM admission queue requires a MeshNode.');
  }
  const meshName =
    stream.admissionQueueMeshName ?? (meshes.size === 1 ? meshes.keys().next().value : undefined);
  if (meshName === undefined) {
    throw new ZLinkConfigurationException(
      'Mesh selection is required for the STREAM admission queue.'
    );
  }
  if (!meshes.has(meshName)) {
    throw new ZLinkConfigurationException(
      'STREAM admissionQueueMeshName must select a registered MeshNode.'
    );
  }
  const spotId = `$zlink.admission-queue/${meshName}`;
  if (Buffer.byteLength(spotId) > ZLINK_MAX_SPOT_ID_BYTES) {
    throw new ZLinkConfigurationException('STREAM admission queue SpotId is too long.');
  }
  return { meshName, spotId };
}
