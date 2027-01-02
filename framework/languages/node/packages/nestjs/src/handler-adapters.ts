import type { ZLinkHandlerMessageType } from './framework-integration-contracts';
import type { InjectionToken } from '@nestjs/common';
import { ContextIdFactory, ModuleRef } from '@nestjs/core';
import type {
  Type,
  ZLinkMessageContext,
  ZLinkPublishMessageContext,
  ZLinkRouteMessageContext
} from '@zlink-systems/framework';
import type { ZLinkChannelOptions } from './framework-integration-contracts';
import { framework } from './framework-loader';
import type { ZLinkNestManualHandlerOptions } from './contracts';
import type { ZLinkNestHandlerMetadata } from './handler-metadata';
import type { DiscoveredNestProvider } from './provider-discovery';
import { currentNestDispatchContext } from './dispatch-scope';
import {
  registeredNestHandlerFactory,
  type NestHandlerFactory,
  type NestHandlerFactories
} from './providers';

export function createDiscoveredRequestHandlers(
  providerRefs: readonly DiscoveredNestProvider[],
  handlerGroups: readonly string[] | undefined,
  moduleRef: ModuleRef,
  factories: NestHandlerFactories = new Map()
): NonNullable<ZLinkChannelOptions['requestHandlers']> {
  return createDiscoveredHandlerRegistrations(
    providerRefs,
    handlerGroups,
    'request',
    moduleRef,
    factories,
    (ref, metadata, factory) => ({
      handle(payload: Buffer, context: ZLinkMessageContext) {
        const result = invokeDiscoveredHandler(moduleRef, ref, metadata, factory, payload, context);
        if (metadata.encodeResult === undefined) return result;
        return isPromiseLike(result)
          ? result.then((value) => metadata.encodeResult!(value, context))
          : metadata.encodeResult(result, context);
      }
    })
  );
}

export function createDiscoveredSendHandlers(
  providerRefs: readonly DiscoveredNestProvider[],
  handlerGroups: readonly string[] | undefined,
  moduleRef: ModuleRef,
  factories: NestHandlerFactories = new Map()
): NonNullable<NonNullable<ZLinkChannelOptions['routeMesh']>['sendHandlers']> {
  return createDiscoveredHandlerRegistrations(
    providerRefs,
    handlerGroups,
    'send',
    moduleRef,
    factories,
    (ref, metadata, factory) => ({
      handle(payload: Buffer, context: ZLinkRouteMessageContext) {
        const result = invokeDiscoveredHandler(moduleRef, ref, metadata, factory, payload, context);
        return isPromiseLike(result) ? result.then(() => undefined) : undefined;
      }
    })
  );
}

export function createDiscoveredChannelSendHandlers(
  providerRefs: readonly DiscoveredNestProvider[],
  handlerGroups: readonly string[] | undefined,
  moduleRef: ModuleRef,
  factories: NestHandlerFactories = new Map()
): NonNullable<ZLinkChannelOptions['sendHandlers']> {
  return createDiscoveredHandlerRegistrations(
    providerRefs,
    handlerGroups,
    'send',
    moduleRef,
    factories,
    (ref, metadata, factory) => ({
      handle(payload: Buffer, context: ZLinkMessageContext) {
        const result = invokeDiscoveredHandler(moduleRef, ref, metadata, factory, payload, context);
        return isPromiseLike(result) ? result.then(() => undefined) : undefined;
      }
    })
  );
}

export function createDiscoveredPublishHandlers(
  providerRefs: readonly DiscoveredNestProvider[],
  handlerGroups: readonly string[] | undefined,
  moduleRef: ModuleRef,
  factories: NestHandlerFactories = new Map()
): NonNullable<ZLinkChannelOptions['publishHandlers']> {
  return createDiscoveredHandlerRegistrations(
    providerRefs,
    handlerGroups,
    'publish',
    moduleRef,
    factories,
    (ref, metadata, factory) => ({
      handle(payload: Buffer, context: ZLinkPublishMessageContext) {
        const result = invokeDiscoveredHandler(moduleRef, ref, metadata, factory, payload, context);
        return isPromiseLike(result) ? result.then(() => undefined) : undefined;
      }
    })
  );
}

export function createManualRequestHandlers(
  handlerTypes: readonly ZLinkNestManualHandlerOptions[] | undefined,
  moduleRef: ModuleRef,
  factories: NestHandlerFactories = new Map()
): NonNullable<ZLinkChannelOptions['requestHandlers']> {
  return createManualHandlerRegistrations<ZLinkMessageContext, unknown>(
    handlerTypes,
    moduleRef,
    factories,
    (result) => result
  );
}

export function createManualPublishHandlers(
  handlerTypes: readonly ZLinkNestManualHandlerOptions[] | undefined,
  moduleRef: ModuleRef,
  factories: NestHandlerFactories = new Map()
): NonNullable<ZLinkChannelOptions['publishHandlers']> {
  return createManualHandlerRegistrations<ZLinkPublishMessageContext, void>(
    handlerTypes,
    moduleRef,
    factories,
    () => undefined
  );
}

export function createManualSendHandlers(
  handlerTypes: readonly ZLinkNestManualHandlerOptions[] | undefined,
  moduleRef: ModuleRef,
  factories: NestHandlerFactories = new Map()
): NonNullable<ZLinkChannelOptions['sendHandlers']> {
  return createManualHandlerRegistrations<ZLinkMessageContext, void>(
    handlerTypes,
    moduleRef,
    factories,
    () => undefined
  );
}

type ManualHandlerContext =
  ZLinkMessageContext | ZLinkRouteMessageContext | ZLinkPublishMessageContext;

function createManualHandlerRegistrations<TContext extends ManualHandlerContext, TResult>(
  handlerTypes: readonly ZLinkNestManualHandlerOptions[] | undefined,
  moduleRef: ModuleRef,
  factories: NestHandlerFactories,
  result: (value: unknown) => TResult
): Array<{
  readonly packetName: string;
  readonly messageType?: ZLinkHandlerMessageType;
  readonly handler: {
    handle(payload: Buffer, context: TContext): TResult | Promise<TResult>;
  };
}> {
  return (handlerTypes ?? []).map((registration) => {
    const factory = registeredNestHandlerFactory(factories, registration.handlerType, moduleRef);
    const messageType = framework.resolveHandlerMessageType(registration.handlerType);
    return {
      packetName: registration.packetName,
      ...(messageType === undefined ? {} : { messageType }),
      handler: {
        handle(payload: Buffer, context: TContext): TResult | Promise<TResult> {
          const invocation = invokeManualHandler(
            moduleRef,
            registration.handlerType,
            factory,
            payload,
            context
          );
          return isPromiseLike(invocation) ? invocation.then(result) : result(invocation);
        }
      }
    };
  });
}

function createDiscoveredHandlerRegistrations<THandler>(
  providerRefs: readonly DiscoveredNestProvider[],
  handlerGroups: readonly string[] | undefined,
  kind: string,
  moduleRef: ModuleRef,
  factories: NestHandlerFactories,
  createHandler: (
    ref: DiscoveredNestProvider,
    metadata: ZLinkNestHandlerMetadata,
    factory: NestHandlerFactory
  ) => THandler
): Array<{
  readonly packetName: string;
  readonly messageType?: ZLinkHandlerMessageType;
  readonly handler: THandler;
}> {
  const descriptors = createDiscoveredHandlerDescriptors(providerRefs, handlerGroups, kind);
  return descriptors.map(({ ref, metadata }) => {
    const messageType = framework.resolveHandlerMessageType(ref.handlerKey as Type);
    return {
      packetName: metadata.packetName,
      ...(messageType === undefined ? {} : { messageType }),
      handler: createHandler(
        ref,
        metadata,
        registeredNestHandlerFactory(factories, ref.handlerKey as Type, moduleRef, ref.token)
      )
    };
  });
}

function createDiscoveredHandlerDescriptors(
  providerRefs: readonly DiscoveredNestProvider[],
  handlerGroups: readonly string[] | undefined,
  kind: string
): Array<{ readonly ref: DiscoveredNestProvider; readonly metadata: ZLinkNestHandlerMetadata }> {
  if ((handlerGroups ?? []).length === 0) {
    return [];
  }
  const groups = new Set(handlerGroups);
  const seen = new Map<string, InjectionToken>();
  const selected: Array<{
    readonly ref: DiscoveredNestProvider;
    readonly metadata: ZLinkNestHandlerMetadata;
  }> = [];
  for (const ref of providerRefs) {
    const metadata = ref.metadata;
    if (metadata.kind !== kind || !groups.has(metadata.groupName)) {
      continue;
    }
    const key = `${metadata.kind}:${metadata.packetName}`;
    const previousType = seen.get(key);
    if (previousType === ref.handlerKey) {
      continue;
    }
    if (previousType !== undefined) {
      throw new framework.ZLinkConfigurationException(
        `Duplicate handler '${metadata.groupName}:${metadata.kind}:${metadata.packetName}'.`
      );
    }
    seen.set(key, ref.handlerKey);
    selected.push({ ref, metadata });
  }
  return selected;
}

function invokeDiscoveredHandler(
  moduleRef: ModuleRef,
  ref: DiscoveredNestProvider,
  metadata: ZLinkNestHandlerMetadata,
  factory: NestHandlerFactory,
  payload: Buffer,
  context: ManualHandlerContext
): unknown {
  return invokeResolvedHandler(moduleRef, factory, context, (instance) => {
    const method = instance[metadata.methodName];
    if (typeof method !== 'function') {
      throw new framework.ZLinkConfigurationException(
        `Discovered handler ${ref.handlerName}.${metadata.methodName} is not callable.`
      );
    }
    return method.call(instance, decodePayload(metadata, payload, context), context);
  });
}

function invokeManualHandler(
  moduleRef: ModuleRef,
  handlerType: Type,
  factory: NestHandlerFactory,
  payload: Buffer,
  context: ManualHandlerContext
): unknown {
  return invokeResolvedHandler(moduleRef, factory, context, (instance) => {
    const method = instance.handle;
    if (typeof method !== 'function') {
      throw new framework.ZLinkConfigurationException(
        `Manual handler ${handlerType.name}.handle is not callable.`
      );
    }
    return method.call(instance, decodePayload(undefined, payload, context), context);
  });
}

function invokeResolvedHandler(
  moduleRef: ModuleRef,
  factory: NestHandlerFactory,
  context: ManualHandlerContext,
  call: (instance: Record<string, unknown>) => unknown
): unknown {
  const scopeFree = factory.scopeFree;
  const currentContextId = currentNestDispatchContext();
  if (scopeFree !== undefined && currentContextId === undefined) {
    return finishHandlerInvocation(scopeFree() as Record<string, unknown>, call);
  }
  const contextId = currentContextId ?? ContextIdFactory.create();
  if (currentContextId === undefined) {
    moduleRef.registerRequestByContextId({ zlinkContext: context }, contextId);
  }
  const created = factory(moduleRef, contextId, new Map());
  return isPromiseLike(created)
    ? created.then((instance) => finishHandlerInvocation(instance as Record<string, unknown>, call))
    : finishHandlerInvocation(created as Record<string, unknown>, call);
}

function finishHandlerInvocation(
  instance: Record<string, unknown>,
  call: (instance: Record<string, unknown>) => unknown
): unknown {
  const cleanup = framework.integrationHandlerCleanup(instance);
  if (cleanup === undefined) {
    return call(instance);
  }
  let result: unknown;
  try {
    result = call(instance);
  } catch (error) {
    const disposed = cleanup.call(instance);
    return isPromiseLike(disposed)
      ? disposed.then(() => {
          throw error;
        })
      : Promise.reject(error);
  }
  if (isPromiseLike(result)) {
    return result.then(
      (value) => {
        const disposed = cleanup.call(instance);
        return isPromiseLike(disposed) ? disposed.then(() => value) : value;
      },
      (error: unknown) => {
        const disposed = cleanup.call(instance);
        if (isPromiseLike(disposed)) {
          return disposed.then(() => {
            throw error;
          });
        }
        throw error;
      }
    );
  }
  const disposed = cleanup.call(instance);
  return isPromiseLike(disposed) ? disposed.then(() => result) : result;
}

function isPromiseLike(value: unknown): value is Promise<unknown> {
  return (
    value !== null &&
    (typeof value === 'object' || typeof value === 'function') &&
    typeof (value as { then?: unknown }).then === 'function'
  );
}

function decodePayload(
  metadata: ZLinkNestHandlerMetadata | undefined,
  payload: Buffer | Uint8Array | string | unknown,
  context: ManualHandlerContext
): unknown {
  if (Buffer.isBuffer(payload) || payload instanceof Uint8Array) {
    if (metadata?.decodePayload !== undefined) {
      return metadata.decodePayload(Buffer.from(payload), context);
    }
    if (context.contentType !== undefined && context.contentType !== 'application/json') {
      return Buffer.from(payload);
    }
    return parseWireJson(Buffer.from(payload).toString());
  }
  return typeof payload === 'string' ? parseWireJson(payload) : payload;
}

function parseWireJson(payload: string): unknown {
  return JSON.parse(payload, (key, value) => {
    if (key === '__proto__' || key === 'constructor' || key === 'prototype') {
      throw new framework.ZLinkConfigurationException(
        `NestJS handler JSON key '${key}' is not allowed.`
      );
    }
    return value;
  });
}
