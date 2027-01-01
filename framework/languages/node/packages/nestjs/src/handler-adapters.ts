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
    (metadata, invoke) => {
      const encodeResult = metadata.encodeResult;
      if (encodeResult === undefined) {
        return {
          handle(payload: Buffer, context: ZLinkMessageContext) {
            return invoke(payload, context) as Promise<unknown>;
          }
        };
      }
      return {
        handle(payload: Buffer, context: ZLinkMessageContext) {
          const result = invoke(payload, context);
          const pending = pendingCompletion(result);
          if (pending !== undefined) {
            return pending.then((value) => encodeResult(value, context));
          }
          return encodeResult(result, context) as Promise<unknown>;
        }
      };
    }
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
    (_metadata, invoke) => ({
      handle(payload: Buffer, context: ZLinkRouteMessageContext) {
        return invoke(payload, context) as Promise<void>;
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
    (_metadata, invoke) => ({
      handle(payload: Buffer, context: ZLinkMessageContext) {
        return invoke(payload, context) as void | Promise<void>;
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
    (_metadata, invoke) => ({
      handle(payload: Buffer, context: ZLinkPublishMessageContext) {
        return invoke(payload, context) as Promise<void>;
      }
    })
  );
}

export function createManualRequestHandlers(
  handlerTypes: readonly ZLinkNestManualHandlerOptions[] | undefined,
  moduleRef: ModuleRef,
  factories: NestHandlerFactories = new Map()
): NonNullable<ZLinkChannelOptions['requestHandlers']> {
  return createManualHandlerRegistrations<ZLinkMessageContext, Promise<unknown>>(
    handlerTypes,
    moduleRef,
    factories,
    (invoke, payload, context) => invoke(payload, context) as Promise<unknown>
  );
}

export function createManualPublishHandlers(
  handlerTypes: readonly ZLinkNestManualHandlerOptions[] | undefined,
  moduleRef: ModuleRef,
  factories: NestHandlerFactories = new Map()
): NonNullable<ZLinkChannelOptions['publishHandlers']> {
  return createManualHandlerRegistrations<ZLinkPublishMessageContext, Promise<void>>(
    handlerTypes,
    moduleRef,
    factories,
    (invoke, payload, context) => invoke(payload, context) as Promise<void>
  );
}

export function createManualSendHandlers(
  handlerTypes: readonly ZLinkNestManualHandlerOptions[] | undefined,
  moduleRef: ModuleRef,
  factories: NestHandlerFactories = new Map()
): NonNullable<ZLinkChannelOptions['sendHandlers']> {
  return createManualHandlerRegistrations(
    handlerTypes,
    moduleRef,
    factories,
    (invoke, payload, context) => invoke(payload, context) as void | Promise<void>
  );
}

type ManualHandlerContext =
  ZLinkMessageContext | ZLinkRouteMessageContext | ZLinkPublishMessageContext;

function createManualHandlerRegistrations<TContext extends ManualHandlerContext, TResult>(
  handlerTypes: readonly ZLinkNestManualHandlerOptions[] | undefined,
  moduleRef: ModuleRef,
  factories: NestHandlerFactories,
  call: (
    invoke: ReturnType<typeof prepareInvocation>,
    payload: Buffer,
    context: TContext
  ) => TResult
): Array<{
  readonly packetName: string;
  readonly messageType?: ZLinkHandlerMessageType;
  readonly handler: { handle(payload: Buffer, context: TContext): TResult };
}> {
  return (handlerTypes ?? []).map((registration) => {
    const factory = registeredNestHandlerFactory(factories, registration.handlerType, moduleRef);
    const messageType = framework.resolveHandlerMessageType(registration.handlerType);
    const invoke = prepareInvocation(
      prepareActivation(moduleRef, factory),
      registration.handlerType.name,
      undefined,
      factory.scopeFree !== undefined
    );
    return {
      packetName: registration.packetName,
      ...(messageType === undefined ? {} : { messageType }),
      handler: {
        handle(payload: Buffer, context: TContext) {
          return call(invoke, payload, context);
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
    metadata: ZLinkNestHandlerMetadata,
    invoke: ReturnType<typeof prepareInvocation>
  ) => THandler
): Array<{
  readonly packetName: string;
  readonly messageType?: ZLinkHandlerMessageType;
  readonly handler: THandler;
}> {
  const descriptors = createDiscoveredHandlerDescriptors(providerRefs, handlerGroups, kind);
  return descriptors.map(({ ref, metadata }) => {
    const messageType = framework.resolveHandlerMessageType(ref.handlerKey as Type);
    const factory = registeredNestHandlerFactory(factories, ref.handlerKey as Type, moduleRef);
    return {
      packetName: metadata.packetName,
      ...(messageType === undefined ? {} : { messageType }),
      handler: createHandler(
        metadata,
        prepareInvocation(
          prepareActivation(moduleRef, factory),
          ref.handlerName,
          metadata,
          factory.scopeFree !== undefined
        )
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

type HandlerInstance = Record<string, unknown>;
type ActivateHandler = (
  context: ManualHandlerContext
) => HandlerInstance | Promise<HandlerInstance>;

function prepareActivation(moduleRef: ModuleRef, factory: NestHandlerFactory): ActivateHandler {
  if (factory.scopeFree !== undefined) return factory.scopeFree as () => HandlerInstance;
  return (context) => {
    const current = currentNestDispatchContext();
    const contextId = current ?? ContextIdFactory.create();
    if (current === undefined)
      moduleRef.registerRequestByContextId({ zlinkContext: context }, contextId);
    return factory(moduleRef, contextId, new Map()) as HandlerInstance | Promise<HandlerInstance>;
  };
}

function prepareInvocation(
  activate: ActivateHandler,
  handlerName: string,
  metadata?: ZLinkNestHandlerMetadata,
  syncActivation = false
) {
  const methodName = metadata?.methodName ?? 'handle';
  const invalidMethod =
    metadata === undefined
      ? `Manual handler ${handlerName}.handle is not callable.`
      : `Discovered handler ${handlerName}.${methodName} is not callable.`;

  function invoke(
    instance: HandlerInstance,
    payload: Buffer,
    context: ManualHandlerContext
  ): unknown {
    let result: unknown;

    try {
      const method = instance[methodName];
      if (typeof method !== 'function')
        throw new framework.ZLinkConfigurationException(invalidMethod);
      result = method.call(instance, decodePayload(metadata, payload, context), context);
      const pending = pendingCompletion(result);
      if (pending !== undefined) {
        // Resolve cleanup only after the handler settles, even if it installed a hook late.
        return pending.then(
          (value) => settleHandler(instance, value, false),
          (error: unknown) => settleHandler(instance, error, true)
        );
      }
    } catch (error) {
      return settleHandler(instance, error, true);
    }
    return settleHandler(instance, result, false);
  }

  if (syncActivation) {
    const activateSync = activate as () => HandlerInstance;
    return (payload: Buffer, context: ManualHandlerContext) =>
      invoke(activateSync(), payload, context);
  }

  return (payload: Buffer, context: ManualHandlerContext) => {
    const instance = activate(context);
    if (framework.isPromiseLike(instance)) {
      return Promise.resolve(instance).then((created) => invoke(created, payload, context));
    }
    return invoke(instance, payload, context);
  };
}

// Capture a user-defined then accessor once, as await does. Native promises need no wrapper.
function pendingCompletion(value: unknown): Promise<unknown> | undefined {
  if (value === null || (typeof value !== 'object' && typeof value !== 'function')) return;
  const then = (value as { then?: unknown }).then;
  if (typeof then !== 'function') return;
  if (value instanceof Promise && then === Promise.prototype.then) return value;
  return Promise.resolve({ then: then.bind(value) } as PromiseLike<unknown>);
}

function settleHandler(instance: HandlerInstance, value: unknown, failed: boolean): unknown {
  const cleanup = framework.handlerInstanceCleanup(instance);
  if (cleanup !== undefined) {
    const disposed = pendingCompletion(cleanup.call(instance));
    if (disposed !== undefined) {
      return disposed.then(() => handlerResult(value, failed));
    }
  }
  return handlerResult(value, failed);
}

function handlerResult(value: unknown, failed: boolean): unknown {
  if (failed) throw value;
  return value;
}

function decodePayload(
  metadata: ZLinkNestHandlerMetadata | undefined,
  payload: Buffer | Uint8Array | string | unknown,
  context: ManualHandlerContext
): unknown {
  if (payload instanceof Uint8Array) {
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
