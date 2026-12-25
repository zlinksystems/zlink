import type {
  Context,
  CoreHwmBudgetSnapshot,
  ReceiveFlowState,
  RoutingId,
  TopicMessage
} from '@zlink-systems/zlink';
import type { ZLinkCoreHwmOptions } from '../../../contracts/Configuration';
import type {
  ZLinkBackendAdapterFactory,
  ZLinkBackendContext,
  ZLinkBackendDealerSocket,
  ZLinkBackendPublisherSocket,
  ZLinkBackendReadablePoller,
  ZLinkBackendRouterSocket,
  ZLinkBackendSocket,
  ZLinkBackendSocketMonitor,
  ZLinkBackendStreamPacket,
  ZLinkBackendStreamSocket,
  ZLinkBackendSubscriberSocket,
  ZLinkChannelBackendAdapter,
  ZLinkMonitoringBackendAdapter,
  ZLinkStreamBackendAdapter
} from '../contracts';
import {
  closeBindingHandle,
  toNativeRoutingId,
  zlink,
  type ZLinkBindingModule
} from './node-backend-adapter-support';
import { wrapMonitorSocket } from './node-monitor-backend-adapter';
import {
  disconnectSocketPeer,
  nodeEventLoopPollerOf,
  wrapSocket
} from './node-socket-backend-adapter';
import { ZLinkNodeMeshBackendAdapter } from './node-mesh-backend-adapter';

export class ZLinkNodeBackendAdapterFactory implements ZLinkBackendAdapterFactory {
  createTopicMessage(): TopicMessage {
    return new zlink.TopicMessage();
  }

  createChannelAdapter(): ZLinkChannelBackendAdapter {
    return new ZLinkNodeChannelBackendAdapter();
  }

  createMeshAdapter(): ZLinkNodeMeshBackendAdapter {
    return new ZLinkNodeMeshBackendAdapter();
  }

  createStreamAdapter(): ZLinkStreamBackendAdapter {
    return new ZLinkNodeStreamBackendAdapter();
  }

  createMonitoringAdapter(): ZLinkMonitoringBackendAdapter {
    return new ZLinkNodeMonitoringBackendAdapter();
  }
}

class ZLinkNodeChannelBackendAdapter implements ZLinkChannelBackendAdapter {
  createContext(): ZLinkBackendContext {
    return new ZLinkNodeBackendContext(zlink.createContext());
  }

  createTopicMessage(): TopicMessage {
    return new zlink.TopicMessage();
  }

  createDealerSocket(context: ZLinkBackendContext): ZLinkBackendDealerSocket {
    return wrapSocket(
      zlink.createDealerSocket(asNodeContext(context)),
      true,
      true
    ) as unknown as ZLinkBackendDealerSocket;
  }

  createRouterSocket(context: ZLinkBackendContext): ZLinkBackendRouterSocket {
    const socket = zlink.createRouterSocket(asNodeContext(context));
    const adapter = wrapSocket(socket, true);
    adapter.setReceiveFlowState = (state: ReceiveFlowState): void => {
      socket.setReceiveFlowState(state);
    };
    const disconnectRoute = (routingId: unknown, routeGeneration: bigint | undefined): boolean => {
      const target = toNativeRoutingId(routingId) as RoutingId;
      // The snapshot clears route readiness, which only mesh ROUTERs watch.
      const selected = socket.routesSnapshot().find((route) => route.routingId.equals(target));
      if (selected === undefined || selected.routeGeneration !== routeGeneration) return false;
      disconnectSocketPeer(socket as { disconnectRid(routingId: unknown): void }, target);
      return true;
    };
    return Object.assign(adapter, { disconnectRoute }) as unknown as ZLinkBackendRouterSocket;
  }

  createPublisherSocket(context: ZLinkBackendContext): ZLinkBackendPublisherSocket {
    return wrapSocket(
      zlink.createPubSocket(asNodeContext(context))
    ) as unknown as ZLinkBackendPublisherSocket;
  }

  createSubscriberSocket(context: ZLinkBackendContext): ZLinkBackendSubscriberSocket {
    return wrapSocket(
      zlink.createSubSocket(asNodeContext(context)),
      false
    ) as unknown as ZLinkBackendSubscriberSocket;
  }

  createReadablePoller(socket: ZLinkBackendSubscriberSocket): ZLinkBackendReadablePoller {
    return createNodeReadablePoller(socket);
  }
}

class ZLinkNodeStreamBackendAdapter implements ZLinkStreamBackendAdapter {
  createStreamSocket(context: ZLinkBackendContext): ZLinkBackendStreamSocket {
    const nodeContext = asNodeContext(context);
    const socket = zlink.createStreamSocket(nodeContext);
    socket.options.recvMode = zlink.StreamRecvMode.Packet;
    return wrapSocket(socket, true) as unknown as ZLinkBackendStreamSocket;
  }

  createStreamPacket(): ZLinkBackendStreamPacket {
    return new zlink.StreamPacket() as ZLinkBackendStreamPacket;
  }

  createReadablePoller(socket: ZLinkBackendStreamSocket): ZLinkBackendReadablePoller {
    return createNodeReadablePoller(socket);
  }
}

class ZLinkNodeMonitoringBackendAdapter implements ZLinkMonitoringBackendAdapter {
  openSocketMonitor(socket: ZLinkBackendSocket): ZLinkBackendSocketMonitor {
    const nativeSocket = socket.nativeInstance as {
      monitorOpen(): ReturnType<ZLinkBindingModule['createDealerSocket']>['monitorOpen'] extends (
        ...args: never[]
      ) => infer T
        ? T
        : never;
    };
    return wrapMonitorSocket(nativeSocket.monitorOpen());
  }
}

class ZLinkNodeBackendContext implements ZLinkBackendContext {
  constructor(readonly nativeInstance: Context) {}

  shutdown(): void {
    this.nativeInstance.shutdown();
  }

  configureCoreHwm(options: ZLinkCoreHwmOptions | undefined): void {
    if (options === undefined) return;
    if (options.profile !== undefined) this.nativeInstance.options.coreHwmProfile = options.profile;
    if (options.memoryLimitBytes !== undefined)
      this.nativeInstance.options.coreHwmMemoryLimitBytes = options.memoryLimitBytes;
    if (options.budgetBytes !== undefined)
      this.nativeInstance.options.coreHwmBudgetBytes = options.budgetBytes;
  }

  getCoreHwmBudgetSnapshot(): CoreHwmBudgetSnapshot {
    return this.nativeInstance.getCoreHwmBudgetSnapshot();
  }

  resetCoreHwmBudgetMetrics(): void {
    this.nativeInstance.resetCoreHwmBudgetMetrics();
  }

  async dispose(): Promise<void> {
    // Binding Context.close() shuts down and then terminates the native context.
    closeBindingHandle(this.nativeInstance);
  }

  close(): void {
    this.nativeInstance.close();
  }
}

function asNodeContext(context: ZLinkBackendContext): Context {
  return context.nativeInstance as Context;
}

function createNodeReadablePoller(socket: {
  readonly nativeInstance: unknown;
}): ZLinkBackendReadablePoller {
  const eventLoopPoller = nodeEventLoopPollerOf(socket);
  let disposed = false;
  let readable = false;
  let pending:
    | {
        readonly promise: Promise<boolean>;
        readonly resolve: (readable: boolean) => void;
        readonly wakeOnly: boolean;
        readonly signal?: AbortSignal;
        readonly onAbort?: () => void;
      }
    | undefined;

  const settlePending = (value: boolean): void => {
    const current = pending;
    if (current === undefined) return;
    pending = undefined;
    if (current.signal !== undefined && current.onAbort !== undefined) {
      current.signal.removeEventListener('abort', current.onAbort);
    }
    current.resolve(value);
  };

  eventLoopPoller.setReadableHandler(() => {
    if (disposed) return;
    readable = true;
    if (pending?.wakeOnly !== true) settlePending(true);
  });

  return {
    wait(_timeoutMs: number, refresh = false): boolean {
      if (!disposed && !readable && refresh) readable = eventLoopPoller.pollReadable();
      return !disposed && readable;
    },
    waitForReadable(signal?: AbortSignal, wakeOnly = false): Promise<boolean> {
      if (disposed || signal?.aborted === true) return Promise.resolve(false);
      if (readable && !wakeOnly) return Promise.resolve(true);
      if (pending !== undefined) return pending.promise;

      let resolvePending!: (value: boolean) => void;
      const promise = new Promise<boolean>((resolve) => {
        resolvePending = resolve;
      });
      const onAbort = signal === undefined ? undefined : (): void => settlePending(false);
      pending = { promise, resolve: resolvePending, signal, onAbort, wakeOnly };
      if (signal !== undefined && onAbort !== undefined) {
        signal.addEventListener('abort', onAbort, { once: true });
      }
      return promise;
    },
    wake(): void {
      settlePending(false);
    },
    markDrained(): void {
      readable = false;
    },
    dispose(): void {
      if (disposed) return;
      disposed = true;
      readable = false;
      settlePending(false);
      eventLoopPoller.setReadableHandler(() => {});
    }
  };
}
