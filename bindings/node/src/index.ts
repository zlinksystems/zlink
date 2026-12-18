// SPDX-License-Identifier: MPL-2.0

export * from './zlink/contracts';

import { configureMessageNativeOperations } from './zlink/contracts/messaging/message';
import { requireNative } from './zlink/runtime/native/native';
import {
  has as runtimeHas,
  multipartClose as runtimeMultipartClose,
  proxy as runtimeProxy,
  sleep as runtimeSleep,
  strerror as runtimeStrerror,
  version as runtimeVersion,
} from './zlink/runtime/core/runtime_info';
import { Context as OwnedContext, SharedContext as RuntimeSharedContext } from './zlink/runtime/core/context';
import {
  RuntimeAtomicCounter,
  RuntimePoller,
  RuntimePollEvents,
  RuntimeStopwatch,
  RuntimeThread,
  RuntimeTimer,
} from './zlink/runtime/eventing';
import {
  RuntimeDealerSocket,
  RuntimePairSocket,
  RuntimePubSocket,
  RuntimeRouterSocket,
  RuntimeStreamSocket,
  RuntimeSubSocket,
  RuntimeXPubSocket,
  RuntimeXSubSocket,
} from './zlink/runtime/sockets';
import {
  asPublicContract,
  asRuntimeContext,
  asRuntimeSocket,
} from './zlink/runtime/public_bridge';
import type {
  AtomicCounter,
  Context,
  SharedContext,
  DealerSocket,
  PairSocket,
  Poller,
  PollEvents,
  PubSocket,
  RouterSocket,
  Stopwatch,
  StreamSocket,
  SubSocket,
  Thread,
  Timer,
  XPubSocket,
  XSubSocket,
} from './zlink/contracts';
import type { BaseSocket, Message } from './zlink/contracts';

configureMessageNativeOperations({
  allocate: (size) => requireNative().messageAllocate(size),
  close: (nativeMessage) => requireNative().messageFrameClose(nativeMessage),
  copy: (nativeMessage) => requireNative().messageFrameCopy(nativeMessage),
  data: (nativeMessage) => requireNative().messageFrameData(nativeMessage),
  copyData: (nativeMessage) => requireNative().messageFrameCopyData(nativeMessage),
  copyTo: (nativeMessage, destination, sourceOffset, destinationOffset, length) =>
    requireNative().messageFrameCopyTo(nativeMessage, destination, sourceOffset, destinationOffset, length),
  fromBuffer: (data) => requireNative().messageFromBuffer(data),
  move: (destination, source, destinationData, sourceData) =>
    requireNative().messageFrameMove(destination, source, destinationData, sourceData),
  refCount: (nativeMessage) => requireNative().messageFrameRefCount(nativeMessage),
  size: (nativeMessage) => requireNative().messageFrameSize(nativeMessage),
});

export function createContext(): Context {
  return asPublicContract<Context>(new OwnedContext());
}

let sharedContextInstance: RuntimeSharedContext | undefined;

export function sharedContext(): SharedContext {
  return asPublicContract<SharedContext>(
    sharedContextInstance ??= new RuntimeSharedContext());
}

export function createPairSocket(ctx: Context | SharedContext): PairSocket {
  return asPublicContract<PairSocket>(new RuntimePairSocket(asRuntimeContext(ctx)));
}

export function createPubSocket(ctx: Context | SharedContext): PubSocket {
  return asPublicContract<PubSocket>(new RuntimePubSocket(asRuntimeContext(ctx)));
}

export function createSubSocket(ctx: Context | SharedContext): SubSocket {
  return asPublicContract<SubSocket>(new RuntimeSubSocket(asRuntimeContext(ctx)));
}

export function createXPubSocket(ctx: Context | SharedContext): XPubSocket {
  return asPublicContract<XPubSocket>(new RuntimeXPubSocket(asRuntimeContext(ctx)));
}

export function createXSubSocket(ctx: Context | SharedContext): XSubSocket {
  return asPublicContract<XSubSocket>(new RuntimeXSubSocket(asRuntimeContext(ctx)));
}

export function createDealerSocket(ctx: Context | SharedContext): DealerSocket {
  return asPublicContract<DealerSocket>(new RuntimeDealerSocket(asRuntimeContext(ctx)));
}

export function createRouterSocket(ctx: Context | SharedContext): RouterSocket {
  return asPublicContract<RouterSocket>(new RuntimeRouterSocket(asRuntimeContext(ctx)));
}

export function createStreamSocket(ctx: Context | SharedContext): StreamSocket {
  return asPublicContract<StreamSocket>(new RuntimeStreamSocket(asRuntimeContext(ctx)));
}

export function createPoller(): Poller {
  return asPublicContract<Poller>(new RuntimePoller());
}

export function createPollEvents(capacity: number): PollEvents {
  return asPublicContract<PollEvents>(new RuntimePollEvents(capacity));
}

export function createTimer(): Timer {
  return asPublicContract<Timer>(new RuntimeTimer());
}

export function createThread(handler: () => void): Thread {
  return asPublicContract<Thread>(new RuntimeThread(handler));
}

export function createStopwatch(): Stopwatch {
  return asPublicContract<Stopwatch>(new RuntimeStopwatch());
}

export function createAtomicCounter(initialValue = 0): AtomicCounter {
  return asPublicContract<AtomicCounter>(new RuntimeAtomicCounter(initialValue));
}

export function version(): [number, number, number] {
  return runtimeVersion();
}

export function strerror(code: number): string {
  return runtimeStrerror(code);
}

export function has(capability: string): boolean {
  return runtimeHas(capability);
}

export function proxy(frontend: BaseSocket, backend: BaseSocket, capture?: BaseSocket): void {
  runtimeProxy(
    asRuntimeSocket(frontend),
    asRuntimeSocket(backend),
    capture ? asRuntimeSocket(capture) : undefined
  );
}

export function sleep(seconds: number): void {
  runtimeSleep(seconds);
}

export function multipartClose(parts: Message[]): void {
  runtimeMultipartClose(parts);
}
