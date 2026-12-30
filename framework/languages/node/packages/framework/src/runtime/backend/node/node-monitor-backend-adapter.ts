import type { MonitorEvent } from '@zlink-systems/zlink';
import type { ZLinkBackendSocketMonitor, ZLinkBackendSocketMonitorEvent } from '../contracts';
import { zlink } from './node-backend-adapter-support';

export function wrapMonitorSocket(nativeInstance: {
  close(): void;
  recv(flags?: number): MonitorEvent | null;
}): ZLinkBackendSocketMonitor {
  const handlers = new Set<(event: ZLinkBackendSocketMonitorEvent) => void>();
  return {
    nativeInstance,
    async dispose(): Promise<void> {
      handlers.clear();
      nativeInstance.close();
    },
    drain(continueReading) {
      let count = 0;
      let firstError: unknown;
      let hasError = false;
      for (;;) {
        const event = nativeInstance.recv(zlink.RecvFlags.DontWait);
        if (event === null) break;
        const value = toBackendMonitorEvent(event);
        for (const registered of handlers) {
          try {
            registered(value);
          } catch (error) {
            if (!hasError) {
              firstError = error;
              hasError = true;
            }
          }
        }
        count += 1;
        if (continueReading !== undefined && !continueReading(count)) break;
      }
      if (hasError) throw firstError;
      return count;
    },
    onEvent(handler): void {
      handlers.add(handler);
    }
  };
}

function toBackendMonitorEvent(event: MonitorEvent): ZLinkBackendSocketMonitorEvent {
  return {
    nativeEvent: event.event,
    readyEdge: (event.flags & zlink.MonitorEventFlag.ConnectionReadyEdge) !== 0,
    routingId: event.routingId ?? undefined,
    localAddr: event.localAddr,
    remoteAddr: event.remoteAddr,
    value: event.value,
    connectionId: event.connectionId
  };
}
