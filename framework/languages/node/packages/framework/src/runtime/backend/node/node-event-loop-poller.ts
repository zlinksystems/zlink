import type { BaseSocket, PollEventFlagValue, Socket } from '@zlink-systems/zlink';
import { zlink } from './node-backend-adapter-support';

/**
 * Owns one binding public Poller and drives it from the socket's libuv
 * readiness callback. PollCompletion is drained only by Poller.wait; the
 * socket callback itself is only the event-loop wakeup.
 */
export class ZLinkNodeEventLoopPoller {
  private readonly poller = zlink.createPoller();
  private readonly events = zlink.createPollEvents(1);
  private readableHandler: (
    receiveReady: boolean,
    routeReady: boolean,
    connectReady: boolean
  ) => void;
  private writableHandler: (() => void) | undefined;
  private readonly pollEvents: readonly PollEventFlagValue[];
  private disposed = false;

  constructor(
    private readonly socket: Socket,
    pollCompletion: boolean,
    readableHandler: (receiveReady: boolean, routeReady: boolean, connectReady: boolean) => void,
    pollRoute = false,
    pollConnect = false
  ) {
    this.readableHandler = readableHandler;
    try {
      const pollEvents: PollEventFlagValue[] = [zlink.PollEventFlag.PollIn];
      if (pollCompletion) pollEvents.push(zlink.PollEventFlag.PollCompletion);
      // A ROUTER selected-route change (Core ROUTER §10.1) wakes the same
      // handler, whose owner is the socket's one route observer.
      if (pollRoute)
        pollEvents.push(zlink.PollEventFlag.PollRoute, zlink.PollEventFlag.PollConnect);
      else if (pollConnect) pollEvents.push(zlink.PollEventFlag.PollConnect);
      this.pollEvents = pollEvents;
      this.poller.add(socket as BaseSocket, pollEvents, 0);
      socket.setReadableHandler(this.onReady);
    } catch (error) {
      this.events.close();
      this.poller.close();
      throw error;
    }
  }

  setReadableHandler(
    handler: (receiveReady: boolean, routeReady: boolean, connectReady: boolean) => void
  ): void {
    this.readableHandler = handler;
  }

  /** Watches PollOut only while a handler is set. */
  setWritableHandler(handler: (() => void) | undefined): void {
    if (this.disposed) return;
    this.writableHandler = handler;
    this.poller.modify(
      this.socket as BaseSocket,
      handler === undefined ? this.pollEvents : [...this.pollEvents, zlink.PollEventFlag.PollOut]
    );
  }

  pollReadable(): boolean {
    return (
      !this.disposed &&
      this.poller.wait(this.events, 0) > 0 &&
      this.events.hasEvent(0, zlink.PollEventFlag.PollIn)
    );
  }

  dispose(): void {
    if (this.disposed) return;
    this.poller.close();
    this.events.close();
    this.disposed = true;
  }

  private readonly onReady = (): void => {
    if (this.disposed) return;
    const ready = this.poller.wait(this.events, 0);
    const receiveReady = ready === 0 || this.events.hasEvent(0, zlink.PollEventFlag.PollIn);
    const routeReady = ready > 0 && this.events.hasEvent(0, zlink.PollEventFlag.PollRoute);
    const connectReady = ready > 0 && this.events.hasEvent(0, zlink.PollEventFlag.PollConnect);
    const writeReady = ready > 0 && this.events.hasEvent(0, zlink.PollEventFlag.PollOut);
    if (receiveReady || routeReady || connectReady)
      this.readableHandler(receiveReady, routeReady, connectReady);
    if (writeReady) this.writableHandler?.();
  };
}
