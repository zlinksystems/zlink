import { type Type } from '@nestjs/common';
import { zlinkFramework } from '@zlink-systems/nestjs';
import {
  ZLinkInMemoryLocationStore,
  type ZLinkFrameworkRuntime,
  type ZLinkLocationStore
} from '@zlink-systems/framework';
import { Control, Names } from './shared/constants';
import { SessionFactory } from './session/session';
import { PingHandler } from './shared/messages';

export class GameParts {
  readonly builder = zlinkFramework();
  readonly providers: Type[] = [];
  private readonly listeners: { kind: 'stream' | 'routeMesh' | 'clientServer'; name: string }[] =
    [];
  private readonly roles: string[] = [];
  private store!: ZLinkLocationStore;

  constructor(readonly layout: string) {}

  useStore(store: ZLinkLocationStore): void {
    this.builder.addLocationStore(store);
    this.store = store;
  }

  rooms(host: string, port: number): void {
    this.mesh(host, port).objects().server();
    this.roles.push('rooms');
  }

  roomCalls(host: string, port: number): void {
    this.mesh(host, port).objects().client();
    this.roles.push('room-calls');
  }

  private mesh(host: string, port: number) {
    this.listeners.push({ kind: 'routeMesh', name: Names.mesh });
    return this.builder
      .addRouteMesh(Names.mesh)
      .setRoutingIdPrefix(this.layout)
      .listen(`tcp://${host}:${port}`);
  }

  api(host: string, port: number): void {
    this.builder
      .addClientServerChannel(Names.api)
      .server()
      .setBindHost(host)
      .setAdvertiseHost(host)
      .listen(port)
      .addHandlerGroup(Names.api);
    this.providers.push(PingHandler);
    this.roles.push('api');
    this.listeners.push({ kind: 'clientServer', name: Names.api });
  }

  apiCalls(): void {
    this.builder.addClientServerChannel(Names.api).client();
    this.roles.push('api-calls');
  }

  players(bind: string): void {
    this.builder.addStreamNode(Names.stream).bind(bind).registerSession(SessionFactory);
    this.providers.push(SessionFactory);
    this.roles.push('players');
    this.listeners.push({ kind: 'stream', name: Names.stream });
  }

  report(runtime: ZLinkFrameworkRuntime): void {
    const store = this.store instanceof ZLinkInMemoryLocationStore ? 'in-memory' : 'etcd';
    const endpoints = this.listeners.map(
      ({ kind, name }) => [name, runtime.getListenerStatus(kind, name).endpoint] as const
    );
    const addresses = Object.fromEntries(endpoints);
    const listeners = endpoints.map(([name, endpoint]) => `${name}=${endpoint}`).join(',');
    console.log(
      `Started layout=${this.layout} store=${store} roles=${this.roles.join(',')} listeners=${listeners}`
    );
    console.log(
      Control.ready +
        JSON.stringify({
          id: this.layout,
          endpoint: addresses[Names.stream] ?? addresses[Names.mesh] ?? addresses[Names.api],
          meshEndpoint: addresses[Names.mesh] ?? null,
          apiEndpoint: addresses[Names.api] ?? null,
          streamEndpoint: addresses[Names.stream] ?? null
        })
    );
  }

  async dispose(): Promise<void> {
    if ('dispose' in this.store && typeof this.store.dispose === 'function')
      await this.store.dispose();
  }
}
