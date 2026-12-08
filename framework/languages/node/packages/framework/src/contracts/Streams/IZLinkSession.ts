import type { RoutingId, ZLinkMessage } from '../Common';
import type { ZLinkSessionActor, ZLinkSessionActors } from './IZLinkSessionActor';
import type { ZLinkStreamError } from './ZLinkStreamError';
import type { ZLinkSessionHandlerRegistry } from './IZLinkSessionPacketHandler';

export interface ZLinkSession {
  readonly context: ZLinkSessionContext;
  onConnected?(context: ZLinkSessionContext): Promise<void>;
  onDisconnected?(context: ZLinkSessionContext): Promise<void>;
  onError?(context: ZLinkSessionContext, error: ZLinkStreamError): Promise<void>;
  onActorBindingReplaced?(context: ZLinkSessionContext, actorId: string): Promise<void>;
  onDispatch?(dispatch: ZLinkSessionDispatchContext, payload: ZLinkMessage): Promise<void>;
}

export interface ZLinkSessionDispatchContext {
  readonly packetName: string;
  readonly metadata: ReadonlyMap<string, string>;
  readonly canReply: boolean;
  /** Present only for packets delivered over the unreliable path. */
  readonly unreliable?: { readonly channel: number; readonly sequence: number };
  readonly actor?: ZLinkSessionActor;
}

export interface ZLinkSessionFactory<TSession extends ZLinkSession = ZLinkSession> {
  create(context: ZLinkSessionContext): Promise<TSession>;
}

export interface ZLinkSessionContext {
  readonly sessionId: string;
  readonly routingId?: RoutingId;
  readonly localAddr?: string;
  readonly remoteAddr?: string;
  readonly client: ZLinkSessionClient;
  readonly actors: ZLinkSessionActors;
  readonly handlers: ZLinkSessionHandlerRegistry;
  readonly connectTokens?: ZLinkConnectTokens;
  close(signal?: AbortSignal): Promise<void>;
}

export interface ZLinkConnectTokens {
  tryVerify(token: Uint8Array, clientId: bigint): ZLinkConnectTokenClaims | undefined;
}

export interface ZLinkConnectTokenClaims {
  readonly clientId: bigint;
  readonly spotAddress: string;
  readonly issuedAt: Date;
  readonly applicationData: Uint8Array;
}

export interface ZLinkSessionClient {
  send(message: unknown): ZLinkSessionSendCall;
  reply(message: unknown): ZLinkSessionReplyCall;
}

export interface ZLinkSessionSendCall {
  metadata(key: string, value: string): this;
  unreliable(channel: number): this;
  compress(enabled?: boolean): this;
  submit(): Promise<void>;
}

export interface ZLinkSessionReplyCall {
  compress(enabled?: boolean): this;
  submit(): Promise<void>;
}
