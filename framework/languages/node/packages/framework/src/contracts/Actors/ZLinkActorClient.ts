import type { ActorId, Type } from '../Common';
import type { ZLinkRequest } from '../Handlers/Attributes';

export interface ZLinkActorClient {
  sendToActor(actorId: ActorId, message: unknown): ZLinkActorSendCall;
  requestToActor(actorId: ActorId, request: unknown): ZLinkActorRequestCall;
}

export interface ZLinkActorSendCall {
  metadata(key: string, value: string): this;
  submit(): Promise<void>;
}

export interface ZLinkActorRequestCall {
  metadata(key: string, value: string): this;
  timeout(timeoutMs: number): this;
  submit<TReply>(signal?: AbortSignal): ZLinkRequest<TReply>;
  submit<TReply>(replyType: Type<TReply>, signal?: AbortSignal): ZLinkRequest<TReply>;
  yield<TReply>(signal?: AbortSignal): Promise<TReply>;
  yield<TReply>(replyType: Type<TReply>, signal?: AbortSignal): Promise<TReply>;
}
