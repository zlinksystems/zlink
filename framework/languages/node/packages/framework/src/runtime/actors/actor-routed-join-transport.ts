import type { ZLinkSpotRoutedRequestOptions } from '../spots/spot-outbound';
import type { PendingOperation, OperationObserver } from '../foundation/operation-registry';
import type { ZLinkRequestResult } from '../messaging/request-result';
import type { Message } from '../../contracts/Common/Message';
import type { ZLinkBackendSpot } from '../backend/contracts';
import type { ZLinkSubmitResult } from '../messaging/submission-result';
import type { ZLinkSpotRouteTarget } from '../spots/spot-routing-internal';

export interface ZLinkActorRoutedJoinTransport {
  canRouteChannel?(routerChannelId: string): boolean;
  canRoutePacketChannel?(routerChannelId: string): boolean;
  request<TReply>(
    routerChannelId: string,
    targetNodeRid: string,
    packetName: string | undefined,
    request: unknown,
    timeoutMs: number | undefined,
    signal?: AbortSignal
  ): ZLinkRequestResult<TReply>;
  submit?(
    routerChannelId: string,
    targetNodeRid: string,
    packetName: string | undefined,
    message: unknown
  ): ZLinkSubmitResult | Promise<ZLinkSubmitResult>;
  submitInfrastructure?(
    routerChannelId: string,
    targetNodeRid: string,
    packetName: string | undefined,
    message: unknown
  ): ZLinkSubmitResult | Promise<ZLinkSubmitResult>;
  sendToSpot(
    spotRouteTarget: ZLinkSpotRouteTarget,
    message: unknown,
    options: { readonly packetName?: string }
  ): Promise<ZLinkSubmitResult>;
  requestRawToSpot?(
    spotRouteTarget: ZLinkSpotRouteTarget,
    request: Message,
    options: {
      readonly timeoutMs?: number;
      readonly requestOperation?: PendingOperation<unknown>;
      readonly signal?: AbortSignal;
      readonly onAdmitted?: () => void;
    }
  ): Promise<readonly Message[]>;
  requestToSpot<TReply = unknown>(
    spotRouteTarget: ZLinkSpotRouteTarget,
    request: unknown,
    options: ZLinkSpotRoutedRequestOptions<TReply>,
    destination?: OperationObserver<unknown, unknown>
  ): ZLinkRequestResult<TReply>;
  requestFromSpotToSpot?<TReply = unknown>(
    sourceSpot: ZLinkBackendSpot,
    spotRouteTarget: ZLinkSpotRouteTarget,
    request: unknown,
    options: ZLinkSpotRoutedRequestOptions<TReply>,
    destination?: OperationObserver<unknown, unknown>
  ): ZLinkRequestResult<TReply>;
  requestRawFromSpotToSpot?(
    sourceSpot: ZLinkBackendSpot,
    spotRouteTarget: ZLinkSpotRouteTarget,
    request: Message,
    options: {
      readonly timeoutMs?: number;
      readonly requestOperation?: PendingOperation<unknown>;
      readonly signal?: AbortSignal;
      readonly onAdmitted?: () => void;
    }
  ): Promise<readonly Message[]>;
}
