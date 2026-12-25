import {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import { ZLinkSpotKind } from '../../contracts/Spots';
import type { ZLinkOutboundCall } from '../diagnostics/encode-failure';
import type { ZLinkSpotRouteTarget } from '../spots/spot-routing-internal';
import { ZLinkChannelMessageKind } from './channel-envelope';
import type { ZLinkDispatchErrorReporter } from './dispatch-error-reporter';

/** Records a message to a resolved Spot whose payload could not be encoded. */
export function reportSpotEncodeFailure(
  reporter: ZLinkDispatchErrorReporter | undefined,
  error: unknown,
  kind: ZLinkChannelMessageKind,
  target: ZLinkSpotRouteTarget,
  packetName: string | undefined,
  message: unknown,
  call?: ZLinkOutboundCall
): void {
  const instance = target.spotKind === ZLinkSpotKind.Instance;
  reporter?.reportEncodeFailure(
    error,
    message,
    packetName,
    {
      surface: instance
        ? ZLinkDispatchErrorSurface.InstanceSpot
        : ZLinkDispatchErrorSurface.SpotRoute,
      messageKind:
        kind === ZLinkChannelMessageKind.Request
          ? ZLinkDispatchMessageKind.Request
          : ZLinkDispatchMessageKind.Send,
      meshName: target.routerChannelId,
      targetRid: String(target.targetNodeRid),
      spotId: String(target.spotId),
      instanceSpotType: instance ? target.stableType : undefined
    },
    call
  );
}
