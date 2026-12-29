import { ZLinkFrameworkException } from '../contracts/Errors/ZLinkFrameworkException';
import {
  internalFrameworkErrorKind,
  ZLinkFrameworkInternalErrorKind
} from './framework-errors-internal';
import { ZLinkRouteDisconnectedError } from './channels/route-disconnected-error';

/** Returns the message allowed in a remote error response. */
export function remoteErrorMessage(error: unknown, frameworkGenerated = false): string {
  if (frameworkGenerated || error instanceof ZLinkRouteDisconnectedError)
    return error instanceof Error ? error.message : String(error);
  if (!(error instanceof ZLinkFrameworkException)) return 'The request failed.';
  const internalKind = internalFrameworkErrorKind(error);
  if (
    error.cause !== undefined &&
    !(error.cause instanceof ZLinkFrameworkException) &&
    (internalKind === ZLinkFrameworkInternalErrorKind.ActorCreateFailed ||
      internalKind === ZLinkFrameworkInternalErrorKind.SpotCreateFailed)
  )
    return 'The request failed.';
  return error.message;
}
