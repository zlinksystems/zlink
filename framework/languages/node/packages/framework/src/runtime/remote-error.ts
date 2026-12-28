import { ZLinkFrameworkException } from '../contracts/Errors/ZLinkFrameworkException';
import {
  internalFrameworkErrorKind,
  ZLinkFrameworkInternalErrorKind
} from './framework-errors-internal';

/** Returns the message allowed in a remote error response. */
export function remoteErrorMessage(error: unknown, frameworkGenerated = false): string {
  if (frameworkGenerated) return error instanceof Error ? error.message : String(error);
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
