import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts/Errors';

const entrySpotId =
  /^.+-entry-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

export function requireCallerAssignableSpotId(id: string): void {
  if (entrySpotId.test(id)) {
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.InvalidOperation,
      'SpotId uses the Framework-reserved Entry Spot format.'
    );
  }
}
