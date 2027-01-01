import { parseStrictRfc3339Ms } from '../channels/channel-deadline-parser';
import type { ZLinkRuntimeAdmissionGate } from '../admission';

/** A stale value at receipt carries no budget, even when the target clock is ahead. */
export function heldRequestDeadline(
  text: string | null,
  receivedAt: Date = new Date()
): number | undefined {
  const deadline = text === null ? undefined : parseStrictRfc3339Ms(text);
  return deadline !== undefined && deadline > receivedAt.getTime() ? deadline : undefined;
}

/** An ordinary queue wait after reopening consumes no additional held time. */
export function expiredWhileHeld(
  deadline: number | undefined,
  admission?: Pick<ZLinkRuntimeAdmissionGate, 'lastReopenedAtMs'>
): boolean {
  return deadline !== undefined && deadline <= (admission?.lastReopenedAtMs ?? -Infinity);
}
