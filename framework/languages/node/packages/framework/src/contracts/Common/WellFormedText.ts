/**
 * Whether UTF-8 can represent `value`: false when it contains an unpaired UTF-16 surrogate.
 * String.prototype.isWellFormed (ES2024) exists on every supported Node (20 and later).
 */
export function isWellFormedText(value: string): boolean {
  return (value as string & { isWellFormed(): boolean }).isWellFormed();
}

/** Rejects a caller's name, metadata text or topic that UTF-8 cannot represent (error model §3). */
export function requireWellFormedText(value: string, name: string): void {
  if (!isWellFormedText(value)) {
    throw new TypeError(`${name} must be valid Unicode without an unpaired surrogate.`);
  }
}
