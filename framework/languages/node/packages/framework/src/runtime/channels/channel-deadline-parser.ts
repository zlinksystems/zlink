const RFC3339_DEADLINE =
  /^(\d{4})-(\d\d)-(\d\d)[Tt](\d\d):(\d\d):(\d\d)(?:\.(\d+))?(?:([Zz])|([+-])(\d\d):(\d\d))$/;

export function parseStrictRfc3339Ms(value: string): number | undefined {
  const match = RFC3339_DEADLINE.exec(value);
  if (match === null) return undefined;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  if (month < 1 || month > 12 || day < 1 || hour > 23 || minute > 59 || second > 59) {
    return undefined;
  }
  const check = new Date(Date.UTC(year, month - 1, day));
  if (
    check.getUTCFullYear() !== year ||
    check.getUTCMonth() !== month - 1 ||
    check.getUTCDate() !== day
  ) {
    return undefined;
  }
  const fracText = match.at(7);
  const zFlag = match.at(8);
  const frac = fracText === undefined ? 0 : Number(fracText.slice(0, 3).padEnd(3, '0'));
  let offsetMs = 0;
  if (zFlag === undefined) {
    const tzHour = Number(match[10]);
    const tzMinute = Number(match[11]);
    if (tzHour > 23 || tzMinute > 59) return undefined;
    offsetMs = (match[9] === '+' ? 1 : -1) * (tzHour * 60 + tzMinute) * 60_000;
  }
  const ms = Date.UTC(year, month - 1, day, hour, minute, second, frac) - offsetMs;
  return Number.isFinite(ms) ? ms : undefined;
}
