import { PlatformTextDecoder, utf8Encode } from '@zlink-systems/stream-wire';

// A percent-decoded BOM is part of the host.
const hostDecoder = new PlatformTextDecoder('utf-8', { ignoreBOM: true });

// Unicode TS #46 removes these code points before it checks the host.
const ignoredCodePoints =
  /[\u00ad\u034f\u180b-\u180d\u180f\u200b\u2060\u2064\ufe00-\ufe0f\ufeff\u{e0100}-\u{e01ef}]/gu;
// Controls, formats, private use, unassigned code points, separators and the replacement character.
// The zero-width joiners have their own rule.
const disallowedCodePoints = /(?![\u200c\u200d])[\p{C}\p{Z}\ufffd]/u;
const misplacedJoiner = /(?:^|[^\p{M}])\u200d|(?:^|[^\p{M}\p{L}])\u200c/u;

/** Whether the WHATWG URL host parser accepts the text. */
export function isUrlHost(host: string, opaque: boolean): boolean {
  if (host.startsWith('[')) return host.endsWith(']') && isIpv6(host.slice(1, -1));
  if (opaque) return !hasForbiddenCharacter(host, false);
  const domain = mapDomain(percentDecode(host));
  if (domain === '' || hasForbiddenCharacter(domain, true)) return false;
  return domain.split('.').every(isDomainLabel) && (!endsInNumber(domain) || isIpv4(domain));
}

function hasForbiddenCharacter(host: string, domain: boolean): boolean {
  for (let index = 0; index < host.length; index += 1) {
    const code = host.charCodeAt(index);
    if (code === 0 || code === 0x20 || '#/:<>?@[\\]^|'.includes(host[index])) return true;
    if (domain && (code < 0x20 || code === 0x7f || code === 0x25)) return true;
  }
  return false;
}

function percentDecode(host: string): string {
  if (!host.includes('%')) return host;
  const bytes: number[] = [];
  const source = utf8Encode(host);
  for (let index = 0; index < source.length; index += 1) {
    const hex =
      source[index] === 0x25 ? String.fromCharCode(source[index + 1], source[index + 2]) : '';
    if (/^[0-9a-f]{2}$/i.test(hex)) {
      bytes.push(parseInt(hex, 16));
      index += 2;
    } else {
      bytes.push(source[index]);
    }
  }
  return hostDecoder.decode(new Uint8Array(bytes));
}

function isAscii(text: string): boolean {
  for (let index = 0; index < text.length; index += 1) {
    if (text.charCodeAt(index) > 0x7f) return false;
  }
  return true;
}

function mapDomain(domain: string): string {
  if (isAscii(domain)) return domain.toLowerCase();
  return domain
    .replace(ignoredCodePoints, '')
    .normalize('NFKC')
    .toLowerCase()
    .normalize('NFKC')
    .replace(/\u3002/g, '.');
}

function isDomainLabel(label: string): boolean {
  // Browsers disagree on malformed ASCII `xn--` labels, so those stay for name resolution to refuse.
  return (
    isAscii(label) ||
    !(
      label.startsWith('xn--') ||
      /^\p{M}/u.test(label) ||
      disallowedCodePoints.test(label) ||
      misplacedJoiner.test(label)
    )
  );
}

function ipv4Parts(domain: string): string[] {
  const parts = domain.split('.');
  if (parts.length > 1 && parts[parts.length - 1] === '') parts.pop();
  return parts;
}

function ipv4Number(part: string): number {
  if (/^0x[0-9a-f]*$/.test(part)) return part.length === 2 ? 0 : parseInt(part.slice(2), 16);
  if (/^0[0-7]*$/.test(part)) return parseInt(part, 8);
  return /^[1-9][0-9]*$/.test(part) ? Number(part) : NaN;
}

function endsInNumber(domain: string): boolean {
  const parts = ipv4Parts(domain);
  const last = parts[parts.length - 1];
  return /^[0-9]+$/.test(last) || !Number.isNaN(ipv4Number(last));
}

function isIpv4(domain: string): boolean {
  const numbers = ipv4Parts(domain).map(ipv4Number);
  if (numbers.length > 4) return false;
  return numbers.every((value, index) =>
    index < numbers.length - 1 ? value <= 255 : value < 256 ** (5 - numbers.length)
  );
}

function isIpv6(address: string): boolean {
  const halves = address.split('::');
  if (halves.length > 2) return false;
  let pieces = 0;
  for (let half = 0; half < halves.length; half += 1) {
    if (halves[half] === '' && halves.length === 2) continue;
    const groups = halves[half].split(':');
    for (let index = 0; index < groups.length; index += 1) {
      const last = half === halves.length - 1 && index === groups.length - 1;
      if (/^[0-9a-f]{1,4}$/i.test(groups[index])) pieces += 1;
      else if (last && isDottedQuad(groups[index])) pieces += 2;
      else return false;
    }
  }
  return halves.length === 2 ? pieces <= 7 : pieces === 8;
}

function isDottedQuad(text: string): boolean {
  const parts = text.split('.');
  return (
    parts.length === 4 &&
    parts.every((part) => /^(?:0|[1-9][0-9]{0,2})$/.test(part) && Number(part) <= 255)
  );
}
