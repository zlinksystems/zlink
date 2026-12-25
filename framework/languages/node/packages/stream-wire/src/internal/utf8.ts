/** The part of the WHATWG `TextDecoder` that whole-buffer UTF-8 decoding uses. */
export interface Utf8Decoder {
  decode(bytes: Uint8Array): string;
}

export interface Utf8DecoderOptions {
  readonly fatal?: boolean;
  readonly ignoreBOM?: boolean;
}

export interface Utf8DecoderConstructor {
  new (label?: string, options?: Utf8DecoderOptions): Utf8Decoder;
}

// Bounds the argument count of one `String.fromCharCode` call.
const STRING_CHUNK_UNITS = 4096;
const REPLACEMENT_CHARACTER = 0xfffd;

/**
 * UTF-8 decoding for runtimes without a conforming `TextDecoder`, such as Hermes. It follows the
 * WHATWG decoder: each maximal part of an invalid sequence becomes one U+FFFD, or fails the call
 * when `fatal` is set.
 */
export class ManagedUtf8Decoder implements Utf8Decoder {
  private readonly fatal: boolean;
  private readonly ignoreBOM: boolean;

  constructor(_label?: string, options?: Utf8DecoderOptions) {
    this.fatal = options?.fatal === true;
    this.ignoreBOM = options?.ignoreBOM === true;
  }

  decode(bytes: Uint8Array): string {
    const length = bytes.length;
    let index =
      !this.ignoreBOM && bytes[0] === 0xef && bytes[1] === 0xbb && bytes[2] === 0xbf ? 3 : 0;
    let text = '';
    let units: number[] = [];
    while (index < length) {
      const lead = bytes[index++];
      if (lead < 0x80) {
        units.push(lead);
      } else {
        let needed = 0;
        let codePoint = 0;
        // The lead byte narrows the second byte, which excludes overlong forms, surrogates and
        // values above U+10FFFF.
        let lower = 0x80;
        let upper = 0xbf;
        if (lead >= 0xc2 && lead <= 0xdf) {
          needed = 1;
          codePoint = lead & 0x1f;
        } else if (lead >= 0xe0 && lead <= 0xef) {
          needed = 2;
          codePoint = lead & 0x0f;
          if (lead === 0xe0) lower = 0xa0;
          else if (lead === 0xed) upper = 0x9f;
        } else if (lead >= 0xf0 && lead <= 0xf4) {
          needed = 3;
          codePoint = lead & 0x07;
          if (lead === 0xf0) lower = 0x90;
          else if (lead === 0xf4) upper = 0x8f;
        }
        let valid = needed > 0;
        for (; needed > 0; needed -= 1) {
          const next = index < length ? bytes[index] : 0;
          if (next < lower || next > upper) {
            valid = false;
            break;
          }
          codePoint = (codePoint << 6) | (next & 0x3f);
          lower = 0x80;
          upper = 0xbf;
          index += 1;
        }
        if (!valid) {
          if (this.fatal) throw new TypeError('The encoded data was not valid UTF-8.');
          units.push(REPLACEMENT_CHARACTER);
        } else if (codePoint < 0x10000) {
          units.push(codePoint);
        } else {
          codePoint -= 0x10000;
          units.push(0xd800 | (codePoint >>> 10), 0xdc00 | (codePoint & 0x3ff));
        }
      }
      if (units.length >= STRING_CHUNK_UNITS) {
        text += String.fromCharCode.apply(null, units);
        units = [];
      }
    }
    return text + String.fromCharCode.apply(null, units);
  }
}

/**
 * The one choice of UTF-8 decoder: the platform `TextDecoder` when it conforms, otherwise
 * {@link ManagedUtf8Decoder}. A partial polyfill in the application fails the check and is not used.
 */
export const PlatformTextDecoder = selectTextDecoder(
  (globalThis as { TextDecoder?: Utf8DecoderConstructor }).TextDecoder
);

export function selectTextDecoder(
  candidate: Utf8DecoderConstructor | undefined
): Utf8DecoderConstructor {
  return candidate !== undefined && conforms(candidate) ? candidate : ManagedUtf8Decoder;
}

function conforms(candidate: Utf8DecoderConstructor): boolean {
  try {
    // A BOM, a cut four-byte sequence, a surrogate, an overlong form and a valid four-byte sequence,
    // read through a view that starts inside its buffer.
    const probe = new Uint8Array([
      0x7a, 0xef, 0xbb, 0xbf, 0xf0, 0x9f, 0x98, 0x41, 0xed, 0xa0, 0x80, 0xc0, 0x80, 0xf0, 0x9f,
      0x98, 0x80
    ]).subarray(1);
    const decoded = '\ufffdA\ufffd\ufffd\ufffd\ufffd\ufffd\ud83d\ude00';
    // The configurations the connector and the codecs use, passed the way they pass them.
    return [
      undefined,
      { ignoreBOM: true },
      { fatal: true },
      { fatal: true, ignoreBOM: true }
    ].every((options) => {
      const decoder = new candidate('utf-8', options);
      const mark = options?.ignoreBOM === true ? '\ufeff' : '';
      if (options?.fatal !== true) return decoder.decode(probe) === mark + decoded;
      return (
        rejects(decoder, [0xe2, 0x82]) &&
        rejects(decoder, [0xed, 0xa0, 0x80]) &&
        rejects(decoder, [0xc0, 0x80]) &&
        decoder.decode(new Uint8Array([0xef, 0xbb, 0xbf, 0xe2, 0x82, 0xac])) === `${mark}\u20ac`
      );
    });
  } catch {
    return false;
  }
}

function rejects(decoder: Utf8Decoder, bytes: number[]): boolean {
  try {
    decoder.decode(new Uint8Array(bytes));
    return false;
  } catch {
    return true;
  }
}
