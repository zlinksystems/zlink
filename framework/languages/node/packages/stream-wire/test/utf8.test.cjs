const assert = require('node:assert/strict');
const test = require('node:test');
const { ManagedUtf8Decoder, selectTextDecoder } = require('../dist/internal/utf8');

const modes = [{}, { ignoreBOM: true }, { fatal: true }, { fatal: true, ignoreBOM: true }].map(
  (options) => ({
    name: JSON.stringify(options),
    managed: new ManagedUtf8Decoder('utf-8', options),
    standard: new TextDecoder('utf-8', options)
  })
);

function outcome(decoder, bytes) {
  try {
    return decoder.decode(bytes);
  } catch (error) {
    return error;
  }
}

function assertSame(bytes) {
  for (const { name, managed, standard } of modes) {
    const actual = outcome(managed, bytes);
    const expected = outcome(standard, bytes);
    if (actual === expected) continue;
    const both = actual instanceof TypeError && expected instanceof TypeError;
    assert.ok(both, `${name} [${bytes.subarray(0, 32)}] ${String(actual)} != ${String(expected)}`);
  }
}

test('the managed decoder equals TextDecoder for every sequence of up to two bytes', () => {
  assertSame(new Uint8Array(0));
  for (let first = 0; first < 256; first += 1) {
    assertSame(Uint8Array.of(first));
    for (let second = 0; second < 256; second += 1) assertSame(Uint8Array.of(first, second));
  }
});

test('the managed decoder equals TextDecoder at every boundary byte of long sequences', () => {
  const leads = [
    0xc1, 0xc2, 0xdf, 0xe0, 0xe1, 0xec, 0xed, 0xee, 0xef, 0xf0, 0xf1, 0xf3, 0xf4, 0xf5
  ];
  const next = [0x00, 0x41, 0x7f, 0x80, 0x8f, 0x90, 0x9f, 0xa0, 0xbf, 0xc0, 0xe2, 0xf0, 0xff];
  for (const lead of leads) {
    for (const second of next) {
      for (const third of next) {
        assertSame(Uint8Array.of(lead, second, third));
        assertSame(Uint8Array.of(0x41, lead, second, third, 0x42));
        for (const fourth of next) assertSame(Uint8Array.of(lead, second, third, fourth));
      }
    }
  }
});

test('the managed decoder equals TextDecoder for boundary code points and their cut forms', () => {
  const points = [
    0, 0x7f, 0x80, 0x7ff, 0x800, 0xd7ff, 0xe000, 0xfeff, 0xfffd, 0xffff, 0x10000, 0x1f600, 0x10ffff
  ];
  for (const point of points) {
    const bytes = new TextEncoder().encode(`a${String.fromCodePoint(point)}b`);
    for (let end = 0; end <= bytes.length; end += 1) {
      assertSame(bytes.subarray(0, end));
      assertSame(bytes.subarray(end));
    }
  }
  // Surrogate halves, a surrogate pair encoded as two halves, and overlong forms.
  for (const bytes of [
    [0xed, 0xa0, 0x80],
    [0xed, 0xbf, 0xbf],
    [0xed, 0xa0, 0xbd, 0xed, 0xb8, 0x80],
    [0xc0, 0x80],
    [0xe0, 0x80, 0x80],
    [0xf0, 0x80, 0x80, 0x80],
    [0xf4, 0x90, 0x80, 0x80]
  ]) {
    assertSame(Uint8Array.from(bytes));
  }
});

test('the managed decoder equals TextDecoder for a byte order mark', () => {
  const mark = [0xef, 0xbb, 0xbf];
  for (const bytes of [
    mark,
    [...mark, 0x41],
    [...mark, ...mark],
    [0x41, ...mark],
    [...mark, 0xff],
    [0xef, 0xbb]
  ]) {
    assertSame(Uint8Array.from(bytes));
  }
});

test('the managed decoder equals TextDecoder for long text that crosses its chunks', () => {
  for (const text of ['a', 'é', '한', '😀']) {
    for (const length of [4094, 4095, 4096, 4097, 8192, 20_000]) {
      for (const prefix of ['', 'x']) {
        const bytes = new TextEncoder().encode(prefix + text.repeat(length));
        assertSame(bytes);
        assertSame(bytes.subarray(0, bytes.length - 1));
      }
    }
  }
});

test('the managed decoder equals TextDecoder for 100,000 random inputs', () => {
  let state = 0x2545f491;
  const random = (limit) => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return (state >>> 0) % limit;
  };
  const points = [0x80, 0x800, 0xd800, 0x10000, 0x110000];
  for (let round = 0; round < 100_000; round += 1) {
    let bytes;
    if (round % 2 === 0) {
      bytes = Uint8Array.from({ length: random(24) }, () => random(256));
    } else {
      const text = Array.from({ length: random(8) }, () =>
        String.fromCodePoint(random(points[random(points.length)]))
      ).join('');
      bytes = new TextEncoder().encode(text);
      if (bytes.length > 0 && random(2) === 0) bytes[random(bytes.length)] = random(256);
    }
    assertSame(bytes);
  }
});

test('a conforming TextDecoder is used and a missing or partial one is not', () => {
  assert.equal(selectTextDecoder(TextDecoder), TextDecoder);
  assert.equal(selectTextDecoder(undefined), ManagedUtf8Decoder);

  class IgnoresOptions {
    decode(bytes) {
      return new TextDecoder().decode(bytes);
    }
  }
  class RejectsFatal extends TextDecoder {
    constructor(label, options) {
      if (options?.fatal) throw new TypeError('fatal is not supported');
      super(label, options);
    }
  }
  class OneReplacementPerByte extends TextDecoder {
    decode(bytes) {
      return super.decode(bytes).replace(/\ufffd/g, '\ufffd\ufffd');
    }
  }
  class IgnoresViewOffset extends TextDecoder {
    decode(bytes) {
      return super.decode(new Uint8Array(bytes.buffer));
    }
  }
  class IgnoresFatalAlone extends TextDecoder {
    constructor(label, options) {
      super(label, options?.ignoreBOM ? options : {});
    }
  }
  for (const partial of [
    IgnoresOptions,
    RejectsFatal,
    OneReplacementPerByte,
    IgnoresViewOffset,
    IgnoresFatalAlone
  ]) {
    assert.equal(selectTextDecoder(partial), ManagedUtf8Decoder, partial.name);
  }
});
