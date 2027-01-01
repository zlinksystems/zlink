'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const nodeJson = require('../../packages/framework/dist/runtime/messaging/framework-json-v1');
const wireJson = require('../../packages/stream-wire/dist/internal/framework-json-v1');
const { isPrototypeKey } = require('../../packages/stream-wire/dist/internal/json-contract');

const codecs = [
  ['node', nodeJson],
  ['stream-wire', wireJson]
];

test('fast stringify matches JSON.stringify bytes for plain values, escapes, surrogates and null-proto', () => {
  const nullProto = Object.create(null);
  nullProto.k = 'v';
  const ownProto = JSON.parse('{"__proto__":1,"a":2}');
  const sparse = [1, , 3];
  const samples = [
    null,
    true,
    false,
    0,
    -0,
    42.5,
    'plain ascii 123',
    'quote " slash \\ ctrl \x00\x08\x0c\n\r\t\x1f',
    'korean 한글 emoji 😀 lone \ud800 \udfff',
    [1, 'a', true, null, undefined, () => {}, Symbol('s')],
    sparse,
    { a: 1, b: undefined, c: () => {}, d: Symbol('s'), e: 'ok', nested: { arr: [1, { x: 'y' }] } },
    nullProto,
    ownProto
  ];
  for (const [, codec] of codecs) {
    for (const sample of samples) {
      assert.equal(codec.stringifyFrameworkJsonV1(sample), JSON.stringify(sample));
    }
  }
});

test('fast stringify preserves BigInt bounds, Uint8Array base64, Date, toJSON and non-finite errors', () => {
  const min64 = -(1n << 63n);
  const maxU64 = (1n << 64n) - 1n;
  for (const [, codec] of codecs) {
    assert.equal(
      codec.stringifyFrameworkJsonV1({ min: min64, max: maxU64, raw: Uint8Array.of(1, 2, 3) }),
      `{"min":"${min64}","max":"${maxU64}","raw":"AQID"}`
    );
    assert.throws(() => codec.stringifyFrameworkJsonV1(min64 - 1n), RangeError);
    assert.throws(() => codec.stringifyFrameworkJsonV1(maxU64 + 1n), RangeError);
    assert.throws(() => codec.stringifyFrameworkJsonV1({ n: Number.NaN }), {
      name: 'TypeError',
      message: /finite JSON numbers/
    });
    assert.throws(() => codec.stringifyFrameworkJsonV1({ n: Number.POSITIVE_INFINITY }), {
      name: 'TypeError',
      message: /finite JSON numbers/
    });
    assert.throws(() => codec.stringifyFrameworkJsonV1({ d: new Date(0) }), {
      name: 'TypeError',
      message: /Date values/
    });
    assert.throws(() => codec.stringifyFrameworkJsonV1({ x: { toJSON: () => 1 } }), {
      name: 'TypeError',
      message: /custom toJSON/
    });
    const arrWithToJson = [1];
    arrWithToJson.toJSON = () => 1;
    assert.throws(() => codec.stringifyFrameworkJsonV1(arrWithToJson), {
      name: 'TypeError',
      message: /custom toJSON/
    });
    const cyclic = {};
    cyclic.self = cyclic;
    assert.throws(() => codec.stringifyFrameworkJsonV1(cyclic), TypeError);
    const cyclicArr = [];
    cyclicArr.push(cyclicArr);
    assert.throws(() => codec.stringifyFrameworkJsonV1(cyclicArr), TypeError);
  }
});

test('fast stringify bails out before invoking getters so fallback matches replacer read count', () => {
  for (const [, codec] of codecs) {
    let aReads = 0;
    let bReads = 0;
    let uReads = 0;
    let arrReads = 0;
    const obj = {
      plain: 1,
      get a() {
        aReads++;
        return 'hello';
      },
      get b() {
        bReads++;
        return Uint8Array.of(9, 8);
      },
      get omitted() {
        uReads++;
        return undefined;
      }
    };
    const arr = [1];
    Object.defineProperty(arr, 1, {
      enumerable: true,
      get() {
        arrReads++;
        return 7;
      }
    });
    assert.equal(
      codec.stringifyFrameworkJsonV1({ obj, arr }),
      '{"obj":{"plain":1,"a":"hello","b":"CQg="},"arr":[1,7]}'
    );
    // Native JSON.stringify reads each getter once and defaultReplacer reads this[key] once;
    // the plain-value pre-check must not add a third read.
    assert.equal(aReads, 2);
    assert.equal(bReads, 2);
    assert.equal(uReads, 2);
    assert.equal(arrReads, 2);
  }
});

test('fast parse preserves BOM, duplicates, escaped strings with colons, non-finite numbers and prototype keys', () => {
  for (const [, codec] of codecs) {
    assert.throws(() => codec.parseFrameworkJsonV1('\ufeff{"a":1}'), {
      name: 'SyntaxError',
      message: /UTF-8 BOM/
    });
    // Escaped quotes and colons inside string values must not be miscounted as keys.
    const tricky = '{"a":"\\"fake\\":1, \\\\","b" : "ok\\\\\\"still:val","c":[1,"x:y",{"d":true}]}';
    assert.deepEqual(codec.parseFrameworkJsonV1(tricky), JSON.parse(tricky));
    // Duplicates after escaped strings (both plain and unicode-escaped alias).
    assert.throws(
      () => codec.parseFrameworkJsonV1(String.raw`{"x":"a\"b","k":1,"\u006b":2}`),
      /duplicate property 'k'/
    );
    assert.throws(
      () => codec.parseFrameworkJsonV1(String.raw`{"x":"a\"b","k":1,"k":2}`),
      /duplicate property 'k'/
    );
    // Non-finite numbers (top-level, array, object).
    assert.throws(() => codec.parseFrameworkJsonV1('1e309'), {
      name: 'TypeError',
      message: /finite JSON numbers/
    });
    assert.throws(() => codec.parseFrameworkJsonV1('[1, -1e309]'), {
      name: 'TypeError',
      message: /finite JSON numbers/
    });
    assert.throws(() => codec.parseFrameworkJsonV1('{"a":1e309}'), {
      name: 'TypeError',
      message: /finite JSON numbers/
    });
    // Prototype keys when rejectPropertyName is isPrototypeKey.
    assert.throws(
      () => codec.parseFrameworkJsonV1('{"__proto__":1}', { rejectPropertyName: isPrototypeKey }),
      { name: 'SyntaxError', message: /__proto__/ }
    );
    // Earliest error order: non-finite number before duplicate key vs duplicate key before non-finite.
    assert.throws(() => codec.parseFrameworkJsonV1('{"a":1e309,"b":1,"b":2}'), {
      name: 'TypeError',
      message: /finite JSON numbers/
    });
    assert.throws(
      () => codec.parseFrameworkJsonV1('{"b":1,"b":2,"a":1e309}'),
      /duplicate property 'b'/
    );
    // Unescaped strings and keys containing colons: valid payloads pass, duplicates still fail.
    const withColons = '{"url":"https://host:8080/a:b","a:b":"12:34:56","arr":["x:y","z:w:v"]}';
    assert.deepEqual(codec.parseFrameworkJsonV1(withColons), JSON.parse(withColons));
    assert.throws(
      () => codec.parseFrameworkJsonV1('{"a:b":1,"a:b":2}'),
      /duplicate property 'a:b'/
    );
    assert.throws(
      () => codec.parseFrameworkJsonV1('{"a":"x:y:z","a":"ok"}'),
      /duplicate property 'a'/
    );
    assert.throws(
      () => codec.parseFrameworkJsonV1('{"a":"ok","a":"x:y:z"}'),
      /duplicate property 'a'/
    );
    assert.throws(
      () => codec.parseFrameworkJsonV1('{"k":1,"\\u006b":2}'),
      /duplicate property 'k'/
    );
    assert.throws(
      () => codec.parseFrameworkJsonV1('{"a":"\\u003a","k":1,"k":2}'),
      /duplicate property 'k'/
    );
  }
});

test('fast stringify supports plain class instances and falls back for Map, Set, and custom toJSON classes', () => {
  class PlainPacket {
    constructor(id, body) {
      this.id = id;
      this.body = body;
      this.optional = null;
    }
  }
  class CustomToJsonPacket {
    toJSON() {
      return { disguised: true };
    }
  }
  for (const [, codec] of codecs) {
    const packet = new PlainPacket('p-1', 'hello');
    assert.equal(
      codec.stringifyFrameworkJsonV1(packet),
      '{"id":"p-1","body":"hello","optional":null}'
    );
    assert.equal(codec.stringifyFrameworkJsonV1(new Map([['a', 1]])), '{}');
    assert.equal(codec.stringifyFrameworkJsonV1(new Set([1, 2])), '{}');
    assert.throws(() => codec.stringifyFrameworkJsonV1(new CustomToJsonPacket()), {
      name: 'TypeError',
      message: /custom toJSON/
    });
  }
});
