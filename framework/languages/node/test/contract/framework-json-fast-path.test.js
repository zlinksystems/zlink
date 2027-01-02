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
    // Node single-pass serializer reads each getter once (matching native JSON.stringify);
    // the portable stream-wire fallback uses JSON.stringify + defaultReplacer (2 reads).
    const expectedReads = codec === nodeJson ? 1 : 2;
    assert.equal(aReads, expectedReads);
    assert.equal(bReads, expectedReads);
    assert.equal(uReads, expectedReads);
    assert.equal(arrReads, expectedReads);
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

test('single-pass stringify matches reference output and errors on randomized and edge-case values', () => {
  let seed = 0x5f3759df;
  const rand = () => {
    seed = (seed * 1664525 + 1013904223) >>> 0;
    return seed / 0x100000000;
  };
  const pick = (arr) => arr[Math.floor(rand() * arr.length)];

  const sampleKeys = ['a', 'b', '2', '0', '10', 'z', 'k:1', 'q"w', '한글', '__proto__'];
  const sampleStrings = [
    '',
    'ascii',
    '한글 문자열',
    'quote"slash\\ctrl\n\t\x00',
    'emoji 😀 lone \ud800 \udfff',
    'x'.repeat(80),
    '한'.repeat(60)
  ];

  function genValue(depth) {
    const r = rand();
    if (depth >= 3 || r < 0.55) {
      return pick([
        null,
        true,
        false,
        0,
        -0,
        1,
        -42.5,
        1e20,
        undefined,
        () => {},
        Symbol('sym'),
        9007199254740993n,
        -(1n << 63n),
        Uint8Array.of(1, 2, 3),
        Buffer.from('hi'),
        new Number(7),
        new String('boxed'),
        new Boolean(false),
        ...sampleStrings
      ]);
    }
    if (r < 0.78) {
      const len = Math.floor(rand() * 6);
      const arr = new Array(len);
      for (let i = 0; i < len; i++) {
        if (rand() < 0.2) continue; // sparse hole
        arr[i] = genValue(depth + 1);
      }
      return arr;
    }
    const obj = rand() < 0.25 ? Object.create(null) : {};
    const count = Math.floor(rand() * 6);
    for (let i = 0; i < count; i++) {
      const k = pick(sampleKeys);
      Object.defineProperty(obj, k, {
        value: genValue(depth + 1),
        enumerable: rand() > 0.15,
        configurable: true,
        writable: true
      });
    }
    if (rand() < 0.2) obj[Symbol('hidden')] = 123;
    return obj;
  }

  function runBoth(value) {
    let refOut;
    let refErr;
    try {
      refOut = wireJson.stringifyFrameworkJsonV1(value);
    } catch (e) {
      refErr = e;
    }
    let nodeOut;
    let nodeErr;
    try {
      nodeOut = nodeJson.stringifyFrameworkJsonV1(value);
    } catch (e) {
      nodeErr = e;
    }
    if (refErr !== undefined || nodeErr !== undefined) {
      assert.ok(refErr && nodeErr, `mismatch error: ref=${refErr} node=${nodeErr}`);
      assert.equal(nodeErr.name, refErr.name);
      assert.equal(nodeErr.message, refErr.message);
    } else {
      assert.equal(nodeOut, refOut);
    }
  }

  for (let i = 0; i < 200; i++) {
    const v = genValue(0);
    if (v === undefined || typeof v === 'function' || typeof v === 'symbol') {
      runBoth(v);
    } else {
      runBoth(v);
    }
  }

  // Deterministic edge cases: numeric-like key order, non-enumerable, symbol keys, null-proto, -0, rawJSON.
  const ordered = { b: 1, 2: 'two', 0: 'zero', 10: 'ten', a: -0 };
  Object.defineProperty(ordered, 'hidden', { value: 99, enumerable: false });
  ordered[Symbol('s')] = 'ignored';
  runBoth(ordered);
  runBoth([1, undefined, () => {}, Symbol('s'), , -0]);
  if (typeof JSON.rawJSON === 'function') {
    runBoth({ raw: JSON.rawJSON('123.45'), nested: [JSON.rawJSON('"ok"')] });
  }

  // Nested toJSON receives the exact property key / array index before rejecting.
  const nodeKeys = [];
  const wireKeys = [];
  const makeToJsonObj = (log) => ({
    outer: {
      inner: [
        0,
        {
          toJSON(k) {
            log.push(k);
            return 'ignored';
          }
        }
      ]
    }
  });
  assert.throws(() => nodeJson.stringifyFrameworkJsonV1(makeToJsonObj(nodeKeys)), {
    name: 'TypeError',
    message: /custom toJSON/
  });
  assert.throws(() => wireJson.stringifyFrameworkJsonV1(makeToJsonObj(wireKeys)), {
    name: 'TypeError',
    message: /custom toJSON/
  });
  assert.deepEqual(nodeKeys, ['1']);
  assert.deepEqual(nodeKeys, wireKeys);
});

test('single-pass stringify snapshots keys at object start when getters add or delete keys', () => {
  const makeMutating = () => {
    const proto = { deletedWithProto: 'from-proto' };
    const obj = Object.create(proto);
    Object.defineProperty(obj, 'first', {
      enumerable: true,
      configurable: true,
      get() {
        delete this.deletedPlain;
        delete this.deletedWithProto;
        this.addedLater = 'should-not-appear';
        return 1;
      }
    });
    obj.deletedPlain = 'gone';
    obj.deletedWithProto = 'own';
    obj.last = 2;
    return obj;
  };
  const expected = JSON.stringify(makeMutating());
  assert.equal(nodeJson.stringifyFrameworkJsonV1(makeMutating()), expected);
  assert.equal(wireJson.stringifyFrameworkJsonV1(makeMutating()), expected);
});

test('single-pass stringify preserves TypeError for cycles and RangeError for deep non-cyclic objects', () => {
  // Deep cycle beyond depth 32 must still throw TypeError, not RangeError.
  const root = {};
  let cur = root;
  for (let i = 0; i < 40; i++) {
    cur.next = {};
    cur = cur.next;
  }
  cur.next = root;
  assert.throws(() => nodeJson.stringifyFrameworkJsonV1(root), TypeError);
  assert.throws(() => wireJson.stringifyFrameworkJsonV1(root), TypeError);

  // Very deep non-cyclic chain must throw RangeError matching native JSON.stringify.
  const deep = {};
  let tail = deep;
  for (let i = 0; i < 20000; i++) {
    tail.next = {};
    tail = tail.next;
  }
  assert.throws(() => nodeJson.stringifyFrameworkJsonV1(deep), RangeError);
  assert.throws(() => wireJson.stringifyFrameworkJsonV1(deep), RangeError);
});

test('single-pass stringify observes dynamic prototype toJSON additions and large-object fallback', () => {
  // Dynamic Object.prototype / Array.prototype toJSON addition must be detected live.
  try {
    Object.prototype.toJSON = function () {
      return 'hijacked';
    };
    assert.throws(() => nodeJson.stringifyFrameworkJsonV1({ a: 1 }), {
      name: 'TypeError',
      message: /custom toJSON/
    });
  } finally {
    delete Object.prototype.toJSON;
  }
  assert.equal(nodeJson.stringifyFrameworkJsonV1({ a: 1 }), '{"a":1}');

  try {
    Array.prototype.toJSON = function () {
      return 'hijacked';
    };
    assert.throws(() => nodeJson.stringifyFrameworkJsonV1([1, 2]), {
      name: 'TypeError',
      message: /custom toJSON/
    });
  } finally {
    delete Array.prototype.toJSON;
  }
  assert.equal(nodeJson.stringifyFrameworkJsonV1([1, 2]), '[1,2]');

  // Large object (>= 24 keys): plain fallback, getter read-once, BigInt/Uint8Array, and cycle.
  const bigPlain = Object.fromEntries(Array.from({ length: 64 }, (_, i) => ['k' + i, i * 0.5]));
  assert.equal(nodeJson.stringifyFrameworkJsonV1(bigPlain), JSON.stringify(bigPlain));

  let bigGetterReads = 0;
  const bigGetter = { ...bigPlain };
  Object.defineProperty(bigGetter, 'k0', {
    enumerable: true,
    get() {
      bigGetterReads++;
      return 99n;
    }
  });
  const bigNodeOut = nodeJson.stringifyFrameworkJsonV1(bigGetter);
  assert.equal(bigGetterReads, 1);
  assert.equal(bigNodeOut, wireJson.stringifyFrameworkJsonV1(bigGetter));

  const bigCycle = { ...bigPlain };
  bigCycle.self = bigCycle;
  assert.throws(() => nodeJson.stringifyFrameworkJsonV1(bigCycle), TypeError);
});

test('utf8 single-pass encoder matches JSON.stringify and stringifyFrameworkJsonV1 bytes across all edge cases', () => {
  const allControls = Array.from({ length: 0x20 }, (_, c) => String.fromCharCode(c)).join('');
  const specials = [
    '"',
    '\\',
    '\x00',
    '\x08',
    '\x0c',
    '\n',
    '\r',
    '\t',
    '\x1f',
    '한',
    '😀',
    '👨‍👩‍👧‍👦',
    '\ud800',
    '\udfff',
    '\udfff\ud800',
    '\u2028',
    '\u2029'
  ];

  const stringSamples = [
    '',
    'a',
    'a'.repeat(47),
    'a'.repeat(48),
    'a'.repeat(49),
    'a'.repeat(1024),
    'a'.repeat(16384),
    'a'.repeat(16385),
    'a'.repeat(70000),
    allControls,
    '한글 테스트 emoji 😀👨‍👩‍👧‍👦🇰🇷',
    '\ud800',
    '\udfff',
    '\ud800x',
    'x\udfff',
    '😀\ud800',
    '\u2028\u2029'
  ];

  for (const baseLen of [47, 48, 49, 1024, 20000, 70000]) {
    const pad = 'x'.repeat(baseLen);
    for (const sp of specials) {
      stringSamples.push(sp + pad);
      stringSamples.push(pad.slice(0, baseLen >> 1) + sp + pad.slice(baseLen >> 1));
      stringSamples.push(pad + sp);
    }
  }

  for (const sVal of stringSamples) {
    const expectedStr = JSON.stringify(sVal);
    const expectedBytes = Buffer.from(expectedStr, 'utf8');
    assert.equal(nodeJson.stringifyFrameworkJsonV1(sVal), expectedStr);
    assert.equal(wireJson.stringifyFrameworkJsonV1(sVal), expectedStr);

    const encoded = nodeJson.encodeFrameworkJsonV1Utf8(sVal);
    assert.ok(Buffer.isBuffer(encoded));
    assert.deepEqual(encoded, expectedBytes);

    nodeJson.withBorrowedFrameworkJsonV1Utf8(sVal, undefined, (borrowed) => {
      assert.deepEqual(Buffer.from(borrowed), expectedBytes);
    });
  }

  // Structured payload parity: BigInt, Uint8Array, exponential numbers, sparse arrays,
  // function-valued properties, nested arrays/objects, -0, null-proto, long ASCII & unicode fields.
  const nullProto = Object.create(null);
  nullProto.key = 'value';
  const sparse = [1, , 3];
  const emptySparse = new Array(3);
  const structuredSamples = [
    {
      empty: '',
      short: 'hello',
      b48: 'a'.repeat(48),
      longAscii: 'x'.repeat(1024),
      hugeAscii: 'z'.repeat(70000),
      quoted: 'a"b\\c\n\r\t\x00\x1f',
      unicode: '한글 😀 \u2028 \u2029 \ud800 \udfff',
      num: 42.5,
      expLarge: 1e21,
      expNegLarge: -1e21,
      expSmall: 1e-7,
      maxVal: Number.MAX_VALUE,
      minVal: Number.MIN_VALUE,
      negZero: -0,
      boolT: true,
      boolF: false,
      nil: null,
      omitUndef: undefined,
      omitSym: Symbol('s'),
      omitFn: () => 42,
      bigMin: -(1n << 63n),
      bigMax: (1n << 64n) - 1n,
      bytes: Uint8Array.of(0, 1, 2, 255),
      arr: [1, 'two', 'b'.repeat(64), null, undefined, () => {}, Symbol('x'), -0],
      sparse,
      emptySparse,
      nullProto
    },
    { a: 1, fn: () => {}, b: 2 },
    { onlyFn: () => {} },
    [1e21, 1e-7, Number.MAX_VALUE, Number.MIN_VALUE, , undefined, () => {}]
  ];

  for (const sample of structuredSamples) {
    const expectedBytes = Buffer.from(nodeJson.stringifyFrameworkJsonV1(sample), 'utf8');
    assert.deepEqual(nodeJson.encodeFrameworkJsonV1Utf8(sample), expectedBytes);
    nodeJson.withBorrowedFrameworkJsonV1Utf8(sample, undefined, (borrowed) => {
      assert.deepEqual(Buffer.from(borrowed), expectedBytes);
    });
  }

  // Error parity with JSON.stringify / framework-json-v1: BigInt out-of-range, custom toJSON, circular refs.
  const outOfRangeBigInts = [-(1n << 63n) - 1n, 1n << 64n];
  for (const big of outOfRangeBigInts) {
    assert.throws(() => nodeJson.encodeFrameworkJsonV1Utf8({ v: big }), RangeError);
    assert.throws(
      () => nodeJson.withBorrowedFrameworkJsonV1Utf8({ v: big }, undefined, () => {}),
      RangeError
    );
  }

  const withToJson = {
    nested: {
      toJSON() {
        return 'custom';
      }
    }
  };
  assert.throws(() => nodeJson.encodeFrameworkJsonV1Utf8(withToJson), {
    name: 'TypeError',
    message: /custom toJSON/
  });
  assert.throws(() => nodeJson.withBorrowedFrameworkJsonV1Utf8(withToJson, undefined, () => {}), {
    name: 'TypeError',
    message: /custom toJSON/
  });

  const shallowCycle = {};
  shallowCycle.self = shallowCycle;
  assert.throws(() => nodeJson.encodeFrameworkJsonV1Utf8(shallowCycle), TypeError);
  assert.throws(
    () => nodeJson.withBorrowedFrameworkJsonV1Utf8(shallowCycle, undefined, () => {}),
    TypeError
  );

  const deepCycle = {};
  let cursor = deepCycle;
  for (let i = 0; i < 40; i++) {
    cursor.next = {};
    cursor = cursor.next;
  }
  cursor.next = deepCycle;
  assert.throws(() => nodeJson.encodeFrameworkJsonV1Utf8(deepCycle), TypeError);
  assert.throws(
    () => nodeJson.withBorrowedFrameworkJsonV1Utf8(deepCycle, undefined, () => {}),
    TypeError
  );
});

test('utf8 single-pass encoder handles re-entrant getters, mutating getters, shrink-back, and error recovery', () => {
  // Re-entrant encode & withBorrowed inside a getter must not corrupt the outer shared scratch buffer.
  let innerEncoded;
  let innerBorrowedCopy;
  const reentrant = {
    before: 'a'.repeat(64),
    get trigger() {
      innerEncoded = nodeJson.encodeFrameworkJsonV1Utf8({ inner: 'i'.repeat(128) });
      nodeJson.withBorrowedFrameworkJsonV1Utf8({ innerBorrow: 'b'.repeat(128) }, undefined, (b) => {
        innerBorrowedCopy = Buffer.from(b);
      });
      return 'after-reentry';
    },
    after: 'z'.repeat(64)
  };
  const expectedOuter = Buffer.from(
    JSON.stringify({ before: 'a'.repeat(64), trigger: 'after-reentry', after: 'z'.repeat(64) }),
    'utf8'
  );
  nodeJson.withBorrowedFrameworkJsonV1Utf8(reentrant, undefined, (outerBorrowed) => {
    assert.deepEqual(Buffer.from(outerBorrowed), expectedOuter);
  });
  assert.deepEqual(innerEncoded, Buffer.from(JSON.stringify({ inner: 'i'.repeat(128) }), 'utf8'));
  assert.deepEqual(
    innerBorrowedCopy,
    Buffer.from(JSON.stringify({ innerBorrow: 'b'.repeat(128) }), 'utf8')
  );

  // Mutating getter must snapshot keys at object start, matching JSON.stringify.
  const makeMutating = () => {
    const proto = { deletedWithProto: 'from-proto' };
    const obj = Object.create(proto);
    Object.defineProperty(obj, 'first', {
      enumerable: true,
      configurable: true,
      get() {
        delete this.deletedPlain;
        delete this.deletedWithProto;
        this.addedLater = 'should-not-appear';
        return 1;
      }
    });
    obj.deletedPlain = 'gone';
    obj.deletedWithProto = 'own';
    obj.last = 2;
    return obj;
  };
  const expectedMut = Buffer.from(JSON.stringify(makeMutating()), 'utf8');
  assert.deepEqual(nodeJson.encodeFrameworkJsonV1Utf8(makeMutating()), expectedMut);
  nodeJson.withBorrowedFrameworkJsonV1Utf8(makeMutating(), undefined, (borrowedMut) => {
    assert.deepEqual(Buffer.from(borrowedMut), expectedMut);
  });

  // Long ASCII (~400k chars) must size by byteLengthUtf8 (1x), staying within the 1 MiB retention cap.
  const ascii400k = 'a'.repeat(400_000);
  nodeJson.withBorrowedFrameworkJsonV1Utf8(ascii400k, undefined, (borrowed400k) => {
    assert.equal(borrowed400k.byteLength, 400_002);
    assert.ok(borrowed400k.buffer.byteLength <= 1_048_576);
  });

  // Exceeding 1 MiB must shrink the shared scratch buffer back to 64 KiB afterwards.
  const ascii1200k = 'a'.repeat(1_200_000);
  const encodedLarge = nodeJson.encodeFrameworkJsonV1Utf8(ascii1200k);
  assert.equal(encodedLarge.byteLength, 1_200_002);
  nodeJson.withBorrowedFrameworkJsonV1Utf8({ ok: 1 }, undefined, (afterLarge) => {
    assert.deepEqual(Buffer.from(afterLarge), Buffer.from('{"ok":1}', 'utf8'));
    assert.equal(afterLarge.buffer.byteLength, 65_536);
  });

  // Exceptions during serialization or inside the callback must release the shared scratch buffer.
  assert.throws(
    () => nodeJson.withBorrowedFrameworkJsonV1Utf8({ bad: new Date() }, undefined, () => {}),
    TypeError
  );
  assert.throws(
    () => nodeJson.withBorrowedFrameworkJsonV1Utf8({ bad: Number.NaN }, undefined, () => {}),
    TypeError
  );
  assert.throws(
    () =>
      nodeJson.withBorrowedFrameworkJsonV1Utf8({ ok: 'throws-in-cb' }, undefined, () => {
        throw new Error('callback boom');
      }),
    /callback boom/
  );
  nodeJson.withBorrowedFrameworkJsonV1Utf8({ ok: 'recovered' }, undefined, (afterError) => {
    assert.deepEqual(Buffer.from(afterError), Buffer.from('{"ok":"recovered"}', 'utf8'));
    assert.equal(afterError.buffer.byteLength, 65_536);
  });
});

test('compact-length and schema fast paths match scanner results and errors on valid and malformed inputs', () => {
  const protoOpts = { rejectPropertyName: isPrototypeKey };
  const schema = Object.freeze({
    type: 'object',
    properties: Object.freeze({
      id: Object.freeze({ type: 'int32' }),
      count: Object.freeze({ type: 'uint32' }),
      big: Object.freeze({ type: 'int64' }),
      ubig: Object.freeze({ type: 'uint64' }),
      raw: Object.freeze({ type: 'bytes' }),
      mode: Object.freeze({ type: 'enum', names: Object.freeze(['FAST', 'SAFE']) }),
      note: Object.freeze({ type: 'nullable', value: Object.freeze({ type: 'string' }) }),
      tags: Object.freeze({ type: 'array', items: Object.freeze({ type: 'string' }) }),
      meta: Object.freeze({ type: 'record', values: Object.freeze({ type: 'int32' }) })
    }),
    required: Object.freeze(['id']),
    additionalProperties: false
  });
  const looseSchema = Object.freeze({
    type: 'object',
    properties: Object.freeze({
      id: Object.freeze({ type: 'int32' }),
      raw: Object.freeze({ type: 'bytes' }),
      big: Object.freeze({ type: 'int64' })
    }),
    required: Object.freeze(['id'])
  });

  function capture(codec, text, opts, s) {
    try {
      return { ok: true, value: codec.parseFrameworkJsonV1(text, opts, s) };
    } catch (error) {
      return { ok: false, name: error.name, message: error.message };
    }
  }

  const validCases = [
    // Compact integers (including boundaries 999, 1000, -999, -1000, -0, scientific, floats)
    [
      '{"id":0,"a":9,"b":99,"c":999,"d":1000,"e":12345,"f":-9,"g":-99,"h":-999,"i":-1000,"j":-12345}',
      protoOpts,
      undefined
    ],
    ['{"z":-0,"f":1.25,"s":1e3,"big":1000000000}', protoOpts, undefined],
    // Multi-byte UTF-8, emoji surrogate pairs, and large payloads
    [JSON.stringify({ text: '한글😀☃é', payload: 'A'.repeat(65536) }), protoOpts, undefined],
    // Escapes with colons and quotes
    [String.raw`{"a":"x:y\"z\\","b":"\u0041\n\t","c":[true,false,null,{}]}`, protoOpts, undefined],
    // Pretty-printed JSON with whitespace
    ['{ "id" : 1 , "arr" : [ 1 , 2 , 3 ] }', protoOpts, undefined],
    // Schema-validated compact, escaped, and unknown-property stripping
    [
      '{"id":42,"count":7,"big":"-9223372036854775808","ubig":"18446744073709551615","raw":"AQID","mode":"FAST","note":null,"tags":["a","b"],"meta":{"k":1}}',
      protoOpts,
      schema
    ],
    ['{"raw":"AQID","extra":1,"id":5,"big":"123","extra2":"drop"}', protoOpts, looseSchema],
    [String.raw`{"\u0069d":7,"raw":"AQID","big":"9"}`, protoOpts, looseSchema]
  ];

  const invalidCases = [
    // UTF-8 BOM
    ['\ufeff{"id":1}', protoOpts, undefined],
    ['\ufeff{"id":1}', protoOpts, schema],
    // Duplicate keys (plain, nested, escaped alias, scientific-length trick, empty key)
    ['{"a":1,"a":2}', protoOpts, undefined],
    ['{"a":1,"a":1e3}', protoOpts, undefined],
    ['{"a":1,"a":1e9}', protoOpts, undefined],
    ['{"a":1,"a":1.5}', protoOpts, undefined],
    ['{"a":1,"a":12345}', protoOpts, undefined],
    ['{"":1,"":2}', protoOpts, undefined],
    ['{"outer":{"k":1,"k":2}}', protoOpts, undefined],
    ['{"arr":[{"k":1,"k":2}]}', protoOpts, undefined],
    [String.raw`{"id":1,"\u0069d":2}`, protoOpts, schema],
    ['{"id":1,"id":2}', protoOpts, schema],
    // Forbidden prototype keys (top-level, nested, escaped, with and without schema)
    ['{"__proto__":1}', protoOpts, undefined],
    ['{"prototype":1}', protoOpts, undefined],
    ['{"constructor":1}', protoOpts, undefined],
    ['{"nested":{"__proto__":1}}', protoOpts, undefined],
    ['{"arr":[{"constructor":1}]}', protoOpts, undefined],
    ['{"a":1000,"__proto__":1}', protoOpts, undefined],
    [String.raw`{"\u005f_proto__":1}`, protoOpts, undefined],
    ['{"id":1,"__proto__":1}', protoOpts, schema],
    ['{"id":1,"constructor":1}', protoOpts, schema],
    // Non-finite numbers
    ['{"a":1e309}', protoOpts, undefined],
    ['{"a":1000,"b":-1e309}', protoOpts, undefined],
    ['{"id":1,"x":1e309}', protoOpts, schema],
    // Invalid escapes and syntax errors
    ['{"a":"bad\\x"}', protoOpts, undefined],
    ['{"a":"unterminated', protoOpts, undefined],
    ['{"a":1} trailing', protoOpts, undefined],
    ['{"a":1,}', protoOpts, undefined],
    ['{"bad\nkey":1}', protoOpts, undefined],
    // Schema type, range, base64, required, and additionalProperties errors
    ['{}', protoOpts, schema],
    ['{"id":"not-int"}', protoOpts, schema],
    ['{"id":2147483648}', protoOpts, schema],
    ['{"id":1,"count":-1}', protoOpts, schema],
    ['{"id":1,"big":"01"}', protoOpts, schema],
    ['{"id":1,"ubig":"18446744073709551616"}', protoOpts, schema],
    ['{"id":1,"raw":"AB=="}', protoOpts, schema],
    ['{"id":1,"mode":"UNKNOWN"}', protoOpts, schema],
    ['{"id":1,"tags":[123]}', protoOpts, schema],
    ['{"id":1,"meta":{"k":"bad"}}', protoOpts, schema],
    ['{"id":1,"unknown":true}', protoOpts, schema]
  ];

  for (const [, codec] of codecs) {
    for (const [text, opts, s] of [...validCases, ...invalidCases]) {
      const fastResult = capture(codec, text, opts, s);
      // Boxed String bypasses the typeof === 'string' fast path and runs JsonPropertyScanner.
      const scannerResult = capture(codec, new String(text), opts, s);
      assert.deepEqual(fastResult, scannerResult, `Mismatch for input: ${text.slice(0, 80)}`);
    }
  }
});

test('UTF-8 encoder matches JSON.stringify bytes for Korean, emoji, lone surrogates, controls and escapes', () => {
  const controlChars = Array.from({ length: 0x20 }, (_, code) => String.fromCharCode(code)).join(
    ''
  );
  const samples = [
    // Short (<48) Korean, emoji, lone surrogates, controls, escapes, and DEL (0x7f)
    { k: '한글 테스트', 한글키: '값' },
    { emoji: '😀🎉👨‍👩‍👧‍👦', '🔑': '🚀' },
    { loneHigh: '\ud800', loneLow: '\udfff', mixed: 'a\ud800b\udfffc', '\ud800key': 'v' },
    { ctrl: controlChars, esc: 'quote"slash\\del\x7f', 'k"\\\n': 'v\t\r\b\f' },
    // Medium (48..16384): exercises speculative UTF-8 write + SWAR ASCII scan
    {
      cleanAscii: 'a'.repeat(128),
      cleanWithDel: 'a'.repeat(60) + '\x7f' + 'b'.repeat(60),
      korean: '한글'.repeat(40),
      emoji: '😀🎉'.repeat(30),
      loneStart: '\ud800' + 'a'.repeat(64),
      loneMid: 'a'.repeat(33) + '\udfff' + 'b'.repeat(33),
      loneEnd: 'a'.repeat(64) + '\ud800',
      ['longKey_' + 'x'.repeat(60)]: 'ok',
      ['longEscKey_' + 'x'.repeat(50) + '"']: 'ok'
    },
    // Long (>16384, UTF8_DIRECT_SPECULATIVE_LIMIT): exercises byteLengthUtf8 + SWAR scan
    {
      cleanLong: 'z'.repeat(20_000),
      koreanLong: '가'.repeat(10_000),
      emojiLong: '😀'.repeat(10_000),
      loneLong: 'a'.repeat(10_000) + '\ud800' + 'b'.repeat(10_000),
      escLong: 'a'.repeat(10_000) + '\\' + 'b'.repeat(10_000)
    }
  ];

  // Exercise every SWAR alignment offset (0..7) and tail offset for control/quote/backslash
  for (const ch of ['\x00', '\x01', '\x1f', '"', '\\']) {
    for (const offset of [0, 1, 2, 3, 4, 5, 6, 7, 56, 57, 58, 59, 60, 61, 62, 63]) {
      const s = 'a'.repeat(offset) + ch + 'b'.repeat(64 - offset);
      samples.push({ offset, s });
    }
    // Also at unaligned head/tail in >16KiB string
    samples.push({ bigHead: 'a'.repeat(3) + ch + 'b'.repeat(17_000) });
    samples.push({ bigTail: 'a'.repeat(17_000) + ch + 'b'.repeat(2) });
  }

  for (const sample of samples) {
    const expected = Buffer.from(JSON.stringify(sample), 'utf8');
    const encoded = nodeJson.encodeFrameworkJsonV1Utf8(sample);
    assert.deepEqual(Buffer.from(encoded), expected);
    const borrowed = nodeJson.withBorrowedFrameworkJsonV1Utf8(sample, undefined, (bytes) =>
      Buffer.from(bytes)
    );
    assert.deepEqual(borrowed, expected);
  }
});

test('UTF-8 encoder handles payloads larger than initial and max-retained scratch buffers', () => {
  // Exceeds UTF8_SCRATCH_INITIAL_BYTES (65_536)
  const overInitial = { kind: 'over-initial', body: 'A'.repeat(90_000), note: '한글😀' };
  const expectedInitial = Buffer.from(JSON.stringify(overInitial), 'utf8');
  assert.deepEqual(Buffer.from(nodeJson.encodeFrameworkJsonV1Utf8(overInitial)), expectedInitial);

  // Exceeds UTF8_SCRATCH_MAX_RETAINED_BYTES (1_048_576) and triggers scratch shrink on release
  const overMax = { kind: 'over-max', body: 'B'.repeat(1_200_000), tail: '끝"\\\n' };
  const expectedMax = Buffer.from(JSON.stringify(overMax), 'utf8');
  const borrowedMax = nodeJson.withBorrowedFrameworkJsonV1Utf8(overMax, undefined, (bytes) =>
    Buffer.from(bytes)
  );
  assert.deepEqual(borrowedMax, expectedMax);

  // Subsequent encode after shrink must still work cleanly with the reset scratch & words view
  const afterReset = {
    ok: true,
    clean: 'c'.repeat(128),
    esc: 'd'.repeat(60) + '"' + 'e'.repeat(10)
  };
  assert.deepEqual(
    Buffer.from(nodeJson.encodeFrameworkJsonV1Utf8(afterReset)),
    Buffer.from(JSON.stringify(afterReset), 'utf8')
  );
});

test('UTF-8 encoder supports re-entrant encoding inside withBorrowed callback and getters', () => {
  const outerValue = { outer: '한글😀', pad: 'x'.repeat(100) };
  const innerValue = { inner: 'nested"\\\ud800', pad: 'y'.repeat(100) };
  const expectedOuter = Buffer.from(JSON.stringify(outerValue), 'utf8');
  const expectedInner = Buffer.from(JSON.stringify(innerValue), 'utf8');

  let innerEncoded;
  let innerBorrowed;
  const outerSnapshotAfterInner = nodeJson.withBorrowedFrameworkJsonV1Utf8(
    outerValue,
    undefined,
    (outerBytes) => {
      innerEncoded = Buffer.from(nodeJson.encodeFrameworkJsonV1Utf8(innerValue));
      innerBorrowed = nodeJson.withBorrowedFrameworkJsonV1Utf8(innerValue, undefined, (bytes) =>
        Buffer.from(bytes)
      );
      return Buffer.from(outerBytes);
    }
  );
  assert.deepEqual(innerEncoded, expectedInner);
  assert.deepEqual(innerBorrowed, expectedInner);
  assert.deepEqual(outerSnapshotAfterInner, expectedOuter);

  // Re-entrant encode triggered from an object getter while outer encode is active
  let getterInnerBytes;
  const reentrantObj = {
    before: 'a'.repeat(64),
    get trigger() {
      getterInnerBytes = Buffer.from(
        nodeJson.encodeFrameworkJsonV1Utf8({ nested: '한글', raw: 'z'.repeat(80) })
      );
      return 'after-nested';
    },
    after: '😀'
  };
  const outerBytes = Buffer.from(nodeJson.encodeFrameworkJsonV1Utf8(reentrantObj));
  assert.deepEqual(
    getterInnerBytes,
    Buffer.from(JSON.stringify({ nested: '한글', raw: 'z'.repeat(80) }), 'utf8')
  );
  assert.deepEqual(
    outerBytes,
    Buffer.from(
      JSON.stringify({ before: 'a'.repeat(64), trigger: 'after-nested', after: '😀' }),
      'utf8'
    )
  );
});

test('schema-validated __proto__ without rejectPropertyName preserves prototype and own keys', () => {
  const numRecord = Object.freeze({ type: 'record', values: Object.freeze({ type: 'int32' }) });
  const objLeaf = Object.freeze({
    type: 'object',
    properties: Object.freeze({ x: Object.freeze({ type: 'int32' }) }),
    required: Object.freeze([])
  });
  const objRecord = Object.freeze({ type: 'record', values: objLeaf });
  const objWithDeclaredProtoNum = Object.freeze({
    type: 'object',
    properties: Object.freeze({
      ['__proto__']: Object.freeze({ type: 'int32' }),
      a: Object.freeze({ type: 'int32' })
    }),
    required: Object.freeze([])
  });
  const objWithDeclaredProtoObj = Object.freeze({
    type: 'object',
    properties: Object.freeze({
      ['__proto__']: objLeaf,
      a: Object.freeze({ type: 'int32' })
    }),
    required: Object.freeze([])
  });
  assert.equal(
    Object.prototype.hasOwnProperty.call(objWithDeclaredProtoNum.properties, '__proto__'),
    true
  );
  assert.equal(
    Object.prototype.hasOwnProperty.call(objWithDeclaredProtoObj.properties, '__proto__'),
    true
  );
  const objStrippingUnknown = Object.freeze({
    type: 'object',
    properties: Object.freeze({ a: Object.freeze({ type: 'int32' }) }),
    required: Object.freeze([])
  });
  const nestedSchema = Object.freeze({
    type: 'object',
    properties: Object.freeze({
      recNum: numRecord,
      recObj: objRecord,
      objDeclared: objWithDeclaredProtoObj,
      objStripped: objStrippingUnknown,
      arr: Object.freeze({ type: 'array', items: objWithDeclaredProtoObj })
    }),
    required: Object.freeze([])
  });

  function snapshotObject(value) {
    if (value === null || typeof value !== 'object') return value;
    if (Array.isArray(value)) return value.map(snapshotObject);
    const proto = Object.getPrototypeOf(value);
    const ownNames = Object.getOwnPropertyNames(value);
    const entries = {};
    for (const name of ownNames) {
      entries[name] = snapshotObject(value[name]);
    }
    return {
      isObjectProto: proto === Object.prototype,
      protoSnapshot: proto === Object.prototype ? null : snapshotObject(proto),
      ownNames,
      keys: Object.keys(value),
      hasOwnProto: Object.prototype.hasOwnProperty.call(value, '__proto__'),
      entries,
      json: JSON.stringify(value)
    };
  }

  const cases = [
    // record with number and object values, alone and with sibling keys in both orders
    ['{"__proto__":1}', numRecord],
    ['{"__proto__":1,"a":2}', numRecord],
    ['{"a":2,"__proto__":1}', numRecord],
    ['{"__proto__":{"x":7}}', objRecord],
    ['{"__proto__":{"x":7},"a":{"x":8}}', objRecord],
    ['{"a":{"x":8},"__proto__":{"x":7}}', objRecord],
    // object with declared __proto__ property (number & object, with/without stripped extras, both orders)
    ['{"__proto__":1}', objWithDeclaredProtoNum],
    ['{"__proto__":1,"a":2}', objWithDeclaredProtoNum],
    ['{"a":2,"__proto__":1}', objWithDeclaredProtoNum],
    ['{"__proto__":1,"drop":9,"a":2}', objWithDeclaredProtoNum],
    ['{"drop":9,"__proto__":1,"a":2}', objWithDeclaredProtoNum],
    ['{"__proto__":{"x":5}}', objWithDeclaredProtoObj],
    ['{"__proto__":{"x":5},"a":2}', objWithDeclaredProtoObj],
    ['{"a":2,"__proto__":{"x":5}}', objWithDeclaredProtoObj],
    ['{"__proto__":{"x":5},"drop":9,"a":2}', objWithDeclaredProtoObj],
    ['{"drop":9,"__proto__":{"x":5},"a":2}', objWithDeclaredProtoObj],
    // object where __proto__ is an unknown (stripped) property
    ['{"__proto__":1,"a":2}', objStrippingUnknown],
    ['{"a":2,"__proto__":1}', objStrippingUnknown],
    ['{"__proto__":{"x":5},"a":2}', objStrippingUnknown],
    ['{"a":2,"__proto__":{"x":5},"extra":3}', objStrippingUnknown],
    // nested record, object, and array containers
    [
      '{"recNum":{"__proto__":1,"k":2},"recObj":{"__proto__":{"x":3},"k":{"x":4}},"objDeclared":{"__proto__":{"x":5},"a":6},"objStripped":{"__proto__":{"x":7},"a":8},"arr":[{"__proto__":{"x":9},"a":10}]}',
      nestedSchema
    ]
  ];

  const identityReviver = (_key, value) => value;
  for (const [, codec] of codecs) {
    for (const [text, schema] of cases) {
      const actual = codec.parseFrameworkJsonV1(text, {}, schema);
      // Boxed String + identity reviver forces JsonPropertyScanner + non-inPlace copy path.
      const expected = codec.parseFrameworkJsonV1(new String(text), {}, schema, identityReviver);
      assert.deepEqual(
        snapshotObject(actual),
        snapshotObject(expected),
        `Prototype/own-key mismatch for: ${text}`
      );
      assert.equal(
        Object.prototype.hasOwnProperty.call(actual, '__proto__'),
        false,
        `Own __proto__ must not remain on result for: ${text}`
      );
    }
    // Sanity-check that object-valued __proto__ actually sets the prototype on both record and object schemas.
    assert.deepEqual(
      Object.getPrototypeOf(
        codec.parseFrameworkJsonV1('{"__proto__":{"x":7},"a":{"x":8}}', {}, objRecord)
      ),
      { x: 7 }
    );
    assert.deepEqual(
      Object.getPrototypeOf(
        codec.parseFrameworkJsonV1('{"__proto__":{"x":5},"a":2}', {}, objWithDeclaredProtoObj)
      ),
      { x: 5 }
    );
    assert.equal(
      Object.getPrototypeOf(
        codec.parseFrameworkJsonV1('{"__proto__":{"x":5},"a":2}', {}, objStrippingUnknown)
      ),
      Object.prototype
    );
  }
});
