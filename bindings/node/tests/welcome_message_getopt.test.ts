'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const zlink = require('@zlink-systems/zlink');

test('XPUB welcome message native getter reads values across the initial buffer boundary', () => {
  const ctx = zlink.createContext();
  const pub = zlink.createPubSocket(ctx);

  try {
    for (const length of [16, 255, 256, 257, 1024]) {
      const expected = Buffer.alloc(length, 0x41);
      pub.options.setWelcomeMessage(expected);

      // Exercise the internal Core getter path; welcomeMessage() is a cache readback.
      const actual = pub.options._socket.getSockOptRaw(0x3306);
      assert.deepEqual(actual, expected, `welcome message length ${length}`);
    }
  } finally {
    pub.close();
    ctx.close();
  }
});
