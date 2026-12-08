const assert = require('node:assert/strict');
const test = require('node:test');
const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  encodeFrameworkPayloadMessage
} = require('../../packages/framework/dist/runtime/messaging/payload-codec');

test('closed binding Message wrapped as encoded payload is rejected', () => {
  const source = zlink.Message.from(Buffer.from('payload'));
  source.close();
  assert.equal(source.refCount(), 0);
  const payload = framework.ZLinkMessage.fromEncoded(source);

  assert.throws(() => encodeFrameworkPayloadMessage(payload), TypeError);
});

test('live empty binding Message wrapped as encoded payload remains valid', () => {
  const source = zlink.Message.from(Buffer.alloc(0));
  assert.equal(source.refCount(), 1);
  const payload = framework.ZLinkMessage.fromEncoded(source);

  const encoded = encodeFrameworkPayloadMessage(payload);
  assert.equal(encoded.size(), 0);
  encoded.close();
  source.close();
});
