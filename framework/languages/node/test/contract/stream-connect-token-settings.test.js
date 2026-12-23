const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist/internal');

class Session {}

const valid = {
  enabled: true,
  key: new Uint8Array(32),
  protocolId: 0xffff_ffff_ffff_ffffn,
  spotAddress: '127.0.0.1:40000'
};

function register(options, authentication = 'Join') {
  return framework
    .createFrameworkRegistration({
      streamNodes: {
        stream: {
          bind: 'tcp://127.0.0.1:0',
          session: Session,
          authenticationPacketName: authentication ?? undefined,
          connectTokenVerification: options
        }
      }
    })
    .streamNodes.get('stream');
}

test('STREAM builder preserves connect token verification settings', () => {
  const registration = framework.createFrameworkRegistrationWithBuilder((options) => {
    options
      .addStreamNode('stream')
      .bind('tcp://127.0.0.1:0')
      .setAuthenticationAdmission('Join')
      .setConnectTokenVerification(valid)
      .registerSession(Session);
  });
  assert.equal(
    registration.streamNodes.get('stream').connectTokenVerification.protocolId,
    valid.protocolId
  );
});

test('Nest STREAM builder forwards verification settings to the Framework', () => {
  const { zlinkFramework } = require('../../packages/nestjs/dist');
  const built = zlinkFramework()
    .addStreamNode('stream')
    .bind('tcp://127.0.0.1:0')
    .setAuthenticationAdmission('Join')
    .setConnectTokenVerification(valid)
    .registerSession(Session)
    .build();
  const stream = framework
    .createFrameworkRegistration({ streamNodes: built.streams })
    .streamNodes.get('stream');
  assert.equal(stream.connectTokenVerification.protocolId, valid.protocolId);
});

test('STREAM connect token verification accepts a canonical IPv6 Spot address', () => {
  const spotAddress = '[2001:db8::1]:65535';
  assert.equal(
    register({ ...valid, spotAddress }).connectTokenVerification.spotAddress,
    spotAddress
  );
});

test('STREAM registration owns a copy of the current and previous keys', () => {
  const key = new Uint8Array(32).fill(17);
  const previousKey = new Uint8Array(32).fill(23);
  const registered = register({ ...valid, key, previousKey }).connectTokenVerification;
  key.fill(0);
  previousKey.fill(0);
  assert.equal(registered.key[0], 17);
  assert.equal(registered.previousKey[0], 23);
});

for (const [name, options, authentication] of [
  ['missing key', { key: undefined }],
  ['short key', { key: new Uint8Array(31) }],
  ['short previous key', { previousKey: new Uint8Array(31) }],
  ['missing protocol ID', { protocolId: undefined }],
  ['out-of-range protocol ID', { protocolId: 1n << 64n }],
  ['missing Spot address', { spotAddress: undefined }],
  ['DNS Spot address', { spotAddress: 'localhost:7' }],
  ['noncanonical Spot address', { spotAddress: '[0:0:0:0:0:0:0:1]:7' }],
  ['scoped Spot address', { spotAddress: '[fe80::1%1]:7000' }],
  ['zero Spot port', { spotAddress: '127.0.0.1:0' }],
  ['missing authentication packet name', {}, null]
]) {
  test(`STREAM connect token verification rejects ${name}`, () => {
    assert.throws(() => register({ ...valid, ...options }, authentication), {
      name: 'ZLinkConfigurationException'
    });
  });
}
