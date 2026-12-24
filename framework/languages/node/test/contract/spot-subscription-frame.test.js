const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkSpotSubscriptionDispatch } = require('../../packages/framework/dist/runtime/spots/spot-subscription-dispatch');

for (const count of [0, 1, 2, 3]) {
  test(`Spot subscription drops malformed publish with ${count} parts once`, async () => {
    const errors = [];
    const dispatch = new ZLinkSpotSubscriptionDispatch({
      dispatchErrors: {
        flow: { flowCreationEnabled: () => false },
        report: error => errors.push(error)
      }
    });
    const parts = Array.from({ length: count }, () => Buffer.from([0xff]));
    await dispatch.dispatchRecord('events', parts, null);
    assert.equal(errors.length, 1);
    assert.equal(errors[0].surface, 'spotSubscription');
    assert.equal(errors[0].reason, 'invalid_frame');
    assert.equal(errors[0].action, 'drop');
  });
}
