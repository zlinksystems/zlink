'use strict';
const { ZLinkInMemoryLocationStore } = require('../../packages/framework/dist');

const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist/internal');
const nestjs = require('../../packages/nestjs/dist');

const register = (options) =>
  framework.createFrameworkRegistration({ locations: { storeInstance: new ZLinkInMemoryLocationStore(), options } });

const LEASE_ENDS_FIRST = /ownerLeaseTtlMs - ownerLeaseFencingMarginMs/;
const CLOCK_DRIFT_FITS = /must not be greater than ownerLeaseFencingMarginMs/;
const EXPIRY_IS_KNOWN = /must be less than ownerIsolationTimeoutMs \+ ownerLeaseFencingMarginMs/;

const margin = 1_100;
/** The largest isolation timeout whose Store clock drift fits a margin of 1,100 ms. */
const longestIsolation = 200_000 - margin;

for (const { name, options, refused, message } of [
  {
    name: 'a renewal that starts one interval late ends before the lease',
    options: { ownerLeaseTtlMs: 13_001 },
    refused: { ownerLeaseTtlMs: 13_000 },
    message: LEASE_ENDS_FIRST
  },
  {
    name: 'a renewal timeout longer than the interval counts twice',
    options: {
      ownerLeaseRenewIntervalMs: 1_000,
      ownerLeaseRenewTimeoutMs: 4_000,
      ownerLeaseTtlMs: 13_001
    },
    refused: { ownerLeaseTtlMs: 13_000 },
    message: LEASE_ENDS_FIRST
  },
  {
    name: 'the margin covers the Store clock over the default isolation timeout',
    options: { ownerLeaseFencingMarginMs: 1_031 },
    refused: { ownerLeaseFencingMarginMs: 1_030 },
    message: CLOCK_DRIFT_FITS
  },
  {
    name: 'the margin covers the Store clock over a longer isolation timeout',
    options: { ownerLeaseFencingMarginMs: margin, ownerIsolationTimeoutMs: longestIsolation },
    refused: { ownerIsolationTimeoutMs: longestIsolation + 1 },
    message: CLOCK_DRIFT_FITS
  },
  {
    name: 'the news of an expiry arrives before other hosts take the objects',
    options: { ownerIsolationTimeoutMs: 51_001 },
    refused: { ownerIsolationTimeoutMs: 51_000 },
    message: EXPIRY_IS_KNOWN
  }
])
  test(`owner lease times: ${name}`, () => {
    assert.doesNotThrow(() => register(options));
    assert.throws(() => register({ ...options, ...refused }), {
      name: 'ZLinkConfigurationException',
      message
    });
  });

test('the isolation timeout is unset by default and follows a longer owner lease', () => {
  assert.equal(register({}).locations.options.ownerIsolationTimeoutMs, undefined);
  // 60 s would be too short for this lease. The default is the lease plus 30 s.
  const longer = { ownerLeaseTtlMs: 60_000 };
  assert.doesNotThrow(() => register(longer));
  assert.throws(() => register({ ...longer, ownerIsolationTimeoutMs: 60_000 }), {
    message: EXPIRY_IS_KNOWN
  });
});

test('both builders set the isolation timeout', () => {
  const options = framework.createFrameworkOptions((builder) => {
    builder.configureLocations().ownerIsolationTimeoutMs(70_000);
  });
  assert.equal(
    framework.createFrameworkRegistration(options).locations.options.ownerIsolationTimeoutMs,
    70_000
  );
  const nest = nestjs.zlinkFramework();
  nest.configureLocations().ownerIsolationTimeoutMs(80_000);
  assert.equal(
    framework.createFrameworkRegistration(nest.build()).locations.options.ownerIsolationTimeoutMs,
    80_000
  );
});

for (const value of [0, -1, Number.NaN, Number.POSITIVE_INFINITY])
  test(`an isolation timeout of ${value} is refused`, () => {
    assert.throws(() => register({ ownerIsolationTimeoutMs: value }), {
      name: 'ZLinkConfigurationException',
      message: /ownerIsolationTimeoutMs must be a finite positive number/
    });
  });
