'use strict';
const assert = require('node:assert/strict');
const test = require('node:test');
const { ManualElapsedClock } = require('../helpers/manual-elapsed-clock');
const {
  ZLINK_NO_CONFIRMATION,
  ZLinkExecutionRight
} = require('../../packages/framework/dist/runtime/locations/execution-right');

/** Location runtime §5.1 with the default times of §5 and a clock the test moves. */
const SECOND = 1_000;
const MINUTE = 60 * SECOND;
const DAY = 24 * 60 * MINUTE;
const NANOSECOND = 0.000001;
const INTERVAL = 5 * SECOND;
const RENEW_TIMEOUT = 3 * SECOND;
const TTL = 30 * SECOND;
const ISOLATION = 60 * SECOND;
const STORE_START = Date.parse('2026-12-25T00:00:00Z');
const STORE = '00000000000000010000000000000002';
const OTHER_STORE = '00000000000000010000000000000003';
const TOKEN = { ownerId: 'owner', leaseGeneration: 7n };
const NEXT_TOKEN = { ownerId: 'owner', leaseGeneration: 8n };
const PEER = 'peer/1';
const RECONNECTED = 'peer/2';

/** Store times are given as milliseconds after STORE_START. */
class Host {
  clock = new ManualElapsedClock();
  elapsed = 0;

  constructor({ hostsObjects = true, onChanged = () => {} } = {}) {
    this.right = new ZLinkExecutionRight({
      clock: this.clock,
      renewIntervalMs: INTERVAL,
      renewTimeoutMs: RENEW_TIMEOUT,
      isolationTimeoutMs: ISOLATION,
      hostsObjects,
      onChanged
    });
  }

  open() {
    this.right.storeIdentified(STORE);
    this.claim(TOKEN);
    this.right.descriptorPublished(TOKEN);
    this.expect('allowed', this.right.state().term);
    return this;
  }

  openWithCompanion() {
    this.open();
    this.right.peerReady(PEER);
    this.news(PEER, 0);
    return this;
  }

  claim(token, storeMs = 0) {
    this.right.leaseClaimed(this.right.startAttempt(), token, grant(storeMs));
  }

  renew(token, storeMs) {
    this.right.leaseRenewed(this.right.startAttempt(), token, grant(storeMs));
  }

  unresolved(ended = true) {
    const attempt = this.right.startAttempt();
    if (ended) this.right.attemptUnresolved(attempt);
  }

  news(connection, storeMs, storeId = STORE) {
    this.right.probeAcknowledged(connection, ZLINK_NO_CONFIRMATION, news(storeMs, storeId));
  }

  /** Stops the process for nine seconds. Returns the renewal that runs first afterwards. */
  stall() {
    this.advance(9 * SECOND);
    return this.right.startAttempt();
  }

  loseStoreUntil(end) {
    this.loseStoreFor(end - this.elapsed);
  }

  /** The clock advances and every renewal at its interval stays unanswered. */
  loseStoreFor(duration) {
    let remaining = duration;
    while (remaining > INTERVAL) {
      this.advance(INTERVAL);
      this.unresolved();
      remaining -= INTERVAL;
    }
    this.advance(remaining);
    this.unresolved();
  }

  advance(duration) {
    this.clock.advance(duration);
    this.elapsed += duration;
  }

  reached(storeMs) {
    return this.right.hasStoreTimeReached(new Date(STORE_START + storeMs));
  }

  deadlineAfter(duration) {
    return {
      monotonicMs: this.clock.monotonicMs() + duration,
      wallMs: this.clock.wallMs() + Math.ceil(duration)
    };
  }

  expect(decision, term = 0, message = undefined) {
    assert.equal(this.right.check(term), decision, message);
  }
}

function grant(storeMs) {
  return {
    leaseExpiresAt: new Date(STORE_START + storeMs + TTL),
    storeNow: new Date(STORE_START + storeMs)
  };
}

function news(storeMs, storeId = STORE) {
  return { storeId, storeNow: new Date(STORE_START + storeMs) };
}

// Opening and claiming

test('the first claim stays closed until its descriptor is published', () => {
  const host = new Host();
  host.expect('paused');
  host.right.storeIdentified(STORE);
  host.claim(TOKEN);
  host.expect('paused');
  host.right.descriptorPublished(NEXT_TOKEN);
  host.expect('paused', 0, 'another lease was published');
  host.right.descriptorPublished(TOKEN);
  host.expect('allowed');
});

test('a late answer to an older claim does not replace the newer lease', () => {
  const host = new Host();
  host.right.storeIdentified(STORE);
  const older = host.right.startAttempt();
  host.claim(NEXT_TOKEN);
  host.right.descriptorPublished(NEXT_TOKEN);
  host.right.leaseClaimed(older, TOKEN, grant(0));
  host.expect('allowed');
});

test('a late answer to an older claim is refused after the newer lease was lost', () => {
  for (const lose of [
    (host) => host.right.leaseLost(NEXT_TOKEN),
    (host) => host.right.renewalRefused(host.right.startAttempt(), NEXT_TOKEN)
  ]) {
    const host = new Host();
    host.right.storeIdentified(STORE);
    const older = host.right.startAttempt();
    host.claim(NEXT_TOKEN);
    host.right.descriptorPublished(NEXT_TOKEN);
    lose(host);
    const { term } = host.right.state();

    host.right.leaseClaimed(older, TOKEN, grant(0));
    host.right.descriptorPublished(TOKEN);
    host.expect('paused', term, 'the old answer names no lease of this host');

    const newest = { ownerId: 'owner', leaseGeneration: 9n };
    host.claim(newest);
    host.right.descriptorPublished(newest);
    host.expect('allowed', term);
  }
});

// Store outage

for (const answered of [true, false])
  test(`a stopped Store never closes a host with a companion (attempts end: ${answered})`, () => {
    const host = new Host().openWithCompanion();
    for (let attempts = 0; attempts < 120; attempts++) {
      host.advance(INTERVAL);
      // A refused connection ends at once. A silent Store is still pending here.
      host.unresolved(answered);
      host.news(PEER, 0);
      host.expect('allowed', 0, `after ${host.elapsed} ms`);
    }
    // Store time stood still, so the same lease is renewed.
    host.renew(TOKEN, SECOND);
    host.expect('allowed');
    assert.equal(host.right.state().term, 0);
  });

test('a host that creates no objects never closes alone', () => {
  const host = new Host({ hostsObjects: false }).open();
  host.loseStoreFor(10 * MINUTE);
  host.expect('allowed');
});

// Rule 1

test('a refused renewal discards and a new claim opens only new objects', () => {
  const host = new Host().openWithCompanion();
  host.advance(INTERVAL);
  host.right.renewalRefused(host.right.startAttempt(), TOKEN);
  host.expect('lost');
  assert.equal(host.right.state().open, false);

  host.claim(NEXT_TOKEN);
  assert.equal(host.right.state().term, 1);
  host.expect('paused', 1);
  host.right.descriptorPublished(TOKEN);
  host.expect('paused', 1, 'a late publication of the old lease');
  host.right.descriptorPublished(NEXT_TOKEN);
  host.expect('allowed', 1);
  host.expect('lost', 0);
});

test('an exact read of another token discards only the lease it names', () => {
  const host = new Host().openWithCompanion();
  host.right.leaseLost(NEXT_TOKEN);
  host.expect('allowed');
  host.right.leaseLost(TOKEN);
  host.expect('lost');
  host.right.leaseLost(TOKEN);
  assert.equal(host.right.state().term, 1);
});

test('a claim of another token discards objects of the old lease', () => {
  const host = new Host().openWithCompanion();
  host.claim(NEXT_TOKEN);
  host.expect('lost');
  assert.equal(host.right.state().term, 1);
});

test('an object whose creation started before a discard never becomes ready', async () => {
  const host = new Host().openWithCompanion();
  const createdIn = host.right.state().term;
  const factory = deferred();
  let ready = 0;
  const creation = (async () => {
    await factory.promise;
    // The same question as before a turn, asked again after the await.
    if (host.right.check(createdIn) === 'allowed') ready++;
  })();
  host.right.leaseLost(TOKEN);
  host.claim(NEXT_TOKEN);
  host.right.descriptorPublished(NEXT_TOKEN);
  factory.resolve();
  await creation;
  assert.equal(ready, 0);
  host.expect('lost', createdIn);
  host.expect('allowed', host.right.state().term);
});

// Rule 2

test('news of the expiry discards', () => {
  const host = new Host().openWithCompanion();
  host.news(PEER, TTL - 1);
  host.expect('allowed');
  host.news(PEER, TTL);
  host.expect('lost');
  assert.equal(host.right.state().open, false);
});

for (const ended of [true, false])
  test(`an unresolved renewal postpones the expiry to its own (attempts end: ${ended})`, () => {
    const host = new Host().openWithCompanion();
    host.advance(INTERVAL);
    host.unresolved(ended);
    host.advance(INTERVAL);
    // Exactly ten seconds after the start of the last successful renewal.
    host.unresolved(ended);
    host.news(PEER, 43 * SECOND - 1);
    host.expect('allowed');
    host.news(PEER, 43 * SECOND);
    host.expect('lost');
  });

test('a renewal started after ten seconds does not postpone the expiry', () => {
  const host = new Host().openWithCompanion();
  host.advance(INTERVAL);
  host.unresolved();
  host.advance(INTERVAL + 1);
  host.unresolved();
  // The renewal at five seconds still counts: 30 + 5 + 3.
  host.news(PEER, 38 * SECOND - 1);
  host.expect('allowed');
  host.news(PEER, 38 * SECOND);
  host.expect('lost');
});

test('a successful renewal forgets the unresolved ones', () => {
  const host = new Host().openWithCompanion();
  host.advance(INTERVAL);
  host.unresolved();
  host.advance(INTERVAL);
  host.renew(TOKEN, 10 * SECOND);
  host.news(PEER, 40 * SECOND - 1);
  host.expect('allowed');
  host.news(PEER, 40 * SECOND);
  host.expect('lost');
});

test('an older answer does not replace a newer renewal', () => {
  const host = new Host().openWithCompanion();
  host.advance(INTERVAL);
  const first = host.right.startAttempt();
  host.advance(INTERVAL);
  host.renew(TOKEN, 10 * SECOND);
  host.right.leaseRenewed(first, TOKEN, grant(5 * SECOND));
  host.news(PEER, 39 * SECOND);
  host.expect('allowed');
});

test('the answer of an older attempt leaves the newer one unresolved', () => {
  const host = new Host().openWithCompanion();
  host.advance(INTERVAL);
  const first = host.right.startAttempt();
  host.advance(INTERVAL);
  host.right.startAttempt();
  host.right.leaseRenewed(first, TOKEN, grant(5 * SECOND));
  // 35 + 5 + 3.
  host.news(PEER, 43 * SECOND - 1);
  host.expect('allowed');
  host.news(PEER, 43 * SECOND);
  host.expect('lost');
});

test('news of another Store neither expires the lease nor makes a companion', () => {
  const host = new Host().open();
  host.right.peerReady(PEER);
  host.news(PEER, DAY, OTHER_STORE);
  host.expect('allowed');
  assert.equal(host.reached(SECOND), false);
  host.loseStoreUntil(ISOLATION);
  host.expect('paused');
});

test('late news of a closed connection counts as Store time but not as a companion', () => {
  const host = new Host().openWithCompanion();
  host.right.peerClosed(PEER);
  host.news(PEER, 20 * SECOND);
  assert.equal(host.reached(20 * SECOND), true);
  host.news(PEER, 20 * SECOND);
  host.news(PEER, 10 * SECOND);
  assert.equal(host.reached(20 * SECOND), true);

  host.loseStoreUntil(ISOLATION);
  host.expect('paused');
  host.news(PEER, TTL + 13 * SECOND);
  host.expect('lost');
});

// Rule 3

test('a lone host closes at the isolation timeout and discards fifteen seconds later', () => {
  const host = new Host().open();
  host.loseStoreUntil(ISOLATION - 1);
  host.expect('allowed');
  host.loseStoreUntil(ISOLATION);
  host.expect('paused');
  host.loseStoreUntil(ISOLATION + 15 * SECOND - 1);
  host.expect('paused');
  host.loseStoreUntil(ISOLATION + 15 * SECOND);
  host.expect('lost');

  host.loseStoreFor(2 * MINUTE);
  assert.equal(host.right.state().term, 1, 'one loss discards once');
  assert.equal(host.right.state().open, false);
});

test('a companion lost after the isolation timeout closes at once and leaves the full fifteen seconds', () => {
  const host = new Host().openWithCompanion();
  host.loseStoreUntil(5 * MINUTE);
  host.expect('allowed');
  host.right.peerClosed(PEER);
  host.expect('paused');
  host.loseStoreFor(15 * SECOND - 1);
  host.expect('paused');
});

test('news just before fifteen seconds reopens the same objects', () => {
  const host = new Host().openWithCompanion();
  host.loseStoreUntil(5 * MINUTE);
  host.right.peerClosed(PEER);
  host.loseStoreFor(15 * SECOND - 1);
  host.right.peerReady(RECONNECTED);
  host.expect('paused', 0, 'the connection alone is no companion');
  host.news(RECONNECTED, 0);
  host.expect('allowed');
  assert.equal(host.right.state().term, 0);
});

test('news at fifteen seconds comes too late', () => {
  const host = new Host().openWithCompanion();
  host.loseStoreUntil(5 * MINUTE);
  host.right.peerClosed(PEER);
  host.right.peerReady(RECONNECTED);
  // No turn asked in between: the news itself must notice that the time has passed.
  host.advance(4 * SECOND);
  host.unresolved();
  host.advance(5 * SECOND);
  host.unresolved();
  host.advance(6 * SECOND);
  host.news(RECONNECTED, 0);
  host.expect('lost');
  host.expect('allowed', 1, 'new objects may use the lease');
});

test('a peer that only reconnects or sends no news is no companion', () => {
  const host = new Host().openWithCompanion();
  host.loseStoreUntil(5 * MINUTE);
  host.right.peerClosed(PEER);
  host.right.peerReady(RECONNECTED);
  host.right.probeAcknowledged(RECONNECTED, ZLINK_NO_CONFIRMATION, undefined);
  host.loseStoreFor(15 * SECOND);
  host.expect('lost');
});

test('a successful renewal reopens a host that closed alone', () => {
  const host = new Host().open();
  host.loseStoreUntil(ISOLATION + 10 * SECOND);
  host.expect('paused');
  host.renew(TOKEN, SECOND);
  host.expect('allowed');

  // The next loss is measured from this renewal.
  const renewedAt = host.elapsed;
  host.loseStoreUntil(renewedAt + ISOLATION - 1);
  host.expect('allowed');
  host.loseStoreUntil(renewedAt + ISOLATION);
  host.expect('paused');
});

test('a host without another object host never closes alone', () => {
  const host = new Host().open();
  host.right.otherObjectHostsListed(false);
  host.loseStoreFor(10 * MINUTE);
  host.expect('allowed');
  host.right.otherObjectHostsListed(true);
  host.expect('paused', 0, 'another MeshName can take the objects');
  host.right.otherObjectHostsListed(false);
  host.expect('allowed');
});

// Rule 4

for (const renewalFirst of [true, false])
  test(`a stall is noticed when the ${renewalFirst ? 'renewal' : 'turn'} runs first`, () => {
    const host = new Host().openWithCompanion();
    host.advance(8 * SECOND);
    // An event judges the time even when no deadline has passed.
    host.news(PEER, 8 * SECOND);
    host.expect('allowed', 0, 'exactly the limit is no stall');
    host.advance(1);
    let attempt;
    if (renewalFirst) {
      attempt = host.right.startAttempt();
      host.expect('paused');
    } else {
      host.expect('paused');
      assert.equal(host.right.confirmation().renewalNeeded, true);
      attempt = host.right.startAttempt();
    }
    const confirmation = host.right.confirmation();
    assert.equal(confirmation.renewalNeeded, false);
    assert.deepEqual(confirmation.unanswered, [PEER]);

    host.right.leaseRenewed(attempt, TOKEN, grant(8 * SECOND));
    host.expect('paused', 0, 'the peer has not answered');
    host.right.probeAcknowledged(PEER, confirmation.number, news(8 * SECOND));
    host.expect('allowed');
    assert.equal(host.right.confirmation(), undefined);
    assert.equal(host.right.state().term, 0);
  });

test('an answer before the renewal ends does not open', () => {
  const host = new Host().openWithCompanion();
  const attempt = host.stall();
  host.right.probeAcknowledged(PEER, host.right.confirmation().number, news(0));
  host.expect('paused');
  // The Store is unreachable, but the renewal has ended.
  host.right.attemptUnresolved(attempt);
  host.expect('allowed');
});

test('a renewal started before the stall does not confirm it', () => {
  const host = new Host().open();
  host.advance(INTERVAL);
  const before = host.right.startAttempt();
  host.advance(20 * SECOND);
  host.right.attemptUnresolved(before);
  host.expect('paused');
  host.unresolved();
  host.expect('allowed');
});

test('a peer that disconnects is not awaited', () => {
  const host = new Host().openWithCompanion();
  host.right.attemptUnresolved(host.stall());
  host.expect('paused');
  host.right.peerClosed(PEER);
  host.expect('allowed');
});

test('a late answer to a probe sent before the stall does not count', () => {
  const host = new Host().openWithCompanion();
  host.advance(20 * SECOND);
  // The late ACK is the first thing that runs after the stall.
  host.news(PEER, 0);
  host.expect('paused');
  host.unresolved();
  host.news(PEER, 0);
  host.expect('paused');
  assert.deepEqual(host.right.confirmation().unanswered, [PEER]);
});

test('news of the expiry that arrives with the last answer discards instead of opening', () => {
  const host = new Host().openWithCompanion();
  host.right.attemptUnresolved(host.stall());
  host.right.probeAcknowledged(PEER, host.right.confirmation().number, news(60 * SECOND));
  host.expect('lost');
  assert.equal(host.right.state().open, false);
});

test('the confirmation ends after fifteen seconds', () => {
  const host = new Host().openWithCompanion();
  host.stall();
  host.loseStoreFor(15 * SECOND - 1);
  host.expect('paused');
  host.advance(1);
  host.expect('allowed');
});

test('a second stall asks again but keeps the first fifteen seconds', () => {
  const host = new Host().openWithCompanion();
  const before = host.stall();
  const first = host.right.confirmation().number;
  host.advance(9 * SECOND);
  host.expect('paused');
  const second = host.right.confirmation();
  assert.notEqual(second.number, first);
  assert.equal(second.renewalNeeded, true);

  host.right.attemptUnresolved(before);
  assert.equal(host.right.confirmation().renewalNeeded, true, 'its renewal is old too');
  host.unresolved();
  host.right.probeAcknowledged(PEER, first, news(0));
  host.expect('paused', 0, 'the answer to the first number is old');
  host.advance(6 * SECOND - 1);
  host.expect('paused');
  host.advance(1);
  host.expect('allowed', 0, 'fifteen seconds after the first close');
});

test('a stall before the confirming renewal starts also needs new answers', () => {
  const host = new Host().openWithCompanion();
  host.advance(9 * SECOND);
  host.expect('paused');
  const first = host.right.confirmation().number;
  host.advance(9 * SECOND);
  host.right.probeAcknowledged(PEER, first, news(0));
  assert.deepEqual(host.right.confirmation().unanswered, [PEER]);
});

test('a stall that outlasts the confirmation is judged again', () => {
  const host = new Host().openWithCompanion();
  host.stall();
  host.advance(MINUTE);
  host.expect('paused', 0, 'nothing was confirmed since this stall');
  const confirmation = host.right.confirmation();
  host.unresolved();
  host.right.probeAcknowledged(PEER, confirmation.number, news(0));
  host.expect('allowed');
});

test('the stall that ends a confirmation gets its own fifteen seconds', () => {
  const host = new Host().openWithCompanion();
  host.stall();
  host.advance(MINUTE);
  host.expect('paused');
  host.unresolved();
  host.loseStoreFor(15 * SECOND - 1);
  host.expect('paused');
  host.advance(1);
  host.expect('allowed', 0, 'fifteen seconds after the second close');
});

test('two reasons to close must both end', () => {
  const host = new Host().open();
  host.loseStoreUntil(ISOLATION);
  host.expect('paused');
  host.advance(9 * SECOND);
  assert.notEqual(host.right.confirmation(), undefined);

  // The stall is confirmed, but the host is still alone.
  host.unresolved();
  assert.equal(host.right.confirmation(), undefined);
  host.expect('paused');
  host.right.peerReady(PEER);
  host.news(PEER, 0);
  host.expect('allowed');
});

test('a companion that returns does not end a stall', () => {
  const host = new Host().open();
  host.loseStoreUntil(ISOLATION);
  host.advance(9 * SECOND);
  host.right.peerReady(PEER);
  host.news(PEER, 0);
  host.expect('paused', 0, 'no renewal has ended since the stall');
  host.unresolved();
  host.expect('allowed');
});

test('an unpublished descriptor keeps a confirmed host closed', () => {
  const host = new Host();
  host.right.storeIdentified(STORE);
  host.claim(TOKEN);
  host.right.attemptUnresolved(host.stall());
  assert.equal(host.right.confirmation(), undefined);
  host.expect('paused');
  host.right.descriptorPublished(TOKEN);
  host.expect('allowed');
});

// Clocks

test('a suspend that stops the monotonic clock is a stall', () => {
  const host = new Host().openWithCompanion();
  host.clock.suspend(MINUTE);
  host.expect('paused');
  assert.notEqual(host.right.confirmation(), undefined);
});

test('a suspend counts as time alone', () => {
  const host = new Host().open();
  host.clock.suspend(ISOLATION);
  host.expect('paused');
  host.clock.suspend(15 * SECOND);
  host.expect('lost');
});

test('a wall clock that jumps forward closes but discards nothing', () => {
  const host = new Host().open();
  host.clock.moveWallClock(DAY);
  host.expect('paused');
  host.loseStoreFor(14 * SECOND);
  host.renew(TOKEN, 14 * SECOND);
  host.expect('allowed');
  assert.equal(host.right.state().term, 0);
});

test('a wall clock that jumps back changes nothing', () => {
  const host = new Host().open();
  host.clock.moveWallClock(-DAY);
  host.expect('allowed');
  host.advance(8 * SECOND);
  host.expect('allowed');
  host.advance(NANOSECOND);
  host.expect('paused', 0, 'the monotonic clock still notices a stall');
  assert.equal(host.right.state().term, 0);
});

// Store change

test('a replaced Store drops everything read from the old one', () => {
  const host = new Host().openWithCompanion();
  host.advance(INTERVAL);
  const late = host.right.startAttempt();
  host.right.storeReplaced();
  host.expect('lost');
  assert.equal(host.right.directNews(), undefined);
  assert.equal(host.right.hasStoreTimeReached(new Date(0)), false);

  host.right.leaseRenewed(late, TOKEN, grant(5 * SECOND));
  host.right.leaseClaimed(late, TOKEN, grant(5 * SECOND));
  host.right.descriptorPublished(TOKEN);
  assert.equal(host.right.state().open, false, 'an answer of the old Store');
  assert.equal(host.right.directNews(), undefined);

  const newOwner = { ownerId: 'new-owner', leaseGeneration: 1n };
  host.right.storeIdentified(OTHER_STORE);
  host.claim(newOwner);
  host.right.descriptorPublished(newOwner);
  host.expect('allowed', 1);
  assert.equal(host.right.directNews().storeId, OTHER_STORE);
  host.news(PEER, DAY);
  host.expect('allowed', 1, 'news of the old Store');
});

test('a replaced Store forgets that no other object host was listed', () => {
  const host = new Host().open();
  host.right.otherObjectHostsListed(false);
  host.right.storeReplaced();
  host.right.storeIdentified(OTHER_STORE);
  host.claim(NEXT_TOKEN);
  host.right.descriptorPublished(NEXT_TOKEN);
  host.expect('allowed', 1);
  host.loseStoreFor(ISOLATION);
  host.expect('paused', 1);
});

test('another Store ID is a replaced Store', () => {
  const host = new Host().openWithCompanion();
  host.right.storeIdentified(STORE);
  host.expect('allowed');
  host.right.storeIdentified(OTHER_STORE);
  host.expect('lost');
});

test('news heard before the Store was identified counts afterwards', () => {
  const host = new Host();
  host.right.peerReady(PEER);
  host.news(PEER, 3 * SECOND);
  assert.equal(host.reached(0), false);
  host.right.storeIdentified(STORE);
  assert.equal(host.reached(3 * SECOND), true);
});

test('acknowledgments carry only what the Store itself answered', () => {
  const host = new Host().openWithCompanion();
  host.news(PEER, 20 * SECOND);
  assert.deepEqual(host.right.directNews(), news(0));
  host.right.storeAnswered(news(4 * SECOND));
  host.right.storeAnswered(news(3 * SECOND));
  host.right.storeAnswered(news(9 * SECOND, OTHER_STORE));
  assert.deepEqual(host.right.directNews(), news(4 * SECOND));
  assert.equal(host.reached(20 * SECOND), true);
});

// Decisions as values and notifications

test('validUntil is the next time the clock alone can decide', () => {
  const host = new Host();
  assert.equal(host.right.state().validUntil, undefined);
  host.open();
  assert.deepEqual(host.right.state().validUntil, host.deadlineAfter(8 * SECOND + NANOSECOND));
  host.loseStoreUntil(55 * SECOND);
  assert.deepEqual(host.right.state().validUntil, host.deadlineAfter(5 * SECOND));
  host.loseStoreUntil(ISOLATION);
  host.right.startAttempt();
  host.advance(8 * SECOND);
  host.right.startAttempt();
  assert.deepEqual(host.right.state().validUntil, host.deadlineAfter(7 * SECOND));
});

test('the listener runs after the change, once for each change', () => {
  const seen = [];
  const host = new Host({
    onChanged: () => seen.push([host.right.state().open, host.right.confirmation()?.number])
  });
  host.open();
  seen.length = 0;
  host.news(PEER, 0);
  host.renew(TOKEN, 0);
  assert.deepEqual(seen, [], 'nothing changed');
  host.advance(9 * SECOND);
  host.expect('paused');
  assert.deepEqual(seen, [[false, 1]]);
  host.unresolved();
  assert.deepEqual(seen, [
    [false, 1],
    [true, undefined]
  ]);
});

test('the listener hears of a deadline that moved closer', () => {
  let heard = 0;
  const host = new Host({ onChanged: () => heard++ }).openWithCompanion();
  host.loseStoreUntil(55 * SECOND);
  assert.deepEqual(host.right.state().validUntil, host.deadlineAfter(8 * SECOND + NANOSECOND));
  heard = 0;
  // Without a companion the isolation timeout comes before the next stall.
  host.right.peerClosed(PEER);
  assert.deepEqual(host.right.state().validUntil, host.deadlineAfter(5 * SECOND));
  assert.equal(heard, 1);
});

test('a listener that starts the confirming renewal leaves one confirmation', () => {
  let started = 0;
  const host = new Host({
    onChanged: () => {
      if (host.right.confirmation()?.renewalNeeded !== true) return;
      started++;
      host.right.attemptUnresolved(host.right.startAttempt());
    }
  });
  host.open();
  host.advance(9 * SECOND);
  host.right.check(0);
  host.expect('allowed');
  assert.equal(started, 1);
});

function deferred() {
  let resolve;
  const promise = new Promise((complete) => {
    resolve = complete;
  });
  return { promise, resolve };
}
