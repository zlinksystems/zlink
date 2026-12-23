import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { test } from 'node:test';
import { wireDirectory } from '../../scripts/wire-paths';

import { decodeRouteMeshIngress } from '../../packages/framework/src/runtime/foundation/route-mesh-service-wire';
import { sessionOwnerFenceMatches } from '../../packages/framework/src/runtime/foundation/service-stateful-runtime';
import {
  decodeStatefulHeader,
  encodeBoundSessionCloseHeader,
  encodeBoundSessionReplacedHeader
} from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';
import {
  internalFrameworkWireReply,
  wireReplyFailureException
} from '../../packages/framework/src/runtime/framework-errors-internal';
import { ZLinkFrameworkErrorKind } from '../../packages/framework/src/contracts';

/**
 * Session-Actor binding §4: every runtime encodes the stored Session owner
 * identity unchanged in commands 51 and 54, and the receiving Session owner
 * accepts only an exact match with its current values.
 */
interface SessionOwnerIdentityFixture {
  readonly sessionOwner: {
    readonly nodeRidHex: string;
    readonly nodeGeneration: string;
    readonly ownerId: string;
    readonly leaseGeneration: string;
  };
  readonly session: { readonly sessionRidHex: string; readonly bindingGeneration: string };
  readonly actor: {
    readonly actorId: string;
    readonly objectGeneration: string;
    readonly ownerNodeRidHex: string;
    readonly ownerNodeGeneration: string;
    readonly authorityOwnerGeneration: string;
    readonly ownerLeaseGeneration: string;
  };
  readonly correlation: string;
  readonly accepted: { readonly command51Hex: string; readonly command54Hex: string };
  readonly rejected: readonly {
    readonly name: string;
    readonly command51Hex: string;
    readonly command54Hex: string;
  }[];
  readonly descriptorUnavailable: {
    readonly errorKind: string;
    readonly terminalResult: string;
    readonly failureCode: string;
  };
}

const { v2Code } = require(
  resolve(
    wireDirectory,
    '../../languages/node/test/contract/helpers/framework-error-mapping-fixture'
  )
) as { v2Code: (previousNumber: number) => number };

test('Session owner identity contract: commands 51 and 54 carry the descriptor identity and the Session owner compares it exactly', () => {
  const fixture = JSON.parse(
    readFileSync('../../runtime/protocol/fixtures/session-owner-identity-v1.json', 'utf8')
  ) as SessionOwnerIdentityFixture;
  const text = (hex: string): string => Buffer.from(hex, 'hex').toString('utf8');
  const local = {
    nodeRid: text(fixture.sessionOwner.nodeRidHex),
    nodeGeneration: BigInt(fixture.sessionOwner.nodeGeneration),
    ownerId: fixture.sessionOwner.ownerId,
    leaseGeneration: BigInt(fixture.sessionOwner.leaseGeneration)
  };
  const retiredSession = {
    sessionOwnerNodeRid: local.nodeRid,
    sessionOwnerNodeGeneration: local.nodeGeneration,
    sessionOwnerId: local.ownerId,
    sessionOwnerLeaseGeneration: local.leaseGeneration,
    sessionRid: text(fixture.session.sessionRidHex),
    retiredBindingGeneration: BigInt(fixture.session.bindingGeneration)
  };
  const actorAuthority = {
    actor: {
      nodeRid: text(fixture.actor.ownerNodeRidHex),
      actorId: fixture.actor.actorId,
      generation: BigInt(fixture.actor.objectGeneration)
    },
    targetNodeGeneration: BigInt(fixture.actor.ownerNodeGeneration),
    authorityOwnerGeneration: BigInt(fixture.actor.authorityOwnerGeneration),
    ownerLeaseGeneration: BigInt(fixture.actor.ownerLeaseGeneration)
  };

  const golden = JSON.parse(readFileSync('test/fixtures/service-record-v2-protoc.json', 'utf8'))
    .sessionOwnerIdentity as Record<string, { command51Hex: string; command54Hex: string }>;
  const fences = (
    expected: NonNullable<(typeof golden)[string]>,
    session: typeof retiredSession
  ) => {
    const replacement = Buffer.from(expected.command51Hex, 'hex');
    const close = Buffer.from(expected.command54Hex, 'hex');
    assert.deepEqual(encodeBoundSessionReplacedHeader(actorAuthority, session), replacement);
    assert.deepEqual(
      encodeBoundSessionCloseHeader(BigInt(fixture.correlation), actorAuthority.actor, session),
      close
    );
    const replaced = decodeStatefulHeader(decodeRouteMeshIngress([replacement], false).wire);
    const closed = decodeStatefulHeader(decodeRouteMeshIngress([close], true).wire);
    assert.equal(replaced.kind, 'boundSessionReplaced');
    assert.equal(closed.kind, 'boundSessionClose');
    return [replaced.retiredSession, closed.session];
  };
  for (const fence of fences(golden.accepted!, retiredSession)) {
    assert.deepEqual(fence, retiredSession);
    assert.equal(sessionOwnerFenceMatches(local, fence), true);
  }
  const rejectedSessions = [
    { ...retiredSession, sessionOwnerId: 'session-host-other' },
    { ...retiredSession, sessionOwnerLeaseGeneration: retiredSession.sessionOwnerNodeGeneration }
  ];
  assert.equal(fixture.rejected.length, rejectedSessions.length);
  for (const [index, session] of rejectedSessions.entries()) {
    const { name } = fixture.rejected[index]!;
    for (const fence of fences(golden[name]!, session)) {
      assert.deepEqual(fence, session);
      assert.equal(sessionOwnerFenceMatches(local, fence), false, name);
    }
  }
});

test('Session owner identity contract: only the lease held right before the current one is also accepted', () => {
  const local = {
    nodeRid: 'session-node',
    nodeGeneration: 5n,
    ownerId: 'session-host',
    leaseGeneration: 9n,
    previousLeaseGeneration: 6n
  };
  const previous = {
    sessionOwnerNodeRid: 'session-node',
    sessionOwnerNodeGeneration: 5n,
    sessionOwnerId: 'session-host',
    sessionOwnerLeaseGeneration: 6n
  };
  assert.equal(sessionOwnerFenceMatches(local, previous), true);
  // Neither an older lease, nor one between the two that this host never held.
  for (const sessionOwnerLeaseGeneration of [5n, 8n, 10n])
    assert.equal(
      sessionOwnerFenceMatches(local, { ...previous, sessionOwnerLeaseGeneration }),
      false
    );
  for (const other of [
    { sessionOwnerNodeRid: 'other-node' },
    { sessionOwnerNodeGeneration: 4n },
    { sessionOwnerId: 'other-host' }
  ])
    assert.equal(sessionOwnerFenceMatches(local, { ...previous, ...other }), false);
  // The first token of a host, or a current lease that is no longer valid.
  assert.equal(
    sessionOwnerFenceMatches({ ...local, previousLeaseGeneration: undefined }, previous),
    false
  );
});

test('Session owner identity contract: a missing Session owner descriptor travels as Unavailable', () => {
  const fixture = JSON.parse(
    readFileSync('../../runtime/protocol/fixtures/session-owner-identity-v1.json', 'utf8')
  ) as SessionOwnerIdentityFixture;
  const unavailable = fixture.descriptorUnavailable;
  assert.equal(unavailable.errorKind, 'Unavailable');
  const wire = internalFrameworkWireReply(ZLinkFrameworkErrorKind.Unavailable);
  assert.deepEqual(wire, {
    terminalResult: Number(unavailable.terminalResult),
    failureCode: v2Code(Number(unavailable.failureCode))
  });
  assert.equal(
    wireReplyFailureException(wire.terminalResult, wire.failureCode, 'bind').kind,
    ZLinkFrameworkErrorKind.Unavailable
  );
});
