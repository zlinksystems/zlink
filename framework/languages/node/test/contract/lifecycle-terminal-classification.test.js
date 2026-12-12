'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { ServiceWireFrameworkErrorCode: code } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');

const {
  ZLinkFrameworkErrorKind
} = require('../../packages/framework/dist/contracts/Errors/ZLinkFrameworkException');
const {
  wireReplyFailureException
} = require('../../packages/framework/dist/runtime/framework-errors-internal');
const {
  RequestResult
} = require('../../packages/framework/dist/runtime/backend/runtime-values');

//  Ownership-aware classification of lifecycle completion terminals
//  (Actor join, User Spot create/close). These paths formerly collapsed every
//  non-OK terminal to NotFound / InternalFailure; per spec
//  32-framework-error-model:81-118, 99-108 the (terminal, fine) pair determines
//  the public kind, a remote another-node queue is Unavailable, and only the
//  placement admission terminal Backpressured(113) is Unavailable.

test('coarse lifecycle terminals classify by ownership (finding 3)', () => {
  const cases = [
    //  Remote operation-table saturation is another node's queue: Unavailable,
    //  NOT InternalFailure.
    [RequestResult.Busy, 0, ZLinkFrameworkErrorKind.Unavailable],
    [RequestResult.Conflict, 0, ZLinkFrameworkErrorKind.Unavailable],
    [RequestResult.NotConnected, 0, ZLinkFrameworkErrorKind.Unavailable],
    //  A missing handler surfaced as InvalidState is an invalid operation.
    [RequestResult.InvalidState, 0, ZLinkFrameworkErrorKind.InvalidOperation],
    //  Placement admission capacity is the target's admission decision.
    [RequestResult.Backpressured, 0, ZLinkFrameworkErrorKind.Unavailable],
    [RequestResult.TimedOut, 0, ZLinkFrameworkErrorKind.DeadlineExceeded],
    [RequestResult.Terminated, 0, ZLinkFrameworkErrorKind.ShuttingDown],
    [RequestResult.NotFound, 0, ZLinkFrameworkErrorKind.NotFound]
  ];
  for (const [terminal, errno, expected] of cases) {
    const error = wireReplyFailureException(terminal, errno, 'lifecycle failure');
    assert.equal(
      error.kind,
      expected,
      `terminal ${terminal} errno ${errno} => ${expected}`
    );
  }
});

test('fine failure codes refine the coarse terminal (finding 1)', () => {
  //  failureErrno is authoritative when present; the terminal is ignored.
  const cases = [
    [code.workerQueueFull, ZLinkFrameworkErrorKind.Unavailable],       // workerQueueFull (remote queue)
    [code.workerTimedOut, ZLinkFrameworkErrorKind.DeadlineExceeded],  // workerTimedOut
    [code.workerFailed, ZLinkFrameworkErrorKind.InternalFailure],   // workerFailed
    [code.spotGenerationStale, ZLinkFrameworkErrorKind.InvalidOperation],  // spotGenerationStale
    [code.spotMoving, ZLinkFrameworkErrorKind.Unavailable],       // spotMoving
    [code.relocationDataLost, ZLinkFrameworkErrorKind.DataLost],          // relocationDataLost
    [code.actorAlreadyExists, ZLinkFrameworkErrorKind.AlreadyExists],      // actorAlreadyExists
    [code.actorTypeMismatch, ZLinkFrameworkErrorKind.TypeMismatch],       // actorTypeMismatch
    [code.actorSessionNotBound, ZLinkFrameworkErrorKind.InvalidOperation]    // actorSessionNotBound
  ];
  for (const [errno, expected] of cases) {
    const error = wireReplyFailureException(105, errno, 'lifecycle failure');
    assert.equal(error.kind, expected, `errno ${errno} => ${expected}`);
  }
});

test('remote Actor create classifies by ownership, not InternalFailure (round-10 finding 2)', () => {
  //  actor-placement-coordinator now routes every non-OK remote create
  //  completion through wireReplyFailureException instead of collapsing to
  //  ActorCreateFailed/InternalFailure.
  const cases = [
    //  Target operation-table/queue saturation: another node's queue.
    [RequestResult.Busy, 0, ZLinkFrameworkErrorKind.Unavailable],
    //  Reply not received within the deadline.
    [RequestResult.TimedOut, 0, ZLinkFrameworkErrorKind.DeadlineExceeded],
    //  Target shutting down is not an internal failure.
    [RequestResult.Terminated, 0, ZLinkFrameworkErrorKind.ShuttingDown],
    //  No node able to host placement is Unavailable.
    [RequestResult.Backpressured, 0, ZLinkFrameworkErrorKind.Unavailable],
    //  A protocol-level fine code refines the terminal.
    [RequestResult.Conflict, code.requestProtocolError, ZLinkFrameworkErrorKind.ProtocolError]
  ];
  for (const [terminal, errno, expected] of cases) {
    const error = wireReplyFailureException(terminal, errno, 'remote create failure');
    assert.equal(
      error.kind,
      expected,
      `create terminal ${terminal} errno ${errno} => ${expected}`
    );
  }
});

test('Actor destroy classifies the completion pair, not NotFound (round-10 finding 4)', () => {
  //  actors/index destroy now routes the (terminalResult, failureErrno) pair
  //  through wireReplyFailureException instead of collapsing every failure to
  //  ActorRouteNotFound; only genuine route/target-not-found causes stay
  //  NotFound.
  const cases = [
    [105, code.workerQueueFull, ZLinkFrameworkErrorKind.Unavailable],       // workerQueueFull
    [105, code.workerTimedOut, ZLinkFrameworkErrorKind.DeadlineExceeded],  // workerTimedOut
    [RequestResult.Terminated, 0, ZLinkFrameworkErrorKind.ShuttingDown],
    [105, code.handlerNotFound, ZLinkFrameworkErrorKind.NotFound],           // routeHandlerNotFound
    [105, code.requestTargetNotFound, ZLinkFrameworkErrorKind.NotFound],          // requestTargetNotFound
    [RequestResult.NotFound, 0, ZLinkFrameworkErrorKind.NotFound]
  ];
  for (const [terminal, errno, expected] of cases) {
    const error = wireReplyFailureException(terminal, errno, 'destroy failure');
    assert.equal(
      error.kind,
      expected,
      `destroy terminal ${terminal} errno ${errno} => ${expected}`
    );
  }
});

test('wire decode failures surface as public ProtocolError (round-11)', () => {
  //  The wire codec throws ServiceWireProtocolError (a plain Error) when a
  //  remote lifecycle reply cannot be processed — malformed actorCreate tail,
  //  bad frame count, inconsistent payload. requestUserSpotOperation (User Spot
  //  create/close + Actor create) and completeRemoteReply (join/...)
  //  translate it at the awaiting boundary so callers observe the public
  //  ProtocolError kind (spec 32-framework-error-model:58-60, 91-92).
  const {
    translateWireReplyDecodeError
  } = require('../../packages/framework/dist/runtime/framework-errors-internal');
  const {
    ServiceWireProtocolError
  } = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
  const {
    ZLinkFrameworkException
  } = require('../../packages/framework/dist/contracts/Errors/ZLinkFrameworkException');

  const translated = translateWireReplyDecodeError(
    new ServiceWireProtocolError('Truncated Actor create terminal.')
  );
  assert.ok(translated instanceof ZLinkFrameworkException);
  assert.equal(translated.kind, ZLinkFrameworkErrorKind.ProtocolError);
  assert.match(translated.message, /Truncated Actor create terminal\./);

  //  Already-classified and unrelated errors pass through by reference so an
  //  earlier classification (or a genuine transport error) keeps its kind.
  const classified = wireReplyFailureException(RequestResult.Busy, 0, 'busy');
  assert.equal(translateWireReplyDecodeError(classified), classified);
  const unrelated = new Error('unrelated');
  assert.equal(translateWireReplyDecodeError(unrelated), unrelated);
});
