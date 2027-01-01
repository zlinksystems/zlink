const assert = require("node:assert/strict");
const test = require("node:test");
const { RequestResult } = require("../../packages/framework/dist/runtime/backend/runtime-values");
const {
  ServiceStatefulRuntime
} = require("../../packages/framework/dist/runtime/foundation/service-stateful-runtime");
const {
  parseServiceWireMessage
} = require("../../packages/framework/dist/runtime/foundation/service-wire-protobuf");
const serviceStatefulWire = require(
  "../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec"
);
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} = require("../../packages/framework/dist/contracts");
const {
  ZLinkActorSessionBindingRegistry,
  ZLinkActorSessionBindingTermination
} = require("../../packages/framework/dist/runtime/streams/actor-session-binding-registry");
const {
  ZLinkManagedStream
} = require("../../packages/framework/dist/runtime/streams/managed-stream");
const {
  ZLinkSessionActorCoordinator
} = require("../../packages/framework/dist/runtime/streams/session-actor-coordinator");
const {
  DefaultZLinkSessionContext
} = require("../../packages/framework/dist/runtime/streams/session-context");
const { sessionBindingControlPorts } = require("./fixtures/session-binding-control");
const { withTestSessionOwners } = require("./fixtures/session-owner-descriptors");

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function createSessionFixture(t) {
  const actor = { actorId: "player-1", generation: 1n, nodeRid: "actor-node" };
  const actorRef = { ...actor, meshName: "play", objectGeneration: actor.generation };
  const fence = {
    targetNodeGeneration: 4n,
    authorityOwnerGeneration: 3n,
    ownerLeaseGeneration: 4n
  };
  const pendingAdmissions = [];
  const nativeUnbinds = [];
  const runtime = withTestSessionOwners(
    new ServiceStatefulRuntime(
      {
        ...sessionBindingControlPorts(),
        observePeerRoute: () => ({ generation: 4n, ready: true }),
        observePeerRouteChanged: () => () => {},
        observePeerConnectionIntentRemoved: () => () => {},
        setServiceIngress() {},
        requestService(_target, parts) {
          const header = parseServiceWireMessage("ServiceRecord", parts[0]);
          const request = serviceStatefulWire.decodeStatefulHeader(header);
          assert.equal(request.kind, "boundSessionBind");
          const entry = deferred();
          pendingAdmissions.push({ request, resolve: entry.resolve });
          if (admissionWaiter !== undefined) {
            const notify = admissionWaiter;
            admissionWaiter = undefined;
            notify();
          }
          return entry.promise;
        },
        replyService() {}
      },
      "session-owner",
      1n
    )
  );
  t.after(() => runtime.close());

  let admissionWaiter;
  function waitForAdmission() {
    if (pendingAdmissions.length > 0) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      admissionWaiter = resolve;
    });
  }

  function admitNext(bindingGeneration) {
    const next = pendingAdmissions.shift();
    assert.ok(next, "expected a pending native bind admission");
    next.resolve([
      serviceStatefulWire.encodeStatefulReply(next.request.correlation, RequestResult.Ok, 0, {
        kind: "streamBind",
        bindingGeneration,
        authorityOwnerGeneration: fence.authorityOwnerGeneration
      })
    ]);
  }

  const routes = new ZLinkActorSessionBindingRegistry();

  function createSession(rid, options = {}) {
    const sent = [];
    const sentToActor = [];
    const received = [];
    const socket = {
      async submit(_rid, message) {
        sent.push(message);
      }
    };
    const service = {
      status: () => ({ state: 2 }),
      bindings: (sessionRid) => runtime.sessionBindings(sessionRid),
      captureSubmission: (binding) => runtime.captureSessionSubmission(binding),
      sendToActor(_binding, parts) {
        sentToActor.push(parts);
        return 0;
      },
      bindActor(sessionRid, target, timeout, replaced, authority, _close, activation) {
        return runtime.bindSession(
          sessionRid,
          target,
          timeout,
          async (_deliverRid, frame) => {
            received.push(Buffer.from(frame.payload).toString("utf8"));
            return true;
          },
          replaced,
          authority,
          async () => {},
          activation
        );
      },
      unbindActor(sessionRid, target, bindingGeneration, _timeout, onAdmitted) {
        nativeUnbinds.push({ sessionRid, actorId: target.actorId, bindingGeneration });
        onAdmitted?.();
        return { promise: Promise.resolve({ terminalResult: 0, failureCode: 0 }) };
      }
    };
    const completions = {
      async submit(submit) {
        const reply = await submit().promise;
        if (options.afterBindCompletion !== undefined) {
          await options.afterBindCompletion();
        }
        return { ...reply, parts: [] };
      }
    };
    const stream = new ZLinkManagedStream(socket, rid, undefined, service, completions);
    const context = new DefaultZLinkSessionContext({}, stream, async () => {
      stream.markTransportClosed();
    });
    return { stream, context, sent, sentToActor, received };
  }

  function createCoordinator(overrides = {}) {
    return new ZLinkSessionActorCoordinator(routes, {}, {
      actorAuthorityFenceResolver: async () => ({
        ownerNodeGeneration: fence.targetNodeGeneration,
        authorityOwnerGeneration: fence.authorityOwnerGeneration,
        ownerLeaseGeneration: fence.ownerLeaseGeneration
      }),
      ...overrides
    });
  }

  return {
    actorRef,
    routes,
    nativeUnbinds,
    createSession,
    createCoordinator,
    waitForAdmission,
    admitNext
  };
}

test("replacement Session bind commits and awaits confirmation when previous route is absent", async (t) => {
  const fixture = createSessionFixture(t);
  const confirmations = [];
  const pauseSecondFence = deferred();
  const secondFenceReached = deferred();
  let fenceCalls = 0;

  const coordinator = fixture.createCoordinator({
    actorAuthorityFenceResolver: async () => {
      fenceCalls += 1;
      if (fenceCalls === 2) {
        secondFenceReached.resolve();
        await pauseSecondFence.promise;
      }
      return {
        ownerNodeGeneration: 4n,
        authorityOwnerGeneration: 3n,
        ownerLeaseGeneration: 4n
      };
    },
    confirmRemoteActorSessionBinding: async (_actor, _signal, options) => {
      confirmations.push(options?.waitForAcknowledgement);
    }
  });

  const session1 = fixture.createSession("session-1");
  const bind1 = coordinator.bind(session1.context, fixture.actorRef);
  await fixture.waitForAdmission();
  fixture.admitNext(1n);
  const actor1 = await bind1;
  assert.equal(confirmations[0], true);

  const session2 = fixture.createSession("session-2");
  const bind2 = coordinator.bind(session2.context, fixture.actorRef);
  await secondFenceReached.promise;

  // Previous Session unbinds before replacement commits.
  await fixture.routes.unbind(
    fixture.actorRef.actorId,
    session1.context,
    actor1.bindingToken,
    ZLinkActorSessionBindingTermination.PhysicalDisconnect
  );
  assert.equal(await fixture.routes.currentRoute(fixture.actorRef.actorId), undefined);

  pauseSecondFence.resolve();
  await fixture.waitForAdmission();
  fixture.admitNext(2n);
  const actor2 = await bind2;

  const current = await fixture.routes.currentRoute(fixture.actorRef.actorId);
  assert.equal(current?.context, session2.context);
  assert.equal(actor2.ref.bindingGeneration, 2n);
  assert.equal(confirmations[1], true);

  // When the previous route disappears and owner confirmation fails, the bind rejects and rolls back.
  const pauseThirdFence = deferred();
  const thirdFenceReached = deferred();
  const failingCoordinator = fixture.createCoordinator({
    actorAuthorityFenceResolver: async () => {
      thirdFenceReached.resolve();
      await pauseThirdFence.promise;
      return {
        ownerNodeGeneration: 4n,
        authorityOwnerGeneration: 3n,
        ownerLeaseGeneration: 4n
      };
    },
    confirmRemoteActorSessionBinding: async (_actor, _signal, options) => {
      assert.equal(options?.waitForAcknowledgement, true);
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.Unavailable,
        "owner rejected confirmation"
      );
    }
  });

  const session3 = fixture.createSession("session-3");
  const bind3 = failingCoordinator.bind(session3.context, fixture.actorRef);
  await thirdFenceReached.promise;
  await fixture.routes.unbind(
    fixture.actorRef.actorId,
    session2.context,
    actor2.bindingToken,
    ZLinkActorSessionBindingTermination.PhysicalDisconnect
  );
  pauseThirdFence.resolve();
  await fixture.waitForAdmission();
  fixture.admitNext(3n);

  await assert.rejects(bind3, (error) => {
    assert.ok(error instanceof ZLinkFrameworkException);
    assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
    return true;
  });
  assert.equal(await fixture.routes.currentRoute(fixture.actorRef.actorId), undefined);
  assert.equal(session3.stream.actorBinding(fixture.actorRef.actorId), undefined);
  assert.equal(session3.context.findBoundActor(fixture.actorRef.actorId), undefined);
});

test("stale Session bind does not overwrite a newer binding generation", async (t) => {
  const fixture = createSessionFixture(t);
  const staleBindAdmitted = deferred();
  const releaseStaleBind = deferred();

  const coordinatorA = fixture.createCoordinator();
  const coordinatorB = fixture.createCoordinator();

  const session1 = fixture.createSession("session-1");
  const bind1 = coordinatorA.bind(session1.context, fixture.actorRef);
  await fixture.waitForAdmission();
  fixture.admitNext(1n);
  await bind1;

  // Session 2 receives binding generation 2n and pauses before route commit.
  const session2 = fixture.createSession("session-2", {
    afterBindCompletion: async () => {
      staleBindAdmitted.resolve();
      await releaseStaleBind.promise;
    }
  });
  const bind2 = coordinatorB.bind(session2.context, fixture.actorRef);
  await fixture.waitForAdmission();
  fixture.admitNext(2n);
  await staleBindAdmitted.promise;

  // Newer Session 3 receives binding generation 3n and commits first.
  const session3 = fixture.createSession("session-3");
  const bind3 = coordinatorA.bind(session3.context, fixture.actorRef);
  await fixture.waitForAdmission();
  fixture.admitNext(3n);
  await bind3;
  assert.equal((await fixture.routes.currentRoute(fixture.actorRef.actorId))?.context, session3.context);

  // Release Session 2 (generation 2n < 3n) to attempt route commit.
  releaseStaleBind.resolve();

  await assert.rejects(bind2, (error) => {
    assert.ok(error instanceof ZLinkFrameworkException);
    assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
    return true;
  });

  // Rejected Session 2 leaves no native or local binding behind and never unbinds Session 3.
  assert.equal(session2.stream.actorBinding(fixture.actorRef.actorId), undefined);
  assert.equal(session2.context.findBoundActor(fixture.actorRef.actorId), undefined);
  assert.equal(
    fixture.nativeUnbinds.some((entry) => entry.sessionRid === "session-3"),
    false
  );

  // Winning Session 3 remains active and keeps its bound egress and route intact.
  const current = await fixture.routes.currentRoute(fixture.actorRef.actorId);
  assert.equal(current?.context, session3.context);
  assert.equal(current?.actor.ref.bindingGeneration, 3n);
  assert.equal(session3.stream.isActorBindingCurrent(fixture.actorRef.actorId, 3n), true);
  assert.equal(
    await session3.stream.sendBoundActor(fixture.actorRef.actorId, [{ data: () => Buffer.from("ping-3") }]),
    true
  );
  assert.equal(session3.sentToActor.length, 1);
  assert.equal(session3.context.findBoundActor(fixture.actorRef.actorId)?.actorId, fixture.actorRef.actorId);

  // A strictly newer Session 4 (4n > 3n) still replaces Session 3 cleanly.
  const session4 = fixture.createSession("session-4");
  const bind4 = coordinatorA.bind(session4.context, fixture.actorRef);
  await fixture.waitForAdmission();
  fixture.admitNext(4n);
  await bind4;
  const updated = await fixture.routes.currentRoute(fixture.actorRef.actorId);
  assert.equal(updated?.context, session4.context);
  assert.equal(updated?.actor.ref.bindingGeneration, 4n);
});

test("closed Session bind does not retain a route", async (t) => {
  const fixture = createSessionFixture(t);
  const pauseFence = deferred();
  const reachedFence = deferred();
  let fenceCalls = 0;

  const coordinator = fixture.createCoordinator({
    actorAuthorityFenceResolver: async () => {
      fenceCalls += 1;
      if (fenceCalls === 2) {
        reachedFence.resolve();
        await pauseFence.promise;
      }
      return {
        ownerNodeGeneration: 4n,
        authorityOwnerGeneration: 3n,
        ownerLeaseGeneration: 4n
      };
    }
  });

  const session1 = fixture.createSession("session-1");
  const bind1 = coordinator.bind(session1.context, fixture.actorRef);
  await fixture.waitForAdmission();
  fixture.admitNext(1n);
  await bind1;

  // Case A: Session 2 closes while waiting before native bind.
  const session2 = fixture.createSession("session-2");
  const bind2 = coordinator.bind(session2.context, fixture.actorRef);
  await reachedFence.promise;
  session2.stream.markTransportClosed();
  pauseFence.resolve();

  await assert.rejects(bind2, (error) => {
    assert.ok(error instanceof ZLinkFrameworkException);
    assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
    return true;
  });

  assert.equal(session2.stream.actorBinding(fixture.actorRef.actorId), undefined);
  assert.equal(session2.context.findBoundActor(fixture.actorRef.actorId), undefined);
  const currentAfterA = await fixture.routes.currentRoute(fixture.actorRef.actorId);
  assert.equal(currentAfterA?.context, session1.context);
  assert.equal(currentAfterA?.actor.ref.bindingGeneration, 1n);
  assert.equal(session1.stream.isActorBindingCurrent(fixture.actorRef.actorId, 1n), true);
  assert.equal(
    await session1.stream.sendBoundActor(fixture.actorRef.actorId, [{ data: () => Buffer.from("ping-1") }]),
    true
  );
  assert.equal(session1.sentToActor.length, 1);
  assert.equal(session1.context.findBoundActor(fixture.actorRef.actorId)?.actorId, fixture.actorRef.actorId);

  // Case B: Session 3 closes right before route commit (after native bind admission).
  const pauseBeforeCommit = deferred();
  const reachedBeforeCommit = deferred();
  const session3 = fixture.createSession("session-3", {
    afterBindCompletion: async () => {
      reachedBeforeCommit.resolve();
      await pauseBeforeCommit.promise;
    }
  });
  const bind3 = coordinator.bind(session3.context, fixture.actorRef);
  await fixture.waitForAdmission();
  fixture.admitNext(2n);
  await reachedBeforeCommit.promise;

  session3.stream.markTransportClosed();
  pauseBeforeCommit.resolve();

  await assert.rejects(bind3, (error) => {
    assert.ok(error instanceof ZLinkFrameworkException);
    assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
    return true;
  });

  assert.equal(session3.stream.actorBinding(fixture.actorRef.actorId), undefined);
  assert.equal(session3.context.findBoundActor(fixture.actorRef.actorId), undefined);
  assert.notEqual((await fixture.routes.currentRoute(fixture.actorRef.actorId))?.context, session3.context);
});
