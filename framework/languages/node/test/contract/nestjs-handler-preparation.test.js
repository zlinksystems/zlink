const assert = require('node:assert/strict');
const test = require('node:test');
require('reflect-metadata');
const { prepareNestHandlerFactory } = require('../../packages/nestjs/dist/providers');
const { createManualSendHandlers } = require('../../packages/nestjs/dist/handler-adapters');

test('adapters and runtime resolvers share the registration factory map', async () => {
  const framework = require('../../packages/framework/dist/internal');
  const {
    createRuntimeHost,
    nestHandlerFactories
  } = require('../../packages/nestjs/dist/providers');
  class Handler {
    async handle() {}
  }
  const registration = framework.createFrameworkRegistration();
  registration.filterTypes.push(Handler);
  const moduleRef = {
    get() {
      return undefined;
    }
  };
  const discovery = {
    getProviders() {
      return [];
    }
  };
  const original = Reflect.getMetadata;
  let constructorReads = 0;
  const runtimes = [];
  Reflect.getMetadata = (key, type, ...args) => {
    if (key === 'design:paramtypes' && type === Handler) constructorReads++;
    return original(key, type, ...args);
  };
  try {
    const factories = nestHandlerFactories(registration);
    createManualSendHandlers(
      [{ handlerType: Handler, packetName: 'message' }],
      moduleRef,
      factories
    );
    for (let index = 0; index < 3; index++)
      runtimes.push(createRuntimeHost(registration, moduleRef, discovery));
    assert.equal(nestHandlerFactories(registration), factories);
    assert.equal(constructorReads, 1);
  } finally {
    Reflect.getMetadata = original;
    for (const runtime of runtimes) await runtime.shutdown();
  }
});

test('one registration prepares a repeated manual handler type once', () => {
  class Handler {
    async handle() {}
  }
  const original = Reflect.getMetadata;
  let constructorReads = 0;
  Reflect.getMetadata = (key, type, ...args) => {
    if (key === 'design:paramtypes' && type === Handler) constructorReads++;
    return original(key, type, ...args);
  };
  try {
    createManualSendHandlers(
      [
        { handlerType: Handler, packetName: 'first' },
        { handlerType: Handler, packetName: 'second' }
      ],
      {}
    );
    assert.equal(constructorReads, 1);
  } finally {
    Reflect.getMetadata = original;
  }
});

test('registered manual handler prepares metadata before dispatch and constructs before suspension', async () => {
  let constructed = 0;
  class Handler {
    constructor() {
      constructed++;
    }
    async handle(message) {
      assert.equal(message, 'payload');
    }
  }
  const [registration] = createManualSendHandlers(
    [{ handlerType: Handler, packetName: 'message' }],
    { registerRequestByContextId() {} }
  );
  const original = Reflect.getMetadata;
  let metadataReads = 0;
  Reflect.getMetadata = (...args) => {
    metadataReads++;
    return original(...args);
  };
  try {
    const completion = registration.handler.handle(Buffer.from('"payload"'), {});
    const constructedBeforeSuspension = constructed;
    await completion;
    assert.equal(constructedBeforeSuspension, 1);
    assert.equal(metadataReads, 0);
  } finally {
    Reflect.getMetadata = original;
  }
});

test('prepared Nest factory constructs within the caller and retains no scoped instance', () => {
  let constructed = 0;
  class Handler {
    constructor() {
      constructed++;
    }
  }
  const factory = prepareNestHandlerFactory(Handler);
  const original = Reflect.getMetadata;
  Reflect.getMetadata = () => {
    throw new Error('Dispatch must not inspect handler metadata');
  };
  try {
    const first = factory({}, {}, new Map());
    assert.equal(constructed, 1);
    const second = factory({}, {}, new Map());
    assert.equal(constructed, 2);
    assert.ok(first instanceof Handler);
    assert.notEqual(first, second);
  } finally {
    Reflect.getMetadata = original;
  }
});

test('prepared constructor and property dependencies share the current scope only', async () => {
  const { PROPERTY_DEPS_METADATA } = require('@nestjs/common/constants');
  class Dependency {}
  class Handler {
    constructor(dependency) {
      this.dependency = dependency;
    }
  }
  Reflect.defineMetadata('design:paramtypes', [Dependency], Handler);
  Reflect.defineMetadata(PROPERTY_DEPS_METADATA, [{ key: 'property', type: Dependency }], Handler);
  const factory = prepareNestHandlerFactory(Handler);
  let resolutions = 0;
  const resolver = {
    async resolve(token) {
      assert.equal(token, Dependency);
      resolutions++;
      return new Dependency();
    }
  };
  const scope = new Map();
  const first = await factory(resolver, {}, scope);
  const second = await factory(resolver, {}, scope);
  const other = await factory(resolver, {}, new Map());
  assert.equal(resolutions, 2);
  assert.notEqual(first, second);
  assert.equal(first.dependency, first.property);
  assert.equal(first.dependency, second.dependency);
  assert.notEqual(first.dependency, other.dependency);
});

const { AsyncLocalStorage } = require('node:async_hooks');
const {
  createDiscoveredChannelSendHandlers
} = require('../../packages/nestjs/dist/handler-adapters');

for (const registration of ['manual', 'discovered']) {
  function register(Handler) {
    const ref = { registerRequestByContextId() {} };
    const [entry] =
      registration === 'manual'
        ? createManualSendHandlers([{ handlerType: Handler, packetName: 'one' }], ref)
        : createDiscoveredChannelSendHandlers(
            [
              {
                handlerKey: Handler,
                handlerName: Handler.name,
                metadata: {
                  groupName: 'group',
                  kind: 'send',
                  packetName: 'one',
                  methodName: 'consume'
                }
              }
            ],
            ['group'],
            ref
          );
    return () => entry.handler.handle(Buffer.from('"hello"'), {});
  }

  test(registration + ' send finishes inline and disposes each fresh instance', () => {
    const instances = new Set();
    const disposed = [];
    class Handler {
      handle(value) {
        assert.equal(value, 'hello');
        instances.add(this);
      }
      dispose() {
        disposed.push(this);
      }
    }
    Handler.prototype.consume = Handler.prototype.handle;
    const send = register(Handler);
    assert.equal(send(), undefined);
    assert.equal(send(), undefined);
    assert.equal(instances.size, 2);
    assert.deepEqual(disposed, [...instances]);
  });

  test(
    registration + ' send holds the execution context until thenable cleanup finishes',
    async () => {
      const flow = new AsyncLocalStorage();
      let permit;
      let release;
      const cleanup = new Promise((resolve) => {
        release = resolve;
      });
      let entered;
      const started = new Promise((resolve) => {
        entered = resolve;
      });
      class Handler {
        handle() {
          assert.equal(flow.getStore(), permit);
          assert.equal(currentApplicationJobPermit(), permit);
          return {
            then(resolve) {
              resolve();
            }
          };
        }
        async close() {
          entered();
          await cleanup;
          assert.equal(flow.getStore(), permit);
          assert.equal(currentApplicationJobPermit(), permit);
        }
      }
      Handler.prototype.consume = Handler.prototype.handle;
      const releases = [];
      let completed = false;
      const queue = new ChannelDispatchQueue();
      const send = register(Handler);
      enqueueSend(queue, (active) => {
        permit = active;
        active.releaseAfterInternalProcessing = () => releases.push('turn');
        active.releaseStorage = () => releases.push('storage');
        return flow.run(active, send);
      });
      const done = queue.waitForIdle().then(() => {
        completed = true;
      });
      await started;
      assert.equal(completed, false);
      assert.deepEqual(releases, []);
      release();
      await done;
      assert.equal(completed, true);
      assert.deepEqual(releases, ['turn', 'storage']);
    }
  );

  test(registration + ' send reads each completion getter once', async () => {
    const events = [];
    function once(name) {
      let reads = 0;
      return {
        get then() {
          assert.equal(++reads, 1);
          return (resolve) => {
            events.push(name);
            resolve();
          };
        }
      };
    }
    class Handler {
      handle() {
        return once('handled');
      }
      dispose() {
        return once('disposed');
      }
    }
    Handler.prototype.consume = Handler.prototype.handle;
    await register(Handler)();
    assert.deepEqual(events, ['handled', 'disposed']);
  });

  test(registration + ' send runs a cleanup hook installed after suspension', async () => {
    const events = [];
    class Handler {
      async handle() {
        await Promise.resolve();
        this.dispose = () => {
          events.push('disposed');
        };
      }
    }
    Handler.prototype.consume = Handler.prototype.handle;
    await register(Handler)();
    assert.deepEqual(events, ['disposed']);
  });

  test(registration + ' send reports cleanup failure after handler failure', async () => {
    const failure = new Error('cleanup');
    class Handler {
      handle() {
        throw new Error('handler');
      }
      onModuleDestroy() {
        throw failure;
      }
    }
    Handler.prototype.consume = Handler.prototype.handle;
    const send = register(Handler);
    await assert.rejects(
      async () => send(),
      (error) => error === failure
    );
  });
}

const {
  ChannelDispatchQueue
} = require('../../packages/framework/dist/runtime/channels/channel-dispatch-queue');
const {
  currentApplicationJobPermit
} = require('../../packages/framework/dist/runtime/application-jobs/application-job-queue-scope');

function enqueueSend(queue, run) {
  const permit = {
    releaseStorage() {},
    releaseAfterInternalProcessing() {}
  };
  queue.enqueue({ permit, run: () => run(permit), finish() {}, reportError: assert.fail });
}

test('synchronous Nest sends yield to a timer and another connection after the owner budget', async (t) => {
  let now = performance.now();
  t.mock.method(performance, 'now', () => now);
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const first = new ChannelDispatchQueue();
  const second = new ChannelDispatchQueue();
  let count = 0;
  const observations = [];
  class Handler {
    handle() {
      count++;
      if (count === 1) setImmediate(() => t.mock.timers.tick(1));
      now += 1;
    }
  }
  const [entry] = createManualSendHandlers([{ handlerType: Handler, packetName: 'one' }], {});
  const timer = new Promise((resolve) => {
    setTimeout(() => {
      observations.push(count);
      resolve();
    }, 0);
  });
  const otherConnection = new Promise((resolve) => {
    queueMicrotask(() =>
      enqueueSend(second, () => {
        observations.push(count);
        resolve();
      })
    );
  });
  for (let i = 0; i < 1000; i++) {
    enqueueSend(first, () => entry.handler.handle(Buffer.from('null'), {}));
  }
  await Promise.all([first.waitForIdle(), timer, otherConnection]);
  assert.equal(count, 1000);
  assert.ok(observations.every((n) => n > 0 && n < 1000));
});

const { Injectable, Scope } = require('@nestjs/common');
const {
  GUARDS_METADATA,
  INTERCEPTORS_METADATA,
  PARAMTYPES_METADATA,
  PIPES_METADATA,
  PROPERTY_DEPS_METADATA
} = require('@nestjs/common/constants');
const {
  createDiscoveredPublishHandlers,
  createDiscoveredRequestHandlers,
  createDiscoveredSendHandlers,
  createManualPublishHandlers,
  createManualRequestHandlers
} = require('../../packages/nestjs/dist/handler-adapters');

test('request-scoped handler receives a fresh instance and per-dispatch DI context per message', async () => {
  class RequestDep {
    constructor(id) {
      this.id = id;
    }
  }
  class RequestHandler {
    constructor(dep) {
      this.dep = dep;
    }
    handle(payload) {
      return { payload, depId: this.dep.id, instance: this };
    }
  }
  Injectable({ scope: Scope.REQUEST })(RequestDep);
  Injectable({ scope: Scope.REQUEST })(RequestHandler);
  Reflect.defineMetadata(PARAMTYPES_METADATA, [RequestDep], RequestHandler);

  let registeredContexts = 0;
  let depSeq = 0;
  const ref = {
    introspect(token) {
      return {
        scope: token === RequestDep || token === RequestHandler ? Scope.REQUEST : Scope.DEFAULT
      };
    },
    registerRequestByContextId() {
      registeredContexts++;
    },
    get() {
      throw new Error('Request-scoped dependency must use resolve()');
    },
    async resolve(token) {
      assert.equal(token, RequestDep);
      return new RequestDep(++depSeq);
    }
  };
  const [entry] = createManualRequestHandlers(
    [{ handlerType: RequestHandler, packetName: 'req' }],
    ref
  );
  const first = await entry.handler.handle(Buffer.from('"a"'), {});
  const second = await entry.handler.handle(Buffer.from('"b"'), {});
  assert.equal(registeredContexts, 2);
  assert.equal(first.depId, 1);
  assert.equal(second.depId, 2);
  assert.notEqual(first.instance, second.instance);
});

test('transient handler and transient dependency receive fresh instances on every message', async () => {
  class TransientDep {
    constructor(id) {
      this.id = id;
    }
  }
  class TransientHandler {
    constructor(dep) {
      this.dep = dep;
    }
    handle(payload) {
      return { payload, depId: this.dep.id, instance: this };
    }
  }
  Injectable({ scope: Scope.TRANSIENT })(TransientDep);
  Injectable({ scope: Scope.TRANSIENT })(TransientHandler);
  Reflect.defineMetadata(PARAMTYPES_METADATA, [TransientDep], TransientHandler);

  let registeredContexts = 0;
  let depSeq = 0;
  const ref = {
    introspect(token) {
      return {
        scope:
          token === TransientDep || token === TransientHandler ? Scope.TRANSIENT : Scope.DEFAULT
      };
    },
    registerRequestByContextId() {
      registeredContexts++;
    },
    get() {
      throw new Error('Transient dependency must use resolve()');
    },
    async resolve(token) {
      assert.equal(token, TransientDep);
      return new TransientDep(++depSeq);
    }
  };
  const [entry] = createManualRequestHandlers(
    [{ handlerType: TransientHandler, packetName: 'tr' }],
    ref
  );
  const first = await entry.handler.handle(Buffer.from('"x"'), {});
  const second = await entry.handler.handle(Buffer.from('"y"'), {});
  assert.equal(registeredContexts, 2);
  assert.equal(first.depId, 1);
  assert.equal(second.depId, 2);
  assert.notEqual(first.instance, second.instance);
});

test('handler with NestJS interceptor, guard, or pipe metadata bypasses scope-free fast path', () => {
  class Dep {}
  const dep = new Dep();
  const ref = {
    introspect: () => ({ scope: Scope.DEFAULT }),
    get: () => dep,
    resolve: () => Promise.resolve(dep),
    registerRequestByContextId() {}
  };
  for (const [label, key, onMethod] of [
    ['class interceptor', INTERCEPTORS_METADATA, false],
    ['method guard', GUARDS_METADATA, true],
    ['method pipe', PIPES_METADATA, true]
  ]) {
    class EnhancedHandler {
      constructor(d) {
        this.d = d;
      }
      handle() {}
    }
    Reflect.defineMetadata(PARAMTYPES_METADATA, [Dep], EnhancedHandler);
    Reflect.defineMetadata(key, [{}], onMethod ? EnhancedHandler.prototype.handle : EnhancedHandler);
    const factory = prepareNestHandlerFactory(EnhancedHandler, ref);
    assert.equal(factory.scopeFree, undefined, `${label} must not use scopeFree fast path`);
  }
});

test('singleton handler with default dependencies preserves exceptions, async results, cancellation, and order', async () => {
  class SharedService {
    constructor() {
      this.log = [];
    }
  }
  const service = new SharedService();
  class OrderHandler {
    constructor(svc) {
      this.svc = svc;
    }
    handle(msg, context) {
      if (context.signal?.aborted) throw new Error('aborted');
      this.svc.log.push(msg.step);
      if (msg.mode === 'sync-throw') throw new Error('sync-boom');
      if (msg.mode === 'async-throw') return Promise.reject(new Error('async-boom'));
      if (msg.mode === 'async-ok') return Promise.resolve({ ok: msg.step });
      return { ok: msg.step };
    }
  }
  Reflect.defineMetadata(PARAMTYPES_METADATA, [SharedService], OrderHandler);
  const ref = {
    introspect: () => ({ scope: Scope.DEFAULT }),
    get: () => service,
    registerRequestByContextId() {}
  };
  const [entry] = createManualRequestHandlers(
    [{ handlerType: OrderHandler, packetName: 'ord' }],
    ref
  );
  assert.deepEqual(await entry.handler.handle({ step: 1, mode: 'sync-ok' }, {}), { ok: 1 });
  assert.deepEqual(await entry.handler.handle({ step: 2, mode: 'async-ok' }, {}), { ok: 2 });
  await assert.rejects(
    async () => entry.handler.handle({ step: 3, mode: 'sync-throw' }, {}),
    /sync-boom/
  );
  await assert.rejects(
    async () => entry.handler.handle({ step: 4, mode: 'async-throw' }, {}),
    /async-boom/
  );
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(
    async () =>
      entry.handler.handle({ step: 5, mode: 'sync-ok' }, { signal: controller.signal }),
    /aborted/
  );
  assert.deepEqual(service.log, [1, 2, 3, 4]);
});

test('singleton handler with default dependencies skips registerRequestByContextId and caches singleton lookup', () => {
  class SingletonDep {}
  const dep = new SingletonDep();
  const instances = new Set();
  const disposed = [];
  class SingletonHandler {
    constructor(d) {
      this.d = d;
    }
    handle(payload) {
      assert.equal(this.d, dep);
      assert.equal(this.prop, dep);
      instances.add(this);
      return payload;
    }
    dispose() {
      disposed.push(this);
    }
  }
  Reflect.defineMetadata(PARAMTYPES_METADATA, [SingletonDep], SingletonHandler);
  Reflect.defineMetadata(
    PROPERTY_DEPS_METADATA,
    [{ key: 'prop', type: SingletonDep }],
    SingletonHandler
  );
  let gets = 0;
  let contextRegistrations = 0;
  const ref = {
    introspect: () => ({ scope: Scope.DEFAULT }),
    get(token) {
      assert.equal(token, SingletonDep);
      gets++;
      return dep;
    },
    registerRequestByContextId() {
      contextRegistrations++;
    }
  };
  const [entry] = createManualSendHandlers(
    [{ handlerType: SingletonHandler, packetName: 's' }],
    ref
  );
  assert.equal(entry.handler.handle('"first"', {}), 'first');
  assert.equal(entry.handler.handle('"second"', {}), 'second');
  assert.equal(
    contextRegistrations,
    0,
    'Singleton-dependency handler must not register per-message ContextId'
  );
  assert.equal(gets, 1, 'Singleton dependency should be resolved once and cached');
  assert.equal(instances.size, 2);
  assert.deepEqual(disposed, [...instances]);
});

test('manual and discovered request/send/publish adapters avoid extra async wrapper promises for sync handlers', () => {
  class Dep {}
  const dep = new Dep();
  class SyncHandler {
    constructor(d) {
      this.d = d;
    }
    handle(payload) {
      return payload;
    }
  }
  Reflect.defineMetadata(PARAMTYPES_METADATA, [Dep], SyncHandler);
  const ref = {
    introspect: () => ({ scope: Scope.DEFAULT }),
    get: () => dep,
    registerRequestByContextId() {
      throw new Error('Should not register context for singleton handler');
    }
  };
  const [manualReq] = createManualRequestHandlers(
    [{ handlerType: SyncHandler, packetName: 'r' }],
    ref
  );
  assert.equal(manualReq.handler.handle({ v: 1 }, {}) instanceof Promise, false);

  const [manualPub] = createManualPublishHandlers(
    [{ handlerType: SyncHandler, packetName: 'p' }],
    ref
  );
  assert.equal(manualPub.handler.handle({ v: 1 }, {}) instanceof Promise, false);

  const providerRefs = [
    {
      handlerKey: SyncHandler,
      handlerName: 'SyncHandler',
      metadata: { groupName: 'g', kind: 'request', packetName: 'r', methodName: 'handle' }
    },
    {
      handlerKey: SyncHandler,
      handlerName: 'SyncHandler',
      metadata: { groupName: 'g', kind: 'send', packetName: 's', methodName: 'handle' }
    },
    {
      handlerKey: SyncHandler,
      handlerName: 'SyncHandler',
      metadata: { groupName: 'g', kind: 'publish', packetName: 'p', methodName: 'handle' }
    }
  ];
  const [discReq] = createDiscoveredRequestHandlers(providerRefs, ['g'], ref);
  assert.equal(discReq.handler.handle({ v: 1 }, {}) instanceof Promise, false);

  const [discSend] = createDiscoveredSendHandlers(providerRefs, ['g'], ref);
  assert.equal(discSend.handler.handle({ v: 1 }, {}) instanceof Promise, false);

  const [discPub] = createDiscoveredPublishHandlers(providerRefs, ['g'], ref);
  assert.equal(discPub.handler.handle({ v: 1 }, {}) instanceof Promise, false);
});

