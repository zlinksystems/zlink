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

test('dispatch-scope does not expose private NestJS request context release', () => {
  const dispatchScope = require('../../packages/nestjs/dist/dispatch-scope');
  assert.equal('releaseNestRequestContext' in dispatchScope, false);
});

test('default-scope handler with transitive request-scoped dependency does not use scopeFree fast path', async () => {
  const { Injectable, Scope } = require('@nestjs/common');
  const { SCOPE_OPTIONS_METADATA } = require('@nestjs/common/constants');
  const { createManualRequestHandlers } = require('../../packages/nestjs/dist/handler-adapters');

  let requestSequence = 0;
  class RequestScopedLeaf {
    constructor() {
      this.id = ++requestSequence;
    }
  }
  Injectable({ scope: Scope.REQUEST })(RequestScopedLeaf);

  let intermediateSequence = 0;
  class DefaultIntermediateService {
    constructor(leaf) {
      this.id = ++intermediateSequence;
      this.leaf = leaf;
    }
  }
  Injectable()(DefaultIntermediateService);
  Reflect.defineMetadata('design:paramtypes', [RequestScopedLeaf], DefaultIntermediateService);

  class DefaultHandler {
    constructor(service) {
      this.service = service;
    }

    handle() {
      return { serviceId: this.service.id, leafId: this.service.leaf?.id };
    }
  }
  Injectable()(DefaultHandler);
  Reflect.defineMetadata('design:paramtypes', [DefaultIntermediateService], DefaultHandler);

  const staleStaticPrototype = Object.create(DefaultIntermediateService.prototype);
  let registeredContexts = 0;
  const scopedByContext = new WeakMap();
  const moduleRef = {
    introspect(token) {
      if (token === DefaultIntermediateService) return { scope: Scope.REQUEST };
      const metadata =
        typeof token === 'function'
          ? Reflect.getMetadata(SCOPE_OPTIONS_METADATA, token)
          : undefined;
      return { scope: metadata?.scope ?? Scope.DEFAULT };
    },
    get(token) {
      if (token === DefaultIntermediateService) {
        return staleStaticPrototype;
      }
      throw new Error(`Unexpected static get for ${String(token)}`);
    },
    registerRequestByContextId(_request, contextId) {
      registeredContexts += 1;
      scopedByContext.set(contextId, new DefaultIntermediateService(new RequestScopedLeaf()));
    },
    async resolve(token, contextId) {
      assert.equal(token, DefaultIntermediateService);
      return scopedByContext.get(contextId);
    }
  };

  const [registration] = createManualRequestHandlers(
    [{ handlerType: DefaultHandler, packetName: 'GetItem' }],
    moduleRef
  );
  const first = await registration.handler.handle(Buffer.from('{}'), {});
  const second = await registration.handler.handle(Buffer.from('{}'), {});

  assert.equal(registeredContexts, 2);
  assert.deepEqual(first, { serviceId: 1, leafId: 1 });
  assert.deepEqual(second, { serviceId: 2, leafId: 2 });

  const factory = prepareNestHandlerFactory(DefaultHandler);
  factory.complete(moduleRef);
  assert.equal(factory.scopeFree, undefined);
});

test('indirect transient stays in its singleton while direct transient is created per message', async () => {
  const { Injectable, Scope } = require('@nestjs/common');
  const { createManualRequestHandlers } = require('../../packages/nestjs/dist/handler-adapters');
  const { completeNestHandlerFactories } = require('../../packages/nestjs/dist/providers');
  let nextId = 0;
  class Leaf {
    constructor() {
      this.id = ++nextId;
    }
  }
  Injectable({ scope: Scope.TRANSIENT })(Leaf);
  class Middle {
    constructor(leaf) {
      this.leaf = leaf;
    }
  }
  Injectable()(Middle);
  Reflect.defineMetadata('design:paramtypes', [Leaf], Middle);
  class IndirectHandler {
    constructor(middle) {
      this.middle = middle;
    }
    handle() {
      return this.middle.leaf.id;
    }
  }
  Reflect.defineMetadata('design:paramtypes', [Middle], IndirectHandler);
  class DirectHandler {
    constructor(leaf) {
      this.leaf = leaf;
    }
    handle() {
      return this.leaf.id;
    }
  }
  Reflect.defineMetadata('design:paramtypes', [Leaf], DirectHandler);
  const middle = new Middle(new Leaf());
  let introspections = 0;
  const moduleRef = {
    introspect(token) {
      introspections++;
      return { scope: token === Leaf ? Scope.TRANSIENT : Scope.DEFAULT };
    },
    get(token) {
      assert.equal(token, Middle);
      return middle;
    },
    resolve(token) {
      assert.equal(token, Leaf);
      return Promise.resolve(new Leaf());
    },
    registerRequestByContextId() {}
  };
  const factories = new Map();
  const handlers = createManualRequestHandlers(
    [
      { handlerType: IndirectHandler, packetName: 'Indirect' },
      { handlerType: DirectHandler, packetName: 'Direct' }
    ],
    moduleRef,
    factories
  );
  assert.equal(introspections, 0, 'registration must not introspect');
  completeNestHandlerFactories(factories, moduleRef);
  const inspectedAtStart = introspections;
  const indirectFirst = await handlers[0].handler.handle(Buffer.from('{}'), {});
  const indirectSecond = await handlers[0].handler.handle(Buffer.from('{}'), {});
  const directFirst = await handlers[1].handler.handle(Buffer.from('{}'), {});
  const directSecond = await handlers[1].handler.handle(Buffer.from('{}'), {});
  assert.equal(indirectFirst, indirectSecond);
  assert.notEqual(directFirst, directSecond);
  assert.equal(introspections, inspectedAtStart, 'dispatch must not introspect');
});

test('completed default handler dispatches 100000 messages without Nest scope work', () => {
  const { ContextIdFactory } = require('@nestjs/core');
  const { createManualRequestHandlers } = require('../../packages/nestjs/dist/handler-adapters');
  const { completeNestHandlerFactories } = require('../../packages/nestjs/dist/providers');
  class Handler {
    handle() {
      return 1;
    }
  }
  let introspections = 0;
  let registrations = 0;
  let contexts = 0;
  const moduleRef = {
    introspect() {
      introspections++;
      return { scope: 0 };
    },
    registerRequestByContextId() {
      registrations++;
    }
  };
  const factories = new Map();
  const [registration] = createManualRequestHandlers(
    [{ handlerType: Handler, packetName: 'Get' }],
    moduleRef,
    factories
  );
  assert.equal(introspections, 0);
  completeNestHandlerFactories(factories, moduleRef);
  const beforeDispatch = introspections;
  const create = ContextIdFactory.create;
  ContextIdFactory.create = function (...args) {
    contexts++;
    return create.apply(this, args);
  };
  try {
    for (let i = 0; i < 100000; i++)
      assert.equal(registration.handler.handle(Buffer.from('{}'), {}), 1);
  } finally {
    ContextIdFactory.create = create;
  }
  assert.equal(introspections, beforeDispatch);
  assert.equal(contexts, 0);
  assert.equal(registrations, 0);
});

test('handler registered after factory completion is classified immediately', () => {
  const {
    completeNestHandlerFactories,
    registeredNestHandlerFactory
  } = require('../../packages/nestjs/dist/providers');
  class LateHandler {
    handle() {
      return 1;
    }
  }
  let introspections = 0;
  const moduleRef = {
    introspect() {
      introspections++;
      return { scope: 0 };
    }
  };
  const factories = new Map();
  completeNestHandlerFactories(factories, moduleRef);
  const factory = registeredNestHandlerFactory(factories, LateHandler, moduleRef);
  assert.equal(introspections, 1);
  assert.equal(factory.scopeFree().handle(), 1);
});
