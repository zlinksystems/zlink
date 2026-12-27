/* SPDX-License-Identifier: Elastic-2.0 */

const fs = require('node:fs');
const path = require('node:path');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { logs } = require('@opentelemetry/api-logs');
const { metrics } = require('@opentelemetry/api');
const { MeterProvider, MetricReader } = require('@opentelemetry/sdk-metrics');
const { LoggerProvider } = require('@opentelemetry/sdk-logs');

const framework = require('../packages/framework/dist');
const nestjs = require('../packages/nestjs/dist');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { OutageStore, until, configureOutage } = require('./outage-control');
const { decodeActorAuthorityPayload } = require('../packages/framework/dist/runtime/actors/actor-authority-payload-codec');
const { decodeRouteMeshIngress } = require(
  '../packages/framework/dist/runtime/foundation/route-mesh-service-wire.js'
);
const { ServiceWireCommand } = require(
  '../packages/framework/dist/runtime/foundation/service-wire-constants.js'
);

const CANONICAL_ACTOR_JOIN_PACKET = 'ZLinkFrameworkActorJoinRequest';
const RELOCATION_ACTOR_TYPE = 'cross-lang-relocation-actor-type';
const mode = process.argv[2];
const args = parseArgs(process.argv.slice(3));
const eventOutput = fs.createWriteStream(null, { fd: 1, autoClose: false });
let pendingEventWrites = Promise.resolve();
let eventWriteError;
eventOutput.on('error', error => {
  eventWriteError ??= error;
});
const failJoinCompletion = process.env.ZLINK_CROSS_FAIL_JOIN_COMPLETION === '1';
const lateRequestTimeout = process.env.ZLINK_CROSS_LATE_REQUEST_TIMEOUT_MS;
const joinSetup = process.env.ZLINK_CROSS_JOIN_SETUP === '1';
let userSpotTargetJoined;
let resolveUserSpotTargetJoined;
let outageStore;
let actorCreations = 0;
let probeExecutions = 0;
const probeExecutionsByInstance = new Map();
const probeExecutionsByMarker = new Map();

function createLocationStore(options, defaultRedisKeyPrefix) {
  const etcdEndpoints = options['etcd-endpoints'];
  if (etcdEndpoints !== undefined) {
    const endpoints = etcdEndpoints
      .split(',')
      .map((entry) => entry.trim())
      .filter(Boolean);
    if (endpoints.length === 0) {
      throw new Error('--etcd-endpoints must contain at least one endpoint');
    }
    const namespace = options['etcd-namespace'];
    if (!namespace || !namespace.trim()) {
      throw new Error('--etcd-namespace is required when --etcd-endpoints is set');
    }
    const { ZLinkEtcdLocationStore } = require('../packages/framework-locations-etcd/dist');
    return new ZLinkEtcdLocationStore({ endpoints, namespace });
  }
  const redisEndpoint = options['redis-endpoint'];
  if (!redisEndpoint) {
    throw new Error('--etcd-endpoints or --redis-endpoint is required');
  }
  const keyPrefix = options['redis-key-prefix'] ?? defaultRedisKeyPrefix;
  if (!keyPrefix) {
    throw new Error('--redis-key-prefix is required when --redis-endpoint is set');
  }
  const { ZLinkRedisLocationStore } = require('../packages/framework-locations-redis/dist');
  return new ZLinkRedisLocationStore({
    url: `redis://${redisEndpoint}`,
    keyPrefix: `${keyPrefix}:location`
  });
}

function locationStore(builder, target) {
  const store = createLocationStore(args, 'zlink-cross-user-spot-join');
  if (!args['outage-control-prefix']) return store;
  configureOutage(builder);
  outageStore = new OutageStore(store, args, appendEvent, target);
  return outageStore;
}

function parseArgs(argv) {
  const values = {};
  for (let index = 0; index < argv.length; index += 1) {
    const argument = argv[index];
    if (argument.startsWith('--') && index + 1 < argv.length) {
      values[argument.slice(2)] = argv[index + 1];
      index += 1;
    }
  }
  return values;
}

function require_(name) {
  const value = args[name];
  if (!value) throw new Error(`--${name} is required`);
  return value;
}

function queueEventWrite(write) {
  pendingEventWrites = pendingEventWrites.then(write).catch(error => {
    eventWriteError ??= error;
  });
}

function appendEvent(line) {
  queueEventWrite(async () => {
    const row = `${line}\n`;
    await new Promise((resolve, reject) => {
      eventOutput.write(row, error => error ? reject(error) : resolve());
    });
    if (args['event-file']) await fs.promises.appendFile(args['event-file'], row);
  });
}

async function flushEvents() {
  await pendingEventWrites;
  if (eventWriteError) throw eventWriteError;
}

async function waitForEvent(file, marker) {
  if (fs.readFileSync(file, 'utf8').includes(marker)) return;
  await new Promise((resolve, reject) => {
    const changed = () => {
      if (!fs.readFileSync(file, 'utf8').includes(marker)) return;
      clearTimeout(deadline);
      fs.unwatchFile(file, changed);
      resolve();
    };
    fs.watchFile(file, { interval: 50 }, changed);
    const deadline = setTimeout(() => {
      fs.unwatchFile(file, changed);
      reject(new Error(`timed out waiting for ${marker}`));
    }, 60_000);
  });
}

function appendFlow(line) {
  if (args['event-file']) {
    queueEventWrite(() => fs.promises.appendFile(`${args['event-file']}.flow`, `${line}\n`));
  }
}

function writeReady() {
  if (args['ready-file']) fs.writeFileSync(args['ready-file'], 'ready\n');
}

function errorKindName(kind) {
  return framework.ZLinkFrameworkErrorKind[kind] ?? String(kind ?? 'InternalFailure');
}

function installMessageFlowCapture(label = 'node-user-spot-join') {
  if (!args['event-file']) return undefined;
  fs.writeFileSync(`${args['event-file']}.flow`, '');
  const provider = new LoggerProvider({
    processors: [{
      onEmit(record) {
        const fields = record.attributes;
        appendFlow(
          `zlink flow: label=${label}`
          + ` phase=${fields.phase ?? '<null>'}`
          + ` surface=${fields.surface ?? '<null>'}`
          + ` kind=${fields.message_kind ?? '<null>'}`
          + ` packet=${fields.packet_name ?? '<null>'}`
          + ` flow=${fields.flow_id ?? '<null>'}`
          + ` origin=${fields.flow_origin ?? '<null>'}`
        );
      },
      forceFlush: async () => undefined,
      shutdown: async () => undefined
    }]
  });
  logs.setGlobalLoggerProvider(provider);
  return provider;
}

function installCanonicalWireProbe(app, meshName) {
  const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false });
  const nativeNode = runtime.spotNodeRuntime?.meshNode(meshName);
  const stateful = nativeNode?.stateful;
  const serviceTransport = stateful?.raw;
  if (serviceTransport === undefined
    || typeof serviceTransport.requestService !== 'function') {
    throw new Error('canonical Actor Join wire probe could not find the active Node service transport');
  }

  // The Actor Join wire command is the only command carried by a command-28
  // header, and every remote Join attempt - the plain sender and the durable
  // lifecycle sender that replays frozen frames alike - hands its frames to
  // this one service transport call. Observing the transport instead of one
  // sender method keeps the probe attached when the runtime changes which
  // sender owns a Join.
  const originalRequestService = serviceTransport.requestService;
  serviceTransport.requestService = function requestServiceWithCanonicalProbe(
    targetNodeRid,
    parts,
    timeoutMs,
    ...requestOptions
  ) {
    try {
      const received = decodeRouteMeshIngress(parts, true);
      if (received.command === ServiceWireCommand.actorJoin) {
        const decoded = received.wire.actorJoin;
        const packetName = decoded.payloadDescriptor?.packetName ?? '<none>';
        const canonical = packetName === CANONICAL_ACTOR_JOIN_PACKET;
        appendFlow(
          `canonical actorJoin: wire_command=28 canonical=${canonical}`
          + ` packet=${packetName}`
          + ` correlation=${decoded.correlation}`
          + ` actor=${decoded.actor.actorId}`
          + ` actor_node=${Buffer.from(decoded.actor.targetNodeRid).toString('utf8')}`
          + ` actor_node_generation=${decoded.actor.targetNodeGeneration}`
          + ` target=${targetNodeRid}`
          + ` target_node_generation=${decoded.targetSpot.targetNodeGeneration}`
        );
      } else if (received.command === ServiceWireCommand.spotRequest) {
        appendEvent(`stateful-22-wire|target=${targetNodeRid}|bytes=${parts[0].length}`);
      } else if (received.command === ServiceWireCommand.actorRequest) {
        appendEvent(`stateful-25-wire|target=${targetNodeRid}|bytes=${parts[0].length}`);
      }
    } catch (error) {
      appendFlow(`canonical actorJoin: wire_command=decode-failed error=${String(error)}`);
    }
    return originalRequestService.call(this, targetNodeRid, parts, timeoutMs, ...requestOptions);
  };

  if (args['force-private-join'] === '1') {
    stateful.canOriginateCanonicalActorJoin = () => false;
    appendFlow('canonical actorJoin: forced_private=true');
  }

  if (mode !== 'user-spot-join-source-multiattempt') return;
  if (typeof nativeNode.joinActorSpotCanonical !== 'function'
    || typeof stateful.joinActorCanonical !== 'function') {
    throw new Error('canonical multi-attempt ingress could not find the active canonical Actor Join transport');
  }

  const originalJoinActorCanonical = stateful.joinActorCanonical;
  let attempt = 0;
  stateful.joinActorCanonical = function joinActorCanonicalWithTerminalCapture(...callArgs) {
    attempt += 1;
    const attemptName = attempt === 1 ? 'first' : attempt === 2 ? 'second' : `unexpected-${attempt}`;
    const pending = originalJoinActorCanonical.apply(this, callArgs);
    appendEvent(
      `canonical-multiattempt-sent|attempt=${attemptName}|correlation=${pending.id}`
    );
    void pending.promise.then(
      result => appendEvent(
        `canonical-multiattempt-terminal|attempt=${attemptName}|correlation=${pending.id}`
        + `|terminal=${result.terminalResult}|failure=${result.failureCode}`
      ),
      error => appendEvent(
        `canonical-multiattempt-terminal|attempt=${attemptName}|correlation=${pending.id}`
        + `|error=${errorKindName(error?.kind)}|message=${String(error?.message ?? error)}`
      )
    );
    return pending;
  };

  const originalJoinActorSpotCanonical = nativeNode.joinActorSpotCanonical;
  nativeNode.joinActorSpotCanonical = function joinActorSpotCanonicalWithMultiAttempt(...callArgs) {
    const first = originalJoinActorSpotCanonical.apply(this, callArgs);
    // The normal public joinSpot().defer() owns the first attempt.  This
    // test-only ingress sends a second command-28 through the same canonical
    // transport immediately, so its OperationRegistry reservation produces a
    // distinct correlation without a second public deferred join.
    originalJoinActorSpotCanonical.apply(this, callArgs);
    return first;
  };
}

function installCanonicalReceiverProbe(app, meshName) {
  const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false });
  const receiver = runtime.boundSessionRelay?.actorJoins;
  if (receiver === undefined || typeof receiver.prepareCanonicalActorJoin !== 'function') {
    throw new Error('canonical Actor Join receiver probe could not find the active Node service runtime');
  }

  const originalPrepare = receiver.prepareCanonicalActorJoin;
  receiver.prepareCanonicalActorJoin = async function prepareCanonicalActorJoinWithProbe(join) {
    appendFlow(
      `canonical actorJoin: wire_command=28 canonical=true packet=${CANONICAL_ACTOR_JOIN_PACKET}`
      + ` receiver=prepareCanonicalActorJoin ingress=true actor=${join.actorId}`
      + ` actor_node=${join.actorNodeRid} target_authority=${join.expectedAuthorityOwnerGeneration}`
    );
    try {
      return await originalPrepare.call(this, join);
    } catch (error) {
      const kind = errorKindName(error?.kind);
      const message = String(error?.message ?? error);
      appendFlow(
        `canonical actorJoin: receiver=prepareCanonicalActorJoin outcome=error`
        + ` error_kind=${kind} error_message=${message}`
      );
      appendEvent(
        `canonical-actor-join-prepare-failed|kind=${kind}|message=${message}`
      );
      throw error;
    }
  };

  const senderRid = process.env.ZLINK_CROSS_LATE_SENDER_RID;
  if (senderRid) {
    const stateful = runtime.spotNodeRuntime.meshNode(meshName).stateful;
    const originalIngress = stateful.handleIngress;
    stateful.handleIngress = function observeLateActorIngress(ingress, record, ...rest) {
      if (
        ingress.sourceRoutingId === senderRid &&
        (record.kind === 'actorSend' || record.kind === 'actorRequest') &&
        record.target.actor.actorId === require_('actor-id')
      ) {
        appendEvent(
          `late-actor-owner-ingress|kind=${record.kind}|source=${senderRid}|actor=${record.target.actor.actorId}`
        );
      }
      return originalIngress.call(this, ingress, record, ...rest);
    };
  }
}

class UserSpotActorCreateReq {
  constructor(stateVersion) { this.stateVersion = stateVersion; }
}

class UserSpotCreateReq {
  constructor(marker) { this.marker = marker; }
}

class BeginUserSpotJoinReq {
  constructor(targetSpotId, marker) {
    this.targetSpotId = targetSpotId;
    this.marker = marker;
  }
}

class UserSpotJoinReq {
  constructor(marker) { this.marker = marker; }
}

class UserSpotProbeReq {
  constructor(marker) { this.marker = marker; }
}

class UserSpotLateSend {
  constructor(marker) {
    this.marker = marker;
  }
}

class TestHostPublishedEvent {
  constructor(value) { this.value = value; }
}

class TestHostProfileSend {
  constructor(value) { this.value = value; }
}

class UserSpotDiscoveryProbeHandler {
  async handle(request) {
    return { marker: request.marker, nodeRid: require_('node-rid') };
  }
}
Injectable()(UserSpotDiscoveryProbeHandler);

class RelocationActor {
  constructor(actorId, context) {
    this.instanceId = randomUUID();
    this.creationCount = ++actorCreations;
    this.actorId = actorId;
    this.context = context;
    this.stateVersion = 0;
    this.applicationState = new Uint8Array();
  }

  async onJoinCompleted(completion) {
    if (completion.status === 'failed') {
      appendEvent(
        `user-spot-join-failed|kind=${errorKindName(completion.kind)}|actor=${this.actorId}`
      );
      return;
    }
    if (failJoinCompletion && completion.status === 'accepted') {
      appendEvent(
        `late-actor-completion-throw|actor=${this.actorId}|nodeRid=${require_('node-rid')}`
      );
      throw new Error('cross-language Join completion failure');
    }
    appendEvent(`user-spot-join-completed|status=${completion.status}`);
  }
}

class RelocationActorFactory {
  async create(context) {
    return new RelocationActor(context.actorId, context);
  }
}
Injectable()(RelocationActorFactory);

class RelocationActorAdapter {
  async capture(actor, signal) {
    signal.throwIfAborted();
    const payload = new Uint8Array(8 + actor.applicationState.byteLength);
    const view = new DataView(payload.buffer);
    view.setInt32(0, actor.stateVersion, true);
    view.setInt32(4, actor.applicationState.byteLength, true);
    payload.set(actor.applicationState, 8);
    return payload;
  }

  async restore(actor, payload, signal) {
    signal.throwIfAborted();
    if (payload.byteLength < 8) throw new Error('relocation binary payload header is truncated');
    const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
    const applicationStateBytes = view.getInt32(4, true);
    if (applicationStateBytes < 0 || payload.byteLength !== 8 + applicationStateBytes) {
      throw new Error('relocation binary application state size is invalid');
    }
    actor.stateVersion = view.getInt32(0, true);
    actor.applicationState = payload.slice(8);
  }
}
Injectable()(RelocationActorAdapter);

class RelocationEntrySpot {
  async onCreateActor(actor, request) {
    const create = request.toEncodedPayload().isEmpty() ? {} : request.decode();
    actor.stateVersion = create.stateVersion ?? 1;
    actor.applicationState = Uint8Array.from([1, 2, 3, 4]);
    return { accepted: true };
  }

  // The Framework calls this after committing an existing Actor's Entry Spot membership.
  async onJoinedActor(actor) {
    appendEvent(`entry-spot-joined|actor=${actor.actorId}|nodeRid=${require_('node-rid')}`);
    resolveUserSpotTargetJoined?.();
  }
  async onLeaveActor() {}
  async onDisconnectActor() {}
}
Injectable()(RelocationEntrySpot);

class RelocationUserSpot {
  async onCreate() {
    return { accepted: true };
  }

  async onActorJoin(actorId, _request) {
    appendEvent(`user-spot-admission|accepted=true|actor=${actorId}|spot=${this.context.spotId}`);
    return { accepted: true };
  }

  async onJoinedActor(actor) {
    appendEvent(
      `user-spot-joined|actor=${actor.actorId}|spot=${this.context.spotId}`
      + `|nodeRid=${this.context.nodeRid}`
    );
    resolveUserSpotTargetJoined?.();
  }

  async onLeaveActor() {}
  async onDisconnectActor() {}
}
Injectable()(RelocationUserSpot);

class BeginUserSpotJoinHandler {
  async handle(_spot, actor, _context, request) {
    actor.context
      .joinSpot(request.targetSpotId, new UserSpotJoinReq(request.marker))
      .timeout(30_000)
      .defer();
    return {
      accepted: true,
      actorId: actor.actorId,
      spotId: request.targetSpotId,
      nodeRid: require_('node-rid'),
      marker: request.marker
    };
  }
}
Injectable()(BeginUserSpotJoinHandler);
nestjs.zlinkEntrySpotActorRequestHandler({
  actor: () => RelocationActor,
  entrySpot: () => RelocationEntrySpot,
  packetName: 'BeginUserSpotJoinReq'
})(BeginUserSpotJoinHandler);

class BeginEntrySpotJoinReq {
  constructor(marker) {
    this.marker = marker;
  }
}

class EntrySpotJoinReq {
  constructor(marker) {
    this.marker = marker;
  }
}

class BeginEntrySpotJoinHandler {
  async handle(_spot, actor, _context, request) {
    actor.context.joinEntrySpot(new EntrySpotJoinReq(request.marker)).timeout(30_000).defer();
    return {
      accepted: true,
      actorId: actor.actorId,
      spotId: String(actor.context.spotId),
      nodeRid: require_('node-rid'),
      marker: request.marker
    };
  }
}
Injectable()(BeginEntrySpotJoinHandler);
nestjs.zlinkSpotActorRequestHandler({
  actor: () => RelocationActor,
  spot: () => RelocationUserSpot,
  packetName: 'BeginEntrySpotJoinReq'
})(BeginEntrySpotJoinHandler);

class SourceProbeHandler {
  async handle(_spot, actor, _context, request) {
    probeExecutions += 1;
    probeExecutionsByInstance.set(actor.instanceId,
      (probeExecutionsByInstance.get(actor.instanceId) ?? 0) + 1);
    probeExecutionsByMarker.set(request.marker,
      (probeExecutionsByMarker.get(request.marker) ?? 0) + 1);
    return {
      actorId: actor.actorId,
      spotId: String(actor.context.spotId),
      nodeRid: require_('node-rid'),
      stateVersion: actor.stateVersion,
      marker: request.marker,
      instanceId: actor.instanceId,
      creationCount: actor.creationCount
    };
  }
}
Injectable()(SourceProbeHandler);
nestjs.zlinkEntrySpotActorRequestHandler({
  actor: () => RelocationActor,
  entrySpot: () => RelocationEntrySpot,
  packetName: 'UserSpotProbeReq'
})(SourceProbeHandler);

class TargetProbeHandler {
  async handle(_spot, actor, _context, request) {
    probeExecutions += 1;
    probeExecutionsByInstance.set(actor.instanceId,
      (probeExecutionsByInstance.get(actor.instanceId) ?? 0) + 1);
    probeExecutionsByMarker.set(request.marker,
      (probeExecutionsByMarker.get(request.marker) ?? 0) + 1);
    const nodeRid = require_('node-rid');
    appendEvent(`user-spot-probe-served|nodeRid=${nodeRid}|actor=${actor.actorId}`);
    return {
      actorId: actor.actorId,
      spotId: String(actor.context.spotId),
      nodeRid,
      stateVersion: actor.stateVersion,
      marker: request.marker
    };
  }
}
nestjs.zlinkSpotActorRequestHandler({
  actor: () => RelocationActor,
  spot: () => RelocationUserSpot,
  packetName: 'UserSpotProbeReq'
})(TargetProbeHandler);

class TargetLateSendHandler {
  async handle(_spot, actor, _context, request) {
    appendEvent(`late-actor-send-executed|actor=${actor.actorId}|marker=${request.marker}`);
  }
}
nestjs.zlinkSpotActorSendHandler({
  actor: () => RelocationActor,
  spot: () => RelocationUserSpot,
  packetName: 'UserSpotLateSend'
})(TargetLateSendHandler);

const publishTopic = args['publish-topic'];

class SpotPublishHandler {
  static messageType = () => TestHostPublishedEvent;

  async handle(_spot, event, context) {
    appendEvent(
      `spot-publish-received|${event.value ?? event.Value}|metadata=${context.metadata.find('spot-publish-key') ?? 'missing'}`
    );
  }
}
if (publishTopic) {
  nestjs.zlinkSpotSubscriptionHandler({
    spot: () => RelocationUserSpot,
    channelName: args['mesh-name'],
    topic: publishTopic
  })(SpotPublishHandler);
}

class SpotPublishMarkerHandler {
  async handle(_spot, message) {
    appendEvent(`spot-publish-marker|${message.value ?? message.Value}`);
  }
}
nestjs.zlinkSpotPacketHandler({
  spot: () => RelocationUserSpot,
  packetName: 'TestHostProfileSend'
})(SpotPublishMarkerHandler);

// Each round is one publish and one Spot send to the subscribing Spot. A
// later marker that arrives without the publish proves the publish was lost.
async function publishToSpots(app, meshName, spotId) {
  const publisher = app.get(nestjs.ZLINK_SPOT_PUBLISHER_CLIENT, { strict: false });
  const spots = app.get(nestjs.ZLINK_SPOT_OUTBOUND, { strict: false });
  const observe = async (marker, call) => {
    try {
      await call.submit();
      appendEvent(`${marker}|ok`);
    } catch (error) {
      appendEvent(`${marker}|${errorKindName(error.kind)}:${error.message}`);
    }
  };
  for (let round = 1; round <= 3; round += 1) {
    const value = String(round);
    await observe(
      `spot-publish-sent|${value}`,
      publisher.publish(meshName, meshName, publishTopic, new TestHostPublishedEvent(value)).metadata(
        'spot-publish-key',
        'spot-publish-value'
      )
    );
    await new Promise((resolve) => setTimeout(resolve, 200));
    await observe(
      `spot-publish-marker-sent|${value}`,
      spots.sendToSpot(spotId, new TestHostProfileSend(value))
    );
  }
}

async function probeSealedActor(actorClient, actorId, requestFile) {
  try {
    await actorClient.sendToActor(actorId, new UserSpotLateSend('late-send')).submit();
    appendEvent('late-actor-send|submitted=true');
  } catch (error) {
    appendEvent(`late-actor-send|submitted=false|message=${error.message}`);
  }
  await until(() => fs.existsSync(requestFile), 'late Actor request gate', 30_000);
  const started = performance.now();
  let kind = 'success';
  let message = '';
  try {
    await actorClient
      .requestToActor(actorId, new UserSpotProbeReq('late-request'))
      .timeout(Number(lateRequestTimeout))
      .submit();
  } catch (error) {
    kind =
      error instanceof framework.ZLinkFrameworkException
        ? errorKindName(error.kind).toLowerCase()
        : error.constructor.name;
    message = error.message;
  }
  appendEvent(
    `late-actor-request|kind=${kind}|elapsedMs=${Math.floor(performance.now() - started)}|message=${message}`
  );
}

async function prepareJoinDiagnostics() {
  if (process.env.ZLINK_CROSS_JOIN_FLOW_FILE) {
    // The worker starts lazily. Wait for its exporter before admitting the Join.
    const {
      messageFlowDelivery
    } = require('../packages/framework/dist/runtime/diagnostics/message-flow-delivery');
    const delivery = messageFlowDelivery();
    await delivery.ready;
    assert.ok(delivery.enabled(), 'User Spot Join diagnostics worker has no log provider');
  }
}

async function waitForFile(file, description, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (!fs.existsSync(file)) {
    if (Date.now() >= deadline) throw new Error(`timed out waiting for ${description}`);
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
}

async function userSpotJoinSource(afterJoin) {
  const meshName = require_('mesh-name');
  const actorId = require_('actor-id');
  const targetSpotId = require_('spot-id');
  const flowProvider = installMessageFlowCapture();

  class UserSpotJoinSourceModule {}
  Module({
    imports: [nestjs.ZLinkModule.forRootFactory({
      useFactory: () => {
        const builder = nestjs.zlinkFramework();
        builder.configureDispatch().messageFlow('normal');
        builder.addLocationStore(locationStore(builder, false));
        const mesh = builder.addRouteMesh(meshName)
          .listen(require_('bind-endpoint'))
          .routingId(require_('node-rid'))
          .setPlacementWeight(100);
        mesh.channel(meshName).server();
        if (lateRequestTimeout) {
          mesh.objects().client();
          return builder.build();
        }
        mesh.addRequestHandler(
          'UserSpotDiscoveryProbeReq',
          UserSpotDiscoveryProbeHandler
        );
        const objects = mesh.objects().server();
        objects.addEntrySpot(RelocationEntrySpot, RELOCATION_ACTOR_TYPE);
        objects.addActorFactory(
          RELOCATION_ACTOR_TYPE,
          RelocationActorFactory,
          factory => factory.preserveStateWith(RelocationActorAdapter)
        );
        return builder.build();
      }
    })],
    providers: lateRequestTimeout
      ? []
      : [
          RelocationActorFactory,
          RelocationActorAdapter,
          RelocationEntrySpot,
          BeginUserSpotJoinHandler,
          SourceProbeHandler,
          UserSpotDiscoveryProbeHandler
        ]
  })(UserSpotJoinSourceModule);

  const app = await NestFactory.createApplicationContext(
    UserSpotJoinSourceModule,
    { logger: false, abortOnError: false }
  );
  await prepareJoinDiagnostics();
  if (!lateRequestTimeout) installCanonicalWireProbe(app, meshName);
  writeReady();

  const routeMesh = app.get(nestjs.ZLINK_ROUTE_MESH_RUNTIME, { strict: false });
  const discoveryDeadline = Date.now() + 60_000;
  while (routeMesh.snapshot(meshName).readyPeerCount === 0) {
    if (Date.now() >= discoveryDeadline) {
      throw new Error('automatic RouteMesh discovery did not admit the .NET target');
    }
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  const endpoint = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false })
    .getListenerStatus('routeMesh', meshName).endpoint;
  appendEvent(`user-spot-source-peer-ready|ready=true|endpoint=${endpoint}`);
  const actorClient = app.get(nestjs.ZLINK_ACTOR_CLIENT, { strict: false });
  const startFile = require_('start-file');
  await waitForFile(startFile, 'the reciprocal discovery barrier', 60_000);

  if (publishTopic) {
    await publishToSpots(app, meshName, targetSpotId);
    await new Promise(() => {});
  }

  if (lateRequestTimeout) {
    await probeSealedActor(actorClient, actorId, `${startFile}.request`);
    return;
  }

  if (joinSetup) {
    const query = app.get(nestjs.ZLINK_LOCATION_RUNTIME_QUERY, { strict: false });
    await until(async () => {
      const { items } = await query.listMeshNodeDescriptors(meshName);
      return items.some(
        (descriptor) =>
          String(descriptor.rid) === require_('node-rid') &&
          descriptor.state === framework.ZLinkFrameworkRuntimeState.Serving &&
          descriptor.entrySpotId !== undefined &&
          descriptor.objectCapabilities.some(
            (capability) =>
              capability.stableType === RELOCATION_ACTOR_TYPE && capability.entryAccepted
          )
      );
    }, 'setup Actor placement descriptor');
  }
  const actorManager = app.get(nestjs.ZLINK_ACTOR_MANAGER, { strict: false });
  const createActor = async (id, event) => {
    const created = await actorManager
      .getOrCreate(id, RELOCATION_ACTOR_TYPE)
      .inMesh(meshName)
      .request(new UserSpotActorCreateReq(7))
      .timeout(15_000)
      .submit();
    appendEvent(`${event}|status=${created.status}|node=${created.actor?.nodeRid}`);
    return created;
  };
  const requestUserSpotJoin = async (id) => {
    const reply = await actorClient
      .requestToActor(id, new BeginUserSpotJoinReq(targetSpotId, 'canonical-28'))
      .timeout(45_000)
      .submit();
    appendEvent(
      `user-spot-join-request-reply|accepted=${reply.accepted === true}` +
        `|actor=${reply.actorId}|spot=${reply.spotId}`
    );
  };

  await createActor(actorId, 'user-spot-source-actor-created');
  if (outageStore) {
    await runOutageSource(app, actorManager, actorClient, actorId, targetSpotId, createActor);
    await new Promise(() => {});
  }
  await requestUserSpotJoin(actorId);
  await afterJoin?.({ createActor, requestUserSpotJoin, app, flowProvider });

  if (process.env.ZLINK_NODE_JAVA_STATEFUL_PROBE === '1') {
    const javaEvents = path.join(path.dirname(require_('event-file')), 'java-user-spot-target.events');
    await waitForEvent(javaEvents, 'user-spot-probe|nodeRid=java-user-spot-join-target');
    const spots = app.get(nestjs.ZLINK_SPOT_MANAGER, { strict: false });
    const targetSpot = await spots.find(targetSpotId);
    if (targetSpot?.nodeRid !== 'java-user-spot-join-target') {
      throw new Error(`Spot lookup reached ${targetSpot?.nodeRid}`);
    }
    const spotOutbound = app.get(nestjs.ZLINK_SPOT_OUTBOUND, { strict: false });
    try {
      await spotOutbound.requestToSpot(targetSpotId, new UserSpotProbeReq('node-java-wire-22'))
        .timeout(5_000).submit();
      throw new Error('Spot request unexpectedly found a handler');
    } catch (error) {
      if (error.message === 'Spot request unexpectedly found a handler') throw error;
      if (!String(error.message).includes("HANDLER_MISSING for packet 'UserSpotProbeReq'")) throw error;
      appendEvent(`stateful-22|kind=${errorKindName(error.kind)}|target=${targetSpot.nodeRid}`);
    }

    // The ordinary Actor client captures handoff and relays remote requests through Spot (22).
    // This test selects the same backend's direct Actor request path to verify command 25.
    const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false });
    const resolution = await runtime.createActorLocationResolver().resolveDirectActorRoute(actorId);
    if (resolution.kind !== 'ready') throw new Error(`Actor route is ${resolution.kind}`);
    const actorRoute = resolution.route;
    if (actorRoute.actorRef.nodeRid !== 'java-user-spot-join-target') {
      throw new Error(`Actor route still points to ${actorRoute.actorRef.nodeRid}`);
    }
    const backend = runtime.spotNodeRuntime.meshNode(meshName);
    backend.stateful.rememberActorRoute({
      actor: {
        nodeRid: actorRoute.actorRef.nodeRid,
        actorId: actorRoute.actorRef.actorId,
        generation: actorRoute.actorRef.objectGeneration
      },
      targetNodeGeneration: actorRoute.ownerNodeGeneration,
      authorityOwnerGeneration: actorRoute.authorityOwnerGeneration,
      ownerLeaseGeneration: actorRoute.ownerLeaseGeneration
    });
    const directActorClient = new actorClient.constructor({
      ...actorClient.options,
      routeTransport: undefined,
      handoffCapture: undefined,
      staleActorRefPredicate: undefined,
      locationResolver: () => ({
        resolveDirectActorRoute: async () => resolution,
        invalidateActorRoute() {}
      })
    });
    const actorProbe = await directActorClient
      .requestToActor(actorId, new UserSpotProbeReq('node-java-wire-25'))
      .timeout(5_000)
      .submit();
    if (actorProbe.nodeRid !== 'java-user-spot-join-target') {
      throw new Error(`Actor request reached ${actorProbe.nodeRid}`);
    }
    appendEvent(`stateful-25|nodeRid=${actorProbe.nodeRid}|actor=${actorProbe.actorId}`);
  }

  await new Promise(() => {});
}

class TargetResumeReader extends MetricReader {
  async onForceFlush() {}
  async onShutdown() {}

  async published(meshName) {
    const { resourceMetrics } = await this.collect();
    return resourceMetrics.scopeMetrics
      .flatMap((scope) => scope.metrics)
      .some(
        (metric) =>
          metric.descriptor.name === 'zlink.relocation.target_resume' &&
          metric.dataPoints.some((point) => point.attributes.mesh_name === meshName)
      );
  }
}

async function userSpotJoinTarget(afterProbe) {
  const meshName = require_('mesh-name');
  const spotId = require_('spot-id');
  const flowProvider = installMessageFlowCapture();
  const resumeReader = failJoinCompletion ? new TargetResumeReader() : undefined;
  if (resumeReader) metrics.setGlobalMeterProvider(new MeterProvider({ readers: [resumeReader] }));
  userSpotTargetJoined = new Promise(resolve => {
    resolveUserSpotTargetJoined = resolve;
  });

  class UserSpotJoinTargetModule {}
  Module({
    imports: [nestjs.ZLinkModule.forRootFactory({
      useFactory: () => {
        const builder = nestjs.zlinkFramework();
        builder.configureDispatch().messageFlow('normal');
        builder.addLocationStore(locationStore(builder, true));
        const mesh = builder.addRouteMesh(meshName)
          .listen(require_('bind-endpoint'))
          .routingId(require_('node-rid'))
          .setPlacementWeight(100);
        mesh.channel(meshName).server();
        const objects = mesh.objects().server();
        objects.addEntrySpot(RelocationEntrySpot, RELOCATION_ACTOR_TYPE);
        objects.addSpotFactory(
          'cross-lang-relocation-user-spot-type',
          RelocationUserSpot,
          factory => factory.disableRelocation()
        );
        objects.addActorFactory(
          RELOCATION_ACTOR_TYPE,
          RelocationActorFactory,
          factory => factory.preserveStateWith(RelocationActorAdapter)
        );
        return builder.build();
      }
    })],
    providers: [
      RelocationActorFactory,
      RelocationActorAdapter,
      RelocationEntrySpot,
      RelocationUserSpot,
      BeginUserSpotJoinHandler,
      BeginEntrySpotJoinHandler,
      SourceProbeHandler,
      TargetProbeHandler,
      ...(failJoinCompletion ? [TargetLateSendHandler] : []),
      ...(publishTopic ? [SpotPublishHandler, SpotPublishMarkerHandler] : [])
    ]
  })(UserSpotJoinTargetModule);

  const app = await NestFactory.createApplicationContext(
    UserSpotJoinTargetModule,
    { logger: false, abortOnError: false }
  );
  await prepareJoinDiagnostics();
  installCanonicalReceiverProbe(app, meshName);
  const spots = app.get(nestjs.ZLINK_SPOT_MANAGER, { strict: false });
  const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false });
  if (failJoinCompletion || publishTopic) {
    runtime.errorSink.onRuntimeTaskException(({ taskName, error }) => {
      appendEvent(
        `owner-runtime-task-error|task=${taskName}|type=${error.name}|message=${error.message}`
      );
    });
  }
  let serving = false;
  for await (const observed of runtime.observe()) {
    if (observed.status.state === framework.ZLinkFrameworkRuntimeState.Serving) {
      serving = true;
      break;
    }
    if (observed.status.state === framework.ZLinkFrameworkRuntimeState.Error
      || observed.status.state === framework.ZLinkFrameworkRuntimeState.Stopped) {
      throw new Error(`Framework runtime reached ${observed.status.state} before serving`);
    }
  }
  if (!serving) throw new Error('Framework runtime observation ended before serving');
  const created = await spots
    .getOrCreate(spotId, 'cross-lang-relocation-user-spot-type')
    .inMesh(meshName)
    .request(new UserSpotCreateReq('cross-language-user-spot'))
    .timeout(15_000)
    .submit();
  appendEvent(
    `user-spot-created|spot=${created.spot.spotId}|nodeRid=${created.spot.nodeRid}|state=${created.state}`
  );
  // Match the reciprocal .NET target: after its fixed User Spot is created,
  // it must not be eligible for the source's Entry-Spot actor placement.
  // Keep the actor factory so this target can materialize the actor after the
  // User-Spot join transfers ownership. A cell that wants the create itself to
  // travel here passes --placement-weight 100 and gives the source 0 instead.
  const runtimeOptions = app.get(nestjs.ZLINK_ROUTE_MESH_RUNTIME_OPTIONS, { strict: false });
  const weight = Number.parseInt(args['placement-weight'] ?? '0', 10);
  runtimeOptions.mesh(meshName).placementWeight = weight;
  if (failJoinCompletion) {
    const query = app.get(nestjs.ZLINK_LOCATION_RUNTIME_QUERY, { strict: false });
    await until(async () => {
      const { items } = await query.listMeshNodeDescriptors(meshName);
      return items.some(
        (descriptor) =>
          String(descriptor.rid) === require_('node-rid') && descriptor.placementWeight === weight
      );
    }, 'owner placement weight publication');
  }
  writeReady();

  const actorClient = app.get(nestjs.ZLINK_ACTOR_CLIENT, { strict: false });
  if (outageStore) {
    await runOutageTarget(app, actorClient, created.spot.nodeRid);
    await new Promise(() => {});
  }
  if (resumeReader) {
    await until(() => resumeReader.published(meshName), 'Join target resume');
    appendEvent(`late-actor-owner-resumed|nodeRid=${created.spot.nodeRid}`);
  } else {
    const targetNodeRid = created.spot.nodeRid;
    if (await probeUserSpotTarget(actorClient, targetNodeRid)) {
      await afterProbe?.(actorClient, targetNodeRid);
    }
  }

  await new Promise(() => {});
}

function restartActorId() {
  return `${require_('actor-id')}-restart`;
}

async function joinRestartActor({ createActor, requestUserSpotJoin, app, flowProvider }) {
  // The harness restarts the same RID after SIGTERM. Close its owner before exiting.
  process.off('SIGTERM', exitOnTerm);
  const shutdown = new Promise((resolve) => {
    process.once('SIGTERM', resolve);
  });

  const actorId = restartActorId();
  await createActor(actorId, 'entry-join-restart-actor-created');
  await requestUserSpotJoin(actorId);
  await shutdown;
  await app.close();
  await flowProvider?.shutdown();
  await exitAfterEvents(143);
}

// The harness gives the User Spot node weight 0. Both Actors must join the
// other node's Entry Spot, with a restart between the two attempts.
async function entryJoinBack(actorClient, ownNodeRid) {
  const actorId = require_('actor-id');
  const begin = async (id, phase) => {
    const reply = await actorClient
      .requestToActor(id, new BeginEntrySpotJoinReq(phase))
      .timeout(45_000)
      .submit();
    appendEvent(
      `entry-join-request-reply|phase=${phase}|accepted=${reply.accepted === true}|actor=${reply.actorId}`
    );
  };
  await begin(actorId, 'join');
  const { reply, failure } = await probeActorOwner(
    actorClient,
    actorId,
    'entry-join-probe',
    (nodeRid) => nodeRid !== ownNodeRid
  );
  if (reply) {
    appendEvent(
      `entry-join-probe|actor=${actorId}|nodeRid=${reply.nodeRid}|originRid=${ownNodeRid}`
    );
  } else {
    appendEvent(`entry-join-probe-timeout|actor=${actorId}|last=${failure}`);
  }
  // The harness releases this barrier after the second Actor joins the User Spot
  // and the replacement Entry Spot descriptor is published.
  await waitForFile(require_('restart-file'), 'the home node restart barrier', 120_000);
  await begin(restartActorId(), 'restart');
}

async function probeUserSpotTarget(actorClient, targetNodeRid) {
  const joined = await Promise.race([
    userSpotTargetJoined.then(() => true),
    new Promise(resolve => setTimeout(() => resolve(false), 75_000))
  ]);
  if (!joined) {
    appendEvent(`user-spot-probe-timeout|targetRid=${targetNodeRid}|failure=join-not-observed`);
    return;
  }

  const { reply, failure } = await probeActorOwner(
    actorClient,
    require_('actor-id'),
    'target-owner-probe',
    (nodeRid) => nodeRid === targetNodeRid
  );
  if (!reply) {
    appendEvent(`user-spot-probe-timeout|targetRid=${targetNodeRid}|failure=${failure}`);
    return false;
  }
  appendEvent(
    `user-spot-probe|nodeRid=${reply.nodeRid}|targetRid=${targetNodeRid}` +
      `|actor=${reply.actorId}|stateVersion=${reply.stateVersion}`
  );
  return true;
}

async function probeActorOwner(actorClient, actorId, marker, matchesOwner) {
  const deadline = Date.now() + 90_000;
  let failure = 'none';
  while (Date.now() < deadline) {
    try {
      const reply = await actorClient
        .requestToActor(actorId, new UserSpotProbeReq(marker))
        .timeout(5_000)
        .submit();
      if (matchesOwner(reply.nodeRid)) return { reply };
      failure = `unexpected-owner:${reply.nodeRid}`;
    } catch (error) {
      failure = `${errorKindName(error?.kind)}:${String(error?.message ?? error)}`;
    }
    await new Promise(resolve => setTimeout(resolve, 500));
  }
  return { failure };
}

async function runOutageSource(app, actorManager, actorClient, actorId, targetSpotId, createActor) {
  const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false });
  const probe = marker => actorClient.requestToActor(actorId, new UserSpotProbeReq(marker))
    .timeout(5_000).submit();
  let initial;
  let join;
  await outageStore.commands(async phase => {
    switch (phase) {
      case 'steady': {
        initial = await probe('outage-steady');
        outageStore.owner = runtime.locationOwner.currentRuntime.currentOwnerToken;
        outageStore.baseline = await outageStore.observer.readAuthority(outageStore.authorityKey);
        assert.equal(outageStore.baseline.kind, 'snapshot');
        assert.equal(decodeActorAuthorityPayload(outageStore.baseline.payload)?.state, 'ready');
        assert.equal(outageStore.baseline.ownerLeaseGeneration, outageStore.owner.leaseGeneration);
        appendEvent(`outage-identity|instance=${initial.instanceId}|creations=${initial.creationCount}`
          + `|object=${outageStore.baseline.objectGeneration}|authority=${outageStore.baseline.authorityOwnerGeneration}`
          + `|lease=${outageStore.owner.leaseGeneration}`);
        break;
      }
      case 'outage':
        outageStore.outage = true;
        await until(() => outageStore.failed, 'actual Store failure');
        break;
      case 'expired':
        await until(async () => (await outageStore.observer.readOwnerLease(outageStore.owner.ownerId)).kind === 'missing', 'old lease expiry');
        outageStore.expiredInstanceId = initial.instanceId;
        outageStore.expiredProbeExecutions = probeExecutionsByInstance.get(initial.instanceId) ?? 0;
        break;
      case 'renew': {
        const previous = runtime.locationOwner.currentRuntime.ownerLeaseRenewedAt?.getTime();
        outageStore.outage = false;
        await until(() => {
          const renewed = runtime.locationOwner.currentRuntime.ownerLeaseRenewedAt?.getTime();
          return renewed !== undefined && renewed !== previous;
        }, 'same-token renewal');
        break;
      }
      case 'recover':
        outageStore.recovering = true;
        outageStore.outage = false;
        await until(() => outageStore.newOwner, 'new lease claim');
        appendEvent(`outage-new-lease|old=${outageStore.owner.leaseGeneration}|new=${outageStore.newOwner.leaseGeneration}`);
        break;
      case 'release-descriptor':
        await outageStore.release('descriptor');
        break;
      case 'partial': {
        await until(() => outageStore.holds.has('descriptor'), 'descriptor pending');
        const before = probeExecutions;
        await assert.rejects(probe('outage-partial'), error =>
          error.kind === framework.ZLinkFrameworkErrorKind.ShuttingDown);
        assert.equal(probeExecutions, before);
        appendEvent('outage-partial|kind=ShuttingDown|handlers=0');
        break;
      }
      case 'resumed': {
        const expired = args['outage-order'] === 'after-expiry';
        await until(() => runtime.locationOwner.currentRuntime.ownerLeaseHealthy
          && runtime.locationOwner.currentRuntime.boundExecutionUsable, 'source execution gate resumed');
        const token = runtime.locationOwner.currentRuntime.currentOwnerToken;
        assert.equal(token.ownerId, outageStore.owner.ownerId);
        assert.equal(token.leaseGeneration !== outageStore.owner.leaseGeneration, expired);
        if (expired) {
          assert(outageStore.descriptorConfirmed);
          await until(async () => {
            const row = await outageStore.observer.readAuthority(outageStore.authorityKey);
            return row.kind === 'missing';
          }, 'discarded authority cleanup');
          assert.equal(token.leaseGeneration, outageStore.newOwner.leaseGeneration);
          const created = await createActor(actorId, 'outage-created');
          assert.equal(created.status, 'created');
          assert.equal(String(created.actor.nodeRid), args['node-rid']);
        }
        const reply = await probe('outage-resumed');
        assert.equal(reply.instanceId !== initial.instanceId, expired);
        assert.equal(reply.creationCount, initial.creationCount + Number(expired));
        const authority = await outageStore.observer.readAuthority(outageStore.authorityKey);
        assert.equal(authority.kind, 'snapshot');
        assert.equal(authority.ownerId, token.ownerId);
        assert.equal(authority.ownerLeaseGeneration, token.leaseGeneration);
        assert.equal(authority.objectGeneration !== outageStore.baseline.objectGeneration, expired);
        if (!expired) assert.equal(authority.authorityOwnerGeneration, outageStore.baseline.authorityOwnerGeneration);
        outageStore.baseline = authority;
        const fence = runtime.actorHandoff.options.currentOwnerFence(actorId);
        assert.equal(fence.ownerLeaseGeneration, String(token.leaseGeneration));
        appendEvent(`outage-resumed|instance=${reply.instanceId}|creations=${reply.creationCount}|lease=${fence.ownerLeaseGeneration}`);
        outageStore.recovering = false;
        break;
      }
      case 'relocation':
        join = Promise.resolve(actorClient.requestToActor(actorId,
          new BeginUserSpotJoinReq(targetSpotId, 'outage-relocation'))
          .timeout(45_000).submit()).then(
          value => ({ value }), error => ({ error }));
        break;
      case 'completed': {
        const result = await join;
        if (result.error) throw result.error;
        assert.equal(result.value.accepted, true);
        // Recovered source/coordinator fence is observed only on .NET; the other sources record Preparing/Captured in authority after https://github.com/zlink-systems/zlink/issues/4718.
        const authority = await outageStore.observer.readAuthority(outageStore.authorityKey);
        assert.equal(authority.kind, 'snapshot');
        assert.notEqual(authority.ownerId, outageStore.owner.ownerId);
        assert.equal(authority.objectGeneration, outageStore.baseline.objectGeneration);
        for (const marker of ['outage-source-response', 'outage-source-followup']) {
          const reply = await probe(marker);
          assert.equal(reply.nodeRid, String(require_('peer-rid')));
          assert.equal(reply.marker, marker);
        }
        if (args['outage-order'] === 'after-expiry') {
          assert.equal(probeExecutionsByInstance.get(outageStore.expiredInstanceId) ?? 0,
            outageStore.expiredProbeExecutions, 'expired actor handled a probe after lease expiry');
        }
        break;
      }
      default: throw new Error(`unsupported source outage command ${phase}`);
    }
  });
}

async function runOutageTarget(app, actorClient, targetNodeRid) {
  const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME, { strict: false });
  const actorManager = app.get(nestjs.ZLINK_ACTOR_MANAGER, { strict: false });
  const actorId = require_('actor-id');
  await outageStore.commands(async phase => {
    switch (phase) {
      case 'steady':
        outageStore.owner = runtime.locationOwner.currentRuntime.currentOwnerToken;
        outageStore.armed = true;
        break;
      case 'staged': {
        await until(() => outageStore.holds.has('commit'), 'target NewOwner CAS');
        const found = await actorManager.find(actorId);
        assert.equal(String(found.nodeRid), require_('peer-rid'));
        assert.equal(probeExecutions, 0);
        assert.equal(runtime.actorHandoff.options.currentOwnerFence(actorId), undefined);
        appendEvent('outage-staged|find=source|handlers=0|fence=absent');
        break;
      }
      case 'commit': await outageStore.release('commit'); break;
      case 'completed':
        await until(() => userSpotTargetJoined && runtime.actorManager.publishedState(actorId), 'target publication');
        await userSpotTargetJoined;
        for (const marker of ['outage-target', 'outage-followup']) {
          const reply = await actorClient.requestToActor(actorId, new UserSpotProbeReq(marker))
            .timeout(5_000).submit();
          assert.equal(reply.nodeRid, String(targetNodeRid));
          assert.equal(reply.marker, marker);
        }
        await until(() => ['outage-source-response', 'outage-source-followup',
          'outage-target', 'outage-followup'].every(marker =>
          probeExecutionsByMarker.get(marker) === 1), 'each post-commit marker executed once');
        appendEvent(`outage-completed|nodeRid=${targetNodeRid}|messages=4`);
        break;
      default: throw new Error(`unsupported target outage command ${phase}`);
    }
  });
}

async function main() {
  if (mode === 'actor-destroy-owner' || mode === 'actor-destroy-caller') {
    const { actorDestroyHost } = require('./actor-destroy-host');
    const flowProvider = installMessageFlowCapture('node-actor-destroy');
    try {
      await actorDestroyHost(mode === 'actor-destroy-owner', args, require_, appendEvent, writeReady);
    } finally {
      await flowProvider?.shutdown();
    }
    return;
  }
  if (mode !== 'user-spot-join-source'
    && mode !== 'user-spot-join-source-multiattempt'
    && mode !== 'user-spot-target') {
    throw new Error(`unsupported mode '${mode}'`);
  }
  const scenario =
    args['entry-join'] === '1' ? { afterJoin: joinRestartActor, afterProbe: entryJoinBack } : {};
  if (mode === 'user-spot-target') {
    await userSpotJoinTarget(scenario.afterProbe);
    return;
  }
  await userSpotJoinSource(scenario.afterJoin);
}

async function exitAfterEvents(status) {
  try {
    await flushEvents();
  } catch (error) {
    console.error(error);
    status = 1;
  }
  process.exit(status);
}

function exitOnTerm() {
  void exitAfterEvents(143);
}

process.once('SIGTERM', exitOnTerm);

main().then(flushEvents).catch(error => {
  const kind = error instanceof framework.ZLinkFrameworkException
    ? errorKindName(error.kind)
    : 'InternalFailure';
  if (mode !== 'actor-destroy-owner' && mode !== 'actor-destroy-caller') {
    appendEvent(`user-spot-join-failed|kind=${kind}|message=${String(error?.message ?? error)}`);
  }
  console.error(`Node cross-language host '${mode}' failed: ${error?.stack ?? error}`);
  return exitAfterEvents(1);
});
