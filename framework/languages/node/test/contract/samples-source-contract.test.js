const assert = require('node:assert/strict');
const childProcess = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const { readSourceText } = require('./helpers/source-text');

const workspaceRoot = path.resolve(__dirname, '..', '..');
const samplesRoot = path.join(workspaceRoot, 'samples');
const commonSampleDocsRoot = path.resolve(workspaceRoot, '..', '..', 'doc', 'framework', 'common', 'sample');
const requiredSamples = [
  'TicTacToe.Ts',
  'Bingo.Ts',
  'DeliveryDispatch.Ts',
  'SupportChat.Ts',
  'GameQuest.Ts',
  'ShoppingMall.Ts'
];
const maintainedSamples = [...requiredSamples, 'ZoneWorld'];
//  The same seven samples as `maintainedSamples`, under the names the other languages use:
//  only Node carries the `.Ts` suffix.
const commonSamples = maintainedSamples.map((sample) => sample.replace(/\.Ts$/, ''));
const topologySamples = [
  'TicTacToe.Ts',
  'Bingo.Ts',
  'DeliveryDispatch.Ts',
  'SupportChat.Ts',
  'GameQuest.Ts',
  'ShoppingMall.Ts'
];

test('node samples define required runners and keep scenario contracts in common documents', () => {
  const missing = [];
  const samplesReadme = path.join(samplesRoot, 'README.ko.md');
  const samplesReadmeEn = path.join(samplesRoot, 'README.md');
  if (!fs.existsSync(samplesReadmeEn)) {
    missing.push('samples/README.md');
  }
  if (!fs.existsSync(samplesReadme)) {
    missing.push('samples/README.ko.md');
  } else {
    const readme = readSourceText(samplesReadme);
    for (const requiredText of [
      '../../../doc/framework/common/sample/README.ko.md',
      'npm run browser:install',
      // Mirror-root-relative: this README also ships in zlink-node-examples
      // root README, where there is no repo-relative `samples/` prefix (#655).
      // One invocation runs one sample (#405, #585); the aggregate runner is gone.
      './Bingo.Ts/run_sample.sh',
      './Bingo.Ts/run_sample.ps1',
      'Bingo.Ts/Client/bingo-client-scenario.ts'
    ]) {
      if (!readme.includes(requiredText)) {
        missing.push(`samples/README.ko.md missing '${requiredText}'`);
      }
    }
  }
  for (const sample of requiredSamples) {
    for (const relative of ['package.json', 'run_sample.sh', 'run_sample.ps1']) {
      const target = path.join(samplesRoot, sample, relative);
      if (!fs.existsSync(target)) {
        missing.push(`${sample}/${relative}`);
      }
    }
    for (const obsolete of ['README.ko.md', 'sample-porting-inventory.ko.md']) {
      if (fs.existsSync(path.join(samplesRoot, sample, obsolete))) {
        missing.push(`${sample}/${obsolete} must not duplicate the common sample specification`);
      }
    }
  }
  if (!fs.existsSync(path.join(commonSampleDocsRoot, 'README.ko.md'))) {
    missing.push('framework/doc/framework/common/sample/README.ko.md');
  }
  if (fs.existsSync(path.join(samplesRoot, 'run_samples.sh'))
    || fs.existsSync(path.join(samplesRoot, 'run_samples.ps1'))) {
    missing.push('samples/run_samples.* must not reappear; one invocation runs one sample');
  }
  if (fs.existsSync(path.join(samplesRoot, 'shared'))) {
    missing.push('samples/shared must not hide sample logic');
  }

  assert.deepEqual(missing, []);
});

test('node topology samples implement the common sample role layout', () => {
  const expected = {
    'TicTacToe.Ts': [
      'Client/tictactoe-client-scenario.ts',
      'Client/main.ts',
      'Server/Api/Handlers/authenticate-player-handler.ts',
      'Server/Api/Handlers/create-game-http-handler.ts',
      'Server/Api/main.ts',
      'Server/Play/Domain/TicTacToe/tictactoe-board.ts',
      'Server/Play/Domain/TicTacToe/tictactoe-match.ts',
      'Server/Play/Infrastructure/ZLink/Actors/play-actor.ts',
      'Server/Play/Infrastructure/ZLink/Actors/play-actor-factory.ts',
      'Server/Play/Infrastructure/ZLink/Sessions/play-session.ts',
      'Server/Play/Infrastructure/ZLink/Sessions/play-session-factory.ts',
      'Server/Play/Infrastructure/ZLink/Spots/EntrySpot/Handlers/play-actor-join-game-handler.ts',
      'Server/Play/Infrastructure/ZLink/Spots/TicTacToeGameSpot/Handlers/play-actor-place-mark-handler.ts',
      'Server/Play/Infrastructure/ZLink/Spots/TicTacToeGameSpot/Handlers/tictactoe-game-timer-handler.ts',
      'Server/Play/Infrastructure/ZLink/Spots/EntrySpot/play-entry-spot.ts',
      'Server/Play/Infrastructure/ZLink/Spots/TicTacToeGameSpot/tictactoe-game-spot.ts',
      'Server/Play/main.ts',
      'Shared/Contracts/messages.ts'
    ],
    'Bingo.Ts': [
      'Client/bingo-client-scenario.ts',
      'Client/main.ts',
      'Server/Api/Handlers/authenticate-player-handler.ts',
      'Server/Api/Handlers/match-bingo-handler.ts',
      'Server/Api/main.ts',
      'Server/Play/Domain/Bingo/bingo-card.ts',
      'Server/Play/Domain/Bingo/bingo-game.ts',
      'Server/Play/Domain/Bingo/bingo-room-game.ts',
      'Server/Play/Domain/Bingo/bingo-room-models.ts',
      'Server/Matchmaking/bingo-matchmaking-module.ts',
      'Server/Matchmaking/bingo-matchmaker.ts',
      'Server/Matchmaking/bingo-match-reservation-store.ts',
      'Server/Play/Infrastructure/ZLink/Actors/player-actor.ts',
      'Server/Play/Infrastructure/ZLink/Actors/player-actor-factory.ts',
      'Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/bingo-room-timer-handler.ts',
      'Server/Play/Infrastructure/ZLink/Spots/EntrySpot/Handlers/match-bingo-actor-handler.ts',
      'Server/Play/Infrastructure/ZLink/Spots/EntrySpot/Handlers/observe-bingo-events-handler.ts',
      'Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/stop-observing-bingo-events-handler.ts',
      'Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/submit-bingo-card-handler.ts',
      'Server/Play/Infrastructure/ZLink/Spots/EntrySpot/bingo-entry-spot.ts',
      'Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo-room-spot.ts',
      'Server/Play/main.ts',
      'Server/Session/Sessions/Handlers/authenticate-session-handler.ts',
      'Server/Session/Sessions/bingo-session.ts',
      'Server/Session/main.ts',
      'Server/Configuration/location-store.ts',
      'Server/Configuration/sample-names.ts',
      'Shared/Contracts/bingo_messages.proto',
      'Shared/Contracts/messages.ts'
    ],
    'SupportChat.Ts': [
      'Client/supportchat-client-scenario.ts',
      'Client/main.ts',
      'Client/Configuration/sample-config.ts',
      'Server/Api/Handlers/open-conversation-handler.ts',
      'Server/Api/Handlers/authenticate-user-handler.ts',
      'Server/Api/supportchat-api-module.ts',
      'Server/Api/main.ts',
      'Server/Support/Domain/SupportChat/conversation.ts',
      'Server/Support/Domain/SupportChat/conversation-models.ts',
      'Server/Support/Domain/SupportChat/conversation-events.ts',
      'Server/Support/Domain/SupportChat/conversation-policy.ts',
      'Server/Support/Application/ConversationAssignment/support-conversation-allocator.ts',
      'Server/Support/Application/ConversationAssignment/agent-availability-directory.ts',
      'Server/Support/Application/ConversationAssignment/agent-assignment-service.ts',
      'Server/Support/Infrastructure/ZLink/Actors/support-user-actor.ts',
      'Server/Support/Infrastructure/ZLink/Actors/support-user-actor-factory.ts',
      'Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/Notifications/conversation-event-mapper.ts',
      'Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/Notifications/support-notification-publisher.ts',
      'Server/Support/Infrastructure/ZLink/Spots/EntrySpot/support-entry-spot.ts',
      'Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/conversation-spot.ts',
      'Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/Handlers/conversation-idle-timer-handler.ts',
      'Server/Support/Infrastructure/ZLink/Spots/ConversationSpot/Handlers/conversation-actor-handlers.ts',
      'Server/Support/Infrastructure/ZLink/Spots/EntrySpot/support-entry-handlers.ts',
      'Server/Support/supportchat-support-module.ts',
      'Server/Support/main.ts',
      'Server/Session/Sessions/supportchat-session.ts',
      'Server/Session/supportchat-session-module.ts',
      'Server/Session/main.ts',
      'Server/Configuration/sample-config.ts',
      'Server/Configuration/sample-names.ts',
      'Server/runtime-support.ts',
      'Shared/Contracts/messages.ts'
    ],
    'DeliveryDispatch.Ts': [
      'Client/deliverydispatch-client-scenario.ts',
      'Client/main.ts',
      'Server/Dispatch/main.ts',
      'Server/Tracking/main.ts',
      'Server/Session/main.ts',
      'Server/CourierSession/main.ts',
      'Server/Courier/node1-main.ts',
      'Server/Courier/node2-main.ts',
      'Server/Courier/courier-actor.ts',
      'Server/Courier/courier-entry-spot.ts',
      'Server/Courier/courier-module.ts',
      'Server/Courier/offer-delivery-handler.ts',
      'Server/CourierSession/courier-session.ts',
      'Server/CourierSession/courier-session-module.ts',
      'Server/DispatchCenter/dispatch-center-module.ts',
      'Server/DispatchCenter/dispatch-worker.ts',
      'Server/Session/customer-session.ts',
      'Server/Tracking/tracking-module.ts',
      'Shared/Configuration/sample-names.ts',
      'Shared/Contracts/messages.ts'
    ],
    'GameQuest.Ts': [
      'Client/gamequest-client-scenario.ts',
      'Client/main.ts',
      'Server/bootstrap.ts',
      'Server/ApiA/main.ts',
      'Server/ApiB/main.ts',
      'Server/MissionA/main.ts',
      'Server/MissionB/main.ts',
      'Server/GameApi/game-api-module.ts',
      'Server/GameApi/game-api-server.ts',
      'Server/GameApi/Application/gameplay-action-service.ts',
      'Server/GameApi/Infrastructure/ZLink/gameplay-event-publisher.ts',
      'Server/QuestMission/Infrastructure/ZLink/player-quest-spot-provisioner.ts',
      'Server/QuestMission/Infrastructure/ZLink/Spots/PlayerQuestSpot/player-quest-spot.ts',
      'Server/Shared/Store/quest-progress-store.ts',
      'Shared/Configuration/sample-names.ts',
      'Shared/Contracts/messages.ts'
    ],
    'ShoppingMall.Ts': [
      'Client/shoppingmall-client-scenario.ts',
      'Client/main.ts',
      'Server/bootstrap.ts',
      'Server/ApiA/main.ts',
      'Server/ApiB/main.ts',
      'Server/WorkflowA/main.ts',
      'Server/WorkflowB/main.ts',
      'Server/Shared/Store/order-store.ts',
      'Shared/Configuration/sample-names.ts',
      'Shared/Contracts/messages.ts'
    ]
  };
  const missing = [];
  for (const [sample, relatives] of Object.entries(expected)) {
    if (!topologySamples.includes(sample)) {
      continue;
    }
    for (const relative of relatives) {
      if (!fs.existsSync(path.join(samplesRoot, sample, relative))) {
        missing.push(`${sample}/${relative}`);
      }
    }
  }

  assert.deepEqual(missing, []);
});

test('GameQuest TypeScript sample registers required sample and provisions player quest spots', () => {
  assert.ok(requiredSamples.includes('GameQuest.Ts'));

  const names = readSample('GameQuest.Ts', 'Shared/Configuration/sample-names.ts');
  const publisher = readSample('GameQuest.Ts', 'Server/GameApi/Infrastructure/ZLink/gameplay-event-publisher.ts');
  const sessionModule = readSample('GameQuest.Ts', 'Server/GameApi/game-api-module.ts');
  const questModule = readSample('GameQuest.Ts', 'Server/QuestMission/gamequest-quest-module.ts');
  const provisioner = readSample(
    'GameQuest.Ts',
    'Server/QuestMission/Infrastructure/ZLink/player-quest-spot-provisioner.ts'
  );
  const spot = readSample(
    'GameQuest.Ts',
    'Server/QuestMission/Infrastructure/ZLink/Spots/PlayerQuestSpot/player-quest-spot.ts'
  );
  const spotHandlers = readSample(
    'GameQuest.Ts',
    'Server/QuestMission/Infrastructure/ZLink/Spots/PlayerQuestSpot/player-quest-spot-handlers.ts'
  );
  const missing = [];

  for (const [content, text] of [
    [names, 'questMissionSpotId(playerId: string)'],
    [publisher, '.sendToSpot(questMissionSpotId(event.playerId), message)'],
    [publisher, '.instanceSpot(SampleNames.playerQuestSpotType)'],
    [publisher, '.inMesh(SampleNames.playerQuestSpotMesh)'],
    [sessionModule, '.addRouteMesh(SampleNames.playerQuestSpotMesh)'],
    [questModule, '.addInstanceSpotFactory(SampleNames.playerQuestSpotType, PlayerQuestSpot,'],
    [provisioner, 'ZLINK_SPOT_OUTBOUND'],
    [provisioner, '.requestToSpot(questMissionSpotId(playerId), request)'],
    [provisioner, '.instanceSpot(SampleNames.playerQuestSpotType)'],
    [spot, 'private aggregate: PlayerQuestAggregate | undefined'],
    [spot, 'ensureAggregate(load: () => PlayerQuestAggregate)'],
    [spotHandlers, 'this.processor.rehydrate(message.playerId)'],
    [spotHandlers, 'spot.replaceAggregate(result.aggregate)'],
    [spotHandlers, 'this.processor.rehydrate(request.playerId)']
  ]) {
    if (!content.includes(text)) {
      missing.push(text);
    }
  }

  assert.deepEqual(missing, []);
});

test('node Bingo and TicTacToe samples implement Entry Spot actor lifecycle flow', () => {
  const files = {
    bingoModule: readSample('Bingo.Ts', 'Server/Play/bingo-play-module.ts'),
    bingoEntry: readSample('Bingo.Ts', 'Server/Play/Infrastructure/ZLink/Spots/EntrySpot/bingo-entry-spot.ts'),
    bingoRoom: readSample('Bingo.Ts', 'Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo-room-spot.ts'),
    bingoAllocator: readSample('Bingo.Ts', 'Server/Matchmaking/bingo-match-reservation-store.ts'),
    bingoAllocate: readSample('Bingo.Ts', 'Server/Matchmaking/bingo-matchmaker.ts'),
    bingoApiMatch: readSample('Bingo.Ts', 'Server/Api/Handlers/match-bingo-handler.ts'),
    bingoActorMatch: readSample('Bingo.Ts', 'Server/Play/Infrastructure/ZLink/Spots/EntrySpot/Handlers/match-bingo-actor-handler.ts'),
    bingoActorLifecycle: readSample('Bingo.Ts', 'Server/Play/Infrastructure/ZLink/Actors/player-actor-lifecycle-handlers.ts'),
    ticTacToeModule: readSample('TicTacToe.Ts', 'Server/Play/tictactoe-play-module.ts'),
    ticTacToeEntry: readSample('TicTacToe.Ts', 'Server/Play/Infrastructure/ZLink/Spots/EntrySpot/play-entry-spot.ts'),
    ticTacToeGame: readSample('TicTacToe.Ts', 'Server/Play/Infrastructure/ZLink/Spots/TicTacToeGameSpot/tictactoe-game-spot.ts'),
    ticTacToeCreate: readSample('TicTacToe.Ts', 'Server/Api/Handlers/create-game-http-handler.ts'),
    ticTacToeSession: readSample('TicTacToe.Ts', 'Server/Play/Infrastructure/ZLink/Sessions/play-session.ts'),
    ticTacToeAuthenticate: readSample(
      'TicTacToe.Ts',
      'Server/Play/Infrastructure/ZLink/Sessions/Handlers/authenticate-play-session-handler.ts'
    ),
    ticTacToeActorJoin: readSample('TicTacToe.Ts', 'Server/Play/Infrastructure/ZLink/Spots/EntrySpot/Handlers/play-actor-join-game-handler.ts'),
    ticTacToeActorLeave: readSample('TicTacToe.Ts', 'Server/Play/Infrastructure/ZLink/Spots/TicTacToeGameSpot/Handlers/play-actor-leave-game-handler.ts')
  };
  const missing = [];
  const violations = [];
  for (const [name, content, text] of [
    ['Bingo module', files.bingoModule, '.addSpotFactory(SampleNames.roomSpotType, BingoRoomSpot,'],
    ['Bingo API match', files.bingoApiMatch, 'ZLINK_SPOT_OUTBOUND'],
    ['Bingo API match', files.bingoApiMatch, '.instanceSpot(SampleNames.matchmakerSpotType)'],
    ['Bingo allocate', files.bingoAllocate, 'ReserveBingoRoomHandler'],
    ['Bingo actor match', files.bingoActorMatch, '.joinSpot(\n        matched.roomId'],
    ['Bingo entry', files.bingoEntry, 'onCreateActor'],
    ['Bingo entry', files.bingoEntry, 'onJoinedActor'],
    ['Bingo entry', files.bingoEntry, 'destroyActor(actor'],
    ['Bingo room', files.bingoRoom, 'onActorJoin'],
    ['Bingo room', files.bingoRoom, 'onLeaveActor'],
    ['Bingo actor lifecycle', files.bingoActorLifecycle, 'spot.context.leaveActor(actor)'],
    ['TicTacToe module', files.ticTacToeModule, '.addSpotFactory(SampleNames.gameSpotType, TicTacToeGameSpot,'],
    ['TicTacToe create', files.ticTacToeCreate, '.create(SampleNames.gameSpotType)'],
    ['TicTacToe create', files.ticTacToeCreate, '.inMesh(SampleNames.playSpotNode)'],
    ['TicTacToe actor join', files.ticTacToeActorJoin, '.joinSpot(message.roomId, joinRequest)'],
    ['TicTacToe entry', files.ticTacToeEntry, 'onCreateActor'],
    ['TicTacToe entry', files.ticTacToeEntry, 'onJoinedActor'],
    ['TicTacToe entry', files.ticTacToeEntry, 'destroyActor(actor'],
    ['TicTacToe game', files.ticTacToeGame, 'onActorJoin'],
    ['TicTacToe game', files.ticTacToeGame, 'onLeaveActor'],
    ['TicTacToe actor leave', files.ticTacToeActorLeave, 'spot.context.leaveActor(actor)'],
    ['TicTacToe authentication', files.ticTacToeAuthenticate, 'context.actors.bindOrGet(actorRef)'],
    ['TicTacToe session', files.ticTacToeSession, 'await actor.relay(payload)']
  ]) {
    if (!content.includes(text)) {
      missing.push(`${name}:${text}`);
    }
  }
  for (const [name, content, pattern] of [
    ['Bingo allocator', files.bingoAllocator, /ZLINK_SPOT_MANAGER|\.getOrCreate\(|\.executeOnSpot|Infrastructure\/ZLink|RedisBingoMatchQueue/],
    ['Bingo entry', files.bingoEntry, /\.onActorJoin\s*\(/],
    ['TicTacToe entry', files.ticTacToeEntry, /cleanupFinishedRoom|\.onJoinedActor\s*\(/],
    ['TicTacToe session', files.ticTacToeSession, /TicTacToeGameCreator|cleanupFinishedRoom/]
  ]) {
    if (pattern.test(content)) {
      violations.push(name);
    }
  }

  assert.deepEqual(missing, []);
  assert.deepEqual(violations, []);
});

test('node Bingo stop observing request is owned by the observer room Spot', () => {
  const entry = readSample('Bingo.Ts', 'Server/Play/Infrastructure/ZLink/Spots/EntrySpot/bingo-entry-spot.ts');
  const room = readSample('Bingo.Ts', 'Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo-room-spot.ts');
  const handler = readSample('Bingo.Ts', 'Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/stop-observing-bingo-events-handler.ts');

  assert.match(handler, /zlinkSpotActorRequestHandler/);
  assert.match(handler, /spot:\s*\(\)\s*=>\s*BingoRoomSpot/);
  assert.match(handler, /actor:\s*\(\)\s*=>\s*PlayerActor/);
  assert.match(handler, /packetName:\s*PacketNames\.stopObservingBingoEventsReq/);
  assert.match(room, /verifyStopObserving\(/);
  assert.match(handler, /spot\.context\.leaveActor\(actor\)/);
  assert.doesNotMatch(room, /actorRequest\(PacketNames\.stopObservingBingoEventsReq/);
  assert.doesNotMatch(entry, /actorRequest\(PacketNames\.stopObservingBingoEventsReq/);
});

test('node client flow files use ClientScenario names', () => {
  const violations = [];
  for (const sample of requiredSamples) {
    const clientRoot = path.join(samplesRoot, sample, 'Client');
    for (const file of sampleSourceFiles(clientRoot)) {
      const relative = relativePath(path.join(samplesRoot, sample), file);
      const content = readSourceText(file);
      if (/client-app|self-check|TestScenario/.test(relative) || /ClientApp|TestScenario/.test(content)) {
        violations.push(`${sample}/${relative}`);
      }
    }
  }

  assert.deepEqual(violations, []);
});

test('node samples keep only the maintained canonical variants', () => {
  const entries = fs.readdirSync(samplesRoot, { withFileTypes: true })
    .filter((entry) => entry.isDirectory() && fs.existsSync(path.join(samplesRoot, entry.name, 'package.json')))
    .map((entry) => entry.name)
    .sort();

  assert.deepEqual(entries, [...maintainedSamples].sort());
  assert.equal(entries.some((entry) => /SessionGateway|Gateway|StreamingClient/.test(entry)), false);
});

test('node common-spec samples expose buildable scenario entrypoints', () => {
  const cases = [
    [
      'DeliveryDispatch.Ts',
      '@zlink-systems/sample-deliverydispatch-ts',
      'deliverydispatch-client-scenario.ts',
      'DeliveryDispatchClientScenario',
      'PASS DeliveryDispatch.Ts',
      [
        'Server/Dispatch/main.ts',
        'Server/Tracking/main.ts',
        'Server/Session/main.ts',
        'Server/CourierSession/main.ts',
        'Server/Courier/node1-main.ts',
        'Server/Courier/node2-main.ts'
      ]
    ],
    [
      'GameQuest.Ts',
      '@zlink-systems/sample-gamequest-ts',
      'gamequest-client-scenario.ts',
      'GameQuestClientScenario',
      'PASS GameQuest.Ts',
      [
        'Server/ApiA/main.ts',
        'Server/ApiB/main.ts',
        'Server/MissionA/main.ts',
        'Server/MissionB/main.ts'
      ]
    ],
    [
      'ShoppingMall.Ts',
      '@zlink-systems/sample-shoppingmall-ts',
      'shoppingmall-client-scenario.ts',
      'ShoppingMallClientScenario',
      'shoppingmall=completed',
      [
        'Server/ApiA/main.ts',
        'Server/ApiB/main.ts',
        'Server/WorkflowA/main.ts',
        'Server/WorkflowB/main.ts'
      ]
    ]
  ];
  const missing = [];

  for (const [sample, packageName, scenarioFile, scenarioName, passMarker, serverEntries] of cases) {
    const packageJson = readSourceText(path.join(samplesRoot, sample, 'package.json'));
    const tsconfig = readSourceText(path.join(samplesRoot, sample, 'tsconfig.json'));
    const client = readSourceText(path.join(samplesRoot, sample, 'Client', 'main.ts'));
    const scenario = readSourceText(path.join(
      samplesRoot,
      sample,
      'Client',
      scenarioFile
    ));
    const contracts = readSourceText(path.join(samplesRoot, sample, 'Shared', 'Contracts', 'messages.ts'));

    for (const [content, text] of [
      [packageJson, packageName],
      [packageJson, 'tsc -p tsconfig.json'],
      [tsconfig, '"outDir": "dist"'],
      [tsconfig, '"Server/**/*.ts"'],
      [client, scenarioName],
      [client, passMarker],
      [scenario, 'ensure('],
      [contracts, 'PacketNames']
    ]) {
      if (!content.includes(text)) {
        missing.push(`${sample}:${text}`);
      }
    }
    for (const serverEntry of serverEntries) {
      const entryPath = path.join(samplesRoot, sample, serverEntry);
      if (!fs.existsSync(entryPath)) {
        missing.push(`${sample}:${serverEntry}`);
      }
    }
  }

  assert.deepEqual(missing, []);
});

test('SupportChat uses managers for object creation and keeps API authentication on a channel', () => {
  const allocator = readSample(
    'SupportChat.Ts',
    'Server/Support/Application/ConversationAssignment/support-conversation-allocator.ts'
  );
  const assignment = readSample(
    'SupportChat.Ts',
    'Server/Support/Application/ConversationAssignment/agent-assignment-service.ts'
  );
  const apiHandler = readSourceText(
    path.join(samplesRoot, 'SupportChat.Ts', 'Server', 'Api', 'Handlers', 'open-conversation-handler.ts')
  );
  const apiModule = readSample('SupportChat.Ts', 'Server/Api/supportchat-api-module.ts');
  const supportModule = readSample('SupportChat.Ts', 'Server/Support/supportchat-support-module.ts');
  const sessionModule = readSample('SupportChat.Ts', 'Server/Session/supportchat-session-module.ts');

  assert.match(allocator, /new Conversation\(/);
  assert.doesNotMatch(allocator, /ZLink|requestToChannel|actors\.get/);
  assert.match(assignment, /assignNextAgent\(\)/);
  assert.doesNotMatch(assignment, /ZLink|requestToChannel|actors\.get/);

  assert.match(apiHandler, /ZLINK_SPOT_MANAGER/);
  assert.match(apiHandler, /\.create\(SampleNames\.conversationSpotType\)/);
  assert.match(apiHandler, /\.inMesh\(SampleNames\.meshName\)/);
  assert.doesNotMatch(apiHandler, /requestToChannel|supportChannel|nodeRid/);
  for (const module of [apiModule, supportModule, sessionModule]) {
    assert.equal((module.match(/\.addRouteMesh\(/g) ?? []).length, 1);
    assert.match(module, /\.addRouteMesh\(SampleNames\.conversationSpotMesh\)/);
  }
  assert.match(apiModule, /\.listen\(config\.apiChannelEndpoint\)[\s\S]*\.setRoutingIdPrefix\('support-api'\)/);
  assert.match(supportModule, /\.listen\(config\.supportSpotEndpoint\)\s*\.setRoutingIdPrefix\('support-owner'\)/);
  assert.match(sessionModule, /\.listen\(config\.sessionSpotEndpoint\)\s*\.setRoutingIdPrefix\('support-session'\)/);
  assert.match(apiModule, /addClientServerChannel\(SampleNames\.apiChannel\)[\s\S]*\.server\(\)[\s\S]*\.addHandlerGroup\('api'\)/);
  assert.match(supportModule, /addClientServerChannel\(SampleNames\.apiChannel\)\s*\.client\(\)/);
  assert.match(sessionModule, /addClientServerChannel\(SampleNames\.apiChannel\)\s*\.client\(\)/);
  assert.match(apiModule, /mesh\.objects\(\)\s*\.client\(\)/);
  assert.match(sessionModule, /mesh\.objects\(\)\s*\.client\(\)/);
  assert.doesNotMatch(supportModule, /supportChannel|ensureSupportUserActor|allocateConversation/);
});

test('DeliveryDispatch TypeScript sample uses framework channel topology', () => {
  const clientScenario = readSample('DeliveryDispatch.Ts', 'Client/deliverydispatch-client-scenario.ts');
  const dispatchMain = readSample('DeliveryDispatch.Ts', 'Server/Dispatch/main.ts');
  const dispatchCenterModule = readSample('DeliveryDispatch.Ts', 'Server/DispatchCenter/dispatch-center-module.ts');
  const courierModule = readSample('DeliveryDispatch.Ts', 'Server/Courier/courier-module.ts');
  const courierSessionModule = readSample('DeliveryDispatch.Ts', 'Server/CourierSession/courier-session-module.ts');
  const courierSession = readSample('DeliveryDispatch.Ts', 'Server/CourierSession/courier-session.ts');
  const customerSession = readSample('DeliveryDispatch.Ts', 'Server/Session/customer-session.ts');
  const names = readSample('DeliveryDispatch.Ts', 'Shared/Configuration/sample-names.ts');
  const trackingModule = readSample('DeliveryDispatch.Ts', 'Server/Tracking/tracking-module.ts');
  const sessionModule = readSample('DeliveryDispatch.Ts', 'Server/Session/session-module.ts');
  const dispatchWorker = readSample('DeliveryDispatch.Ts', 'Server/DispatchCenter/dispatch-worker.ts');
  const offerHandler = readSample('DeliveryDispatch.Ts', 'Server/Courier/offer-delivery-handler.ts');
  const messages = readSample('DeliveryDispatch.Ts', 'Shared/Contracts/messages.ts');
  const serverEntries = [
    'Server/Dispatch/main.ts',
    'Server/Tracking/main.ts',
    'Server/Session/main.ts',
    'Server/CourierSession/main.ts',
    'Server/Courier/node1-main.ts',
    'Server/Courier/node2-main.ts'
  ].map((file) => readSample('DeliveryDispatch.Ts', file)).join('\n');
  const runSample = readSourceText(path.join(samplesRoot, 'DeliveryDispatch.Ts', 'run_sample.sh'));
  const sampleRunner = readSample('DeliveryDispatch.Ts', 'Runner/sample-runner.mjs');

  assert.match(clientScenario, /BrowserHttpClient/);
  assert.match(clientScenario, /\.fetch<CreateDeliveryRes>\(\)/);
  assert.match(clientScenario, /\.fetch<ServerAssertionRes>\(\)/);
  assert.match(clientScenario, /customer\s*\.request\(subscribeDelivery/);
  assert.match(clientScenario, /waitForSequence<DeliveryStatusNotify>/);
  assert.match(dispatchMain, /startDispatchApi\(center, config/);
  assert.doesNotMatch(dispatchMain, /createDispatchApiModule|const api = await NestFactory/);
  for (const module of [dispatchCenterModule, courierModule, courierSessionModule, trackingModule, sessionModule]) {
    assert.equal((module.match(/\.addRouteMesh\(/g) ?? []).length, 1);
  }
  for (const module of [dispatchCenterModule, courierModule, courierSessionModule]) {
    assert.match(module, /\.addRouteMesh\(SampleNames\.courierMeshName\)/);
  }
  for (const module of [trackingModule, sessionModule]) {
    assert.match(module, /\.addRouteMesh\(SampleNames\.customerMeshName\)/);
  }
  assert.match(dispatchCenterModule, /addClientServerChannel\(SampleNames\.dispatchChannel\)[\s\S]*\.server\(\)/);
  assert.match(dispatchCenterModule, /addClientServerChannel\(SampleNames\.trackingChannel\)\s*\.client\(\)/);
  assert.match(courierModule, /addClientServerChannel\(SampleNames\.dispatchChannel\)\s*\.client\(\)/);
  assert.match(trackingModule, /addClientServerChannel\(SampleNames\.trackingChannel\)[\s\S]*\.server\(\)/);
  assert.match(dispatchCenterModule, /\.listen\(config\.dispatchSpotEndpoint\)/);
  assert.match(sessionModule, /\.addStreamNode\(SampleNames\.customerStreamNode\)/);
  assert.match(courierSession, /\.getOrCreate\(courierId, SampleNames\.courierActorType\)/);
  assert.match(courierSession, /bindOrGet\(actorRef\)/);
  assert.match(customerSession, /\.getOrCreate\(CustomerId, SampleNames\.customerActorType\)/);
  assert.match(names, /courierMeshName: 'deliverydispatch\.courier'/);
  assert.match(names, /customerMeshName: 'deliverydispatch\.customer'/);
  assert.match(serverEntries, /NestFactory\.createApplicationContext/);
  assert.match(messages, /class OfferDeliveryMsg/);
  assert.match(messages, /class OfferDeliveryResultMsg/);
  assert.doesNotMatch(messages, /\bOfferDeliveryReq\b|\bOfferDeliveryRes\b/);
  assert.match(messages, /class BindCourierSessionReq \{[\s\S]*?courierId: string/);
  assert.match(messages, /type BindCourierSessionRes = \{ courierId: string \}/);
  assert.doesNotMatch(messages, /sessionRoute|BindCourierReq|BindCourierRes/);
  assert.doesNotMatch(messages, /class CourierDecisionMsg \{[^}]*attempt/);
  assert.doesNotMatch(messages, /class OfferDeliveryNotify \{[^}]*attempt/);
  assert.match(messages, /occurredAtUnixMs: number/);
  assert.match(dispatchWorker, /offerDecisionTimeout/);
  assert.match(dispatchWorker, /sweepExpiredOffers/);
  assert.match(dispatchWorker, /current\.attempt !== result\.attempt/);
  assert.match(offerHandler, /@zlinkEntrySpotActorSendHandler\(\{[\s\S]*packetName: PacketNames\.offerDelivery[\s\S]*\}\)/);
  assert.match(dispatchWorker, /this\.actors\s*\.sendToActor\(/);
  assert.doesNotMatch(offerHandler, /class OfferDeliveryEntrySpotHandler/);
  assert.match(runSample, /Runner\/sample-runner\.mjs/);
  assert.match(sampleRunner, /dispatchEndpoint/);
  assert.match(sampleRunner, /sessionStreamEndpoint/);
  assert.match(sampleRunner, /'--config', configPath/);
  assert.doesNotMatch(clientScenario, /requestToChannel|SAMPLE_ENDPOINT|support::request_line/);
  assert.doesNotMatch(serverEntries, /--role|process\.env|courier-gateway/);
  assert.doesNotMatch(serverEntries, /SAMPLE_ENDPOINT/);
});

test('DeliveryDispatch starts the offer deadline after publishing its status', () => {
  const worker = readSample('DeliveryDispatch.Ts', 'Server/DispatchCenter/dispatch-worker.ts');
  const start = worker.indexOf('private async startOffer(');
  const end = worker.indexOf('private async applyResult(');
  assert.ok(start >= 0 && start < end);

  const startOffer = worker.slice(start, end);
  const actorLookup = startOffer.indexOf('const actor = await this.findOrEnsureActor(');
  const publishOffset = startOffer.slice(actorLookup).search(/await this\.publishStatus\(\s*deliveryStatusChanged\(/);
  const publish = publishOffset < 0 ? -1 : actorLookup + publishOffset;
  const deadline = startOffer.indexOf('deadline: Date.now() + SampleTimings.offerDecisionTimeout');
  const save = startOffer.indexOf('this.offers.save(offer);');
  const send = startOffer.search(/await this\.actors\s*\.sendToActor\(/);

  assert.ok(actorLookup >= 0 && actorLookup < publish && publish < deadline && deadline < save && save < send);
  assert.match(startOffer, /attempt === 1 \? 'Assigned' : 'Reassigned'/);
});

test('GameQuest TypeScript sample uses framework channel topology', () => {
  const clientScenario = readSample('GameQuest.Ts', 'Client/gamequest-client-scenario.ts');
  const clientMain = readSample('GameQuest.Ts', 'Client/main.ts');
  const apiModule = readSample('GameQuest.Ts', 'Server/GameApi/game-api-module.ts');
  const questModule = readSample('GameQuest.Ts', 'Server/QuestMission/gamequest-quest-module.ts');
  const apiServer = readSample('GameQuest.Ts', 'Server/GameApi/game-api-server.ts');
  const gameplayService = readSample('GameQuest.Ts', 'Server/GameApi/Application/gameplay-action-service.ts');
  const gameplayDomain = readSample('GameQuest.Ts', 'Server/GameApi/Domain/gameplay-domain.ts');
  const messageContracts = readSample('GameQuest.Ts', 'Shared/Contracts/messages.ts');
  const gameplayPublisher = readSample('GameQuest.Ts', 'Server/GameApi/Infrastructure/ZLink/gameplay-event-publisher.ts');
  const questProcessor = readSample('GameQuest.Ts', 'Server/QuestMission/Application/quest-event-processor.ts');
  const questDomain = readSample('GameQuest.Ts', 'Server/QuestMission/Domain/quest-domain.ts');
  const playerQuestProvisioner = readSample(
    'GameQuest.Ts',
    'Server/QuestMission/Infrastructure/ZLink/player-quest-spot-provisioner.ts'
  );
  const playerQuestSpot = readSample(
    'GameQuest.Ts',
    'Server/QuestMission/Infrastructure/ZLink/Spots/PlayerQuestSpot/player-quest-spot.ts'
  );
  const playerQuestSpotHandlers = readSample(
    'GameQuest.Ts',
    'Server/QuestMission/Infrastructure/ZLink/Spots/PlayerQuestSpot/player-quest-spot-handlers.ts'
  );
  const questStore = readSample('GameQuest.Ts', 'Server/Shared/Store/quest-progress-store.ts');
  const serverMain = readSample('GameQuest.Ts', 'Server/bootstrap.ts');
  const runSample = readSourceText(path.join(samplesRoot, 'GameQuest.Ts', 'run_sample.sh'));
  const runSamplePs1 = readSourceText(path.join(samplesRoot, 'GameQuest.Ts', 'run_sample.ps1'));
  const sampleRunner = readSample('GameQuest.Ts', 'Runner/sample-runner.mjs');

  assert.match(clientMain, /BrowserHttpClientFactory\.create\(config\.apiAHttpUrl\)/);
  assert.match(clientMain, /zlinkStreamConnectorFactory\.create/);
  assert.match(clientScenario, /apiAStream\s*\.request\(killMonsterReq/);
  assert.match(clientScenario, /apiBReconnectStream\s*\.request\(joinSessionReq\('player-alice'\)/);
  assert.match(clientScenario, /waitForStreamProjection\(\s*apiBReconnectStream,\s*'player-alice'/);
  assert.match(clientScenario, /apiAStream\s*\.request\(joinSessionReq/);
  assert.match(clientScenario, /waitFor<QuestCompletedNotify>/);
  assert.doesNotMatch(clientScenario, /requestToChannel|SampleNames\.questMissionRouteChannel|SAMPLE_ENDPOINT|support::request_line/);
  assert.equal((apiModule.match(/\.addRouteMesh\(/g) ?? []).length, 1);
  assert.equal((questModule.match(/\.addRouteMesh\(/g) ?? []).length, 1);
  assert.doesNotMatch(apiModule, /questMissionRouteChannel|\.channel\(/);
  assert.doesNotMatch(apiModule, /\.peerConnections\(\)/);
  assert.match(apiModule, /\.addStreamNode\(SampleNames\.playerStreamNode\)/);
  assert.match(apiServer, /http\.createServer/);
  assert.doesNotMatch(apiServer, /\/combat\/kill|\/quest\/progress/);
  assert.match(apiServer, /GameplayStateStore/);
  assert.match(apiServer, /GameQuestSelfCheckStore/);
  assert.match(gameplayService, /publishAndNotify/);
  assert.match(gameplayDomain, /monsterKilled/);
  assert.match(
    gameplayPublisher,
    /\.sendToSpot\(questMissionSpotId\(event\.playerId\), message\)[\s\S]*?\.instanceSpot\(SampleNames\.playerQuestSpotType\)[\s\S]*?\.inMesh\(SampleNames\.playerQuestSpotMesh\)/
  );
  assert.match(gameplayPublisher, /\.submit\(\)/);
  assert.match(apiModule, /zlinkFramework\(\)/);
  assert.match(apiModule, /\.listen\(config\[actorSpotEndpointKey\]\)[\s\S]*\.setRoutingIdPrefix\('gamequest-api'\)/);
  assert.match(questModule, /QuestEventProcessor/);
  assert.match(apiModule, /\.addRouteMesh\(SampleNames\.playerQuestSpotMesh\)/);
  assert.match(apiModule, /\.addEntrySpot\(GameQuestEntrySpot, SampleNames\.playerActorType\)/);
  assert.match(questModule, /\.addInstanceSpotFactory\(\s*SampleNames\.playerQuestSpotType,\s*PlayerQuestSpot,/);
  assert.doesNotMatch(questModule, /questMissionInstanceChannel|addHandlerGroup\('quest-owner'\)/);
  assert.doesNotMatch(questModule, /\.add(?:Send|Request)Handler\(/);
  assert.match(questDomain, /decide\(event: GameplayEventEnvelope/);
  assert.match(messageContracts, /class JoinSessionRes \{[\s\S]*?playerId: string[\s\S]*?activeQuests/);
  assert.match(messageContracts, /class GameplayMsg \{[\s\S]*?payload: GameplayEventPayload/);
  assert.match(messageContracts, /class ClosePlayerQuestMsg/);
  assert.match(messageContracts, /type StoredQuestEvent = \{[\s\S]*?type: string[\s\S]*?payload: Record<string, unknown>/);
  assert.doesNotMatch(messageContracts, /TextEncoder|TextDecoder|decodeGameplayPayload|payload: number\[\]/);
  assert.match(playerQuestProvisioner, /\.requestToSpot\(questMissionSpotId\(playerId\), request\)/);
  assert.match(playerQuestProvisioner, /\.instanceSpot\(SampleNames\.playerQuestSpotType\)/);
  assert.match(playerQuestSpotHandlers, /implements ZLinkSpotPacketHandler<\s*PlayerQuestSpot,\s*GameplayMsg\s*>/);
  assert.match(playerQuestSpotHandlers, /processor\.process\(\s*\{[\s\S]*?payload: message\.payload[\s\S]*?\},\s*aggregate\s*\)/);
  assert.match(playerQuestSpotHandlers, /processor\.rehydrate\(request\.playerId\)/);
  assert.match(playerQuestSpotHandlers, /processor\.syncProgress\(request, aggregate\)/);
  assert.match(playerQuestSpotHandlers, /store\.rebuildProjection\(\s*request\.playerId,\s*request\.questId,\s*this\.events\.read\(request\.playerId\)\s*\)/);
  assert.match(questProcessor, /syncProgress\(\s*request: SyncQuestProgressReq,\s*aggregate: PlayerQuestAggregate\s*\)/);
  assert.match(playerQuestProvisioner, /questMissionSpotId\(playerId\)/);
  assert.match(playerQuestProvisioner, /ZLINK_SPOT_OUTBOUND/);
  assert.match(playerQuestSpot, /private aggregate: PlayerQuestAggregate \| undefined/);
  assert.match(playerQuestSpot, /ensureAggregate\(load: \(\) => PlayerQuestAggregate\)/);
  assert.match(playerQuestSpotHandlers, /processor\.rehydrate\(message\.playerId\)/);
  assert.match(playerQuestSpotHandlers, /spot\.replaceAggregate\(result\.aggregate\)/);
  assert.match(questProcessor, /PlayerQuestAggregate\.from\(stored\)/);
  assert.match(questStore, /recorded: boolean/);
  assert.match(questDomain, /type: 'QuestProgressed'/);
  assert.match(questDomain, /type: 'QuestCompleted'/);
  assert.match(questDomain, /type: 'QuestRewardGranted'/);
  assert.doesNotMatch(questStore, /TextEncoder|TextDecoder|encodePayload/);
  assert.match(clientScenario, /closeOwner\.accepted/);
  assert.match(serverMain, /playerQuests\.deactivate\(playerId\)/);
  assert.match(questDomain, /class PlayerQuestAggregate/);
  assert.match(questDomain, /conditionDecision/);
  assert.match(questDomain, /orderedDecision/);
  assert.match(questDomain, /QuestReconciled/);
  assert.match(clientScenario, /enter-ruins-too-early/);
  assert.match(clientScenario, /bobReconcileCompleted/);
  assert.match(questStore, /class GameplayStateStore/);
  assert.match(questStore, /class QuestEventStore/);
  assert.match(questStore, /class QuestReadModelStore/);
  assert.match(gameplayDomain, /Collected item count must be a positive integer/);
  assert.match(clientScenario, /invalid-negative-count/);
  assert.match(questDomain, /QuestStatuses/);
  assert.match(serverMain, /NestFactory\.createApplicationContext/);
  assert.match(serverMain, /createGameApiModule\(role\)/);
  assert.match(serverMain, /GAMEQUEST_SAMPLE_CONFIG/);
  assert.match(runSample, /Runner\/sample-runner\.mjs/);
  assert.match(runSamplePs1, /Runner\/sample-runner\.mjs/);
  for (const text of ['mission-a', 'mission-b', 'api-a', 'api-b', 'apiAHttpUrl', 'apiBHttpUrl']) {
    assert.match(sampleRunner, new RegExp(text));
  }
  assert.doesNotMatch(sampleRunner, /grep[^\n]*(?:GameplayMsg|QuestCompletedNotify)/);
  assert.doesNotMatch(serverMain, /SAMPLE_ENDPOINT|process\.env|--role/);
});

test('ShoppingMall TypeScript sample uses framework channel topology', () => {
  const clientScenario = readSample('ShoppingMall.Ts', 'Client/shoppingmall-client-scenario.ts');
  const clientMain = readSample('ShoppingMall.Ts', 'Client/main.ts');
  const commerceApiModule = readSample('ShoppingMall.Ts', 'Server/CommerceApi/commerce-api-module.ts');
  const commerceApiServer = readSample('ShoppingMall.Ts', 'Server/CommerceApi/commerce-api-server.ts');
  const startOrderUseCase = readSample(
    'ShoppingMall.Ts',
    'Server/CommerceApi/Application/start-order-use-case.ts'
  );
  const workflowRouter = readSample(
    'ShoppingMall.Ts',
    'Server/CommerceApi/Infrastructure/ZLink/zlink-order-workflow-router.ts'
  );
  const messageContracts = readSample('ShoppingMall.Ts', 'Shared/Contracts/messages.ts');
  const workflowService = readSample(
    'ShoppingMall.Ts',
    'Server/OrderWorkflow/Application/OrderWorkflow/order-workflow-service.ts'
  );
  const orderDomain = readSample(
    'ShoppingMall.Ts',
    'Server/OrderWorkflow/Domain/ShoppingMall/order-domain.ts'
  );
  const orderWorkflowSpot = readSample(
    'ShoppingMall.Ts',
    'Server/OrderWorkflow/Infrastructure/ZLink/Spots/OrderWorkflowSpot/order-workflow-spot.ts'
  );
  const startOrderSpotHandler = readSample(
    'ShoppingMall.Ts',
    'Server/OrderWorkflow/Infrastructure/ZLink/Spots/OrderWorkflowSpot/Handlers/start-order-workflow-handler.ts'
  );
  const orderEvents = readSample('ShoppingMall.Ts', 'Server/Shared/Domain/order-events.ts');
  const decimalAmount = readSample('ShoppingMall.Ts', 'Shared/Contracts/decimal-amount.ts');
  const workflowModule = readSample('ShoppingMall.Ts', 'Server/OrderWorkflow/shoppingmall-workflow-module.ts');
  const orderStore = readSample('ShoppingMall.Ts', 'Server/Shared/Store/order-store.ts');
  const serverMain = readSample('ShoppingMall.Ts', 'Server/bootstrap.ts');
  const runSample = readSourceText(path.join(samplesRoot, 'ShoppingMall.Ts', 'run_sample.sh'));
  const runSamplePs1 = readSourceText(path.join(samplesRoot, 'ShoppingMall.Ts', 'run_sample.ps1'));
  const sampleRunner = readSample('ShoppingMall.Ts', 'Runner/sample-runner.mjs');

  assert.match(clientMain, /ZLinkHttpClient\.create\(config\.apiAHttpUrl\)/);
  assert.match(clientMain, /ZLinkHttpClient\.create\(config\.apiBHttpUrl\)/);
  assert.match(clientScenario, /\.post\('\/orders\/start'\)/);
  assert.match(clientScenario, /\.get\(`\/orders\/\$\{encodeURIComponent\(orderId\)\}`\)/);
  assert.match(clientMain, /shoppingmall=completed/);
  assert.match(sampleRunner, /'\/self-check\/assert'/);
  assert.doesNotMatch(clientScenario, /requestToChannel|SampleNames\.orderWorkflowRouteChannel|SAMPLE_ENDPOINT|support::request_line/);
  assert.match(commerceApiModule, /zlinkFramework\(\)/);
  assert.match(commerceApiModule, /\.addRouteMesh\(SampleNames\.orderWorkflowSpotMesh\)/);
  assert.match(commerceApiModule, /\.listen\('tcp:\/\/127\.0\.0\.1:0'\)/);
  assert.equal((commerceApiModule.match(/\.addRouteMesh\(/g) ?? []).length, 1);
  for (const file of sampleSourceFiles(path.join(samplesRoot, 'ShoppingMall.Ts', 'Server', 'CommerceApi'))) {
    assert.doesNotMatch(readSourceText(file), /OrderWorkflow\//);
  }
  assert.match(commerceApiServer, /http\.createServer/);
  assert.match(commerceApiServer, /\/orders\/start/);
  assert.match(commerceApiServer, /StartOrderUseCase/);
  assert.match(startOrderUseCase, /store\.reserveOrder\(request\)/);
  assert.doesNotMatch(startOrderUseCase, /PacketNames|\.packetName\(/);
  assert.match(workflowRouter, /private async request<TResponse>/);
  assert.match(workflowRouter, /start\(request: StartOrderWorkflowReq\)/);
  assert.doesNotMatch(workflowRouter, /\.packetName\(/);
  assert.match(messageContracts, /@ZLinkPacket\(PacketNames\.startOrderWorkflowReq\)/);
  assert.match(messageContracts, /class StartOrderWorkflowReq[\s\S]*?sourceCommandId: string/);
  assert.match(messageContracts, /readonly amount: DecimalWireNumber/);
  assert.match(messageContracts, /DecimalAmount\.fromWire\(amount\)\s*\.toWireNumber\(\)/);
  assert.doesNotMatch(decimalAmount, /toJSON\s*\(/);
  assert.match(messageContracts, /interface StartOrderRes \{[\s\S]*?state: OrderState/);
  assert.match(messageContracts, /class ContinueOrderWorkflowReq[\s\S]*?sourceCommandId: string/);
  assert.match(messageContracts, /class RebuildOrderProjectionReq[\s\S]*?sourceCommandId: string/);
  assert.doesNotMatch(messageContracts, /PrepareInventory|VerifyExpectedVersion/);
  assert.match(
    workflowRouter,
    /requestToSpot\(orderId, payload\)[\s\S]*?\.instanceSpot\(SampleNames\.orderWorkflowSpotType\)[\s\S]*?\.inMesh\(SampleNames\.orderWorkflowSpotMesh\)/
  );
  assert.match(workflowModule, /zlinkFramework\(\)/);
  assert.equal((workflowModule.match(/\.addRouteMesh\(/g) ?? []).length, 1);
  assert.doesNotMatch(workflowModule, /workflowChannelEndpointForRole/);
  assert.match(workflowModule, /\.addRouteMesh\(SampleNames\.orderWorkflowSpotMesh\)/);
  assert.match(workflowModule, /\.addInstanceSpotFactory\(\s*SampleNames\.orderWorkflowSpotType,\s*OrderWorkflowSpot,/);
  assert.match(workflowModule, /OrderWorkflowService/);
  assert.doesNotMatch(workflowModule, /orderWorkflowChannel|addHandlerGroup\('workflow'\)/);
  assert.match(orderWorkflowSpot, /class OrderWorkflowSpot implements ZLinkInstanceSpot/);
  assert.match(startOrderSpotHandler, /ZLinkSpotRequestHandler<\s*OrderWorkflowSpot/);
  assert.doesNotMatch(orderWorkflowSpot, /context\.handlers\.add/);
  assert.match(startOrderSpotHandler, /@zlinkSpotPacketHandler\(\{ spot: \(\) => OrderWorkflowSpot/);
  assert.match(workflowService, /start\(request: StartOrderWorkflowReq/);
  assert.match(workflowService, /continue\(\s*request: \{ orderId: string \}/);
  assert.match(orderDomain, /class OrderAggregate/);
  assert.match(orderEvents, /interface StoredOrderEvent/);
  assert.match(orderEvents, /payload: readonly number\[\]/);
  assert.match(orderStore, /constructor\(workDir: string\)/);
  assert.match(orderStore, /class ExpectedVersionConflict/);
  assert.match(orderStore, /interrupted after inventory effect/);
  assert.match(orderStore, /overlap writer rejected/);
  assert.match(orderStore, /payload: \[\.\.\.Buffer\.from/);
  assert.match(serverMain, /NestFactory\.createApplicationContext/);
  assert.match(serverMain, /SampleNames\.workflowA/);
  assert.match(serverMain, /SampleNames\.apiB/);
  assert.match(runSample, /Runner\/sample-runner\.mjs/);
  assert.match(runSamplePs1, /Runner\/sample-runner\.mjs/);
  for (const text of ['workflow-a', 'workflow-b', 'api-a', 'api-b', 'apiAHttpUrl', 'apiBHttpUrl']) {
    assert.match(sampleRunner, new RegExp(text));
  }
  assert.doesNotMatch(commerceApiModule, /traceLogFile|traceLabel/);
  assert.doesNotMatch(workflowModule, /traceLogFile|traceLabel/);
  assert.match(sampleRunner, /logDir: ctx\.logDir/);
  assert.doesNotMatch(serverMain, /SAMPLE_ENDPOINT|process\.env|--role/);
});

test('common-spec TypeScript clients do not import server modules', () => {
  const violations = [];
  for (const sample of ['DeliveryDispatch.Ts', 'GameQuest.Ts', 'ShoppingMall.Ts']) {
    for (const file of sampleSourceFiles(path.join(samplesRoot, sample, 'Client'))) {
      const content = readSourceText(file);
      if (/from ['"]\.\.\/Server\//.test(content)) {
        violations.push(relativePath(samplesRoot, file));
      }
    }
  }

  assert.deepEqual(violations, []);
});

test('node samples use only framework and connector public APIs', () => {
  const violations = [];
  for (const file of sampleSourceFiles(samplesRoot)) {
    const content = readSourceText(file);
    if (/bindings\/node|runtime\/native|src\/zlink\/runtime|packages\/[^/]+\/src/.test(content)) {
      violations.push(relativePath(workspaceRoot, file));
    }
  }

  assert.deepEqual(violations, []);
});

test('node framework samples exercise the real NestJS application context', () => {
  const missing = [];
  for (const sample of ['TicTacToe.Ts', 'Bingo.Ts']) {
    const usesNestModule = sampleSourceFiles(path.join(samplesRoot, sample))
      .some((file) => {
        const content = readSourceText(file);
        return content.includes('@zlink-systems/nestjs')
          || content.includes('packages/nestjs/dist');
      });
    if (!usesNestModule) {
      missing.push(sample);
    }
  }

  const hiddenServerRuntime = [];
  for (const file of sampleSourceFiles(samplesRoot)) {
    const relative = relativePath(samplesRoot, file);
    if (relative.startsWith('shared/') || relative.includes('/dist/')) {
      continue;
    }
    const content = readSourceText(file);
    if (/startChannelServer|startRouteServer|createZLinkNestRuntime|nestjs-provider-runtime/.test(content)) {
      hiddenServerRuntime.push(relative);
    }
  }

  const serverRoles = [
    ['TicTacToe.Ts/Server/Api/main.ts', 'TicTacToe.Ts/Server/Api/tictactoe-api-module.ts', 'createTicTacToeApiModule'],
    ['TicTacToe.Ts/Server/Play/main.ts', 'TicTacToe.Ts/Server/Play/tictactoe-play-module.ts', 'createTicTacToePlayModule'],
    ['Bingo.Ts/Server/Api/main.ts', 'Bingo.Ts/Server/Api/bingo-api-module.ts', 'createBingoApiModule'],
    ['Bingo.Ts/Server/Play/main.ts', 'Bingo.Ts/Server/Play/bingo-play-module.ts', 'createBingoPlayModule'],
    ['Bingo.Ts/Server/Session/main.ts', 'Bingo.Ts/Server/Session/bingo-session-module.ts', 'createBingoSessionModule']
  ];
  for (const [mainRelative, moduleRelative, factoryName] of serverRoles) {
    const main = readSourceText(path.join(samplesRoot, mainRelative));
    const module = readSourceText(path.join(samplesRoot, moduleRelative));
    if (!main.includes(factoryName)) {
      missing.push(`${mainRelative}:${factoryName}`);
    }
    if (!main.includes('NestFactory.createApplicationContext')) {
      missing.push(`${mainRelative}:NestFactory.createApplicationContext`);
    }
    for (const text of ['providers: [', "require('@nestjs/common')", 'ZLinkModule.forRoot']) {
      if (main.includes(text)) {
        hiddenServerRuntime.push(`${mainRelative}:${text}`);
      }
    }
    if (
      !module.includes("require('@nestjs/common')")
      && !module.includes("from '@nestjs/common'")
      && !module.includes('zlinkModule')
    ) {
      missing.push(`${moduleRelative}:@nestjs/common`);
    }
    if (!module.includes('ZLinkModule.forRoot')) {
      missing.push(`${moduleRelative}:ZLinkModule.forRoot`);
    }
    if (
      !moduleRelative.includes('/Registry/')
      && !/providers:\s*(?:\[|zlinkDiscoverProviders)/.test(module)
      && !module.includes('providerDiscovery')
      && !module.includes('zlinkModule(__dirname')
    ) {
      missing.push(`${moduleRelative}:providers`);
    }
  }

  assert.deepEqual(missing, []);
  assert.deepEqual(hiddenServerRuntime, []);
});

test('TicTacToe TypeScript sample builds and exposes basic TypeScript roles', () => {
  const packageJson = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'package.json'));
  const tsconfig = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'tsconfig.json'));
  const client = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Client', 'main.ts'));
  const api = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Api', 'main.ts'));
  const play = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Play', 'main.ts'));
  //  The aggregate runner this test also read is gone (#405, e106104ffe). That TicTacToe.Ts
  //  owns run_sample.sh and run_sample.ps1 is asserted by the first test in this file, and
  //  that the npm sample gate spawns them by the two sample-gate tests below.
  const required = [
    [packageJson, '@zlink-systems/sample-tictactoe-ts'],
    [packageJson, 'tsc -p tsconfig.json'],
    [tsconfig, '"outDir": "dist"'],
    [tsconfig, '"Server/**/*.ts"'],
    [client, 'loadSampleConfig'],
    [client, 'PASS TicTacToe.Ts'],
    [api, 'TicTacToeApiModule'],
    [play, 'TicTacToePlayModule']
  ];
  const missing = required
    .filter(([content, text]) => !content.includes(text))
    .map(([, text]) => text);
  const violations = [];
  for (const file of sampleSourceFiles(path.join(samplesRoot, 'TicTacToe.Ts'))) {
    if (!file.endsWith('.ts')) {
      continue;
    }
    const content = readSourceText(file);
    if (/require\(['"][^'"]*samples\/TicTacToe\/|from ['"][^'"]*samples\/TicTacToe\//.test(content)) {
      violations.push(`${relativePath(samplesRoot, file)} references the JavaScript TicTacToe sample`);
    }
    if (content.includes('@ts-nocheck')) {
      violations.push(`${relativePath(samplesRoot, file)} disables TypeScript checking`);
    }
  }

  assert.deepEqual(missing, []);
  assert.deepEqual(violations, []);
});

test('TicTacToe TypeScript sample implements the common game state contract', () => {
  const client = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Client', 'tictactoe-client-scenario.ts'));
  const board = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Play', 'Domain', 'TicTacToe', 'tictactoe-board.ts'));
  const match = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Play', 'Domain', 'TicTacToe', 'tictactoe-match.ts'));
  const joinHandler = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Play', 'Infrastructure', 'ZLink', 'Spots', 'EntrySpot', 'Handlers', 'play-actor-join-game-handler.ts'));
  const moveHandler = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Play', 'Infrastructure', 'ZLink', 'Spots', 'TicTacToeGameSpot', 'Handlers', 'play-actor-place-mark-handler.ts'));
  const gameSpot = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Play', 'Infrastructure', 'ZLink', 'Spots', 'TicTacToeGameSpot', 'tictactoe-game-spot.ts'));
  const playActor = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Play', 'Infrastructure', 'ZLink', 'Actors', 'play-actor.ts'));
  const playSession = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Play', 'Infrastructure', 'ZLink', 'Sessions', 'play-session.ts'));
  const authenticateHandler = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Play', 'Infrastructure', 'ZLink', 'Sessions', 'Handlers', 'authenticate-play-session-handler.ts'));
  const required = [
    [board, 'class TicTacToeBoard'],
    [match, 'class TicTacToeMatch'],
    [match, 'this.status = GameStatus.InProgress'],
    [match, 'this.status = GameStatus.Won'],
    [match, 'this.status = GameStatus.TurnTimedOut'],
    [joinHandler, '.joinSpot(message.roomId, joinRequest)'],
    [moveHandler, 'spot.placeMark(actor.actorId, request.cell)'],
    [gameSpot, 'gameStateNotify(state)'],
    [playActor, 'this.context.boundSession'],
    [authenticateHandler, 'context.actors.bindOrGet(actorRef)'],
    [client, 'payload.state.status === GameStatus.InProgress'],
    [client, 'stateOf(client1FinalMove).status === GameStatus.Won']
  ];
  const missing = required
    .filter(([content, text]) => !content.includes(text))
    .map(([, text]) => text);
  const violations = [];
  for (const [content, text] of [
    [match, "this.status = 'Running'"],
    [match, "this.status = 'Finished'"],
    [client, "status === 'Running'"],
    [client, "status, 'Finished'"],
    [gameSpot, 'bindGameActions('],
    [gameSpot, 'Map<string, PlaySpotActor>']
  ]) {
    if (content.includes(text)) {
      violations.push(text);
    }
  }

  assert.deepEqual(missing, []);
  assert.deepEqual(violations, []);
});

test('Bingo TypeScript sample builds and exposes separated TypeScript roles', () => {
  const packageJson = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'package.json'));
  const tsconfig = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'tsconfig.json'));
  const client = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Client', 'main.ts'));
  const api = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Api', 'main.ts'));
  const session = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Session', 'main.ts'));
  const play = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Play', 'main.ts'));
  const required = [
    [packageJson, '@zlink-systems/sample-bingo-ts'],
    [packageJson, 'tsc -p tsconfig.json'],
    [tsconfig, '"outDir": "dist"'],
    [tsconfig, '"Server/**/*.ts"'],
    [client, "from './bingo-client-scenario'"],
    [client, 'loadSampleConfig'],
    [client, 'bingo=completed'],
    [api, 'async function bootstrap'],
    [session, 'async function bootstrap'],
    [play, 'async function bootstrap']
  ];
  const missing = required
    .filter(([content, text]) => !content.includes(text))
    .map(([, text]) => text);
  const violations = [];
  for (const file of sampleSourceFiles(path.join(samplesRoot, 'Bingo.Ts'))) {
    if (!file.endsWith('.ts')) {
      continue;
    }
    const content = readSourceText(file);
    if (/require\(['"][^'"]*samples\/Bingo\/|from ['"][^'"]*samples\/Bingo\//.test(content)) {
      violations.push(`${relativePath(samplesRoot, file)} references the JavaScript Bingo sample`);
    }
    if (content.includes('@ts-nocheck')) {
      violations.push(`${relativePath(samplesRoot, file)} disables TypeScript checking`);
    }
  }

  assert.deepEqual(missing, []);
  assert.deepEqual(violations, []);
});

test('Bingo TypeScript sample uses channel peers and location store registration where supported', () => {
  const api = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Api', 'main.ts'));
  const apiModule = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Api', 'bingo-api-module.ts'));
  const play = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Play', 'main.ts'));
  const playModule = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Play', 'bingo-play-module.ts'));
  const session = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Session', 'main.ts'));
  const sessionModule = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Session', 'bingo-session-module.ts'));
  const locationStore = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Configuration', 'location-store.ts'));
  const required = [
    [locationStore, 'ZLinkEtcdLocationStore'],
    [locationStore, 'locationEndpoint'],
    [locationStore, 'locationNamespace'],
    [apiModule, '.addLocationStore(createBingoLocationStore(config))'],
    [apiModule, 'bingoLocationOptions(builder.configureLocations())'],
    [apiModule, '.addRouteMesh(SampleNames.playMeshName'],
    [apiModule, '.addRouteMesh(SampleNames.matchmakingMeshName'],
    [apiModule, '.listen(config.apiEndpoint)'],
    [playModule, '.addLocationStore(createBingoLocationStore(config))'],
    [playModule, 'bingoLocationOptions(builder.configureLocations())'],
    [playModule, '.addRouteMesh(SampleNames.roomSpotNode'],
    [playModule, '.listen(config.playSpotEndpoint)'],
    [sessionModule, '.addLocationStore(createBingoLocationStore(endpoints))'],
    [sessionModule, 'bingoLocationOptions(builder.configureLocations())']
  ];
  const missing = required
    .filter(([content, text]) => !content.includes(text))
    .map(([, text]) => text);
  const violations = [];
  for (const [content, text] of [
    [api, 'createRegistryClient'],
    [play, 'createRegistryClient'],
    [session, 'createRegistryClient'],
    [api, 'registry.resolve'],
    [play, 'registry.register'],
    [session, 'registry.resolve'],
    [apiModule, '.useDiscovery()'],
    [apiModule, '.addRegistryEndpoint('],
    [playModule, '.useDiscovery()'],
    [playModule, '.addRegistryEndpoint('],
    [sessionModule, '.useDiscovery()'],
    [sessionModule, '.addRegistryEndpoint('],
    [session, 'process.env.BINGO_API_ENDPOINT'],
    [session, 'process.env.BINGO_PLAY_ENDPOINT'],
    [api, 'process.env.BINGO_PLAY_ENDPOINT']
  ]) {
    if (content.includes(text)) {
      violations.push(text);
    }
  }

  assert.deepEqual(missing, []);
  assert.deepEqual(violations, []);
  assert.equal((apiModule.match(/\.addRouteMesh\(/g) ?? []).length, 2);
  assert.equal((playModule.match(/\.addRouteMesh\(/g) ?? []).length, 1);
  assert.equal((sessionModule.match(/\.addRouteMesh\(/g) ?? []).length, 1);
});

test('Bingo TypeScript sample publishes drawn number before finished notify', () => {
  const roomSpot = readSourceText(path.join(
    samplesRoot,
    'Bingo.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Spots',
    'BingoRoomSpot',
    'bingo-room-spot.ts'
  ));
  const drawIndex = roomSpot.indexOf('new BingoNumberDrawnNotify(');
  const finishedBranchIndex = roomSpot.indexOf('if (drawn.finished)');
  const endedIndex = roomSpot.indexOf('new BingoGameEndedNotify(');

  assert.equal(drawIndex > 0, true);
  assert.equal(finishedBranchIndex > drawIndex, true);
  assert.equal(endedIndex > finishedBranchIndex, true);
});

test('node topology samples run server roles as separate processes over TCP route endpoints', () => {
  const cases = [
    {
      sample: 'TicTacToe.Ts',
      serverEntries: ['Server/Api/main.ts', 'Server/Play/main.ts'],
      processes: ['dist/Server/Api/main.js', 'dist/Server/Play/main.js']
    },
    {
      sample: 'Bingo.Ts',
      serverEntries: ['Server/Api/main.ts', 'Server/Play/main.ts', 'Server/Session/main.ts'],
      processes: ['dist/Server/Api/main.js', 'dist/Server/Play/main.js', 'dist/Server/Session/main.js']
    }
  ];
  for (const { sample, serverEntries, processes } of cases) {
    const runSample = readSourceText(path.join(samplesRoot, sample, 'Runner', 'sample-runner.mjs'));
    for (const serverRelative of serverEntries) {
      const serverContent = readSourceText(path.join(samplesRoot, sample, serverRelative));
      assert.match(serverContent, /SAMPLE_CONFIG|forRootFactory|create[A-Za-z]+Module/);
    }
    for (const processEntry of processes) {
      assert.equal(runSample.includes(processEntry), true, `${sample} runner must start ${processEntry}`);
    }
    assert.match(runSample, /tcp:\/\/127\.0\.0\.1:\$\{await ctx\.port\(\)\}/);
    assert.match(runSample, /writeConfig\(/);
    assert.match(runSample, /'--config'/);
    assert.match(runSample, /ctx\.start\(/);
  }
});

test('node topology samples do not use stdin command protocol as messaging', () => {
  const violations = [];
  for (const file of sampleSourceFiles(samplesRoot)) {
    const content = readSourceText(file);
    if (/runRoleServer|startRoleProcess|withRoleProcess|command ===|stdin\.write/.test(content)) {
      violations.push(relativePath(samplesRoot, file));
    }
  }

  assert.deepEqual(violations, []);
});

test('node samples do not hide readiness with sleeps or pre-ready pings', () => {
  const violations = [];
  const allowedTimingFiles = new Set([
    'samples/run-sample.mjs',
    'samples/Bingo.Ts/run_sample.ps1',
    'samples/Bingo.Ts/run_sample.sh',
    'samples/DeliveryDispatch.Ts/Client/deliverydispatch-client-scenario.ts',
    'samples/DeliveryDispatch.Ts/Runner/sample-runner.mjs',
    'samples/DeliveryDispatch.Ts/Server/DispatchCenter/dispatch-worker.ts',
    'samples/GameQuest.Ts/Client/gamequest-client-scenario.ts',
    'samples/GameQuest.Ts/Runner/sample-runner.mjs',
    'samples/GameQuest.Ts/Server/GameApi/gamequest-session.ts',
    'samples/GameQuest.Ts/Server/GameApi/Infrastructure/ZLink/gameplay-event-publisher.ts',
    'samples/SupportChat.Ts/Client/supportchat-client-scenario.ts',
    'samples/SupportChat.Ts/Runner/sample-runner.mjs',
    'samples/SupportChat.Ts/Server/Probe/main.ts',
    'samples/SupportChat.Ts/Server/Support/notification-delivery-log.ts',
    'samples/SupportChat.Ts/Server/runtime-support.ts',
    'samples/ShoppingMall.Ts/Client/shoppingmall-client-scenario.ts',
    'samples/ShoppingMall.Ts/Runner/sample-runner.mjs',
    'samples/ShoppingMall.Ts/Server/bootstrap.ts',
    'samples/ShoppingMall.Ts/Server/CommerceApi/Infrastructure/ZLink/zlink-order-workflow-router.ts',
    'samples/ZoneWorld/Client/main.ts'
  ]);
  for (const file of sampleSourceFiles(samplesRoot)) {
    if (allowedTimingFiles.has(relativePath(workspaceRoot, file))
      || file.includes(`${path.sep}scripts${path.sep}`)) {
      continue;
    }
    const content = readSourceText(file);
    if (/\bsleep\s*\(|setTimeout\s*\(|beforeReady/.test(content)) {
      violations.push(relativePath(workspaceRoot, file));
    }
  }

  assert.deepEqual(violations, []);
});

test('node sample gate invokes only the selected samples, in order, one runner per invocation', () => {
  //  The aggregate samples/run_samples.sh that used to hold this loop is gone (#405,
  //  e106104ffe). scripts/run-samples-gate.js took over selection and ordering, so the
  //  same three facts are asserted against what it actually spawns.
  const selection = ['ZoneWorld', 'Bingo.Ts'];
  const invocations = sampleGateInvocations(selection);
  assert.deepEqual(
    invocations,
    selection.map((sample) => ({
      command: 'bash',
      args: [path.join(samplesRoot, sample, 'run_sample.sh')]
    }))
  );

  const unknown = childProcess.spawnSync(
    process.execPath,
    [path.join(workspaceRoot, 'scripts', 'run-samples-gate.js'), '--dry-run', 'NotASample'],
    { cwd: workspaceRoot, encoding: 'utf8', env: { ...process.env, ZLINK_TEST_PLATFORM: 'linux' } }
  );
  assert.notEqual(unknown.status, 0, unknown.stdout);
  assert.match(unknown.stderr, /Unknown Node sample 'NotASample'\./);

  const gate = readSourceText(path.join(workspaceRoot, 'scripts', 'run-samples-gate.js'));
  assert.doesNotMatch(gate, /node --test|retry|sleep\(|chmod/);
});

test('node client samples wait for push packets through stream connector helpers', () => {
  const bingoApp = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Client', 'bingo-client-scenario.ts'));
  const ticTacToeClient = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Client', 'tictactoe-client-scenario.ts'));
  const missing = [];
  const violations = [];
  for (const [name, content] of [
    ['Bingo.Ts/Client/bingo-client-scenario.ts', bingoApp],
    ['TicTacToe.Ts/Client/tictactoe-client-scenario.ts', ticTacToeClient]
  ]) {
    if (!/\.waitFor(?:<|\()/.test(content)) {
      missing.push(`${name}:.waitFor(`);
    }
    if (!/\.waitFor(?:<|\()[\s\S]*?\.submit\(/.test(content)) {
      missing.push(`${name}:.waitFor(...).submit(`);
    }
  }
  for (const [name, content] of [
    ['Bingo.Ts/Client/bingo-client-scenario.ts', bingoApp],
    ['TicTacToe.Ts/Client/tictactoe-client-scenario.ts', ticTacToeClient]
  ]) {
    if (/waitForJson|waitForNotify|async function waitFor\s*\(|\.waitFor(?:<[^>]+>)?\([^)]*,/.test(content)) {
      violations.push(name);
    }
    if (/\.on<[^>]+>\(/.test(content)) {
      violations.push(`${name}:.on`);
    }
  }

  assert.deepEqual(missing, []);
  assert.deepEqual(violations, []);
});

test('node client scenarios follow the common sample document order', () => {
  const bingoApp = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Client', 'bingo-client-scenario.ts'));
  const ticTacToeClient = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Client', 'tictactoe-client-scenario.ts'));

  assertOrdered('Bingo.Ts/Client/bingo-client-scenario.ts', bingoApp, [
    "1. Clients connect only to Session streams, authenticate",
    'client1\n      .request(new AuthenticateReq({ accessToken: BingoSamplePlayers.player1 }))',
    'client2\n      .request(new AuthenticateReq({ accessToken: BingoSamplePlayers.player2 }))',
    '2. player-1 matches first',
    'const [client1MatchRes] = await Promise.all([',
    "client1\n        .request(new MatchBingoReq({ mode: 'two-player' }))",
    'client1.expectNone<PlayerJoinedNotify>',
    'client1MatchRes.roomId.length > 0',
    '4-6. player-2 joins the same room',
    'client1, PacketNames.playerJoinedNotify, PlayerJoinedNotify, signal',
    'client1, PacketNames.gameStartedNotify, BingoGameStartedNotify, signal)',
    'client2, PacketNames.gameStartedNotify, BingoGameStartedNotify, signal)',
    'const [client2MatchRes] = await Promise.all([',
    "client2\n        .request(new MatchBingoReq({ mode: 'two-player' }))",
    'client2.expectNone<PlayerJoinedNotify>',
    '7. Both clients submit deterministic cards',
    '.request(\n        new SubmitBingoCardReq',
    '.request(\n        new SubmitBingoCardReq',
    'stateOf(client1Card).players.length === 2',
    '8. Number drawing is server-driven',
    'requireSameDraw(client1Draw.payload, client2Draw.payload, drawTask.drawSeq)',
    '9. Both clients receive the final finished state',
    'client1EndedTask',
    'ended.status === BingoRoomStatus.Finished',
    'const wait = client.waitFor(packetName);'
  ]);

  assertOrdered('TicTacToe.Ts/Client/tictactoe-client-scenario.ts', ticTacToeClient, [
    '1. Create the room through API',
    ".body(createGameHttpReq('match-ready'))",
    'game.roomId.length > 0',
    'const hostPlayEndpoint = game.playEndpoints[0]',
    'createPlayerClient(hostPlayEndpoint',
    'createPlayerClient(observerPlayEndpoint',
    '2. Host, guest, and observer connect directly',
    "client1\n        .request(authenticateReq('player-x'))",
    "client2\n        .request(authenticateReq('player-o'))",
    '3. Host joins by explicit RoomId',
    'const client1JoinedState = client1',
    '.waitFor<JoinGameNotify>(PacketNames.joinGameNotify)',
    '.send(new JoinGameMsg(game.roomId))',
    '.packetName(PacketNames.joinGameMsg)',
    'client1State.payload.state.xActorId === client1Auth.player.actorId',
    'client1SawClient2Join',
    '4-6. Guest joins by the same RoomId',
    'const client2JoinedState = client2',
    '.waitFor<JoinGameNotify>(PacketNames.joinGameNotify)',
    '.send(new JoinGameMsg(game.roomId))',
    '.packetName(PacketNames.joinGameMsg)',
    'client2State.payload.state.oActorId === client2Auth.player.actorId',
    'client1Running.payload.state.nextTurn === GameMarks.x',
    '7. Each move response is matched with the opponent notify',
    'client1\n        .request(placeMarkStreamReq(0))',
    "stateOf(client1Move1).board === 'X........'",
    '8. The final host move wins',
    'client1\n        .request(placeMarkStreamReq(2))',
    "stateOf(client1FinalMove).board === 'XXXOO....'",
    'stateOf(client1FinalMove).status === GameStatus.Won'
  ]);
});

test('node samples use the codecs required by the common specs', () => {
  const ticTacToeClient = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Client', 'tictactoe-client-scenario.ts'));
  const ticTacToePlay = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Play', 'tictactoe-play-module.ts'));
  const ticTacToeContracts = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Shared', 'Contracts', 'messages.ts'));
  const bingoClient = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Client', 'main.ts'));
  const bingoSessionModule = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Session', 'bingo-session-module.ts'));
  const bingoAuthenticateHandler = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Session', 'Sessions', 'Handlers', 'authenticate-session-handler.ts'));
  const bingoRoomSpot = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Play', 'Infrastructure', 'ZLink', 'Spots', 'BingoRoomSpot', 'bingo-room-spot.ts'));
  const bingoContracts = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Shared', 'Contracts', 'messages.ts'));
  const bingoBrowserCodec = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Shared', 'Contracts', 'protobuf-browser-codec.ts'));
  const bingoProto = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Shared', 'Contracts', 'bingo_messages.proto'));
  const required = [
    [ticTacToeClient, 'zlinkStreamConnectorFactory.create'],
    [ticTacToePlay, '.addStreamNode(SampleNames.playStream'],
    [bingoClient, 'bingoProtobuf'],
    [bingoBrowserCodec, 'toProto(value, type, type)'],
    [bingoBrowserCodec, 'fromProto(payload, messageType'],
    [bingoAuthenticateHandler, 'payload.decode(AuthenticateReq)'],
    [bingoRoomSpot, 'request.decode(BingoRoomJoinReq)'],
    [bingoProto, 'message AuthenticateReq'],
    [bingoProto, 'message BingoRoomState'],
    [bingoProto, 'message BingoNumberDrawnNotify']
  ];
  const missing = required
    .filter(([content, text]) => !content.includes(text))
    .map(([, text]) => text);
  const violations = [];
  for (const sample of ['Bingo.Ts', 'TicTacToe.Ts']) {
    for (const file of sampleSourceFiles(path.join(samplesRoot, sample))) {
      if (!file.endsWith('.ts')) {
        continue;
      }
      const content = readSourceText(file);
      const relative = relativePath(samplesRoot, file);
      if (sample === 'TicTacToe.Ts' && /MessagePack|msgpack|toMsgPack|fromMsgPack|zlinkStreamMessagePackCodec|createMessagePackMessage|readMessagePackMessage/.test(content)) {
        violations.push(relative);
      }
      if (sample === 'Bingo.Ts' && /MessagePack|msgpack|toMsgPack|fromMsgPack|zlinkStreamMessagePackCodec|createMessagePackMessage|readMessagePackMessage/.test(content)) {
        violations.push(relative);
      }
      if (/bingoChannelHandlerOptions|decodeBingoChannelReply|submit<Buffer>|\.then\(decode/.test(content)) {
        violations.push(relative);
      }
      if (/payload\.getString\(|(?<!ZLink)Message\.from\(|Buffer\.from\(/.test(content)
          && !isAllowedSampleRawBoundaryFile(relative)) {
        violations.push(`${relative}:raw-codec-helper`);
      }
      if (/writeVarint|readVarint|schemaTable|manualSchema|wireType/.test(content)
          && relative !== 'Bingo.Ts/Shared/Contracts/bingo-messages.generated.ts') {
        violations.push(relative);
      }
      if (/addSerializer\s*\(|bingoProtobufSerializer|bingoProtobufContentType/.test(content)) {
        violations.push(relative);
      }
      if (sample === 'Bingo.Ts' && /createProtobufMessage|readProtobufMessage|bingoMessage|readBingoMessage/.test(content)) {
        violations.push(`${relative}:protobuf-message-helper`);
      }
      if (sample === 'Bingo.Ts'
          && /fromBingoProto|toBingoProto/.test(content)
          && !isAllowedBingoRawSessionCodecFile(relative)) {
        violations.push(`${relative}:protobuf-session-helper`);
      }
    }
  }

  assert.deepEqual(missing, []);
  assert.deepEqual(violations, []);
});

test('TicTacToe server uses framework stream session instead of connector framing', () => {
  const checked = [
    'Server/Play/tictactoe-play-module.ts',
    'Server/Play/Infrastructure/ZLink/Actors/play-actor.ts',
    'Server/Play/Infrastructure/ZLink/Sessions/play-session.ts',
    'Server/Play/Infrastructure/ZLink/Sessions/Handlers/authenticate-play-session-handler.ts',
    'Server/Play/Infrastructure/ZLink/Sessions/play-session-factory.ts',
    'Server/Play/Infrastructure/ZLink/Spots/EntrySpot/Handlers/play-actor-join-game-handler.ts',
    'Server/Play/Infrastructure/ZLink/Spots/TicTacToeGameSpot/Handlers/play-actor-place-mark-handler.ts',
    'Shared/Contracts/messages.ts'
  ];
  const missing = [];
  const violations = [];

  for (const relative of checked) {
    const content = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', relative));
    if (/stream-connector|ZlinkStream(Frame|Codec)|net\.createServer|tryReadFrame/.test(content)) {
      violations.push(relative);
    }
  }

  const playModule = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Play', 'tictactoe-play-module.ts'));
  const playSession = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Sessions',
    'play-session.ts'
  ));
  const authenticateHandler = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Play', 'Infrastructure', 'ZLink', 'Sessions', 'Handlers', 'authenticate-play-session-handler.ts'));
  const playActor = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Actors',
    'play-actor.ts'
  ));
  const playJoinHandler = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Spots',
    'EntrySpot',
    'Handlers',
    'play-actor-join-game-handler.ts'
  ));
  const gameSpot = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Spots',
    'TicTacToeGameSpot',
    'tictactoe-game-spot.ts'
  ));
  for (const text of [
    '.addStreamNode(SampleNames.playStream',
    '.registerSession(PlaySessionFactory)',
    'context.client.reply',
    '.getOrCreate(',
    'await actor.push(payload)'
  ]) {
    if (!`${playModule}\n${playSession}\n${authenticateHandler}\n${playActor}\n${playJoinHandler}\n${gameSpot}`.includes(text)) {
      missing.push(text);
    }
  }

  assert.deepEqual(missing, []);
  assert.deepEqual(violations, []);
});

test('node samples keep contracts separate from sample configuration and application roles explicit', () => {
  const ticTacToeContracts = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Shared', 'Contracts', 'messages.ts'));
  const ticTacToeSettings = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Configuration', 'sample-settings.ts'));
  const ticTacToeCreator = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Api',
    'Handlers',
    'create-game-http-handler.ts'
  ));
  const bingoAllocator = readSourceText(path.join(
    samplesRoot,
    'Bingo.Ts',
    'Server',
    'Matchmaking',
    'bingo-match-reservation-store.ts'
  ));
  const required = [
    [ticTacToeSettings, 'SampleNames'],
    [ticTacToeSettings, 'SampleTimings'],
    [ticTacToeCreator, '.create(SampleNames.gameSpotType)'],
    [bingoAllocator, 'class BingoMatchReservationStore']
  ];
  const missing = required
    .filter(([content, text]) => !content.includes(text))
    .map(([, text]) => text);
  const violations = [];
  for (const text of [
    'SampleNames',
    'SampleTimings',
    'TicTacToeGameDirectory',
    'BingoRoomDirectory'
  ]) {
    if (ticTacToeContracts.includes(text)) {
      violations.push(`TicTacToe.Ts/Shared/Contracts/messages.ts:${text}`);
    }
  }

  assert.deepEqual(missing, []);
  assert.deepEqual(violations, []);
});

test('Node samples use automatic handlers except TicTacToe manual registration', () => {
  const apiMain = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Api', 'main.ts'));
  const playMain = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Play', 'main.ts'));
  const apiModule = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Api', 'tictactoe-api-module.ts'));
  const playModule = readSourceText(path.join(samplesRoot, 'TicTacToe.Ts', 'Server', 'Play', 'tictactoe-play-module.ts'));
  const apiHandler = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Api',
    'Handlers',
    'authenticate-player-handler.ts'
  ));
  const playHandler = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Spots',
    'EntrySpot',
    'Handlers',
    'play-actor-join-game-handler.ts'
  ));
  const ticTacToeTimerHandler = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Spots',
    'TicTacToeGameSpot',
    'Handlers',
    'tictactoe-game-timer-handler.ts'
  ));
  const playEntrySpot = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Spots',
    'EntrySpot',
    'play-entry-spot.ts'
  ));
  const gameSpot = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Spots',
    'TicTacToeGameSpot',
    'tictactoe-game-spot.ts'
  ));
  const sessionFactory = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Sessions',
    'play-session-factory.ts'
  ));
  const bingoPlayModule = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Play', 'bingo-play-module.ts'));
  const bingoTimerHandler = readSourceText(path.join(
    samplesRoot,
    'Bingo.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Spots',
    'BingoRoomSpot',
    'Handlers',
    'bingo-room-timer-handler.ts'
  ));
  const nestPackage = sampleSourceFiles(path.join(workspaceRoot, 'packages', 'nestjs', 'src'))
    .map((file) => readSourceText(file))
    .join('\n');
  const required = [
    [nestPackage, 'export function zlinkRequestHandler'],
    [nestPackage, 'export function zlinkSpotTimerHandler'],
    [apiModule, 'zlinkModule({'],
    [apiModule, 'disableImplicitHandlerAutoRegistration()'],
    [apiModule, '.addRequestHandler(PacketNames.authenticatePlayerReq, AuthenticatePlayerHandler)'],
    [apiHandler, '@Injectable()'],
    [playModule, 'objectServer.addSpotFactory('],
    [playModule, 'zlinkModule({'],
    [playModule, 'disableImplicitHandlerAutoRegistration()'],
    [playHandler, '@ZLinkSpotActorSend(PacketNames.joinGameMsg)'],
    [playEntrySpot, 'this.context.handlers.addHandler(PlayActorJoinGameHandler)'],
    [playEntrySpot, 'this.context.handlers.addHandler(PlayActorObserveMilestoneHandler)'],
    [playEntrySpot, 'this.context.handlers.addHandler(DeliverPlayNotificationEntryHandler)'],
    [playEntrySpot, 'this.context.handlers.addSubscribe('],
    [playEntrySpot, 'PlayerWinMilestoneEventHandler,'],
    [gameSpot, 'this.context.handlers.addHandler(PlayActorCurrentGameStateHandler)'],
    [gameSpot, 'this.context.handlers.addHandler(PlayActorPlaceMarkHandler)'],
    [gameSpot, 'this.context.handlers.addHandler(PlayActorLeaveGameHandler)'],
    [gameSpot, 'this.context.handlers.addHandler(DeliverPlayNotificationHandler)'],
    [gameSpot, 'this.context.addTimer('],
    [gameSpot, 'TicTacToeGameTimerHandler,'],
    [sessionFactory, 'context.handlers.addHandler(AuthenticatePlaySessionHandler)'],
    [ticTacToeTimerHandler, 'class TicTacToeGameTimerHandler'],
    [ticTacToeTimerHandler, '@Injectable()'],
    [bingoTimerHandler, 'class BingoRoomTimerHandler'],
    [bingoTimerHandler, '@zlinkSpotTimerHandler({'],
    [readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Api', 'bingo-api-module.ts')), '.addHandlerGroup(\'api\')'],
    [readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Matchmaking', 'bingo-matchmaking-module.ts')),
      '.addInstanceSpotFactory('],
    [readSourceText(path.join(samplesRoot, 'DeliveryDispatch.Ts', 'Server', 'Session', 'customer-status-handler.ts')),
      '@zlinkEntrySpotActorSendHandler({'],
    [readSourceText(path.join(samplesRoot, 'DeliveryDispatch.Ts', 'Server', 'Session', 'customer-status-handler.ts')),
      'packetName: PacketNames.deliveryStatusUpdated'],
    [bingoPlayModule, 'zlinkModule(__dirname'],
    [playModule, '.addStreamNode(SampleNames.playStream']
  ];
  const missing = required
    .filter(([content, text]) => !content.includes(text))
    .map(([, text]) => text);
  const violations = [];
  const apiProviderSection = apiModule.slice(apiModule.lastIndexOf('providers: ['));
  if (!apiProviderSection.includes('AuthenticatePlayerHandler,')) {
    violations.push('TicTacToe.Ts:api:AuthenticatePlayerHandler provider');
  }
  const playProviderSection = playModule.slice(playModule.lastIndexOf('providers: ['));
  for (const handlerType of [
    'AuthenticatePlaySessionHandler',
    'DeliverPlayNotificationEntryHandler',
    'DeliverPlayNotificationHandler',
    'PlayActorCurrentGameStateHandler',
    'PlayActorJoinGameHandler',
    'PlayActorLeaveGameHandler',
    'PlayActorObserveMilestoneHandler',
    'PlayActorPlaceMarkHandler',
    'PlayerWinMilestoneEventHandler',
    'TicTacToeGameTimerHandler'
  ]) {
    if (!playProviderSection.includes(handlerType)) {
      violations.push(`TicTacToe.Ts:play:${handlerType} provider`);
    }
  }
  if (nestPackage.includes('export function zlinkHandlers')) {
    violations.push('@zlink-systems/nestjs:zlinkHandlers');
  }
  for (const [name, content] of [
    ['TicTacToe.Ts/Server/Api/Handlers/authenticate-player-handler.ts', apiHandler],
    ['TicTacToe.Ts/Server/Play/Infrastructure/ZLink/Spots/EntrySpot/Handlers/play-actor-join-game-handler.ts', playHandler],
    ['TicTacToe.Ts/Server/Play/Infrastructure/ZLink/Spots/TicTacToeGameSpot/Handlers/tictactoe-game-timer-handler.ts', ticTacToeTimerHandler],
    ['Bingo.Ts/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/Handlers/bingo-room-timer-handler.ts', bingoTimerHandler]
  ]) {
    if (/zlink(?:Request|Send|Publish|SpotActorRequest|EntrySpotActorRequest|SpotTimer)Handler\([^;\n]*\)\([A-Z]/.test(content)) {
      violations.push(`${name}:manual-decorator-call`);
    }
  }
  for (const [name, content] of [
    ['TicTacToe.Ts/Server/Api/main.ts', apiMain],
    ['TicTacToe.Ts/Server/Play/main.ts', playMain],
    ['Bingo.Ts/Server/Api/main.ts', readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Api', 'main.ts'))],
    ['Bingo.Ts/Server/Play/main.ts', readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Play', 'main.ts'))],
    ['Bingo.Ts/Server/Session/main.ts', readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Session', 'main.ts'))]
  ]) {
    if (content.includes('zlinkHandlers')) {
      violations.push(name);
    }
  }
  for (const text of [
    'providers: [',
    "require('@nestjs/common')",
    'ZLinkModule.forRoot',
    'AuthenticatePlayerHandler',
    'PlayActorJoinGameHandler',
    'PlayActorPlaceMarkHandler'
  ]) {
    for (const [name, content] of [
      ['TicTacToe.Ts/Server/Api/main.ts', apiMain],
      ['TicTacToe.Ts/Server/Play/main.ts', playMain]
    ]) {
      if (content.includes(text)) {
        violations.push(`${name}:${text}`);
      }
    }
  }
  for (const sample of requiredSamples) {
    if (sample === 'TicTacToe.Ts') {
      continue;
    }
    for (const file of sampleSourceFiles(path.join(samplesRoot, sample))) {
      const content = readSourceText(file);
      if (/\.add(?:Request|Send|Publish)Handler\(/.test(content)
        || /\.addSubscribe\(/.test(content)
        || /\.handlers\.add(?:Handler|Packet|Subscribe|ActorPacket)\(/.test(content)
        || /\.actor(?:Request|Send)\(/.test(content)
        || /\.packet\(/.test(content)) {
        violations.push(`${relativePath(samplesRoot, file)}:manual-handler-registration`);
      }
      if (/@ZLink(?:Request|Send|Publish|SpotRequest|SpotSubscription|SpotActorSend|SpotActorRequest|StreamPacket|StreamRaw)\(/.test(content)) {
        violations.push(`${relativePath(samplesRoot, file)}:handler-missing-nest-discovery-metadata`);
      }
      if (
        file.endsWith('-module.ts')
        && content.includes('ZLinkModule.forRoot')
        && !content.includes('zlinkModule(__dirname')
      ) {
        violations.push(`${relativePath(samplesRoot, file)}:automatic-discovery-disabled`);
      }
    }
  }

  for (const file of sampleSourceFiles(path.join(samplesRoot, 'TicTacToe.Ts', 'Server'))) {
    const content = readSourceText(file);
    if (/zlinkModule\(__dirname|@zlink(?:Request|Send|Publish|Spot|EntrySpot)[A-Za-z]*Handler/.test(content)) {
      violations.push(`${relativePath(samplesRoot, file)}:implicit-handler-discovery`);
    }
    if (/\.addHandlerGroup\(/.test(content)) {
      violations.push(`${relativePath(samplesRoot, file)}:handler-group-discovery`);
    }
  }
  for (const [label, content, comments] of [
    ['api', apiModule, ['// request:']],
    ['entry', playEntrySpot, ['// send:', '// request:', '// subscribe:']],
    ['room', gameSpot, ['// send:', '// request:', '// timer:']],
    ['session', sessionFactory, ['// request:']]
  ]) {
    for (const comment of comments) {
      if (!content.includes(comment)) violations.push(`TicTacToe.Ts:${label}:${comment}`);
    }
  }

  assert.deepEqual(missing, []);
  assert.deepEqual(violations, []);
});

test('session samples that bind actors enable Framework actor dispatch', () => {
  const modules = [
    ['Bingo.Ts', 'Server', 'Session', 'bingo-session-module.ts'],
    ['TicTacToe.Ts', 'Server', 'Play', 'tictactoe-play-module.ts'],
    ['SupportChat.Ts', 'Server', 'Session', 'supportchat-session-module.ts'],
    ['DeliveryDispatch.Ts', 'Server', 'Session', 'session-module.ts'],
    ['DeliveryDispatch.Ts', 'Server', 'CourierSession', 'courier-session-module.ts'],
    ['GameQuest.Ts', 'Server', 'GameApi', 'game-api-module.ts'],
    ['ZoneWorld', 'Server', 'Gateway', 'gateway-module.ts']
  ];
  const missing = modules
    .filter((segments) => {
      const source = readSourceText(path.join(samplesRoot, ...segments));
      return !source.includes('.enableActorDispatch()');
    })
    .map((segments) => segments.join('/'));

  assert.deepEqual(missing, []);
});

test('TicTacToe keeps manual topology on one physical MeshNode per process', () => {
  const apiModule = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Api',
    'tictactoe-api-module.ts'
  ));
  const playModule = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Play',
    'tictactoe-play-module.ts'
  ));
  const createGame = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Api',
    'Handlers',
    'create-game-http-handler.ts'
  ));
  const authenticate = readSourceText(path.join(
    samplesRoot,
    'TicTacToe.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Sessions',
    'Handlers',
    'authenticate-play-session-handler.ts'
  ));

  for (const module of [apiModule, playModule]) {
    assert.equal((module.match(/\.addRouteMesh\(/g) ?? []).length, 1);
    assert.match(module, /addRouteMesh\(SampleNames\.playSpotNode\)/);
    assert.match(module, /addClientServerChannel\(SampleNames\.apiChannel\)/);
    assert.match(module, /peerConnections\(\)\s*\.connect\(/);
    assert.doesNotMatch(module, /mesh\.channel\(SampleNames\.apiChannel\)/);
  }
  assert.match(apiModule, /\.addRequestHandler\(PacketNames\.authenticatePlayerReq, AuthenticatePlayerHandler\)/);
  assert.match(apiModule, /mesh\.objects\(\)\s*\.client\(\)/);
  assert.match(apiModule, /\.listen\(config\.apiSpotEndpoint\)/);
  assert.match(playModule, /objectServer\.addSpotFactory\(/);
  assert.match(playModule, /apiChannel\.connect\(endpoint\)/);
  assert.match(playModule, /if \(config\.playIndex === 0\)/);
  assert.match(createGame, /\.create\(SampleNames\.gameSpotType\)/);
  assert.doesNotMatch(createGame, /requestToChannel|ownerPlayEndpoint|NodeRid/);
  assert.match(authenticate, /requestToChannel\(\s*SampleNames\.apiChannel/);
});

test('only TicTacToe uses manual server-to-server connections', () => {
  const ticTacToeServer = sampleSourceFiles(path.join(samplesRoot, 'TicTacToe.Ts', 'Server'))
    .map((file) => readSourceText(file))
    .join('\n');
  assert.match(ticTacToeServer, /\.peerConnections\(\)\s*\.connect\(/);

  const violations = [];
  for (const sample of requiredSamples.filter((name) => name !== 'TicTacToe.Ts')) {
    for (const file of sampleSourceFiles(path.join(samplesRoot, sample, 'Server'))) {
      const content = readSourceText(file);
      if (/\.peerConnections\(\)\.connect\(/.test(content)
        || /\.enableClient\(\s*[^)]/.test(content)
        || /\.enableSubscriber\(\s*[^)]/.test(content)
        || /\.enablePubSub\([^,\n]+,[^,\n]+,[^)]+\)/.test(content)
        || /ZLinkHttpClient\.create\(/.test(content)) {
        violations.push(relativePath(samplesRoot, file));
      }
    }
  }
  assert.deepEqual(violations, []);
});

test('Bingo TypeScript sample separates room lifecycle from pure bingo game rules', () => {
  const roomGame = readSourceText(path.join(
    samplesRoot,
    'Bingo.Ts',
    'Server',
    'Play',
    'Domain',
    'Bingo',
    'bingo-room-game.ts'
  ));
  const bingoGame = readSourceText(path.join(
    samplesRoot,
    'Bingo.Ts',
    'Server',
    'Play',
    'Domain',
    'Bingo',
    'bingo-game.ts'
  ));
  const required = [
    [bingoGame, 'class BingoGame'],
    [bingoGame, 'submitCard'],
    [bingoGame, 'drawNext'],
    [bingoGame, 'this.winners.push'],
    [roomGame, 'new BingoGame'],
    [roomGame, 'this.game.submitCard'],
    [roomGame, 'this.game.drawNext']
  ];
  const missing = required
    .filter(([content, text]) => !content.includes(text))
    .map(([, text]) => text);
  const violations = [];
  // Bingo contract §7.3: "Card 검증, draw deck, mark와 winner 판정은 domain module이 소유한다."
  for (const text of [
    'this.winners.push',
    'player.card.mark('
  ]) {
    if (roomGame.includes(text)) {
      violations.push(text);
    }
  }

  assert.deepEqual(missing, []);
  assert.deepEqual(violations, []);
});

test('Bingo TypeScript sample normalizes wire room settings before creating room state', () => {
  const roomSpot = readSourceText(path.join(
    samplesRoot,
    'Bingo.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Spots',
    'BingoRoomSpot',
    'bingo-room-spot.ts'
  ));
  const roomModels = readSourceText(path.join(
    samplesRoot,
    'Bingo.Ts',
    'Server',
    'Play',
    'Domain',
    'Bingo',
    'bingo-room-models.ts'
  ));

  assert.match(roomModels, /function roomSettingsFromPayload/);
  assert.match(roomSpot, /const create = request\.decode\(BingoRoomCreateReq\)/);
  assert.match(roomSpot, /roomSettingsFromPayload\(create\.settings\)/);
  assert.doesNotMatch(roomSpot, /protobufSerializer\.deserialize/);
});

test('Bingo TypeScript sample exposes spot actor contracts explicitly', () => {
  const playModule = readSourceText(path.join(samplesRoot, 'Bingo.Ts', 'Server', 'Play', 'bingo-play-module.ts'));
  const roomSpot = readSourceText(path.join(
    samplesRoot,
    'Bingo.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Spots',
    'BingoRoomSpot',
    'bingo-room-spot.ts'
  ));
  const entrySpot = readSourceText(path.join(
    samplesRoot,
    'Bingo.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Spots',
    'EntrySpot',
    'bingo-entry-spot.ts'
  ));
  const matchHandler = readSourceText(path.join(
    samplesRoot,
    'Bingo.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Spots',
    'EntrySpot',
    'Handlers',
    'match-bingo-actor-handler.ts'
  ));
  const submitHandler = readSourceText(path.join(
    samplesRoot,
    'Bingo.Ts',
    'Server',
    'Play',
    'Infrastructure',
    'ZLink',
    'Spots',
    'BingoRoomSpot',
    'Handlers',
    'submit-bingo-card-handler.ts'
  ));
  const frameworkSpotContract = readSourceText(path.join(
    workspaceRoot,
    'packages',
    'framework',
    'src',
    'contracts',
    'Spots',
    'ZLinkSpot.ts'
  ));
  // The formatter may break a type parameter list across lines; compare the
  // framework contract with whitespace collapsed.
  const collapsed = frameworkSpotContract.replace(/\s+/g, ' ').replace(/ ?([<>]) ?/g, '$1');
  const required = [
    [collapsed, 'interface ZLinkSpot<TActor extends ZLinkActor = ZLinkActor>'],
    [collapsed, 'interface ZLinkEntrySpot<TActor extends ZLinkActor = ZLinkActor>'],
    [playModule, '.addActorFactory(SampleNames.playerActorType, PlayerActorFactory,'],
    [playModule, '.addRouteMesh(SampleNames.roomSpotNode'],
    [playModule, '.addEntrySpot(BingoEntrySpot, SampleNames.playerActorType)'],
    [playModule, '.addSpotFactory(SampleNames.roomSpotType, BingoRoomSpot,'],
    [roomSpot, 'implements ZLinkSpot<PlayerActor>'],
    // node spec `04-spots.ko.md:65` declares onActorJoin(actorId: string, request).
    [roomSpot, 'onActorJoin(actorId: string'],
    [roomSpot, 'onJoinedActor(actor: PlayerActor'],
    [roomSpot, 'onLeaveActor(actor: PlayerActor'],
    [roomSpot, 'onDisconnectActor(_actor: PlayerActor'],
    [entrySpot, 'implements ZLinkEntrySpot<PlayerActor>'],
    [entrySpot, 'onJoinedActor(actor: PlayerActor'],
    [entrySpot, 'onLeaveActor(actor: PlayerActor'],
    [entrySpot, 'onDisconnectActor(_actor: PlayerActor'],
    [matchHandler, 'zlinkEntrySpotActorRequestHandler'],
    [matchHandler, 'entrySpot: () => BingoEntrySpot'],
    [matchHandler, 'actor: () => PlayerActor'],
    [matchHandler, 'packetName: PacketNames.matchBingoReq'],
    [matchHandler, 'implements ZLinkEntrySpotActorRequestHandler<\n  BingoEntrySpot,\n  PlayerActorType,\n  MatchBingoReq,\n  MatchBingoRes\n>'],
    [matchHandler, 'hostActorId: actor.actorId'],
    [submitHandler, 'zlinkSpotActorRequestHandler'],
    [submitHandler, 'spot: () => BingoRoomSpot'],
    [submitHandler, 'actor: () => PlayerActor'],
    [submitHandler, 'packetName: PacketNames.submitBingoCardReq'],
    [submitHandler, 'implements ZLinkSpotActorRequestHandler<\n  BingoRoomSpot,\n  PlayerActor,\n  SubmitBingoCardReq,\n  SubmitBingoCardRes\n>']
  ];
  const missing = required
    .filter(([content, text]) => !content.includes(text))
    .map(([, text]) => text);

  const violations = [];
  for (const [name, content] of [
    ['Bingo.Ts/Server/Play/Infrastructure/ZLink/Spots/BingoRoomSpot/bingo-room-spot.ts', roomSpot],
    ['Bingo.Ts/Server/Play/Infrastructure/ZLink/Spots/EntrySpot/bingo-entry-spot.ts', entrySpot]
  ]) {
    if (content.includes('addActorPacket')) {
      violations.push(name);
    }
    for (const forbidden of ['Map<string, PlayerActor>', 'actor.attachRoom(']) {
      if (content.includes(forbidden)) violations.push(`${name}:${forbidden}`);
    }
  }

  assert.deepEqual(missing, []);
  assert.deepEqual(violations, []);
});

test('node TypeScript samples schedule actor destroy in Entry Spot with sample-owned intent', () => {
  const cases = [
    {
      sample: 'Bingo.Ts',
      actor: ['Server', 'Play', 'Infrastructure', 'ZLink', 'Actors', 'player-actor.ts'],
      entrySpot: ['Server', 'Play', 'Infrastructure', 'ZLink', 'Spots', 'EntrySpot', 'bingo-entry-spot.ts'],
      userSpot: ['Server', 'Play', 'Infrastructure', 'ZLink', 'Spots', 'BingoRoomSpot', 'bingo-room-spot.ts']
    },
    {
      sample: 'TicTacToe.Ts',
      actor: ['Server', 'Play', 'Infrastructure', 'ZLink', 'Actors', 'play-actor.ts'],
      entrySpot: ['Server', 'Play', 'Infrastructure', 'ZLink', 'Spots', 'EntrySpot', 'play-entry-spot.ts'],
      userSpot: ['Server', 'Play', 'Infrastructure', 'ZLink', 'Spots', 'TicTacToeGameSpot', 'tictactoe-game-spot.ts']
    }
  ];
  const missing = [];

  for (const sample of cases) {
    const actor = readSourceText(path.join(samplesRoot, sample.sample, ...sample.actor));
    const entrySpot = readSourceText(path.join(samplesRoot, sample.sample, ...sample.entrySpot));
    const userSpot = readSourceText(path.join(samplesRoot, sample.sample, ...sample.userSpot));
    const runSample = readSourceText(path.join(samplesRoot, 'run-sample.mjs'));

    for (const [label, content, text] of [
      ['entrySpot', entrySpot, 'onJoinedActor'],
      ['entrySpot', entrySpot, 'destroyActor'],
      ['entrySpot', entrySpot, 'onDisconnectActor'],
      ['userSpot', userSpot, 'onDisconnectActor'],
      ['runner', runSample, 'scripts/browser-e2e/run-sample.mjs']
    ]) {
      if (!content.includes(text)) {
        missing.push(`${sample.sample}:${label}:${text}`);
      }
    }
    if (userSpot.includes('destroyActor')) {
      missing.push(`${sample.sample}:userSpot:destroyActor`);
    }
    if (sample.sample === 'TicTacToe.Ts' || sample.sample === 'Bingo.Ts') {
      const relocation = readSourceText(path.join(
        samplesRoot,
        sample.sample,
        'Server', 'Play', 'Infrastructure', 'ZLink', 'Actors',
        sample.sample === 'TicTacToe.Ts'
          ? 'play-actor-relocation-adapter.ts'
          : 'player-actor-relocation-adapter.ts'
      ));
      const leaveHandler = readSourceText(path.join(
        samplesRoot,
        sample.sample,
        'Server', 'Play', 'Infrastructure', 'ZLink',
        ...(sample.sample === 'TicTacToe.Ts'
          ? ['Spots', 'TicTacToeGameSpot', 'Handlers', 'play-actor-leave-game-handler.ts']
          : ['Actors', 'player-actor-lifecycle-handlers.ts'])
      ));
      for (const [label, content, text] of [
        ['actor', actor, 'destroyAfterEntrySpotJoin'],
        ['actor', actor, 'markForDestroyAfterRoomLeave'],
        ['entrySpot', entrySpot, sample.sample === 'TicTacToe.Ts'
          ? 'actor.destroyAfterEntrySpotJoin'
          : 'actor.consumeDestroyAfterEntrySpotJoin()'],
        ['leaveHandler', leaveHandler, 'actor.markForDestroyAfterRoomLeave()'],
        ['relocation', relocation, 'destroyAfterEntrySpotJoin']
      ]) {
        if (!content.includes(text)) missing.push(`${sample.sample}:${label}:${text}`);
      }
    }
    assert.match(userSpot, /onJoinedActor\(actor: [A-Za-z]+Actor/);
    assert.match(userSpot, /onLeaveActor\(actor: [A-Za-z]+Actor/);
  }

  assert.deepEqual(missing, []);
});

test('node sample wrappers delegate shared mechanics and sample-specific orchestration', () => {
  const sharedRunner = readSourceText(path.join(samplesRoot, 'run-sample.mjs'));
  assert.match(sharedRunner, /await import\(pathToFileURL/);
  assert.match(sharedRunner, /await startLocation\(\)/);
  assert.match(sharedRunner, /usesRedis \? await startRedis\(\) : undefined/);
  assert.match(sharedRunner, /scripts\/browser-e2e\/run-sample\.mjs/);
  assert.doesNotMatch(sharedRunner, /sampleDefinitions|Bingo\.Ts|TicTacToe\.Ts|DeliveryDispatch\.Ts/);

  for (const sample of topologySamples) {
    const shell = readSourceText(path.join(samplesRoot, sample, 'run_sample.sh'));
    const powershell = readSourceText(path.join(samplesRoot, sample, 'run_sample.ps1'));
    const sampleRunner = readSourceText(path.join(samplesRoot, sample, 'Runner', 'sample-runner.mjs'));
    const client = readSourceText(path.join(samplesRoot, sample, 'Client', 'main.ts'));

    assert.match(shell, /run-sample\.mjs" .*Runner\/sample-runner\.mjs/);
    assert.match(powershell, /run-sample\.mjs.*Runner\/sample-runner\.mjs/);
    assert.doesNotMatch(shell, new RegExp(`run-sample\\.mjs" ${escapeRegExp(sample)}(?:\\s|$)`));
    assert.doesNotMatch(powershell, new RegExp(`run-sample\\.mjs.*["']${escapeRegExp(sample)}["']`));
    assert.doesNotMatch(shell, /docker|grep|start_role|start_server|wait_port/);
    assert.doesNotMatch(powershell, /docker|Select-String|Start-Role|Start-Server|Wait-Port/i);
    assert.match(sampleRunner, /export async function runSample\(ctx\)/);
    assert.match(client, /loadSampleConfig/);
    assert.doesNotMatch(client, /child_process|spawn\(|fork\(|execFile/);
  }
});

test('node shared sample runner isolates Redis and application ports without Docker volumes', () => {
  const runner = readSourceText(path.join(samplesRoot, 'run-sample.mjs'));
  const portLease = readSourceText(path.join(samplesRoot, 'port-lease.mjs'));

  assert.match(runner, /from '\.\/port-lease\.mjs'/);
  assert.match(portLease, /export const redisPortRange = \{ min: 28000, max: 28099 \}/);
  assert.match(portLease, /export const locationPortRange = redisPortRange/);
  assert.match(portLease, /export const applicationPortRange = \{ min: 28100, max: 29999 \}/);
  assert.match(runner, /const dockerCommandTimeoutMs = 10_000/);
  assert.match(runner, /'create', '--name', name, '-p', `127\.0\.0\.1:\$\{port\}:2379`/);
  assert.match(runner, /'create', '--name', name, '--tmpfs', '\/data', '-p', `127\.0\.0\.1:\$\{port\}:6379`/);
  assert.match(runner, /\.NetworkSettings\.Ports \"2379\/tcp\"/);
  assert.match(runner, /\.NetworkSettings\.Ports \"6379\/tcp\"/);
  assert.match(runner, /'inspect', '-f', '\{\{\.State\.Running\}\}'/);
  assert.match(runner, /running !== 'true'/);
  assert.match(runner, /publishedPort !== String\(port\)/);
  assert.match(runner, /locationContainer = created/);
  assert.match(runner, /mismatchedContainer = locationContainer/);
  assert.match(runner, /mismatchedContainer = redisContainer/);
  assert.match(runner, /function removeContainerAttempt\(containerId, name\)/);
  assert.match(runner, /function removeRedisAttempt\(containerId, name\)/);
  assert.match(runner, /'inspect', '--type', 'container', '-f', '\{\{\.Id\}\}', name/);
  assert.match(runner, /\^\[0-9a-f\]\{12,64\}\$/);
  assert.match(runner, /timeout: setup \? containerSetupSeconds \* 1000 : executable === 'docker' \? dockerCommandTimeoutMs : undefined/);
  assert.match(runner, /setup && result.error\?\.code === 'ETIMEDOUT'/);
  assert.match(runner, /encoding: 'utf8', timeout: dockerCommandTimeoutMs/);
  assert.match(runner, /removed\.status === 0 \|\| isMissingContainerError\(removed\.stderr\)/);
  assert.match(runner, /removeRedisAttempt\(redisContainer, ''\)/);
  assert.match(runner, /removeContainerAttempt\(locationContainer, ''\)/);
  assert.match(runner, /reserveBrowserSafePort/);
  assert.match(runner, /reserveLeasedPort\(applicationPortRange, 'application'\)/);
  assert.match(portLease, /path\.join\(os\.tmpdir\(\), 'zlink-sample-port-leases'\)/);
  assert.match(portLease, /fs\.linkSync\(draft, leasePath\)/);
  assert.match(runner, /for \(const leasePath of portLeases\.values\(\)\) releaseLeaseFile\(leasePath\)/);
  assert.match(runner, /printLogs\(\)/);
  const signalHandlerOffset = runner.indexOf("for (const signal of ['SIGINT', 'SIGTERM'])");
  const mainInvocationOffset = runner.indexOf('await main();');
  const mainBody = runner.slice(
    runner.indexOf('async function main()'),
    runner.indexOf('function createContext'));
  assert.ok(signalHandlerOffset >= 0 && mainInvocationOffset > signalHandlerOffset,
    'signal cleanup must be registered before main creates owned resources');
  assert.match(mainBody, /try \{\s+runDir = fs\.mkdtempSync/,
    'run directory creation must be inside the cleanup-protected main scope');
  assert.doesNotMatch(runner, /127\.0\.0\.1::6379/);
  assert.doesNotMatch(runner, /127\.0\.0\.1:\d{4,5}/);
});

test('node shared sample runner fails before completion output when a role requires SIGKILL', () => {
  const runner = readSourceText(path.join(samplesRoot, 'run-sample.mjs'));
  const cleanup = runner.slice(runner.indexOf('async function cleanup()'), runner.indexOf('function printLogs()'));
  const main = runner.slice(runner.indexOf('async function main()'), runner.indexOf('function createContext'));

  assert.match(cleanup, /state\.exitCode === 137/);
  assert.match(cleanup, /state\.exitCode === -9/);
  assert.match(cleanup, /state\.signalCode === 'SIGKILL'/);
  assert.match(cleanup, /await Promise\.all\(exited\)/);
  assert.doesNotMatch(cleanup, /setTimeout|Promise\.race/);
  assert.match(cleanup, /Sample role \$\{state\.name\} exited during cleanup with status \$\{status\}/);
  assert.ok(main.indexOf('await cleanup()') < main.indexOf('console.log(`PASS ${sampleName}`)'),
    'the success marker must be emitted only after cleanup passes');
  assert.match(main, /console\.log = \(\.\.\.args\) => deferredOutput\.push\(\{ args, kind: 'log' \}\)/,
    'sample completion output must remain deferred until cleanup passes');
  assert.match(runner, /deferredOutput\.push\(\{ kind: 'write', value: captured \}\)/,
    'browser completion output must remain deferred until cleanup passes');
});

test('framework sample runners never remove Redis containers or processes owned by another run', () => {
  //  This guarded the per-language aggregate runners, which are gone (#405, e106104ffe).
  //  The rule it states is about whoever owns a sample's Redis container and process
  //  group, and that owner is now each sample's own runner, so it moved onto all of them
  //  across the four languages that ship sample runners.
  const frameworkRoot = path.resolve(workspaceRoot, '..', '..');
  const runners = [];
  for (const sample of maintainedSamples) {
    runners.push(path.join(samplesRoot, sample, 'run_sample.sh'));
    runners.push(path.join(samplesRoot, sample, 'run_sample.ps1'));
  }
  for (const sample of commonSamples) {
    runners.push(path.join(frameworkRoot, 'languages/dotnet/samples', sample, 'run_sample.sh'));
    runners.push(path.join(frameworkRoot, 'languages/dotnet/samples', sample, 'run_sample.ps1'));
    runners.push(path.join(frameworkRoot, 'languages/cpp/samples', sample, 'run_sample.sh'));
    runners.push(path.join(frameworkRoot, 'languages/cpp/samples', sample, 'run_sample.ps1'));
    for (const language of ['java', 'kotlin']) {
      runners.push(path.join(frameworkRoot, 'languages/java/samples', language, sample, 'run_sample.sh'));
      runners.push(path.join(frameworkRoot, 'languages/java/samples', language, sample, 'run_sample.ps1'));
    }
  }

  const missing = runners.filter((runner) => !fs.existsSync(runner))
    .map((runner) => relativePath(frameworkRoot, runner));
  assert.deepEqual(missing, [], 'every sample must own the runner this rule applies to');

  for (const runner of runners) {
    assert.doesNotMatch(readSourceText(runner), /zlink_redis_cleanup_scope|docker ps -a|pkill\s/,
      `${relativePath(frameworkRoot, runner)} must only clean resources created by its own sample run`);
  }
});

test('node samples keep only contracts and shared sample configuration under Shared', () => {
  const violations = [];
  for (const sample of requiredSamples) {
    const sharedRoot = path.join(samplesRoot, sample, 'Shared');
    for (const file of sampleSourceFiles(sharedRoot)) {
      const relative = relativePath(path.join(samplesRoot, sample), file);
      if (!relative.startsWith('Shared/Contracts/')
        && relative !== 'Shared/Configuration/sample-names.ts') {
        violations.push(relative);
      }
    }
  }
  assert.deepEqual(violations, []);
});

test('node sample gate executes every maintained sample on both platforms', () => {
  //  The aggregate runners listed the samples; scripts/run-samples-gate.js lists them now
  //  (#405, e106104ffe). Read the list back from what the gate spawns rather than from its
  //  source, so a sample dropped from either platform's path is caught.
  assert.deepEqual(
    sampleGateInvocations([], 'linux'),
    maintainedSamples.map((sample) => ({
      command: 'bash',
      args: [path.join(samplesRoot, sample, 'run_sample.sh')]
    }))
  );
  assert.deepEqual(
    sampleGateInvocations([], 'win32').map(({ command, args }) => ({ command, runner: args.at(-1) })),
    maintainedSamples.map((sample) => ({
      command: 'powershell.exe',
      runner: path.join(samplesRoot, sample, 'run_sample.ps1')
    }))
  );
});

test('node session samples do not implement sample-only actor session stores', () => {
  const bannedPatterns = [
    /SessionBindingTable/,
    /BoundNotificationHub/,
    /bindings\s*=\s*new Map\(/,
    /notificationHub/,
    /sessionFor\(actorId\)/,
    /staleSend\(actorId/
  ];
  const violations = [];

  for (const sample of ['TicTacToe.Ts', 'Bingo.Ts']) {
    for (const file of sampleSourceFiles(path.join(samplesRoot, sample))) {
      const content = readSourceText(file);
      for (const pattern of bannedPatterns) {
        if (pattern.test(content)) {
          violations.push(`${relativePath(samplesRoot, file)} matches ${pattern}`);
        }
      }
    }
  }

  assert.deepEqual(violations, []);
});

test('node samples do not keep unreachable TypeScript files', () => {
  const violations = findUnreachableSampleTypeScriptFiles();

  assert.deepEqual(violations, []);
});

test('node framework source tree does not keep emitted JavaScript beside TypeScript sources', () => {
  const srcRoot = path.join(workspaceRoot, 'packages', 'framework', 'src');
  const emitted = listFiles(srcRoot)
    .filter((file) => file.endsWith('.js'))
    .map((file) => relativePath(workspaceRoot, file))
    .sort();

  assert.deepEqual(emitted, []);
});

//  'node run_samples.sh executes every sample self-check' was removed with the aggregate
//  runner it invoked (#405, e106104ffe). What it did — start every sample of the language
//  in one invocation — is the batch shape that made a stalled sample hold the whole run,
//  and the framework gate now runs each sample as its own `node-sample-<Sample>` step
//  (scripts/gate/framework-gate.sh). Keeping it here would have run the seven samples a
//  second time inside the gate's `node-sample-tests` step. Its two remaining assertions
//  already have owners: the completion marker is emitted only after cleanup passes is
//  pinned statically on samples/run-sample.mjs by 'node shared sample runner fails before
//  completion output when a role requires SIGKILL' above, and the live teardown behaviour
//  is proven against a real run by samples/ZoneWorld/Runner/test/runner-cleanup.test.js.

test('node cross-language smoke covers bidirectional channel fanout route stream drain and store paths', () => {
  const smoke = readSourceText(path.join(workspaceRoot, 'cross-language', 'node_dotnet_smoke.js'));
  const required = [
    'requestToChannel',
    'sendToChannel',
    ".publish('profiles'",
    'nodePublisherToDotnetFanoutSubscriber',
    'dotnetPublisherToNodeFanoutSubscriber',
    'nodeRouteClientToDotnetRouteServer',
    'dotnetRouteClientToNodeRouteServer',
    'nodeConnectorToDotnetStreamServer',
    'dotnetConnectorToNodeStreamServer',
    'nodeConnectorObservesDotnetSessionClosing',
    'dotnetConnectorObservesNodeSessionClosing',
    'nodeDotnetLocationRows'
  ];
  const missing = required.filter((text) => !smoke.includes(text));

  assert.deepEqual(missing, []);
});

test('node to dotnet channel stage uses the ClientServer transport contract', () => {
  const smoke = readSourceText(path.join(workspaceRoot, 'cross-language', 'node_dotnet_smoke.js'));
  const stage = smoke.match(
    /async function nodeClientToDotnetChannelServer\(tempDir\) \{([\s\S]*?)\n\}\n\nasync function nodePublisherToDotnetFanoutSubscriber/
  )?.[1];

  assert.notEqual(stage, undefined);
  assert.match(stage, /addClientServerChannel\('profiles'\)\s*\.client\(\)\s*\.connect\(endpoint\)/);
  assert.match(stage, /ZLINK_CHANNEL_CLIENT/);
  assert.match(stage, /ZLINK_CLIENT_SERVER_RUNTIME/);
  assert.doesNotMatch(stage, /addRouteMesh\('profiles'\)/);
});

test('dotnet to node channel stage uses the ClientServer transport contract', () => {
  const smoke = readSourceText(path.join(workspaceRoot, 'cross-language', 'node_dotnet_smoke.js'));
  const stage = smoke.match(
    /async function dotnetClientToNodeChannelServer\(tempDir\) \{([\s\S]*?)\n\}\n\nasync function nodeRouteClientToDotnetRouteServer/
  )?.[1];

  assert.notEqual(stage, undefined);
  assert.match(stage, /addClientServerChannel\('profiles'\)\s*\.server\(\)/);
  assert.doesNotMatch(stage, /addRouteMesh\('profiles'\)/);
});

function sampleSourceFiles(root) {
  const files = [];
  for (const entry of fs.readdirSync(root, { withFileTypes: true })) {
    const fullPath = path.join(root, entry.name);
    if (entry.isDirectory()) {
      if (entry.name === 'dist' || entry.name === 'node_modules') {
        continue;
      }
      files.push(...sampleSourceFiles(fullPath));
    } else if (entry.isFile() && /\.(?:js|ts|mjs|cjs|md|sh|ps1|proto)$/.test(entry.name)) {
      files.push(fullPath);
    }
  }
  return files;
}

function listFiles(root) {
  const files = [];
  for (const entry of fs.readdirSync(root, { withFileTypes: true })) {
    const fullPath = path.join(root, entry.name);
    if (entry.isDirectory()) {
      if (entry.name === 'dist' || entry.name === 'node_modules') {
        continue;
      }
      files.push(...listFiles(fullPath));
    } else if (entry.isFile()) {
      files.push(fullPath);
    }
  }
  return files;
}

function findUnreachableSampleTypeScriptFiles() {
  const files = new Set(listFiles(samplesRoot).filter((file) => /\.tsx?$/.test(file)));
  const used = new Set();
  const queue = [];

  function add(file) {
    const normalized = path.normalize(file);
    if (files.has(normalized) && !used.has(normalized)) {
      used.add(normalized);
      queue.push(normalized);
    }
  }

  for (const sample of maintainedSamples) {
    // Discover each role entry point dynamically. A role may use a qualified name
    // when two instances share one directory, such as `node1-main.ts`.
    for (const file of listFiles(path.join(samplesRoot, sample))) {
      const relative = relativePath(samplesRoot, file);
      if (/(?:^|-)main\.ts$/.test(path.basename(file))
        || relative.includes('/Browser/src/app/')
        || relative.includes('/Browser/tests/')
        || /(?:^|\/)vite\.config\.ts$/.test(relative)
        || /\.test\.ts$/.test(relative)) {
        add(file);
      }
    }
    const runner = path.join(samplesRoot, sample, 'Runner', 'sample-runner.mjs');
    if (fs.existsSync(runner)) {
      const content = readSourceText(runner);
      for (const match of content.matchAll(/dist\/([^'"`]+)\.js/g)) {
        add(path.join(samplesRoot, sample, `${match[1]}.ts`));
      }
    }
  }
  while (queue.length > 0) {
    const file = queue.shift();
    const content = readSourceText(file);
    addDiscoveredProviderFiles(file, content, add, files);
    for (const specifier of importSpecifiers(content)) {
      const resolved = resolveSampleImport(file, specifier, files);
      if (resolved !== null) {
        add(resolved);
      }
    }
  }

  return [...files]
    .filter((file) => !used.has(file))
    .map((file) => relativePath(samplesRoot, file))
    .sort();
}

function addDiscoveredProviderFiles(file, content, add, files) {
  const discoveryPatterns = [/zlinkDiscoverProviders\(path\.join\(__dirname,\s*([^)]*)\)\)/g];
  if (content.includes('providerDiscovery')) {
    discoveryPatterns.push(/path\.join\(__dirname,\s*([^)]*)\)/g);
  }
  if (content.includes('zlinkModule(__dirname')) {
    for (const discoveredRoot of defaultZLinkProviderDiscoveryRoots(path.dirname(file))) {
      for (const candidate of files) {
        if (candidate.startsWith(`${discoveredRoot}${path.sep}`)) {
          add(candidate);
        }
      }
    }
  }

  for (const discoveryPattern of discoveryPatterns) {
    for (const match of content.matchAll(discoveryPattern)) {
      const parts = [...match[1].matchAll(/'([^']+)'/g)].map((part) => part[1]);
      if (parts.length === 0) {
        continue;
      }
      const discoveredRoot = path.resolve(path.dirname(file), ...parts);
      for (const candidate of files) {
        if (candidate.startsWith(`${discoveredRoot}${path.sep}`)) {
          add(candidate);
        }
      }
    }
  }
}

function defaultZLinkProviderDiscoveryRoots(roleRoot) {
  return fs.existsSync(roleRoot) ? [roleRoot] : [];
}

function importSpecifiers(content) {
  const specifiers = [];
  for (const pattern of [
    /require\(['"]([^'"]+)['"]\)/g,
    /from ['"]([^'"]+)['"]/g,
    /import ['"]([^'"]+)['"]/g,
    /import\(['"]([^'"]+)['"]\)/g
  ]) {
    for (const match of content.matchAll(pattern)) {
      specifiers.push(match[1]);
    }
  }
  return specifiers;
}

function resolveSampleImport(fromFile, specifier, files) {
  if (!specifier.startsWith('.')) {
    return null;
  }
  const base = path.resolve(path.dirname(fromFile), specifier);
  for (const candidate of [
    `${base}.ts`,
    `${base}.tsx`,
    path.join(base, 'index.ts'),
    path.join(base, 'index.tsx')
  ]) {
    if (files.has(candidate)) {
      return candidate;
    }
  }
  return null;
}

// Line breaks and indentation belong to scripts/format/format.sh, so the order check compares the
// source with all whitespace removed: the same tokens must still appear in the same order.
function assertOrdered(name, content, snippets) {
  const compact = (text) => text.replace(/\s+/g, '');
  const source = compact(content);
  let offset = 0;
  for (const snippet of snippets) {
    const wanted = compact(snippet);
    const index = source.indexOf(wanted, offset);
    assert.notEqual(index, -1, `${name} is missing ordered scenario snippet: ${snippet}`);
    offset = index + wanted.length;
  }
}

function readSample(sample, relative) {
  return readSourceText(path.join(samplesRoot, sample, relative));
}

function relativePath(base, file) {
  return path.relative(base, file).split(path.sep).join('/');
}

function isAllowedBingoRawSessionCodecFile(relative) {
  return [
    'Bingo.Ts/Shared/Contracts/messages.ts',
    'Bingo.Ts/Server/Session/main.ts'
  ].includes(relative);
}

function isAllowedSampleRawBoundaryFile(relative) {
  return [
    'Bingo.Ts/Server/Api/bingo-api-module.ts',
    'Bingo.Ts/Server/Play/bingo-play-module.ts',
    'Bingo.Ts/Server/Session/bingo-session-module.ts',
    'Bingo.Ts/Server/Play/Infrastructure/ZLink/Matchmaking/redis-bingo-match-queue.ts',
    'TicTacToe.Ts/Server/Configuration/redis-room-route-store.ts'
  ].includes(relative);
}

function isAllowedBingoCodecConfigurationFile(relative) {
  return [
    'Bingo.Ts/Server/Api/bingo-api-module.ts',
    'Bingo.Ts/Server/Play/bingo-play-module.ts',
    'Bingo.Ts/Server/Session/bingo-session-module.ts'
  ].includes(relative);
}

function escapeRegExp(value) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

//  What `npm run verify:samples` would spawn, asked of the gate itself instead of read off
//  its source, so the assertion sees the selection, the order and the per-platform runner
//  the gate actually uses.
function sampleGateInvocations(selection, platform = 'linux') {
  const result = childProcess.spawnSync(
    process.execPath,
    [path.join(workspaceRoot, 'scripts', 'run-samples-gate.js'), '--dry-run', ...selection],
    { cwd: workspaceRoot, encoding: 'utf8', env: { ...process.env, ZLINK_TEST_PLATFORM: platform } }
  );
  assert.equal(result.status, 0, result.stderr);
  return result.stdout.trim().split(/\r?\n/).map((line) => JSON.parse(line));
}
