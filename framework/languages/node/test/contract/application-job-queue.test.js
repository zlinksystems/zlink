const assert = require('node:assert/strict');
const test = require('node:test');
const { holdJobMemory } = require('./helpers/job-memory');
const telemetry = require('./helpers/telemetry-log-capture');
const { logs } = require('@opentelemetry/api-logs');
const {
  TELEMETRY_INSTRUMENTATION_NAME
} = require('../../packages/framework/dist/runtime/diagnostics/message-flow-record');
const telemetryLogger = logs.getLogger(TELEMETRY_INSTRUMENTATION_NAME);

const {
  ApplicationJobQueue,
  jobMemoryLimitBytes,
  nodeEffectiveProcessorCount,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  currentApplicationJobPermit,
  detachApplicationJobPermit,
  releaseApplicationJobPermitBeforeHandler,
  runWithApplicationJobPermit
} = require('../../packages/framework/dist/runtime/application-jobs/application-job-queue-scope');
const {
  ChannelDispatchQueue
} = require('../../packages/framework/dist/runtime/channels/channel-receive-loops');
const {
  ApplicationIngressRecordOwner
} = require('../../packages/framework/dist/runtime/application-jobs/application-ingress-record-owner');
const {
  ZLinkChannelDispatchPipeline
} = require('../../packages/framework/dist/runtime/channels/channel-dispatch-pipeline');
const {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind
} = require('../../packages/framework/dist/contracts/Dispatch/ZLinkDispatchOptions');

function queueWith(maximum, memoryLimitBytes) {
  return new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: maximum }, () => 1n),
    undefined,
    undefined,
    undefined,
    memoryLimitBytes
  );
}

test('local job backlog warns once until every local waiter leaves', async () => {
  await telemetry.observed();
  telemetry.reset();
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 3n }, () => 1n)
  );
  const held = holdJobMemory(queue);
  const warnings = () =>
    telemetry.records.filter(
      (record) => record.eventId === 'zlink.runtime.host.local_job_backlog_exceeded'
    );
  const pending = [];
  const add = (origin) => {
    const stop = new AbortController();
    const completion = queue.acquire(stop.signal, origin).catch((error) => {
      assert.equal(error.name, 'AbortError');
    });
    pending.push({ stop, completion });
    return stop;
  };
  try {
    for (let i = 0; i < 4; i++) add('remote');
    await telemetry.observed();
    assert.equal(warnings().length, 0);
    for (let episode = 1; episode <= 2; episode++) {
      const local = Array.from({ length: 3 }, () => add('local'));
      await telemetry.observed();
      assert.equal(warnings().length, episode - 1);
      const excess = add('local');
      await telemetry.observed();
      assert.equal(warnings().length, episode);
      assert.equal(warnings().at(-1).localWaiters, 4);
      assert.equal(warnings().at(-1).effectiveMaximum, 3);
      assert.equal(warnings().at(-1).severityText, 'WARN');
      excess.abort();
      const repeated = add('local');
      await telemetry.observed();
      assert.equal(warnings().length, episode);
      queue.resetMetrics();
      repeated.abort();
      local.forEach((stop) => stop.abort());
    }
  } finally {
    pending.forEach(({ stop }) => stop.abort());
    await Promise.all(pending.map(({ completion }) => completion));
    held.releaseAfterInternalProcessing();
  }
});

test('local backlog logger failure preserves the waiting acquisition and episode', async () => {
  const emit = telemetryLogger.emit;
  let attempts = 0;
  telemetryLogger.emit = () => {
    attempts++;
    throw new Error('logger failure');
  };
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 1n)
  );
  const held = holdJobMemory(queue);
  const stops = [new AbortController(), new AbortController(), new AbortController()];
  const pending = [];
  try {
    for (const stop of stops) pending.push(queue.acquire(stop.signal, 'local'));
    assert.equal(attempts, 1);
    assert.equal(queue.snapshot().capacityWaiters, 3n);
    held.releaseAfterInternalProcessing();
    const granted = await pending[0];
    assert.equal(granted.origin, 'local');
    granted.releaseAfterInternalProcessing();
    (await pending[1]).releaseAfterInternalProcessing();
    (await pending[2]).releaseAfterInternalProcessing();
    assert.equal(queue.snapshot().capacityWaiters, 0n);
  } finally {
    telemetryLogger.emit = emit;
    stops.forEach((stop) => stop.abort());
    await Promise.allSettled(pending);
    held.releaseAfterInternalProcessing();
  }
});

test('local backlog failure reporter exceptions remain visible', async () => {
  const emit = telemetryLogger.emit;
  const failure = new Error('reporter failure');
  telemetryLogger.emit = () => {
    throw new Error('logger failure');
  };
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 1n),
    undefined,
    undefined,
    () => {
      throw failure;
    }
  );
  const held = holdJobMemory(queue);
  const stop = new AbortController();
  const first = queue.acquire(stop.signal, 'local');
  try {
    const second = queue.acquire(stop.signal, 'local');
    stop.abort();
    await assert.rejects(second, (error) => error === failure);
  } finally {
    telemetryLogger.emit = emit;
    stop.abort();
    await assert.rejects(first, { name: 'AbortError' });
    held.releaseAfterInternalProcessing();
  }
});

for (const origin of ['local', 'remote', 'unpausable']) {
  test(`every job of one ${origin} record counts at once while both limits are reached`, async () => {
    const queue = queueWith(1n);
    const payloadBytes = 300;
    const initial = await queue.acquire(undefined, origin);
    let recordClosed = 0;
    const owner = ApplicationIngressRecordOwner.create(
      queue,
      initial,
      { close: () => recordClosed++ },
      payloadBytes
    );
    const memory = holdJobMemory(queue);
    const baseline = queue.jobMemoryBytes;
    const jobs = [1, 2, 3].map(() => owner.acquire('application'));
    assert.equal(queue.snapshot().capacityWaitCount, 0n);
    assert.equal(queue.snapshot().queuedApplicationJobs, 4n);
    assert.equal(queue.jobMemoryBytes - baseline, 3 * (4096 + 2 * payloadBytes));
    assert.equal(queue.unpausableCount, origin === 'unpausable' ? 3 : 0);
    jobs[0].releaseBeforeHandler();
    // A job that ends before its handler is subtracted once.
    jobs[1].releaseAfterInternalProcessing();
    jobs[1].releaseBeforeHandler();
    assert.equal(queue.jobMemoryBytes - baseline, 4096 + 2 * payloadBytes);
    for (const job of jobs) job.close();
    assert.equal(recordClosed, 0);
    owner.close();
    assert.equal(recordClosed, 1);
    memory.releaseAfterInternalProcessing();
    assert.equal(queue.jobMemoryBytes, 0);
    assert.equal(queue.unpausableCount, 0);
    assert.equal(queue.snapshot().permitsInUse, 0n);
  });
}

test('normal ingress owner close does not construct an Error', () => {
  const permit = { origin: 'remote', releaseAfterInternalProcessing() {} };
  const owner = ApplicationIngressRecordOwner.create({}, permit, { close() {} }, 0);
  const OriginalError = global.Error;
  let errors = 0;
  global.Error = new Proxy(OriginalError, {
    construct(target, args, newTarget) {
      errors++;
      return Reflect.construct(target, args, newTarget);
    }
  });
  try {
    owner.close();
    owner.close();
  } finally {
    global.Error = OriginalError;
  }
  assert.equal(errors, 0);
});

test('a closed ingress owner makes no further job', async () => {
  const queue = queueWith(1n);
  const owner = ApplicationIngressRecordOwner.create(
    queue,
    await queue.acquire(undefined, 'unpausable'),
    { close() {} },
    0
  );
  const first = owner.takeInitial('application');
  owner.close();
  assert.throws(() => owner.acquire('application'), {
    name: 'AbortError',
    message: 'Application ingress record owner is closed.'
  });
  first.close();
  assert.equal(queue.snapshot().permitsInUse, 0n);
  assert.equal(queue.unpausableCount, 0);
});

for (const profile of ['constructor', '__proto__']) {
  test(`application job queue rejects inherited profile ${profile} before resolving processors`, () => {
    for (const maxQueuedApplicationJobs of [undefined, 1n]) {
      let processorReads = 0;
      assert.throws(
        () =>
          resolveApplicationJobQueueConfiguration({ profile, maxQueuedApplicationJobs }, () => {
            processorReads++;
            return 1n;
          }),
        {
          name: 'TypeError',
          message: 'applicationJobQueueProfile must be a supported profile.'
        }
      );
      assert.equal(processorReads, 0);
    }
  });
}

test('application job queue resolves the exact profile matrix and manual override', () => {
  const expected = new Map([
    ['compact', 32n],
    ['low_latency', 64n],
    ['balanced', 128n],
    ['throughput', 256n]
  ]);

  for (const processors of [4n, 8n, 16n]) {
    for (const [profile, perProcessor] of expected) {
      assert.deepEqual(
        resolveApplicationJobQueueConfiguration({ profile }, () => processors),
        {
          configuredProfile: profile,
          configuredManualMax: undefined,
          configuredPauseThresholdPercent: 80,
          configuredResumeThresholdPercent: 60,
          effectiveProcessorCount: processors,
          effectiveMaxQueuedApplicationJobs: perProcessor * processors,
          pausePermitCount: (perProcessor * processors * 80n + 99n) / 100n,
          resumePermitCount: (perProcessor * processors * 60n) / 100n
        }
      );
    }
  }

  assert.deepEqual(
    resolveApplicationJobQueueConfiguration(
      { profile: 'throughput', maxQueuedApplicationJobs: 17n },
      () => 8n
    ),
    {
      configuredProfile: 'throughput',
      configuredManualMax: 17n,
      configuredPauseThresholdPercent: 80,
      configuredResumeThresholdPercent: 60,
      effectiveProcessorCount: 8n,
      effectiveMaxQueuedApplicationJobs: 17n,
      pausePermitCount: 14n,
      resumePermitCount: 10n
    }
  );

  for (const invalid of [0n, -1n, 2_147_483_648n]) {
    assert.throws(
      () =>
        resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: invalid }, () => 8n),
      /maxQueuedApplicationJobs/u
    );
  }
});

test('effective processor count includes cgroup quota and explicit executor candidates', () => {
  const v2Files = new Map([['/sys/fs/cgroup/cpu.max', '250000 100000']]);
  assert.equal(
    nodeEffectiveProcessorCount(8, 16, (path) => v2Files.get(path)),
    2n
  );

  const fractionalQuota = new Map([['/sys/fs/cgroup/cpu.max', '50000 100000']]);
  assert.equal(
    nodeEffectiveProcessorCount(undefined, 16, (path) => fractionalQuota.get(path)),
    1n
  );

  const v1Files = new Map([
    ['/sys/fs/cgroup/cpu.max', 'max 100000'],
    ['/sys/fs/cgroup/cpu/cpu.cfs_quota_us', '600000'],
    ['/sys/fs/cgroup/cpu/cpu.cfs_period_us', '100000']
  ]);
  assert.equal(
    nodeEffectiveProcessorCount(4, 16, (path) => v1Files.get(path)),
    4n
  );
});

test('application job queue hands a released permit to the oldest live waiter', async () => {
  let now = 0;
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 8n),
    () => now
  );

  const first = await queue.acquire(undefined, 'unpausable');
  first.markApplicationQueued(0);
  assert.deepEqual(queue.snapshot(), {
    configuredProfile: 'balanced',
    configuredManualMax: 1n,
    configuredPauseThresholdPercent: 80,
    configuredResumeThresholdPercent: 60,
    effectiveProcessorCount: 8n,
    effectiveMaxQueuedApplicationJobs: 1n,
    pausePermitCount: 1n,
    resumePermitCount: 0n,
    reservedSupplyPermits: 0n,
    queuedApplicationJobs: 1n,
    permitsInUse: 1n,
    peakPermitsInUse: 1n,
    capacityWaiters: 0n,
    capacityWaitCount: 0n,
    capacityWaitDurationSeconds: 0,
    pressureState: 'paused',
    currentPauseDurationSeconds: 0,
    runningTransitionCount: 0n,
    pausedTransitionCount: 1n,
    cumulativePauseDurationSeconds: 0,
    flowStateConfigFailureCount: 0n
  });

  const order = [];
  const secondPending = queue.acquire(undefined, 'unpausable').then((permit) => {
    order.push('second');
    return permit;
  });
  const thirdController = new AbortController();
  const thirdPending = queue.acquire(thirdController.signal, 'unpausable').then(
    () => order.push('third'),
    () => order.push('third-cancelled')
  );
  await Promise.resolve();
  assert.equal(queue.snapshot().capacityWaiters, 2n);

  now = 250;
  first.releaseBeforeHandler();
  const second = await secondPending;
  assert.deepEqual(order, ['second']);
  assert.equal(queue.snapshot().reservedSupplyPermits, 1n);
  assert.equal(queue.snapshot().permitsInUse, 1n);
  assert.equal(queue.snapshot().capacityWaitCount, 2n);
  assert.equal(queue.snapshot().capacityWaitDurationSeconds, 0.25);

  thirdController.abort(new Error('cancel oldest waiter'));
  await thirdPending;
  assert.deepEqual(order, ['second', 'third-cancelled']);
  assert.equal(queue.snapshot().capacityWaiters, 0n);

  second.releaseAfterInternalProcessing();
  assert.equal(queue.snapshot().permitsInUse, 0n);
  assert.equal(queue.snapshot().reservedSupplyPermits, 0n);
  assert.equal(queue.snapshot().queuedApplicationJobs, 0n);
});

test('application job queue reset keeps gauges and rebases the peak', async () => {
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 2n }, () => 8n)
  );
  const first = await queue.acquire(undefined, 'remote');
  const second = await queue.acquire(undefined, 'remote');
  first.markApplicationQueued(0);
  second.markApplicationQueued(0);

  queue.resetMetrics();
  const reset = queue.snapshot();
  assert.equal(reset.queuedApplicationJobs, 2n);
  assert.equal(reset.permitsInUse, 2n);
  assert.equal(reset.peakPermitsInUse, 2n);
  assert.equal(reset.capacityWaitCount, 0n);
  assert.equal(reset.capacityWaitDurationSeconds, 0);

  first.releaseBeforeHandler();
  second.releaseBeforeHandler();
});

test('capacity waiter metrics stay in the epoch where the wait started', async () => {
  let now = 100;
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 1n),
    () => now
  );
  const active = await queue.acquire(undefined, 'unpausable');
  const waiter = queue.acquire(undefined, 'unpausable');
  assert.equal(queue.snapshot().capacityWaitCount, 1n);

  now = 400;
  queue.resetMetrics();
  now = 900;
  active.releaseAfterInternalProcessing();
  const granted = await waiter;

  assert.equal(queue.snapshot().capacityWaitCount, 0n);
  assert.equal(queue.snapshot().capacityWaitDurationSeconds, 0);
  granted.releaseAfterInternalProcessing();
});

test('application job queue validates hysteresis and uses exact ceil/floor permit counts', () => {
  assert.deepEqual(
    resolveApplicationJobQueueConfiguration(
      {
        maxQueuedApplicationJobs: 7n,
        pauseThresholdPercent: 80,
        resumeThresholdPercent: 60
      },
      () => 1n
    ),
    {
      configuredProfile: 'balanced',
      configuredManualMax: 7n,
      configuredPauseThresholdPercent: 80,
      configuredResumeThresholdPercent: 60,
      effectiveProcessorCount: 1n,
      effectiveMaxQueuedApplicationJobs: 7n,
      pausePermitCount: 6n,
      resumePermitCount: 4n
    }
  );

  for (const options of [
    { pauseThresholdPercent: 0 },
    { pauseThresholdPercent: 101 },
    { pauseThresholdPercent: 80.5 },
    { resumeThresholdPercent: -1 },
    { resumeThresholdPercent: 100 },
    { resumeThresholdPercent: 60.5 },
    { pauseThresholdPercent: 60, resumeThresholdPercent: 60 }
  ]) {
    assert.throws(() => resolveApplicationJobQueueConfiguration(options, () => 1n));
  }
});

test('pressure counts waiting jobs without reservations and resets only epoch metrics', async () => {
  let now = 0;
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration(
      {
        maxQueuedApplicationJobs: 5n,
        pauseThresholdPercent: 80,
        resumeThresholdPercent: 40
      },
      () => 1n
    ),
    () => now
  );
  const states = [];
  const unregister = queue.onPressureStateChange((state, sequence) => {
    states.push({ state, sequence });
  });
  const permits = [];
  for (let index = 0; index < 4; index += 1) permits.push(await queue.acquire(undefined, 'remote'));
  assert.equal(queue.snapshot().pressureState, 'running');
  assert.deepEqual(states, []);
  for (const permit of permits) permit.markApplicationQueued(0);
  assert.equal(queue.snapshot().pressureState, 'paused');
  assert.deepEqual(states, [{ state: 'paused', sequence: 1n }]);

  now = 2_000;
  assert.equal(queue.snapshot().currentPauseDurationSeconds, 2);
  assert.equal(queue.snapshot().cumulativePauseDurationSeconds, 2);
  queue.recordFlowStateConfigFailure();
  queue.resetMetrics();
  assert.equal(queue.snapshot().pressureState, 'paused');
  assert.equal(queue.snapshot().currentPauseDurationSeconds, 2);
  assert.equal(queue.snapshot().cumulativePauseDurationSeconds, 0);
  assert.equal(queue.snapshot().flowStateConfigFailureCount, 0n);

  now = 3_000;
  permits.pop().releaseAfterInternalProcessing();
  assert.equal(queue.snapshot().pressureState, 'paused');
  permits.pop().releaseAfterInternalProcessing();
  assert.equal(queue.snapshot().pressureState, 'running');
  assert.equal(queue.snapshot().cumulativePauseDurationSeconds, 1);
  assert.deepEqual(states, [
    { state: 'paused', sequence: 1n },
    { state: 'running', sequence: 2n }
  ]);
  unregister();
  for (const permit of permits) permit.releaseAfterInternalProcessing();
});

test('one application job queue controller owns channel and raw receive-flow targets', async () => {
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration(
      {
        maxQueuedApplicationJobs: 2n,
        pauseThresholdPercent: 50,
        resumeThresholdPercent: 0
      },
      () => 1n
    )
  );
  const channel = {};
  const raw = {};
  const states = [];
  assert.equal(
    queue.registerReceiveFlowTarget(channel, (state) => states.push(`channel:${state}`)),
    true
  );
  assert.equal(
    queue.registerReceiveFlowTarget(raw, (state) => states.push(`raw:${state}`)),
    true
  );
  assert.deepEqual(states, ['channel:running', 'raw:running']);

  const permit = await queue.acquire(undefined, 'remote');
  permit.markApplicationQueued(0);
  assert.deepEqual(states, ['channel:running', 'raw:running', 'channel:paused', 'raw:paused']);

  queue.unregisterReceiveFlowTarget(channel);
  permit.releaseAfterInternalProcessing();
  assert.deepEqual(states, [
    'channel:running',
    'raw:running',
    'channel:paused',
    'raw:paused',
    'raw:running'
  ]);
  queue.unregisterReceiveFlowTarget(raw);
});

test('receive-flow target may unregister reentrantly during a queue transition', async () => {
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration(
      {
        maxQueuedApplicationJobs: 1n,
        pauseThresholdPercent: 100,
        resumeThresholdPercent: 0
      },
      () => 1n
    )
  );
  const target = {};
  const states = [];
  queue.registerReceiveFlowTarget(target, (state) => {
    states.push(state);
    if (state === 'paused') queue.unregisterReceiveFlowTarget(target);
  });

  const permit = await queue.acquire(undefined, 'remote');
  permit.markApplicationQueued(0);
  permit.releaseAfterInternalProcessing();
  assert.deepEqual(states, ['running', 'paused']);
});

test('initial receive-flow application fences a reentrant public unregister', () => {
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 1n)
  );
  const target = {};
  const states = [];
  assert.throws(
    () =>
      queue.registerReceiveFlowTarget(target, (state) => {
        states.push(state);
        queue.unregisterReceiveFlowTarget(target);
      }),
    /controller is disposed/
  );
  assert.deepEqual(states, ['running']);
  assert.equal(
    queue.registerReceiveFlowTarget(target, (state) => states.push(`replacement:${state}`)),
    true
  );
  queue.unregisterReceiveFlowTarget(target);
  assert.deepEqual(states, ['running', 'replacement:running']);
});

test('application job permit stays queued until the first user callback instruction', async () => {
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 8n)
  );
  const permit = await queue.acquire(undefined, 'remote');
  permit.markApplicationQueued(0);

  await runWithApplicationJobPermit(permit, async () => {
    assert.equal(queue.snapshot().queuedApplicationJobs, 1n);
    releaseApplicationJobPermitBeforeHandler();
    assert.equal(queue.snapshot().queuedApplicationJobs, 0n);
  });

  assert.equal(queue.snapshot().permitsInUse, 0n);
});

test('channel dispatch retains its permit through decode and filters until handler entry', async () => {
  for (const filtered of [false, true]) {
    const queue = new ApplicationJobQueue(
      resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 8n)
    );
    const permit = await queue.acquire(undefined, 'remote');
    permit.markApplicationQueued(0);
    const observations = [];
    const failures = [];

    const pipeline = new ZLinkChannelDispatchPipeline({
      dispatchErrors: {
        flow: {
          flowCreationEnabled: () => false,
          begin: () => undefined
        },
        report(record) {
          failures.push(record);
        }
      },
      surface: ZLinkDispatchErrorSurface.Channel,
      channelName: 'permit-channel',
      ...(filtered
        ? {
            filters: [
              {
                async invoke(_context, next) {
                  observations.push('filter');
                  assert.equal(queue.snapshot().queuedApplicationJobs, 1n);
                  await next();
                }
              }
            ]
          }
        : {})
    });

    await runWithApplicationJobPermit(permit, () =>
      pipeline.dispatchOneWay({
        fields: {
          messageKind: ZLinkDispatchMessageKind.Send,
          packetName: 'permit.packet'
        },
        envelope: {
          header: {
            contentType: 'application/x-test',
            channelName: 'permit-channel',
            messageName: 'permit.packet'
          },
          payload: Buffer.from('{"value":"decoded"}')
        },
        codecs: {
          serializers: new Map([
            [
              'application/x-test',
              {
                deserialize() {
                  observations.push('decode');
                  assert.equal(queue.snapshot().queuedApplicationJobs, 1n);
                  return { value: 'decoded' };
                }
              }
            ]
          ])
        },
        handler: {
          handle(message) {
            assert.equal(queue.snapshot().queuedApplicationJobs, 0n);
            observations.push('handler');
            assert.equal(message.value, 'decoded');
          }
        },
        context: {
          channelName: 'permit-channel',
          contentType: 'application/x-test',
          packetName: 'permit.packet',
          metadata: new Map()
        }
      })
    );

    assert.deepEqual(failures, []);
    assert.deepEqual(
      observations,
      filtered ? ['filter', 'decode', 'handler'] : ['decode', 'handler']
    );
    assert.equal(queue.snapshot().permitsInUse, 0n);
  }
});

test('channel decode and filter rejection retain the permit until dispatch cleanup', async () => {
  const createQueue = () =>
    new ApplicationJobQueue(
      resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 8n)
    );
  const dispatchErrors = (report) => ({
    flow: {
      flowCreationEnabled: () => false,
      begin: () => undefined
    },
    report
  });
  const dispatch = (payload, handle) => ({
    fields: {
      messageKind: ZLinkDispatchMessageKind.Send,
      packetName: 'permit.packet'
    },
    envelope: {
      header: {
        contentType: 'application/json',
        channelName: 'permit-channel',
        messageName: 'permit.packet'
      },
      payload: Buffer.from(payload)
    },
    handler: { handle },
    context: {
      channelName: 'permit-channel',
      contentType: 'application/json',
      packetName: 'permit.packet',
      metadata: new Map()
    }
  });

  const decodeQueue = createQueue();
  const decodePermit = await decodeQueue.acquire(undefined, 'remote');
  decodePermit.markApplicationQueued(0);
  const queuedAtDecodeFailure = [];
  const decodePipeline = new ZLinkChannelDispatchPipeline({
    dispatchErrors: dispatchErrors((record) => {
      queuedAtDecodeFailure.push(decodeQueue.snapshot().queuedApplicationJobs);
      assert.equal(record.action, 'drop');
    }),
    surface: ZLinkDispatchErrorSurface.Channel,
    channelName: 'permit-channel'
  });
  await runWithApplicationJobPermit(decodePermit, () =>
    decodePipeline.dispatchOneWay(
      dispatch('{broken', () => assert.fail('decode failure invoked the handler'))
    )
  );
  assert.deepEqual(queuedAtDecodeFailure, [1n]);
  assert.equal(decodeQueue.snapshot().permitsInUse, 0n);

  const filterQueue = createQueue();
  const filterPermit = await filterQueue.acquire(undefined, 'remote');
  filterPermit.markApplicationQueued(0);
  let handlerCalls = 0;
  const filterPipeline = new ZLinkChannelDispatchPipeline({
    dispatchErrors: dispatchErrors(() => assert.fail('filter rejection reported a dispatch error')),
    surface: ZLinkDispatchErrorSurface.Channel,
    channelName: 'permit-channel',
    filters: [
      {
        async invoke() {
          assert.equal(filterQueue.snapshot().queuedApplicationJobs, 1n);
        }
      }
    ]
  });
  await runWithApplicationJobPermit(filterPermit, async () => {
    await filterPipeline.dispatchOneWay(
      dispatch('{"value":"filtered"}', () => {
        handlerCalls += 1;
      })
    );
    assert.equal(filterQueue.snapshot().queuedApplicationJobs, 1n);
  });
  assert.equal(handlerCalls, 0);
  assert.equal(filterQueue.snapshot().permitsInUse, 0n);
});

function permitReleaseCounter(permit) {
  let releases = 0;
  const release = permit.releaseAfterInternalProcessing.bind(permit);
  permit.releaseAfterInternalProcessing = () => {
    const wasReleased = permit.isReleased;
    release();
    if (!wasReleased && permit.isReleased) releases += 1;
  };
  return () => releases;
}

function terminalRequestDispatch(correlationId, writeError, options = {}) {
  return {
    fields: {
      messageKind: ZLinkDispatchMessageKind.Request,
      packetName: 'permit.request',
      correlationId
    },
    envelope: {
      header: {
        contentType: 'application/json',
        channelName: 'permit-channel',
        messageName: 'permit.request',
        correlationId
      },
      payload: Buffer.from('{}')
    },
    ...(options.decodePayload === undefined ? {} : { decodePayload: options.decodePayload }),
    ...(options.handler === undefined ? {} : { handler: options.handler }),
    context: {
      channelName: 'permit-channel',
      contentType: 'application/json',
      packetName: 'permit.request',
      correlationId,
      metadata: new Map()
    },
    missingHandlerMessage: 'No request handler is registered.',
    encodeReply: () => [],
    submitReply: () => undefined,
    writeError
  };
}

async function assertRequestFailureReleasesBeforeReply({
  handler,
  filters,
  decodePayload,
  malformed
}) {
  const queue = queueWith(1n);
  const permit = await queue.acquire(undefined, 'remote');
  permit.markApplicationQueued(0);
  const releaseCount = permitReleaseCounter(permit);
  const observations = [];
  const dispatchErrors = {
    flow: { flowCreationEnabled: () => false, begin: () => undefined },
    report() {}
  };
  const pipeline = new ZLinkChannelDispatchPipeline({
    dispatchErrors,
    surface: ZLinkDispatchErrorSurface.Channel,
    channelName: 'permit-channel',
    ...(filters === undefined ? {} : { filters })
  });
  const dispatch = terminalRequestDispatch('failure-correlation', (error) => {
    assert.equal(queue.snapshot().permitsInUse, 0n);
    observations.push({
      error,
      currentPermit: currentApplicationJobPermit(),
      permitsInUse: queue.snapshot().permitsInUse
    });
  }, { handler, decodePayload });
  const dispatchQueue = new ChannelDispatchQueue();
  dispatchQueue.enqueue({
    permit,
    run: () =>
      malformed
        ? pipeline.dispatchMalformed({
            info: { messageName: 'permit.request', correlationId: 'failure-correlation' },
            error: new Error('malformed request'),
            transportRequest: true,
            writeProtocolError: (error) => {
              assert.equal(queue.snapshot().permitsInUse, 0n);
              observations.push({
                error,
                currentPermit: currentApplicationJobPermit(),
                permitsInUse: queue.snapshot().permitsInUse
              });
            }
          })
        : pipeline.dispatchRequest(dispatch),
    finish() {}
  });

  await dispatchQueue.waitForIdle();
  assert.equal(observations.length, 1);
  assert.strictEqual(observations[0].currentPermit, permit);
  assert.equal(observations[0].permitsInUse, 0n);
  assert.equal(releaseCount(), 1);
  assert.equal(queue.snapshot().permitsInUse, 0n);
}

for (const scenario of [
  { name: 'handler is missing', options: {} },
  { name: 'envelope is malformed', options: { malformed: true } },
  {
    name: 'request body cannot be decoded',
    options: { decodePayload: () => { throw new Error('decode failed'); } }
  },
  {
    name: 'filter throws synchronously',
    options: {
      filters: [{ invoke() { throw new Error('filter failed'); } }],
      handler: { handle() {} }
    }
  },
  {
    name: 'filter throws asynchronously',
    options: {
      filters: [{ async invoke() { await Promise.resolve(); throw new Error('filter failed'); } }],
      handler: { handle() {} }
    }
  },
  {
    name: 'filter does not call next synchronously',
    options: { filters: [{ invoke() {} }], handler: { handle() {} } }
  },
  {
    name: 'filter does not call next asynchronously',
    options: {
      filters: [{ async invoke() { await Promise.resolve(); } }],
      handler: { handle() {} }
    }
  },
  {
    name: 'handler fails after it starts',
    options: {
      handler: {
        async handle() {
          await Promise.resolve();
          throw new Error('handler failed');
        }
      }
    }
  }
]) {
  test(`request failure releases its permit before the reply: ${scenario.name}`, async () => {
    await assertRequestFailureReleasesBeforeReply(scenario.options);
  });
}

test('overlapping async filter failures keep each dispatch permit in its own context', async () => {
  // The permit context is installed for dispatch's synchronous part; this test also
  // verifies that each async continuation retains its own record permit after await.
  const queue = queueWith(2n);
  const firstPermit = await queue.acquire(undefined, 'remote');
  const secondPermit = await queue.acquire(undefined, 'remote');
  firstPermit.markApplicationQueued(0);
  secondPermit.markApplicationQueued(0);
  const firstReleaseCount = permitReleaseCounter(firstPermit);
  const secondReleaseCount = permitReleaseCounter(secondPermit);
  const deferred = () => {
    let resolve;
    const promise = new Promise((done) => { resolve = done; });
    return { promise, resolve };
  };
  const firstGate = deferred();
  const secondGate = deferred();
  const entered = deferred();
  const firstReplyWritten = deferred();
  const seen = [];
  let enteredCount = 0;
  const dispatchQueue = new ChannelDispatchQueue();
  const pipeline = new ZLinkChannelDispatchPipeline({
    dispatchErrors: {
      flow: { flowCreationEnabled: () => false, begin: () => undefined },
      report() {}
    },
    surface: ZLinkDispatchErrorSurface.Channel,
    channelName: 'permit-channel',
    filters: [{
      async invoke(context) {
        enteredCount += 1;
        if (enteredCount === 2) entered.resolve();
        await (context.correlationId === 'first' ? firstGate.promise : secondGate.promise);
        if (context.correlationId === 'first') throw new Error('first filter failed');
      }
    }]
  });
  const enqueue = (permit, correlationId) => {
    dispatchQueue.enqueue({
      permit,
      run: () =>
        pipeline.dispatchRequest(
          terminalRequestDispatch(
            correlationId,
            (error) => {
              const currentPermit = currentApplicationJobPermit();
              const otherPermit = correlationId === 'first' ? secondPermit : firstPermit;
              assert.strictEqual(
                currentPermit,
                correlationId === 'first' ? firstPermit : secondPermit
              );
              assert.equal(currentPermit.isReleased, true);
              assert.equal(otherPermit.isReleased, correlationId === 'second');
              seen.push({
                correlationId,
                error,
                currentPermit: currentApplicationJobPermit(),
                permitsInUse: queue.snapshot().permitsInUse
              });
              if (correlationId === 'first') firstReplyWritten.resolve();
            },
            { handler: { handle() {} } }
          )
        ),
      finish() {}
    });
  };
  enqueue(firstPermit, 'first');
  enqueue(secondPermit, 'second');
  await entered.promise;
  firstGate.resolve();
  await firstReplyWritten.promise;
  secondGate.resolve();
  await dispatchQueue.waitForIdle();

  assert.deepEqual(seen.map(({ correlationId }) => correlationId), ['first', 'second']);
  assert.strictEqual(seen[0].currentPermit, firstPermit);
  assert.strictEqual(seen[1].currentPermit, secondPermit);
  assert.equal(seen[0].permitsInUse, 1n);
  assert.equal(seen[1].permitsInUse, 0n);
  assert.equal(firstReleaseCount(), 1);
  assert.equal(secondReleaseCount(), 1);
  assert.equal(queue.snapshot().permitsInUse, 0n);
});

test('detached exact-target turn retains its ingress permit until callback start', async () => {
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 8n)
  );
  let retainedCloseCount = 0;
  const owner = ApplicationIngressRecordOwner.create(
    queue,
    await queue.acquire(undefined, 'unpausable'),
    {
      close: () => {
        retainedCloseCount += 1;
      }
    },
    0
  );
  const applicationJob = owner.takeInitial('application');
  owner.close();

  const detached = await runWithApplicationJobPermit(applicationJob, () =>
    detachApplicationJobPermit()
  );
  assert.ok(detached);

  applicationJob.close();
  assert.equal(queue.snapshot().queuedApplicationJobs, 1n);
  assert.equal(queue.snapshot().permitsInUse, 1n);
  assert.equal(retainedCloseCount, 0);

  const nextPending = queue.acquire(undefined, 'unpausable');
  await Promise.resolve();
  assert.equal(queue.snapshot().capacityWaiters, 1n);

  detached.releaseBeforeHandler();
  const next = await nextPending;
  assert.equal(retainedCloseCount, 0);
  assert.equal(queue.snapshot().reservedSupplyPermits, 1n);

  detached.releaseAfterInternalProcessing();
  assert.equal(retainedCloseCount, 1);

  next.releaseAfterInternalProcessing();
  assert.equal(queue.snapshot().permitsInUse, 0n);
});

// Provider bootstrap is test setup; message handling itself never waits for it.
test.beforeEach(async () => telemetry.observed());
test.after(() => telemetry.close());

test('job memory uses five percent of known Core memory with byte floor and ceiling', () => {
  const ceiling = 512 * 1024 * 1024;
  assert.equal(jobMemoryLimitBytes(), ceiling);
  assert.equal(jobMemoryLimitBytes(0n), ceiling);
  assert.equal(jobMemoryLimitBytes(19n), 1);
  assert.equal(jobMemoryLimitBytes(123459n), 6172);
  assert.equal(jobMemoryLimitBytes(64n * 1024n ** 3n), ceiling);
});

const SOURCES = ['local', 'remote', 'unpausable'];

for (const [size, payloadBytes] of [
  ['small', 2],
  ['large', 1024 * 1024]
]) {
  test(`a ${size} payload at the job memory limit stops every source until it leaves`, async () => {
    // One byte below the job still grants; the job itself reaches the limit.
    const jobBytes = 4096 + 2 * payloadBytes;
    const queue = queueWith(100n, jobBytes);
    const open = await queue.acquire(undefined, 'remote');
    open.markApplicationQueued(payloadBytes);
    assert.equal(queue.jobMemoryBytes, jobBytes);
    const order = [];
    const waiting = SOURCES.map((origin) =>
      queue.acquire(undefined, origin).then((permit) => {
        order.push(origin);
        return permit;
      })
    );
    assert.equal(queue.snapshot().capacityWaiters, 3n);
    open.releaseBeforeHandler();
    assert.equal(queue.snapshot().capacityWaiters, 0n);
    for (const permit of await Promise.all(waiting)) permit.releaseAfterInternalProcessing();
    assert.deepEqual(order, SOURCES);
    assert.equal(queue.jobMemoryBytes, 0);
  });
}

test('a permit granted below the limit may take job memory past it', async () => {
  const queue = queueWith(100n, 5000);
  const rotation = queue.createReceiveRotation(3, 'remote');
  rotation.reserve();
  const received = [rotation.take(), rotation.take(), rotation.take()];
  for (const permit of received) permit.markApplicationQueued(1000);
  assert.equal(queue.jobMemoryBytes, 3 * 6096);
  rotation.releaseUnused();
  rotation.reserve();
  assert.equal(rotation.take(), undefined);
  for (const permit of received) permit.releaseBeforeHandler();
  rotation.reserve();
  assert.notEqual(rotation.take(), undefined);
  rotation.releaseUnused();
});

test('waiting jobs past the maximum stop only the sources that cannot be paused', async () => {
  const queue = queueWith(2n);
  const jobs = [];
  for (let index = 0; index < 5; index += 1) {
    const permit = await queue.acquire(undefined, index % 2 === 0 ? 'remote' : 'local');
    permit.markApplicationQueued(0);
    jobs.push(permit);
  }
  assert.equal(queue.snapshot().queuedApplicationJobs, 5n);
  assert.equal(queue.snapshot().pressureState, 'paused');
  // Jobs of other sources do not use up the combined count.
  const stream = await queue.acquire(undefined, 'unpausable');
  const fanout = await queue.acquire(undefined, 'unpausable');
  assert.equal(queue.unpausableCount, 2);
  const third = queue.acquire(undefined, 'unpausable');
  assert.equal(queue.snapshot().capacityWaiters, 1n);
  const remote = await queue.acquire(undefined, 'remote');
  remote.releaseAfterInternalProcessing();
  stream.markApplicationQueued(0);
  assert.equal(queue.unpausableCount, 2);
  assert.equal(queue.snapshot().capacityWaiters, 1n);
  stream.releaseBeforeHandler();
  (await third).releaseAfterInternalProcessing();
  fanout.releaseAfterInternalProcessing();
  for (const job of jobs) job.releaseBeforeHandler();
  assert.equal(queue.unpausableCount, 0);
  assert.equal(queue.snapshot().permitsInUse, 0n);
});

test('sources reserving at the same time never pass the combined maximum', () => {
  const queue = queueWith(5n);
  const rotations = [4, 4, 4].map((size) => queue.createReceiveRotation(size, 'unpausable'));
  for (const rotation of rotations) rotation.reserve();
  assert.equal(queue.unpausableCount, 5);
  const taken = rotations.map((rotation) => {
    let count = 0;
    while (rotation.take() !== undefined) count += 1;
    return count;
  });
  assert.deepEqual(taken, [4, 1, 0]);
});

test('the oldest source that may run gets the permit and a blocked one keeps its turn', async () => {
  const queue = queueWith(1n, 4096);
  const memory = queue.takeResident('remote');
  memory.markApplicationQueued(0);
  const stream = queue.takeResident('unpausable');
  const order = [];
  const waiting = [
    ['fanout', 'unpausable'],
    ['mesh', 'remote'],
    ['pubsub', 'unpausable'],
    ['server', 'remote']
  ].map(([name, origin]) =>
    queue.acquire(undefined, origin).then((permit) => {
      order.push(name);
      return permit;
    })
  );
  // Job memory opens while the combined count is still full.
  memory.releaseBeforeHandler();
  const [mesh, server] = await Promise.all([waiting[1], waiting[3]]);
  assert.deepEqual(order, ['mesh', 'server']);
  assert.equal(queue.snapshot().capacityWaiters, 2n);
  stream.releaseAfterInternalProcessing();
  (await waiting[0]).releaseAfterInternalProcessing();
  (await waiting[2]).releaseAfterInternalProcessing();
  assert.deepEqual(order, ['mesh', 'server', 'fanout', 'pubsub']);
  mesh.releaseAfterInternalProcessing();
  server.releaseAfterInternalProcessing();
  assert.equal(queue.unpausableCount, 0);
});

test('cancelling the oldest waiter passes its turn to the next one', async () => {
  const queue = queueWith(1n);
  const held = await queue.acquire(undefined, 'unpausable');
  const stop = new AbortController();
  const cancelled = queue.acquire(stop.signal, 'unpausable');
  const next = queue.acquire(undefined, 'unpausable');
  stop.abort(new Error('source closed'));
  await assert.rejects(cancelled, /source closed/);
  assert.equal(queue.snapshot().capacityWaiters, 1n);
  held.releaseAfterInternalProcessing();
  (await next).releaseAfterInternalProcessing();
  assert.equal(queue.snapshot().capacityWaiters, 0n);
});

test('a source resumed with a permit cannot take the next waiter turn', () => {
  const queue = queueWith(3n, 4096);
  const held = holdJobMemory(queue);
  const order = [];
  const record = (name) => (permit) => {
    order.push(name);
    if (name === 'first') {
      const immediate = queue.acquireOrResume(record('new'), assert.fail, undefined, 'local');
      assert.equal(immediate, undefined);
    }
    permit.releaseAfterInternalProcessing();
  };
  queue.acquireOrResume(record('first'), assert.fail, undefined, 'remote');
  queue.acquireOrResume(record('second'), assert.fail, undefined, 'local');
  held.releaseAfterInternalProcessing();
  assert.deepEqual(order, ['first', 'second', 'new']);
});

test('the last combined slot returned without a record goes to the waiting source', async () => {
  for (const memoryFull of [false, true]) {
    const queue = queueWith(1n);
    const rotation = queue.createReceiveRotation(1, 'unpausable');
    rotation.reserve();
    const waiting = queue.acquire(undefined, 'unpausable');
    const memory = memoryFull ? holdJobMemory(queue) : undefined;
    rotation.releaseUnused();
    assert.equal(queue.snapshot().capacityWaiters, memoryFull ? 1n : 0n);
    memory?.releaseBeforeHandler();
    assert.equal(queue.snapshot().capacityWaiters, 0n);
    (await waiting).releaseAfterInternalProcessing();
    assert.equal(queue.unpausableCount, 0);
  }
});

test('job metrics reserve only for sources that cannot be paused', async () => {
  const queue = queueWith(4n);
  const read = () => {
    const { reservedSupplyPermits, queuedApplicationJobs, permitsInUse, peakPermitsInUse } =
      queue.snapshot();
    return [reservedSupplyPermits, queuedApplicationJobs, permitsInUse, peakPermitsInUse].map(
      Number
    );
  };
  const rotation = queue.createReceiveRotation(64, 'remote');
  rotation.reserve();
  const local = await queue.acquire(undefined, 'local');
  assert.deepEqual(read(), [0, 0, 0, 0]);
  const stream = await queue.acquire(undefined, 'unpausable');
  assert.deepEqual(read(), [1, 0, 1, 1]);
  const remote = rotation.take();
  remote.markApplicationQueued(0);
  local.markApplicationQueued(0);
  stream.markApplicationQueued(0);
  assert.deepEqual(read(), [0, 3, 3, 3]);
  for (const permit of [remote, local, stream]) permit.releaseBeforeHandler();
  rotation.releaseUnused();
  assert.deepEqual(read(), [0, 0, 0, 3]);
});

test('a host without records keeps RUNNING even with a maximum of one', async () => {
  const queue = queueWith(1n);
  const applied = [];
  queue.registerReceiveFlowTarget({}, (state) => applied.push(state));
  for (let round = 0; round < 3; round += 1) {
    const supply = await queue.acquire(undefined, 'unpausable');
    supply.releaseAfterInternalProcessing();
    const rotation = queue.createReceiveRotation(64, 'remote');
    rotation.reserve();
    rotation.releaseUnused();
  }
  assert.deepEqual(applied, ['running']);
  assert.equal(queue.snapshot().pausedTransitionCount, 0n);
});

test('pressure pauses at 80 percent, resumes at 60 percent and applies in the changing flow', () => {
  const queue = queueWith(10n);
  const applied = [];
  queue.registerReceiveFlowTarget({}, (state) => applied.push(state));
  const jobs = Array.from({ length: 12 }, () => queue.takeResident('remote'));
  // Permits held before a record arrives are not waiting jobs, so they never move the state.
  const supply = Array.from({ length: 3 }, () => queue.takeResident('unpausable'));
  // Neither a microtask nor a timer runs inside this test, so each change is applied by its call.
  jobs.slice(0, 7).forEach((job) => job.markApplicationQueued(0));
  assert.deepEqual(applied, ['running']);
  jobs[7].markApplicationQueued(0);
  assert.deepEqual(applied, ['running', 'paused']);
  jobs.slice(8).forEach((job) => job.markApplicationQueued(0));
  jobs.slice(0, 5).forEach((job) => job.releaseBeforeHandler());
  assert.equal(queue.snapshot().queuedApplicationJobs, 7n);
  assert.deepEqual(applied, ['running', 'paused']);
  jobs[5].releaseBeforeHandler();
  assert.deepEqual(applied, ['running', 'paused', 'running']);
  jobs.slice(6).forEach((job) => job.releaseBeforeHandler());
  supply.forEach((permit) => permit.releaseAfterInternalProcessing());
  assert.deepEqual(applied, ['running', 'paused', 'running']);
});

test('a socket published during a transition ends with the current pressure state', () => {
  const queue = queueWith(1n);
  const job = queue.takeResident('remote');
  const applied = [];
  queue.registerReceiveFlowTarget({}, (state) => {
    applied.push(state);
    // The transition happens while this socket still applies its first state.
    if (applied.length === 1) job.markApplicationQueued(0);
    if (applied.length === 2) job.releaseBeforeHandler();
  });
  assert.deepEqual(applied, ['running', 'paused', 'running']);
  assert.equal(queue.pressureState(), 'running');
});

test('a durable record counts again with its own payload and never waits', async () => {
  for (const origin of SOURCES) {
    const queue = queueWith(1n);
    const record = await queue.acquire(undefined, origin);
    record.markApplicationQueued(500);
    record.releaseAfterInternalProcessing();
    assert.equal(queue.jobMemoryBytes, 0);
    const slot = await queue.acquire(undefined, 'unpausable');
    const memory = holdJobMemory(queue);
    const baseline = queue.jobMemoryBytes;
    const replay = record.reacquire();
    assert.equal(replay.origin, origin);
    assert.equal(queue.snapshot().capacityWaitCount, 0n);
    assert.equal(queue.jobMemoryBytes - baseline, 4096 + 1000);
    assert.equal(queue.unpausableCount, origin === 'unpausable' ? 2 : 1);
    replay.releaseBeforeHandler();
    memory.releaseBeforeHandler();
    slot.releaseAfterInternalProcessing();
    assert.equal(queue.jobMemoryBytes, 0);
    assert.equal(queue.unpausableCount, 0);
  }
});
