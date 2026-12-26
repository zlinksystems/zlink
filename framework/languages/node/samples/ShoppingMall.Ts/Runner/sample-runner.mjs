import fs from 'node:fs';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { createRequire } from 'node:module';

export const sampleName = 'ShoppingMall.Ts';

const require = createRequire(import.meta.url);
const waitAttempts = Number.parseInt(process.env.SHOPPINGMALL_WAIT_ATTEMPTS ?? '300', 10);
const waitIntervalMs = 100;

export async function runSample(ctx) {
  if (waitAttempts !== 300) {
    throw new Error('ShoppingMall evidence waits require exactly 300 attempts.');
  }
  const sample = {
    apiAHttpUrl: `http://127.0.0.1:${await ctx.port()}`,
    apiBHttpUrl: `http://127.0.0.1:${await ctx.port()}`,
    workflowAHttpUrl: `http://127.0.0.1:${await ctx.port()}`,
    workflowBHttpUrl: `http://127.0.0.1:${await ctx.port()}`,
    workflowAChannelEndpoint: `tcp://127.0.0.1:${await ctx.port()}`,
    workflowBChannelEndpoint: `tcp://127.0.0.1:${await ctx.port()}`,
    workflowASpotEndpoint: `tcp://127.0.0.1:${await ctx.port()}`,
    workflowBSpotEndpoint: `tcp://127.0.0.1:${await ctx.port()}`,
    workflowASpotPubEndpoint: `tcp://127.0.0.1:${await ctx.port()}`,
    workflowBSpotPubEndpoint: `tcp://127.0.0.1:${await ctx.port()}`,
    locationEndpoint: ctx.locationEndpoint,
    locationNamespace: ctx.locationNamespace,
    logDir: ctx.logDir,
    workDir: ctx.workDir
  };
  const roleConfig = (name, keys) => ctx.writeConfig(name,
    Object.fromEntries(keys.map((key) => [key, sample[key]])));
  const workflows = [
    ['workflow-a', 'dist/Server/WorkflowA/main.js', sample.workflowAHttpUrl,
      roleConfig('workflow-a', ['workflowAHttpUrl', 'workflowAChannelEndpoint', 'workflowASpotEndpoint', 'workflowASpotPubEndpoint', 'locationEndpoint', 'locationNamespace', 'logDir', 'workDir'])],
    ['workflow-b', 'dist/Server/WorkflowB/main.js', sample.workflowBHttpUrl,
      roleConfig('workflow-b', ['workflowBHttpUrl', 'workflowBChannelEndpoint', 'workflowBSpotEndpoint', 'workflowBSpotPubEndpoint', 'locationEndpoint', 'locationNamespace', 'logDir', 'workDir'])]
  ];
  for (const [role, entry, _ready, configPath] of workflows) {
    await ctx.start(role, entry, ['--config', configPath]);
  }
  for (const [, , ready] of workflows) await ctx.waitHttp(ready);

  const apis = [
    ['api-a', 'dist/Server/ApiA/main.js', sample.apiAHttpUrl,
      roleConfig('api-a', ['apiAHttpUrl', 'locationEndpoint', 'locationNamespace', 'logDir', 'workDir'])],
    ['api-b', 'dist/Server/ApiB/main.js', sample.apiBHttpUrl,
      roleConfig('api-b', ['apiBHttpUrl', 'locationEndpoint', 'locationNamespace', 'logDir', 'workDir'])]
  ];
  for (const [role, entry, _ready, configPath] of apis) {
    await ctx.start(role, entry, ['--config', configPath]);
  }
  for (const [, , ready] of apis) await ctx.waitHttp(ready);

  await waitLogCount(ctx, 'api-a', 'shoppingmall-ready kind=http node=api-a', 1);
  await waitLogCount(ctx, 'api-b', 'shoppingmall-ready kind=http node=api-b', 1);
  for (const api of ['api-a', 'api-b']) {
    for (const workflow of ['workflow-a', 'workflow-b']) {
      await waitLogCount(ctx, api, `shoppingmall-ready kind=object-route node=${api} target=${workflow}`, 1);
    }
  }

  await postJson(sample.apiAHttpUrl, '/self-check/seed', {});
  await startWorkflowWitnesses(ctx, sample.apiAHttpUrl);

  const pendingKey = `runner-pending-${process.pid}`;
  const pending = await postJson(sample.apiAHttpUrl, '/self-check/idempotency/pending', request('cart-success', 'addr-office', 'pm-ok', pendingKey));
  const resumed = await postJson(sample.apiAHttpUrl, '/self-check/workflow/inventory-reserved', request('cart-success', 'addr-home', 'pm-ok', `runner-resume-${process.pid}`));
  const interrupted = await postJson(sample.apiAHttpUrl, '/self-check/workflow/inventory-effect', request('cart-success', 'addr-home', 'pm-ok', `runner-interrupted-${process.pid}`));
  const rebuilt = await postJson(sample.apiAHttpUrl, '/orders/start', request('cart-success', 'addr-office', 'pm-ok', `runner-rebuild-${process.pid}`));
  await waitForOrder(sample.apiAHttpUrl, rebuilt.state.orderId, 'Confirmed');
  await postJson(sample.apiAHttpUrl, `/self-check/projection/${encodeURIComponent(rebuilt.state.orderId)}/delete`, {});

  const clientLog = runClient(ctx, sample, {
    pendingOrderId: requireString(pending.orderId, 'Pending fixture orderId'),
    pendingIdempotencyKey: pendingKey,
    resumedOrderId: requireString(resumed.state?.orderId, 'Resume fixture orderId'),
    interruptedOrderId: requireString(interrupted.state?.orderId, 'Interrupted fixture orderId'),
    rebuiltOrderId: requireString(rebuilt.state?.orderId, 'Rebuild fixture orderId')
  });
  requireExactLine(clientLog, 'shoppingmall=completed');

  const orders = {
    successfulOrderId: clientOrder(clientLog, 'success'),
    pendingRecoveredOrderId: clientOrder(clientLog, 'pending'),
    concurrentOrderId: clientOrder(clientLog, 'concurrent'),
    resumedOrderId: clientOrder(clientLog, 'resumed'),
    interruptedOrderId: clientOrder(clientLog, 'interrupted'),
    inventoryFailureOrderId: clientOrder(clientLog, 'inventory-failure'),
    paymentFailureOrderId: clientOrder(clientLog, 'payment-failure'),
    scaleOutOrderIds: [clientOrder(clientLog, 'scale-a'), clientOrder(clientLog, 'scale-b')]
  };

  const checkpoint = await postJson(
    sample.apiAHttpUrl,
    '/self-check/workflow/relocation-checkpoint',
    request('cart-success', 'addr-office', 'pm-ok', `runner-relocation-${process.pid}`)
  );
  const checkpointOrderId = requireString(checkpoint.state?.orderId, 'Relocation checkpoint orderId');
  const checkpointGeneration = requireString(checkpoint.objectGeneration, 'Relocation checkpoint ObjectGeneration');
  const relocationSource = await findRelocationSource(ctx, checkpointOrderId);
  const relocationEndpoint = relocationSource === 'workflow-a' ? sample.workflowAHttpUrl : sample.workflowBHttpUrl;
  const projectionPath = `/self-check/projection/${encodeURIComponent(orders.successfulOrderId)}`;
  await postJson(sample.apiAHttpUrl, `${projectionPath}/delete`, {});
  const relocationRequest = postJson(relocationEndpoint, '/self-check/relocate', {});
  // Stagger new starts across both APIs while the source workflow drains.
  const drainRequests = Promise.all(Array.from({ length: 6 }, async (_, index) => {
    if (index !== 0) await delay(index * waitIntervalMs);
    const apiUrl = index % 2 === 0 ? sample.apiAHttpUrl : sample.apiBHttpUrl;
    const started = await postJson(apiUrl, '/orders/start', request(
      'cart-inventory-fail', 'addr-home', 'pm-ok', `runner-drain-${process.pid}-${index}`
    ));
    return requireString(started.state?.orderId, `Drain order ${index} ID`);
  }));
  const [relocation, rebuiltAfterDrain, drainOrderIds] = await Promise.all([
    relocationRequest,
    relocationRequest.then(() => postJson(sample.apiBHttpUrl, `${projectionPath}/rebuild`, {})),
    drainRequests
  ]);
  if (relocation.outcome !== 'relocated') {
    throw new Error(`Planned relocation was not completed (outcome=${String(relocation.outcome)}).`);
  }
  if (rebuiltAfterDrain.state?.status !== 'Confirmed') {
    throw new Error(`Projection rebuilt after drain has status '${rebuiltAfterDrain.state?.status}'.`);
  }
  if (new Set(drainOrderIds).size !== 6) throw new Error('Expected six distinct drain orders.');
  await Promise.all(drainOrderIds.map((orderId) =>
    waitForOrder(sample.apiBHttpUrl, orderId, 'Failed')
  ));
  const resumedCheckpoint = await postJson(
    sample.apiAHttpUrl, `/orders/${encodeURIComponent(checkpointOrderId)}/continue`, {}
  );
  if (resumedCheckpoint.state?.status !== 'Confirmed') {
    throw new Error(`Relocated order '${checkpointOrderId}' has status '${resumedCheckpoint.state?.status}'.`);
  }

  const assertion = await postJson(sample.apiAHttpUrl, '/self-check/assert', { ...orders, drainOrderIds });
  if (assertion.passed !== true) {
    throw new Error(`ShoppingMall server evidence assertion failed: ${JSON.stringify(assertion.evidence)}`);
  }

  const retryTargets = [
    ...drainOrderIds.map((id) => `order=${id} request=StartOrderWorkflowReq `),
    `order=${orders.successfulOrderId} request=RebuildOrderProjectionReq `
  ];
  for (const target of retryTargets) {
    const retries = ['api-a', 'api-b'].reduce(
      (total, role) => total + logCount(ctx, role, `shoppingmall-request-retry ${target}`), 0
    );
    if (retries > 1) throw new Error(`Request was repeated ${retries} times: ${target}`);
  }
  const retries = ['api-a', 'api-b'].reduce(
    (total, role) => total + logCount(ctx, role, 'shoppingmall-request-retry '), 0
  );
  console.log(`shoppingmall-drain orders=${drainOrderIds.length} retries=${retries}`);

  await waitLogAtLeast(ctx, 'workflow-a', 'shoppingmall-order started order=', 1);
  await waitLogAtLeast(ctx, 'workflow-b', 'shoppingmall-order started order=', 1);
  await waitLogAtLeast(ctx, 'api-a', 'shoppingmall-evidence order=', 1);
  await waitCombinedLogCount(ctx, ['workflow-a', 'workflow-b'],
    `shoppingmall-order replayed order=${checkpointOrderId} generation=${checkpointGeneration}`, 1);
  await waitCombinedLogCount(ctx, ['workflow-a', 'workflow-b'],
    `shoppingmall-order external-effect-repeated order=${checkpointOrderId}`, 0);
  console.log('shoppingmall-placement=completed');
}

function runClient(ctx, sample, fixtures) {
  const result = spawnSync(process.execPath, [path.join(ctx.sampleRoot, 'dist/Client/main.js'),
    '--api-a-http', sample.apiAHttpUrl,
    '--api-b-http', sample.apiBHttpUrl,
    '--pending-order', fixtures.pendingOrderId,
    '--pending-idempotency-key', fixtures.pendingIdempotencyKey,
    '--resumed-order', fixtures.resumedOrderId,
    '--interrupted-order', fixtures.interruptedOrderId,
    '--rebuilt-order', fixtures.rebuiltOrderId
  ], {
    cwd: ctx.sampleRoot,
    env: ctx.env,
    encoding: 'utf8'
  });
  if (result.error) throw result.error;
  const output = `${result.stdout ?? ''}${result.stderr ?? ''}`;
  fs.writeFileSync(path.join(ctx.logDir, 'client.log'), output, { mode: 0o600 });
  process.stdout.write(output);
  if (result.status !== 0) throw new Error(`ShoppingMall client exited with ${result.status}.`);
  return output;
}

async function startWorkflowWitnesses(ctx, apiUrl) {
  for (let attempt = 0; attempt < waitAttempts; attempt += 1) {
    if (logCount(ctx, 'workflow-a', 'shoppingmall-order started order=') >= 1
      && logCount(ctx, 'workflow-b', 'shoppingmall-order started order=') >= 1) return;
    await postJson(apiUrl, '/orders/start', request(
      'cart-success', 'addr-home', 'pm-ok', `runner-witness-${process.pid}-${attempt}`
    ));
    await delay(waitIntervalMs);
  }
  throw new Error('ShoppingMall workflow start evidence did not reach both Workflow nodes.');
}

async function findRelocationSource(ctx, orderId) {
  const marker = `shoppingmall-order started order=${orderId} spot=`;
  for (let attempt = 0; attempt < waitAttempts; attempt += 1) {
    if (logCount(ctx, 'workflow-a', marker) >= 1) return 'workflow-a';
    if (logCount(ctx, 'workflow-b', marker) >= 1) return 'workflow-b';
    await delay(waitIntervalMs);
  }
  throw new Error(`Could not identify the Workflow source for '${orderId}'.`);
}

async function waitForOrder(apiUrl, orderId, expectedStatus) {
  for (let attempt = 0; attempt < waitAttempts; attempt += 1) {
    try {
      const response = await fetch(new URL(`/orders/${encodeURIComponent(orderId)}`, apiUrl), {
        signal: AbortSignal.timeout(5_000)
      });
      if (response.ok && (await response.json()).state?.status === expectedStatus) return;
    } catch {
      // A bounded public-state poll observes the asynchronous workflow completion.
    }
    await delay(waitIntervalMs);
  }
  throw new Error(`Order '${orderId}' did not reach '${expectedStatus}'.`);
}

async function postJson(apiUrl, route, body) {
  const { SampleNames } = require('../dist/Shared/Configuration/sample-names.js');
  const response = await fetch(new URL(route, apiUrl), {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(SampleNames.httpRequestTimeout)
  });
  const payload = await response.json();
  if (!response.ok) throw new Error(`POST ${route} failed: ${JSON.stringify(payload)}`);
  return payload;
}

async function waitLogCount(ctx, role, marker, expected) {
  for (let attempt = 0; attempt < waitAttempts; attempt += 1) {
    if (logCount(ctx, role, marker) === expected) return;
    await delay(waitIntervalMs);
  }
  throw new Error(`Timed out waiting for ${expected} '${marker}' in ${role}.`);
}

async function waitLogAtLeast(ctx, role, marker, expected) {
  for (let attempt = 0; attempt < waitAttempts; attempt += 1) {
    if (logCount(ctx, role, marker) >= expected) return;
    await delay(waitIntervalMs);
  }
  throw new Error(`Timed out waiting for ${expected}+ '${marker}' in ${role}.`);
}

async function waitCombinedLogCount(ctx, roles, marker, expected) {
  for (let attempt = 0; attempt < waitAttempts; attempt += 1) {
    if (roles.reduce((total, role) => total + logCount(ctx, role, marker), 0) === expected) return;
    await delay(waitIntervalMs);
  }
  throw new Error(`Timed out waiting for ${expected} '${marker}' across ${roles.join('/')}.`);
}

function logCount(ctx, role, marker) {
  const file = path.join(ctx.logDir, `${role}.log`);
  if (!fs.existsSync(file)) return 0;
  return fs.readFileSync(file, 'utf8').split(marker).length - 1;
}

function request(cartId, shippingAddressId, paymentMethodId, idempotencyKey) {
  return { cartId, shippingAddressId, paymentMethodId, idempotencyKey };
}

function clientOrder(output, name) {
  const match = output.match(new RegExp(`^shoppingmall-client-order name=${name} order=(\\S+)$`, 'm'));
  if (match === null) throw new Error(`Client did not report the '${name}' order ID.`);
  return match[1];
}

function requireString(value, description) {
  if (typeof value !== 'string' || value.length === 0) throw new Error(`${description} is required.`);
  return value;
}

function requireExactLine(output, line) {
  if (!output.split(/\r?\n/).includes(line)) throw new Error(`Client did not emit '${line}'.`);
}

function delay(milliseconds) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
