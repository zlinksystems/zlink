import { diagnostics } from './diagnostics';
import { NestFactory } from '@nestjs/core';
import { createInterface } from 'node:readline';
import type { GameParts } from '../parts';
import {
  zlinkModule,
  ZLinkModule,
  ZLINK_FRAMEWORK_RUNTIME,
  ZLINK_ROUTE_MESH_RUNTIME
} from '@zlink-systems/nestjs';
import {
  ZLinkFrameworkRuntimeState,
  ZLinkFrameworkRelocationMode,
  ZLinkFrameworkRelocationOutcome,
  ZLinkFrameworkTerminationOutcome,
  ZLinkFrameworkTerminationReason,
  type ZLinkFrameworkRuntime,
  type ZLinkRouteMeshRuntime
} from '@zlink-systems/framework';
import { Names, Limits, Control } from './constants';

export async function runHost(game: GameParts): Promise<void> {
  class Host {}
  const builder = game.builder;
  builder.configureDispatch().messageFlow('normal');
  builder.configureLocations().messageFollowDurationMs(Limits.messageFollowMs);
  zlinkModule({
    providerDiscovery: [],
    imports: [ZLinkModule.forRoot(builder.build())],
    providers: game.providers
  })(Host);
  const app = await NestFactory.createApplicationContext(Host, {
    logger: ['error', 'warn'],
    abortOnError: false
  });
  const runtime = app.get<ZLinkFrameworkRuntime>(ZLINK_FRAMEWORK_RUNTIME);

  async function waitServing(): Promise<void> {
    for await (const observed of runtime.observe(AbortSignal.timeout(Limits.startupMs))) {
      if (observed.loss.discardedTerminalCount !== 0n) throw new Error('Startup observation lost');
      if (observed.status.state === ZLinkFrameworkRuntimeState.Serving) return;
      if (observed.status.state !== ZLinkFrameworkRuntimeState.Preparing)
        throw new Error(`Runtime startup failed: ${observed.status.state}`);
    }
    throw new Error('Runtime observation ended before Serving');
  }
  async function waitReady(): Promise<void> {
    const meshes = app.get<ZLinkRouteMeshRuntime>(ZLINK_ROUTE_MESH_RUNTIME);
    for await (const observed of meshes.observe(
      Names.mesh,
      Limits.observationCapacity,
      AbortSignal.timeout(Limits.startupMs)
    )) {
      if (observed.loss.discardedTerminalCount !== 0n)
        throw new Error('Readiness observation lost');
      const status = observed.status;
      if (status.isReady) return;
    }
    throw new Error('Readiness observation deadline expired');
  }
  async function waitSafe(): Promise<void> {
    for await (const observed of runtime.observe(AbortSignal.timeout(Limits.safeMs))) {
      if (observed.loss.discardedTerminalCount !== 0n)
        throw new Error('Lifecycle observation lost');
      if (observed.status.safeToShutdown) return;
    }
    throw new Error('SafeToShutdown observation deadline expired');
  }
  const input = createInterface({ input: process.stdin });
  const failures: unknown[] = [];
  try {
    await waitServing();
    if (game.layout !== 'api') await waitReady();
    game.report(runtime);
    for await (const line of input) {
      if (line === Control.drain) {
        console.log(Control.requested);
        const result = await runtime.relocate({
          mode: ZLinkFrameworkRelocationMode.PlannedMaintenance,
          deadlineMs: Limits.relocationMs
        });
        if (result.outcome !== ZLinkFrameworkRelocationOutcome.Relocated)
          throw new Error(`Relocation blocked: ${result.reason}`);
        console.log(Control.relocated);
        await waitSafe();
        console.log(Control.safe);
      } else if (line === Control.shutdown) break;
      else throw new Error(`Unknown control command: ${line}`);
    }
  } catch (error) {
    failures.push(error);
    console.error('Node operation failed', error);
  } finally {
    input.close();
    const cleanup = [
      async (): Promise<void> => {
        const result = await runtime.shutdown({
          deadlineMs: Limits.shutdownMs
        });
        console.log(Control.stopped + JSON.stringify(result));
        if (
          result.outcome !== ZLinkFrameworkTerminationOutcome.Stopped ||
          result.reason !== ZLinkFrameworkTerminationReason.None
        )
          throw new Error(`Shutdown failed: ${result.outcome}/${result.reason}`);
      },
      (): Promise<void> => app.close(),
      (): Promise<void> => game.dispose(),
      (): Promise<void> => diagnostics.shutdown()
    ];
    for (const release of cleanup) {
      try {
        await release();
      } catch (error) {
        failures.push(error);
        console.error('Node cleanup failed', error);
      }
    }
  }
  if (failures.length) throw new AggregateError(failures, 'Node operation or cleanup failed');
}
export function failHost(error: unknown): void {
  console.error(error);
  process.exitCode = 1;
}
