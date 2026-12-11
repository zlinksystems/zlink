// SPDX-License-Identifier: MPL-2.0
'use strict';

// `zlink-framework-<lang>` server, node row.
//
// spec section 1.3: RouteMesh ROUTER<->ROUTER with node-direct request and send
// handlers. The host is `@zlink-systems/nestjs`, which is the public
// way to stand up `packages/framework` -- the analogue of `.NET`'s
// `Zlink.Framework.AspNetCore`. `packages/framework`'s `src/internal.ts` is
// marked "not exported by package.json" and is not used: reaching into it would
// breach G4 (public API only).

require('reflect-metadata');
const { Module, Injectable } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { ZLinkModule, zlinkFramework } = require('@zlink-systems/nestjs');

const { argValue } = require('../shared/args');
const { BenchServerMetrics, startStatsServer } = require('../shared/bench-server-metrics');
const contract = require('../shared/framework-bench-contract');
const { BenchPayload } = require('../shared/framework-protobuf');
const gamePayload = require('../shared/game-payload');

const argv = process.argv.slice(2);
const endpoint = argValue(argv, '--endpoint', 'tcp://127.0.0.1:5234');
const metricsUrl = argValue(argv, '--metrics-url', 'http://127.0.0.1:5235');
const jsonBody = argv.includes('--json-body');
const packetName = jsonBody ? 'BenchGameMessage' : contract.PACKET_NAME;

const metrics = new BenchServerMetrics();

const EchoHandler = jsonBody
  ? class EchoHandler {
      async handle(request) {
        metrics.recordGamePayload(request);
        return request;
      }
    }
  : class EchoHandler {
      // spec section 2: request patterns echo the payload back so the
      // client can validate the 29-byte header it sent (G2).
      async handle(request) {
        metrics.record(toBuffer(request && request.body));
        return request;
      }
    };
Injectable()(EchoHandler);
EchoHandler.messageType = jsonBody ? gamePayload.GameMessage : BenchPayload;

const CommandHandler = jsonBody
  ? class CommandHandler {
      async handle(message) {
        metrics.recordGamePayload(message);
        return undefined;
      }
    }
  : class CommandHandler {
      // spec section 5 / G3: the send row's throughput is this count, taken on the server.
      async handle(message) {
        metrics.record(toBuffer(message && message.body));
        return undefined;
      }
    };
Injectable()(CommandHandler);
CommandHandler.messageType = jsonBody ? gamePayload.GameMessage : BenchPayload;

function toBuffer(body) {
  if (body === undefined || body === null) return Buffer.alloc(0);
  if (Buffer.isBuffer(body)) return body;
  if (body instanceof Uint8Array) return Buffer.from(body.buffer, body.byteOffset, body.byteLength);
  return Buffer.from(body);
}

class BenchServerModule {}
Module({
  imports: [
    ZLinkModule.forRootFactory({
      inject: [],
      useFactory: () => {
        const builder = zlinkFramework();
        const mesh = builder
          .addRouteMesh(contract.MESH_NAME)
          .listen(endpoint)
          .routingId(contract.SERVER_ROUTING_ID);
        mesh.addRequestHandler(packetName, EchoHandler);
        mesh.addSendHandler(packetName, CommandHandler);
        return builder.build();
      }
    })
  ],
  providers: [EchoHandler, CommandHandler]
})(BenchServerModule);

(async () => {
  const app = await NestFactory.createApplicationContext(BenchServerModule, {
    logger: false,
    abortOnError: false
  });
  startStatsServer(metricsUrl, metrics, {
    implementation: jsonBody ? 'zlink-framework-node-json' : 'zlink-framework-node',
    host: '@zlink-systems/nestjs',
    codec: jsonBody ? 'framework-default-typed-json' : 'framework-builtin-protobuf',
    endpoint
  });
  process.stderr.write(`[framework-server] endpoint=${endpoint} stats=${metricsUrl}\n`);
  process.on('SIGTERM', async () => {
    await app.close();
    process.exit(0);
  });
})().catch((error) => {
  console.error(`framework server failed: ${error && error.stack}`);
  process.exit(1);
});
