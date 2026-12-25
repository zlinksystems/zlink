require('reflect-metadata');
const path = require('node:path');
const protobuf = require('protobufjs');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { ZLinkModule, ZLINK_FRAMEWORK_RUNTIME, zlinkFramework } = require('@zlink-systems/nestjs');

const endpoint = requiredArgument('--endpoint');
const certificatePath = optionalArgument('--certificate');
const keyPath = optionalArgument('--key');

// The class name is the packet name of a push.
class TextMessage extends protobuf.Message {}
protobuf
  .loadSync(path.join(__dirname, '../../react-native/app/messages.proto'))
  .lookupType('TextMessage').ctor = TextMessage;

class EchoPush {
  constructor(value) {
    this.value = value;
  }
}

class BrowserTestSession {
  constructor(context) {
    this.context = context;
  }

  async onDispatch(dispatch, payload) {
    const isProtobuf = dispatch.packetName === 'TextMessage';
    if (!isProtobuf && dispatch.packetName !== 'EchoReq') {
      throw new Error(`Unsupported browser test packet '${dispatch.packetName}'.`);
    }
    const request = payload.decode(isProtobuf ? TextMessage : Object);
    process.stdout.write(`${JSON.stringify({ event: 'dispatch', value: request.value })}\n`);
    await this.context.client.send(isProtobuf ? request : new EchoPush(request.value)).submit();
    if (dispatch.canReply) {
      await this.context.client.reply(isProtobuf ? request : { value: request.value }).submit();
      process.stdout.write(`${JSON.stringify({ event: 'replied', value: request.value })}\n`);
    }
  }
}

class BrowserTestSessionFactory {
  async create(context) {
    return new BrowserTestSession(context);
  }
}
Injectable()(BrowserTestSessionFactory);

class BrowserTestModule {}
Module({
  imports: [
    ZLinkModule.forRootFactory({
      useFactory: () => {
        const builder = zlinkFramework();
        const stream = builder.addStreamNode('browser-test').bind(endpoint);
        if (certificatePath !== undefined && keyPath !== undefined) {
          stream.setTlsServer(certificatePath, keyPath);
        }
        stream.registerSession(BrowserTestSessionFactory);
        return builder.build();
      }
    })
  ],
  providers: [BrowserTestSessionFactory]
})(BrowserTestModule);

let app;
let stopping = false;
async function main() {
  app = await NestFactory.createApplicationContext(BrowserTestModule, {
    logger: false,
    abortOnError: true
  });
  const boundEndpoint = app
    .get(ZLINK_FRAMEWORK_RUNTIME, { strict: false })
    .getListenerStatus('stream', 'browser-test').endpoint;
  process.stdout.write(`${JSON.stringify({ event: 'ready', endpoint: boundEndpoint })}\n`);
  while (!stopping) await new Promise((resolve) => setTimeout(resolve, 25));
  await app.close();
}

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, () => {
    stopping = true;
  });
}

process.on('message', (message) => {
  if (message?.type === 'shutdown') {
    stopping = true;
    process.disconnect();
  }
});

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
  if (process.connected) process.disconnect();
});

function optionalArgument(name) {
  const index = process.argv.indexOf(name);
  return index >= 0 ? process.argv[index + 1] : undefined;
}

function requiredArgument(name) {
  const value = optionalArgument(name);
  if (!value) throw new Error(`${name} is required.`);
  return value;
}
