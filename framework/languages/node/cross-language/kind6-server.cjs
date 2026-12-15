require('reflect-metadata');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { createInterface } = require('node:readline');
const { ZLinkModule, zlinkFramework } = require('@zlink-systems/nestjs');

const line = (event, value = '') => process.stdout.write(`${event}\t${value}\n`);
let session;
class Kind6Probe {
  constructor(value) { this.value = value; }
}
class Session {
  constructor(context) { this.context = context; }

  async onDispatch(dispatch, payload) {
    if (session && session !== this.context) throw new Error('Unexpected second session');
    session = this.context;
    await session.client.reply(payload.decode(Object)).submit();
  }

  async onError(error) {
    line('ERROR', String(error));
  }
}

class SessionFactory {
  async create(context) { return new Session(context); }
}

class Kind6Module {}
Module({
  imports: [ZLinkModule.forRootFactory({
    useFactory: () => {
      const framework = zlinkFramework();
      framework.addStreamNode('kind6.probe').bind(process.argv[2]).registerSession(SessionFactory);
      return framework.build();
    }
  })],
  providers: [SessionFactory]
})(Kind6Module);

async function main() {
  const app = await NestFactory.createApplicationContext(Kind6Module, { logger: false });
  const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
  try {
    line('READY');
    for await (const message of input) {
      const [command, channel, value, padding] = message.split('\t');
      if (command === 'CLOSE') break;
      const send = session.client.send(new Kind6Probe(value + 'x'.repeat(Number(padding))));
      if (channel !== '-') send.unreliable(Number(channel));
      await send.submit();
      line('ACCEPT', value);
    }
  } finally {
    input.close();
    await app.close();
  }
}

main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
