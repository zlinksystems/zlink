import {
  ZlinkStreamDispatchMode,
  zlinkStreamConnectorFactory,
  zlinkStreamJsonCodec
} from '@zlink-systems/stream-connector';

type Payload = { value: string };
declare function observe(event: string, value?: string): Promise<void>;

window.addEventListener('error', (event) => {
  void observe('ERROR', event.message);
});
Object.assign(window, {
  async attach(endpoint: string) {
    const client = zlinkStreamConnectorFactory.create({
      endpoint,
      codec: zlinkStreamJsonCodec,
      dispatchMode: ZlinkStreamDispatchMode.Immediate,
      heartbeat: { enabled: false },
      reconnect: { enabled: false }
    });
    client.on<Payload>('Kind6Probe', (message) => observe('PUSH', message.payload.value), Object);
    client.onErrorReceived((error) => observe('ERROR', JSON.stringify(error)));
    client.onDisconnected(() => observe('CLOSED', String(client.closeReason)));
    Object.assign(window, {
      async echo(value: string) {
        const reply = await client.request({ value }, Object).packetName('Kind6Control').submit();
        await observe('ECHO', (reply as Payload).value);
      },
      async disconnect() {
        await client.close();
      }
    });
    await client.connect();
  }
});
