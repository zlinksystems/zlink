import { connect, ClientHttp2Session } from 'node:http2';
import { connect as dial, isIP, Socket } from 'node:net';
import { Duplex } from 'node:stream';
import { connect as secure, ConnectionOptions } from 'node:tls';

export class Connection {
  private session?: ClientHttp2Session;
  private timer?: NodeJS.Timeout;
  private lastReceive = performance.now();
  private outstanding = false;
  private active = 0;
  ready = false;
  onReady?: () => void;

  constructor(
    endpoint: URL,
    tls: ConnectionOptions,
    private readonly disconnected: () => void,
    private readonly onDraining: () => void
  ) {
    const host = endpoint.hostname.replace(/^\[|\]$/gu, '');
    const encrypted = endpoint.protocol === 'https:';
    const socket = dial({
      host,
      port: Number(endpoint.port !== '' ? endpoint.port : encrypted ? 443 : 80)
    });
    this.socket = socket;
    this.timer = setTimeout(() => this.close(), 3000);
    this.unrefHandles();
    socket.once('error', () => this.close());
    socket.once('close', () => this.close());
    socket.once('connect', () => {
      clearTimeout(this.timer);
      this.timer = setTimeout(() => this.close(), 13000);
      if (this.active === 0) this.unrefHandles();
      socket.setNoDelay();
      if (!encrypted) {
        this.open(endpoint, socket);
        return;
      }
      const stream = secure({
        ...tls,
        socket,
        host,
        servername: isIP(host) === 0 ? host : undefined,
        ALPNProtocols: ['h2']
      });
      stream.once('error', () => this.close());
      stream.once('secureConnect', () => {
        if (stream.alpnProtocol === 'h2') this.open(endpoint, stream);
        else this.close();
      });
    });
  }

  private readonly socket: Socket;

  private refHandles(): void {
    this.socket.ref();
    this.session?.ref();
    this.timer?.ref();
  }

  private unrefHandles(): void {
    this.socket.unref();
    this.session?.unref();
    this.timer?.unref();
  }

  private open(endpoint: URL, stream: Socket): void {
    // Keep the receive observer on the decrypted stream when HTTP/2 takes over I/O.
    stream.on('data', () => {
      this.lastReceive = performance.now();
    });
    const session = connect(endpoint, {
      createConnection: () => Duplex.from({ readable: stream, writable: stream })
    });
    this.session = session;
    session.on('error', () => this.close());
    session.once('close', () => this.close());
    session.on('goaway', (errorCode) => {
      if (errorCode !== 0) {
        this.close();
        return;
      }
      this.ready = false;
      this.onDraining();
      this.closeIfDrained();
    });
    if (this.active === 0) this.unrefHandles();
    session.once('remoteSettings', () => {
      clearTimeout(this.timer);
      this.ready = true;
      this.onReady?.();
    });
  }

  acquire(): ClientHttp2Session | undefined {
    if (!this.ready) return undefined;
    this.active++;
    this.refHandles();
    return this.session;
  }

  release(): void {
    this.active--;
    if (this.active === 0) {
      this.closeIfDrained();
      if (this.ready) this.unrefHandles();
    }
  }

  private closeIfDrained(): void {
    if (!this.ready && this.active === 0) this.close();
  }

  schedule(): void {
    if (this.active === 0 || this.outstanding || this.session === undefined) return;
    clearTimeout(this.timer);
    const remaining = 10000 - (performance.now() - this.lastReceive);
    if (remaining > 0) {
      this.timer = setTimeout(() => this.schedule(), Math.ceil(remaining));
      return;
    }
    this.outstanding = true;
    this.timer = setTimeout(() => this.close(), 3000);
    const payload = Buffer.from('zlink-01');
    this.session.ping(payload, (error, _duration, ackPayload) => {
      if (this.session === undefined) return;
      if (error !== null) {
        this.close();
        return;
      }
      if (!ackPayload.equals(payload)) return;
      clearTimeout(this.timer);
      this.outstanding = false;
      this.lastReceive = performance.now();
      this.schedule();
    });
  }

  close(): void {
    if (this.timer === undefined) return;
    clearTimeout(this.timer);
    this.timer = undefined;
    this.ready = false;
    const session = this.session;
    this.session = undefined;
    this.socket.destroy();
    session?.destroy();
    this.disconnected();
  }
}
