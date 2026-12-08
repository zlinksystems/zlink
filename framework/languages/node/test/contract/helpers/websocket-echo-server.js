'use strict';

const crypto = require('node:crypto');
const http = require('node:http');

const WEBSOCKET_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

function frameOf(opcode, payload) {
  let header;
  if (payload.length < 126) {
    header = Buffer.from([0x80 | opcode, payload.length]);
  } else if (payload.length < 0x10000) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(payload.length, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(payload.length), 2);
  }
  return Buffer.concat([header, payload]);
}

/** Takes the complete masked client frames out of `buffer`; returns [frames, rest]. */
function takeFrames(buffer) {
  const frames = [];
  for (;;) {
    if (buffer.length < 2) break;
    const fin = (buffer[0] & 0x80) !== 0;
    const opcode = buffer[0] & 0x0f;
    let length = buffer[1] & 0x7f;
    let offset = 2;
    if (length === 126) {
      if (buffer.length < 4) break;
      length = buffer.readUInt16BE(2);
      offset = 4;
    } else if (length === 127) {
      if (buffer.length < 10) break;
      length = Number(buffer.readBigUInt64BE(2));
      offset = 10;
    }
    if (buffer.length < offset + 4 + length) break;
    const mask = buffer.subarray(offset, offset + 4);
    const payload = Buffer.from(buffer.subarray(offset + 4, offset + 4 + length));
    for (let index = 0; index < payload.length; index += 1) payload[index] ^= mask[index & 3];
    frames.push({ fin, opcode, payload });
    buffer = buffer.subarray(offset + 4 + length);
  }
  return [frames, buffer];
}

/**
 * A real WebSocket server on a loopback port that sends every binary message back unchanged.
 * It stands in for a peer so the connector's own WebSocket transport carries the bytes.
 */
async function startWebSocketEchoServer() {
  const sockets = new Set();
  const server = http.createServer((_request, response) => {
    response.statusCode = 426;
    response.end();
  });
  server.on('upgrade', (request, socket) => {
    const accept = crypto
      .createHash('sha1')
      .update(request.headers['sec-websocket-key'] + WEBSOCKET_GUID)
      .digest('base64');
    socket.write(
      'HTTP/1.1 101 Switching Protocols\r\n' +
        'Upgrade: websocket\r\nConnection: Upgrade\r\n' +
        `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
    );
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
    socket.on('error', () => {});
    let pending = Buffer.alloc(0);
    let message = [];
    socket.on('data', (chunk) => {
      let frames;
      [frames, pending] = takeFrames(Buffer.concat([pending, chunk]));
      for (const frame of frames) {
        if (frame.opcode === 0x8) {
          socket.end(frameOf(0x8, frame.payload));
        } else if (frame.opcode === 0x9) {
          socket.write(frameOf(0xa, frame.payload));
        } else if (frame.opcode === 0x2 || frame.opcode === 0x0) {
          message.push(frame.payload);
          if (frame.fin) {
            socket.write(frameOf(0x2, Buffer.concat(message)));
            message = [];
          }
        }
      }
    });
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    endpoint: `ws://127.0.0.1:${server.address().port}`,
    async close() {
      for (const socket of sockets) socket.destroy();
      await new Promise((resolve) => server.close(resolve));
    }
  };
}

module.exports = { startWebSocketEchoServer };
