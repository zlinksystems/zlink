// SPDX-License-Identifier: MPL-2.0

'use strict';

// Wire-level shutdown token for Node multi perf patterns that end a phase
// by sending a sentinel to the receiver (PERF_MULTI_TEST_POLICY § 1.3.1).

const STOP_TOKEN_STRING = '__zlink_perf_stop__';
const STOP_TOKEN_BYTES = Buffer.from(STOP_TOKEN_STRING);

function isStopToken(buf) {
  if (!buf) {
    return false;
  }
  if (buf.length !== STOP_TOKEN_BYTES.length) {
    return false;
  }
  if (Buffer.isBuffer(buf)) {
    return buf.equals(STOP_TOKEN_BYTES);
  }
  if (buf instanceof Uint8Array) {
    return Buffer.from(buf.buffer, buf.byteOffset, buf.byteLength).equals(STOP_TOKEN_BYTES);
  }
  return false;
}

function isStopTokenParts(parts) {
  if (!parts || parts.length !== 1) {
    return false;
  }
  const part = parts[0];
  if (part && typeof part.size === 'function' && part.size() !== STOP_TOKEN_BYTES.length) {
    return false;
  }
  // This reads only the stop token. It does not expose the writable Buffer of
  // normal relay payloads, so they retain their native frame for the reply.
  if (part && typeof part.getString === 'function') {
    return part.getString('utf8') === STOP_TOKEN_STRING;
  }
  if ((Buffer.isBuffer(part) || part instanceof Uint8Array)
      && part.length !== STOP_TOKEN_BYTES.length) {
    return false;
  }
  const data = typeof part?.data === 'function' ? part.data() : part;
  return isStopToken(data);
}

module.exports = {
  STOP_TOKEN_STRING,
  STOP_TOKEN_BYTES,
  isStopToken,
  isStopTokenParts,
};

export {
  STOP_TOKEN_STRING,
  STOP_TOKEN_BYTES,
  isStopToken,
  isStopTokenParts,
};
