// SPDX-License-Identifier: MPL-2.0

'use strict';

/** Encode one STREAM header/body pair for an external TCP peer. */
export function packetFrame(headerData: Buffer, bodyData: Buffer): Buffer {
  const frame = Buffer.allocUnsafe(6 + headerData.length + bodyData.length);
  frame.writeUInt16BE(headerData.length, 0);
  frame.writeUInt32BE(bodyData.length, 2);
  headerData.copy(frame, 6);
  bodyData.copy(frame, 6 + headerData.length);
  return frame;
}
