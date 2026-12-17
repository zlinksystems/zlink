// SPDX-License-Identifier: MPL-2.0

import type { Message } from '../../contracts';
import { messageFromNativeBuffer } from '../buffers/message_conversion';

export function messagesFromNativeBuffers(
  buffers: Buffer[] | null | undefined
): Message[] {
  if (!buffers) return [];
  // Native completion transfers a fresh array. Publish the same array after
  // replacing its buffers with the owning Message wrappers.
  const parts: Array<Buffer | Message> = buffers;
  let converted = 0;
  try {
    for (; converted < buffers.length; converted++) {
      parts[converted] = messageFromNativeBuffer(buffers[converted]);
    }
  } catch (error) {
    for (let index = 0; index < converted; ++index) {
      (parts[index] as Message).close();
    }
    throw error;
  }
  return parts as Message[];
}
