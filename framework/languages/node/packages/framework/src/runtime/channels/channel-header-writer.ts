// SPDX-License-Identifier: Elastic-2.0

import { BufferWriter } from 'protobufjs/minimal';

const MAX_UTF8_BYTES_PER_UTF16_UNIT = 3;

/** Reusable protobuf writer for channel headers, driven by the generated ChannelHeader encoder. */
export class ChannelHeaderWriter extends BufferWriter {
  // Not in the protobufjs typings, but the only way its writers grow.
  declare private readonly _reserve: (byteLength: number) => void;

  /**
   * One native UTF-8 write for every length. An unpaired surrogate becomes U+FFFD, where the
   * per-character loop of protobufjs would emit invalid UTF-8.
   */
  override string(value: string): this {
    this.fork();
    this._reserve(value.length * MAX_UTF8_BYTES_PER_UTF16_UNIT);
    this.pos += (this.buf as Buffer).write(value, this.pos, 'utf8');
    this.ldelim();
    return this;
  }

  /** Unlike `reset`, also drops nested messages that a failed encode left open. */
  clear(): void {
    this.pos = 0;
    // Emptying an already empty array would drop its storage, so the next string allocates again.
    if (this.states !== null && this.states.length !== 0) this.states.length = 0;
  }
}
