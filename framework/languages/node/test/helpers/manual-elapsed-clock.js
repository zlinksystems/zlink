'use strict';

/** Two clocks a test moves together or apart, in milliseconds. */
class ManualElapsedClock {
  #monotonicMs = 1_000_000;
  #wallMs = 1_800_000_000_000;

  monotonicMs() {
    return this.#monotonicMs;
  }

  wallMs() {
    return Math.floor(this.#wallMs);
  }

  advance(elapsedMs) {
    this.#monotonicMs += elapsedMs;
    this.#wallMs += elapsedMs;
  }

  /** The monotonic clock of Linux and macOS stops while the host is suspended. */
  suspend(elapsedMs) {
    this.moveWallClock(elapsedMs);
  }

  moveWallClock(changeMs) {
    this.#wallMs += changeMs;
  }
}

module.exports = { ManualElapsedClock };
