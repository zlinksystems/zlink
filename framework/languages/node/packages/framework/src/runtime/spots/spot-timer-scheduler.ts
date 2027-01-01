import type { ZLinkTimerClock } from './spot-timer';

interface Entry {
  due: number;
  sequence: number;
  index: number;
  fire: () => void;
}

const schedulers = new WeakMap<ZLinkTimerClock, SpotTimerScheduler>();

export function schedulerFor(clock: ZLinkTimerClock): SpotTimerScheduler {
  let scheduler = schedulers.get(clock);
  if (scheduler === undefined) {
    scheduler = new SpotTimerScheduler(clock);
    schedulers.set(clock, scheduler);
  }
  return scheduler;
}

function earlier(a: Entry, b: Entry): boolean {
  return a.due < b.due || (a.due === b.due && a.sequence < b.sequence);
}

class SpotTimerScheduler {
  private readonly heap: Entry[] = [];
  private sequence = 0;
  private alarm?: { handle: unknown; due: number };

  constructor(private readonly clock: ZLinkTimerClock) {}

  schedule(fire: () => void, delay: number): () => void {
    const entry = {
      due: this.clock.now() + delay,
      sequence: this.sequence++,
      index: this.heap.length,
      fire
    };
    this.heap.push(entry);
    this.adjust(entry);
    try {
      this.arm();
    } catch (error) {
      this.remove(entry);
      throw error;
    }
    return () => {
      if (entry.index < 0) return;
      this.remove(entry);
      this.arm();
    };
  }

  private arm(): void {
    const next = this.heap.at(0);
    if (this.alarm !== undefined && next !== undefined && this.alarm.due === next.due) return;
    const previous = this.alarm;
    if (next !== undefined) {
      const alarm = { due: next.due, handle: undefined as unknown };
      alarm.handle = this.clock.setTimeout(
        () => {
          if (this.alarm !== alarm) return;
          this.alarm = undefined;
          const now = Math.max(alarm.due, this.clock.now());
          const limit = this.sequence;
          try {
            while (
              this.heap.length > 0 &&
              this.heap[0].due <= now &&
              this.heap[0].sequence < limit
            ) {
              const entry = this.heap[0];
              this.remove(entry);
              entry.fire();
            }
          } finally {
            this.arm();
          }
        },
        Math.max(0, next.due - this.clock.now())
      );
      this.alarm = alarm;
    } else {
      this.alarm = undefined;
    }
    if (previous !== undefined) this.clock.clearTimeout(previous.handle);
  }

  private remove(entry: Entry): void {
    const last = this.heap.pop()!;
    if (last !== entry) {
      last.index = entry.index;
      this.heap[last.index] = last;
      this.adjust(last);
    }
    entry.index = -1;
  }

  private adjust(entry: Entry): void {
    let index = entry.index;
    while (index > 0) {
      const parent = Math.floor((index - 1) / 2);
      if (!earlier(entry, this.heap[parent])) break;
      this.heap[index] = this.heap[parent];
      this.heap[index].index = index;
      index = parent;
    }
    while (2 * index + 1 < this.heap.length) {
      let child = 2 * index + 1;
      if (child + 1 < this.heap.length && earlier(this.heap[child + 1], this.heap[child])) child++;
      if (!earlier(this.heap[child], entry)) break;
      this.heap[index] = this.heap[child];
      this.heap[index].index = index;
      index = child;
    }
    this.heap[index] = entry;
    entry.index = index;
  }
}
