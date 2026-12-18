// SPDX-License-Identifier: MPL-2.0

//! Storage for the socket registry and each independent completion.

use std::cell::UnsafeCell;
use std::ffi::c_void;
use std::sync::atomic::{
    AtomicBool, AtomicPtr, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering::SeqCst,
};
use std::task::Waker;
use std::thread::Thread;

use crate::contracts::errors::errors::{RequestError, SubmitError};
use crate::contracts::messaging::message::Message;

const _: () = assert!(
    std::mem::size_of::<usize>() == 8 && std::mem::size_of::<*mut c_void>() == 8,
    "zlink Rust binding requires a 64-bit platform (doc/building/platforms.ko.md)"
);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CompletionEntryKind {
    SendRetry,
    Request,
}

pub(crate) enum CompletionOutcome {
    Writable {
        completion_id: u64,
        result: Result<(), SubmitError>,
    },
    Request {
        completion_id: u64,
        result: Result<Vec<Message>, RequestError>,
    },
}

// Only the successful transition from EMPTY or FULL accesses the value.
// A concurrent peer returns immediately and checks the operation phase.
pub(crate) struct Slot<T> {
    state: AtomicU8,
    value: UnsafeCell<Option<T>>,
}

// No references to T escape. Moving a value between threads requires Send.
unsafe impl<T: Send> Sync for Slot<T> {}

impl<T> Default for Slot<T> {
    fn default() -> Self {
        Self {
            state: AtomicU8::new(Self::EMPTY),
            value: UnsafeCell::new(None),
        }
    }
}

impl<T> Slot<T> {
    const EMPTY: u8 = 0;
    const MOVING: u8 = 1;
    const FULL: u8 = 2;

    pub(crate) fn put(&self, value: T) -> bool {
        if self
            .state
            .compare_exchange(Self::EMPTY, Self::MOVING, SeqCst, SeqCst)
            .is_err()
        {
            return false;
        }
        // EMPTY grants the producer exclusive access to an empty Option.
        unsafe { *self.value.get() = Some(value) };
        self.state.store(Self::FULL, SeqCst);
        true
    }

    pub(crate) fn take(&self) -> Option<T> {
        if self.state.load(SeqCst) != Self::FULL
            || self
                .state
                .compare_exchange(Self::FULL, Self::MOVING, SeqCst, SeqCst)
                .is_err()
        {
            return None;
        }
        // The successful consumer moves the value before allowing reuse.
        let value = unsafe { (*self.value.get()).take() };
        self.state.store(Self::EMPTY, SeqCst);
        value
    }
}

pub(crate) struct WaiterNode {
    pub(crate) thread: Thread,
    pub(crate) notified: AtomicBool,
    pub(crate) next: AtomicPtr<WaiterNode>,
}

pub(crate) struct CompletionEntry {
    pub(crate) kind: CompletionEntryKind,
    pub(crate) phase: AtomicU8,
    pub(crate) token: AtomicU64,
    pub(crate) captured_token: AtomicU64,
    pub(crate) reply: Slot<Result<Vec<Message>, RequestError>>,
    pub(crate) writable_failure: AtomicU64,
    pub(crate) admission_failure: Slot<SubmitError>,
    pub(crate) reply_detached: AtomicBool,
    pub(crate) writable_waker: Slot<Waker>,
    pub(crate) request_waker: Slot<Waker>,
    pub(crate) waiters: AtomicPtr<WaiterNode>,
    pub(crate) waiter_count: AtomicU32,
}

// Supported platforms are 64-bit only (doc/building/platforms.ko.md).
// - Context key: (generation << 24) | index  (generation in [1, 2^40 - 1], never 0)
// - Free head:   (tag << 24) | (index + 1)   (low 24 bits == 0 means empty)
// Segments 0..17 hold 64 << s slots each, totaling (64 << 18) - 64 = 16,777,152
// slots, so every valid (index + 1) fits in 24 bits with 0 reserved for empty.
pub(crate) const INDEX_BITS: u32 = 24;
pub(crate) const GENERATION_BITS: u32 = 64 - INDEX_BITS;
#[cfg(test)]
pub(crate) const TAG_BITS: u32 = 64 - INDEX_BITS;
pub(crate) const INDEX_MASK: u64 = (1u64 << INDEX_BITS) - 1;
pub(crate) const GENERATION_MASK: u64 = (1u64 << GENERATION_BITS) - 1;
pub(crate) const TAG_STEP: u64 = 1u64 << INDEX_BITS;
pub(crate) const FIRST_SEGMENT: u32 = 64;
pub(crate) const MAX_SEGMENT_COUNT: usize = 18;

pub(crate) const fn slot_limit_for(segments: usize) -> u32 {
    (FIRST_SEGMENT << segments) - FIRST_SEGMENT
}

const _: () = assert!(
    slot_limit_for(MAX_SEGMENT_COUNT) as u64 <= INDEX_MASK,
    "all slot indices + 1 must fit in INDEX_BITS with 0 reserved for empty"
);

#[inline]
pub(crate) const fn segment_of_index(index: u32) -> usize {
    let position = (index as u64) + (FIRST_SEGMENT as u64);
    ((FIRST_SEGMENT as u64).leading_zeros() - position.leading_zeros()) as usize
}

#[inline]
pub(crate) const fn next_generation(current: u64) -> u64 {
    let next = current.wrapping_add(1) & GENERATION_MASK;
    if next != 0 { next } else { 1 }
}

#[inline]
pub(crate) const fn encode_key(generation: u64, index: u32) -> usize {
    ((generation << INDEX_BITS) | (index as u64)) as usize
}

#[inline]
pub(crate) const fn decode_key(key: usize, slot_limit: u32) -> Option<u32> {
    let raw = key as u64;
    if (raw >> INDEX_BITS) == 0 {
        return None;
    }
    let index = (raw & INDEX_MASK) as u32;
    if index < slot_limit {
        Some(index)
    } else {
        None
    }
}

pub(crate) struct CompletionSlot {
    pub(crate) refs: AtomicU32,
    pub(crate) next_free: AtomicU32,
    pub(crate) index: u32,
    pub(crate) generation: UnsafeCell<u64>,
    pub(crate) key: UnsafeCell<usize>,
    pub(crate) entry: UnsafeCell<*const CompletionEntry>,
}

// SAFETY: `generation`, `key`, and `entry` are mutated only by the sole owner
// of an idle slot (`refs == 0`) or by the final `unpin` (`refs: 2 -> 1`), and
// read only while holding a live pin. `CompletionEntry` is `Send + Sync`.
unsafe impl Send for CompletionSlot {}
unsafe impl Sync for CompletionSlot {}

pub(crate) struct CompletionOwner {
    pub(crate) socket: usize,
    pub(crate) segment_count: usize,
    pub(crate) slot_limit: u32,
    pub(crate) segments: [AtomicPtr<CompletionSlot>; MAX_SEGMENT_COUNT],
    // Monotonic bump counter for never-used slots in [0, slot_limit].
    pub(crate) allocated: AtomicU32,
    // Lock-free free slot stack: `(40-bit tag << 24) | (index + 1)`; low 24 bits == 0 is empty.
    pub(crate) free_head: AtomicU64,
    pub(crate) closed: AtomicBool,
    pub(crate) public_owner: AtomicUsize,
    pub(crate) draining: AtomicBool,
}
