// SPDX-License-Identifier: MPL-2.0

//! Storage for the socket registry and each independent completion.

use std::cell::UnsafeCell;
use std::sync::atomic::{
    AtomicBool, AtomicPtr, AtomicU8, AtomicU64, AtomicUsize, Ordering::SeqCst,
};
use std::task::Waker;
use std::thread::Thread;

use crate::contracts::errors::errors::{RequestError, SubmitError};
use crate::contracts::messaging::message::Message;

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
    Request(Result<Vec<Message>, RequestError>),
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

pub(crate) struct CompletionEntry {
    pub(crate) kind: CompletionEntryKind,
    pub(crate) key: AtomicUsize,
    pub(crate) next: AtomicPtr<CompletionEntry>,
    pub(crate) retired_next: AtomicPtr<CompletionEntry>,
    pub(crate) phase: AtomicU8,
    pub(crate) token: AtomicU64,
    pub(crate) captured_token: AtomicU64,
    pub(crate) reply: Slot<Result<Vec<Message>, RequestError>>,
    pub(crate) writable_failure: AtomicU64,
    pub(crate) admission_failure: Slot<SubmitError>,
    pub(crate) reply_detached: AtomicBool,
    pub(crate) writable_waker: Slot<Waker>,
    pub(crate) request_waker: Slot<Waker>,
    pub(crate) waiter: Slot<Thread>,
    pub(crate) waiting: AtomicBool,
}

// Context IDs are sequential. Sharding bounds contention without limiting
// the number of outstanding requests.
pub(crate) const BUCKET_COUNT: usize = 32;

#[derive(Default)]
pub(crate) struct Bucket {
    pub(crate) head: AtomicPtr<CompletionEntry>,
    pub(crate) retired: AtomicPtr<CompletionEntry>,
    pub(crate) readers: AtomicUsize,
    pub(crate) removals: AtomicUsize,
}

pub(crate) struct CompletionOwner {
    pub(crate) socket: usize,
    pub(crate) buckets: [Bucket; BUCKET_COUNT],
    pub(crate) closed: AtomicBool,
    pub(crate) next_context: AtomicUsize,
    pub(crate) public_owner: AtomicUsize,
    pub(crate) draining: AtomicBool,
}
