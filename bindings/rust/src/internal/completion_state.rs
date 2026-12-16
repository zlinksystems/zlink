// SPDX-License-Identifier: MPL-2.0

//! Per-operation snapshots and the socket's completion registry.

use arc_swap::{ArcSwap, ArcSwapOption};
use atomic_take::AtomicTake;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize};
use std::task::Waker;

use crate::contracts::errors::errors::{RequestError, SubmitError};
use crate::contracts::messaging::message::Message;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CompletionEntryKind {
    SendRetry,
    Request,
}

#[derive(Clone)]
pub(crate) enum CompletionOutcome {
    Writable {
        completion_id: u64,
        result: Result<(), SubmitError>,
    },
    // Old snapshots may still exist when the reply future takes the parts.
    Request(Arc<AtomicTake<Result<Vec<Message>, RequestError>>>),
}

#[derive(Clone, Default)]
pub(crate) enum Phase {
    #[default]
    Submitting,
    Waiting {
        id: u64,
        writable: bool,
    },
    Early(CompletionOutcome),
    Ready(CompletionOutcome),
    // Close won before Core returned the kind of the outstanding operation.
    Closing,
    Detached,
}

#[derive(Clone, Default)]
pub(crate) struct EntryState {
    pub(crate) phase: Phase,
    pub(crate) admission_failure: Option<SubmitError>,
    pub(crate) reply_detached: bool,
    pub(crate) writable_waker: Option<Waker>,
    pub(crate) request_waker: Option<Waker>,
    pub(crate) waiter: Option<Arc<AtomicU32>>,
}

pub(crate) struct CompletionEntry {
    pub(crate) kind: CompletionEntryKind,
    pub(crate) state: ArcSwap<EntryState>,
}

pub(crate) type Bucket = ArcSwapOption<Vec<(usize, Arc<CompletionEntry>)>>;

pub(crate) struct CompletionOwner {
    pub(crate) socket: usize,
    // An empty vector accepts insertions. None seals a bucket permanently.
    pub(crate) buckets: [Bucket; 32],
    pub(crate) next_context: AtomicUsize,
    pub(crate) public_owner: AtomicUsize,
    pub(crate) draining: AtomicBool,
}
