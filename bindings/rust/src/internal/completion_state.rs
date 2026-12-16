// SPDX-License-Identifier: MPL-2.0

//! Per-operation snapshots and the socket's completion registry.

use arc_swap::ArcSwap;
use atomic_take::AtomicTake;
use std::collections::HashMap;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, Mutex};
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

pub(crate) struct OwnerState {
    pub(crate) entries: HashMap<usize, Arc<CompletionEntry>>,
    pub(crate) public_owner: Option<usize>,
}

/// The single drain owner and provisional registry for one native socket.
pub(crate) struct CompletionOwner {
    pub(crate) socket: usize,
    pub(crate) state: Mutex<OwnerState>,
    /// Serializes completion pulls (public drain and inline blocking request)
    /// with owner changes. Submits never take it: an entry is registered before
    /// the native call and a completion that arrives first joins the submit
    /// result inside the entry.
    pub(crate) completion_gate: Mutex<()>,
    /// Set once Core accepted the close. Registration checks it under `state`.
    pub(crate) closed: AtomicBool,
    pub(crate) next_context: AtomicUsize,
}

unsafe impl Send for CompletionOwner {}
unsafe impl Sync for CompletionOwner {}
