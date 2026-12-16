// SPDX-License-Identifier: MPL-2.0

//! Submitters and the single drain consumer join on the operation's snapshot.
//! Only the winning transition delivers notifications. No native call or
//! user wake runs inside a retried update.

use crate::internal::Bucket;
use arc_swap::ArcSwap;
use atomic_take::AtomicTake;
use std::ffi::c_void;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::atomic::{AtomicPtr, Ordering::SeqCst};
use std::task::{Poll, Waker};

use crate::contracts::errors::errors::{
    ConfigError, RecvError, RequestError, RequestResult, SubmitError, SubmitResult, ZlinkError,
};
use crate::contracts::messaging::message::Message;
use crate::internal::{
    CompletionEntry, CompletionEntryKind, CompletionOutcome, CompletionOwner, EntryState, Phase,
};
use crate::native::ffi;
use crate::runtime::errors::native_errors::{check_recv_rc, request_error_from_result};

type Wakers = [Option<Waker>; 2];

struct Capture {
    wakers: Wakers,
    early: bool,
    detached: bool,
}

impl CompletionOutcome {
    fn request(result: Result<Vec<Message>, RequestError>) -> Self {
        Self::Request(Arc::new(AtomicTake::new(result)))
    }

    fn matches_token(&self, id: u64) -> bool {
        !matches!(self, Self::Writable {completion_id, ..} if *completion_id != id)
    }

    fn terminated(writable: bool) -> Self {
        if writable {
            Self::Writable {
                completion_id: 0,
                result: Err(SubmitError::new(SubmitResult::Terminated, libc::ESHUTDOWN)),
            }
        } else {
            Self::request(Err(RequestError::new(
                RequestResult::Terminated,
                libc::ESHUTDOWN,
            )))
        }
    }
}

impl EntryState {
    fn settle(&mut self, outcome: CompletionOutcome) -> Wakers {
        let wakers = match &outcome {
            CompletionOutcome::Writable { result, .. } => [
                self.writable_waker.take(),
                if result.is_err() {
                    self.request_waker.take()
                } else {
                    None
                },
            ],
            CompletionOutcome::Request(_) => [self.request_waker.take(), None],
        };
        self.phase = Phase::Ready(outcome);
        wakers
    }

    fn detach(&mut self) -> bool {
        let removable = !matches!(self.phase, Phase::Waiting { .. });
        self.phase = Phase::Detached;
        self.writable_waker = None;
        self.request_waker = None;
        removable
    }
}

impl CompletionEntry {
    pub(crate) fn new(kind: CompletionEntryKind) -> Arc<Self> {
        Arc::new(Self {
            kind,
            key: AtomicUsize::new(0),
            next: AtomicPtr::default(),
            retired_next: AtomicPtr::default(),
            state: ArcSwap::from_pointee(EntryState::default()),
        })
    }

    fn update<T>(&self, change: impl Fn(&mut EntryState) -> T) -> T {
        let mut current = self.state.load();
        loop {
            let mut next = EntryState::clone(&current);
            let result = change(&mut next);
            let previous = self.state.compare_and_swap(&current, Arc::new(next));
            if Arc::ptr_eq(&current, &previous) {
                return result;
            }
            current = previous;
        }
    }

    fn publish(&self, id: u64, writable: bool) {
        let (wakers, waiter) = self.update(|s| {
            let wakers = match &s.phase {
                Phase::Detached => [None, None],
                _ if !writable && s.reply_detached => {
                    s.detach();
                    [None, None]
                }
                Phase::Closing => s.settle(CompletionOutcome::terminated(writable)),
                Phase::Early(record) if record.matches_token(id) => s.settle(record.clone()),
                _ => {
                    s.phase = Phase::Waiting { id, writable };
                    [None, None]
                }
            };
            (wakers, s.waiter.take())
        });
        Self::notify(waiter);
        for waker in wakers.into_iter().flatten() {
            waker.wake();
        }
    }

    pub(crate) fn publish_writable(&self, completion_id: u64) {
        self.publish(completion_id, true);
    }

    pub(crate) fn publish_request(&self, completion_id: u64) {
        self.publish(completion_id, false);
    }

    fn capture(&self, completion: &mut ffi::zlink_completion_t) -> Capture {
        self.capture_outcome(completion_outcome(self.kind, completion))
    }

    fn capture_outcome(&self, outcome: CompletionOutcome) -> Capture {
        let (captured, waiter) = self.update(|s| {
            let (wakers, waiter) = match s.phase {
                Phase::Submitting => {
                    s.phase = Phase::Early(outcome.clone());
                    ([None, None], None)
                }
                Phase::Waiting { id, .. } if outcome.matches_token(id) => {
                    (s.settle(outcome.clone()), s.waiter.take())
                }
                _ => ([None, None], None),
            };
            // The Future may already be submitting a new token as soon as
            // this snapshot is visible. Retire only the captured attempt.
            (
                Capture {
                    wakers,
                    early: matches!(s.phase, Phase::Early(_)),
                    detached: matches!(s.phase, Phase::Detached),
                },
                waiter,
            )
        });
        Self::notify(waiter);
        captured
    }

    pub(crate) fn poll_writable(&self, waker: &Waker) -> Poll<Result<(), SubmitError>> {
        if self
            .state
            .load()
            .writable_waker
            .as_ref()
            .is_some_and(|old| old.will_wake(waker))
        {
            return Poll::Pending;
        }
        self.update(|s| {
            if let Phase::Ready(CompletionOutcome::Writable { result, .. }) = s.phase {
                if result.is_ok() {
                    s.phase = Phase::Submitting;
                }
                return Poll::Ready(result);
            }
            s.writable_waker = Some(waker.clone());
            Poll::Pending
        })
    }

    pub(crate) fn poll_request(&self, waker: &Waker) -> Poll<Result<Vec<Message>, ZlinkError>> {
        // Ready replies and repeated polls do not publish a new snapshot.
        // If a completion wins the CAS, read its result instead of sleeping.
        let mut state = self.state.load();
        loop {
            if let Some(error) = state.admission_failure {
                return Poll::Ready(Err(error.into()));
            }
            match &state.phase {
                Phase::Ready(CompletionOutcome::Request(reply)) => {
                    return Poll::Ready(
                        reply
                            .take()
                            .expect("live request outcome")
                            .map_err(Into::into),
                    );
                }
                Phase::Ready(CompletionOutcome::Writable {
                    result: Err(error), ..
                }) => {
                    return Poll::Ready(Err((*error).into()));
                }
                _ => {}
            }
            if state
                .request_waker
                .as_ref()
                .is_some_and(|old| old.will_wake(waker))
            {
                return Poll::Pending;
            }
            let mut next = EntryState::clone(&state);
            next.request_waker = Some(waker.clone());
            let previous = self.state.compare_and_swap(&state, Arc::new(next));
            if Arc::ptr_eq(&state, &previous) {
                return Poll::Pending;
            }
            state = previous;
        }
    }

    pub(crate) fn fail_admission(&self, error: SubmitError) -> bool {
        let (waker, removable, waiter) = self.update(|s| {
            let error = match s.phase {
                Phase::Ready(CompletionOutcome::Writable {
                    result: Err(cause), ..
                }) => cause,
                _ => error,
            };
            s.admission_failure.get_or_insert(error);
            (s.request_waker.take(), s.detach(), s.waiter.take())
        });
        Self::notify(waiter);
        if let Some(waker) = waker {
            waker.wake();
        }
        removable
    }

    pub(crate) fn detach_reply(&self) -> bool {
        self.update(|s| {
            s.reply_detached = true;
            s.request_waker = None;
            // A WRITABLE (including the interval inside the next submit)
            // still belongs to the admission future.
            match s.phase {
                Phase::Waiting {
                    writable: false, ..
                }
                | Phase::Ready(CompletionOutcome::Request(_)) => s.detach(),
                _ => false,
            }
        })
    }

    pub(crate) fn detach(&self) -> bool {
        let (removable, waiter) = self.update(|s| (s.detach(), s.waiter.take()));
        Self::notify(waiter);
        removable
    }

    fn shutdown(&self) {
        let (wakers, waiter) = self.update(|s| {
            let writable = match s.phase {
                Phase::Waiting { writable, .. } => writable,
                Phase::Submitting => {
                    s.phase = Phase::Closing;
                    return ([None, None], None);
                }
                // A delivered record retains its result across close.
                _ => return ([None, None], None),
            };
            (
                s.settle(CompletionOutcome::terminated(writable)),
                s.waiter.take(),
            )
        });
        Self::notify(waiter);
        for waker in wakers.into_iter().flatten() {
            waker.wake();
        }
    }

    fn notify(waiter: Option<Arc<AtomicU32>>) {
        if let Some(waiter) = waiter {
            #[cfg(test)]
            BEFORE_ENTRY_NOTIFY.with(|hook| {
                if let Some(hook) = hook.take() {
                    hook();
                }
            });
            waiter.store(1, Ordering::Release);
            atomic_wait::wake_one(&*waiter);
        }
    }

    // Only the blocking request caller and the drainer of an early record
    // wait for a result (§4, §5). The signal belongs to this result, not the thread.
    fn wait_for_result(&self, pending: impl Fn(&Phase) -> bool) {
        loop {
            let signal = Arc::new(AtomicU32::new(0));
            if !self.update(|s| {
                if !pending(&s.phase) {
                    s.waiter = None;
                    return false;
                }
                s.waiter = Some(signal.clone());
                true
            }) {
                return;
            }
            #[cfg(test)]
            BEFORE_ENTRY_WAIT.with(|hook| {
                if let Some(hook) = hook.take() {
                    hook();
                }
            });
            // A public owner can leave between the predicate and waiter CAS.
            if pending(&self.state.load().phase) {
                atomic_wait::wait(&signal, 0);
            }
        }
    }

    fn wait_request(&self) -> Result<Vec<Message>, RequestError> {
        if !self.is_settled() {
            self.wait_for_result(|phase| !matches!(phase, Phase::Ready(_)));
        }
        match &self.state.load().phase {
            Phase::Ready(CompletionOutcome::Request(outcome)) => {
                outcome.take().expect("blocking request outcome")
            }
            _ => unreachable!("expected request completion"),
        }
    }

    fn is_settled(&self) -> bool {
        matches!(self.state.load().phase, Phase::Ready(_))
    }
}

// A public poller never waits for an inline consumer. Blocking callers sleep
// on their own result and recheck progress when the current driver leaves.
struct Drain<'a>(&'a CompletionOwner);

enum DrainKind {
    Public,
    Inline,
}

impl Drop for Drain<'_> {
    fn drop(&mut self) {
        self.0.draining.store(false, Ordering::SeqCst);
        if self.0.public_owner.load(Ordering::SeqCst) == 0 {
            self.0.wake_blocking_requests();
        }
    }
}

// Each link owns one Arc. A reader enters before loading any link. Removed
// nodes keep their next link intact until all pre-existing readers have left.
struct Visit<'a>(&'a Bucket);

impl Drop for Visit<'_> {
    fn drop(&mut self) {
        let bucket = self.0;
        if bucket.readers.fetch_sub(1, SeqCst) != 1 {
            return;
        }
        // Detach before checking for new visits. A new reader could have
        // followed a link retired after the decrement above.
        loop {
            let mut node = bucket.retired.swap(ptr::null_mut(), SeqCst);
            if node.is_null() {
                return;
            }
            let release = bucket.readers.load(SeqCst) == 0;
            while !node.is_null() {
                // Only this detached batch owns these registry references.
                let next = unsafe { (*node).retired_next.load(SeqCst) };
                if release {
                    unsafe { drop(Arc::from_raw(node)) };
                } else {
                    bucket.retire(node);
                }
                node = next;
            }
            // A visit that ended during requeue may have missed this batch.
            if release || bucket.readers.load(SeqCst) != 0 {
                return;
            }
        }
    }
}

impl Bucket {
    fn insert(&self, entry: &Arc<CompletionEntry>) {
        let raw = Arc::into_raw(entry.clone()).cast_mut();
        let _visit = self.enter();
        let mut head = self.head.load(SeqCst);
        loop {
            entry.next.store(head, Ordering::Relaxed);
            match self.head.compare_exchange_weak(head, raw, SeqCst, SeqCst) {
                Ok(_) => return,
                Err(current) => head = current,
            }
        }
    }

    fn enter(&self) -> Visit<'_> {
        self.readers.fetch_add(1, SeqCst);
        Visit(self)
    }

    fn visit<T>(
        &self,
        mut f: impl FnMut(&CompletionEntry, *const CompletionEntry) -> Option<T>,
    ) -> Option<T> {
        let _visit = self.enter();
        let mut node = self.head.load(SeqCst);
        while !node.is_null() {
            // The visit protects every linked and subsequently retired Arc.
            let entry = unsafe { &*node };
            if let Some(value) = f(entry, node) {
                return Some(value);
            }
            node = entry.next.load(SeqCst);
        }
        None
    }

    fn remove(&self, key: usize) {
        if key != 0
            && self
                .visit(|entry, _| {
                    (entry.key.load(SeqCst) == key && entry.key.swap(0, SeqCst) == key)
                        .then_some(())
                })
                .is_some()
        {
            self.sweep();
        }
    }

    // One caller splices out tombstones. Concurrent removers only mark their
    // key and post another pass. No caller waits for reclamation.
    fn sweep(&self) {
        if self.removals.fetch_add(1, SeqCst) != 0 {
            return;
        }
        let _visit = self.enter();
        loop {
            let pending = self.removals.load(SeqCst);
            let mut link = &self.head;
            let mut node = link.load(SeqCst);
            while !node.is_null() {
                // Only this pass unlinks nodes. Insertion can change the head.
                let entry = unsafe { &*node };
                let next = entry.next.load(SeqCst);
                if entry.key.load(SeqCst) != 0 {
                    link = &entry.next;
                    node = next;
                } else {
                    match link.compare_exchange(node, next, SeqCst, SeqCst) {
                        Ok(_) => {
                            self.retire(node);
                            node = next;
                        }
                        Err(head) => node = head,
                    }
                }
            }
            if self.removals.fetch_sub(pending, SeqCst) == pending {
                break;
            }
        }
    }

    fn retire(&self, node: *mut CompletionEntry) {
        let mut head = self.retired.load(SeqCst);
        loop {
            // The unlinked node still owns its registry reference.
            unsafe { (*node).retired_next.store(head, SeqCst) };
            match self
                .retired
                .compare_exchange_weak(head, node, SeqCst, SeqCst)
            {
                Ok(_) => break,
                Err(current) => head = current,
            }
        }
    }
}

impl Drop for Bucket {
    fn drop(&mut self) {
        // Exclusive access excludes visits and insertions.
        for (mut node, retired) in [
            (*self.head.get_mut(), false),
            (*self.retired.get_mut(), true),
        ] {
            while !node.is_null() {
                let entry = unsafe { Arc::from_raw(node) };
                node = if retired {
                    entry.retired_next.load(SeqCst)
                } else {
                    entry.next.load(SeqCst)
                };
            }
        }
    }
}

impl CompletionOwner {
    pub(crate) fn new(socket: *mut c_void) -> Arc<Self> {
        Arc::new(Self {
            socket: socket as usize,
            buckets: std::array::from_fn(|_| Bucket::default()),
            closed: AtomicBool::new(false),
            next_context: AtomicUsize::new(1),
            public_owner: AtomicUsize::new(0),
            draining: AtomicBool::new(false),
        })
    }

    pub(crate) fn next_context(&self) -> *mut c_void {
        let mut id = self.next_context.load(Ordering::Relaxed);
        loop {
            let next = id.checked_add(1).expect("completion contexts exhausted");
            match self.next_context.compare_exchange_weak(
                id,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return id as *mut c_void,
                Err(observed) => id = observed,
            }
        }
    }

    fn closed(&self) -> bool {
        self.closed.load(SeqCst)
    }

    pub(crate) fn ensure_open(&self) -> Result<(), SubmitError> {
        if self.closed() {
            Err(SubmitError::new(SubmitResult::Terminated, libc::ESHUTDOWN))
        } else {
            Ok(())
        }
    }

    pub(crate) fn ensure_public_owner(&self) -> Result<(), SubmitError> {
        self.require_owner(SubmitResult::InvalidState)
    }

    fn require_owner(&self, closed: SubmitResult) -> Result<(), SubmitError> {
        if self.closed() {
            Err(SubmitError::new(closed, libc::ESHUTDOWN))
        } else if self.public_owner.load(Ordering::Acquire) == 0 {
            Err(SubmitError::new(SubmitResult::InvalidState, libc::EBUSY))
        } else {
            Ok(())
        }
    }

    fn bucket(&self, key: usize) -> &crate::internal::Bucket {
        &self.buckets[key % self.buckets.len()]
    }

    fn register(
        &self,
        key: usize,
        kind: CompletionEntryKind,
    ) -> Result<Arc<CompletionEntry>, SubmitError> {
        let entry = CompletionEntry::new(kind);
        entry.key.store(key, Ordering::Relaxed);
        self.bucket(key).insert(&entry);
        // A concurrent close either visits the new head or precedes this load.
        if self.closed() {
            self.unregister(key as *mut c_void);
            return Err(SubmitError::new(
                if kind == CompletionEntryKind::Request {
                    SubmitResult::InvalidState
                } else {
                    SubmitResult::Terminated
                },
                libc::ESHUTDOWN,
            ));
        }
        Ok(entry)
    }

    pub(crate) fn register_request(
        &self,
    ) -> Result<(Arc<CompletionEntry>, *mut c_void), SubmitError> {
        let context = self.next_context();
        let entry = self.register(context as usize, CompletionEntryKind::Request)?;
        Ok((entry, context))
    }

    pub(crate) fn register_send(
        &self,
        context: *mut c_void,
    ) -> Result<Arc<CompletionEntry>, SubmitError> {
        self.require_owner(SubmitResult::Terminated)?;
        self.register(context as usize, CompletionEntryKind::SendRetry)
    }

    pub(crate) fn publish_send_token(
        &self,
        entry: &CompletionEntry,
        completion_id: u64,
    ) -> Result<(), SubmitError> {
        self.require_owner(SubmitResult::Terminated)?;
        entry.publish_writable(completion_id);
        Ok(())
    }

    pub(crate) fn unregister(&self, user_context: *mut c_void) {
        let key = user_context as usize;
        self.bucket(key).remove(key);
    }

    fn find(&self, key: usize) -> Option<Arc<CompletionEntry>> {
        self.bucket(key).visit(|entry, ptr| {
            if entry.key.load(SeqCst) != key || key == 0 {
                return None;
            }
            // The bucket retains its Arc until this visit ends.
            unsafe {
                Arc::increment_strong_count(ptr);
                Some(Arc::from_raw(ptr))
            }
        })
    }

    fn try_drain(&self, owner: usize) -> Option<Drain<'_>> {
        if self.public_owner.load(Ordering::SeqCst) != owner
            || self
                .draining
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::Relaxed)
                .is_err()
        {
            return None;
        }
        let drain = Drain(self);
        (self.public_owner.load(Ordering::SeqCst) == owner).then_some(drain)
    }

    pub(crate) fn drain(&self, owner: usize) -> Result<usize, RecvError> {
        let Some(drain) = self.try_drain(owner) else {
            return Ok(0);
        };
        let mut processed = 0;
        let mut wakers = Vec::new();
        let mut failure = None;
        while !self.closed() && self.public_owner.load(Ordering::Acquire) == owner {
            let mut completion = ffi::zlink_completion_t::empty();
            let rc = unsafe {
                ffi::zlink_completion_recv(
                    self.socket as *mut c_void,
                    &mut completion,
                    ffi::ZLINK_RECV_DONTWAIT,
                )
            };
            if rc == crate::contracts::errors::errors::RecvResult::NoData as i32 {
                break;
            }
            if rc != crate::contracts::errors::errors::RecvResult::Ok as i32 {
                failure = Some(check_recv_rc(rc).expect_err("failed completion receive"));
                break;
            }

            wakers.extend(
                self.capture_completion(&mut completion, DrainKind::Public)
                    .into_iter()
                    .flatten(),
            );
            processed += 1;
        }

        drop(drain);
        for waker in wakers {
            waker.wake();
        }
        failure.map_or(Ok(processed), Err)
    }

    /// Completes a blocking REQUEST on the caller thread when no public poller
    /// owns this socket. A public owner, when present, remains the only drainer.
    pub(crate) fn wait_request_inline(
        self: &Arc<Self>,
        entry: &Arc<CompletionEntry>,
    ) -> Result<Vec<Message>, ZlinkError> {
        while !entry.is_settled() {
            let Some(_drain) = self.try_drain(0) else {
                entry.wait_for_result(|phase| {
                    !matches!(phase, Phase::Ready(_))
                        && (self.public_owner.load(Ordering::SeqCst) != 0
                            || self.draining.load(Ordering::SeqCst))
                });
                continue;
            };
            while !entry.is_settled() && self.public_owner.load(Ordering::SeqCst) == 0 {
                if self.closed() {
                    return entry.wait_request().map_err(Into::into);
                }
                let mut completion = ffi::zlink_completion_t::empty();
                let rc = unsafe {
                    ffi::zlink_completion_recv(self.socket as *mut c_void, &mut completion, 0)
                };
                if rc == crate::contracts::errors::errors::RecvResult::NoData as i32 {
                    continue;
                }
                if let Err(error) = check_recv_rc(rc) {
                    entry.detach();
                    return Err(error.into());
                }
                for waker in self
                    .capture_completion(&mut completion, DrainKind::Inline)
                    .into_iter()
                    .flatten()
                {
                    waker.wake();
                }
            }
        }
        entry.wait_request().map_err(Into::into)
    }

    fn capture_completion(
        &self,
        completion: &mut ffi::zlink_completion_t,
        kind: DrainKind,
    ) -> Wakers {
        #[cfg(test)]
        BEFORE_COMPLETION_CAPTURE.with(|hook| {
            if let Some(hook) = hook.take() {
                hook();
            }
        });
        let context = completion.user_context as usize;
        let entry = self.find(context);
        if let Some(entry) = entry {
            let request_completion =
                completion.kind == ffi::zlink_completion_kind_t::ZLINK_COMPLETION_REQUEST;
            let captured = entry.capture(completion);
            // Only a public wait reports progress for this record (§5).
            // An inline caller can keep pulling until its own reply arrives.
            if captured.early && matches!(kind, DrainKind::Public) {
                entry.wait_for_result(|phase| matches!(phase, Phase::Early(_)));
            }
            if request_completion
                || captured.detached
                || (captured.early && matches!(entry.state.load().phase, Phase::Detached))
            {
                self.unregister(context as *mut c_void);
            }
            captured.wakers
        } else {
            // SEND contexts are registered before Core sees them and never
            // reused. An absent context has no submit left to join.
            unsafe { ffi::zlink_completion_close(completion) };
            [None, None]
        }
    }

    pub(crate) fn acquire_public_with(
        self: &Arc<Self>,
        poller_owner: usize,
        acquire: impl FnOnce() -> Result<(), ConfigError>,
    ) -> Result<(), ConfigError> {
        acquire()?;
        self.public_owner.store(poller_owner, Ordering::SeqCst);
        Ok(())
    }

    pub(crate) fn release_public_with(
        &self,
        poller_owner: usize,
        release: impl FnOnce() -> Result<(), ConfigError>,
    ) -> Result<(), ConfigError> {
        release()?;
        self.release_public(poller_owner);
        Ok(())
    }

    pub(crate) fn release_public(&self, poller_owner: usize) {
        if self
            .public_owner
            .compare_exchange(poller_owner, 0, Ordering::SeqCst, Ordering::Relaxed)
            .is_ok()
        {
            self.wake_blocking_requests();
        }
    }

    fn wake_blocking_requests(&self) {
        for bucket in &self.buckets {
            bucket.visit(|entry, _| {
                let state = entry.state.load();
                if matches!(
                    state.phase,
                    Phase::Waiting {
                        writable: false,
                        ..
                    }
                ) {
                    CompletionEntry::notify(state.waiter.clone());
                }
                None::<()>
            });
        }
    }

    /// Calls Core close and settles the registry only after Core accepted it.
    /// Core close is fail-fast: `EBUSY` reaches the caller as-is, and nothing
    /// here waits for in-flight calls or retries.
    pub(crate) fn close_with(self: &Arc<Self>, close_native: impl FnOnce() -> i32) -> i32 {
        let rc = close_native();
        if rc == crate::CloseResult::Ok as i32 {
            self.shutdown();
        }
        rc
    }

    /// Fails every registered entry that Core has not delivered a record for.
    /// A record already delivered keeps its result.
    pub(crate) fn shutdown(self: &Arc<Self>) {
        self.closed.store(true, SeqCst);
        for bucket in &self.buckets {
            bucket.visit(|entry, _| {
                if entry.key.swap(0, SeqCst) != 0 {
                    entry.shutdown();
                }
                None::<()>
            });
            bucket.sweep();
        }
    }
}

fn writable_outcome(
    kind: ffi::zlink_completion_kind_t,
    completion_id: u64,
    send_result: i32,
    send_terminal_errno: i32,
) -> CompletionOutcome {
    let result = if kind != ffi::zlink_completion_kind_t::ZLINK_COMPLETION_WRITABLE {
        Err(SubmitError::new(SubmitResult::InternalError, libc::EPROTO))
    } else if send_result == ffi::zlink_send_complete_result_t::ZLINK_SEND_ADMITTED as i32
        && send_terminal_errno == 0
    {
        Ok(())
    } else if send_result == ffi::zlink_send_complete_result_t::ZLINK_SEND_NOT_FOUND as i32 {
        Err(SubmitError::new(
            SubmitResult::NotFound,
            send_terminal_errno,
        ))
    } else if send_result == ffi::zlink_send_complete_result_t::ZLINK_SEND_NOT_CONNECTED as i32 {
        Err(SubmitError::new(
            SubmitResult::NotConnected,
            send_terminal_errno,
        ))
    } else {
        Err(SubmitError::new(SubmitResult::InternalError, libc::EPROTO))
    };
    CompletionOutcome::Writable {
        completion_id,
        result,
    }
}

fn completion_outcome(
    kind: CompletionEntryKind,
    completion: &mut ffi::zlink_completion_t,
) -> CompletionOutcome {
    struct CloseGuard(*mut ffi::zlink_completion_t);
    impl Drop for CloseGuard {
        fn drop(&mut self) {
            unsafe { ffi::zlink_completion_close(self.0) };
        }
    }
    let _guard = CloseGuard(completion);

    match kind {
        CompletionEntryKind::SendRetry => writable_outcome(
            completion.kind,
            completion.completion_id,
            completion.send_result,
            completion.send_terminal_errno,
        ),
        CompletionEntryKind::Request
            if completion.kind == ffi::zlink_completion_kind_t::ZLINK_COMPLETION_WRITABLE =>
        {
            writable_outcome(
                completion.kind,
                completion.completion_id,
                completion.send_result,
                completion.send_terminal_errno,
            )
        }
        CompletionEntryKind::Request => {
            let outcome = if completion.kind
                != ffi::zlink_completion_kind_t::ZLINK_COMPLETION_REQUEST
            {
                Err(RequestError::new(
                    RequestResult::InternalError,
                    libc::EPROTO,
                ))
            } else if completion.request_result != ffi::zlink_request_result_t::ZLINK_REQUEST_OK {
                Err(request_error_from_result(request_result_from_native(
                    completion.request_result,
                )))
            } else {
                take_completion_parts(completion.reply_parts, completion.reply_part_count)
            };
            CompletionOutcome::request(outcome)
        }
    }
}

fn take_completion_parts(
    parts: *mut ffi::zlink_msg_t,
    count: usize,
) -> Result<Vec<Message>, RequestError> {
    let mut out = Vec::<Message>::with_capacity(count);
    if parts.is_null() {
        return Ok(out);
    }
    for index in 0..count {
        unsafe {
            // Message owns only its native frame. Adopt into the spare Vec
            // element without constructing or moving an initialized wrapper.
            // Field projection makes no assumption about Rust struct layout.
            let destination = out.as_mut_ptr().add(index);
            let raw = std::ptr::addr_of_mut!((*destination).inner.raw);
            if ffi::zlink_msg_adopt(raw, parts.add(index)) != 0 {
                return Err(RequestError::new(
                    RequestResult::InternalError,
                    ffi::zlink_errno(),
                ));
            }
            // Only successfully initialized elements may be dropped. The
            // completion still owns each emptied source header and closes it.
            out.set_len(index + 1);
        }
    }
    Ok(out)
}

fn request_result_from_native(result: ffi::zlink_request_result_t) -> RequestResult {
    match result {
        ffi::zlink_request_result_t::ZLINK_REQUEST_OK => RequestResult::Ok,
        ffi::zlink_request_result_t::ZLINK_REQUEST_TIMED_OUT => RequestResult::TimedOut,
        ffi::zlink_request_result_t::ZLINK_REQUEST_NOT_FOUND => RequestResult::NotFound,
        ffi::zlink_request_result_t::ZLINK_REQUEST_TERMINATED => RequestResult::Terminated,
        ffi::zlink_request_result_t::ZLINK_REQUEST_PROTOCOL_ERROR => RequestResult::ProtocolError,
        ffi::zlink_request_result_t::ZLINK_REQUEST_INTERNAL_ERROR => RequestResult::InternalError,
        ffi::zlink_request_result_t::ZLINK_REQUEST_REJECTED => RequestResult::Rejected,
        ffi::zlink_request_result_t::ZLINK_REQUEST_CONFLICT => RequestResult::Conflict,
        ffi::zlink_request_result_t::ZLINK_REQUEST_BUSY => RequestResult::Busy,
        ffi::zlink_request_result_t::ZLINK_REQUEST_NOT_CONNECTED => RequestResult::NotConnected,
        ffi::zlink_request_result_t::ZLINK_REQUEST_INVALID_ARGUMENT => {
            RequestResult::InvalidArgument
        }
        ffi::zlink_request_result_t::ZLINK_REQUEST_INVALID_STATE => RequestResult::InvalidState,
        ffi::zlink_request_result_t::ZLINK_REQUEST_NOT_SUPPORTED => RequestResult::NotSupported,
        ffi::zlink_request_result_t::ZLINK_REQUEST_BACKPRESSURED => RequestResult::Backpressured,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::messaging::message::RoutingId;
    use std::sync::mpsc;
    use std::task::Waker;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn publish_without_a_waiter_skips_notification() {
        use std::cell::Cell;
        use std::rc::Rc;

        let entry = CompletionEntry::new(CompletionEntryKind::Request);
        let notified = Rc::new(Cell::new(0));
        BEFORE_ENTRY_NOTIFY.with(|hook| {
            let notified = Rc::clone(&notified);
            hook.set(Some(Box::new(move || notified.set(notified.get() + 1))));
        });

        entry.publish_request(41);
        BEFORE_ENTRY_NOTIFY.with(|hook| drop(hook.take()));
        assert_eq!(notified.get(), 0, "publish notified without a waiter");
    }

    #[test]
    fn request_waiter_wakes_when_publish_and_capture_join() {
        for capture_first in [true, false] {
            let entry = CompletionEntry::new(CompletionEntryKind::Request);
            if capture_first {
                entry.capture_outcome(CompletionOutcome::request(Ok(Vec::new())));
            } else {
                entry.publish_request(41);
            }

            let (waiting_tx, waiting_rx) = mpsc::channel();
            let (done_tx, done_rx) = mpsc::channel();
            let waiter = {
                let entry = Arc::clone(&entry);
                thread::spawn(move || {
                    BEFORE_ENTRY_WAIT.with(|hook| {
                        hook.set(Some(Box::new(move || waiting_tx.send(()).unwrap())));
                    });
                    let reply = entry.wait_request().unwrap();
                    done_tx.send(reply.is_empty()).unwrap();
                })
            };

            // The waiter is visible before it parks.
            waiting_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            if capture_first {
                entry.publish_request(41);
            } else {
                entry.capture_outcome(CompletionOutcome::request(Ok(Vec::new())));
            }
            assert!(done_rx.recv_timeout(Duration::from_secs(5)).unwrap());
            waiter.join().unwrap();
        }
    }

    #[test]
    fn adopted_reply_parts_outlive_completion_storage_and_shared_sources() {
        for sizes in [vec![], vec![0], vec![64, 0], vec![16, 1024, 65536]] {
            let mut originals: Vec<Message> = sizes
                .iter()
                .enumerate()
                .map(|(index, size)| Message::try_from(vec![index as u8 + 1; *size]).unwrap())
                .collect();
            let mut sources: Vec<ffi::zlink_msg_t> = originals
                .iter_mut()
                .map(|original| unsafe {
                    let mut source = std::mem::MaybeUninit::uninit();
                    assert_eq!(ffi::zlink_msg_init(source.as_mut_ptr()), 0);
                    assert_eq!(
                        ffi::zlink_msg_copy(source.as_mut_ptr(), original.raw_mut()),
                        0
                    );
                    source.assume_init()
                })
                .collect();

            let reply = take_completion_parts(sources.as_mut_ptr(), sources.len()).unwrap();
            for source in &mut sources {
                unsafe {
                    assert_eq!(ffi::zlink_msg_size(source), 0);
                    assert_eq!(ffi::zlink_msg_close(source), 0);
                }
            }
            drop(sources);
            drop(originals);

            assert_eq!(reply.len(), sizes.len());
            for (index, (part, size)) in reply.iter().zip(&sizes).enumerate() {
                assert_eq!(part.as_bytes(), vec![index as u8 + 1; *size]);
                assert_eq!(part.ref_count(), 1);
            }
        }
    }

    #[test]
    fn failed_reply_adoption_releases_only_the_adopted_prefix() {
        let mut original = Message::try_from(vec![7; 1024]).unwrap();
        let mut sources: [ffi::zlink_msg_t; 3] = std::array::from_fn(|_| unsafe {
            let mut source = std::mem::MaybeUninit::uninit();
            assert_eq!(ffi::zlink_msg_init(source.as_mut_ptr()), 0);
            assert_eq!(
                ffi::zlink_msg_copy(source.as_mut_ptr(), original.raw_mut()),
                0
            );
            source.assume_init()
        });
        unsafe {
            assert_eq!(ffi::zlink_msg_close(&mut sources[1]), 0);
        }

        let error = take_completion_parts(sources.as_mut_ptr(), sources.len())
            .err()
            .expect("invalid native source");
        assert_eq!(error.code(), RequestResult::InternalError);
        assert_eq!(error.internal_errno(), libc::EFAULT);
        // The first source was adopted then dropped on error; the last source
        // remains owned by the completion, together with its empty prefix.
        assert_eq!(original.ref_count(), 2);
        unsafe {
            assert_eq!(ffi::zlink_msg_size(&sources[0]), 0);
            assert_eq!(ffi::zlink_msg_size(&sources[2]), 1024);
            assert_eq!(ffi::zlink_msg_close(&mut sources[0]), 0);
            assert_eq!(ffi::zlink_msg_close(&mut sources[2]), 0);
        }
        assert_eq!(original.ref_count(), 1);
    }

    #[test]
    fn capture_before_publish_joins_exactly_once() {
        let entry = CompletionEntry::new(CompletionEntryKind::SendRetry);
        let mut completion = ffi::zlink_completion_t::empty();
        completion.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_WRITABLE;
        completion.completion_id = 41;
        completion.send_result = ffi::zlink_send_complete_result_t::ZLINK_SEND_ADMITTED as i32;
        entry.capture(&mut completion);

        let waker = Waker::noop();
        assert!(entry.poll_writable(waker).is_pending());
        entry.publish_writable(41);
        assert!(matches!(entry.poll_writable(waker), Poll::Ready(Ok(()))));
    }

    #[test]
    fn mismatched_writable_token_cannot_resume_the_expected_waiter() {
        let entry = CompletionEntry::new(CompletionEntryKind::SendRetry);
        entry.publish_writable(41);
        let mut wrong = ffi::zlink_completion_t::empty();
        wrong.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_WRITABLE;
        wrong.completion_id = 42;
        wrong.send_result = ffi::zlink_send_complete_result_t::ZLINK_SEND_ADMITTED as i32;
        entry.capture(&mut wrong);

        let waker = Waker::noop();
        assert!(entry.poll_writable(waker).is_pending());

        let mut expected = ffi::zlink_completion_t::empty();
        expected.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_WRITABLE;
        expected.completion_id = 41;
        expected.send_result = ffi::zlink_send_complete_result_t::ZLINK_SEND_ADMITTED as i32;
        entry.capture(&mut expected);
        assert!(matches!(entry.poll_writable(waker), Poll::Ready(Ok(()))));
    }

    #[test]
    fn writable_for_waiter_token_is_delivered_without_peer_rid_reverification() {
        for kind in [CompletionEntryKind::SendRetry, CompletionEntryKind::Request] {
            for capture_first in [false, true] {
                let entry = CompletionEntry::new(kind);
                let waker = Waker::noop();
                let mut completion = ffi::zlink_completion_t::empty();
                completion.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_WRITABLE;
                completion.completion_id = 51;
                // Deliberately vary Core-owned metadata: only the wait token
                // determines which packet resumes in the binding.
                completion.peer_rid = *RoutingId::from(b"core-peer").as_raw();
                completion.send_result =
                    ffi::zlink_send_complete_result_t::ZLINK_SEND_ADMITTED as i32;

                if capture_first {
                    entry.capture(&mut completion);
                    assert!(entry.poll_writable(waker).is_pending());
                    entry.publish_writable(51);
                } else {
                    entry.publish_writable(51);
                    assert!(entry.poll_writable(waker).is_pending());
                    entry.capture(&mut completion);
                }
                assert!(matches!(entry.poll_writable(waker), Poll::Ready(Ok(()))));
                assert!(entry.poll_writable(waker).is_pending());
            }
        }
    }

    #[test]
    fn shutdown_keeps_a_record_core_already_delivered() {
        let waker = Waker::noop();
        for kind in [CompletionEntryKind::SendRetry, CompletionEntryKind::Request] {
            let entry = CompletionEntry::new(kind);
            let mut completion = ffi::zlink_completion_t::empty();
            completion.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_WRITABLE;
            completion.completion_id = 71;
            completion.send_result = ffi::zlink_send_complete_result_t::ZLINK_SEND_ADMITTED as i32;
            entry.capture(&mut completion);
            entry.shutdown();
            entry.publish_writable(71);
            assert!(matches!(entry.poll_writable(waker), Poll::Ready(Ok(()))));
        }

        let entry = CompletionEntry::new(CompletionEntryKind::Request);
        entry.capture_outcome(CompletionOutcome::request(Ok(Vec::new())));
        entry.shutdown();
        entry.publish_request(72);
        assert!(matches!(entry.poll_request(waker), Poll::Ready(Ok(parts)) if parts.is_empty()));
    }

    #[test]
    fn writable_entry_rejects_non_writable_completion_kind() {
        let entry = CompletionEntry::new(CompletionEntryKind::SendRetry);
        let waker = Waker::noop();

        entry.publish_writable(51);
        let mut wrong_kind = ffi::zlink_completion_t::empty();
        wrong_kind.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_REQUEST;
        wrong_kind.completion_id = 51;
        entry.capture(&mut wrong_kind);
        assert!(matches!(
            entry.poll_writable(waker),
            Poll::Ready(Err(error))
                if error.code() == SubmitResult::InternalError
                    && error.internal_errno() == libc::EPROTO
        ));
    }

    #[test]
    fn writable_entry_rearms_with_each_new_token() {
        let target = RoutingId::from(b"expected-target");
        let entry = CompletionEntry::new(CompletionEntryKind::SendRetry);
        let waker = Waker::noop();

        for token in [52, 53] {
            entry.publish_writable(token);
            let mut completion = ffi::zlink_completion_t::empty();
            completion.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_WRITABLE;
            completion.completion_id = token;
            completion.peer_rid = *target.as_raw();
            completion.send_result = ffi::zlink_send_complete_result_t::ZLINK_SEND_ADMITTED as i32;
            entry.capture(&mut completion);
            assert!(matches!(entry.poll_writable(waker), Poll::Ready(Ok(()))));
        }
    }

    #[test]
    fn request_entry_moves_from_writable_to_request_completion() {
        let entry = CompletionEntry::new(CompletionEntryKind::Request);
        let waker = Waker::noop();

        entry.publish_writable(54);
        let mut writable = ffi::zlink_completion_t::empty();
        writable.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_WRITABLE;
        writable.completion_id = 54;
        writable.send_result = ffi::zlink_send_complete_result_t::ZLINK_SEND_ADMITTED as i32;
        entry.capture(&mut writable);
        assert!(matches!(entry.poll_writable(waker), Poll::Ready(Ok(()))));

        entry.publish_request(55);
        let mut request = ffi::zlink_completion_t::empty();
        request.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_REQUEST;
        request.completion_id = 55;
        request.request_result = ffi::zlink_request_result_t::ZLINK_REQUEST_OK;
        entry.capture(&mut request);
        assert!(matches!(
            entry.poll_request(waker),
            Poll::Ready(Ok(parts)) if parts.is_empty()
        ));
    }

    #[test]
    fn request_writable_shutdown_fails_both_stages_with_the_same_cause() {
        let entry = CompletionEntry::new(CompletionEntryKind::Request);
        entry.publish_writable(56);
        entry.shutdown();
        let waker = Waker::noop();
        assert!(matches!(
            entry.poll_request(waker),
            Poll::Ready(Err(ZlinkError::Submit(error)))
                if error.code() == SubmitResult::Terminated
                    && error.internal_errno() == libc::ESHUTDOWN
        ));
        assert!(matches!(
            entry.poll_writable(waker),
            Poll::Ready(Err(error))
                if error.code() == SubmitResult::Terminated
                    && error.internal_errno() == libc::ESHUTDOWN
        ));
    }

    #[test]
    fn terminal_writable_maps_to_a_terminal_submit_error() {
        for (result, errno, expected) in [
            (
                ffi::zlink_send_complete_result_t::ZLINK_SEND_NOT_FOUND as i32,
                libc::ENOENT,
                SubmitResult::NotFound,
            ),
            (
                ffi::zlink_send_complete_result_t::ZLINK_SEND_NOT_CONNECTED as i32,
                libc::ENOTCONN,
                SubmitResult::NotConnected,
            ),
            (
                ffi::zlink_send_complete_result_t::ZLINK_SEND_TIMED_OUT as i32,
                libc::EAGAIN,
                SubmitResult::InternalError,
            ),
            (999, libc::ENOENT, SubmitResult::InternalError),
        ] {
            for kind in [CompletionEntryKind::SendRetry, CompletionEntryKind::Request] {
                let entry = CompletionEntry::new(kind);
                entry.publish_writable(61);
                let mut completion = ffi::zlink_completion_t::empty();
                completion.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_WRITABLE;
                completion.completion_id = 61;
                completion.send_result = result;
                completion.send_terminal_errno = errno;
                entry.capture(&mut completion);

                let waker = Waker::noop();
                assert!(matches!(
                    entry.poll_writable(waker),
                    Poll::Ready(Err(error))
                        if error.code() == expected
                            && error.internal_errno() == if expected == SubmitResult::InternalError { libc::EPROTO } else { errno }
                ));
            }
        }
    }

    #[test]
    fn detached_late_completion_discards_outcome_after_cleanup() {
        let entry = CompletionEntry::new(CompletionEntryKind::Request);
        entry.detach();
        let mut completion = ffi::zlink_completion_t::empty();
        completion.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_REQUEST;
        completion.completion_id = 52;
        completion.request_result = ffi::zlink_request_result_t::ZLINK_REQUEST_TIMED_OUT;
        entry.capture(&mut completion);
        entry.publish_request(52);

        assert!(matches!(entry.state.load().phase, Phase::Detached));
    }

    #[test]
    fn detached_unregistered_send_does_not_hold_drain_gate() {
        assert_rejected_send_completion_drains(false);
    }

    #[test]
    fn detaching_send_releases_drain_already_joining_its_token() {
        assert_rejected_send_completion_drains(true);
    }

    fn assert_rejected_send_completion_drains(capture_before_detach: bool) {
        let owner = CompletionOwner::new(std::ptr::null_mut());
        owner.acquire_public_with(1, || Ok(())).unwrap();
        let context = owner.next_context() as usize;
        let entry = owner.register_send(context as *mut c_void).unwrap();

        // Model a live retry whose token publication fails after a poller removal.
        owner.release_public(1);
        let error = owner.publish_send_token(&entry, 41).unwrap_err();
        assert_eq!(error.code(), SubmitResult::InvalidState);
        if !capture_before_detach {
            assert!(entry.detach());
            owner.unregister(context as *mut c_void);
        }
        owner.acquire_public_with(1, || Ok(())).unwrap();

        let (joining_tx, joining_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let drainer = {
            let owner = Arc::clone(&owner);
            thread::spawn(move || {
                let _gate = owner.try_drain(1).unwrap();
                let mut completion = ffi::zlink_completion_t::empty();
                completion.user_context = context as *mut c_void;
                completion.completion_id = 41;
                completion.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_WRITABLE;
                completion.send_result =
                    ffi::zlink_send_complete_result_t::ZLINK_SEND_ADMITTED as i32;
                if capture_before_detach {
                    BEFORE_ENTRY_WAIT.with(|hook| {
                        hook.set(Some(Box::new(move || joining_tx.send(()).unwrap())));
                    });
                }
                let wakers = owner.capture_completion(&mut completion, DrainKind::Public);
                assert!(wakers.iter().all(Option::is_none));
                assert!(completion.user_context.is_null());
                assert_eq!(completion.completion_id, 0);
                drop(_gate);
                done_tx.send(()).unwrap();
            })
        };

        if capture_before_detach {
            // A replacement poller captured the record before the rejection
            // reached the entry. Detach must release that drain as well.
            joining_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            // The drain waits on the entry with the record captured and not yet published.
            assert!(matches!(entry.state.load().phase, Phase::Early(_)));
            assert!(entry.detach());
        }
        let progressed = done_rx.recv_timeout(Duration::from_millis(500)).is_ok();
        let gate_was_free = owner.try_drain(1).is_some();
        if !progressed {
            // Release a blocked drain so a regression can fail the test cleanly.
            entry.publish_writable(41);
            owner.shutdown();
        }
        drainer.join().unwrap();
        assert!(
            progressed && gate_was_free,
            "rejected SEND's WRITABLE did not release the consumer"
        );
        assert!(owner.find(context).is_none());
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static BEFORE_COMPLETION_CAPTURE: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    pub(crate) static BEFORE_ENTRY_WAIT: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    static BEFORE_ENTRY_NOTIFY: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
mod races;
