// SPDX-License-Identifier: MPL-2.0

//! Socket-local ownership of the Core completion queue.
//!
//! A public poller with a `POLLCOMPLETION` registration is the only asynchronous
//! drain owner. REQUEST and SEND entries are registered before the native call
//! and may move from WRITABLE waits to the final REQUEST completion. A record
//! the drain pulls before the submit returns is joined inside the entry, so no
//! lock spans the native call. Blocking requests may drain their own
//! completion in-line when no public owner exists.

use std::collections::HashMap;
use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::task::{Poll, Waker};

use crate::contracts::errors::errors::{
    ConfigError, ConfigResult, RecvError, RequestError, RequestResult, SubmitError, SubmitResult,
    ZlinkError,
};
use crate::contracts::messaging::message::Message;
use crate::internal::{
    CompletionEntry, CompletionEntryKind, CompletionOutcome, CompletionOwner, EntryState,
    OwnerState,
};
use crate::native::ffi;
use crate::runtime::errors::native_errors::{check_recv_rc, request_error_from_result};

struct CaptureResult {
    detached: bool,
    awaiting_publish: bool,
    wakers: [Option<Waker>; 2],
}

impl CompletionEntry {
    pub(crate) fn new(kind: CompletionEntryKind) -> Arc<Self> {
        Arc::new(Self {
            kind,
            state: Mutex::new(EntryState {
                completion_id: 0,
                waiters: 0,
                published: false,
                captured: false,
                settled: false,
                detached: false,
                owner_shutdown: false,
                awaiting_writable: kind == CompletionEntryKind::SendRetry,
                admission_failure: None,
                reply_detached: false,
                outcome: None,
                writable_waker: None,
                request_waker: None,
            }),
            changed: Condvar::new(),
        })
    }

    fn publish(&self, completion_id: u64, awaiting_writable: bool) {
        let waker = {
            let mut state = self.state.lock().expect("completion entry");
            state.completion_id = completion_id;
            state.published = true;
            state.awaiting_writable = awaiting_writable;
            if !state.owner_shutdown
                && matches!(
                    state.outcome.as_ref(),
                    Some(CompletionOutcome::Writable {
                        completion_id: captured_id,
                        ..
                    }) if *captured_id != completion_id
                )
            {
                // A record for another token must never resume this packet.
                // Keep the stable context registered for the expected record.
                state.captured = false;
                state.outcome = None;
            }
            let waker = Self::settle_if_joined(&mut state);
            self.notify_changed(&state);
            waker
        };
        for waker in waker.into_iter().flatten() {
            waker.wake();
        }
    }

    pub(crate) fn publish_writable(&self, completion_id: u64) {
        self.publish(completion_id, true);
    }

    pub(crate) fn publish_request(&self, completion_id: u64) {
        self.publish(completion_id, false);
    }

    fn capture(&self, completion: &mut ffi::zlink_completion_t) -> CaptureResult {
        let outcome = completion_outcome(self.kind, completion);
        self.capture_outcome(outcome)
    }

    fn capture_outcome(&self, outcome: CompletionOutcome) -> CaptureResult {
        let mut state = self.state.lock().expect("completion entry");
        if state.captured {
            return CaptureResult {
                detached: state.detached,
                awaiting_publish: false,
                wakers: [None, None],
            };
        }
        if matches!(
            &outcome,
            CompletionOutcome::Writable {
                completion_id: captured_id,
                ..
            } if state.published && *captured_id != state.completion_id
        ) {
            // Ignore a mismatched token while retaining the sink for the
            // one Core promised. The opaque context must not be reused
            // until that expected token is retired.
            return CaptureResult {
                detached: false,
                awaiting_publish: false,
                wakers: [None, None],
            };
        }
        state.captured = true;
        if !state.detached {
            state.outcome = Some(outcome);
        }
        let captured = CaptureResult {
            detached: state.detached,
            awaiting_publish: !state.published && !state.detached,
            wakers: Self::settle_if_joined(&mut state),
        };
        self.notify_changed(&state);
        captured
    }

    fn settle_if_joined(state: &mut EntryState) -> [Option<Waker>; 2] {
        if !state.published || !state.captured || state.settled {
            return [None, None];
        }
        state.settled = true;
        let mut wakers = [None, None];
        if state.awaiting_writable {
            wakers[0] = state.writable_waker.take();
            if matches!(
                state.outcome.as_ref(),
                Some(CompletionOutcome::Writable { result: Err(_), .. })
            ) {
                wakers[1] = state.request_waker.take();
            }
        } else {
            wakers[0] = state.request_waker.take();
        }
        wakers
    }

    pub(crate) fn poll_writable(&self, waker: &Waker) -> Poll<Result<(), SubmitError>> {
        let mut state = self.state.lock().expect("completion entry");
        if state.settled {
            let outcome = match state.outcome.take().expect("live writable outcome") {
                CompletionOutcome::Writable { result, .. } => result,
                CompletionOutcome::Request(_) => unreachable!("request outcome in send entry"),
            };
            state.completion_id = 0;
            state.published = false;
            state.captured = false;
            state.settled = false;
            state.awaiting_writable = false;
            return Poll::Ready(outcome);
        }
        if state
            .writable_waker
            .as_ref()
            .is_none_or(|old| !old.will_wake(waker))
        {
            state.writable_waker = Some(waker.clone());
        }
        Poll::Pending
    }

    pub(crate) fn poll_request(&self, waker: &Waker) -> Poll<Result<Vec<Message>, ZlinkError>> {
        let mut state = self.state.lock().expect("completion entry");
        if let Some(error) = state.admission_failure {
            return Poll::Ready(Err(error.into()));
        }
        if state.settled {
            match state.outcome.as_ref().expect("live request outcome") {
                CompletionOutcome::Request(_) => {
                    return match state.outcome.take().expect("live request outcome") {
                        CompletionOutcome::Request(outcome) => {
                            Poll::Ready(outcome.map_err(Into::into))
                        }
                        CompletionOutcome::Writable { .. } => unreachable!(),
                    };
                }
                CompletionOutcome::Writable {
                    result: Err(error), ..
                } => return Poll::Ready(Err((*error).into())),
                CompletionOutcome::Writable { result: Ok(()), .. } => {}
            }
        }
        if state
            .request_waker
            .as_ref()
            .is_none_or(|old| !old.will_wake(waker))
        {
            state.request_waker = Some(waker.clone());
        }
        Poll::Pending
    }

    pub(crate) fn fail_admission(&self, error: SubmitError) -> bool {
        let (waker, removable) = {
            let mut state = self.state.lock().expect("completion entry");
            state.admission_failure.get_or_insert(error);
            state.detached = true;
            state.outcome = None;
            self.notify_changed(&state);
            (
                state.request_waker.take(),
                state.captured || !state.published,
            )
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        removable
    }

    pub(crate) fn admission_succeeded(&self) {
        let mut state = self.state.lock().expect("completion entry");
        if state.reply_detached {
            state.detached = true;
            state.outcome = None;
        }
    }

    pub(crate) fn detach_reply(&self) -> bool {
        let mut state = self.state.lock().expect("completion entry");
        state.reply_detached = true;
        state.request_waker = None;
        if state.admission_failure.is_some() || !state.awaiting_writable {
            state.detached = true;
            state.outcome = None;
        }
        state.captured || !state.published
    }

    /// Blocks the calling thread until the REQUEST settles.
    pub(crate) fn wait_request(&self) -> Result<Vec<Message>, RequestError> {
        let mut state = self.wait_while(|state| !state.settled);
        match state.outcome.take().expect("blocking request outcome") {
            CompletionOutcome::Request(outcome) => outcome,
            CompletionOutcome::Writable { .. } => {
                unreachable!("writable outcome in request entry")
            }
        }
    }

    fn is_settled(&self) -> bool {
        self.state.lock().expect("completion entry").settled
    }

    fn wait_settled(&self) {
        drop(self.wait_while(|state| !state.settled));
    }

    fn wait_send_join(&self) -> bool {
        // Consuming a settled WRITABLE clears captured, even when the next
        // submit starts before this drain reacquires the entry lock.
        self.wait_while(|state| state.captured && !state.settled && !state.detached)
            .detached
    }

    fn wait_while(&self, pending: impl Fn(&EntryState) -> bool) -> MutexGuard<'_, EntryState> {
        let mut state = self.state.lock().expect("completion entry");
        state.waiters += 1;
        let mut state = self
            .changed
            .wait_while(state, |state| {
                let pending = pending(state);
                #[cfg(test)]
                if pending {
                    BEFORE_ENTRY_WAIT.with(|hook| {
                        if let Some(hook) = hook.take() {
                            hook();
                        }
                    });
                }
                pending
            })
            .expect("completion entry");
        state.waiters -= 1;
        state
    }

    fn notify_changed(&self, state: &MutexGuard<'_, EntryState>) {
        // The entry mutex serializes waiter registration and predicate changes, preventing lost wakeups.
        if state.waiters == 0 {
            return;
        }
        #[cfg(test)]
        BEFORE_ENTRY_NOTIFY.with(|hook| {
            if let Some(hook) = hook.take() {
                hook();
            }
        });
        self.changed.notify_all();
    }

    /// Detaches only the Rust waiter. Core keeps a live token/request until its
    /// completion or socket lifecycle cleanup. Returns true when no published
    /// completion is outstanding and the registry entry can be removed.
    pub(crate) fn detach(&self) -> bool {
        let mut state = self.state.lock().expect("completion entry");
        state.detached = true;
        state.outcome = None;
        state.writable_waker = None;
        state.request_waker = None;
        self.notify_changed(&state);
        state.captured || !state.published
    }

    fn shutdown(&self) {
        let waker = {
            let mut state = self.state.lock().expect("completion entry");
            if state.captured {
                // Core already delivered this record. The submit result joins
                // it when published; the close must not replace it.
                return;
            }
            state.published = true;
            state.captured = true;
            state.owner_shutdown = true;
            if !state.detached {
                state.outcome = Some(
                    if self.kind == CompletionEntryKind::SendRetry || state.awaiting_writable {
                        CompletionOutcome::Writable {
                            completion_id: state.completion_id,
                            result: Err(SubmitError::new(
                                SubmitResult::Terminated,
                                libc::ESHUTDOWN,
                            )),
                        }
                    } else {
                        CompletionOutcome::Request(Err(RequestError::new(
                            RequestResult::Terminated,
                            libc::ESHUTDOWN,
                        )))
                    },
                );
            }
            state.settled = false;
            let waker = Self::settle_if_joined(&mut state);
            self.notify_changed(&state);
            waker
        };
        for waker in waker.into_iter().flatten() {
            waker.wake();
        }
    }
}

impl CompletionOwner {
    pub(crate) fn new(socket: *mut c_void) -> Arc<Self> {
        Arc::new(Self {
            socket: socket as usize,
            state: Mutex::new(OwnerState {
                entries: HashMap::new(),
                public_owner: None,
            }),
            completion_gate: Mutex::new(()),
            closed: AtomicBool::new(false),
            next_context: AtomicUsize::new(1),
        })
    }

    /// Allocates a never-reused opaque completion context for this socket.
    pub(crate) fn next_context(&self) -> *mut c_void {
        self.next_context.fetch_add(1, Ordering::Relaxed) as *mut c_void
    }

    /// Rejects a submit after Core accepted the close.
    pub(crate) fn ensure_open(&self) -> Result<(), SubmitError> {
        if self.closed.load(Ordering::Acquire) {
            Err(SubmitError::new(SubmitResult::Terminated, libc::ESHUTDOWN))
        } else {
            Ok(())
        }
    }

    pub(crate) fn ensure_public_owner(&self) -> Result<(), SubmitError> {
        let state = self.state.lock().expect("completion owner");
        if self.closed.load(Ordering::Acquire) {
            Err(SubmitError::new(
                SubmitResult::InvalidState,
                libc::ESHUTDOWN,
            ))
        } else if state.public_owner.is_none() {
            Err(SubmitError::new(SubmitResult::InvalidState, libc::EBUSY))
        } else {
            Ok(())
        }
    }

    pub(crate) fn register_request(
        self: &Arc<Self>,
    ) -> Result<(Arc<CompletionEntry>, *mut c_void), SubmitError> {
        let entry = CompletionEntry::new(CompletionEntryKind::Request);
        let context = self.next_context();
        let mut state = self.state.lock().expect("completion owner");
        if self.closed.load(Ordering::Acquire) {
            return Err(SubmitError::new(
                SubmitResult::InvalidState,
                libc::ESHUTDOWN,
            ));
        }
        state.entries.insert(context as usize, Arc::clone(&entry));
        Ok((entry, context))
    }

    /// Registers the SEND entry behind `context` before the native submit, so
    /// a WRITABLE record pulled before the submit returns finds it and joins
    /// inside the entry. Without a public owner nobody can drain a wait token,
    /// so submission is rejected before calling Core.
    pub(crate) fn register_send(
        self: &Arc<Self>,
        context: *mut c_void,
    ) -> Result<Arc<CompletionEntry>, SubmitError> {
        let mut state = self.state.lock().expect("completion owner");
        if self.closed.load(Ordering::Acquire) {
            return Err(SubmitError::new(SubmitResult::Terminated, libc::ESHUTDOWN));
        }
        if state.public_owner.is_none() {
            return Err(SubmitError::new(SubmitResult::InvalidState, libc::EBUSY));
        }
        let entry = CompletionEntry::new(CompletionEntryKind::SendRetry);
        state.entries.insert(context as usize, Arc::clone(&entry));
        Ok(entry)
    }

    /// Publishes the wait token Core just issued for a registered SEND entry.
    /// The entry stays registered across repeated backpressure until the
    /// waiter unregisters or detaches it.
    pub(crate) fn publish_send_token(
        &self,
        entry: &CompletionEntry,
        completion_id: u64,
    ) -> Result<(), SubmitError> {
        {
            let state = self.state.lock().expect("completion owner");
            if self.closed.load(Ordering::Acquire) {
                return Err(SubmitError::new(SubmitResult::Terminated, libc::ESHUTDOWN));
            }
            if state.public_owner.is_none() {
                return Err(SubmitError::new(SubmitResult::InvalidState, libc::EBUSY));
            }
        }
        entry.publish_writable(completion_id);
        Ok(())
    }

    pub(crate) fn unregister(&self, user_context: *mut c_void) {
        self.state
            .lock()
            .expect("completion owner")
            .entries
            .remove(&(user_context as usize));
    }

    pub(crate) fn drain(self: &Arc<Self>) -> Result<usize, RecvError> {
        let _completion = self
            .completion_gate
            .lock()
            .expect("completion operation gate");
        let mut processed = 0;
        let mut wakers = Vec::new();
        let mut failure = None;
        loop {
            {
                let state = self.state.lock().expect("completion owner");
                if self.closed.load(Ordering::Acquire) || state.public_owner.is_none() {
                    break;
                }
            }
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
                self.capture_completion(&mut completion)
                    .into_iter()
                    .flatten(),
            );
            processed += 1;
        }
        drop(_completion);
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
        self.ensure_open()?;
        let _completion = self
            .completion_gate
            .lock()
            .expect("completion operation gate");
        if self
            .state
            .lock()
            .expect("completion owner")
            .public_owner
            .is_some()
        {
            drop(_completion);
            return entry.wait_request().map_err(Into::into);
        }

        while !entry.is_settled() {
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
                .capture_completion(&mut completion)
                .into_iter()
                .flatten()
            {
                waker.wake();
            }
        }
        entry.wait_request().map_err(Into::into)
    }

    fn capture_completion(&self, completion: &mut ffi::zlink_completion_t) -> [Option<Waker>; 2] {
        #[cfg(test)]
        BEFORE_COMPLETION_CAPTURE.with(|hook| {
            if let Some(hook) = hook.take() {
                hook();
            }
        });
        let context = completion.user_context as usize;
        let entry = self
            .state
            .lock()
            .expect("completion owner")
            .entries
            .get(&context)
            .cloned();
        if let Some(entry) = entry {
            let request_completion =
                completion.kind == ffi::zlink_completion_kind_t::ZLINK_COMPLETION_REQUEST;
            let captured = entry.capture(completion);
            let detached = match entry.kind {
                CompletionEntryKind::Request => {
                    entry.wait_settled();
                    captured.detached
                }
                CompletionEntryKind::SendRetry if captured.awaiting_publish => {
                    entry.wait_send_join()
                }
                CompletionEntryKind::SendRetry => captured.detached,
            };
            if request_completion || detached {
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
        let _completion = self
            .completion_gate
            .lock()
            .expect("completion operation gate");
        let mut state = self.state.lock().expect("completion owner");
        if self.closed.load(Ordering::Acquire) {
            return Err(ConfigError::new(
                ConfigResult::InvalidState,
                libc::ESHUTDOWN,
            ));
        }
        if state
            .public_owner
            .is_some_and(|owner| owner != poller_owner)
        {
            return Err(ConfigError::new(ConfigResult::InvalidState, libc::EBUSY));
        }
        state.public_owner = Some(poller_owner);
        drop(state);
        if let Err(error) = acquire() {
            let mut state = self.state.lock().expect("completion owner");
            if state.public_owner == Some(poller_owner) {
                state.public_owner = None;
            }
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn release_public_with(
        self: &Arc<Self>,
        poller_owner: usize,
        release: impl FnOnce() -> Result<(), ConfigError>,
    ) -> Result<(), ConfigError> {
        let _completion = self
            .completion_gate
            .lock()
            .expect("completion operation gate");
        let mut state = self.state.lock().expect("completion owner");
        if state.public_owner != Some(poller_owner) {
            return release();
        }
        drop(state);
        release()?;
        state = self.state.lock().expect("completion owner");
        state.public_owner = None;
        Ok(())
    }

    pub(crate) fn release_public(self: &Arc<Self>, poller_owner: usize) {
        let _ = self.release_public_with(poller_owner, || Ok(()));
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
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let entries = std::mem::take(&mut self.state.lock().expect("completion owner").entries);
        for entry in entries.into_values() {
            entry.shutdown();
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
            CompletionOutcome::Request(outcome)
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
                entry.capture_outcome(CompletionOutcome::Request(Ok(Vec::new())));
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

            // The hook runs with the entry locked, before the condvar releases it.
            waiting_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            if capture_first {
                entry.publish_request(41);
            } else {
                entry.capture_outcome(CompletionOutcome::Request(Ok(Vec::new())));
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
        entry.capture_outcome(CompletionOutcome::Request(Ok(Vec::new())));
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

        let state = entry.state.lock().expect("completion state");
        assert!(state.settled);
        assert!(state.outcome.is_none());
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
                let _gate = owner.completion_gate.lock().unwrap();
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
                let wakers = owner.capture_completion(&mut completion);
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
            let state = entry.state.lock().unwrap();
            assert!(state.captured && !state.published);
            drop(state);
            assert!(entry.detach());
        }
        let progressed = done_rx.recv_timeout(Duration::from_millis(500)).is_ok();
        let gate_was_free = owner.completion_gate.try_lock().is_ok();
        if !progressed {
            // Release a blocked drain so a regression can fail the test cleanly.
            entry.publish_writable(41);
            owner.shutdown();
        }
        drainer.join().unwrap();
        assert!(
            progressed && gate_was_free,
            "rejected SEND's WRITABLE did not release completion_gate"
        );
        assert!(owner.state.lock().unwrap().entries.is_empty());
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static BEFORE_COMPLETION_CAPTURE: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    static BEFORE_ENTRY_WAIT: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    static BEFORE_ENTRY_NOTIFY: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
mod races;
