// SPDX-License-Identifier: MPL-2.0

use std::ffi::c_void;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use crate::contracts::errors::errors::{SubmitError, SubmitResult, ZlinkError};
use crate::contracts::messaging::message::{Message, RoutingId};
use crate::contracts::messaging::operations::{
    Empty, RequestOp, RequestOpStorage, RequestSubmission,
};
use crate::internal::MessageParts;
use crate::internal::{CompletionEntry, CompletionOwner, Slot};
use crate::runtime::errors::native_errors::{ESHUTDOWN, submit_error_from_rc};
use crate::runtime::native::ffi;

use super::send_ops::{check_submit_result, is_writable_wait, submit_shared_message};

impl crate::internal::SocketStorage {
    pub(crate) fn dealer_request_op(&self) -> RequestOp<Empty> {
        let routed = self.routed_handle.as_ref().expect("DEALER handle").clone();
        let completion_owner = self
            .completion_owner
            .as_ref()
            .expect("DEALER completion owner")
            .clone();
        RequestOp {
            inner: RequestOpStorage {
                routed,
                completion_owner,
                peer_rid: None,
                parts: MessageParts::default(),
                timeout: Duration::ZERO,
            },
            _state: std::marker::PhantomData,
        }
    }
}

impl crate::internal::SocketStorage {
    pub(crate) fn router_request_op(&self, peer_rid: RoutingId) -> RequestOp<Empty> {
        let routed = self.routed_handle.as_ref().expect("ROUTER handle").clone();
        let completion_owner = self
            .completion_owner
            .as_ref()
            .expect("ROUTER completion owner")
            .clone();
        RequestOp {
            inner: RequestOpStorage {
                routed,
                completion_owner,
                peer_rid: Some(peer_rid),
                parts: MessageParts::default(),
                timeout: Duration::ZERO,
            },
            _state: std::marker::PhantomData,
        }
    }
}

impl RequestOpStorage {
    pub(crate) fn submit_routed_request(self) -> Result<RequestSubmission, ZlinkError> {
        let mut operation = self;
        validate_request(&operation)?;
        let owner = Arc::clone(&operation.completion_owner);
        owner.ensure_public_owner()?;
        let (entry, context) = owner.register_request()?;
        match submit_request_attempt(&mut operation, &entry, context) {
            Ok(RequestAttempt::Admitted) => Ok(RequestSubmission {
                result: SubmitResult::Ok,
                admitted: Box::pin(std::future::ready(Ok(()))),
                reply: Box::pin(RequestReplyFuture {
                    entry,
                    owner,
                    context,
                    handoff: None,
                    finished: false,
                }),
            }),
            Ok(RequestAttempt::Waiting) => {
                let handoff = Arc::new(Slot::default());
                Ok(RequestSubmission {
                    result: SubmitResult::Backpressured,
                    admitted: Box::pin(RequestAdmissionFuture {
                        driver: Some(RequestDriver {
                            operation,
                            entry: Arc::clone(&entry),
                            owner: Arc::clone(&owner),
                            context,
                            finished: false,
                        }),
                        handoff: Arc::clone(&handoff),
                    }),
                    reply: Box::pin(RequestReplyFuture {
                        entry,
                        owner,
                        context,
                        handoff: Some(handoff),
                        finished: false,
                    }),
                })
            }
            Err(failure) => {
                // core/doc/spec/core/socket/README.ko.md:1217-1227
                // Failed attempts without a token never echo the context.
                // Detach also covers a malformed success with ID zero.
                if entry.detach() {
                    owner.unregister(context);
                }
                Err(failure.into())
            }
        }
    }
}

impl RequestOpStorage {
    pub(crate) fn submit_routed_request_sync(self) -> Result<Vec<Message>, ZlinkError> {
        let mut operation = self;
        validate_request(&operation)?;
        let owner = Arc::clone(&operation.completion_owner);
        let (entry, user_context) = owner.register_request()?;
        let submission = (|| {
            let completion_id = submit_request_parts(&mut operation, 0, user_context)?;
            if completion_id == 0 {
                return Err(SubmitError::new(SubmitResult::InternalError, libc::EPROTO));
            }
            entry.publish_request(completion_id);
            Ok(())
        })();
        if let Err(error) = submission {
            // NONE failures have no record (core/doc/spec/core/socket/README.ko.md:1223-1227).
            // Release an early join even if Core returned success without an ID.
            entry.detach();
            owner.unregister(user_context);
            return Err(error.into());
        }
        owner.wait_request_inline(&entry)
    }
}

/// Managed DONTWAIT REQUEST.
///
/// The builder-owned packet stays intact while each admission attempt uses
/// stack-local Core shared message descriptors. A refusal with a nonzero token
/// arms a WRITABLE wait; only that token permits the next attempt. Once admitted,
/// the same entry changes phase and waits for the REQUEST reply or terminal.
///
/// Exactly one place owns the driver of a waiting REQUEST: the admission Future,
/// or after that Future is dropped the handoff slot shared with the reply
/// Future. Dropping an unfinished driver cancels the REQUEST.
struct RequestDriver {
    operation: RequestOpStorage,
    entry: Arc<CompletionEntry>,
    owner: Arc<CompletionOwner>,
    context: *mut c_void,
    finished: bool,
}

unsafe impl Send for RequestDriver {}

impl RequestDriver {
    fn poll(&mut self, waker: &Waker) -> Poll<Result<(), SubmitError>> {
        loop {
            let Poll::Ready(writable) = self.entry.poll_writable(waker) else {
                return Poll::Pending;
            };
            let attempt = writable
                .and_then(|()| self.owner.ensure_public_owner())
                .and_then(|()| {
                    submit_request_attempt(&mut self.operation, &self.entry, self.context)
                });
            let result = match attempt {
                Ok(RequestAttempt::Waiting) => continue,
                Ok(RequestAttempt::Admitted) => Ok(()),
                Err(error) => {
                    self.fail(error);
                    Err(error)
                }
            };
            self.finished = true;
            return Poll::Ready(result);
        }
    }

    fn fail(&self, error: SubmitError) {
        if self.entry.fail_admission(error) {
            self.owner.unregister(self.context);
        }
    }
}

impl Drop for RequestDriver {
    fn drop(&mut self) {
        if !self.finished {
            self.fail(SubmitError::new(SubmitResult::Terminated, libc::ECANCELED));
        }
    }
}

struct RequestAdmissionFuture {
    driver: Option<RequestDriver>,
    handoff: Arc<Slot<RequestDriver>>,
}

impl Future for RequestAdmissionFuture {
    type Output = Result<(), SubmitError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let driver = self
            .driver
            .as_mut()
            .expect("request admission Future polled after completion");
        let result = driver.poll(cx.waker());
        if result.is_ready() {
            self.driver = None;
        }
        result
    }
}

impl Drop for RequestAdmissionFuture {
    fn drop(&mut self) {
        let Some(driver) = self.driver.take() else {
            return;
        };
        let entry = Arc::clone(&driver.entry);
        assert!(self.handoff.put(driver));
        // The reply Future detaches before it empties the slot. Checking after
        // the put leaves the driver to exactly one of the two takes.
        if !entry.wake_reply() {
            drop(self.handoff.take());
        }
    }
}

struct RequestReplyFuture {
    entry: Arc<CompletionEntry>,
    owner: Arc<CompletionOwner>,
    context: *mut c_void,
    // Present while the admission Future can still pass its driver on.
    handoff: Option<Arc<Slot<RequestDriver>>>,
    finished: bool,
}

unsafe impl Send for RequestReplyFuture {}

impl Future for RequestReplyFuture {
    type Output = Result<Vec<Message>, ZlinkError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.finished {
            panic!("request reply Future polled after completion");
        }
        let mut result = self.entry.poll_request(cx.waker());
        // Look after registering the Waker: a concurrent handoff is either
        // visible here or wakes this task.
        if result.is_pending() {
            if let Some(handoff) = &self.handoff {
                if let Some(mut driver) = handoff.take() {
                    if driver.poll(cx.waker()).is_pending() {
                        assert!(handoff.put(driver));
                        return Poll::Pending;
                    }
                    self.handoff = None;
                    result = self.entry.poll_request(cx.waker());
                }
            }
        }
        if result.is_ready() {
            // A driver left behind by a failed wait has nothing more to do.
            self.handoff = None;
            self.finished = true;
        }
        result
    }
}

impl Drop for RequestReplyFuture {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if self.entry.detach_reply() {
            self.owner.unregister(self.context);
        }
        if let Some(handoff) = &self.handoff {
            drop(handoff.take());
        }
    }
}

enum RequestAttempt {
    Admitted,
    Waiting,
}

fn validate_request(operation: &RequestOpStorage) -> Result<(), SubmitError> {
    if operation.parts.is_empty() {
        Err(SubmitError::new(
            SubmitResult::InvalidArgument,
            libc::EINVAL,
        ))
    } else if operation.routed.handle().is_null() {
        Err(SubmitError::new(SubmitResult::Terminated, ESHUTDOWN))
    } else {
        Ok(())
    }
}

fn submit_request_attempt(
    operation: &mut RequestOpStorage,
    entry: &CompletionEntry,
    user_context: *mut c_void,
) -> Result<RequestAttempt, SubmitError> {
    let target = operation
        .peer_rid
        .as_ref()
        .map_or(std::ptr::null(), |rid| rid.as_raw() as *const _);
    let timeout_ms = duration_to_timeout_ms(operation.timeout)?;
    let mut completion_id = 0;
    let handle = operation.routed.handle();
    if handle.is_null() {
        return Err(SubmitError::new(SubmitResult::Terminated, ESHUTDOWN));
    }
    let (rc, errno) = submit_shared_message(&mut operation.parts, |parts, count| unsafe {
        ffi::zlink_request(
            handle,
            target,
            parts,
            count,
            ffi::ZLINK_DONTWAIT,
            timeout_ms,
            user_context,
            &mut completion_id,
        )
    })?;

    if rc == SubmitResult::Ok as i32 && completion_id != 0 {
        entry.publish_request(completion_id);
        return Ok(RequestAttempt::Admitted);
    }
    if is_writable_wait(rc, errno, completion_id) {
        entry.publish_writable(completion_id);
        return Ok(RequestAttempt::Waiting);
    }
    if completion_id != 0 {
        entry.publish_writable(completion_id);
        return Err(SubmitError::new(SubmitResult::InternalError, libc::EPROTO));
    }
    if rc == SubmitResult::Ok as i32 {
        return Err(SubmitError::new(SubmitResult::InternalError, libc::EPROTO));
    }
    Err(submit_error_from_rc(rc, errno))
}

fn submit_request_parts(
    operation: &mut RequestOpStorage,
    flags: u32,
    user_context: *mut c_void,
) -> Result<u64, SubmitError> {
    let handle = operation.routed.handle();
    let target = operation
        .peer_rid
        .as_ref()
        .map_or(std::ptr::null(), |rid| rid.as_raw() as *const _);
    let timeout_ms = duration_to_timeout_ms(operation.timeout)?;
    let mut completion_id = 0;
    let (rc, errno) = submit_shared_message(&mut operation.parts, |parts, count| unsafe {
        ffi::zlink_request(
            handle,
            target,
            parts,
            count,
            flags,
            timeout_ms,
            user_context,
            &mut completion_id,
        )
    })?;
    check_submit_result(rc, errno)?;
    Ok(completion_id)
}

/// Zero selects the socket request timeout. Other values must be representable
/// in whole milliseconds within Core's `u32` range.
fn duration_to_timeout_ms(duration: Duration) -> Result<u32, SubmitError> {
    crate::runtime::handles::ctx::exact_millis(duration)
        .and_then(|ms| u32::try_from(ms).ok())
        .ok_or_else(|| SubmitError::new(SubmitResult::InvalidArgument, libc::EINVAL))
}

// Two blocking requests on one socket. Hold publication of the first
// result until the second caller has drained both replies.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Context as ZlinkContext, DealerSocket, POLLCOMPLETION, PollEvent, Poller, Received,
        RecvFlags, RouterSocket,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;
    use std::{sync::mpsc, thread};

    #[test]
    fn blocking_caller_drains_after_another_caller_leaves() {
        use crate::runtime::messaging::completion_owner::{
            BEFORE_COMPLETION_CAPTURE, BEFORE_ENTRY_WAIT,
        };

        let limit = Duration::from_secs(5);
        let ctx = ZlinkContext::new().unwrap();
        let router = ctx.create_router_socket().unwrap();
        let dealer = ctx.create_dealer_socket().unwrap();
        router
            .common_options()
            .set_receive_timeout(Some(limit))
            .unwrap();
        let endpoint = "inproc://rust-inline-takeover";
        router.bind(endpoint).unwrap();
        dealer.connect(endpoint).unwrap();
        let request = |body: &[u8]| {
            dealer
                .request()
                .message(Message::try_from(body).unwrap())
                .timeout(limit)
        };
        let echo = |body: &[u8]| {
            let mut received = Received::empty();
            assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
            assert_eq!(received.parts()[0].as_bytes(), body);
            received
                .reply()
                .message(Message::try_from(body).unwrap())
                .submit()
                .unwrap();
        };
        let first = request(b"first");
        let second = request(b"last");
        let owner = first.inner.completion_owner.clone();
        let (captured, active) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let drainer = thread::spawn(move || {
            BEFORE_COMPLETION_CAPTURE.with(|hook| {
                hook.set(Some(Box::new(move || {
                    captured.send(()).unwrap();
                    resume.recv_timeout(limit).unwrap();
                })))
            });
            first.submit_sync().unwrap()
        });
        echo(b"first");
        active.recv_timeout(limit).unwrap();

        let (waiting, ready) = mpsc::channel();
        let (reply, done) = mpsc::channel();
        let caller = thread::spawn(move || {
            BEFORE_ENTRY_WAIT.with(|hook| {
                hook.set(Some(Box::new(move || {
                    waiting.send(()).unwrap();
                })))
            });
            reply.send(second.submit_sync()).unwrap();
        });
        ready.recv_timeout(limit).unwrap();
        release.send(()).unwrap();
        assert_eq!(drainer.join().unwrap()[0].as_bytes(), b"first");
        // No consumer remains to collect the second response for this caller.
        echo(b"last");
        let result = done.recv_timeout(limit);
        if result.is_err() {
            owner.shutdown();
        }
        caller.join().unwrap();
        assert_eq!(result.unwrap().unwrap()[0].as_bytes(), b"last");
    }

    #[test]
    fn inline_request_does_not_wait_for_another_callers_publication() {
        let limit = Duration::from_secs(5);
        let ctx = ZlinkContext::new().unwrap();
        let router = ctx.create_router_socket().unwrap();
        let dealer = ctx.create_dealer_socket().unwrap();
        router
            .common_options()
            .set_receive_timeout(Some(limit))
            .unwrap();
        let endpoint = "inproc://rust-inline-early-request";
        router.bind(endpoint).unwrap();
        dealer.connect(endpoint).unwrap();
        let request = |body: &[u8]| {
            dealer
                .request()
                .message(Message::try_from(body).unwrap())
                .timeout(limit)
        };
        let echo = |body: &[u8]| {
            let mut received = Received::empty();
            assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
            assert_eq!(received.parts()[0].as_bytes(), body);
            received
                .reply()
                .message(Message::try_from(body).unwrap())
                .submit()
                .unwrap();
        };
        let mut first = request(b"first").inner;
        let owner = first.completion_owner.clone();
        let (entry, context) = owner.register_request().unwrap();
        let id = submit_request_parts(&mut first, 0, context).unwrap();
        echo(b"first");

        let second = request(b"second");
        let (reply, done) = mpsc::channel();
        let caller = thread::spawn(move || reply.send(second.submit_sync()).unwrap());
        echo(b"second");
        let result = done.recv_timeout(limit);
        entry.publish_request(id);
        caller.join().unwrap();
        assert_eq!(result.unwrap().unwrap()[0].as_bytes(), b"second");
        assert_eq!(
            owner.wait_request_inline(&entry).unwrap()[0].as_bytes(),
            b"first"
        );
    }

    /// A SEND holds the only room, so each `waiting` call returns a REQUEST that
    /// waits for WRITABLE.
    struct Blocked {
        poller: Poller,
        dealer: DealerSocket,
        router: RouterSocket,
        _ctx: ZlinkContext,
    }

    impl Blocked {
        fn new(endpoint: &str) -> Self {
            let ctx = ZlinkContext::new().unwrap();
            ctx.options().set_auto_hwm_enabled(false).unwrap();
            let router = ctx.create_router_socket().unwrap();
            let dealer = ctx.create_dealer_socket().unwrap();
            let hwm = 65_536 + 64;
            let limit = Some(Duration::from_secs(5));
            router
                .common_options()
                .set_receive_high_water_mark(hwm)
                .unwrap();
            router.common_options().set_receive_timeout(limit).unwrap();
            dealer
                .common_options()
                .set_send_high_water_mark(hwm)
                .unwrap();
            router.bind(endpoint).unwrap();
            dealer.connect(endpoint).unwrap();
            dealer
                .send()
                .message(Message::try_from(b"ready").unwrap())
                .submit_sync()
                .unwrap();
            assert!(
                router
                    .recv(&mut Received::empty(), RecvFlags::NONE)
                    .unwrap()
            );
            let poller = Poller::new().unwrap();
            poller.add_socket(&dealer, POLLCOMPLETION, 0).unwrap();
            dealer
                .send()
                .message(Message::try_from(vec![0; 65_536].as_slice()).unwrap())
                .submit_sync()
                .unwrap();
            Self {
                poller,
                dealer,
                router,
                _ctx: ctx,
            }
        }

        fn owner(&self) -> Arc<CompletionOwner> {
            self.dealer.request().inner.completion_owner.clone()
        }

        /// Submits a REQUEST that waits for WRITABLE and reports it to `wakes`.
        fn waiting(&self, wakes: &Arc<CountWake>) -> RequestSubmission {
            let mut submission = self
                .dealer
                .request()
                .message(Message::try_from(b"withdrawn").unwrap())
                .submit()
                .unwrap();
            assert_eq!(submission.result, SubmitResult::Backpressured);
            let waker = Waker::from(Arc::clone(wakes));
            let mut cx = Context::from_waker(&waker);
            assert!(submission.admitted.as_mut().poll(&mut cx).is_pending());
            submission
        }

        fn make_room(&self) {
            let mut filler = Received::empty();
            assert!(self.router.recv(&mut filler, RecvFlags::NONE).unwrap());
        }

        fn drain_until(&self, done: impl Fn() -> bool) {
            let mut events = [PollEvent::default()];
            while !done() {
                assert_eq!(self.poller.wait(&mut events, 5_000).unwrap(), 1);
            }
        }

        fn assert_nothing_arrives(&self) {
            let mut received = Received::empty();
            assert!(
                !self
                    .router
                    .recv(&mut received, RecvFlags::DONT_WAIT)
                    .unwrap()
            );
        }
    }

    #[derive(Default)]
    struct CountWake(AtomicUsize);

    impl Wake for CountWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn poll_reply(submission: &mut Pin<Box<dyn Future<Output = Reply> + Send>>) {
        let mut cx = Context::from_waker(Waker::noop());
        assert!(submission.as_mut().poll(&mut cx).is_pending());
    }

    type Reply = Result<Vec<Message>, ZlinkError>;

    #[test]
    fn dropping_both_results_releases_the_packet_and_the_registration() {
        for writable_arrived in [false, true] {
            for order in [
                "admitted, reply",
                "admitted, poll, reply",
                "reply, admitted",
            ] {
                let blocked = Blocked::new("inproc://rust-request-withdraw");
                let owner = blocked.owner();
                let idle_refs = Arc::strong_count(&owner);
                let wakes = Arc::default();
                let RequestSubmission {
                    admitted,
                    mut reply,
                    ..
                } = blocked.waiting(&wakes);
                assert_eq!(owner.live_count(), 1);
                if writable_arrived {
                    blocked.make_room();
                    blocked.drain_until(|| wakes.0.load(Ordering::SeqCst) == 1);
                }
                match order {
                    "admitted, reply" => {
                        drop(admitted);
                        drop(reply);
                    }
                    "admitted, poll, reply" if writable_arrived => continue,
                    "admitted, poll, reply" => {
                        drop(admitted);
                        poll_reply(&mut reply);
                        drop(reply);
                    }
                    _ => {
                        drop(reply);
                        drop(admitted);
                    }
                }
                // The retained packet holds the owner, so this also shows that
                // the packet is gone before the late WRITABLE is pulled.
                assert_eq!(Arc::strong_count(&owner), idle_refs, "{order}");
                if !writable_arrived {
                    assert_eq!(owner.live_count(), 1, "{order}");
                    blocked.make_room();
                    blocked.drain_until(|| owner.live_count() == 0);
                }
                assert_eq!(owner.live_count(), 0, "{order}");
                blocked.assert_nothing_arrives();
            }
        }
    }

    #[test]
    fn concurrent_drops_of_both_results_withdraw_the_request_once() {
        const ROUNDS: usize = 1_000;
        for (writable_arrived, reply_polls) in [(false, false), (false, true), (true, false)] {
            let blocked = Blocked::new("inproc://rust-request-concurrent-drop");
            let owner = blocked.owner();
            let idle_refs = Arc::strong_count(&owner);
            let wakes = Arc::default();
            let submissions: Vec<_> = (0..ROUNDS).map(|_| blocked.waiting(&wakes)).collect();
            if writable_arrived {
                blocked.make_room();
                blocked.drain_until(|| wakes.0.load(Ordering::SeqCst) == ROUNDS);
            }
            for submission in submissions {
                let RequestSubmission {
                    admitted,
                    mut reply,
                    ..
                } = submission;
                let arrived = AtomicUsize::new(0);
                let meet = || {
                    arrived.fetch_add(1, Ordering::SeqCst);
                    while arrived.load(Ordering::SeqCst) < 2 {
                        thread::yield_now();
                    }
                };
                thread::scope(|scope| {
                    scope.spawn(|| {
                        meet();
                        drop(admitted);
                    });
                    meet();
                    if reply_polls {
                        poll_reply(&mut reply);
                    }
                    drop(reply);
                });
            }
            assert_eq!(Arc::strong_count(&owner), idle_refs);
            if !writable_arrived {
                assert_eq!(owner.live_count(), ROUNDS);
                blocked.make_room();
                blocked.drain_until(|| owner.live_count() == 0);
            }
            assert_eq!(owner.live_count(), 0);
            blocked.assert_nothing_arrives();
        }
    }
}
