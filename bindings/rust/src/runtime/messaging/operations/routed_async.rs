// SPDX-License-Identifier: MPL-2.0

use std::ffi::c_void;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use crate::contracts::errors::errors::{SubmitError, SubmitResult, ZlinkError};
use crate::contracts::messaging::message::{Message, RoutingId};
use crate::contracts::messaging::operations::{
    Empty, RequestOp, RequestOpStorage, RequestSubmission,
};
use crate::internal::MessageParts;
use crate::internal::{CompletionEntry, CompletionOwner};
use crate::runtime::errors::native_errors::submit_error_from_rc;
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
                reply: Box::pin(RequestReplyFuture::new(entry, Arc::clone(&owner), context)),
            }),
            Ok(RequestAttempt::Waiting) => Ok(RequestSubmission {
                result: SubmitResult::Backpressured,
                admitted: Box::pin(RequestAdmissionFuture {
                    operation: Some(operation),
                    entry: Arc::clone(&entry),
                    owner: Arc::clone(&owner),
                    context,
                    waiting_for_writable: true,
                    finished: false,
                }),
                reply: Box::pin(RequestReplyFuture::new(entry, Arc::clone(&owner), context)),
            }),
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
struct RequestAdmissionFuture {
    operation: Option<RequestOpStorage>,
    entry: Arc<CompletionEntry>,
    owner: Arc<CompletionOwner>,
    context: *mut c_void,
    waiting_for_writable: bool,
    finished: bool,
}

unsafe impl Send for RequestAdmissionFuture {}

impl Future for RequestAdmissionFuture {
    type Output = Result<(), SubmitError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.finished {
            panic!("request admission Future polled after completion");
        }

        loop {
            if self.waiting_for_writable {
                match self.entry.poll_writable(cx.waker()) {
                    Poll::Ready(Ok(())) => self.waiting_for_writable = false,
                    Poll::Ready(Err(error)) => return self.finish(Err(error)),
                    Poll::Pending => return Poll::Pending,
                }
            }

            let owner = Arc::clone(&self.owner);
            let context = self.context;
            let entry = Arc::clone(&self.entry);
            let attempt = owner.ensure_public_owner().and_then(|()| {
                let operation = self.operation.as_mut().expect("active request");
                submit_request_attempt(operation, &entry, context)
            });
            match attempt {
                Ok(RequestAttempt::Admitted) => {
                    self.operation.take();
                    self.finished = true;
                    return Poll::Ready(Ok(()));
                }
                Ok(RequestAttempt::Waiting) => {
                    self.waiting_for_writable = true;
                }
                Err(failure) => return self.finish(Err(failure)),
            }
        }
    }
}

impl RequestAdmissionFuture {
    fn finish(&mut self, result: Result<(), SubmitError>) -> Poll<Result<(), SubmitError>> {
        if let Err(error) = result {
            if self.entry.fail_admission(error) {
                self.owner.unregister(self.context);
            }
        }
        self.operation.take();
        self.waiting_for_writable = false;
        self.finished = true;
        Poll::Ready(result)
    }
}

impl Drop for RequestAdmissionFuture {
    fn drop(&mut self) {
        if !self.finished {
            let error = SubmitError::new(SubmitResult::Terminated, libc::ECANCELED);
            if self.entry.fail_admission(error) {
                self.owner.unregister(self.context);
            }
        }
    }
}

struct RequestReplyFuture {
    entry: Arc<CompletionEntry>,
    owner: Arc<CompletionOwner>,
    context: *mut c_void,
    finished: bool,
}

unsafe impl Send for RequestReplyFuture {}

impl RequestReplyFuture {
    fn new(entry: Arc<CompletionEntry>, owner: Arc<CompletionOwner>, context: *mut c_void) -> Self {
        Self {
            entry,
            owner,
            context,
            finished: false,
        }
    }
}

impl Future for RequestReplyFuture {
    type Output = Result<Vec<Message>, ZlinkError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.finished {
            panic!("request reply Future polled after completion");
        }
        match self.entry.poll_request(cx.waker()) {
            Poll::Ready(result) => {
                self.finished = true;
                Poll::Ready(result)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for RequestReplyFuture {
    fn drop(&mut self) {
        if !self.finished && self.entry.detach_reply() {
            self.owner.unregister(self.context);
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
        Err(SubmitError::new(SubmitResult::Terminated, libc::ESHUTDOWN))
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
        return Err(SubmitError::new(SubmitResult::Terminated, libc::ESHUTDOWN));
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
    use crate::{Context as ZlinkContext, Received, RecvFlags};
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
}
