// SPDX-License-Identifier: MPL-2.0

use super::*;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

const LIMIT: Duration = Duration::from_secs(5);

// Stop a result waiter immediately after registration. Publication must
// finish even if the waiter has not yet gone to sleep.
#[test]
fn early_request_publisher_does_not_park_behind_drainer() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let (entry, context) = owner.register_request().unwrap();
    let key = context as usize;
    let (entered, ready) = mpsc::channel();
    let (resume, latch) = mpsc::channel();
    let drainer = thread::spawn(move || {
        BEFORE_ENTRY_WAIT.with(|hook| {
            hook.set(Some(Box::new(move || {
                entered.send(()).unwrap();
                latch.recv().unwrap();
            })))
        });
        let mut record = ffi::zlink_completion_t::empty();
        record.user_context = key as *mut c_void;
        record.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_REQUEST;
        record.request_result = ffi::zlink_request_result_t::ZLINK_REQUEST_OK;
        record.completion_id = 31;
        owner.capture_completion(&mut record);
        assert!(record.user_context.is_null());
    });
    ready.recv_timeout(LIMIT).unwrap();
    let (published, done) = mpsc::channel();
    let publisher = thread::spawn(move || {
        entry.publish_request(31);
        published.send(()).unwrap();
        entry.wait_request().unwrap().len()
    });
    let progressed = done.recv_timeout(LIMIT);
    resume.send(()).unwrap();
    drainer.join().unwrap();
    assert_eq!(publisher.join().unwrap(), 0);
    progressed.expect("publisher blocked behind the early record");
}

#[test]
fn reply_drop_during_retry_keeps_admission_registered() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let (entry, context) = owner.register_request().unwrap();
    entry.publish_writable(41);
    let mut record = ffi::zlink_completion_t::empty();
    record.user_context = context;
    record.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_WRITABLE;
    record.completion_id = 41;
    record.send_result = ffi::zlink_send_complete_result_t::ZLINK_SEND_ADMITTED as i32;
    owner.capture_completion(&mut record);
    let (retry, started) = mpsc::channel();
    let (resume, latch) = mpsc::channel();
    let admission = Arc::clone(&entry);
    let submitter = thread::spawn(move || {
        assert!(matches!(
            admission.poll_writable(Waker::noop()),
            Poll::Ready(Ok(()))
        ));
        retry.send(()).unwrap();
        latch.recv().unwrap();
        admission.publish_writable(42);
    });
    started.recv_timeout(LIMIT).unwrap();
    if entry.detach_reply() {
        owner.unregister(context);
    }
    resume.send(()).unwrap();
    submitter.join().unwrap();
    record.user_context = context;
    record.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_WRITABLE;
    record.completion_id = 42;
    record.send_result = ffi::zlink_send_complete_result_t::ZLINK_SEND_ADMITTED as i32;
    owner.capture_completion(&mut record);
    assert!(matches!(
        entry.poll_writable(Waker::noop()),
        Poll::Ready(Ok(()))
    ));
}

#[test]
fn close_before_publication_preserves_captured_reply() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let (entry, _) = owner.register_request().unwrap();
    let (captured, ready) = mpsc::channel();
    let (resume, latch) = mpsc::channel();
    let submitter = thread::spawn(move || {
        entry.capture_outcome(CompletionOutcome::request(Ok(Vec::new())));
        captured.send(()).unwrap();
        latch.recv().unwrap();
        entry.publish_request(52);
        assert!(entry.wait_request().unwrap().is_empty());
    });
    ready.recv_timeout(LIMIT).unwrap();
    owner.shutdown();
    assert!(owner.register_request().is_err());
    resume.send(()).unwrap();
    submitter.join().unwrap();
}

#[test]
fn submission_and_registration_do_not_park_during_owner_release() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    owner.acquire_public_with(1, || Ok(())).unwrap();
    let (released, ready) = mpsc::channel();
    let (resume, latch) = mpsc::channel();
    let old = Arc::clone(&owner);
    let consumer = thread::spawn(move || {
        old.release_public_with(1, || {
            released.send(()).unwrap();
            latch.recv().unwrap();
            Ok(())
        })
        .unwrap()
    });
    ready.recv_timeout(LIMIT).unwrap();
    let (submitted, done) = mpsc::channel();
    let next = Arc::clone(&owner);
    let producer = thread::spawn(move || {
        next.acquire_public_with(2, || Ok(())).unwrap();
        let context = next.next_context();
        let entry = next.register_send(context).unwrap();
        next.publish_send_token(&entry, 63).unwrap();
        submitted.send(()).unwrap();
    });
    let progressed = done.recv_timeout(LIMIT);
    resume.send(()).unwrap();
    consumer.join().unwrap();
    producer.join().unwrap();
    owner.ensure_public_owner().unwrap();
    progressed.expect("new owner blocked behind a completed native removal");
}
