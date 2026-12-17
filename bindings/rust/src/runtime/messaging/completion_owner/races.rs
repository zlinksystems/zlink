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
        owner.capture_completion(&mut record, DrainKind::Public);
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
    owner.capture_completion(&mut record, DrainKind::Public);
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
    owner.capture_completion(&mut record, DrainKind::Public);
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
        entry.capture_outcome(CompletionOutcome::Request {
            completion_id: 52,
            result: Ok(Vec::new()),
        });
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
        let (entry, _context) = next.register_send().unwrap();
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

#[test]
fn blocking_result_does_not_wait_for_consumer_release() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let (entry, context) = owner.register_request().unwrap();
    entry.publish_request(65);
    let consumer = owner.try_drain(0).unwrap();
    let (registered, ready) = mpsc::channel();
    let (returned, done) = mpsc::channel();
    let other = owner.clone();
    let caller = thread::spawn(move || {
        BEFORE_ENTRY_WAIT
            .with(|hook| hook.set(Some(Box::new(move || registered.send(()).unwrap()))));
        let parts = other.wait_request_inline(&entry).unwrap();
        returned.send(parts.len()).unwrap();
    });
    ready.recv_timeout(LIMIT).unwrap();
    let mut record = ffi::zlink_completion_t::empty();
    record.user_context = context;
    record.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_REQUEST;
    record.completion_id = 65;
    record.request_result = ffi::zlink_request_result_t::ZLINK_REQUEST_OK;
    owner.capture_completion(&mut record, DrainKind::Public);
    let result = done.recv_timeout(LIMIT);
    drop(consumer);
    caller.join().unwrap();
    assert_eq!(result, Ok(0));
}

#[test]
fn paused_consumer_does_not_block_submit_cancel_drain_or_close() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    owner.acquire_public_with(1, || Ok(())).unwrap();
    let consumer = owner.try_drain(1).unwrap();
    let (returned, done) = mpsc::channel();
    let other = owner.clone();
    let producer = thread::spawn(move || {
        let (entry, key) = other.register_request().unwrap();
        entry.publish_writable(33);
        assert!(!entry.detach_reply());
        assert_eq!(other.drain(1).unwrap(), 0);
        assert!(other.find(key as usize).is_some());
        other.shutdown();
        assert!(
            matches!(entry.poll_writable(Waker::noop()), Poll::Ready(Err(error)) if error.code()==SubmitResult::Terminated)
        );
        assert!(other.find(key as usize).is_none());
        returned.send(()).unwrap();
    });
    let result = done.recv_timeout(LIMIT);
    drop(consumer);
    producer.join().unwrap();
    result.expect("producer waited for the active consumer");
}

#[test]
fn multi_segment_registrations_keep_distinct_contexts_until_shutdown() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    // Span across the first three segments (64 + 128 + 256).
    let count = 3 * FIRST_SEGMENT as usize + 16;
    let entries: Vec<_> = (0..count)
        .map(|_| owner.register_request().unwrap())
        .collect();
    let mid = FIRST_SEGMENT as usize;
    owner.unregister(entries[mid].1);
    for (i, (entry, key)) in entries.iter().enumerate() {
        if i == mid {
            assert!(owner.find(*key as usize).is_none());
        } else {
            assert!(Arc::ptr_eq(entry, &owner.find(*key as usize).unwrap()));
        }
    }
    owner.shutdown();
    for (i, (entry, key)) in entries.iter().enumerate() {
        assert!(owner.find(*key as usize).is_none());
        if i != mid {
            entry.publish_request(123);
            assert!(
                matches!(entry.poll_request(Waker::noop()), Poll::Ready(Err(ZlinkError::Request(error))) if error.code()==RequestResult::Terminated)
            );
        }
    }
    assert!(owner.register_request().is_err());
}

#[test]
fn native_registration_failure_keeps_previous_consumer() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    owner.acquire_public_with(1, || Ok(())).unwrap();
    let busy = || Err(ConfigError::new(crate::ConfigResult::Busy, libc::EBUSY));
    assert_eq!(
        owner.acquire_public_with(2, busy).unwrap_err().code(),
        crate::ConfigResult::Busy
    );
    assert_eq!(
        owner.release_public_with(1, busy).unwrap_err().code(),
        crate::ConfigResult::Busy
    );
    assert!(owner.try_drain(2).is_none());
    assert!(owner.try_drain(1).is_some());
}

#[test]
fn removal_keeps_the_registry_reference_until_the_last_visit_ends() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let (entry, context) = owner.register_request().unwrap();
    let key = context as usize;
    let weak = Arc::downgrade(&entry);
    drop(entry);
    let (entered, ready) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let reader = owner.clone();
    let visit = thread::spawn(move || {
        let slot = reader.slot_for_key(key).unwrap();
        assert!(slot.pin());
        let _guard = PinGuard {
            owner: &reader,
            slot,
        };
        entered.send(()).unwrap();
        resume.recv_timeout(LIMIT).unwrap();
        assert_eq!(slot.refs.load(SeqCst) & CompletionSlot::LIVE, 0);
    });
    ready.recv_timeout(LIMIT).unwrap();
    owner.unregister(context);
    assert!(owner.find(key).is_none());
    assert!(weak.upgrade().is_some());
    release.send(()).unwrap();
    visit.join().unwrap();
    assert!(weak.upgrade().is_none());
}

#[test]
fn concurrent_removals_leave_no_live_or_retired_entries() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let callers: Vec<_> = (0..4)
        .map(|_| {
            let owner = owner.clone();
            thread::spawn(move || {
                let requests: Vec<_> = (0..128)
                    .map(|_| owner.register_request().unwrap())
                    .collect();
                requests
                    .into_iter()
                    .map(|(entry, key)| {
                        assert!(Arc::ptr_eq(&entry, &owner.find(key as usize).unwrap()));
                        owner.unregister(key);
                        Arc::downgrade(&entry)
                    })
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let entries: Vec<_> = callers
        .into_iter()
        .flat_map(|caller| caller.join().unwrap())
        .collect();
    assert!(entries.iter().all(|weak| weak.upgrade().is_none()));
}

// An observer whose condition is already satisfied must not clear the
// registered caller's notification, even before that caller parks.
#[test]
fn satisfied_observer_preserves_the_registered_waiter() {
    let entry = CompletionEntry::new(CompletionEntryKind::Request);
    entry.publish_request(31);
    let caller = entry.clone();
    let (entered, ready) = mpsc::channel();
    let (resume, latch) = mpsc::channel();
    let waiter = thread::spawn(move || {
        BEFORE_ENTRY_WAIT.with(|hook| {
            hook.set(Some(Box::new(move || {
                entered.send(()).unwrap();
                latch.recv_timeout(LIMIT).unwrap();
            })));
        });
        caller.wait_request().unwrap()
    });
    ready.recv_timeout(LIMIT).unwrap();
    entry.wait_for_result(|_| false);
    let (notified, signal) = mpsc::channel();
    BEFORE_ENTRY_NOTIFY.with(|hook| {
        hook.set(Some(Box::new(move || notified.send(()).unwrap())));
    });
    entry.capture_outcome(CompletionOutcome::Request {
        completion_id: 31,
        result: Ok(Vec::new()),
    });
    resume.send(()).unwrap();
    assert!(waiter.join().unwrap().is_empty());
    assert_eq!(signal.try_recv(), Ok(()));
}
