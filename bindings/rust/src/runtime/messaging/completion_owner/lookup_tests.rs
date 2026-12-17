// SPDX-License-Identifier: MPL-2.0

use super::*;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::task::Waker;
use std::thread;
use std::time::{Duration, Instant};

fn make_request_completion(context: *mut c_void, completion_id: u64) -> ffi::zlink_completion_t {
    let mut record = ffi::zlink_completion_t::empty();
    record.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_REQUEST;
    record.request_result = ffi::zlink_request_result_t::ZLINK_REQUEST_OK;
    record.user_context = context;
    record.completion_id = completion_id;
    record
}

fn lookup_ns(owner: &CompletionOwner, outstanding: usize) -> f64 {
    let mut entries = Vec::with_capacity(outstanding);
    let mut contexts = Vec::with_capacity(outstanding);
    for _ in 0..outstanding {
        let (entry, context) = owner.register_request().unwrap();
        entries.push(entry);
        contexts.push(context);
    }

    let lookups: usize = 1 << 18;
    let mut best = f64::INFINITY;
    for _ in 0..5 {
        let mut found = 0usize;
        let start = Instant::now();
        for i in 0..lookups {
            let key = contexts[i % outstanding] as usize;
            if owner.find(key).is_some() {
                found += 1;
            }
        }
        let elapsed = start.elapsed().as_nanos() as f64;
        assert_eq!(found, lookups);
        best = best.min(elapsed / lookups as f64);
    }

    for (entry, context) in entries.iter().zip(&contexts) {
        let found = owner.find(*context as usize).unwrap();
        assert!(Arc::ptr_eq(entry, &found));
        owner.unregister(*context);
        assert!(owner.find(*context as usize).is_none());
    }
    best
}

// Lookup cost must not grow with the number of waiting operations.
#[test]
fn lookup_cost_is_independent_of_outstanding_count() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let few = lookup_ns(&owner, 64);
    let many = lookup_ns(&owner, 16_384);
    let ratio = many / few;
    eprintln!("lookup ns: 64 outstanding {few:.1}, 16384 outstanding {many:.1}, ratio {ratio:.2}");
    assert!(
        many < few * 4.0,
        "lookup cost grew with outstanding count: 64={few:.1} ns, 16384={many:.1} ns, ratio={ratio:.2}"
    );
}

// Late and duplicate replies for a completed request must not complete a later
// request that reuses the same slot or block drain on an unpublished slot.
#[test]
fn late_and_duplicate_replies_do_not_complete_reused_slot() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let waker = Waker::noop();

    let (first, first_ctx) = owner.register_request().unwrap();
    first.publish_request(101);
    let mut first_reply = make_request_completion(first_ctx, 101);
    owner.capture_completion(&mut first_reply, DrainKind::Public);
    assert!(matches!(first.poll_request(waker), Poll::Ready(Ok(parts)) if parts.is_empty()));
    assert!(owner.find(first_ctx as usize).is_none());

    let (second, second_ctx) = owner.register_request().unwrap();
    assert_ne!(second_ctx, first_ctx);
    assert_eq!(
        decode_key(first_ctx as usize, owner.slot_limit),
        decode_key(second_ctx as usize, owner.slot_limit)
    );
    assert!(owner.find(first_ctx as usize).is_none());
    assert!(owner.find(second_ctx as usize).is_some());
    second.publish_request(102);

    // Two late/duplicate replies for the first context must be closed and ignored.
    for _ in 0..2 {
        let mut stale = make_request_completion(first_ctx, 101);
        let wakers = owner.capture_completion(&mut stale, DrainKind::Public);
        assert!(wakers.iter().all(Option::is_none));
        assert!(stale.user_context.is_null());
        assert_eq!(stale.completion_id, 0);
        assert!(second.poll_request(waker).is_pending());
    }

    let mut second_reply = make_request_completion(second_ctx, 102);
    owner.capture_completion(&mut second_reply, DrainKind::Public);
    assert!(matches!(second.poll_request(waker), Poll::Ready(Ok(parts)) if parts.is_empty()));
    assert!(owner.find(second_ctx as usize).is_none());

    // A stale reply for slot 0 must not match an unpublished registration on
    // slot 0 or block public drain in `wait_for_result`.
    let (unpublished, unpub_ctx) = owner.register_request().unwrap();
    assert_eq!(decode_key(unpub_ctx as usize, owner.slot_limit), Some(0));
    assert_ne!(unpub_ctx, first_ctx);
    assert!(owner.find(first_ctx as usize).is_none());
    let (done_tx, done_rx) = mpsc::channel();
    let drainer_owner = Arc::clone(&owner);
    let first_addr = first_ctx as usize;
    let drainer = thread::spawn(move || {
        let mut stale = make_request_completion(first_addr as *mut c_void, 101);
        let wakers = drainer_owner.capture_completion(&mut stale, DrainKind::Public);
        assert!(wakers.iter().all(Option::is_none));
        assert!(stale.user_context.is_null());
        done_tx.send(()).unwrap();
    });
    let finished_without_publish = done_rx.recv_timeout(Duration::from_secs(2)).is_ok();
    unpublished.publish_request(104);
    owner.unregister(unpub_ctx);
    drainer.join().unwrap();
    assert!(
        finished_without_publish,
        "stale context must not block drain on unpublished slot"
    );

    let (third, third_ctx) = owner.register_request().unwrap();
    assert_ne!(third_ctx, second_ctx);
    third.publish_request(103);
    let mut dup_second = make_request_completion(second_ctx, 102);
    owner.capture_completion(&mut dup_second, DrainKind::Public);
    assert!(dup_second.user_context.is_null());
    assert!(third.poll_request(waker).is_pending());

    let mut third_reply = make_request_completion(third_ctx, 103);
    owner.capture_completion(&mut third_reply, DrainKind::Public);
    assert!(matches!(third.poll_request(waker), Poll::Ready(Ok(parts)) if parts.is_empty()));
}

// Even if a stale reply carries the current context, a mismatched completion_id
// must not complete or retire the live request.
#[test]
fn mismatched_request_completion_id_does_not_complete_or_retire_live_slot() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let waker = Waker::noop();

    // Case 1: published WAIT_REPLY rejects wrong completion_id and keeps slot live.
    let (entry, ctx) = owner.register_request().unwrap();
    entry.publish_request(501);
    let mut wrong = make_request_completion(ctx, 500);
    let wakers = owner.capture_completion(&mut wrong, DrainKind::Public);
    assert!(wakers.iter().all(Option::is_none));
    assert!(wrong.user_context.is_null());
    assert!(entry.poll_request(waker).is_pending());
    assert!(owner.find(ctx as usize).is_some());

    let mut expected = make_request_completion(ctx, 501);
    owner.capture_completion(&mut expected, DrainKind::Public);
    assert!(matches!(entry.poll_request(waker), Poll::Ready(Ok(parts)) if parts.is_empty()));
    assert!(owner.find(ctx as usize).is_none());

    // Case 2: early capture with mismatched completion_id is discarded on publish.
    let (early_entry, early_ctx) = owner.register_request().unwrap();
    let mut early_wrong = make_request_completion(early_ctx, 600);
    owner.capture_completion(&mut early_wrong, DrainKind::Inline);
    early_entry.publish_request(601);
    assert!(early_entry.poll_request(waker).is_pending());
    let mut early_expected = make_request_completion(early_ctx, 601);
    early_entry.capture(&mut early_expected);
    assert!(matches!(early_entry.poll_request(waker), Poll::Ready(Ok(parts)) if parts.is_empty()));
    owner.unregister(early_ctx);
}

// Many waiting operations across multiple segments, completed out of order with
// duplicate replies in between, each complete once and free slots cleanly.
#[test]
fn many_outstanding_out_of_order_with_duplicates_complete_once() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let waker = Waker::noop();
    let count = 300usize;
    let mut requests = Vec::with_capacity(count);
    for i in 0..count {
        let (entry, ctx) = owner.register_request().unwrap();
        let token = 1_000 + i as u64;
        entry.publish_request(token);
        requests.push((entry, ctx, token, false));
    }

    for round in 0..3 {
        for (i, (_, ctx, token, _)) in requests.iter().enumerate() {
            if i % 3 == round {
                for _ in 0..2 {
                    let mut reply = make_request_completion(*ctx, *token);
                    owner.capture_completion(&mut reply, DrainKind::Public);
                    assert!(reply.user_context.is_null());
                }
            }
        }
        for (i, (entry, ctx, _, consumed)) in requests.iter_mut().enumerate() {
            if i % 3 == round {
                assert!(
                    matches!(entry.poll_request(waker), Poll::Ready(Ok(parts)) if parts.is_empty())
                );
                assert!(owner.find(*ctx as usize).is_none());
                *consumed = true;
            } else if !*consumed {
                assert!(entry.poll_request(waker).is_pending());
            }
        }
    }

    // Reused slots ignore all old replies from the previous batch.
    let (next, next_ctx) = owner.register_request().unwrap();
    next.publish_request(9_999);
    for (_, old_ctx, old_token, _) in &requests {
        assert_ne!(next_ctx, *old_ctx);
        let mut stale = make_request_completion(*old_ctx, *old_token);
        owner.capture_completion(&mut stale, DrainKind::Public);
        assert!(stale.user_context.is_null());
    }
    assert!(next.poll_request(waker).is_pending());
    let mut next_reply = make_request_completion(next_ctx, 9_999);
    owner.capture_completion(&mut next_reply, DrainKind::Public);
    assert!(matches!(next.poll_request(waker), Poll::Ready(Ok(parts)) if parts.is_empty()));
}

// Cancelling (detaching) a request and reusing its slot does not let a late
// reply for the cancelled request affect the new occupant.
#[test]
fn cancelled_request_late_reply_does_not_affect_reused_slot() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let waker = Waker::noop();

    let (cancelled, cancelled_ctx) = owner.register_request().unwrap();
    assert!(cancelled.detach());
    owner.unregister(cancelled_ctx);
    assert!(owner.find(cancelled_ctx as usize).is_none());

    let (fresh, fresh_ctx) = owner.register_request().unwrap();
    assert_ne!(fresh_ctx, cancelled_ctx);
    fresh.publish_request(202);
    let mut late = make_request_completion(cancelled_ctx, 201);
    owner.capture_completion(&mut late, DrainKind::Public);
    assert!(late.user_context.is_null());
    assert!(fresh.poll_request(waker).is_pending());
    let mut reply = make_request_completion(fresh_ctx, 202);
    owner.capture_completion(&mut reply, DrainKind::Public);
    assert!(matches!(fresh.poll_request(waker), Poll::Ready(Ok(parts)) if parts.is_empty()));

    let (detached, detached_ctx) = owner.register_request().unwrap();
    detached.publish_request(203);
    assert!(!detached.detach_reply());
    assert!(owner.find(detached_ctx as usize).is_some());
    let mut late_detached = make_request_completion(detached_ctx, 203);
    let wakers = owner.capture_completion(&mut late_detached, DrainKind::Public);
    assert!(wakers.iter().all(Option::is_none));
    assert!(late_detached.user_context.is_null());
    assert!(owner.find(detached_ctx as usize).is_none());
}

// Shutdown fails every waiting operation once and ignores subsequent replies.
#[test]
fn shutdown_finishes_outstanding_once_and_ignores_late_replies() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let waker = Waker::noop();
    let mut requests = Vec::with_capacity(100);
    for i in 0..100u64 {
        let (entry, ctx) = owner.register_request().unwrap();
        entry.publish_request(300 + i);
        requests.push((entry, ctx, 300 + i));
    }

    owner.shutdown();
    for (entry, ctx, token) in &requests {
        assert!(owner.find(*ctx as usize).is_none());
        assert!(matches!(
            entry.poll_request(waker),
            Poll::Ready(Err(ZlinkError::Request(err))) if err.code() == RequestResult::Terminated
        ));
        let mut late = make_request_completion(*ctx, *token);
        let wakers = owner.capture_completion(&mut late, DrainKind::Public);
        assert!(wakers.iter().all(Option::is_none));
        assert!(late.user_context.is_null());
    }
    assert!(owner.register_request().is_err());
}

// Concurrent register, lookup, and unregister across multiple segments
// (4 threads x 96..128 live slots -> >= 384 simultaneous, crossing seg 0/1/2).
#[test]
fn concurrent_registration_never_shares_slot_or_leaks() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let mismatches = Arc::new(AtomicUsize::new(0));
    let max_segment_seen = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(4));
    let mut threads = Vec::new();
    for _ in 0..4 {
        let owner = Arc::clone(&owner);
        let mismatches = Arc::clone(&mismatches);
        let max_segment_seen = Arc::clone(&max_segment_seen);
        let barrier = Arc::clone(&barrier);
        threads.push(thread::spawn(move || {
            let mut held: Vec<(Arc<CompletionEntry>, *mut c_void)> = Vec::with_capacity(128);
            let mut retired_weaks = Vec::new();
            barrier.wait();
            for round in 0..120usize {
                let batch = 96 + (round % 33);
                for _ in 0..batch {
                    let (entry, ctx) = owner.register_request().unwrap();
                    match decode_key(ctx as usize, owner.slot_limit) {
                        Some(idx) => {
                            let seg = segment_of_index(idx);
                            max_segment_seen.fetch_max(seg, Ordering::Relaxed);
                        }
                        None => {
                            mismatches.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    held.push((entry, ctx));
                }
                if round == 0 {
                    barrier.wait();
                }
                for (mine, ctx) in held.drain(..) {
                    match owner.find(ctx as usize) {
                        Some(found) if Arc::ptr_eq(&found, &mine) => {}
                        _ => {
                            mismatches.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    owner.unregister(ctx);
                    if owner.find(ctx as usize).is_some() {
                        mismatches.fetch_add(1, Ordering::Relaxed);
                    }
                    if round % 16 == 0 {
                        retired_weaks.push(Arc::downgrade(&mine));
                    }
                }
            }
            retired_weaks
        }));
    }

    let mut all_weaks = Vec::new();
    for handle in threads {
        all_weaks.extend(handle.join().unwrap());
    }
    assert_eq!(mismatches.load(Ordering::Relaxed), 0);
    assert!(
        max_segment_seen.load(Ordering::Relaxed) >= 2,
        "expected concurrent registration across segment >= 2, saw {}",
        max_segment_seen.load(Ordering::Relaxed)
    );
    assert!(all_weaks.iter().all(|weak| weak.upgrade().is_none()));
}

// Deterministic free-stack ABA test across 32-bit tag wrap (sol-review1:409).
#[test]
fn free_stack_aba_across_32bit_tag_wrap() {
    let limit = slot_limit_for(1);
    for cross_32bit_wrap in [false, true] {
        let owner = CompletionOwner::new_with_segments(std::ptr::null_mut(), 1, false);
        let (e0, c0) = owner.register_request().unwrap();
        let (e1, c1) = owner.register_request().unwrap();
        let (e2, c2) = owner.register_request().unwrap();
        assert_eq!(decode_key(c0 as usize, limit), Some(0));
        assert_eq!(decode_key(c1 as usize, limit), Some(1));
        assert_eq!(decode_key(c2 as usize, limit), Some(2));
        drop((e0, e1, e2));

        // Push C(2), then B(1), then A(0) so free stack is A -> B -> C.
        owner.unregister(c2);
        owner.unregister(c1);
        owner.unregister(c0);

        let (paused_tx, paused_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let armed = Arc::new(AtomicBool::new(true));
        let t1_owner = Arc::clone(&owner);
        let t1_armed = Arc::clone(&armed);
        let t1 = thread::spawn(move || {
            let release_rx = std::sync::Mutex::new(release_rx);
            BEFORE_POP_FREE_CAS.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    if t1_armed.swap(false, Ordering::AcqRel) {
                        paused_tx.send(()).unwrap();
                        release_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(5))
                            .unwrap();
                    }
                }));
            });
            let result = t1_owner.register_request().unwrap();
            BEFORE_POP_FREE_CAS.with(|hook| *hook.borrow_mut() = None);
            (result.0, result.1 as usize)
        });

        paused_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // T2 pops A, B, C (keeping B and C live), then returns A to the free stack.
        let (a_entry, a_ctx) = owner.register_request().unwrap();
        let (b_entry, b_ctx) = owner.register_request().unwrap();
        let (c_entry, c_ctx) = owner.register_request().unwrap();
        assert_eq!(decode_key(a_ctx as usize, limit), Some(0));
        assert_eq!(decode_key(b_ctx as usize, limit), Some(1));
        assert_eq!(decode_key(c_ctx as usize, limit), Some(2));

        // Return A (4th stack modification since T1's load: pop A, pop B, pop C, push A).
        drop(a_entry);
        owner.unregister(a_ctx);
        if cross_32bit_wrap {
            owner.advance_free_tag_for_test((1u64 << 32) - 4);
        }

        // Resume T1: its stale CAS must fail, retry, and pop A cleanly.
        release_tx.send(()).unwrap();
        let (t1_entry, t1_ctx_addr) = t1.join().unwrap();
        assert_eq!(decode_key(t1_ctx_addr, limit), Some(0));

        // Free stack must now be empty, NOT pointing at live slot B(1).
        let (d_entry, d_ctx) = owner.register_request().unwrap();
        assert_eq!(decode_key(d_ctx as usize, limit), Some(3));
        assert!(Arc::ptr_eq(&owner.find(t1_ctx_addr).unwrap(), &t1_entry));
        assert!(Arc::ptr_eq(&owner.find(b_ctx as usize).unwrap(), &b_entry));
        assert!(Arc::ptr_eq(&owner.find(c_ctx as usize).unwrap(), &c_entry));
        assert!(Arc::ptr_eq(&owner.find(d_ctx as usize).unwrap(), &d_entry));

        owner.unregister(t1_ctx_addr as *mut c_void);
        owner.unregister(b_ctx);
        owner.unregister(c_ctx);
        owner.unregister(d_ctx);
    }
}

// Verify 64-bit key geometry and 40-bit non-zero generation across all 18 segments.
#[test]
fn key_geometry_and_wide_generation_across_all_segments() {
    assert_eq!(std::mem::size_of::<usize>(), 8);
    assert_eq!(std::mem::size_of::<*mut c_void>(), 8);
    assert_eq!(INDEX_BITS, 24);
    assert_eq!(GENERATION_BITS, 40);
    assert_eq!(TAG_BITS, 40);
    assert_eq!(MAX_SEGMENT_COUNT, 18);
    let max_limit = slot_limit_for(MAX_SEGMENT_COUNT);
    assert_eq!(max_limit, (64u32 << 18) - 64);
    assert!((max_limit as u64) <= INDEX_MASK);
    assert_eq!(segment_of_index(0), 0);
    assert_eq!(segment_of_index(63), 0);
    assert_eq!(segment_of_index(64), 1);
    assert_eq!(segment_of_index(191), 1);
    assert_eq!(segment_of_index(192), 2);
    assert_eq!(segment_of_index(max_limit - 1), 17);

    for seg in 0..MAX_SEGMENT_COUNT {
        let start = (FIRST_SEGMENT << seg) - FIRST_SEGMENT;
        let end = start + (FIRST_SEGMENT << seg) - 1;
        for idx in [start, end] {
            assert_eq!(segment_of_index(idx), seg);
            for generation in [1u64, 1u64 << 39, GENERATION_MASK] {
                let key = encode_key(generation, idx);
                assert_ne!(key, 0);
                assert_eq!(decode_key(key, max_limit), Some(idx));
            }
        }
    }
    assert_eq!(next_generation(GENERATION_MASK), 1);
    assert_eq!(decode_key(0, max_limit), None);
    assert_eq!(decode_key(encode_key(0, 1), max_limit), None);
    assert_eq!(decode_key(encode_key(1, max_limit), max_limit), None);

    // Reuse slot 0 100,000 times (far beyond 32-bit 4,095 and 8,191 wrap periods).
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let (_first, first_ctx) = owner.register_request().unwrap();
    assert_eq!(decode_key(first_ctx as usize, max_limit), Some(0));
    owner.unregister(first_ctx);

    for _ in 1..=100_000 {
        let (_entry, ctx) = owner.register_request().unwrap();
        assert!(!ctx.is_null());
        assert_ne!(ctx, first_ctx);
        assert_eq!(decode_key(ctx as usize, max_limit), Some(0));
        owner.unregister(ctx);
    }

    let (_unpub, unpub_ctx) = owner.register_request().unwrap();
    assert_eq!(decode_key(unpub_ctx as usize, max_limit), Some(0));
    assert_ne!(unpub_ctx, first_ctx);
    assert!(owner.find(first_ctx as usize).is_none());
    owner.unregister(unpub_ctx);
}

// Segment allocation failure must not lose slot indices (sol-review1:424).
#[test]
fn segment_allocation_failure_leaks_no_slots() {
    // Segment 0 failure at index 0 must not consume index 0.
    {
        let owner = CompletionOwner::new_with_segments(std::ptr::null_mut(), 1, false);
        let mut fail_once = true;
        SHOULD_FAIL_SEGMENT_ALLOC.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |seg| {
                if seg == 0 && fail_once {
                    fail_once = false;
                    true
                } else {
                    false
                }
            }));
        });
        let err = owner
            .register_request()
            .err()
            .expect("expected submit error");
        SHOULD_FAIL_SEGMENT_ALLOC.with(|hook| *hook.borrow_mut() = None);
        assert_eq!(err.code(), SubmitResult::OutOfMemory);
        assert_eq!(err.internal_errno(), libc::ENOMEM);
        assert_eq!(owner.allocated.load(SeqCst), 0);

        let mut held = Vec::with_capacity(64);
        for expected_idx in 0..64u32 {
            let (entry, ctx) = owner.register_request().unwrap();
            assert_eq!(decode_key(ctx as usize, 64), Some(expected_idx));
            held.push((entry, ctx));
        }
        let overflow = owner
            .register_request()
            .err()
            .expect("expected submit error");
        assert_eq!(overflow.code(), SubmitResult::OutOfMemory);
        assert_eq!(overflow.internal_errno(), libc::ENOMEM);
        for (_entry, ctx) in held {
            owner.unregister(ctx);
        }
    }

    // Segment 1 failure at index 64 must not consume index 64.
    {
        let owner = CompletionOwner::new_with_segments(std::ptr::null_mut(), 2, false);
        let mut held = Vec::with_capacity(192);
        for _ in 0..64 {
            held.push(owner.register_request().unwrap());
        }
        let mut fail_once = true;
        SHOULD_FAIL_SEGMENT_ALLOC.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |seg| {
                if seg == 1 && fail_once {
                    fail_once = false;
                    true
                } else {
                    false
                }
            }));
        });
        let err = owner
            .register_request()
            .err()
            .expect("expected submit error");
        SHOULD_FAIL_SEGMENT_ALLOC.with(|hook| *hook.borrow_mut() = None);
        assert_eq!(err.code(), SubmitResult::OutOfMemory);
        assert_eq!(err.internal_errno(), libc::ENOMEM);
        assert_eq!(owner.allocated.load(SeqCst), 64);

        for expected_idx in 64..192u32 {
            let (entry, ctx) = owner.register_request().unwrap();
            assert_eq!(decode_key(ctx as usize, 192), Some(expected_idx));
            held.push((entry, ctx));
        }
        let overflow = owner
            .register_request()
            .err()
            .expect("expected submit error");
        assert_eq!(overflow.code(), SubmitResult::OutOfMemory);
        assert_eq!(overflow.internal_errno(), libc::ENOMEM);
        for (_entry, ctx) in held {
            owner.unregister(ctx);
        }
    }
}

// Capacity boundary: no spurious ENOMEM while a free slot exists (sol-review1:422 & sol-review2:541).
#[test]
fn capacity_boundary_no_spurious_enomem() {
    // Part A: Deterministic interleaving on 1-segment owner (63/64 occupied).
    {
        let owner = CompletionOwner::new_with_segments(std::ptr::null_mut(), 1, false);
        let mut held = Vec::with_capacity(63);
        for _ in 0..63 {
            held.push(owner.register_request().unwrap());
        }

        let (arrived_tx, arrived_rx) = mpsc::channel();
        let (release_t2_tx, release_t2_rx) = mpsc::channel();
        let (release_t1_tx, release_t1_rx) = mpsc::channel();
        let (t2_done_tx, t2_done_rx) = mpsc::channel();

        let owner_t1 = Arc::clone(&owner);
        let arrived_t1 = arrived_tx.clone();
        let t1 = thread::spawn(move || {
            let once = AtomicBool::new(true);
            let release_rx = std::sync::Mutex::new(release_t1_rx);
            AFTER_POP_FREE_EMPTY.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    if once.swap(false, Ordering::AcqRel) {
                        arrived_t1.send(()).unwrap();
                        release_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(5))
                            .unwrap();
                    }
                }));
            });
            let res = owner_t1.register_request();
            AFTER_POP_FREE_EMPTY.with(|hook| *hook.borrow_mut() = None);
            res.map(|(e, c)| (e, c as usize))
        });

        let owner_t2 = Arc::clone(&owner);
        let t2 = thread::spawn(move || {
            let once = AtomicBool::new(true);
            let release_rx = std::sync::Mutex::new(release_t2_rx);
            AFTER_POP_FREE_EMPTY.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    if once.swap(false, Ordering::AcqRel) {
                        arrived_tx.send(()).unwrap();
                        release_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(5))
                            .unwrap();
                    }
                }));
            });
            let res = owner_t2.register_request();
            AFTER_POP_FREE_EMPTY.with(|hook| *hook.borrow_mut() = None);
            t2_done_tx.send(()).unwrap();
            res.map(|(e, c)| (e, c as usize))
        });

        arrived_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        arrived_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // T3 releases slot 0 to free_head while T1 and T2 are paused after empty pop.
        owner.unregister(held[0].1);
        // Let T2 consume final unallocated index 63 -> allocated == 64.
        release_t2_tx.send(()).unwrap();
        t2_done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        // Resume T1: must re-check free_head and acquire slot 0 instead of ENOMEM.
        release_t1_tx.send(()).unwrap();

        let (t1_entry, t1_ctx) = t1.join().unwrap().expect("T1 must not get spurious ENOMEM");
        let (t2_entry, t2_ctx) = t2.join().unwrap().expect("T2 must succeed");
        assert_ne!(t1_ctx, t2_ctx);
        assert!(Arc::ptr_eq(&owner.find(t1_ctx).unwrap(), &t1_entry));
        assert!(Arc::ptr_eq(&owner.find(t2_ctx).unwrap(), &t2_entry));

        // All 64 slots genuinely occupied -> 65th must fail with OutOfMemory/ENOMEM.
        let overflow = owner
            .register_request()
            .err()
            .expect("expected submit error");
        assert_eq!(overflow.code(), SubmitResult::OutOfMemory);
        assert_eq!(overflow.internal_errno(), libc::ENOMEM);

        owner.unregister(t1_ctx as *mut c_void);
        owner.unregister(t2_ctx as *mut c_void);
        for (_, ctx) in held.into_iter().skip(1) {
            owner.unregister(ctx);
        }
    }

    // Part B: Tight boundary handoff at 64/64 and 192/192 (2,000 cycles).
    for segments in [1usize, 2usize] {
        let limit = slot_limit_for(segments) as usize;
        let owner = CompletionOwner::new_with_segments(std::ptr::null_mut(), segments, false);
        let mut occupied = Vec::with_capacity(limit - 1);
        for _ in 0..(limit - 1) {
            occupied.push(owner.register_request().unwrap());
        }
        let (_init_entry, init_ctx) = owner.register_request().unwrap();
        let to_release = Arc::new(AtomicUsize::new(init_ctx as usize));
        let freed = Arc::new(AtomicBool::new(false));
        let spurious_enomem = Arc::new(AtomicUsize::new(0));
        let mismatches = Arc::new(AtomicUsize::new(0));
        let fallback_ctx = occupied[0].1 as usize;
        const HANDOFFS: usize = 2_000;

        let rel_owner = Arc::clone(&owner);
        let rel_to_release = Arc::clone(&to_release);
        let rel_freed = Arc::clone(&freed);
        let releaser = thread::spawn(move || {
            for _ in 0..HANDOFFS {
                let mut ctx;
                loop {
                    ctx = rel_to_release.swap(0, Ordering::AcqRel);
                    if ctx != 0 {
                        break;
                    }
                    thread::yield_now();
                }
                rel_owner.unregister(ctx as *mut c_void);
                rel_freed.store(true, Ordering::Release);
            }
        });

        let res_owner = Arc::clone(&owner);
        let res_to_release = Arc::clone(&to_release);
        let res_freed = Arc::clone(&freed);
        let res_enomem = Arc::clone(&spurious_enomem);
        let res_mismatches = Arc::clone(&mismatches);
        let reserver = thread::spawn(move || {
            for _ in 0..HANDOFFS {
                while !res_freed.swap(false, Ordering::AcqRel) {
                    thread::yield_now();
                }
                match res_owner.register_request() {
                    Ok((mine, ctx)) => {
                        if !res_owner
                            .find(ctx as usize)
                            .is_some_and(|found| Arc::ptr_eq(&found, &mine))
                        {
                            res_mismatches.fetch_add(1, Ordering::Relaxed);
                        }
                        res_to_release.store(ctx as usize, Ordering::Release);
                    }
                    Err(err) => {
                        if err.code() == SubmitResult::OutOfMemory {
                            res_enomem.fetch_add(1, Ordering::Relaxed);
                        } else {
                            res_mismatches.fetch_add(1, Ordering::Relaxed);
                        }
                        res_to_release.store(fallback_ctx, Ordering::Release);
                    }
                }
            }
        });

        releaser.join().unwrap();
        reserver.join().unwrap();
        assert_eq!(spurious_enomem.load(Ordering::Relaxed), 0);
        assert_eq!(mismatches.load(Ordering::Relaxed), 0);

        let final_ctx = to_release.load(Ordering::Acquire);
        assert_ne!(final_ctx, 0);
        owner.unregister(final_ctx as *mut c_void);
        for (_, ctx) in occupied {
            owner.unregister(ctx);
        }
    }
}

// Moving free slots across segment 1 must never trigger segment 2 allocation (sol-review2:574).
#[test]
fn moving_free_slot_no_spurious_segment_growth() {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    let seg01_limit = slot_limit_for(2) as usize; // 192 slots
    let mut entries: Vec<Option<(Arc<CompletionEntry>, *mut c_void)>> =
        Vec::with_capacity(seg01_limit);
    for _ in 0..seg01_limit {
        entries.push(Some(owner.register_request().unwrap()));
    }
    let (_, c64) = entries[64].take().unwrap();
    let (_, c128) = entries[128].take().unwrap();
    owner.unregister(c64);
    owner.unregister(c128);

    let seg_overflows = Arc::new(AtomicUsize::new(0));
    let mismatches = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));

    let shuttle_owner = Arc::clone(&owner);
    let shuttle_overflows = Arc::clone(&seg_overflows);
    let shuttle_mismatches = Arc::clone(&mismatches);
    let shuttle_stop = Arc::clone(&stop);
    let shuttle = thread::spawn(move || {
        SHOULD_FAIL_SEGMENT_ALLOC.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |seg| {
                if seg >= 2 {
                    shuttle_overflows.fetch_add(1, Ordering::Relaxed);
                    true
                } else {
                    false
                }
            }));
        });
        while !shuttle_stop.load(Ordering::Acquire) {
            match shuttle_owner.register_request() {
                Ok((mine, ctx)) => {
                    if !shuttle_owner
                        .find(ctx as usize)
                        .is_some_and(|found| Arc::ptr_eq(&found, &mine))
                    {
                        shuttle_mismatches.fetch_add(1, Ordering::Relaxed);
                    }
                    shuttle_owner.unregister(ctx);
                }
                Err(_) => {
                    shuttle_mismatches.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        SHOULD_FAIL_SEGMENT_ALLOC.with(|hook| *hook.borrow_mut() = None);
    });

    let main_overflows = Arc::clone(&seg_overflows);
    SHOULD_FAIL_SEGMENT_ALLOC.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move |seg| {
            if seg >= 2 {
                main_overflows.fetch_add(1, Ordering::Relaxed);
                true
            } else {
                false
            }
        }));
    });
    for _ in 0..20_000 {
        match owner.register_request() {
            Ok((mine, ctx)) => {
                let idx = decode_key(ctx as usize, owner.slot_limit);
                if !idx.is_some_and(|i| (i as usize) < seg01_limit)
                    || !owner
                        .find(ctx as usize)
                        .is_some_and(|found| Arc::ptr_eq(&found, &mine))
                {
                    mismatches.fetch_add(1, Ordering::Relaxed);
                }
                owner.unregister(ctx);
            }
            Err(_) => {
                mismatches.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    SHOULD_FAIL_SEGMENT_ALLOC.with(|hook| *hook.borrow_mut() = None);

    stop.store(true, Ordering::Release);
    shuttle.join().unwrap();

    assert_eq!(seg_overflows.load(Ordering::Relaxed), 0);
    assert_eq!(mismatches.load(Ordering::Relaxed), 0);
    assert_eq!(owner.allocated.load(SeqCst), seg01_limit as u32);
    for (_, ctx) in entries.into_iter().flatten() {
        owner.unregister(ctx);
    }
}

// Multiple concurrent joiners waiting on an unpublished entry must all wake
// when publish, shutdown, or detach settles the entry.
#[test]
fn multiple_joiners_all_wake_on_publish_and_shutdown() {
    const JOINERS: usize = 4;

    // Case 1: early capture -> multiple joiners wait for publish_request.
    {
        let entry = CompletionEntry::new(CompletionEntryKind::Request);
        entry.capture_outcome(CompletionOutcome::Request {
            completion_id: 77,
            result: Ok(Vec::new()),
        });
        assert_ne!(entry.phase.load(SeqCst) & EARLY, 0);

        let (entered_tx, entered_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let mut handles = Vec::with_capacity(JOINERS);
        for _ in 0..JOINERS {
            let entry = Arc::clone(&entry);
            let entered_tx = entered_tx.clone();
            let done_tx = done_tx.clone();
            handles.push(thread::spawn(move || {
                BEFORE_ENTRY_WAIT.with(|hook| {
                    hook.set(Some(Box::new(move || entered_tx.send(()).unwrap())));
                });
                entry.wait_for_result(|phase| phase & EARLY != 0);
                done_tx.send(entry.phase.load(SeqCst)).unwrap();
            }));
        }
        for _ in 0..JOINERS {
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        entry.publish_request(77);
        for _ in 0..JOINERS {
            let phase = done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("every joiner must wake on publish");
            assert_eq!(phase, REPLY);
        }
        for handle in handles {
            handle.join().unwrap();
        }
        assert_eq!(entry.waiter_count.load(SeqCst), 0);
    }

    // Case 2: multiple joiners wait for shutdown/detach.
    for use_shutdown in [true, false] {
        let entry = CompletionEntry::new(CompletionEntryKind::Request);
        entry.publish_request(88);
        let (entered_tx, entered_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let mut handles = Vec::with_capacity(JOINERS);
        for _ in 0..JOINERS {
            let entry = Arc::clone(&entry);
            let entered_tx = entered_tx.clone();
            let done_tx = done_tx.clone();
            handles.push(thread::spawn(move || {
                BEFORE_ENTRY_WAIT.with(|hook| {
                    hook.set(Some(Box::new(move || entered_tx.send(()).unwrap())));
                });
                entry.wait_for_result(|phase| phase == WAIT_REPLY);
                done_tx.send(entry.phase.load(SeqCst)).unwrap();
            }));
        }
        for _ in 0..JOINERS {
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        if use_shutdown {
            entry.shutdown();
        } else {
            entry.detach();
        }
        for _ in 0..JOINERS {
            let phase = done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("every joiner must wake on shutdown/detach");
            assert_eq!(phase, if use_shutdown { CLOSED_REPLY } else { DETACHED });
        }
        for handle in handles {
            handle.join().unwrap();
        }
        assert_eq!(entry.waiter_count.load(SeqCst), 0);
    }
}
