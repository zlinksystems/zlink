use super::*;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

struct CountingAllocator;

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn count_allocation() {
    // The test binary can also allocate while a thread is shutting down.
    let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
}

// SAFETY: Forward each operation and its arguments unchanged to System.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count_allocation();
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count_allocation();
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count_allocation();
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn assert_allocation_budget(operation: impl Fn(&CompletionOwner)) {
    let owner = CompletionOwner::new(std::ptr::null_mut());
    owner.acquire_public_with(1, || Ok(())).unwrap();
    // Exercise each context bucket and check each operation individually.
    for iteration in 0..1024 {
        let before = ALLOCATIONS.with(Cell::get);
        operation(&owner);
        let count = ALLOCATIONS.with(Cell::get).wrapping_sub(before);
        assert!(
            count <= 1,
            "operation {iteration} used {count} Rust heap allocations (limit: 1)"
        );
    }
}

#[test]
fn immediately_admitted_send() {
    assert_allocation_budget(|owner| {
        let context = owner.next_context();
        let _entry = owner.register_send(context).unwrap();
        // Immediate admission has no completion record.
        owner.unregister(context);
    });
}

fn capture_reply(owner: &CompletionOwner, context: *mut c_void) {
    let mut record = ffi::zlink_completion_t::empty();
    record.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_REQUEST;
    record.request_result = ffi::zlink_request_result_t::ZLINK_REQUEST_OK;
    record.user_context = context;
    record.completion_id = 2;
    owner.capture_completion(&mut record, DrainKind::Public);
}

#[test]
fn immediately_ready_request() {
    assert_allocation_budget(|owner| {
        let (entry, context) = owner.register_request().unwrap();
        entry.publish_request(2);
        capture_reply(owner, context);
        assert!(
            matches!(entry.poll_request(Waker::noop()), Poll::Ready(Ok(parts)) if parts.is_empty())
        );
    });
}

#[test]
fn pending_request() {
    assert_allocation_budget(|owner| {
        let (entry, context) = owner.register_request().unwrap();
        entry.publish_request(2);
        assert!(entry.poll_request(Waker::noop()).is_pending());
        capture_reply(owner, context);
        assert!(
            matches!(entry.poll_request(Waker::noop()), Poll::Ready(Ok(parts)) if parts.is_empty())
        );
    });
}

#[test]
fn request_resubmitted_after_writable() {
    assert_allocation_budget(|owner| {
        let (entry, context) = owner.register_request().unwrap();
        let waker = Waker::noop();
        entry.publish_writable(1);
        assert!(entry.poll_writable(waker).is_pending());

        let mut record = ffi::zlink_completion_t::empty();
        record.kind = ffi::zlink_completion_kind_t::ZLINK_COMPLETION_WRITABLE;
        record.send_result = ffi::zlink_send_complete_result_t::ZLINK_SEND_ADMITTED as i32;
        record.user_context = context;
        record.completion_id = 1;
        owner.capture_completion(&mut record, DrainKind::Public);
        assert!(matches!(entry.poll_writable(waker), Poll::Ready(Ok(()))));

        entry.publish_request(2);
        assert!(entry.poll_request(waker).is_pending());
        capture_reply(owner, context);
        assert!(matches!(entry.poll_request(waker), Poll::Ready(Ok(parts)) if parts.is_empty()));
    });
}
