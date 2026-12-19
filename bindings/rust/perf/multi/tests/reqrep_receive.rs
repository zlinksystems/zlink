// SPDX-License-Identifier: MPL-2.0
#[allow(dead_code, unused_imports)]
#[path = "../src/perf_common.rs"]
mod common;
#[allow(dead_code, unused_imports)]
#[path = "../src/perf_multi_socket_reqrep.rs"]
mod reqrep;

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

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use zlink::{Context, Message, POLLCOMPLETION, Poller, RoutingId};

#[test]
fn normal_requests_reuse_receive_storage() {
    const WARMUP: u8 = 2;
    const SAMPLES: u8 = 64;

    let context = Context::new().unwrap();
    let router = context.create_router_socket().unwrap();
    let client = context.create_dealer_socket().unwrap();
    let endpoint = "inproc://perf-reqrep-receive-allocation";
    let client_id = RoutingId::from(b"client".as_slice());
    client.set_routing_id(&client_id).unwrap();
    router.bind(endpoint).unwrap();
    client.connect(endpoint).unwrap();
    let completions = Poller::new().unwrap();
    completions.add_socket(&client, POLLCOMPLETION, 0).unwrap();

    let requests: Vec<_> = (0..WARMUP + SAMPLES)
        .map(|index| {
            let submitted = client
                .request()
                .message(Message::try_from([index; 64].as_slice()).unwrap())
                .message(Message::try_from([].as_slice()).unwrap())
                .timeout(Duration::from_secs(4))
                .submit()
                .unwrap();
            assert_eq!(submitted.result, zlink::SubmitResult::Ok);
            submitted
        })
        .collect();

    let stop = AtomicBool::new(false);
    let mut seen = 0;
    let mut warm_allocations = 0;
    let mut end_allocations = 0;
    reqrep::serve_requests(&router, &stop, |request| {
        assert_eq!(request.parts()[0].as_bytes(), [seen; 64]);
        assert!(request.parts()[1].is_empty());
        assert_eq!(request.routing_id(), Some(&client_id));
        assert!(request.reply_token().is_some());
        seen += 1;
        if seen == WARMUP {
            warm_allocations = ALLOCATIONS.get();
        }
        if seen == WARMUP + SAMPLES {
            end_allocations = ALLOCATIONS.get();
            stop.store(true, Ordering::Release);
        }
        true
    });
    let allocations = end_allocations.wrapping_sub(warm_allocations);
    assert_eq!(seen, WARMUP + SAMPLES);
    println!("receives={SAMPLES} heap_allocations={allocations}");
    assert_eq!(allocations, 0);
    drop(requests);
}
