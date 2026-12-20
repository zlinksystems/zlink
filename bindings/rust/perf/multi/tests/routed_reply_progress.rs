#[path = "../src/perf_common.rs"]
mod common;

use std::time::Duration;
use zlink::{
    Context, DealerSocket, Message, POLLCOMPLETION, PollEvent, Poller, Received, RecvFlags,
    RouterSocket, RoutingId, SubmitResult,
};

const TIMEOUT: Duration = Duration::from_secs(2);

fn connect(ctx: &Context, endpoint: &str, route: RoutingId) -> DealerSocket {
    let dealer = ctx.create_dealer_socket().unwrap();
    let options = dealer.common_options();
    options.set_receive_high_water_mark(2).unwrap();
    options.set_receive_timeout(Some(TIMEOUT)).unwrap();
    dealer.set_routing_id(&route).unwrap();
    dealer.connect(endpoint).unwrap();
    dealer
}

fn incoming(dealer: &DealerSocket, router: &RouterSocket, payload: &[u8]) -> Received {
    dealer
        .send()
        .message(Message::try_from(payload).unwrap())
        .submit_sync()
        .unwrap();
    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    received
}

#[test]
fn a_blocked_reply_holds_only_its_own_route() {
    let ctx = Context::new().unwrap();
    ctx.options().set_auto_hwm_enabled(false).unwrap();
    let router = ctx.create_router_socket().unwrap();
    let options = router.common_options();
    options.set_send_high_water_mark(2).unwrap();
    options.set_receive_timeout(Some(TIMEOUT)).unwrap();
    let endpoint = "inproc://rust-perf-routed-reply-progress";
    router.bind(endpoint).unwrap();
    let slow_route = RoutingId::from(b"slow");
    let slow = connect(&ctx, endpoint, slow_route);
    let fast = connect(&ctx, endpoint, RoutingId::from(b"fast"));
    let slow_first = incoming(&slow, &router, b"slow-first");
    let slow_second = incoming(&slow, &router, b"slow-second");
    let fast_reply = incoming(&fast, &router, b"fast");

    let poller = Poller::new().unwrap();
    poller.add_socket(&router, POLLCOMPLETION, 0).unwrap();
    let blocked = (0..64)
        .find_map(|_| {
            let sent = router
                .send(&slow_route)
                .message(Message::try_from(b"filler").unwrap())
                .submit()
                .unwrap();
            (sent.result == SubmitResult::Backpressured).then_some(sent.admitted)
        })
        .expect("the slow route must reach HWM");
    drop(blocked);

    let mut replies = common::RoutedReplySender::new();
    replies.enqueue(slow_first);
    replies.enqueue(slow_second);
    replies.enqueue(fast_reply);
    replies.advance();

    let mut out = Received::empty();
    assert!(
        fast.recv(&mut out, RecvFlags::NONE).unwrap(),
        "fast route reply was held"
    );
    assert_eq!(out.parts()[0].as_bytes(), b"fast");
    assert!(replies.any_pending());

    let mut received = Vec::new();
    let mut events = [PollEvent::default()];
    let end = std::time::Instant::now() + TIMEOUT;
    while received.len() < 2 && std::time::Instant::now() < end {
        while slow.recv(&mut out, RecvFlags::DONT_WAIT).unwrap() {
            let payload = out.parts()[0].as_bytes();
            if payload != b"filler" {
                received.push(payload.to_vec());
            }
        }
        poller.wait(&mut events, 10).unwrap();
        replies.advance();
    }
    // Core does not order pending sends to one peer: the completion order is not submit or
    // per-target wire order (core/doc/spec/core/socket/README.ko.md:1339-1340). Both replies
    // must arrive exactly once, in either order.
    received.sort();
    assert_eq!(received, [b"slow-first".to_vec(), b"slow-second".to_vec()]);
}

#[test]
fn recv_burst_yields_at_max_burst_so_writable_completes() {
    let ctx = Context::new().unwrap();
    ctx.options().set_auto_hwm_enabled(false).unwrap();
    let router = ctx.create_router_socket().unwrap();
    let options = router.common_options();
    options.set_send_high_water_mark(1).unwrap();
    options.set_receive_high_water_mark(64 * 1024).unwrap();
    options.set_receive_timeout(Some(TIMEOUT)).unwrap();
    let endpoint = "inproc://rust-perf-routed-relay-burst";
    router.bind(endpoint).unwrap();

    let slow = connect(&ctx, endpoint, RoutingId::from(b"slow-burst"));
    slow.common_options().set_receive_high_water_mark(1).unwrap();
    let fast = connect(&ctx, endpoint, RoutingId::from(b"fast-burst"));
    fast.common_options()
        .set_receive_high_water_mark(64 * 1024)
        .unwrap();

    let poller = Poller::new().unwrap();
    poller.add_socket(&router, zlink::POLLIN | POLLCOMPLETION, 0).unwrap();
    let mut events = [PollEvent::default()];
    let mut replies = common::RoutedReplySender::new();

    for i in 0..4u32 {
        slow.send()
            .message(Message::try_from(format!("b{i}").as_bytes()).unwrap())
            .submit_sync()
            .unwrap();
    }
    assert!(poller.wait(&mut events, 1000).unwrap() > 0);
    replies.process_poll(zlink::POLLIN, || {
        let mut received = Received::empty();
        router
            .recv(&mut received, RecvFlags::DONT_WAIT)
            .ok()
            .filter(|ok| *ok)
            .map(|_| received)
    });
    assert!(replies.any_pending());

    let burst_total = common::MAX_BURST_PER_SENDER + 5;
    for i in 0..burst_total {
        fast.send()
            .message(Message::try_from(format!("q{i}").as_bytes()).unwrap())
            .submit_sync()
            .unwrap();
    }
    assert!(poller.wait(&mut events, 1000).unwrap() > 0);

    let mut received_in_burst = 0usize;
    replies.process_poll(zlink::POLLIN, || {
        let mut received = Received::empty();
        match router.recv(&mut received, RecvFlags::DONT_WAIT) {
            Ok(true) => {
                received_in_burst += 1;
                Some(received)
            }
            _ => None,
        }
    });
    assert_eq!(received_in_burst, common::MAX_BURST_PER_SENDER);
    assert!(replies.any_pending());

    let mut received_slow = 0usize;
    let mut out = Received::empty();
    for _ in 0..16 {
        while slow.recv(&mut out, RecvFlags::DONT_WAIT).unwrap() {
            received_slow += 1;
        }
        if received_slow == 4 {
            break;
        }
        poller.wait(&mut events, 1000).unwrap();
        replies.process_poll(POLLCOMPLETION, || None);
    }
    assert_eq!(received_slow, 4);
    assert!(!replies.any_pending());
}
