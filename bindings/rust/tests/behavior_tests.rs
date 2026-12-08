//! Behavior tests -- verify that the binding layer correctly relays
//! core send/recv/publish/subscribe contracts.

mod test_support;

use std::io::{Read, Write};
use std::task::Poll;
use std::thread;
use std::time::{Duration, Instant};

use zlink::{
    ConnectResult, Context, Message, Received, RecvFlags, RoutingId, SendFlags, SocketMonitor,
    StreamPacket, StreamRecvMode, SubscriptionEvent, TopicMessage,
};

const RECEIVE_TIMEOUT: Duration = Duration::from_millis(5_000);

fn await_send(
    submission: Result<zlink::SendSubmission, zlink::SubmitError>,
) -> Result<(), zlink::SubmitError> {
    test_support::block_on(submission?.admitted)
}

#[test]
fn pair_send_recv_roundtrip() {
    let ctx = Context::new().unwrap();
    let server = ctx.create_pair_socket().unwrap();
    server.bind("inproc://beh-pair").unwrap();

    let client = ctx.create_pair_socket().unwrap();
    client.connect("inproc://beh-pair").unwrap();
    let _completion_driver = test_support::CompletionPollerDriver::new(&client);

    let msg = Message::try_from(b"pair-payload-42").unwrap();
    await_send(client.send().message(msg).submit()).unwrap();

    let mut received = Received::empty();
    server.recv(&mut received, RecvFlags::NONE).unwrap();
    assert_eq!(received.parts().len(), 1);
    assert_eq!(received.parts()[0].as_bytes(), b"pair-payload-42");
}

#[test]
fn pair_multipart_send_recv_grows_whole_message_buffer() {
    let ctx = Context::new().unwrap();
    let a = ctx.create_pair_socket().unwrap();
    a.bind("inproc://beh-pair-multi").unwrap();

    let b = ctx.create_pair_socket().unwrap();
    b.connect("inproc://beh-pair-multi").unwrap();
    let _completion_driver = test_support::CompletionPollerDriver::new(&b);

    let payloads = (0..10)
        .map(|index| format!("frame-{index}"))
        .collect::<Vec<_>>();
    let parts = payloads
        .iter()
        .map(|payload| Message::try_from(payload.as_bytes()).unwrap())
        .collect::<Vec<_>>();
    let mut iter = parts.into_iter();
    let first = iter.next().unwrap();
    let mut op = b.send().message(first);
    for part in iter {
        op = op.message(part);
    }
    await_send(op.submit()).unwrap();

    let mut received = Received::empty();
    a.recv(&mut received, RecvFlags::NONE).unwrap();
    assert_eq!(received.parts().len(), payloads.len());
    for (part, payload) in received.parts().iter().zip(&payloads) {
        assert_eq!(part.as_bytes(), payload.as_bytes());
    }
}

#[test]
fn pair_try_recv_empty() {
    let ctx = Context::new().unwrap();
    let sock = ctx.create_pair_socket().unwrap();
    sock.bind("inproc://beh-pair-try").unwrap();

    let mut received = Received::empty();
    let got = sock.recv(&mut received, RecvFlags::DONT_WAIT).unwrap();
    assert!(!got);
}

#[test]
fn dealer_router_roundtrip() {
    let ctx = Context::new().unwrap();
    let router = ctx.create_router_socket().unwrap();
    router.bind("inproc://beh-dr").unwrap();

    let dealer = ctx.create_dealer_socket().unwrap();
    let rid = RoutingId::from(b"dealer-42");
    dealer.set_routing_id(&rid).unwrap();
    test_support::connect_dealer_router_and_confirm(&router, &dealer, || {
        dealer.connect("inproc://beh-dr").unwrap()
    });
    let _dealer_completion_driver = test_support::CompletionPollerDriver::new(&dealer);
    let _router_completion_driver = test_support::CompletionPollerDriver::new(&router);

    // Dealer sends to Router
    let msg = Message::try_from(b"request-payload").unwrap();
    await_send(dealer.send().message(msg).submit()).unwrap();

    // Router receives with the dealer's routing id
    let mut received = Received::empty();
    router.recv(&mut received, RecvFlags::NONE).unwrap();
    assert_eq!(received.parts()[0].as_bytes(), b"request-payload");

    // Router sends back to the dealer using the received routing id
    let reply = Message::try_from(b"response-payload").unwrap();
    await_send(
        router
            .send(received.routing_id().expect("missing routing id"))
            .message(reply)
            .submit(),
    )
    .unwrap();

    let mut response = Received::empty();
    dealer.recv(&mut response, RecvFlags::NONE).unwrap();
    assert_eq!(response.parts()[0].as_bytes(), b"response-payload");
}

#[test]
fn dealer_recv_reuse_keeps_ordinary_messages_non_replyable() {
    let ctx = Context::new().unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    let dealer_rid = RoutingId::from(b"dealer-recv-request-seq");
    dealer.set_routing_id(&dealer_rid).unwrap();
    router.bind("inproc://beh-dealer-request-seq").unwrap();
    test_support::connect_dealer_router_and_confirm(&router, &dealer, || {
        dealer.connect("inproc://beh-dealer-request-seq").unwrap()
    });
    let _dealer_completion_driver = test_support::CompletionPollerDriver::new(&dealer);
    let _router_completion_driver = test_support::CompletionPollerDriver::new(&router);

    await_send(
        dealer
            .send()
            .message(Message::try_from(b"ready").unwrap())
            .submit(),
    )
    .unwrap();
    let mut router_received = Received::empty();
    assert!(router.recv(&mut router_received, RecvFlags::NONE).unwrap());

    await_send(
        router
            .send(&dealer_rid)
            .message(Message::try_from(b"ordinary").unwrap())
            .submit(),
    )
    .unwrap();

    let mut received = Received::empty();
    assert!(dealer.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts()[0].as_bytes(), b"ordinary");
    assert_eq!(received.reply_token(), None);
}

#[test]
fn router_recv_preserves_routing_id_and_multipart_payload() {
    let ctx = Context::new().unwrap();
    let router = ctx.create_router_socket().unwrap();
    router.bind("inproc://beh-router-part").unwrap();

    let dealer = ctx.create_dealer_socket().unwrap();
    let rid = RoutingId::from(b"dealer-part");
    dealer.set_routing_id(&rid).unwrap();
    test_support::connect_dealer_router_and_confirm(&router, &dealer, || {
        dealer.connect("inproc://beh-router-part").unwrap()
    });
    let _completion_driver = test_support::CompletionPollerDriver::new(&dealer);

    await_send(
        dealer
            .send()
            .message(Message::try_from(b"part-1").unwrap())
            .message(Message::try_from(b"part-2").unwrap())
            .submit(),
    )
    .unwrap();

    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.routing_id().unwrap().as_bytes(), rid.as_bytes());
    assert_eq!(received.parts().len(), 2);
    assert_eq!(received.parts()[0].as_bytes(), b"part-1");
    assert_eq!(received.parts()[1].as_bytes(), b"part-2");
    assert_eq!(received.reply_token(), None);
    assert!(!router.recv(&mut received, RecvFlags::DONT_WAIT).unwrap());
}

#[test]
fn pub_sub_roundtrip() {
    let ctx = Context::new().unwrap();
    let pub_sock = ctx.create_pub_socket().unwrap();
    pub_sock.bind("inproc://beh-pubsub").unwrap();

    let sub_sock = ctx.create_sub_socket().unwrap();
    sub_sock.connect("inproc://beh-pubsub").unwrap();
    sub_sock.set_subscription("market.").unwrap();
    thread::sleep(Duration::from_millis(100));

    let msg = Message::try_from(b"price=42.5").unwrap();
    pub_sock
        .publish("market.price")
        .message(msg)
        .submit()
        .unwrap();

    let mut topic_msg = TopicMessage::empty();
    assert!(sub_sock.subscribe(&mut topic_msg, RecvFlags::NONE).unwrap());
    assert_eq!(topic_msg.topic(), "market.price");
    assert_eq!(topic_msg.parts()[0].as_bytes(), b"price=42.5");
}

#[test]
fn sub_receives_topics_beyond_inline_buffer() {
    let ctx = Context::new().unwrap();
    let xpub = ctx.create_xpub_socket().unwrap();
    xpub.bind("inproc://beh-pubsub-long-topic").unwrap();

    let sub_sock = ctx.create_sub_socket().unwrap();
    sub_sock.connect("inproc://beh-pubsub-long-topic").unwrap();
    sub_sock.set_subscription("t").unwrap();

    let mut event = SubscriptionEvent::empty();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match xpub.receive_subscription_event(&mut event, RecvFlags::DONT_WAIT) {
            Ok(false) if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(5));
            }
            Ok(true) => {
                assert!(event.is_subscribed());
                assert_eq!(event.topic(), "t");
                break;
            }
            Ok(false) => panic!("subscription event was not received"),
            Err(error) => panic!("subscription event receive failed: {error}"),
        }
    }

    for topic_len in [300, 70_000] {
        let topic = "t".repeat(topic_len);
        xpub.publish(&topic)
            .message(Message::try_from(b"payload").unwrap())
            .submit()
            .unwrap();

        let mut received = TopicMessage::empty();
        assert!(sub_sock.subscribe(&mut received, RecvFlags::NONE).unwrap());
        assert_eq!(received.topic(), topic);
        assert_eq!(received.parts()[0].as_bytes(), b"payload");
    }
}

#[test]
fn sub_try_subscribe_empty() {
    let ctx = Context::new().unwrap();
    let sub_sock = ctx.create_sub_socket().unwrap();
    // Bind without a peer so this test covers empty non-blocking input
    // without introducing an unrelated unresolved inproc connection.
    sub_sock.bind("inproc://beh-sub-try").unwrap();
    sub_sock.set_subscription("").unwrap();

    let mut topic_msg = TopicMessage::empty();
    let result = sub_sock.subscribe(&mut topic_msg, RecvFlags::DONT_WAIT);
    assert!(!result.unwrap());
}

#[test]
fn send_without_peer_retains_packet_until_writable_or_drop() {
    let ctx = Context::new().unwrap();
    let sock = ctx.create_pair_socket().unwrap();
    sock.bind("inproc://beh-try-send").unwrap();
    let _completion_driver = test_support::CompletionPollerDriver::new(&sock);
    // With no peer, Core returns a wait token but keeps no payload. The Future
    // owns the packet until it is retried or dropped.

    let msg = Message::try_from(b"test").unwrap();
    let submission = sock.send().message(msg).submit().unwrap();
    assert_eq!(submission.result, zlink::SubmitResult::Backpressured);
    let mut future = submission.admitted;
    assert_eq!(test_support::poll_once(&mut future), Poll::Pending);
    drop(future);
}

#[test]
fn try_publish_explicit_outcome() {
    let ctx = Context::new().unwrap();
    let pub_sock = ctx.create_pub_socket().unwrap();
    pub_sock.bind("inproc://beh-try-pub").unwrap();

    let msg = Message::try_from(b"test").unwrap();
    let _ = pub_sock
        .publish("topic")
        .message(msg)
        .flags(SendFlags::DONT_WAIT)
        .submit();
}

#[test]
fn xpub_try_receive_subscription_event_empty() {
    let ctx = Context::new().unwrap();
    let xpub = ctx.create_xpub_socket().unwrap();
    xpub.bind("inproc://beh-xpub-try").unwrap();

    let mut event = SubscriptionEvent::empty();
    let result = xpub.receive_subscription_event(&mut event, RecvFlags::DONT_WAIT);
    assert!(!result.unwrap());
}

#[test]
fn xpub_receives_subscription_topics_beyond_inline_buffer() {
    let ctx = Context::new().unwrap();
    let xpub = ctx.create_xpub_socket().unwrap();
    xpub.bind("inproc://beh-xpub-long-topic").unwrap();
    let sub = ctx.create_sub_socket().unwrap();
    sub.connect("inproc://beh-xpub-long-topic").unwrap();
    let mut event = SubscriptionEvent::empty();

    for topic_len in [300, 70_000] {
        let topic = "t".repeat(topic_len);
        sub.set_subscription(&topic).unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match xpub.receive_subscription_event(&mut event, RecvFlags::DONT_WAIT) {
                Ok(false) if Instant::now() < deadline => {
                    thread::sleep(Duration::from_millis(5));
                }
                Ok(true) => {
                    assert!(event.is_subscribed());
                    assert_eq!(event.topic(), topic);
                    break;
                }
                Ok(false) => panic!("subscription event was not received"),
                Err(error) => panic!("subscription event receive failed: {error}"),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Pull receive + send regression tests
// ---------------------------------------------------------------------------

fn tcp_endpoint() -> String {
    "tcp://127.0.0.1:0".to_string()
}

fn write_framed_packet(stream: &mut std::net::TcpStream, body: &[u8]) {
    write_framed_packet_parts(stream, &[], body);
}

fn write_framed_packet_parts(stream: &mut std::net::TcpStream, header: &[u8], body: &[u8]) {
    let mut frame = Vec::with_capacity(6 + header.len() + body.len());
    frame.extend_from_slice(&(header.len() as u16).to_be_bytes());
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(header);
    frame.extend_from_slice(body);
    stream.write_all(&frame).unwrap();
    stream.flush().unwrap();
}

#[test]
fn stream_packet_output_resets_and_reuses_without_double_close() {
    let ctx = Context::new().unwrap();
    let endpoint = tcp_endpoint();
    let stream = ctx.create_stream_socket().unwrap();
    stream
        .stream_options()
        .set_recv_mode(StreamRecvMode::Packet)
        .unwrap();
    let monitor = SocketMonitor::open(&stream).unwrap();
    stream.bind(&endpoint).unwrap();
    let endpoint = stream.last_endpoint().unwrap();

    let mut raw = std::net::TcpStream::connect(endpoint.strip_prefix("tcp://").unwrap()).unwrap();
    loop {
        let event = monitor.recv().unwrap();
        if event.is_accepted() || event.is_connection_ready() {
            break;
        }
    }

    let mut packet = StreamPacket::empty();
    write_framed_packet_parts(&mut raw, b"long-header-from-first-packet", b"first-body");
    assert!(stream.recv_packet(&mut packet, RecvFlags::NONE).unwrap());
    assert_eq!(
        packet.header().unwrap().as_bytes(),
        b"long-header-from-first-packet"
    );
    assert_eq!(packet.body().unwrap().as_bytes(), b"first-body");

    assert!(
        !stream
            .recv_packet(&mut packet, RecvFlags::DONT_WAIT)
            .unwrap()
    );
    assert!(packet.is_empty());
    assert!(packet.header().is_none());
    assert!(packet.body().is_none());

    write_framed_packet_parts(&mut raw, b"h", b"second-body");
    assert!(stream.recv_packet(&mut packet, RecvFlags::NONE).unwrap());
    assert_eq!(packet.header().unwrap().as_bytes(), b"h");
    assert_eq!(packet.body().unwrap().as_bytes(), b"second-body");
    assert!(
        !stream
            .recv_packet(&mut packet, RecvFlags::DONT_WAIT)
            .unwrap()
    );
    assert!(packet.is_empty());

    ctx.shutdown().unwrap();
    assert!(
        stream
            .recv_packet(&mut packet, RecvFlags::DONT_WAIT)
            .is_err()
    );
    assert!(packet.is_empty());
    assert!(packet.header().is_none());
    assert!(packet.body().is_none());
    packet.close().unwrap();
}

#[test]
#[ignore = "requires the B-6 LD_PRELOAD initialization fault-injection shim"]
fn stream_packet_receive_propagates_message_init_failure() {
    const FAIL_MESSAGE_INIT: &str = "ZLINK_AUDIT_FAIL_MESSAGE_INIT";
    const MARKER_ENV: &str = "ZLINK_AUDIT_MARKER";

    let ctx = Context::new().unwrap();
    let endpoint = tcp_endpoint();
    let stream = ctx.create_stream_socket().unwrap();
    stream
        .stream_options()
        .set_recv_mode(StreamRecvMode::Packet)
        .unwrap();
    let monitor = SocketMonitor::open(&stream).unwrap();
    stream.bind(&endpoint).unwrap();
    let endpoint = stream.last_endpoint().unwrap();

    let mut raw = std::net::TcpStream::connect(endpoint.strip_prefix("tcp://").unwrap()).unwrap();
    loop {
        let event = monitor.recv().unwrap();
        if event.is_accepted() || event.is_connection_ready() {
            break;
        }
    }
    write_framed_packet(&mut raw, b"fault-injected-init");

    let mut packet = StreamPacket::empty();
    unsafe { std::env::set_var(FAIL_MESSAGE_INIT, "1") };
    let result = stream.recv_packet(&mut packet, RecvFlags::NONE);
    unsafe { std::env::remove_var(FAIL_MESSAGE_INIT) };
    let marker_path = std::env::var_os(MARKER_ENV).expect("fault-injection marker path");
    let marker = std::fs::read_to_string(marker_path).expect("fault-injection shim did not run");
    assert!(
        !marker.is_empty()
            && marker
                .lines()
                .all(|line| line == "message-init-failed-ENOMEM"),
        "unexpected fault-injection marker: {marker:?}"
    );

    let error = result.expect_err("message initialization failure must be returned");
    assert_eq!(error.code(), zlink::RecvResult::InternalError);
    assert_eq!(error.internal_errno(), libc::ENOMEM);
    assert!(packet.is_empty());
}

#[test]
fn stream_disconnect_rid_closes_accepted_client_and_returns_connect_not_found() {
    let ctx = Context::new().unwrap();
    let stream = ctx.create_stream_socket().unwrap();
    stream
        .stream_options()
        .set_recv_mode(StreamRecvMode::Packet)
        .unwrap();
    stream.bind(&tcp_endpoint()).unwrap();
    let endpoint = stream.last_endpoint().unwrap();

    let mut raw = std::net::TcpStream::connect(endpoint.strip_prefix("tcp://").unwrap()).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write_framed_packet(&mut raw, b"disconnect-peer");

    let mut packet = StreamPacket::empty();
    assert!(stream.recv_packet(&mut packet, RecvFlags::NONE).unwrap());
    let peer_rid = *packet.routing_id().expect("missing STREAM routing id");
    stream.disconnect_rid(&peer_rid).unwrap();

    let mut probe = [0u8; 1];
    assert_eq!(
        raw.read(&mut probe).unwrap(),
        0,
        "client did not observe EOF"
    );

    let error = stream
        .disconnect_rid(&peer_rid)
        .expect_err("a removed peer must return a connect error");
    assert_eq!(error.code(), ConnectResult::NotFound);
    assert_eq!(error.code() as i32, 605);
}

#[test]
fn stream_backpressure_retries_the_retained_packet_after_writable() {
    let ctx = Context::new().unwrap();
    let endpoint = tcp_endpoint();
    let stream = ctx.create_stream_socket().unwrap();
    stream
        .stream_options()
        .set_recv_mode(zlink::StreamRecvMode::Raw)
        .unwrap();

    const PAYLOAD_SIZE: usize = 4096;
    stream
        .common_options()
        .set_send_high_water_mark(10 * (PAYLOAD_SIZE as u64 + 64))
        .unwrap();
    stream
        .common_options()
        .set_receive_timeout(Some(RECEIVE_TIMEOUT))
        .unwrap();
    stream.bind(&endpoint).unwrap();
    let endpoint = stream.last_endpoint().unwrap();

    let address = endpoint.strip_prefix("tcp://").unwrap();
    let mut raw = std::net::TcpStream::connect(address).unwrap();
    raw.write_all(b"route").unwrap();

    let mut received = Received::empty();
    assert!(stream.recv(&mut received, RecvFlags::NONE).unwrap());
    let target = *received.routing_id().expect("missing STREAM routing id");
    let _completion_driver = test_support::CompletionPollerDriver::new(&stream);

    let payload = vec![0x73; PAYLOAD_SIZE];
    for _ in 0..4096 {
        let message = Message::try_from(payload.as_slice()).unwrap();
        let submission = stream.send(&target).message(message).submit().unwrap();
        let mut future = submission.admitted;
        match test_support::poll_once(&mut future) {
            Poll::Ready(result) => {
                result.unwrap();
            }
            Poll::Pending => {
                raw.set_nonblocking(true).unwrap();
                let deadline = Instant::now() + Duration::from_secs(5);
                let mut buffer = [0u8; 64 * 1024];
                loop {
                    match raw.read(&mut buffer) {
                        Ok(0) => panic!("STREAM peer closed while returning credit"),
                        Ok(_) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                        Err(error) => panic!("STREAM drain error: {error}"),
                    }
                    match test_support::poll_once(&mut future) {
                        Poll::Ready(result) => {
                            result.unwrap();
                            return;
                        }
                        Poll::Pending if Instant::now() < deadline => thread::yield_now(),
                        Poll::Pending => panic!("STREAM WRITABLE retry timed out"),
                    }
                }
            }
        }
    }

    panic!("STREAM send did not return a WRITABLE wait token");
}

#[test]
fn dealer_router_pull_receive_then_send() {
    let ctx = Context::new().unwrap();
    let endpoint = tcp_endpoint();

    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    let rid = RoutingId::from(b"dealer-cb-test");
    dealer.set_routing_id(&rid).unwrap();

    // Establish the connection before receiving so the router's internal
    // routing-id handshake has completed.
    let router_mon = SocketMonitor::open(&router).unwrap();
    let dealer_mon = SocketMonitor::open(&dealer).unwrap();
    router.bind(&endpoint).unwrap();
    let endpoint = router.last_endpoint().unwrap();
    dealer.connect(&endpoint).unwrap();
    router_mon.recv().unwrap();
    dealer_mon.recv().unwrap();
    drop(router_mon);
    drop(dealer_mon);
    let _dealer_completion_driver = test_support::CompletionPollerDriver::new(&dealer);
    let _router_completion_driver = test_support::CompletionPollerDriver::new(&router);

    // Dealer sends request.
    await_send(
        dealer
            .send()
            .message(Message::try_from(b"request-42").unwrap())
            .submit(),
    )
    .unwrap();

    let mut received = Received::empty();
    router.recv(&mut received, RecvFlags::NONE).unwrap();
    assert_eq!(received.parts()[0].as_bytes(), b"request-42");
    let reply = Message::try_from(b"reply-42").unwrap();
    await_send(
        router
            .send(received.routing_id().expect("missing routing id"))
            .message(reply)
            .submit(),
    )
    .unwrap();

    // Dealer receives the reply sent from the router handle.
    dealer
        .common_options()
        .set_receive_timeout(Some(RECEIVE_TIMEOUT))
        .unwrap();
    let mut response = Received::empty();
    dealer.recv(&mut response, RecvFlags::NONE).unwrap();
    assert_eq!(response.parts()[0].as_bytes(), b"reply-42");
}

#[test]
fn pair_pull_receive_then_send() {
    let ctx = Context::new().unwrap();
    let endpoint = tcp_endpoint();

    let server = ctx.create_pair_socket().unwrap();
    let client = ctx.create_pair_socket().unwrap();

    let server_mon = SocketMonitor::open(&server).unwrap();
    let client_mon = SocketMonitor::open(&client).unwrap();
    server.bind(&endpoint).unwrap();
    let endpoint = server.last_endpoint().unwrap();
    client.connect(&endpoint).unwrap();
    server_mon.recv().unwrap();
    client_mon.recv().unwrap();
    drop(server_mon);
    drop(client_mon);
    let _client_completion_driver = test_support::CompletionPollerDriver::new(&client);
    let _server_completion_driver = test_support::CompletionPollerDriver::new(&server);

    // Client sends and receives.
    await_send(
        client
            .send()
            .message(Message::try_from(b"ping-pair").unwrap())
            .submit(),
    )
    .unwrap();
    let mut received = Received::empty();
    server.recv(&mut received, RecvFlags::NONE).unwrap();
    assert_eq!(received.parts()[0].as_bytes(), b"ping-pair");
    let reply = Message::try_from(b"pong-pair").unwrap();
    await_send(server.send().message(reply).submit()).unwrap();
    client
        .common_options()
        .set_receive_timeout(Some(RECEIVE_TIMEOUT))
        .unwrap();
    let mut response = Received::empty();
    client.recv(&mut response, RecvFlags::NONE).unwrap();
    assert_eq!(response.parts()[0].as_bytes(), b"pong-pair");
}
