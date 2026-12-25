//! Contract tests – verify FFI/native call mapping, type conversions,
//! and resource lifecycle.

mod test_support;

use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::{Arc, Barrier};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

use zlink::{
    Context, DealerSocket, Message, POLLCOMPLETION, POLLIN, Poller, Received, RecvFlags,
    RouterSocket, RoutingId, SubmitResult, ZlinkError, has, version,
};

fn packaged_core_version() -> (i32, i32, i32) {
    let header = std::fs::read_to_string(format!("{}/include/zlink.h", env!("CARGO_MANIFEST_DIR")))
        .expect("packaged Core header must be readable");
    let component = |name: &str| -> i32 {
        header
            .lines()
            .find_map(|line| line.strip_prefix(&format!("#define ZLINK_VERSION_{name} ")))
            .expect("packaged Core header must define its version")
            .parse()
            .expect("packaged Core version component must be numeric")
    };
    (component("MAJOR"), component("MINOR"), component("PATCH"))
}

// ---------------------------------------------------------------------------
// Context lifecycle
// ---------------------------------------------------------------------------

#[test]
fn direct_common_header_version_matches_packaged_core() {
    // MinGW has no `cc`.
    let compiler = if cfg!(windows) { "gcc" } else { "cc" };
    let mut child = Command::new(compiler)
        .args([
            "-E",
            &format!("-I{}/include", env!("CARGO_MANIFEST_DIR")),
            "-x",
            "c",
            "-",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to start C preprocessor");

    child
        .stdin
        .as_mut()
        .expect("preprocessor stdin should be available")
        .write_all(b"#include <zlink/common.h>\nZLINK_VERSION_PATCH\n")
        .expect("failed to write preprocessor input");

    let output = child
        .wait_with_output()
        .expect("failed to wait for C preprocessor");
    assert!(
        output.status.success(),
        "preprocess zlink/common.h failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let version_patch = stdout
        .lines()
        .rev()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("");
    assert_eq!(version_patch, packaged_core_version().2.to_string());
}

#[test]
fn context_create_and_drop() {
    let ctx = Context::new().unwrap();
    // Context should create successfully and drop without leak
    drop(ctx);
}

#[test]
fn context_typed_options() {
    let ctx = Context::new().unwrap();
    let _options = ctx.options();
}

// ---------------------------------------------------------------------------
// Socket lifecycle
// ---------------------------------------------------------------------------

#[test]
fn socket_create_and_drop() {
    let ctx = Context::new().unwrap();
    let sock = ctx.create_pair_socket().unwrap();
    drop(sock);
    // Socket close should complete without native leak
}

#[test]
fn socket_bind_connect_lifecycle() {
    let ctx = Context::new().unwrap();
    let server = ctx.create_pair_socket().unwrap();
    server.bind("inproc://contract-lifecycle").unwrap();

    let client = ctx.create_pair_socket().unwrap();
    client.connect("inproc://contract-lifecycle").unwrap();

    drop(client);
    drop(server);
    drop(ctx);
}

// ---------------------------------------------------------------------------
// Message lifecycle
// ---------------------------------------------------------------------------

#[test]
fn message_create_empty() {
    let msg = Message::new().unwrap();
    assert!(msg.is_empty());
    assert_eq!(msg.size(), 0);
}

#[test]
fn message_try_from_bytes() {
    let data = b"contract-test-payload";
    let msg = Message::try_from(data).unwrap();
    assert_eq!(msg.as_bytes(), data);
    assert_eq!(msg.to_vec(), data);
    assert_eq!(msg.size(), data.len());
}

#[test]
fn message_try_from_string() {
    let msg = Message::try_from("contract-text").unwrap();
    assert_eq!(msg.as_bytes(), b"contract-text");
    assert_eq!(msg.as_str().unwrap(), "contract-text");
}

#[test]
fn message_with_size() {
    let msg = Message::with_size(128).unwrap();
    assert_eq!(msg.size(), 128);
}

#[test]
fn message_allocate_writable_payload() {
    let mut msg = Message::allocate(3).unwrap();
    msg.data_mut().copy_from_slice(&[0x01, 0x02, 0x03]);
    assert_eq!(msg.as_bytes(), &[0x01, 0x02, 0x03]);
}

#[test]
fn message_as_str() {
    let msg = Message::try_from(b"hello").unwrap();
    assert_eq!(msg.as_str().unwrap(), "hello");
}

#[test]
fn message_copy_helpers_copy_payload() {
    let msg = Message::try_from(b"copy-payload").unwrap();
    let copy = msg.try_clone().unwrap();
    assert_eq!(copy.as_bytes(), msg.as_bytes());

    let mut destination = [0u8; 12];
    let written = msg.copy_to(&mut destination).unwrap();
    assert_eq!(written, 12);
    assert_eq!(&destination, b"copy-payload");

    let mut too_small = [0u8; 11];
    assert!(msg.copy_to(&mut too_small).is_err());
}

#[test]
fn message_drop_calls_close() {
    // Create and drop many messages to verify no native leak
    for _ in 0..1000 {
        let msg = Message::try_from(b"drop-test").unwrap();
        drop(msg);
    }
}

// ---------------------------------------------------------------------------
// RoutingId managed ↔ native conversion
// ---------------------------------------------------------------------------

#[test]
fn routing_id_roundtrip() {
    let rid = RoutingId::from(b"peer-42");
    assert_eq!(rid.as_bytes(), b"peer-42");
    assert_eq!(rid.size(), 7);
}

#[test]
fn routing_id_max_length() {
    let data = vec![0xABu8; 255];
    let rid = RoutingId::from(data.as_slice());
    assert_eq!(rid.size(), 255);
}

// ---------------------------------------------------------------------------
// Version / capability native mapping
// ---------------------------------------------------------------------------

#[test]
fn version_returns_valid_triple() {
    let (major, minor, patch) = version();
    let header = if option_env!("ZLINK_CORE_SOURCE") == Some("local") {
        std::path::PathBuf::from(option_env!("ZLINK_CORE_INCLUDE_DIR").unwrap()).join("zlink.h")
    } else {
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("include/zlink.h")
    };
    let selected = std::fs::read_to_string(header).unwrap();
    let component = |name: &str| -> i32 {
        selected
            .lines()
            .find_map(|line| line.strip_prefix(&format!("#define ZLINK_VERSION_{name} ")))
            .unwrap()
            .parse()
            .unwrap()
    };
    let expected = (component("MAJOR"), component("MINOR"), component("PATCH"));
    assert_eq!((major, minor, patch), expected);
}

#[test]
fn has_capability_check() {
    // "tcp" should always be supported
    // Just verify the function doesn't crash
    let _ = has("tcp");
}

#[test]
fn strerror_returns_native_error_text() {
    let message = zlink::strerror(libc::EINVAL);
    assert!(!message.is_empty());
}

// ---------------------------------------------------------------------------
// Error path: native handle creation failure
// ---------------------------------------------------------------------------

#[test]
fn all_socket_types_create_successfully() {
    let ctx = Context::new().unwrap();
    let _ = ctx.create_pair_socket().unwrap();
    let _ = ctx.create_pub_socket().unwrap();
    let _ = ctx.create_sub_socket().unwrap();
    let _ = ctx.create_dealer_socket().unwrap();
    let _ = ctx.create_router_socket().unwrap();
    let _ = ctx.create_xpub_socket().unwrap();
    let _ = ctx.create_xsub_socket().unwrap();
    let _ = ctx.create_stream_socket().unwrap();
}

#[test]
fn request_reply_surface_exists() {
    let _dealer_request = DealerSocket::request;
    let _router_request = RouterSocket::request;
    let _router_reply =
        |socket: &RouterSocket, rid: &RoutingId, token: zlink::ReplyToken, msg: Message| {
            socket.reply(rid, token).message(msg).submit()
        };
}

#[test]
fn concurrent_multipart_publish_submits_whole_records_and_releases_parts() {
    const WORKERS: usize = 8;
    const PER_WORKER: usize = 500;

    let ctx = Context::new().unwrap();
    let publisher = ctx.create_pub_socket().unwrap();

    let mut work = (0..WORKERS).map(|_| Vec::new()).collect::<Vec<_>>();
    for (worker, worker_records) in work.iter_mut().enumerate() {
        for index in 0..PER_WORKER {
            let first_bytes = format!("record-{worker}-{index:03}-a").into_bytes();
            let second_bytes = format!("record-{worker}-{index:03}-b").into_bytes();
            let first = Message::try_from(first_bytes.as_slice()).unwrap();
            let second = Message::try_from(second_bytes.as_slice()).unwrap();
            let first_owner = first.try_clone().unwrap();
            let second_owner = second.try_clone().unwrap();
            let publish = publisher.publish("contract").message(first).message(second);
            worker_records.push((
                publish,
                first_owner,
                second_owner,
                first_bytes,
                second_bytes,
            ));
        }
    }

    let start = Arc::new(Barrier::new(WORKERS));
    let handles = work
        .into_iter()
        .map(|requests| {
            let start = Arc::clone(&start);
            thread::spawn(move || {
                let mut accepted = 0usize;
                start.wait();
                for (publish, first, second, first_bytes, second_bytes) in requests {
                    match publish.submit() {
                        Ok(()) => {
                            assert_eq!(first.as_bytes(), first_bytes);
                            assert_eq!(second.as_bytes(), second_bytes);
                            assert_eq!(first.ref_count(), 1);
                            assert_eq!(second.ref_count(), 1);
                            accepted += 1;
                        }
                        Err(error) => panic!("unexpected concurrent publish error: {error}"),
                    }
                }
                accepted
            })
        })
        .collect::<Vec<_>>();

    let accepted = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .sum::<usize>();
    assert_eq!(accepted, WORKERS * PER_WORKER);
    eprintln!(
        "concurrent whole-record publishes: attempts={} accepted={accepted}",
        WORKERS * PER_WORKER
    );
}

#[test]
fn poller_modify_transfers_completion_ownership() {
    let ctx = Context::new().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    let poller = Poller::new().unwrap();

    poller.add_socket(&dealer, POLLCOMPLETION, 1).unwrap();
    poller.modify_socket(&dealer, POLLIN).unwrap();
    poller.remove_socket(&dealer).unwrap();

    poller.add_socket(&dealer, POLLIN, 2).unwrap();
    poller
        .modify_socket(&dealer, POLLIN | POLLCOMPLETION)
        .unwrap();
}

#[test]
fn completion_waker_can_modify_its_public_poller() {
    if std::env::var_os("ZLINK_RUST_POLLER_WAKE_CHILD").is_none() {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "completion_waker_can_modify_its_public_poller"])
            .env("ZLINK_RUST_POLLER_WAKE_CHILD", "1")
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(status.success(), "reentrant poller child failed: {status}");
                return;
            }
            if std::time::Instant::now() >= deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("completion Waker blocked while modifying its poller");
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    struct ModifyOnWake {
        poller: usize,
        socket: usize,
    }
    impl Wake for ModifyOnWake {
        fn wake(self: Arc<Self>) {
            // The child calls wait and wake on this thread; both addresses stay
            // valid until wait returns. Poller is Send but intentionally !Sync.
            let poller = unsafe { &*(self.poller as *const Poller) };
            let socket = unsafe { &*(self.socket as *const DealerSocket) };
            poller.modify_socket(socket, POLLIN).unwrap();
        }
    }

    let ctx = Context::new().unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    router.bind("inproc://rust-reentrant-completion").unwrap();
    dealer
        .connect("inproc://rust-reentrant-completion")
        .unwrap();
    let poller = Poller::new().unwrap();
    poller.add_socket(&dealer, POLLCOMPLETION, 1).unwrap();
    let request = dealer
        .request()
        .message(Message::try_from(b"request").unwrap())
        .timeout(Duration::from_secs(5))
        .submit()
        .unwrap();
    test_support::block_on(request.admitted).unwrap();
    let mut reply = request.reply;
    let waker = Waker::from(Arc::new(ModifyOnWake {
        poller: (&poller as *const Poller) as usize,
        socket: (&dealer as *const DealerSocket) as usize,
    }));
    let mut task = TaskContext::from_waker(&waker);
    assert!(reply.as_mut().poll(&mut task).is_pending());
    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    received
        .reply()
        .message(Message::try_from(b"reply").unwrap())
        .submit()
        .unwrap();
    let mut events = [zlink::PollEvent::default()];
    poller.wait(&mut events, 5_000).unwrap();
    match reply.as_mut().poll(&mut task) {
        Poll::Ready(Ok(parts)) => assert_eq!(parts[0].as_bytes(), b"reply"),
        _ => panic!("expected completed reply"),
    }
}

#[test]
fn poller_wait_with_no_event_capacity_reports_core_config_error() {
    let poller = Poller::new().unwrap();
    let error = poller.wait(&mut [], 0).unwrap_err();
    match error {
        ZlinkError::Config(config) => {
            assert_eq!(config.code(), zlink::ConfigResult::InvalidArgument);
            assert_eq!(config.internal_errno(), libc::EINVAL);
        }
        other => panic!("expected Core configuration error, got {other:?}"),
    }
}

#[test]
fn ownerless_async_send_rejects_before_core_submission() {
    let ctx = Context::new().unwrap();
    let receiver = ctx.create_pair_socket().unwrap();
    let sender = ctx.create_pair_socket().unwrap();
    receiver.bind("inproc://rust-ownerless-send").unwrap();
    sender.connect("inproc://rust-ownerless-send").unwrap();

    let error = match sender
        .send()
        .message(Message::try_from(b"must-not-submit").unwrap())
        .submit()
    {
        Err(error) => error,
        Ok(_) => panic!("ownerless async SEND was accepted"),
    };
    assert_eq!(error.code(), SubmitResult::InvalidState);
    let mut received = Received::empty();
    assert!(!receiver.recv(&mut received, RecvFlags::DONT_WAIT).unwrap());
}

#[test]
fn ownerless_async_request_fails_fast_and_reacquires_through_public_poller() {
    let ctx = Context::new().unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    router.bind("inproc://rust-ownerless-request").unwrap();
    dealer.connect("inproc://rust-ownerless-request").unwrap();
    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());

    let submit_ownerless = || {
        dealer
            .request()
            .message(Message::try_from(b"must-not-submit").unwrap())
            .timeout(Duration::from_secs(2))
            .submit()
    };
    let error = match submit_ownerless() {
        Err(ZlinkError::Submit(error)) => error,
        Err(error) => panic!("expected submit error, got {error}"),
        Ok(_) => panic!("ownerless async request was accepted"),
    };
    assert_eq!(error.code(), SubmitResult::InvalidState);
    assert!(!router.recv(&mut received, RecvFlags::DONT_WAIT).unwrap());

    let poller = Poller::new().unwrap();
    poller.add_socket(&dealer, POLLCOMPLETION, 23).unwrap();
    let request = dealer
        .request()
        .message(Message::try_from(b"owned-request").unwrap())
        .timeout(Duration::from_secs(2))
        .submit()
        .unwrap();
    test_support::block_on(request.admitted).unwrap();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    received
        .reply()
        .message(Message::try_from(b"owned-reply").unwrap())
        .submit()
        .unwrap();
    let mut events = [zlink::PollEvent::default()];
    assert_eq!(poller.wait(&mut events, 5_000).unwrap(), 1);
    assert_eq!(events[0].slot, 23);
    assert_eq!(
        test_support::block_on(request.reply).unwrap()[0].as_bytes(),
        b"owned-reply"
    );

    poller.modify_socket(&dealer, POLLIN).unwrap();
    let error = match submit_ownerless() {
        Err(ZlinkError::Submit(error)) => error,
        Err(error) => panic!("expected submit error, got {error}"),
        Ok(_) => panic!("request was accepted after completion owner release"),
    };
    assert_eq!(error.code(), SubmitResult::InvalidState);
    assert!(!router.recv(&mut received, RecvFlags::DONT_WAIT).unwrap());
}

#[test]
fn completion_owner_source_has_no_background_reactor() {
    let source = include_str!("../src/runtime/messaging/completion_owner.rs");
    for forbidden in [
        "std::thread::spawn",
        "runtime_loop",
        "runtime_poller",
        "runtime_thread",
        "REACTOR_WAIT_MS",
    ] {
        assert!(
            !source.contains(forbidden),
            "completion owner contains forbidden background path: {forbidden}"
        );
    }
}

#[test]
fn pollcompletion_reports_only_after_request_future_is_settled() {
    let ctx = Context::new().unwrap();
    let router = ctx.create_router_socket().unwrap();
    router
        .bind("inproc://rust-public-completion-owner")
        .unwrap();
    let (dealer, completion_driver, result, mut future, request) =
        test_support::request_until_received(
            &ctx,
            &router,
            "inproc://rust-public-completion-owner",
            b"poller-request",
            Duration::from_secs(2),
        );
    assert_eq!(result, SubmitResult::Ok);
    drop(completion_driver);

    let poller = Poller::new().unwrap();
    poller.add_socket(&dealer, POLLCOMPLETION, 17).unwrap();
    assert!(test_support::poll_once(&mut future).is_pending());
    request
        .reply()
        .message(Message::try_from(b"poller-reply").unwrap())
        .submit()
        .unwrap();
    let mut events = [zlink::PollEvent::default()];
    assert_eq!(poller.wait(&mut events, 5_000).unwrap(), 1);
    assert_eq!(events[0].slot, 17);
    assert_ne!(events[0].revents & POLLCOMPLETION, 0);
    let reply = test_support::block_on(future).unwrap();
    assert_eq!(reply[0].as_bytes(), b"poller-reply");

    poller.modify_socket(&dealer, POLLIN).unwrap();
    poller.modify_socket(&dealer, POLLCOMPLETION).unwrap();
    poller.remove_socket(&dealer).unwrap();
}

#[test]
fn submit_result_immediate_admission_exposes_completed_stage_and_reply() {
    let ctx = Context::new().unwrap();
    ctx.options().set_auto_hwm_enabled(false).unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    router.bind("inproc://rust-submit-result-ok").unwrap();
    dealer.connect("inproc://rust-submit-result-ok").unwrap();

    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());

    let _completion_driver = test_support::CompletionPollerDriver::new(&dealer);
    let send = dealer
        .send()
        .message(Message::try_from(b"send-ok").unwrap())
        .submit()
        .unwrap();
    assert_eq!(send.result, SubmitResult::Ok);
    let mut admitted = send.admitted;
    assert_eq!(test_support::poll_once(&mut admitted), Poll::Ready(Ok(())));
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts()[0].as_bytes(), b"send-ok");
    let request = dealer
        .request()
        .message(Message::try_from(b"request-ok").unwrap())
        .timeout(Duration::from_secs(2))
        .submit()
        .unwrap();
    assert_eq!(request.result, SubmitResult::Ok);
    let mut admitted = request.admitted;
    assert_eq!(test_support::poll_once(&mut admitted), Poll::Ready(Ok(())));
    let mut reply = request.reply;
    assert!(test_support::poll_once(&mut reply).is_pending());

    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    received
        .reply()
        .message(Message::try_from(b"reply-ok").unwrap())
        .submit()
        .unwrap();
    let parts = test_support::block_on(reply).unwrap();
    assert_eq!(parts[0].as_bytes(), b"reply-ok");
}

#[test]
fn submit_result_backpressure_admits_after_writable_then_completes_reply() {
    const RECORD_HWM: u64 = 65_536 + 64;

    let ctx = Context::new().unwrap();
    ctx.options().set_auto_hwm_enabled(false).unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    dealer
        .common_options()
        .set_send_high_water_mark(RECORD_HWM)
        .unwrap();
    router
        .common_options()
        .set_receive_high_water_mark(RECORD_HWM)
        .unwrap();
    router
        .common_options()
        .set_receive_timeout(Some(Duration::from_millis(5000)))
        .unwrap();
    router
        .bind("inproc://rust-submit-result-backpressured")
        .unwrap();
    dealer
        .connect("inproc://rust-submit-result-backpressured")
        .unwrap();

    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());

    let poller = Poller::new().unwrap();
    poller.add_socket(&dealer, POLLCOMPLETION, 29).unwrap();
    let mut events = [zlink::PollEvent::default()];

    let first = dealer
        .request()
        .message(Message::try_from(vec![b'a'; 65_536].as_slice()).unwrap())
        .timeout(Duration::from_secs(5))
        .submit()
        .unwrap();
    assert_eq!(first.result, SubmitResult::Ok);
    assert!(test_support::block_on(first.admitted).is_ok());

    let second = dealer
        .request()
        .message(Message::try_from(vec![b'b'; 65_536].as_slice()).unwrap())
        .timeout(Duration::from_secs(5))
        .submit()
        .unwrap();
    assert_eq!(second.result, SubmitResult::Backpressured);
    let mut second_admitted = second.admitted;
    assert!(test_support::poll_once(&mut second_admitted).is_pending());

    assert_eq!(poller.wait(&mut events, 0).unwrap(), 0);

    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts()[0].as_bytes()[0], b'a');
    received
        .reply()
        .message(Message::try_from(b"first-reply").unwrap())
        .submit()
        .unwrap();

    loop {
        match test_support::poll_once(&mut second_admitted) {
            Poll::Ready(result) => {
                result.unwrap();
                break;
            }
            Poll::Pending => {
                assert_eq!(poller.wait(&mut events, 5_000).unwrap(), 1);
                assert_eq!(events[0].slot, 29);
                assert_ne!(events[0].revents & POLLCOMPLETION, 0);
            }
        }
    }

    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts()[0].as_bytes()[0], b'b');
    received
        .reply()
        .message(Message::try_from(b"second-reply").unwrap())
        .submit()
        .unwrap();

    let mut first_reply = first.reply;
    let first_reply = loop {
        match test_support::poll_once(&mut first_reply) {
            Poll::Ready(result) => break result.unwrap(),
            Poll::Pending => {
                assert_eq!(poller.wait(&mut events, 5_000).unwrap(), 1);
            }
        }
    };
    let mut second_reply = second.reply;
    let second_reply = loop {
        match test_support::poll_once(&mut second_reply) {
            Poll::Ready(result) => break result.unwrap(),
            Poll::Pending => {
                assert_eq!(poller.wait(&mut events, 5_000).unwrap(), 1);
            }
        }
    };
    assert_eq!(first_reply[0].as_bytes(), b"first-reply");
    assert_eq!(second_reply[0].as_bytes(), b"second-reply");
}

#[test]
fn ordinary_router_message_has_no_reply_token() {
    let ctx = Context::new().unwrap();
    let router_socket = ctx.create_router_socket().unwrap();
    let dealer_socket = ctx.create_dealer_socket().unwrap();
    router_socket
        .bind("inproc://rust-request-reply-data")
        .unwrap();
    dealer_socket
        .connect("inproc://rust-request-reply-data")
        .unwrap();

    let _completion_driver = test_support::CompletionPollerDriver::new(&dealer_socket);
    let submission = dealer_socket
        .send()
        .message(Message::try_from(b"plain-data").unwrap())
        .submit()
        .unwrap();
    test_support::block_on(submission.admitted).unwrap();

    let mut received = Received::empty();
    router_socket.recv(&mut received, RecvFlags::NONE).unwrap();
    let reply_token = received.reply_token();
    assert_eq!(
        received.single_part_or_throw().unwrap().as_bytes(),
        b"plain-data"
    );
    assert_eq!(reply_token, None);
}

#[test]
fn reply_token_rejects_a_different_router_owner_before_native_submit() {
    let ctx = Context::new().unwrap();
    let router = ctx.create_router_socket().unwrap();
    let other_router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    router.bind("inproc://rust-reply-token-owner").unwrap();
    dealer.connect("inproc://rust-reply-token-owner").unwrap();
    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut ready = Received::empty();
    assert!(router.recv(&mut ready, RecvFlags::NONE).unwrap());

    let responder = std::thread::spawn(move || {
        let mut request = Received::empty();
        assert!(router.recv(&mut request, RecvFlags::NONE).unwrap());
        let rid = *request.routing_id().expect("request routing id");
        let token = request.reply_token().expect("request reply token");
        assert_eq!(token, token.clone());
        assert_eq!(format!("{token:?}"), "ReplyToken");

        let error = other_router
            .reply(&rid, token.clone())
            .message(Message::try_from(b"wrong-owner").unwrap())
            .submit()
            .unwrap_err();
        assert_eq!(error.code(), SubmitResult::InvalidArgument);

        request
            .reply()
            .message(Message::try_from(b"right-owner").unwrap())
            .submit()
            .unwrap();
        (router, other_router)
    });

    let reply = dealer
        .request()
        .message(Message::try_from(b"request").unwrap())
        .timeout(std::time::Duration::from_secs(2))
        .submit_sync()
        .unwrap();
    assert_eq!(reply[0].as_bytes(), b"right-owner");
    drop(responder.join().unwrap());
}

#[test]
fn reply_token_from_closed_router_is_rejected_by_recreated_router() {
    let ctx = Context::new().unwrap();
    let original_router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    original_router
        .bind("inproc://rust-stale-reply-token-owner")
        .unwrap();
    dealer
        .connect("inproc://rust-stale-reply-token-owner")
        .unwrap();
    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut ready = Received::empty();
    assert!(original_router.recv(&mut ready, RecvFlags::NONE).unwrap());

    let responder = std::thread::spawn(move || {
        let mut request = Received::empty();
        assert!(original_router.recv(&mut request, RecvFlags::NONE).unwrap());
        let rid = *request.routing_id().expect("request routing id");
        let token = request.reply_token().expect("request reply token");
        request
            .reply()
            .message(Message::try_from(b"original-owner").unwrap())
            .submit()
            .unwrap();
        (rid, token, original_router)
    });

    let reply = dealer
        .request()
        .message(Message::try_from(b"request-before-recreate").unwrap())
        .timeout(std::time::Duration::from_secs(2))
        .submit_sync()
        .unwrap();
    assert_eq!(reply[0].as_bytes(), b"original-owner");
    let (rid, stale_token, mut original_router) = responder.join().unwrap();
    original_router.close().unwrap();

    let recreated_router = ctx.create_router_socket().unwrap();
    let error = recreated_router
        .reply(&rid, stale_token)
        .message(Message::try_from(b"must-not-reach-native").unwrap())
        .submit()
        .unwrap_err();
    assert_eq!(error.code(), SubmitResult::InvalidArgument);
}
