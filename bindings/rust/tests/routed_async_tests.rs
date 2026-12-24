//! WRITABLE retry contracts for asynchronous SEND and Core completion
//! contracts for REQUEST.
//!
//! `submit()` retains the logical SEND or REQUEST packet across DONTWAIT
//! backpressure and retries it only after the matching WRITABLE token is
//! pulled. After REQUEST admission, reply and deadline completion remain
//! Core-owned.

mod test_support;

use std::sync::mpsc;
use std::task::Poll;
use std::thread;
use std::time::Duration;

use zlink::{
    ConnectError, ConnectResult, Context, Message, POLLCOMPLETION, POLLIN, POLLOUT, PollEvent,
    Poller, Received, RecvFlags, RequestResult, RoutingId, SocketMonitor, SubmitResult, ZlinkError,
};

const RECORD_HWM: u64 = 65_536 + 64;
const SOCKET_TIMEOUT: Duration = Duration::from_millis(5_000);
const SHORT_SOCKET_TIMEOUT: Duration = Duration::from_millis(2_000);
const WAKE_TEST_RECEIVE_TIMEOUT: Duration = Duration::from_millis(3_000);

fn large_filler(byte: u8) -> Message {
    Message::try_from(vec![byte; 65_536].as_slice()).expect("filler message")
}

/// Fills the outbound lane until at least one binding-owned SEND is waiting on
/// a Core WRITABLE token, and returns those still-pending futures.
type PendingSend =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), zlink::SubmitError>> + Send>>;
type PendingRequest =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<Message>, ZlinkError>> + Send>>;

fn send_stage(submission: Result<zlink::SendSubmission, zlink::SubmitError>) -> PendingSend {
    match submission {
        Ok(submission) => submission.admitted,
        Err(error) => Box::pin(std::future::ready(Err(error))),
    }
}

fn request_stage(submission: Result<zlink::RequestSubmission, ZlinkError>) -> PendingRequest {
    Box::pin(async move {
        let submission = submission?;
        submission.admitted.await?;
        submission.reply.await
    })
}

fn saturate(mut submit: impl FnMut() -> PendingSend) -> Vec<PendingSend> {
    let mut pending = Vec::new();
    for _ in 0..24 {
        let mut future = submit();
        match test_support::poll_once(&mut future) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(_)) => break,
            Poll::Pending => pending.push(future),
        }
    }
    pending
}

#[test]
fn inline_admission_resolves_the_future_on_its_first_poll() {
    let ctx = Context::new().unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    router.bind("inproc://rust-send-complete-inline").unwrap();
    test_support::connect_dealer_router_and_confirm(&router, &dealer, || {
        dealer
            .connect("inproc://rust-send-complete-inline")
            .unwrap()
    });
    let _completion_driver = test_support::CompletionPollerDriver::new(&dealer);

    let mut future = send_stage(
        dealer
            .send()
            .message(Message::try_from(b"inline-header").unwrap())
            .message(Message::try_from(b"inline-body").unwrap())
            .submit(),
    );
    assert_eq!(
        test_support::poll_once(&mut future),
        Poll::Ready(Ok(())),
        "an immediately admitted record must complete inside the first poll"
    );

    router
        .common_options()
        .set_receive_timeout(Some(SHORT_SOCKET_TIMEOUT))
        .unwrap();
    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts().len(), 2);
    assert_eq!(received.parts()[0].as_bytes(), b"inline-header");
    assert_eq!(received.parts()[1].as_bytes(), b"inline-body");
}

#[test]
fn ownerless_send_rejects_before_core_submission() {
    let ctx = Context::new().unwrap();
    ctx.options().set_auto_hwm_enabled(false).unwrap();
    let receiver = ctx.create_pair_socket().unwrap();
    let sender = ctx.create_pair_socket().unwrap();
    sender
        .common_options()
        .set_send_high_water_mark(RECORD_HWM)
        .unwrap();
    receiver
        .common_options()
        .set_receive_high_water_mark(RECORD_HWM)
        .unwrap();
    receiver.bind("inproc://rust-ownerless-send").unwrap();
    sender.connect("inproc://rust-ownerless-send").unwrap();
    sender
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut received = Received::empty();
    assert!(receiver.recv(&mut received, RecvFlags::NONE).unwrap());

    let error = match sender.send().message(large_filler(b'o')).submit() {
        Ok(_) => panic!("ownerless SEND reached Core"),
        Err(error) => error,
    };
    assert_eq!(error.code(), SubmitResult::InvalidState);
    assert!(!receiver.recv(&mut received, RecvFlags::DONT_WAIT).unwrap());
}

#[test]
fn public_poller_drains_writable_and_retries_the_same_packet() {
    let ctx = Context::new().unwrap();
    ctx.options().set_auto_hwm_enabled(false).unwrap();
    let receiver = ctx.create_pair_socket().unwrap();
    let sender = ctx.create_pair_socket().unwrap();
    sender
        .common_options()
        .set_send_high_water_mark(512)
        .unwrap();
    receiver
        .common_options()
        .set_receive_high_water_mark(512)
        .unwrap();
    sender.common_options().set_immediate(true).unwrap();
    sender
        .common_options()
        .set_send_timeout(Some(SOCKET_TIMEOUT))
        .unwrap();
    receiver
        .common_options()
        .set_receive_timeout(Some(SOCKET_TIMEOUT))
        .unwrap();
    receiver
        .bind("inproc://rust-writable-public-poller")
        .unwrap();
    sender
        .connect("inproc://rust-writable-public-poller")
        .unwrap();

    // A blocking round trip is the connection barrier; this test uses no
    // sleep, helper thread, or timer.
    sender
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut handshake = Received::empty();
    assert!(receiver.recv(&mut handshake, RecvFlags::NONE).unwrap());
    assert_eq!(
        handshake.single_part_or_throw().unwrap().as_bytes(),
        b"ready"
    );

    let poller = Poller::new().unwrap();
    poller
        .add_socket(&sender, POLLOUT | POLLCOMPLETION, 41)
        .unwrap();
    let mut events = [PollEvent::default()];

    let mut admitted = Vec::new();
    let mut waiting = None;
    for index in 0..512usize {
        let header = format!("{index:04}").into_bytes();
        let mut body = vec![b'x'; 64];
        body[..header.len()].copy_from_slice(&header);
        let mut future = send_stage(
            sender
                .send()
                .message(Message::try_from(header.as_slice()).unwrap())
                .message(Message::try_from(body.as_slice()).unwrap())
                .submit(),
        );
        match test_support::poll_once(&mut future) {
            Poll::Ready(Ok(())) => admitted.push((header, body)),
            Poll::Ready(Err(error)) => panic!("unexpected SEND failure: {error}"),
            Poll::Pending => {
                waiting = Some((header, body, future));
                break;
            }
        }
    }
    assert!(
        !admitted.is_empty(),
        "HWM admitted no packet before refusal"
    );
    let (waiting_header, waiting_body, mut waiting) = waiting.expect("HWM produced no wait token");

    assert_eq!(poller.wait(&mut events, 0).unwrap(), 0);

    let mut received = Received::empty();
    for (expected_header, expected_body) in &admitted {
        assert!(receiver.recv(&mut received, RecvFlags::NONE).unwrap());
        assert_eq!(received.parts().len(), 2);
        assert_eq!(received.parts()[0].as_bytes(), expected_header);
        assert_eq!(received.parts()[1].as_bytes(), expected_body);
    }
    assert!(!receiver.recv(&mut received, RecvFlags::DONT_WAIT).unwrap());

    assert_eq!(poller.wait(&mut events, 5_000).unwrap(), 1);
    assert_eq!(events[0].slot, 41);
    assert_ne!(events[0].revents & POLLOUT, 0);

    // Poller::wait pulled the matching WRITABLE record. The next Future poll
    // retries the retained packet once; successful admission has ID zero and
    // no SEND completion.
    assert_eq!(test_support::poll_once(&mut waiting), Poll::Ready(Ok(())));
    assert!(receiver.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts().len(), 2);
    assert_eq!(received.parts()[0].as_bytes(), waiting_header);
    assert_eq!(received.parts()[1].as_bytes(), waiting_body);
    assert!(!receiver.recv(&mut received, RecvFlags::DONT_WAIT).unwrap());
}

#[test]
fn request_completion_reservation_exhaustion_preserves_tokenless_backpressure() {
    const COMPLETION_SLOTS: usize = 65_536;
    let ctx = Context::new().unwrap();
    let mut dealer = ctx.create_dealer_socket().unwrap();
    dealer
        .connect("inproc://rust-request-completion-reservation-exhaustion")
        .unwrap();
    let poller = Poller::new().unwrap();
    poller.add_socket(&dealer, POLLCOMPLETION, 1).unwrap();

    // An unbound peer cannot become writable. Each first poll reserves one
    // Core wait token, so the next request must fail with EAGAIN and ID zero.
    let request = || {
        request_stage(
            dealer
                .request()
                .message(Message::try_from(b"request").unwrap())
                .submit(),
        )
    };
    let mut pending = Vec::with_capacity(COMPLETION_SLOTS);
    for slot in 0..COMPLETION_SLOTS {
        let mut future = request();
        assert!(
            test_support::poll_once(&mut future).is_pending(),
            "request slot {slot} must reserve a WRITABLE token"
        );
        pending.push(future);
    }

    let mut overflow = request();
    let error = match test_support::poll_once(&mut overflow) {
        Poll::Ready(Err(ZlinkError::Submit(error))) => error,
        Poll::Ready(Err(error)) => panic!("expected a submit error, got {error}"),
        Poll::Ready(Ok(_)) => panic!("request admitted after reservation exhaustion"),
        Poll::Pending => panic!("request waited after reservation exhaustion"),
    };
    assert_eq!(error.code(), SubmitResult::Backpressured);
    assert_eq!(error.internal_errno(), libc::EAGAIN);
    let mut events = [PollEvent::default()];
    assert_eq!(poller.wait(&mut events, 0).unwrap(), 0);

    dealer.close().unwrap();
    for mut future in pending {
        assert!(matches!(
            test_support::poll_once(&mut future),
            Poll::Ready(Err(ZlinkError::Submit(error)))
                if error.code() == SubmitResult::Terminated
                    && error.internal_errno() == libc::ESHUTDOWN
        ));
    }
}

#[test]
fn exercise_handoff(mode: u8) {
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
        .set_receive_timeout(Some(SOCKET_TIMEOUT))
        .unwrap();
    router.bind("inproc://rust-request-handoff").unwrap();
    dealer
        .connect("inproc://rust-request-handoff")
        .unwrap();

    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());

    let poller = Poller::new().unwrap();
    poller
        .add_socket(&dealer, POLLOUT | POLLCOMPLETION, 51)
        .unwrap();
    let mut events = [PollEvent::default()];

    let mut first = request_stage(
        dealer
            .request()
            .message(large_filler(b'a'))
            .timeout(Duration::from_secs(5))
            .submit(),
    );
    let submission = dealer
        .request()
        .message(large_filler(b'b'))
        .timeout(Duration::from_secs(5))
        .submit()
        .unwrap();
    let mut admitted = Some(submission.admitted);
    let mut reply = Some(submission.reply);
    if mode != 0 {
        assert!(test_support::poll_once(admitted.as_mut().unwrap()).is_pending());
    }
    if mode == 7 {
        drop(admitted.take());
        assert!(test_support::poll_once(reply.as_mut().unwrap()).is_pending());
        drop(poller);
        drop(dealer);
        assert!(test_support::block_on(reply.unwrap()).is_err());
        return;
    }
    if mode == 6 {
        for _ in 0..1000 {
            let pending = dealer
                .request()
                .message(Message::try_from(b"race").unwrap())
                .timeout(Duration::from_secs(5))
                .submit()
                .unwrap();
            assert_eq!(pending.result, SubmitResult::Backpressured);
            let barrier = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                let gate = &barrier;
                scope.spawn(move || {
                    gate.wait();
                    drop(pending.admitted);
                });
                barrier.wait();
                drop(pending.reply);
            });
        }
    }
    match mode {
        0 | 1 => drop(admitted.take()),
        2 => drop(reply.take()),
        3 | 6 => {
            drop(admitted.take());
            drop(reply.take());
        }
        4 => {
            drop(reply.take());
            drop(admitted.take());
        }
        _ => {}
    }

    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts()[0].as_bytes()[0], b'a');
    received
        .reply()
        .message(Message::try_from(b"first-reply").unwrap())
        .submit()
        .unwrap();
    assert!(!router.recv(&mut received, RecvFlags::DONT_WAIT).unwrap());

    assert_eq!(poller.wait(&mut events, 5_000).unwrap(), 1);
    assert!(matches!(
        test_support::poll_once(&mut first),
        Poll::Ready(Ok(ref parts)) if parts[0].as_bytes() == b"first-reply"
    ));
    if mode == 5 {
        drop(admitted.take());
    }
    match mode {
        2 => assert!(matches!(
            test_support::poll_once(admitted.as_mut().unwrap()),
            Poll::Ready(Ok(()))
        )),
        3 | 4 | 6 => {
            dealer
                .send()
                .message(Message::try_from(b"next").unwrap())
                .submit_sync()
                .unwrap();
            assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
            assert_eq!(received.parts()[0].as_bytes(), b"next");
            return;
        }
        _ => assert!(test_support::poll_once(reply.as_mut().unwrap()).is_pending()),
    }
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts()[0].as_bytes()[0], b'b');
    received
        .reply()
        .message(Message::try_from(b"retry-reply").unwrap())
        .submit()
        .unwrap();
    if mode == 2 {
        return;
    }
    assert_eq!(poller.wait(&mut events, 5_000).unwrap(), 1);
    assert!(matches!(
        test_support::poll_once(reply.as_mut().unwrap()),
        Poll::Ready(Ok(ref parts)) if parts[0].as_bytes() == b"retry-reply"
    ));
    assert!(!router.recv(&mut received, RecvFlags::DONT_WAIT).unwrap());
}

#[test]
fn request_handoff_closed() {
    exercise_handoff(7);
}

#[test]
fn request_handoff_concurrent() {
    exercise_handoff(6);
}

#[test]
fn request_handoff_unpolled() {
    exercise_handoff(0);
}

#[test]
fn request_handoff_polled() {
    exercise_handoff(1);
}

#[test]
fn request_handoff_reply_dropped() {
    exercise_handoff(2);
}

#[test]
fn request_handoff_both() {
    exercise_handoff(3);
}

#[test]
fn request_handoff_reverse() {
    exercise_handoff(4);
}

#[test]
fn request_handoff_already_writable() {
    exercise_handoff(5);
}

#[test]
fn request_backpressure_retries_after_its_writable_then_receives_reply() {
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
        .set_receive_timeout(Some(SOCKET_TIMEOUT))
        .unwrap();
    router.bind("inproc://rust-request-writable-hwm").unwrap();
    dealer
        .connect("inproc://rust-request-writable-hwm")
        .unwrap();

    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());

    let poller = Poller::new().unwrap();
    poller
        .add_socket(&dealer, POLLOUT | POLLCOMPLETION, 51)
        .unwrap();
    let mut events = [PollEvent::default()];

    let mut first = request_stage(
        dealer
            .request()
            .message(large_filler(b'a'))
            .timeout(Duration::from_secs(5))
            .submit(),
    );
    let mut retry = request_stage(
        dealer
            .request()
            .message(large_filler(b'b'))
            .timeout(Duration::from_secs(5))
            .submit(),
    );
    assert!(test_support::poll_once(&mut first).is_pending());
    assert!(test_support::poll_once(&mut retry).is_pending());

    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts()[0].as_bytes()[0], b'a');
    received
        .reply()
        .message(Message::try_from(b"first-reply").unwrap())
        .submit()
        .unwrap();
    assert!(!router.recv(&mut received, RecvFlags::DONT_WAIT).unwrap());

    assert_eq!(poller.wait(&mut events, 5_000).unwrap(), 1);
    assert!(matches!(
        test_support::poll_once(&mut first),
        Poll::Ready(Ok(ref parts)) if parts[0].as_bytes() == b"first-reply"
    ));
    assert!(test_support::poll_once(&mut retry).is_pending());

    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts()[0].as_bytes()[0], b'b');
    received
        .reply()
        .message(Message::try_from(b"retry-reply").unwrap())
        .submit()
        .unwrap();
    assert_eq!(poller.wait(&mut events, 5_000).unwrap(), 1);
    assert!(matches!(
        test_support::poll_once(&mut retry),
        Poll::Ready(Ok(ref parts)) if parts[0].as_bytes() == b"retry-reply"
    ));
}

#[test]
fn backpressured_request_resumes_from_public_owner_without_repolling() {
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
        .set_receive_timeout(Some(SOCKET_TIMEOUT))
        .unwrap();
    router
        .bind("inproc://rust-request-writable-public-owner")
        .unwrap();
    dealer
        .connect("inproc://rust-request-writable-public-owner")
        .unwrap();
    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    let _completion_driver = test_support::CompletionPollerDriver::new(&dealer);

    let mut first = request_stage(
        dealer
            .request()
            .message(large_filler(b'a'))
            .timeout(Duration::from_secs(5))
            .submit(),
    );
    let mut retry = request_stage(
        dealer
            .request()
            .message(large_filler(b'b'))
            .timeout(Duration::from_secs(5))
            .submit(),
    );
    assert!(test_support::poll_once(&mut first).is_pending());
    assert!(test_support::poll_once(&mut retry).is_pending());
    let (retry, polls) = counted(retry);
    let (done_tx, done_rx) = mpsc::channel();
    let waiter = thread::spawn(move || {
        done_tx.send(test_support::block_on(retry)).unwrap();
    });

    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts()[0].as_bytes()[0], b'a');
    received
        .reply()
        .message(Message::try_from(b"first-reply").unwrap())
        .submit()
        .unwrap();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts()[0].as_bytes()[0], b'b');
    received
        .reply()
        .message(Message::try_from(b"public-reply").unwrap())
        .submit()
        .unwrap();

    let reply = done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("public owner did not resume the request")
        .unwrap();
    assert_eq!(reply[0].as_bytes(), b"public-reply");
    waiter.join().unwrap();
    assert!(matches!(
        test_support::poll_once(&mut first),
        Poll::Ready(Ok(ref parts)) if parts[0].as_bytes() == b"first-reply"
    ));
    let polls = polls.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        polls <= 8,
        "parked REQUEST future was re-polled {polls} times: executor busy loop"
    );
}

#[test]
fn request_connect_before_bind_waits_for_writable_without_sleep() {
    let ctx = Context::new().unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    dealer.common_options().set_immediate(true).unwrap();
    router
        .common_options()
        .set_receive_timeout(Some(SOCKET_TIMEOUT))
        .unwrap();
    dealer
        .connect("inproc://rust-request-connect-before-bind")
        .unwrap();

    let poller = Poller::new().unwrap();
    poller
        .add_socket(&dealer, POLLOUT | POLLCOMPLETION, 52)
        .unwrap();
    let mut events = [PollEvent::default()];

    let mut request = request_stage(
        dealer
            .request()
            .message(Message::try_from(b"before-bind").unwrap())
            .timeout(Duration::from_secs(5))
            .submit(),
    );
    assert!(test_support::poll_once(&mut request).is_pending());

    router
        .bind("inproc://rust-request-connect-before-bind")
        .unwrap();
    assert_eq!(poller.wait(&mut events, 5_000).unwrap(), 1);
    assert!(test_support::poll_once(&mut request).is_pending());

    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts()[0].as_bytes(), b"before-bind");
    received
        .reply()
        .message(Message::try_from(b"after-bind").unwrap())
        .submit()
        .unwrap();
    assert_eq!(poller.wait(&mut events, 5_000).unwrap(), 1);
    assert!(matches!(
        test_support::poll_once(&mut request),
        Poll::Ready(Ok(ref parts)) if parts[0].as_bytes() == b"after-bind"
    ));
}

#[test]
fn closing_a_socket_cleans_up_a_request_wait_token() {
    let ctx = Context::new().unwrap();
    let mut dealer = ctx.create_dealer_socket().unwrap();
    dealer.common_options().set_immediate(true).unwrap();
    dealer.connect("inproc://rust-request-token-close").unwrap();
    let completion_driver = test_support::CompletionPollerDriver::new(&dealer);
    let mut request = request_stage(
        dealer
            .request()
            .message(Message::try_from(b"close-before-admission").unwrap())
            .timeout(Duration::from_secs(5))
            .submit(),
    );
    assert!(test_support::poll_once(&mut request).is_pending());

    dealer.close().unwrap();
    drop(completion_driver);
    let error = match test_support::block_on(request) {
        Ok(_) => panic!("closed request must fail"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        ZlinkError::Submit(submit)
            if submit.code() == SubmitResult::Terminated
    ));
}

#[test]
fn request_and_send_wait_tokens_share_the_completion_lane() {
    let ctx = Context::new().unwrap();
    ctx.options().set_auto_hwm_enabled(false).unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    dealer
        .common_options()
        .set_send_high_water_mark(2 * RECORD_HWM)
        .unwrap();
    router
        .common_options()
        .set_receive_high_water_mark(2 * RECORD_HWM)
        .unwrap();
    router
        .common_options()
        .set_receive_timeout(Some(SOCKET_TIMEOUT))
        .unwrap();
    router.bind("inproc://rust-request-send-token-mix").unwrap();
    dealer
        .connect("inproc://rust-request-send-token-mix")
        .unwrap();

    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());

    let poller = Poller::new().unwrap();
    poller
        .add_socket(&dealer, POLLOUT | POLLCOMPLETION, 53)
        .unwrap();
    let mut events = [PollEvent::default()];

    for marker in *b"12" {
        let result = test_support::block_on(send_stage(
            dealer.send().message(large_filler(marker)).submit(),
        ));
        result.expect("filler admission");
    }
    let mut request = request_stage(
        dealer
            .request()
            .message(large_filler(b'r'))
            .timeout(Duration::from_secs(5))
            .submit(),
    );
    let mut send = send_stage(dealer.send().message(large_filler(b's')).submit());
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context as TaskContext, Wake, Waker};

    #[derive(Default)]
    struct Wakes(AtomicUsize);
    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let request_wakes = Arc::new(Wakes::default());
    let send_wakes = Arc::new(Wakes::default());
    let request_waker = Waker::from(request_wakes.clone());
    let send_waker = Waker::from(send_wakes.clone());
    assert!(
        request
            .as_mut()
            .poll(&mut TaskContext::from_waker(&request_waker))
            .is_pending()
    );
    assert!(
        send.as_mut()
            .poll(&mut TaskContext::from_waker(&send_waker))
            .is_pending()
    );

    for marker in *b"12" {
        assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
        assert_eq!(received.parts()[0].as_bytes()[0], marker);
    }
    // Core Polling §3 charges each token against available credit. The
    // NO_DATA recheck can publish the second token for the next wait.
    let deadline = std::time::Instant::now() + SOCKET_TIMEOUT;
    let mut wakes = 0;
    while wakes < 2 {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        assert_eq!(
            poller
                .wait(&mut events, remaining.as_millis() as i64)
                .unwrap(),
            1
        );
        assert_eq!(events[0].slot, 53);
        assert_ne!(events[0].revents & POLLCOMPLETION, 0);
        assert_eq!(request_wakes.0.load(Ordering::Relaxed), 1);
        let total = 1 + send_wakes.0.load(Ordering::Relaxed);
        assert!(total > wakes && total <= 2);
        wakes = total;
    }
    assert!(test_support::poll_once(&mut request).is_pending());
    assert_eq!(test_support::poll_once(&mut send), Poll::Ready(Ok(())));

    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts()[0].as_bytes()[0], b'r');
    received
        .reply()
        .message(Message::try_from(b"mixed-reply").unwrap())
        .submit()
        .unwrap();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts()[0].as_bytes()[0], b's');
    assert_eq!(poller.wait(&mut events, 5_000).unwrap(), 1);
    assert!(matches!(
        test_support::poll_once(&mut request),
        Poll::Ready(Ok(ref parts)) if parts[0].as_bytes() == b"mixed-reply"
    ));
}

#[test]
fn dropping_a_pending_send_future_detaches_the_waiter() {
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
    router.bind("inproc://rust-send-complete-cancel").unwrap();
    test_support::connect_dealer_router_and_confirm(&router, &dealer, || {
        dealer
            .connect("inproc://rust-send-complete-cancel")
            .unwrap()
    });
    let _completion_driver = test_support::CompletionPollerDriver::new(&dealer);

    let pending = saturate(|| send_stage(dealer.send().message(large_filler(b'd')).submit()));
    assert!(!pending.is_empty(), "test target did not reach HWM");

    let mut cancelled = send_stage(dealer.send().message(large_filler(b'z')).submit());
    assert_eq!(test_support::poll_once(&mut cancelled), Poll::Pending);
    // Dropping the Future discards the retained payload. Its payload-free sink
    // remains until Core retires the live token or socket cleanup runs.
    drop(cancelled);
    drop(pending);

    let mut received = Received::empty();
    let _ = router.recv(&mut received, RecvFlags::DONT_WAIT);
}

#[test]
fn dropped_send_tokens_do_not_starve_an_existing_request() {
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
        .bind("inproc://rust-send-token-request-progress")
        .unwrap();
    dealer
        .connect("inproc://rust-send-token-request-progress")
        .unwrap();

    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut ready = Received::empty();
    assert!(router.recv(&mut ready, RecvFlags::NONE).unwrap());
    let _completion_driver = test_support::CompletionPollerDriver::new(&dealer);

    let request = request_stage(
        dealer
            .request()
            .message(Message::try_from(b"question").unwrap())
            .timeout(Duration::from_secs(3))
            .submit(),
    );
    let (done_tx, done_rx) = mpsc::channel();
    let waiter = thread::spawn(move || {
        done_tx.send(test_support::block_on(request)).unwrap();
    });

    let mut received_request = Received::empty();
    assert!(router.recv(&mut received_request, RecvFlags::NONE).unwrap());
    let pending = saturate(|| send_stage(dealer.send().message(large_filler(b'q')).submit()));
    assert!(!pending.is_empty(), "test target did not reach HWM");
    drop(pending);

    received_request
        .reply()
        .message(Message::try_from(b"answer").unwrap())
        .submit()
        .unwrap();
    let reply = done_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("detached SEND tokens starved REQUEST progress")
        .unwrap();
    assert_eq!(reply[0].as_bytes(), b"answer");
    waiter.join().unwrap();
}

#[test]
fn closing_a_socket_completes_its_pending_send_once() {
    let ctx = Context::new().unwrap();
    ctx.options().set_auto_hwm_enabled(false).unwrap();
    let router = ctx.create_router_socket().unwrap();
    let mut dealer = ctx.create_dealer_socket().unwrap();
    dealer
        .common_options()
        .set_send_high_water_mark(RECORD_HWM)
        .unwrap();
    router
        .common_options()
        .set_receive_high_water_mark(RECORD_HWM)
        .unwrap();
    router.bind("inproc://rust-routed-async-close").unwrap();
    test_support::connect_dealer_router_and_confirm(&router, &dealer, || {
        dealer.connect("inproc://rust-routed-async-close").unwrap()
    });
    let completion_driver = test_support::CompletionPollerDriver::new(&dealer);

    let filler = saturate(|| send_stage(dealer.send().message(large_filler(b'c')).submit()));
    assert!(!filler.is_empty(), "test target did not reach HWM");

    let mut pending = send_stage(
        dealer
            .send()
            .message(Message::try_from(b"pending-close").unwrap())
            .submit(),
    );
    assert_eq!(test_support::poll_once(&mut pending), Poll::Pending);

    let (done_tx, done_rx) = mpsc::channel();
    let waiter = thread::spawn(move || {
        done_tx.send(test_support::block_on(pending)).unwrap();
    });
    assert!(done_rx.recv_timeout(Duration::from_millis(50)).is_err());

    dealer.close().unwrap();
    drop(completion_driver);
    let outcome = done_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("close did not complete the pending send");
    let error = outcome.expect_err("a closed socket cannot retry a retained record");
    // Socket lifecycle cleanup settles the retained SEND locally even when
    // close discards the unread terminal WRITABLE record.
    assert_eq!(error.code(), SubmitResult::Terminated);
    waiter.join().unwrap();
    drop(filler);
}

#[test]
fn blocked_router_target_does_not_delay_another_target() {
    let ctx = Context::new().unwrap();
    ctx.options().set_auto_hwm_enabled(false).unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer_a = ctx.create_dealer_socket().unwrap();
    let dealer_b = ctx.create_dealer_socket().unwrap();
    let rid_a = RoutingId::from(b"rust-async-target-a");
    let rid_b = RoutingId::from(b"rust-async-target-b");
    dealer_a.set_routing_id(&rid_a).unwrap();
    dealer_b.set_routing_id(&rid_b).unwrap();
    router
        .common_options()
        .set_send_high_water_mark(RECORD_HWM)
        .unwrap();
    dealer_a
        .common_options()
        .set_receive_high_water_mark(RECORD_HWM)
        .unwrap();
    dealer_b
        .common_options()
        .set_receive_high_water_mark(RECORD_HWM)
        .unwrap();
    router.bind("inproc://rust-routed-async-targets").unwrap();
    test_support::connect_dealer_router_and_confirm(&router, &dealer_a, || {
        dealer_a
            .connect("inproc://rust-routed-async-targets")
            .unwrap()
    });
    test_support::connect_dealer_router_and_confirm(&router, &dealer_b, || {
        dealer_b
            .connect("inproc://rust-routed-async-targets")
            .unwrap()
    });
    let _completion_driver = test_support::CompletionPollerDriver::new(&router);

    let blocked_a =
        saturate(|| send_stage(router.send(&rid_a).message(large_filler(b'a')).submit()));
    assert!(!blocked_a.is_empty(), "target A did not reach HWM");

    // Target B is a different physical pipe, so its record is admitted right
    // away while target A's binding-owned packet waits for WRITABLE.
    test_support::block_on(send_stage(
        router
            .send(&rid_b)
            .message(Message::try_from(b"ready-b").unwrap())
            .submit(),
    ))
    .unwrap();
    let mut received_b = Received::empty();
    dealer_b
        .common_options()
        .set_receive_timeout(Some(SHORT_SOCKET_TIMEOUT))
        .unwrap();
    assert!(dealer_b.recv(&mut received_b, RecvFlags::NONE).unwrap());
    assert_eq!(received_b.parts()[0].as_bytes(), b"ready-b");

    let (stop_tx, stop_rx) = mpsc::channel::<()>();
    let reader = thread::spawn(move || {
        let mut received_a = Received::empty();
        while stop_rx.try_recv().is_err() {
            match dealer_a.recv(&mut received_a, RecvFlags::DONT_WAIT) {
                Ok(true) => {}
                _ => thread::sleep(Duration::from_millis(5)),
            }
        }
    });
    for future in blocked_a {
        test_support::block_on(future).expect("target A never resumed");
    }
    stop_tx.send(()).unwrap();
    reader.join().unwrap();
}

#[test]
fn request_timeout_is_owned_by_core() {
    let ctx = Context::new().unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    router
        .bind("inproc://rust-routed-async-request-deadline")
        .unwrap();
    dealer
        .connect("inproc://rust-routed-async-request-deadline")
        .unwrap();
    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut ready = Received::empty();
    assert!(router.recv(&mut ready, RecvFlags::NONE).unwrap());
    let _completion_driver = test_support::CompletionPollerDriver::new(&dealer);

    // The terminal submits immediately, so the Core-owned deadline starts
    // before either returned stage is polled.
    let pending = request_stage(
        dealer
            .request()
            .message(Message::try_from(b"no-responder").unwrap())
            .timeout(Duration::from_millis(50))
            .submit(),
    );
    thread::sleep(Duration::from_millis(30));

    let started = std::time::Instant::now();
    let error = match test_support::block_on(pending) {
        Ok(_) => panic!("request unexpectedly answered without a responder"),
        Err(error) => error,
    };
    assert!(started.elapsed() < Duration::from_secs(2));
    let request_error = match error {
        ZlinkError::Request(request) => request,
        error => panic!("request failed with the wrong error type: {error}"),
    };
    assert_eq!(request_error.code(), RequestResult::TimedOut);
    assert_eq!(request_error.internal_errno(), libc::ETIMEDOUT);
}

#[test]
fn request_not_found_uses_core_errno_mapping() {
    let ctx = Context::new().unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    let endpoint = "inproc://rust-routed-async-request-not-found";
    router.bind(endpoint).unwrap();
    test_support::connect_dealer_router_and_confirm(&router, &dealer, || {
        dealer.connect(endpoint).unwrap()
    });
    let _completion_driver = test_support::CompletionPollerDriver::new(&dealer);

    let submission = dealer
        .request()
        .message(Message::try_from(b"remove-target").unwrap())
        .timeout(Duration::from_secs(5))
        .submit()
        .unwrap();
    test_support::block_on(submission.admitted).unwrap();

    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    dealer.disconnect(endpoint).unwrap();

    let error = match test_support::block_on(submission.reply) {
        Ok(_) => panic!("request unexpectedly received a reply after endpoint removal"),
        Err(ZlinkError::Request(error)) => error,
        Err(error) => panic!("request failed with the wrong error type: {error}"),
    };
    assert_eq!(error.code(), RequestResult::NotFound);
    assert_eq!(error.internal_errno(), libc::ENOENT);
}

#[test]
fn request_not_connected_uses_core_errno_mapping() {
    let ctx = Context::new().unwrap();
    let mut router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    let endpoint = "inproc://rust-routed-async-request-not-connected";
    router.bind(endpoint).unwrap();
    test_support::connect_dealer_router_and_confirm(&router, &dealer, || {
        dealer.connect(endpoint).unwrap()
    });
    let _completion_driver = test_support::CompletionPollerDriver::new(&dealer);

    let submission = dealer
        .request()
        .message(Message::try_from(b"close-target").unwrap())
        .timeout(Duration::from_secs(5))
        .submit()
        .unwrap();
    test_support::block_on(submission.admitted).unwrap();

    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    assert_eq!(received.parts()[0].as_bytes(), b"close-target");
    drop(received);
    router.close().unwrap();

    let error = match test_support::block_on(submission.reply) {
        Ok(_) => panic!("request unexpectedly received a reply after target close"),
        Err(ZlinkError::Request(error)) => error,
        Err(error) => panic!("request failed with the wrong error type: {error}"),
    };
    assert_eq!(error.code(), RequestResult::NotConnected);
    assert_eq!(error.internal_errno(), libc::ENOTCONN);
}

#[test]
fn request_sync_return_waits_for_reply() {
    let ctx = Context::new().unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    router.bind("inproc://rust-request-sync-return").unwrap();
    dealer.connect("inproc://rust-request-sync-return").unwrap();
    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut ready = Received::empty();
    assert!(router.recv(&mut ready, RecvFlags::NONE).unwrap());

    // The replier hands the ROUTER back so the peer stays open until the
    // reply has been consumed; closing it right after the submit races the
    // inproc delivery of that reply.
    let replier = thread::spawn(move || {
        let mut request = Received::empty();
        assert!(router.recv(&mut request, RecvFlags::NONE).unwrap());
        request
            .reply()
            .message(Message::try_from(b"sync-reply").unwrap())
            .submit()
            .unwrap();
        router
    });
    let reply = dealer
        .request()
        .message(Message::try_from(b"sync-request").unwrap())
        .timeout(Duration::from_secs(2))
        .submit_sync()
        .unwrap();
    assert_eq!(reply[0].as_bytes(), b"sync-reply");
    drop(replier.join().unwrap());
}

#[test]
fn dropped_request_future_cleans_up_its_late_completion() {
    let ctx = Context::new().unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    router.bind("inproc://rust-request-late-cleanup").unwrap();
    dealer
        .connect("inproc://rust-request-late-cleanup")
        .unwrap();
    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut ready = Received::empty();
    assert!(router.recv(&mut ready, RecvFlags::NONE).unwrap());
    let _completion_driver = test_support::CompletionPollerDriver::new(&dealer);

    let responder = thread::spawn(move || {
        for payload in [b"late-reply".as_slice(), b"next-reply".as_slice()] {
            let mut request = Received::empty();
            assert!(router.recv(&mut request, RecvFlags::NONE).unwrap());
            request
                .reply()
                .message(Message::try_from(payload).unwrap())
                .submit()
                .unwrap();
        }
        router
    });

    let mut dropped = request_stage(
        dealer
            .request()
            .message(Message::try_from(b"drop-request").unwrap())
            .timeout(Duration::from_secs(2))
            .submit(),
    );
    assert!(matches!(
        test_support::poll_once(&mut dropped),
        Poll::Pending
    ));
    drop(dropped);
    thread::sleep(Duration::from_millis(50));

    let reply = test_support::block_on(request_stage(
        dealer
            .request()
            .message(Message::try_from(b"next-request").unwrap())
            .timeout(Duration::from_secs(2))
            .submit(),
    ))
    .unwrap();
    assert_eq!(reply[0].as_bytes(), b"next-reply");
    drop(responder.join().unwrap());
}

/// Counts executor polls so a parked SEND/REQUEST future can prove it is
/// resumed by the public completion poller rather than by executor re-polling.
struct PollCounter<F> {
    inner: F,
    polls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl<F: std::future::Future + Unpin> std::future::Future for PollCounter<F> {
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Self::Output> {
        self.polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        std::pin::Pin::new(&mut self.inner).poll(cx)
    }
}

fn counted<F: std::future::Future + Unpin>(
    inner: F,
) -> (
    PollCounter<F>,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
) {
    let polls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    (
        PollCounter {
            inner,
            polls: std::sync::Arc::clone(&polls),
        },
        polls,
    )
}

#[test]
fn backpressured_send_resumes_without_executor_repolls() {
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
        .set_receive_timeout(Some(WAKE_TEST_RECEIVE_TIMEOUT))
        .unwrap();
    router.bind("inproc://rust-send-no-repoll").unwrap();
    dealer.connect("inproc://rust-send-no-repoll").unwrap();
    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut received = Received::empty();
    assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
    let _completion_driver = test_support::CompletionPollerDriver::new(&dealer);

    let filler = saturate(|| send_stage(dealer.send().message(large_filler(b'p')).submit()));
    assert!(!filler.is_empty(), "test target did not reach HWM");

    let mut parked = send_stage(
        dealer
            .send()
            .message(Message::try_from(b"parked-header").unwrap())
            .message(large_filler(b'w'))
            .submit(),
    );
    assert_eq!(test_support::poll_once(&mut parked), Poll::Pending);
    let (parked, polls) = counted(parked);

    let (done_tx, done_rx) = mpsc::channel();
    let waiter = thread::spawn(move || {
        done_tx.send(test_support::block_on(parked)).unwrap();
    });

    // Drain the receiver until the parked packet arrives; the waiter thread is
    // parked the whole time and must be woken by the public poller, not by polling.
    let mut got_parked = false;
    while !got_parked {
        assert!(
            router.recv(&mut received, RecvFlags::NONE).unwrap(),
            "receiver timed out before the parked packet was delivered"
        );
        got_parked = received.parts()[0].as_bytes() == b"parked-header";
    }
    assert_eq!(received.parts().len(), 2);
    done_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("parked SEND was not resumed by the public poller")
        .unwrap();
    waiter.join().unwrap();
    let polls = polls.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        polls <= 8,
        "parked SEND future was re-polled {polls} times: executor busy loop"
    );
    drop(filler);
}

#[test]
fn request_alongside_live_send_tokens_is_not_repolled() {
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
    router.bind("inproc://rust-request-no-repoll").unwrap();
    dealer.connect("inproc://rust-request-no-repoll").unwrap();
    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut ready = Received::empty();
    assert!(router.recv(&mut ready, RecvFlags::NONE).unwrap());
    let _completion_driver = test_support::CompletionPollerDriver::new(&dealer);

    let mut request = request_stage(
        dealer
            .request()
            .message(Message::try_from(b"question").unwrap())
            .timeout(Duration::from_secs(3))
            .submit(),
    );
    assert!(test_support::poll_once(&mut request).is_pending());
    let (request, polls) = counted(request);
    let mut received_request = Received::empty();
    assert!(router.recv(&mut received_request, RecvFlags::NONE).unwrap());

    // Live SEND wait tokens on the same socket must not turn the REQUEST
    // waiter into a polling loop.
    let pending = saturate(|| send_stage(dealer.send().message(large_filler(b'q')).submit()));
    assert!(!pending.is_empty(), "test target did not reach HWM");

    let (done_tx, done_rx) = mpsc::channel();
    let waiter = thread::spawn(move || {
        done_tx.send(test_support::block_on(request)).unwrap();
    });
    assert!(done_rx.recv_timeout(Duration::from_millis(100)).is_err());
    received_request
        .reply()
        .message(Message::try_from(b"answer").unwrap())
        .submit()
        .unwrap();
    let reply = done_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("REQUEST was not completed")
        .unwrap();
    assert_eq!(reply[0].as_bytes(), b"answer");
    waiter.join().unwrap();
    let polls = polls.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        polls <= 4,
        "REQUEST future was re-polled {polls} times: executor busy loop"
    );
    drop(pending);
}

#[test]
fn removing_the_target_fails_a_parked_router_send() {
    let ctx = Context::new().unwrap();
    ctx.options().set_auto_hwm_enabled(false).unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    let monitor = SocketMonitor::open(&dealer).unwrap();
    let monitor_poller = Poller::new().unwrap();
    monitor_poller.add_monitor(&monitor, POLLIN, 42).unwrap();
    let rid = RoutingId::from(b"rust-terminal-target");
    dealer.set_routing_id(&rid).unwrap();
    router
        .common_options()
        .set_send_high_water_mark(RECORD_HWM)
        .unwrap();
    dealer
        .common_options()
        .set_receive_high_water_mark(RECORD_HWM)
        .unwrap();
    router.bind("inproc://rust-terminal-writable").unwrap();
    dealer.connect("inproc://rust-terminal-writable").unwrap();
    dealer
        .send()
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut ready = Received::empty();
    assert!(router.recv(&mut ready, RecvFlags::NONE).unwrap());
    let _completion_driver = test_support::CompletionPollerDriver::new(&router);

    let filler = saturate(|| send_stage(router.send(&rid).message(large_filler(b't')).submit()));
    assert!(!filler.is_empty(), "test target did not reach HWM");
    let mut parked = send_stage(
        router
            .send(&rid)
            .message(Message::try_from(b"never-delivered").unwrap())
            .submit(),
    );
    assert_eq!(test_support::poll_once(&mut parked), Poll::Pending);

    let (done_tx, done_rx) = mpsc::channel();
    let waiter = thread::spawn(move || {
        done_tx.send(test_support::block_on(parked)).unwrap();
    });
    assert!(done_rx.recv_timeout(Duration::from_millis(50)).is_err());

    // Explicit target removal retires the token with a terminal WRITABLE;
    // the waiter must fail instead of waiting forever.
    let disconnect_result: Result<(), ConnectError> = router.disconnect_rid(&rid);
    disconnect_result.unwrap();
    let outcome = done_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("terminal WRITABLE did not resume the parked send");
    let error = outcome.expect_err("a removed target cannot admit the retained packet");
    assert_eq!(error.code(), SubmitResult::NotFound);
    waiter.join().unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut monitor_events = [PollEvent::default()];
    loop {
        let now = std::time::Instant::now();
        assert!(
            now < deadline,
            "timed out waiting for DISCONNECTED monitor event"
        );
        let timeout_ms = (deadline - now).as_millis().min(i64::MAX as u128) as i64;
        let count = monitor_poller
            .wait(&mut monitor_events, timeout_ms)
            .unwrap();
        if count == 0 {
            continue;
        }
        assert_eq!(monitor_events[0].slot, 42);
        assert!(monitor_events[0].is_readable());
        let mut disconnected = false;
        while let Some(event) = monitor.recv_with_flags(RecvFlags::DONT_WAIT).unwrap() {
            if event.is_disconnected() {
                disconnected = true;
                break;
            }
        }
        if disconnected {
            break;
        }
    }

    let disconnect_result: Result<(), ConnectError> = router.disconnect_rid(&rid);
    let disconnect_error = disconnect_result.unwrap_err();
    assert_eq!(disconnect_error.code(), ConnectResult::NotFound);
    assert_eq!(disconnect_error.code() as i32, 605);
    drop(filler);
}

#[test]
fn removing_the_target_fails_a_parked_router_request_with_typed_error() {
    let ctx = Context::new().unwrap();
    ctx.options().set_auto_hwm_enabled(false).unwrap();
    let router = ctx.create_router_socket().unwrap();
    let peer = ctx.create_router_socket().unwrap();
    let rid = RoutingId::from(b"rust-request-terminal-target");
    peer.set_routing_id(&rid).unwrap();
    router
        .common_options()
        .set_send_high_water_mark(RECORD_HWM)
        .unwrap();
    peer.common_options()
        .set_receive_high_water_mark(RECORD_HWM)
        .unwrap();
    router
        .bind("inproc://rust-request-terminal-writable")
        .unwrap();
    peer.connect("inproc://rust-request-terminal-writable")
        .unwrap();
    router
        .send(&rid)
        .message(Message::try_from(b"ready").unwrap())
        .submit_sync()
        .unwrap();
    let mut ready = Received::empty();
    assert!(peer.recv(&mut ready, RecvFlags::NONE).unwrap());
    let _completion_driver = test_support::CompletionPollerDriver::new(&router);

    let filler = saturate(|| send_stage(router.send(&rid).message(large_filler(b't')).submit()));
    assert!(!filler.is_empty(), "test target did not reach HWM");
    let mut request = request_stage(
        router
            .request(&rid)
            .message(Message::try_from(b"never-admitted").unwrap())
            .timeout(Duration::from_secs(5))
            .submit(),
    );
    assert!(test_support::poll_once(&mut request).is_pending());

    router.disconnect_rid(&rid).unwrap();
    let error = match test_support::block_on(request) {
        Ok(_) => panic!("removed request target must fail"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        ZlinkError::Submit(submit)
            if submit.code() == SubmitResult::NotFound
    ));
    drop(filler);
}
