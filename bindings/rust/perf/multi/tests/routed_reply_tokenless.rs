#[path = "../src/perf_common.rs"]
mod common;

use std::collections::VecDeque;
use std::future::{Future, pending, poll_fn, ready};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use zlink::{POLLCOMPLETION, POLLIN, Received, SubmitError, SubmitResult};

type ReplyFuture = Pin<Box<dyn Future<Output = Result<(), zlink::SubmitError>> + Send>>;

enum ResultStep {
    Tokenless,
    Admitted,
    // A wait token: the admission future stays pending until WRITABLE.
    Waiting,
    RetryTokenless,
}

fn tokenless() -> SubmitError {
    SubmitError::new(SubmitResult::Backpressured, libc::EAGAIN)
}

fn sender(steps: Vec<ResultStep>, calls: Arc<Mutex<usize>>) -> common::RoutedReplySender {
    let mut steps = VecDeque::from(steps);
    common::RoutedReplySender::with_submit(Box::new(move |_| {
        *calls.lock().unwrap() += 1;
        match steps.pop_front().expect("scripted submit result") {
            ResultStep::Tokenless => Err(tokenless()),
            ResultStep::Admitted => Ok(Some(Box::pin(ready(Ok(()))) as ReplyFuture)),
            ResultStep::Waiting => Ok(Some(Box::pin(pending()) as ReplyFuture)),
            ResultStep::RetryTokenless => Ok(Some(Box::pin(ready(Err(tokenless()))))),
        }
    }))
}

#[test]
fn tokenless_backpressure_is_retained_and_gates_receive() {
    let calls = Arc::new(Mutex::new(0));
    let mut sender = sender(vec![ResultStep::Tokenless], Arc::clone(&calls));

    sender.enqueue(Received::empty());

    assert_eq!(*calls.lock().unwrap(), 1);
    assert!(!sender.can_receive());
    assert!(sender.any_pending());
}

#[test]
fn completion_retries_retained_reply_before_receive_resumes() {
    let calls = Arc::new(Mutex::new(0));
    let mut sender = sender(
        vec![
            ResultStep::Admitted,
            ResultStep::Tokenless,
            ResultStep::Admitted,
        ],
        Arc::clone(&calls),
    );
    sender.enqueue(Received::empty());
    sender.enqueue(Received::empty());
    assert!(!sender.can_receive());

    sender.process_poll(POLLCOMPLETION, || None);

    assert_eq!(*calls.lock().unwrap(), 3, "retained reply was retried");
    assert!(sender.can_receive());
    assert!(sender.any_pending(), "retried admitted future is active");
}

#[test]
#[should_panic(expected = "second tokenless Backpressured submission")]
fn second_tokenless_backpressure_panics() {
    let calls = Arc::new(Mutex::new(0));
    let mut sender = sender(vec![ResultStep::Tokenless, ResultStep::Tokenless], calls);
    sender.enqueue(Received::empty());
    sender.enqueue(Received::empty());
}

#[test]
fn tokenful_backpressure_on_retry_is_active_and_releases_retained_reply() {
    let calls = Arc::new(Mutex::new(0));
    let mut sender = sender(
        vec![
            ResultStep::Admitted,
            ResultStep::Tokenless,
            ResultStep::Waiting,
        ],
        Arc::clone(&calls),
    );
    sender.enqueue(Received::empty());
    sender.enqueue(Received::empty());

    sender.process_poll(POLLCOMPLETION, || None);
    sender.process_poll(0, || None);

    assert_eq!(*calls.lock().unwrap(), 3, "retry happens once");
    assert!(
        sender.can_receive(),
        "the waiting retry no longer holds the reservation slot"
    );
    assert!(sender.any_pending(), "the waiting retry stays active");
}

#[test]
fn retained_reply_retries_only_on_completion_even_if_admission_stays_pending() {
    let calls = Arc::new(Mutex::new(0));
    let mut sender = sender(
        vec![
            ResultStep::Waiting,
            ResultStep::Tokenless,
            ResultStep::Admitted,
        ],
        Arc::clone(&calls),
    );
    sender.enqueue(Received::empty());
    sender.enqueue(Received::empty());

    sender.process_poll(0, || None);
    assert_eq!(*calls.lock().unwrap(), 2, "retry without a completion");
    assert!(!sender.can_receive());

    sender.process_poll(POLLCOMPLETION, || None);
    assert_eq!(*calls.lock().unwrap(), 3, "completion must trigger a retry");
    assert!(sender.can_receive());
    assert!(sender.any_pending());
}

#[test]
fn poll_stops_receiving_as_soon_as_a_reply_is_retained() {
    let calls = Arc::new(Mutex::new(0));
    let mut sender = sender(vec![ResultStep::Tokenless], Arc::clone(&calls));
    let mut receives = 0;
    let mut receive = || {
        receives += 1;
        (receives == 1).then(Received::empty)
    };

    sender.process_poll(POLLIN, &mut receive);
    sender.process_poll(POLLIN, &mut receive);

    assert_eq!(receives, 1, "polled receive while a reply was retained");
    assert_eq!(*calls.lock().unwrap(), 1);
}

#[test]
fn poll_retries_woken_admission_before_receiving_a_new_reply() {
    #[derive(Default)]
    struct Reservation {
        waker: Option<std::task::Waker>,
        available: bool,
        retried: bool,
    }

    let reservation = Arc::new(Mutex::new(Reservation::default()));
    let mut sender = common::RoutedReplySender::with_submit(Box::new({
        let reservation = Arc::clone(&reservation);
        move |_| {
            let reservation = Arc::clone(&reservation);
            Ok(Some(Box::pin(poll_fn(move |cx| {
                let mut slot = reservation.lock().unwrap();
                if slot.waker.is_none() {
                    slot.waker = Some(cx.waker().clone());
                    return Poll::Pending;
                }
                assert!(slot.available, "receive consumed the released reservation");
                slot.available = false;
                slot.retried = true;
                Poll::Ready(Ok(()))
            }))))
        }
    }));
    sender.enqueue(Received::empty());
    sender.process_poll(0, || None);
    {
        let mut slot = reservation.lock().unwrap();
        slot.available = true;
        slot.waker
            .as_ref()
            .expect("registered admission waker")
            .wake_by_ref();
    }

    let mut received = false;
    sender.process_poll(POLLCOMPLETION | POLLIN, || {
        let mut slot = reservation.lock().unwrap();
        // A newly received reply could otherwise reserve the slot before the retry.
        slot.available = false;
        (!std::mem::replace(&mut received, true)).then(Received::empty)
    });

    assert!(reservation.lock().unwrap().retried);
    assert!(received);
}

#[test]
fn admission_retry_without_a_token_retains_the_reply() {
    let calls = Arc::new(Mutex::new(0));
    let mut sender = sender(
        vec![ResultStep::RetryTokenless, ResultStep::Admitted],
        Arc::clone(&calls),
    );
    sender.enqueue(Received::empty());

    sender.process_poll(POLLCOMPLETION | POLLIN, || panic!("receive while retained"));
    assert!(!sender.can_receive());
    assert!(sender.any_pending());
    assert_eq!(*calls.lock().unwrap(), 1);

    sender.process_poll(POLLCOMPLETION, || None);
    assert_eq!(*calls.lock().unwrap(), 2);
    assert!(sender.can_receive());
}

#[test]
fn poll_interest_drops_receive_while_a_reply_is_retained() {
    let calls = Arc::new(Mutex::new(0));
    let mut sender = sender(
        vec![ResultStep::Tokenless, ResultStep::Admitted],
        Arc::clone(&calls),
    );
    assert_eq!(sender.poll_interest(), POLLCOMPLETION | POLLIN);

    sender.enqueue(Received::empty());
    // Same as the C relay: no receive interest while the reply is held.
    assert_eq!(sender.poll_interest(), POLLCOMPLETION);

    sender.process_poll(POLLCOMPLETION, || None);
    assert_eq!(*calls.lock().unwrap(), 2, "held reply was retried");
    assert_eq!(sender.poll_interest(), POLLCOMPLETION | POLLIN);
}
