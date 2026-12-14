#[path = "../src/perf_common.rs"]
mod common;

use std::collections::VecDeque;
use std::future::{Future, pending, ready};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use zlink::Received;

type ReplyFuture = Pin<Box<dyn Future<Output = Result<(), zlink::SubmitError>> + Send>>;

enum ResultStep {
    Tokenless,
    Admitted,
    // A wait token: the admission future stays pending until WRITABLE.
    Waiting,
}

fn sender(steps: Vec<ResultStep>, calls: Arc<Mutex<usize>>) -> common::RoutedReplySender {
    let mut steps = VecDeque::from(steps);
    common::RoutedReplySender::with_submit(Box::new(move |received| {
        *calls.lock().unwrap() += 1;
        match steps.pop_front().expect("scripted submit result") {
            ResultStep::Tokenless => Err(received),
            ResultStep::Admitted => Ok(Some(Box::pin(ready(Ok(()))) as ReplyFuture)),
            ResultStep::Waiting => Ok(Some(Box::pin(pending()) as ReplyFuture)),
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

    sender.advance();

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

    sender.advance();
    sender.advance();

    assert_eq!(*calls.lock().unwrap(), 3, "retry happens once");
    assert!(
        sender.can_receive(),
        "the waiting retry no longer holds the reservation slot"
    );
    assert!(sender.any_pending(), "the waiting retry stays active");
}
