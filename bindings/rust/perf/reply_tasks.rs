//! The application thread drains reply futures in poller wake order.
//! Single uses a slot per batch item. Multi multiplexes requests per socket.
use std::future::Future;
use std::pin::Pin;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    mpsc,
};
use std::task::{Context, Poll, Wake, Waker};
use zlink::{Message, ZlinkError};

type RequestTask = Pin<Box<dyn Future<Output = Result<Vec<Message>, ZlinkError>> + Send>>;

pub(crate) struct ReplyTasks {
    slots: Vec<ReplySlot>,
    // The runner drives admission and Poller::wait on the same thread. Both
    // can wake reply Futures, and the runner drains this queue after each.
    ready_slots: mpsc::Receiver<usize>,
    pending: usize,
}

struct ReplySlot {
    futures: Vec<RequestTask>,
    wake: Arc<ReplyWake>,
    waker: Waker,
}

struct ReplyWake {
    slot: usize,
    ready_slots: mpsc::Sender<usize>,
    queued: AtomicBool,
}

impl Wake for ReplyWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::AcqRel) {
            let _ = self.ready_slots.send(self.slot);
        }
    }
}

impl ReplyTasks {
    pub(crate) fn new(sockets: usize) -> Self {
        let (ready_tx, ready_slots) = mpsc::channel();
        Self {
            slots: (0..sockets)
                .map(|slot| {
                    let wake = Arc::new(ReplyWake {
                        slot,
                        ready_slots: ready_tx.clone(),
                        queued: AtomicBool::new(false),
                    });
                    ReplySlot {
                        futures: Vec::with_capacity(1),
                        waker: Waker::from(Arc::clone(&wake)),
                        wake,
                    }
                })
                .collect(),
            ready_slots,
            pending: 0,
        }
    }

    pub(crate) fn push(
        &mut self,
        slot: usize,
        mut future: RequestTask,
        complete: &mut impl FnMut(Result<Vec<Message>, ZlinkError>),
    ) {
        let socket = &mut self.slots[slot];
        match future
            .as_mut()
            .poll(&mut Context::from_waker(&socket.waker))
        {
            Poll::Pending => {
                socket.futures.push(future);
                self.pending += 1;
            }
            Poll::Ready(output) => complete(output),
        }
    }

    fn poll_socket(
        &mut self,
        slot: usize,
        complete: &mut impl FnMut(Result<Vec<Message>, ZlinkError>),
    ) -> usize {
        let socket = &mut self.slots[slot];
        socket.wake.queued.store(false, Ordering::Release);
        let mut cx = Context::from_waker(&socket.waker);
        let futures = &mut socket.futures;
        let mut completed = 0;
        let mut index = 0;
        while index < futures.len() {
            if let Poll::Ready(output) = futures[index].as_mut().poll(&mut cx) {
                drop(futures.swap_remove(index));
                self.pending -= 1;
                completed += 1;
                complete(output);
            } else {
                index += 1;
            }
        }
        completed
    }

    pub(crate) fn poll_ready(
        &mut self,
        complete: &mut impl FnMut(Result<Vec<Message>, ZlinkError>),
    ) -> usize {
        let mut completed = 0;
        while let Ok(socket) = self.ready_slots.try_recv() {
            completed += self.poll_socket(socket, complete);
        }
        completed
    }

    pub(crate) fn any_pending(&self) -> bool {
        self.pending != 0
    }
}
