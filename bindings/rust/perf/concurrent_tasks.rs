//! One task per pending operation. A socket may have many outstanding replies.
use std::collections::VecDeque;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::thread::{self, Thread};

#[derive(Clone, Copy)]
struct ReadyTask {
    slot: usize,
    generation: u64,
}

struct ConcurrentReadyState {
    queue: Mutex<VecDeque<ReadyTask>>,
    owner: Thread,
}

struct ConcurrentTaskWake {
    ready: Arc<ConcurrentReadyState>,
    slot: usize,
    generation: u64,
    queued: AtomicBool,
}

impl ConcurrentTaskWake {
    fn schedule(&self) {
        if self.queued.swap(true, Ordering::AcqRel) {
            return;
        }
        self.ready
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push_back(ReadyTask {
                slot: self.slot,
                generation: self.generation,
            });
        self.ready.owner.unpark();
    }
}

impl Wake for ConcurrentTaskWake {
    fn wake(self: Arc<Self>) {
        self.schedule();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.schedule();
    }
}

struct ConcurrentTask<F: Future> {
    future: Pin<Box<F>>,
    wake: Arc<ConcurrentTaskWake>,
}

struct ConcurrentTaskSlot<F: Future> {
    task: Option<ConcurrentTask<F>>,
    generation: u64,
    free_position: Option<usize>,
}

pub struct ConcurrentTasks<F: Future> {
    slots: Vec<ConcurrentTaskSlot<F>>,
    free_slots: Vec<usize>,
    ready: Arc<ConcurrentReadyState>,
    local_ready: VecDeque<ReadyTask>,
    pending: usize,
    // Futures are polled and slot ownership is mutated only by the creating
    // application thread. Wakers may enqueue ready indexes from Core threads.
    _single_thread: PhantomData<Rc<()>>,
}

impl<F: Future> ConcurrentTasks<F> {
    pub fn new(slots: usize) -> Self {
        let mut task_slots: Vec<_> = (0..slots)
            .map(|_| ConcurrentTaskSlot {
                task: None,
                generation: 0,
                free_position: None,
            })
            .collect();
        let mut free_slots = Vec::with_capacity(slots);
        for slot in (0..slots).rev() {
            task_slots[slot].free_position = Some(free_slots.len());
            free_slots.push(slot);
        }
        Self {
            slots: task_slots,
            free_slots,
            ready: Arc::new(ConcurrentReadyState {
                queue: Mutex::new(VecDeque::new()),
                owner: thread::current(),
            }),
            local_ready: VecDeque::new(),
            pending: 0,
            _single_thread: PhantomData,
        }
    }

    pub fn insert(&mut self, slot: usize, future: F) {
        assert!(slot < self.slots.len(), "task slot is out of range");
        assert!(
            self.slots[slot].task.is_none(),
            "task slot is already occupied"
        );
        self.remove_free_slot(slot);
        self.install(slot, future);
    }

    pub fn push(&mut self, future: F) -> usize {
        let slot = if let Some(slot) = self.free_slots.pop() {
            self.slots[slot].free_position = None;
            slot
        } else {
            self.slots.push(ConcurrentTaskSlot {
                task: None,
                generation: 0,
                free_position: None,
            });
            self.slots.len() - 1
        };
        self.install(slot, future);
        slot
    }

    pub fn poll_ready(&mut self) -> Vec<(usize, F::Output)> {
        let mut completed = Vec::new();
        self.poll_ready_with(|slot, output| completed.push((slot, output)));
        completed
    }

    pub fn poll_ready_with(&mut self, mut complete: impl FnMut(usize, F::Output)) -> usize {
        self.poll_ready_while(|slot, output| {
            complete(slot, output);
            true
        })
    }

    // A paced admission may consume the last due send in this turn.
    pub fn poll_ready_while(
        &mut self,
        mut complete: impl FnMut(usize, F::Output) -> bool,
    ) -> usize {
        // Poll only the indexes that were newly inserted or explicitly woken
        // before this turn. A self-wake during poll remains queued for the next
        // turn, preventing one always-ready Future from monopolizing the loop.
        let mut scheduled = std::mem::take(&mut self.local_ready);
        {
            let mut ready_queue = self
                .ready
                .queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            scheduled.append(&mut ready_queue);
        }
        let mut completed = 0;
        while let Some(ready_task) = scheduled.pop_front() {
            if ready_task.slot >= self.slots.len()
                || self.slots[ready_task.slot].generation != ready_task.generation
            {
                continue;
            }
            let Some(task) = self.slots[ready_task.slot].task.as_mut() else {
                continue;
            };

            task.wake.queued.store(false, Ordering::Release);
            let waker = Waker::from(Arc::clone(&task.wake));
            let mut context = TaskContext::from_waker(&waker);
            if let Poll::Ready(output) = task.future.as_mut().poll(&mut context) {
                self.slots[ready_task.slot].task = None;
                self.release_slot(ready_task.slot);
                completed += 1;
                if !complete(ready_task.slot, output) {
                    break;
                }
            }
        }
        self.local_ready = scheduled;
        completed
    }

    pub fn is_pending(&self, slot: usize) -> bool {
        self.slots[slot].task.is_some()
    }

    pub fn pending_count(&self) -> usize {
        self.pending
    }

    pub fn any_pending(&self) -> bool {
        self.pending != 0
    }

    fn install(&mut self, slot: usize, future: F) {
        let generation = self.slots[slot].generation.wrapping_add(1);
        self.slots[slot].generation = generation;
        let wake = Arc::new(ConcurrentTaskWake {
            ready: Arc::clone(&self.ready),
            slot,
            generation,
            queued: AtomicBool::new(true),
        });
        self.slots[slot].task = Some(ConcurrentTask {
            future: Box::pin(future),
            wake: Arc::clone(&wake),
        });
        self.pending += 1;
        self.local_ready.push_back(ReadyTask { slot, generation });
    }

    fn remove_free_slot(&mut self, slot: usize) {
        let position = self.slots[slot]
            .free_position
            .take()
            .expect("free task slot is missing from the free list");
        let removed = self.free_slots.swap_remove(position);
        debug_assert_eq!(removed, slot);
        if position < self.free_slots.len() {
            let moved = self.free_slots[position];
            self.slots[moved].free_position = Some(position);
        }
    }

    fn release_slot(&mut self, slot: usize) {
        debug_assert!(self.slots[slot].task.is_none());
        debug_assert!(self.slots[slot].free_position.is_none());
        self.slots[slot].free_position = Some(self.free_slots.len());
        self.free_slots.push(slot);
        self.pending -= 1;
    }
}
