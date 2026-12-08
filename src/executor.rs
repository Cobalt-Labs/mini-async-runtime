use crate::task::{JoinHandler, Task};
use std::{
    collections::VecDeque,
    future::Future,
    sync::{Arc, Mutex},
    task::{Context, Poll, Wake, Waker},
    thread::{self, Thread},
};

/// A type-erased unit of work that can be executed by an [`Executor`].
pub trait Runnable: Send + Sync {
    /// Runs the task by polling it once.
    fn run(self: Arc<Self>);
}

/// A single-threaded, FIFO async task executor.
pub struct Executor {
    ready_queue: Mutex<VecDeque<Arc<dyn Runnable>>>,
}

/// Summary statistics returned by [`Executor::run`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RunReport {
    /// Total number of task polls executed during the run.
    pub polls: usize,
}

impl Executor {
    /// Creates a new [`Executor`] wrapped in an [`Arc`].
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            ready_queue: Mutex::new(VecDeque::new()),
        })
    }

    /// Pushes a runnable task onto the back of the ready queue.
    pub fn schedule(&self, task: Arc<dyn Runnable>) {
        let mut queue = self
            .ready_queue
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        queue.push_back(task);
    }

    /// Spawns a future onto the executor and returns a [`JoinHandler`] for its result.
    pub fn spawn<F, T>(self: &Arc<Self>, future: F) -> JoinHandler<T>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let task = Task::new(future, self.clone());
        self.schedule(task.clone());
        JoinHandler::new(task)
    }

    /// Drains and polls all ready tasks until the ready queue is empty.
    pub fn run(&self) -> RunReport {
        let mut report = RunReport::default();
        loop {
            let task = {
                let mut q = self
                    .ready_queue
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                q.pop_front()
            };
            match task {
                Some(task) => {
                    task.run();
                    report.polls += 1;
                }
                None => break,
            }
        }
        report
    }

    /// Returns the number of tasks currently waiting in the ready queue.
    pub fn pending_tasks(&self) -> usize {
        self.ready_queue
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }
}

impl Default for Executor {
    fn default() -> Self {
        Self {
            ready_queue: Mutex::new(VecDeque::new()),
        }
    }
}

/// Spawns a future onto the given [`Executor`] and returns a [`JoinHandler`].
pub fn spawn<F, T>(executor: &Arc<Executor>, future: F) -> JoinHandler<T>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    executor.spawn(future)
}

struct ThreadWaker {
    thread: Thread,
}

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.thread.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.thread.unpark();
    }
}

/// Runs a future to completion on the current thread, parking when [`Poll::Pending`] is returned.
pub fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = Box::pin(future);

    let thread = thread::current();
    let waker = Waker::from(Arc::new(ThreadWaker { thread }));
    let mut cx = Context::from_waker(&waker);

    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(val) => return val,
            Poll::Pending => thread::park(),
        }
    }
}
