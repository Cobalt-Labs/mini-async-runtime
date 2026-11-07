use crate::Task;
use std::{
    collections::VecDeque,
    future::Future,
    // pin::Pin,
    sync::{
        Arc,
        Mutex,
        // atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    thread::{self, Thread},
};

pub trait Runnable: Send + Sync {
    fn run(self: Arc<Self>);
}

pub struct Executor {
    ready_queue: Mutex<VecDeque<Arc<dyn Runnable>>>,
}
#[derive(Debug, Default)]
pub struct RunReport {
    pub polls: usize,
}

impl Executor {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            ready_queue: Mutex::new(VecDeque::new()),
        })
    }

    pub fn schedule(&self, task: Arc<dyn Runnable>) {
        // self.ready_queue.lock().unwrap().push_back(task);
        let mut queue = self.ready_queue.lock().unwrap_or_else(|e| e.into_inner());

        queue.push_back(task);
    }

    pub fn spawn<F, T>(self: &Arc<Self>, future: F) -> Arc<Task<T>>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let task = Task::new(future, self.clone());
        self.schedule(task.clone());
        task
    }

    pub fn run(&self) -> RunReport {
        let mut report = RunReport::default();
        loop {
            let task = {
                let mut q = self.ready_queue.lock().unwrap_or_else(|e| e.into_inner());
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

    pub fn pending_tasks(&self) -> usize {
        self.ready_queue
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }
}

pub fn spawn<F, T>(executor: &Arc<Executor>, future: F) -> Arc<Task<T>>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    executor.spawn(future)
}

pub struct ThreadWaker {
    thread: Thread,
    // woken: AtomicBool,
}
impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.thread.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        // self.woken.store(true, Ordering::Release);
        self.thread.unpark();
    }
}
impl Default for Executor {
    fn default() -> Self {
        Executor {
            ready_queue: Mutex::new(VecDeque::new()),
        }
    }
}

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
