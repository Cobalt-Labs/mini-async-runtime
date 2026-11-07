use crate::Task;
use std::{
    future::Future,
    collections::VecDeque,
    // pin::Pin,
    sync::{
        Arc, Mutex,
        // atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    thread::{self, Thread},
};

pub struct Executor {
    ready_queue: Mutex<VecDeque<Arc<dyn Runnable>>>,
}
pub struct ThreadWaker {
    thread: Thread,
    // woken: AtomicBool,
}

pub trait Runnable: Send + Sync {
    fn run(self: Arc<Self>);
}

impl Executor {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            ready_queue: Mutex::new(VecDeque::new()),
        })
    }

    pub fn schedule(&self, task: Arc<dyn Runnable>) {
        self.ready_queue.lock().unwrap().push_back(task);
    }

    pub fn run(&self) -> usize {
        let mut count = 0;
        loop {
            let task = {
                let mut q = self.ready_queue.lock().unwrap();
                q.pop_front()
            };
            match task {
                Some(task) => {
                    count += 1;
                    let _ = task.run();
                }
                None => break,
            }
        }
        count
    }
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

pub fn spawn<F>(executor: &Arc<Executor>, future: F) 
where 
    F: Future<Output = ()> + Send + 'static,
{
    let task = Task::new(future, executor.clone());
    executor.schedule(task);
}