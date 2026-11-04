use crate::Task;
use std::{
    pin::Pin,
    future::Future,
    sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}},
    task::{Poll, Context, Wake, Waker},
    thread::{self, Thread},
};

pub struct Executor {
    ready_queue: Mutex<Vec<Arc<Task<()>>>>,
}
impl Executor {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            ready_queue: Mutex::new(Vec::new()),
        })
    }

    pub fn schedule(&self, task: Arc<Task<()>>) {
        self.ready_queue.lock().unwrap().push(task);
    }

    pub fn run(&self) -> usize {
        let mut count = 0;
        loop {
            let task = {
                let mut q = self.ready_queue.lock().unwrap();
                q.pop()
            };
            match task {
                Some(task) => {
                    count += 1;
                    let _ = task.poll();
                }
                None => break,
            }
        }
        count
    }
}

impl Default for Executor {
    fn default() -> Self {
        Executor {
            ready_queue: Mutex::new(Vec::new()),
        }
    }
}
