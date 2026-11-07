use crate::executor::{Executor, Runnable};
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Wake, Waker},
};

pub struct Task<T> {
    future: Mutex<Option<Pin<Box<dyn Future<Output = T> + Send + 'static>>>>,
    executor: Arc<Executor>,
}

impl<T: Send + 'static> Task<T> {
    pub fn new<F>(future: F, executor: Arc<Executor>) -> Arc<Self>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        Arc::new(Task {
            future: Mutex::new(Some(Box::pin(future))),
            executor,
        })
    }

    pub fn poll(self: &Arc<Self>) -> Option<Poll<T>> {
        let waker = Waker::from(self.clone());
        let mut cx = Context::from_waker(&waker);

        let mut future = self.future.lock().unwrap();
        match future.as_mut() {
            Some(future) => Some(future.as_mut().poll(&mut cx)),
            None => None,
        }
    }
}

impl<T: Send + 'static> Runnable for Task<T> {
    fn run(self: Arc<Self>) {
        let _ = self.poll();
    }
}

impl<T: Send + 'static> Wake for Task<T> {
    fn wake(self: Arc<Self>) {
        let executor = Arc::clone(&self.executor);
        executor.schedule(self);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.executor.schedule(self.clone());
    }
}
