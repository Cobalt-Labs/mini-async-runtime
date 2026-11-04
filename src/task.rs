use crate::executor::Executor;
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Wake, Waker},
};

pub struct Task<T> {
    future: Mutex<Pin<Box<dyn Future<Output = T> + Send + 'static>>>,
    executor: Executor,
}

impl<T> Task<T> {
    pub fn new<F>(future: F, executor: Arc<Executor>) -> Arc<Self>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        Arc::new(Task {
            future: Mutex::new(Box::pin(future)),
            executor,
        })
    }

    pub fn poll<'a>(self: &'a Arc<Self>) -> &'a Poll<T> {
        let waker = Waker::from(self.clone());
        let mut cx = Context::from_waker(&waker);

        let mut future = self.future.lock().unwrap();
        &future.as_mut().poll(&mut cx)
    }
}

impl<T> Wake for Task<T> {
    fn wake(self: Arc<Self>) {
        self.executor.schedule(self.clone());
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.executor.schedule(self.clone());
    }
}
