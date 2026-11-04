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
}
