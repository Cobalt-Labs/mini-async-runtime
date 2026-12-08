use crate::executor::{Executor, Runnable};
use std::{
    any::Any,
    error::Error,
    fmt,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

/// Error returned when awaiting a [`JoinHandler`] fails.
pub struct JoinError {
    kind: JoinErrorKind,
}

enum JoinErrorKind {
    Cancelled,
    Panicked(Box<dyn Any + Send + 'static>),
}

impl JoinError {
    fn cancelled() -> Self {
        Self {
            kind: JoinErrorKind::Cancelled,
        }
    }

    fn panicked(payload: Box<dyn Any + Send + 'static>) -> Self {
        Self {
            kind: JoinErrorKind::Panicked(payload),
        }
    }

    /// Returns `true` if the task was cancelled via [`JoinHandler::abort`].
    pub fn is_cancelled(&self) -> bool {
        matches!(self.kind, JoinErrorKind::Cancelled)
    }

    /// Returns `true` if the task panicked while executing.
    pub fn is_panic(&self) -> bool {
        matches!(self.kind, JoinErrorKind::Panicked(_))
    }

    /// Consumes the error and returns the panic payload.
    ///
    /// # Panics
    ///
    /// Panics if the error represents cancellation rather than a panic.
    pub fn into_panic(self) -> Box<dyn Any + Send + 'static> {
        match self.kind {
            JoinErrorKind::Panicked(payload) => payload,
            JoinErrorKind::Cancelled => panic!("JoinError represents a cancelled task, not a panic"),
        }
    }

    /// Attempts to extract the panic payload, returning `Err(self)` if the task was cancelled.
    pub fn try_into_panic(self) -> Result<Box<dyn Any + Send + 'static>, Self> {
        match self.kind {
            JoinErrorKind::Panicked(payload) => Ok(payload),
            JoinErrorKind::Cancelled => Err(self),
        }
    }
}

impl fmt::Debug for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            JoinErrorKind::Cancelled => f.debug_tuple("JoinError::Cancelled").finish(),
            JoinErrorKind::Panicked(_) => f.debug_tuple("JoinError::Panicked").finish(),
        }
    }
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            JoinErrorKind::Cancelled => write!(f, "task was cancelled"),
            JoinErrorKind::Panicked(_) => write!(f, "task panicked"),
        }
    }
}

impl Error for JoinError {}

enum JoinState<T> {
    Pending { waker: Option<Waker> },
    Completed(Result<T, JoinError>),
    Consumed,
}

/// An internal unit of asynchronous work managed by an [`Executor`].
pub struct Task<T> {
    future: Mutex<Option<Pin<Box<dyn Future<Output = T> + Send + 'static>>>>,
    executor: Arc<Executor>,
    join_state: Mutex<JoinState<T>>,
    aborted: AtomicBool,
}

impl<T: Send + 'static> Task<T> {
    /// Creates a new [`Task`] bound to the given [`Executor`].
    pub fn new<F>(future: F, executor: Arc<Executor>) -> Arc<Self>
    where
        F: Future<Output = T> + Send + 'static,
    {
        Arc::new(Task {
            future: Mutex::new(Some(Box::pin(future))),
            executor,
            join_state: Mutex::new(JoinState::Pending { waker: None }),
            aborted: AtomicBool::new(false),
        })
    }

    fn complete(&self, result: Result<T, JoinError>) {
        let waker = {
            let mut state = self
                .join_state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let JoinState::Pending { ref mut waker } = *state {
                let w = waker.take();
                *state = JoinState::Completed(result);
                w
            } else {
                None
            }
        };

        if let Some(w) = waker {
            w.wake();
        }
    }

    /// Polls the underlying future once, updating its completion state if ready, panicked, or aborted.
    pub fn poll(self: &Arc<Self>) {
        if self.aborted.load(Ordering::Acquire) {
            let mut future = self.future.lock().unwrap_or_else(|e| e.into_inner());
            *future = None;
            drop(future);
            self.complete(Err(JoinError::cancelled()));
            return;
        }

        let waker = Waker::from(self.clone());
        let mut cx = Context::from_waker(&waker);

        let mut future_guard = self.future.lock().unwrap_or_else(|e| e.into_inner());
        let Some(future) = future_guard.as_mut() else {
            return;
        };

        let poll_result = catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(&mut cx)));

        match poll_result {
            Ok(Poll::Pending) => {}
            Ok(Poll::Ready(val)) => {
                *future_guard = None;
                drop(future_guard);
                self.complete(Ok(val));
            }
            Err(payload) => {
                *future_guard = None;
                drop(future_guard);
                self.complete(Err(JoinError::panicked(payload)));
            }
        }
    }
}

impl<T: Send + 'static> Runnable for Task<T> {
    fn run(self: Arc<Self>) {
        self.poll();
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

/// An owned permission to join on a spawned task (await its output).
///
/// Dropping a `JoinHandler` detaches the task, allowing it to continue running
/// in the background.
pub struct JoinHandler<T> {
    task: Arc<Task<T>>,
}

impl<T: Send + 'static> JoinHandler<T> {
    pub(crate) fn new(task: Arc<Task<T>>) -> Self {
        Self { task }
    }

    /// Aborts the task associated with this handler.
    ///
    /// If the task has not yet completed, it will be dropped on its next poll
    /// and any awaiting `JoinHandler` will resolve with a cancelled [`JoinError`].
    pub fn abort(&self) {
        self.task.aborted.store(true, Ordering::Release);
        if !self.is_finished() {
            self.task.executor.schedule(self.task.clone());
        }
    }

    /// Returns `true` if the task has finished executing (completed, panicked, or cancelled).
    pub fn is_finished(&self) -> bool {
        let state = self
            .task
            .join_state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        !matches!(*state, JoinState::Pending { .. })
    }
}

impl<T: Send + 'static> Future for JoinHandler<T> {
    type Output = Result<T, JoinError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self
            .task
            .join_state
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        match *state {
            JoinState::Pending { ref mut waker } => {
                if waker.as_ref().is_none_or(|w| !w.will_wake(cx.waker())) {
                    *waker = Some(cx.waker().clone());
                }
                Poll::Pending
            }
            JoinState::Completed(_) => {
                let JoinState::Completed(result) =
                    std::mem::replace(&mut *state, JoinState::Consumed)
                else {
                    unreachable!()
                };
                Poll::Ready(result)
            }
            JoinState::Consumed => panic!("JoinHandler polled after completion"),
        }
    }
}

impl<T> fmt::Debug for JoinHandler<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinHandler").finish_non_exhaustive()
    }
}
