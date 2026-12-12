use async_runtime::{Executor, JoinHandler, block_on};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

struct YieldOnce {
    yielded: bool,
}

impl YieldOnce {
    fn new() -> Self {
        Self { yielded: false }
    }
}

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            Poll::Ready(())
        } else {
            self.yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn run_to_completion<T: Send + 'static>(executor: &Executor, handle: &JoinHandler<T>) {
    executor.run();
    assert!(handle.is_finished());
}

#[test]
fn join_handler_returns_task_output() {
    let executor = Executor::new();
    let h1 = executor.spawn(async {
        YieldOnce::new().await;
        42usize
    });
    let h2 = executor.spawn(async move { h1.await.unwrap() + 8 });

    run_to_completion(&executor, &h2);
    assert_eq!(block_on(h2).unwrap(), 50);
}

#[test]
fn join_handler_already_finished() {
    let executor = Executor::new();
    let handle = executor.spawn(async { String::from("ready") });

    assert!(!handle.is_finished());
    run_to_completion(&executor, &handle);
    assert_eq!(block_on(handle).unwrap(), "ready");
}

#[test]
fn dropping_join_handler_detaches_task() {
    let executor = Executor::new();
    let ran = Arc::new(AtomicBool::new(false));
    let ran_clone = Arc::clone(&ran);

    let handle = executor.spawn(async move {
        ran_clone.store(true, Ordering::SeqCst);
    });
    drop(handle);

    executor.run();
    assert!(ran.load(Ordering::SeqCst));
}

#[test]
fn abort_cancels_task_and_drops_future() {
    let executor = Executor::new();
    let dropped = Arc::new(AtomicBool::new(false));
    let flag = DropFlag(Arc::clone(&dropped));

    let handle = executor.spawn(async move {
        let _guard = flag;
        YieldOnce::new().await;
        123
    });

    handle.abort();
    run_to_completion(&executor, &handle);

    assert!(dropped.load(Ordering::SeqCst));
    let err = block_on(handle).unwrap_err();
    assert!(err.is_cancelled());
    assert!(!err.is_panic());
}

#[test]
fn panic_in_task_surfaces_as_join_error() {
    let executor = Executor::new();
    let handle = executor.spawn(async {
        panic!("boom");
    });

    run_to_completion(&executor, &handle);

    let err = block_on(handle).unwrap_err();
    assert!(err.is_panic());
    assert!(!err.is_cancelled());
    let payload = err.into_panic();
    let msg = payload.downcast_ref::<&str>().copied().unwrap_or_default();
    assert_eq!(msg, "boom");
}
