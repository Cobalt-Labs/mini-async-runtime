use async_runtime::{Executor, block_on, spawn};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
    thread,
    time::Duration,
};

struct YieldNow {
    count: usize,
}

impl Future for YieldNow {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.count == 0 {
            Poll::Ready(())
        } else {
            self.count -= 1;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

struct Delay {
    state: Arc<DelayState>,
}

struct DelayState {
    fired: AtomicUsize,
    waker: Mutex<Option<Waker>>,
}

impl Delay {
    fn new(ms: u64) -> Self {
        let state = Arc::new(DelayState {
            fired: AtomicUsize::new(0),
            waker: Mutex::new(None),
        });
        let worker_state = Arc::clone(&state);
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(ms));
            worker_state.fired.store(1, Ordering::Release);
            if let Some(waker) = worker_state.waker.lock().unwrap().take() {
                waker.wake();
            }
        });
        Self { state }
    }
}

impl Future for Delay {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.state.fired.load(Ordering::Acquire) == 1 {
            Poll::Ready(())
        } else {
            *self.state.waker.lock().unwrap() = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

fn main() {
    block_on(async {
        println!("block_on: hello");
        YieldNow { count: 3 }.await;
        println!("block_on: after yields");
    });

    let exec = Executor::new();

    block_on(Delay::new(50));
    println!("delay done");

    spawn(&exec, async {
        println!("task A");
    });
    spawn(&exec, async {
        println!("task B");
    });

    let report = exec.run();
    println!("executor ran, polled {} time(s)", report.polls);
}
