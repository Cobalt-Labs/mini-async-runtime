use mini_runtime::{block_on, spawn, Executor};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

/// A future that yields `N` times before completing.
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
            cx.waker().wake_by_ref(); // Immediately ready again
            Poll::Pending
        }
    }
}

/// A shared "timer" future woken by an external thread after a delay.
struct Delay {
    state: Arc<DelayState>,
}

struct DelayState {
    fired: AtomicUsize, // 0 = pending, 1 = fired
    waker: parking_lot_mutex::Mutex<Option<Waker>>,
}

// We don't have parking_lot; use std Mutex instead.
mod parking_lot_mutex {
    pub use std::sync::Mutex;
}

impl Delay {
    fn new(ms: u64) -> Self {
        let state = Arc::new(DelayState {
            fired: AtomicUsize::new(0),
            waker: std::sync::Mutex::new(None),
        });
        let state2 = state.clone();
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(ms));
            state2.fired.store(1, Ordering::Release);
            if let Some(w) = state2.waker.lock().unwrap().take() {
                w.wake();
            }
        });
        Delay { state }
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
    // 1. block_on with a simple future
    block_on(async {
        println!("block_on: hello");
        YieldNow { count: 3 }.await;
        println!("block_on: after yields");
    });

    // 2. Executor with spawn
    let exec = Executor::new();
    let exec2 = exec.clone();

    // Use block_on to drive the delay, then spawn tasks.
    block_on(Delay::new(50));
    println!("delay done");

    spawn(&exec, async {
        println!("task A");
    });
    spawn(&exec, async {
        println!("task B");
    });

    let polled = exec2.run();
    println!("executor ran, polled {polled} time(s)");
}