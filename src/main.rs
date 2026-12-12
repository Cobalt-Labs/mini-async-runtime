use async_runtime::{Executor, block_on};
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

struct YieldNTimes {
    remaining: usize,
}

impl YieldNTimes {
    fn new(remaining: usize) -> Self {
        Self { remaining }
    }
}

impl Future for YieldNTimes {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.remaining == 0 {
            Poll::Ready(())
        } else {
            self.remaining -= 1;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

fn schedule_demo_tasks(executor: &Arc<Executor>) {
    let h1 = executor.spawn(async {
        println!("[Task 1] Hello from async task!");
    });

    let h2 = executor.spawn(async {
        println!("[Task 2] Computing result...");
        let result = 10 + 20;
        println!("[Task 2] Result = {}", result);
        result
    });

    let h3 = executor.spawn(async {
        println!("[Task 3] Creating a string...");
        let message = String::from("Rust async runtime");
        println!("[Task 3] {}", message);
        message
    });

    let h4 = executor.spawn(async {
        println!("[Task 4] Started");
        YieldNTimes::new(3).await;
        println!("[Task 4] Resumed after yielding!");
        "done"
    });

    executor.spawn(async move {
        let _ = h1.await;
        let sum = h2.await.unwrap();
        let msg = h3.await.unwrap();
        let status = h4.await.unwrap();
        println!("[Aggregator] sum={sum}, msg={msg:?}, status={status}");
    });
}

fn main() {
    println!("Starting custom async runtime...\n");
    block_on(async {
        println!("[block_on] Hello from block_on!");
        YieldNTimes::new(2).await;
        println!("[block_on] Future completed!");
    });
    println!();

    let executor = Executor::new();
    schedule_demo_tasks(&executor);

    println!("\nAll tasks scheduled.");
    println!("Initial queue size: {}\n", executor.pending_tasks());

    let report = executor.run();

    println!("\n========== EXECUTION REPORT ==========");
    println!("Total task polls: {}", report.polls);
    println!("Remaining tasks: {}", executor.pending_tasks());
    println!("Executor finished processing ready tasks.");
}
