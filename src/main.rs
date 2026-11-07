
use async_runtime::{block_on, Executor};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

struct YieldNTimes {
    remaining: usize,
}

impl Future for YieldNTimes {
    type Output = ();

    fn poll(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        if self.remaining == 0 {
            Poll::Ready(())
        } else {
            self.remaining -= 1;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

fn main() {
    println!("Starting custom async runtime...\n");
    block_on(async {
        println!("[block_on] Hello from block_on!");
        YieldNTimes { remaining: 2 }.await;
        println!("[block_on] Future completed!");
    });
    println!();

    let executor = Executor::new();

    executor.spawn(async {
        println!("[Task 1] Hello from async task!");
    });

    executor.spawn(async {
        println!("[Task 2] Computing result...");
        let result = 10 + 20;
        println!("[Task 2] Result = {}", result);
        result
    });

    executor.spawn(async {
        println!("[Task 3] Creating a string...");
        let message = String::from("Rust async runtime");
        println!("[Task 3] {}", message);
        message
    });

    executor.spawn(async {
        println!("[Task 4] Started");
        YieldNTimes { remaining: 3 }.await;
        println!("[Task 4] Resumed after yielding!");
    });

    println!("\nAll tasks scheduled.");

    println!(
        "Initial queue size: {}\n",
        executor.pending_tasks()
    );

    let report = executor.run();

    println!("\n========== EXECUTION REPORT ==========");
    println!("Total task polls: {}", report.polls);
    println!(
        "Remaining tasks: {}",
        executor.pending_tasks()
    );
    println!("Executor finished processing ready tasks.");
}
