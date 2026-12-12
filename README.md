# async_runtime

A lightweight, zero-dependency, single-threaded async runtime written in Rust.

## Features

- Single-threaded FIFO `Executor` with `spawn`, `run`, and `RunReport`
- `block_on` driver with thread parking
- `JoinHandler<T>` with awaitable outputs, panic propagation via `JoinError`, and `abort()`

## Usage

```rust
use async_runtime::{Executor, block_on};

fn main() {
    let executor = Executor::new();
    let handle = executor.spawn(async { 21 + 21 });

    executor.spawn(async move {
        let value = handle.await.expect("task failed");
        println!("Result: {value}");
    });

    let report = executor.run();
    println!("Completed in {} polls", report.polls);

    let output = block_on(async { "done" });
    println!("{output}");
}
```

## Roadmap

### Core Executor & Tasks
- [x] Single-threaded FIFO `Executor` with `spawn`, `run`, and `RunReport`
- [x] `block_on` with thread parking
- [x] `JoinHandler<T>` for awaiting task outputs, panic capture, and `abort()`
- [ ] Graceful runtime shutdown and `yield_now` helper
- [ ] Multi-threaded work-stealing scheduler and `spawn_blocking`

### Timers & Reactor
- [ ] Built-in timer wheel/heap (`sleep`, `timeout`, `interval`)
- [ ] Parkable executor loop for external and timer-based wakers
- [ ] Non-blocking async I/O reactor (TCP/UDP)

### Synchronization & Channels
- [ ] `oneshot`, `mpsc`, and `broadcast` async channels
- [ ] Async `Mutex`, `RwLock`, and `Notify`

### Ergonomics & Tooling
- [ ] `join!`, `try_join!`, and `select!` combinators
- [ ] `#[async_runtime::main]` attribute macro
- [ ] Task IDs and execution diagnostics
- [ ] Publish v0.1.0 to crates.io
