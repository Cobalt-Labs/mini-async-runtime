//! A lightweight, zero-dependency single-threaded async runtime.

#![warn(missing_docs)]

use std::sync::{Mutex, MutexGuard};

/// Single-threaded FIFO executor and `block_on` driver.
pub mod executor;
/// Task representation, `JoinHandler`, and `JoinError`.
pub mod task;

pub use executor::{Executor, RunReport, block_on, spawn};
pub use task::{JoinError, JoinHandler, Task};

pub(crate) fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}
