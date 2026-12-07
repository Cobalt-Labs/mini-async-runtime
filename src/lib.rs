//! A lightweight, zero-dependency single-threaded async runtime.

pub mod executor;
pub mod task;

pub use executor::{Executor, RunReport, block_on, spawn};
pub use task::{JoinError, JoinHandler, Task};
