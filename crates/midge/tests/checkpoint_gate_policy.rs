//! Policy tests for the gate of the checkpoint benchmark, which `cargo test`
//! does not build.
#![cfg(feature = "internal-testing")]

use cntryl_midge::__internal::checkpoint as checkpoint_accounting;

#[path = "../benches/bench_support/checkpoint_gate.rs"]
mod checkpoint_gate;
#[path = "../benches/bench_support/checkpoint_gate_tests.rs"]
mod checkpoint_gate_tests;
