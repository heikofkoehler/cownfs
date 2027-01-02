//! The ports of the tests, in a program of its own: it uses up all of them.

#[path = "common/port.rs"]
mod port;

/// Some nightly tests take more ports than there are.
#[test]
fn ports_do_not_run_out() {
    for _ in 0..10_500 {
        port::free_port();
    }
}
