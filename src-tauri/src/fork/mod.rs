//! Fork-only behavior. Upstream files keep a call into this module and leave
//! the implementation here, so a later upstream merge does not have to replay
//! the traffic ledger or the `+N` version comparison.

pub mod traffic;
pub mod version;

pub fn on_startup() {
    traffic::start();
}

pub fn on_shutdown() {
    traffic::flush_and_stop();
}
