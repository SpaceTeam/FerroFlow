//! The current time, with a controllable clock in unit tests.

use jiff::Timestamp;

#[cfg(test)]
use std::cell::Cell;

#[cfg(test)]
thread_local! {
    static NOW: Cell<Timestamp> = const { Cell::new(Timestamp::UNIX_EPOCH) };
}

/// Returns the current time.
#[cfg(not(test))]
pub fn now() -> Timestamp {
    Timestamp::now()
}

/// Returns the time set with [`set_now`] for the current thread (the Unix epoch by default), so
/// unit tests are deterministic.
#[cfg(test)]
pub fn now() -> Timestamp {
    NOW.with(Cell::get)
}

/// Sets the time that [`now`] returns on the current thread.
#[cfg(test)]
pub fn set_now(timestamp: Timestamp) {
    NOW.with(|now| now.set(timestamp));
}
