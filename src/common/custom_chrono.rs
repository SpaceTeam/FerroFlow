use chrono::{DateTime, Utc as RealUtc};

#[cfg(test)]
use std::cell::Cell;

#[derive(Copy, Clone, Debug)]
pub struct Utc;

#[cfg(test)]
thread_local! {
    static TIMESTAMP: Cell<i64> = const { Cell::new(0) };
}

impl Utc {
    pub fn now() -> DateTime<RealUtc> {
        if cfg!(test) {
            #[cfg(test)]
            {
                return TIMESTAMP.with(|timestamp| {
                    DateTime::<RealUtc>::from_timestamp(timestamp.get(), 0)
                        .expect("a valid timestamp set")
                });
            }
        }

        RealUtc::now()
    }

    #[cfg(test)]
    pub fn set_timestamp(timestamp: i64) {
        TIMESTAMP.with(|t| t.set(timestamp));
    }
}
