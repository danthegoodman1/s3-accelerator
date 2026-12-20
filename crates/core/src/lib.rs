//! Gateway and storage-node logic as deterministic state machines.
//!
//! The core does no I/O, reads no clocks and starts no threads. Its owner,
//! the server or the simulator, hands it requests, responses and the time,
//! carries out the actions it returns, and moves the bytes.

#![forbid(unsafe_code)]

pub mod cache_only;
pub mod doorkeeper;
pub mod formats;
pub mod gateway;
pub mod layout;
pub mod membership;
pub mod node;
pub mod placement;
pub mod s3;
pub mod store;

/// Milliseconds on the owner's clock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Time(pub u64);

/// An origin validation expressed on this owner's timeline. A peer may
/// have validated the metadata before this process started. Subtracting
/// its age at dispatch also charges the entire exchange against the TTL.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Validated(i128);

impl Validated {
    fn at(sent: Time, age: u64) -> Self {
        Self(i128::from(sent.0) - i128::from(age))
    }

    fn age(self, now: Time) -> u64 {
        (i128::from(now.0) - self.0).clamp(0, i128::from(u64::MAX)) as u64
    }
}
